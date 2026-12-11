use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::array::cast::AsArray;
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryViewArray, RecordBatch, StringArray, TimestampNanosecondArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use futures::TryStreamExt;
use opentelemetry::trace::{
    Event, Link, SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceId, TraceState,
};
use opentelemetry::{Array as OtelArray, InstrumentationScope, KeyValue, Value};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::{SpanData, SpanEvents, SpanExporter, SpanLinks};
use parquet_variant::{Variant, VariantObject};
use parquet_variant_compute::VariantArray;

pub async fn replay(files: &[String]) -> Result<()> {
    let ctx = SessionContext::new();
    let mut exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .build()?;
    let mut trace_ids = HashSet::new();
    for file in files {
        let df = ctx
            .read_parquet(file.as_str(), ParquetReadOptions::default())
            .await
            .with_context(|| format!("reading {file}"))?;
        let mut stream = df.execute_stream().await?;
        while let Some(batch) = stream.try_next().await? {
            send(&mut exporter, &batch, &mut trace_ids)
                .await
                .with_context(|| format!("replaying {file}"))?;
        }
    }
    exporter.shutdown()?;
    let count = trace_ids.len();
    let noun = if count == 1 { "trace" } else { "traces" };
    println!("Loaded {count} {noun}.");
    Ok(())
}

async fn send(
    exporter: &mut impl SpanExporter,
    batch: &RecordBatch,
    trace_ids: &mut HashSet<TraceId>,
) -> Result<()> {
    let rows = Rows::new(batch)?;
    let mut current = None;
    let mut spans = Vec::new();
    for i in 0..batch.num_rows() {
        let (resource, span) = rows
            .span(i)
            .with_context(|| format!("invalid span at batch row {}", i + 1))?;
        if current.as_ref() != Some(&resource) || spans.len() == 512 {
            if !spans.is_empty() {
                exporter.export(std::mem::take(&mut spans)).await?;
            }
            exporter.set_resource(&resource);
            current = Some(resource);
        }
        trace_ids.insert(span.span_context.trace_id());
        spans.push(span);
    }
    if !spans.is_empty() {
        exporter.export(spans).await?;
    }
    Ok(())
}

/// The metadata and value buffers of an unshredded Variant trace column.
// UPSTREAM(W7): VariantArray::try_value uses the panicking Variant::new
// for unshredded storage. Use the fallible decoder until try_value validates it.
struct VariantColumn {
    metadata: BinaryViewArray,
    values: BinaryViewArray,
}

impl VariantColumn {
    fn new(column: &dyn Array) -> Result<Self> {
        let array = VariantArray::try_new(column)?;
        ensure!(
            array.typed_value_column().is_none(),
            "expected an unshredded trace column"
        );
        let binary = |a: &ArrayRef| -> Result<BinaryViewArray> {
            ensure!(a.null_count() == 0, "null Variant storage");
            Ok(cast(a, &DataType::BinaryView)?.as_binary_view().clone())
        };
        Ok(Self {
            metadata: binary(array.metadata_column())?,
            values: binary(array.value_column())?,
        })
    }

    fn try_value(&self, i: usize) -> Result<Variant<'_, '_>> {
        Ok(Variant::try_new(
            self.metadata.value(i),
            self.values.value(i),
        )?)
    }
}

/// The typed columns of a batch of saved spans being replayed.
struct Rows {
    trace_id: StringArray,
    span_id: StringArray,
    parent_span_id: StringArray,
    name: StringArray,
    kind: StringArray,
    start: TimestampNanosecondArray,
    end: TimestampNanosecondArray,
    status: StringArray,
    message: StringArray,
    service: StringArray,
    scope: StringArray,
    attrs: VariantColumn,
    events: VariantColumn,
    links: VariantColumn,
    resource: VariantColumn,
}

impl Rows {
    fn new(batch: &RecordBatch) -> Result<Self> {
        let column = |name: &str| -> Result<&ArrayRef> {
            batch
                .column_by_name(name)
                .with_context(|| format!("missing column {name}"))
        };
        let string = |name: &str, nullable: bool| -> Result<StringArray> {
            let a = column(name)?;
            ensure!(
                matches!(
                    a.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ),
                "{name} must be a string"
            );
            ensure!(nullable || a.null_count() == 0, "null value in {name}");
            Ok(cast(a, &DataType::Utf8)?
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone())
        };
        let timestamp = |name: &str| -> Result<TimestampNanosecondArray> {
            let a = column(name)?;
            ensure!(a.null_count() == 0, "null value in {name}");
            Ok(a.as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .with_context(|| format!("{name} must be a timestamp in nanoseconds"))?
                .clone())
        };
        let variant = |name: &str| -> Result<VariantColumn> {
            let a = column(name)?;
            ensure!(a.null_count() == 0, "null value in {name}");
            VariantColumn::new(a.as_ref()).with_context(|| format!("invalid Variant column {name}"))
        };
        Ok(Self {
            trace_id: string("trace_id", false)?,
            span_id: string("span_id", false)?,
            parent_span_id: string("parent_span_id", true)?,
            name: string("name", false)?,
            kind: string("kind", false)?,
            start: timestamp("start_time")?,
            end: timestamp("end_time")?,
            status: string("status_code", false)?,
            message: string("status_message", true)?,
            service: string("service_name", false)?,
            scope: string("scope_name", false)?,
            attrs: variant("attributes")?,
            events: variant("events")?,
            links: variant("links")?,
            resource: variant("resource")?,
        })
    }

    fn span(&self, i: usize) -> Result<(Resource, SpanData)> {
        let resource = Resource::builder_empty()
            .with_attributes(attributes(&self.resource.try_value(i)?)?)
            .with_service_name(self.service.value(i).to_owned())
            .build();
        let parent_span_id = if self.parent_span_id.is_null(i) {
            SpanId::INVALID
        } else {
            span_id(self.parent_span_id.value(i))?
        };
        let span_kind = match self.kind.value(i) {
            "internal" => SpanKind::Internal,
            "server" => SpanKind::Server,
            "client" => SpanKind::Client,
            "producer" => SpanKind::Producer,
            "consumer" => SpanKind::Consumer,
            s => bail!("unknown span kind {s}"),
        };
        let status = match self.status.value(i) {
            "unset" => Status::Unset,
            "ok" => Status::Ok,
            "error" => Status::error(if self.message.is_null(i) {
                String::new()
            } else {
                self.message.value(i).to_owned()
            }),
            s => bail!("unknown status {s}"),
        };
        let mut events = SpanEvents::default();
        events.events = objects(self.events.try_value(i)?, |obj| {
            let time = obj
                .get("time")
                .and_then(|v| v.as_int64())
                .context("missing event time")?;
            Ok(Event::new(
                field_string(obj, "name")?,
                system_time(time),
                attributes(&obj.get("attributes").context("missing event attributes")?)?,
                0,
            ))
        })?;
        let mut links = SpanLinks::default();
        links.links = objects(self.links.try_value(i)?, |obj| {
            Ok(Link::new(
                span_context(
                    &field_string(obj, "trace_id")?,
                    &field_string(obj, "span_id")?,
                )?,
                attributes(&obj.get("attributes").context("missing link attributes")?)?,
                0,
            ))
        })?;
        Ok((
            resource,
            SpanData {
                span_context: span_context(self.trace_id.value(i), self.span_id.value(i))?,
                parent_span_id,
                parent_span_is_remote: false,
                span_kind,
                name: self.name.value(i).to_owned().into(),
                start_time: system_time(self.start.value(i)),
                end_time: system_time(self.end.value(i)),
                attributes: attributes(&self.attrs.try_value(i)?)?,
                dropped_attributes_count: 0,
                events,
                links,
                status,
                instrumentation_scope: InstrumentationScope::builder(
                    self.scope.value(i).to_owned(),
                )
                .build(),
            },
        ))
    }
}

fn system_time(ns: i64) -> SystemTime {
    let duration = Duration::from_nanos(ns.unsigned_abs());
    if ns < 0 {
        UNIX_EPOCH - duration
    } else {
        UNIX_EPOCH + duration
    }
}

fn span_id(hex: &str) -> Result<SpanId> {
    ensure!(hex.len() == 16, "expected a 16-digit span ID");
    let id = SpanId::from_hex(hex)?;
    ensure!(id != SpanId::INVALID, "zero span ID");
    Ok(id)
}

fn span_context(trace: &str, span: &str) -> Result<SpanContext> {
    ensure!(trace.len() == 32, "expected a 32-digit trace ID");
    let trace = TraceId::from_hex(trace)?;
    ensure!(trace != TraceId::INVALID, "zero trace ID");
    Ok(SpanContext::new(
        trace,
        span_id(span)?,
        TraceFlags::SAMPLED,
        false,
        TraceState::default(),
    ))
}

fn objects<T>(value: Variant, read: impl Fn(&VariantObject) -> Result<T>) -> Result<Vec<T>> {
    let list = value.as_list().context("expected a Variant array")?;
    list.iter_try()
        .map(|item| read(item?.as_object().context("expected an object")?))
        .collect()
}

fn field_string(object: &VariantObject, name: &str) -> Result<String> {
    object
        .get(name)
        .and_then(|v| v.as_string().map(str::to_owned))
        .with_context(|| format!("missing string field {name}"))
}

fn attributes(value: &Variant) -> Result<Vec<KeyValue>> {
    value
        .as_object()
        .context("expected an attribute object")?
        .iter_try()
        .map(|pair| {
            let (key, v) = pair?;
            Ok(KeyValue::new(
                key.to_owned(),
                attribute(v).with_context(|| format!("invalid attribute {key}"))?,
            ))
        })
        .collect()
}

fn attribute(v: Variant) -> Result<Value> {
    if let Some(v) = v.as_boolean() {
        return Ok(v.into());
    }
    if let Some(v) = v.as_int64() {
        return Ok(v.into());
    }
    if let Some(v) = v.as_f64() {
        return Ok(v.into());
    }
    if let Some(v) = v.as_string() {
        return Ok(v.to_owned().into());
    }
    let list = v.as_list().context("unsupported attribute type")?;
    let values = list.iter_try().collect::<Result<Vec<_>, _>>()?;
    let array = match values.first() {
        // Both Variant and OTLP represent an empty array without an element type.
        None => OtelArray::String(Vec::new()),
        Some(v) if v.as_boolean().is_some() => OtelArray::Bool(
            values
                .iter()
                .map(Variant::as_boolean)
                .collect::<Option<_>>()
                .context("mixed boolean array")?,
        ),
        Some(v) if v.as_int64().is_some() => OtelArray::I64(
            values
                .iter()
                .map(Variant::as_int64)
                .collect::<Option<_>>()
                .context("mixed integer array")?,
        ),
        Some(v) if v.as_f64().is_some() => OtelArray::F64(
            values
                .iter()
                .map(Variant::as_f64)
                .collect::<Option<_>>()
                .context("mixed float array")?,
        ),
        Some(_) => OtelArray::String(
            values
                .iter()
                .map(|v| v.as_string().map(|s| s.to_owned().into()))
                .collect::<Option<_>>()
                .context("expected string array")?,
        ),
    };
    Ok(Value::Array(array))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace::encode;

    fn sample() -> (Resource, SpanData) {
        let resource = Resource::builder_empty()
            .with_service_name("test")
            .with_attribute(KeyValue::new("worker", 42_i64))
            .build();
        let ctx = span_context("000000000000000000000000000000ab", "00000000000000cd").unwrap();
        let mut events = SpanEvents::default();
        events.events.push(Event::new(
            "event",
            system_time(7),
            vec![KeyValue::new("is_warm", false)],
            0,
        ));
        let mut links = SpanLinks::default();
        links
            .links
            .push(Link::new(ctx.clone(), vec![KeyValue::new("cost", 1.25)], 0));
        let array = |key, values| KeyValue::new(key, Value::Array(values));
        let span = SpanData {
            span_context: ctx,
            parent_span_id: SpanId::from(123),
            parent_span_is_remote: false,
            span_kind: SpanKind::Client,
            name: "sample".into(),
            start_time: system_time(1),
            end_time: system_time(100),
            attributes: vec![
                KeyValue::new("bool", true),
                array("bools", OtelArray::Bool(vec![true, false])),
                KeyValue::new("float", 3.25),
                array("floats", OtelArray::F64(vec![0.5])),
                KeyValue::new("int", i64::MIN),
                array("ints", OtelArray::I64(vec![-1, i64::MAX])),
                KeyValue::new("string", "42"),
                array(
                    "strings",
                    OtelArray::String(vec!["one".into(), "two".into()]),
                ),
            ],
            dropped_attributes_count: 0,
            events,
            links,
            status: Status::error("test error"),
            instrumentation_scope: InstrumentationScope::builder("test-scope").build(),
        };
        (resource, span)
    }

    #[test]
    fn round_trip_resource_events_links_and_typed_attributes() -> Result<()> {
        let (resource, span) = sample();
        let batch = encode::batch(std::slice::from_ref(&span), &resource)?;
        let (actual_resource, actual_span) = Rows::new(&batch)?.span(0)?;
        assert_eq!(actual_resource, resource);
        assert_eq!(actual_span, span);
        Ok(())
    }

    #[tokio::test]
    async fn replay_counts_each_trace_once_across_batches() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut exporter = crate::trace::exporter::ParquetExporter::new(dir.path().to_owned());
        let (resource, first) = sample();
        let mut same_trace = first.clone();
        same_trace.span_context =
            span_context("000000000000000000000000000000ab", "00000000000000ce")?;
        let mut second = first.clone();
        second.span_context = span_context("000000000000000000000000000000ff", "00000000000000cf")?;
        let mut ids = HashSet::new();
        send(
            &mut exporter,
            &encode::batch(&[first], &resource)?,
            &mut ids,
        )
        .await?;
        send(
            &mut exporter,
            &encode::batch(&[same_trace, second], &resource)?,
            &mut ids,
        )
        .await?;
        assert_eq!(ids.len(), 2);
        Ok(())
    }

    #[test]
    fn invalid_unshredded_bytes_return_an_error() {
        let column = VariantColumn {
            metadata: BinaryViewArray::from_iter_values([&b""[..]]),
            values: BinaryViewArray::from_iter_values([&b""[..]]),
        };
        assert!(column.try_value(0).is_err());
    }
}
