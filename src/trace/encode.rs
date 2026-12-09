//! The Parquet schema is the public contract described in TRACING.md.
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::{Field, Schema};
use opentelemetry::trace::{SpanId, SpanKind, Status};
use opentelemetry::{Array as OtelArray, Key, KeyValue, Value};
use opentelemetry_sdk::{Resource, trace::SpanData};
use parquet_variant::{BuilderSpecificState, ObjectBuilder, VariantBuilderExt};
use parquet_variant_compute::VariantArrayBuilder;

fn nanos(time: SystemTime) -> Result<i64> {
    let ns = match time.duration_since(UNIX_EPOCH) {
        Ok(d) => i128::try_from(d.as_nanos())?,
        Err(e) => -i128::try_from(e.duration().as_nanos())?,
    };
    ns.try_into()
        .context("timestamp outside Arrow nanosecond range")
}

fn attributes<S: BuilderSpecificState>(
    mut object: ObjectBuilder<'_, S>,
    values: &[KeyValue],
) -> Result<()> {
    for kv in values {
        let key = kv.key.as_str();
        match &kv.value {
            Value::Bool(v) => object.insert(key, *v),
            Value::I64(v) => object.insert(key, *v),
            Value::F64(v) => object.insert(key, *v),
            Value::String(v) => object.insert(key, v.as_str()),
            Value::Array(array) => {
                let mut list = object.new_list(key);
                match array {
                    OtelArray::Bool(v) => v.iter().for_each(|x| list.append_value(*x)),
                    OtelArray::I64(v) => v.iter().for_each(|x| list.append_value(*x)),
                    OtelArray::F64(v) => v.iter().for_each(|x| list.append_value(*x)),
                    OtelArray::String(v) => v.iter().for_each(|x| list.append_value(x.as_str())),
                    _ => bail!("unsupported OpenTelemetry array for {key}"),
                }
                list.finish();
            }
            _ => bail!("unsupported OpenTelemetry attribute {key}"),
        }
    }
    object.finish();
    Ok(())
}

pub(super) fn batch(spans: &[SpanData], resource: &Resource) -> Result<RecordBatch> {
    let len = spans.len();
    let starts = spans
        .iter()
        .map(|s| nanos(s.start_time))
        .collect::<Result<Vec<_>>>()?;
    let ends = spans
        .iter()
        .map(|s| nanos(s.end_time))
        .collect::<Result<Vec<_>>>()?;
    let durations = ends
        .iter()
        .zip(&starts)
        .map(|(e, s)| e.checked_sub(*s).context("duration overflow"))
        .collect::<Result<Vec<_>>>()?;

    let service = resource
        .get(&Key::new("service.name"))
        .context("missing service.name")?
        .to_string();
    let resource_attributes: Vec<_> = resource
        .iter()
        .map(|(k, v)| KeyValue::new(k.clone(), v.clone()))
        .collect();
    let strings = |f: fn(&SpanData) -> String| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(spans.iter().map(f)))
    };
    let text = |f: fn(&SpanData) -> &str| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(spans.iter().map(f)))
    };
    let columns: Vec<(&str, ArrayRef, bool)> = vec![
        (
            "trace_id",
            strings(|s| s.span_context.trace_id().to_string()),
            false,
        ),
        (
            "span_id",
            strings(|s| s.span_context.span_id().to_string()),
            false,
        ),
        (
            "parent_span_id",
            Arc::new(StringArray::from_iter(spans.iter().map(|s| {
                (s.parent_span_id != SpanId::INVALID).then(|| s.parent_span_id.to_string())
            }))),
            true,
        ),
        ("name", text(|s| &s.name), false),
        (
            "kind",
            text(|s| match s.span_kind {
                SpanKind::Internal => "internal",
                SpanKind::Server => "server",
                SpanKind::Client => "client",
                SpanKind::Producer => "producer",
                SpanKind::Consumer => "consumer",
            }),
            false,
        ),
        (
            "start_time",
            Arc::new(TimestampNanosecondArray::from(starts).with_timezone("UTC")),
            false,
        ),
        (
            "end_time",
            Arc::new(TimestampNanosecondArray::from(ends).with_timezone("UTC")),
            false,
        ),
        ("duration_ns", Arc::new(Int64Array::from(durations)), false),
        (
            "status_code",
            text(|s| match s.status {
                Status::Unset => "unset",
                Status::Ok => "ok",
                Status::Error { .. } => "error",
            }),
            false,
        ),
        (
            "status_message",
            Arc::new(StringArray::from_iter(spans.iter().map(
                |s| match &s.status {
                    Status::Error { description } => Some(description.as_ref()),
                    _ => None,
                },
            ))),
            true,
        ),
        (
            "service_name",
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                &service, len,
            ))),
            false,
        ),
        (
            "scope_name",
            text(|s| s.instrumentation_scope.name()),
            false,
        ),
    ];
    let (mut fields, mut arrays): (Vec<_>, Vec<_>) = columns
        .into_iter()
        .map(|(name, array, nullable)| {
            (Field::new(name, array.data_type().clone(), nullable), array)
        })
        .unzip();

    // UPSTREAM(W3): VariantArrayBuilder produces unshredded columns. Builder
    // support for a shredding schema would allow typed metric columns here.
    let mut attrs = VariantArrayBuilder::new(len);
    let mut events = VariantArrayBuilder::new(len);
    let mut links = VariantArrayBuilder::new(len);
    let mut resources = VariantArrayBuilder::new(len);
    for span in spans {
        attributes(attrs.new_object(), &span.attributes)?;
        attributes(resources.new_object(), &resource_attributes)?;

        let mut list = events.new_list();
        for event in &span.events.events {
            let mut obj = list.new_object();
            obj.insert("name", event.name.as_ref());
            obj.insert("time", nanos(event.timestamp)?);
            attributes(obj.new_object("attributes"), &event.attributes)?;
            obj.finish();
        }
        list.finish();

        let mut list = links.new_list();
        for link in &span.links.links {
            let mut obj = list.new_object();
            obj.insert(
                "trace_id",
                link.span_context.trace_id().to_string().as_str(),
            );
            obj.insert("span_id", link.span_context.span_id().to_string().as_str());
            attributes(obj.new_object("attributes"), &link.attributes)?;
            obj.finish();
        }
        list.finish();
    }
    for (name, builder) in [
        ("attributes", attrs),
        ("events", events),
        ("links", links),
        ("resource", resources),
    ] {
        let array = builder.build();
        fields.push(array.field(name));
        arrays.push(Arc::new(array.into_inner()));
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}
