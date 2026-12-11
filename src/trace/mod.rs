mod encode;
mod exporter;
pub mod replay;

use std::path::PathBuf;

use anyhow::Result;
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::{
    BatchConfigBuilder, BatchSpanProcessor, SdkTracerProvider, SpanExporter,
};
use tracing::level_filters::LevelFilter;
use tracing_subscriber::prelude::*;
use tracing_subscriber::{Registry, reload};

use self::exporter::ParquetExporter;

/// The exporters and filter that control span capture for one aaldb session.
pub struct Tracing {
    provider: SdkTracerProvider,
    parquet: ParquetExporter,
    filter: reload::Handle<LevelFilter, Registry>,
}

fn processor(exporter: impl SpanExporter + 'static) -> BatchSpanProcessor {
    let config = BatchConfigBuilder::default()
        .with_max_queue_size(65_536)
        .build();
    BatchSpanProcessor::builder(exporter)
        .with_batch_config(config)
        .build()
}

impl Tracing {
    pub fn start(dir: PathBuf, otlp: bool, enabled: bool) -> Result<Self> {
        let resource = Resource::builder().with_service_name("aaldb").build();
        let parquet = ParquetExporter::new(dir);
        let mut builder = SdkTracerProvider::builder()
            .with_resource(resource)
            .with_span_processor(processor(parquet.clone()));
        if otlp {
            let exporter = opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .build()?;
            builder = builder.with_span_processor(processor(exporter));
        }
        let provider = builder.build();
        let telemetry = tracing_opentelemetry::layer().with_tracer(provider.tracer("aaldb"));
        let (level, filter) = reload::Layer::new(if enabled {
            LevelFilter::INFO
        } else {
            LevelFilter::OFF
        });
        tracing_subscriber::registry()
            .with(level)
            .with(telemetry)
            .try_init()?;
        Ok(Self {
            provider,
            parquet,
            filter,
        })
    }

    /// Switch span creation for all exporters without replacing the SQL session.
    pub fn toggle(&self) -> Result<bool> {
        let enabled = self
            .filter
            .with_current(|level| *level == LevelFilter::OFF)?;
        self.filter.reload(if enabled {
            LevelFilter::INFO
        } else {
            LevelFilter::OFF
        })?;
        Ok(enabled)
    }

    pub async fn flush(&self) -> Result<()> {
        let provider = self.provider.clone();
        let parquet = self.parquet.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let drained = provider.force_flush();
            parquet.publish();
            Ok(drained?)
        })
        .await?
    }

    pub fn shutdown(self) -> Result<()> {
        Ok(self.provider.shutdown()?)
    }
}
