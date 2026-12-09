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

use self::exporter::ParquetExporter;

pub struct Tracing {
    provider: SdkTracerProvider,
    parquet: Option<ParquetExporter>,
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
    pub fn start(dir: Option<PathBuf>, otlp: bool) -> Result<Option<Self>> {
        if dir.is_none() && !otlp {
            return Ok(None);
        }
        let resource = Resource::builder().with_service_name("aaldb").build();
        let mut builder = SdkTracerProvider::builder().with_resource(resource);
        let parquet = dir.map(ParquetExporter::new);
        if let Some(exporter) = &parquet {
            builder = builder.with_span_processor(processor(exporter.clone()));
        }
        if otlp {
            let exporter = opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .build()?;
            builder = builder.with_span_processor(processor(exporter));
        }
        let provider = builder.build();
        let telemetry = tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("aaldb"))
            .with_filter(LevelFilter::INFO);
        tracing_subscriber::registry().with(telemetry).try_init()?;
        Ok(Some(Self { provider, parquet }))
    }

    pub async fn flush(&self) -> Result<()> {
        let provider = self.provider.clone();
        let parquet = self.parquet.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let drained = provider.force_flush();
            if let Some(exporter) = parquet {
                exporter.publish();
            }
            Ok(drained?)
        })
        .await?
    }

    pub fn shutdown(self) -> Result<()> {
        Ok(self.provider.shutdown()?)
    }
}
