use std::sync::Arc;

use datafusion::error::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::cache::cache_manager::CacheManager;
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::object_store::ObjectStore;
use datafusion::prelude::*;
use datafusion_cli::catalog::DynamicObjectStoreCatalog;
use datafusion_cli::functions::{
    ListFilesCacheFunc, MetadataCacheFunc, ParquetFileMetadataFunc, ParquetMetadataFunc,
    ParquetPageIndexFunc, StatisticsCacheFunc,
};
use datafusion_cli::object_storage::instrumented::InstrumentedObjectStoreRegistry;
use datafusion_tracing::{
    InstrumentationOptions, RuleInstrumentationOptions, instrument_rules_with_info_spans,
    instrument_with_info_spans,
};
use instrumented_object_store::instrument_object_store;
use parquet_tracing_object_store::{ParquetTracingStore, RangeCache};
use url::Url;

pub fn session(
    stores: Arc<InstrumentedObjectStoreRegistry>,
    ranges: Arc<RangeCache>,
) -> Result<SessionContext> {
    let mut builder = RuntimeEnvBuilder::new();
    let inner = CacheManager::try_new(&builder.cache_manager)?.get_file_metadata_cache();
    builder.cache_manager.file_metadata_cache = Some(ranges.observe_puts(inner));
    let mut runtime = builder.build()?;
    let traced_stores = TracedStores { stores, ranges };
    runtime.object_store_registry = Arc::new(traced_stores);
    let config = SessionConfig::new().with_information_schema(true);
    let builder = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(Arc::new(runtime))
        .with_default_features();

    // Instrument the final physical plan, after the default optimizer rules.
    // UPSTREAM(W6): datafusion-tracing records metrics via Display. TRACING.md
    // casts counts through VARCHAR until upstream emits typed numeric fields.
    let options = InstrumentationOptions::builder()
        .record_metrics(true)
        .build();
    let state = builder
        .with_physical_optimizer_rule(instrument_with_info_spans!(options: options))
        .build();
    let state = instrument_rules_with_info_spans!(options: RuleInstrumentationOptions::phase_only(), state: state);
    let mut ctx = SessionContext::new_with_state(state).enable_url_table();
    ctx.register_catalog_list(Arc::new(DynamicObjectStoreCatalog::new(
        ctx.state().catalog_list().clone(),
        ctx.state_weak_ref(),
    )));
    // UPSTREAM(W8): datafusion-cli registers these individually in its binary.
    // A public registration function would keep embedded CLIs in sync.
    ctx.register_udtf("parquet_metadata", Arc::new(ParquetMetadataFunc {}));
    ctx.register_udtf(
        "parquet_file_metadata",
        Arc::new(ParquetFileMetadataFunc {}),
    );
    ctx.register_udtf("parquet_page_index", Arc::new(ParquetPageIndexFunc {}));
    let cache = &ctx.runtime_env().cache_manager;
    ctx.register_udtf(
        "metadata_cache",
        Arc::new(MetadataCacheFunc::new(cache.clone())),
    );
    ctx.register_udtf(
        "statistics_cache",
        Arc::new(StatisticsCacheFunc::new(cache.clone())),
    );
    ctx.register_udtf(
        "list_files_cache",
        Arc::new(ListFilesCacheFunc::new(cache.clone())),
    );
    datafusion_variant::register_all(&mut ctx)?;
    Ok(ctx)
}

/// Wrap at lookup so stores registered later by the dynamic catalog are traced too.
#[derive(Debug)]
struct TracedStores {
    stores: Arc<InstrumentedObjectStoreRegistry>,
    ranges: Arc<RangeCache>,
}

impl ObjectStoreRegistry for TracedStores {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.stores.register_store(url, store)
    }

    fn deregister_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        self.stores.deregister_store(url)
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        // UPSTREAM(W10): A request-span annotation hook could put parquet_info
        // directly on the outer span. For now emit a child while it is active.
        let root = format!(
            "{}://{}",
            url.scheme(),
            &url[url::Position::BeforeHost..url::Position::AfterPort]
        );
        let store = ParquetTracingStore::with_range_cache(
            self.stores.get_store(url)?,
            Arc::clone(&self.ranges),
            root,
        );
        Ok(instrument_object_store(Arc::new(store), url.scheme()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cli_table_functions_inspect_parquet_and_session_caches() -> anyhow::Result<()> {
        use datafusion::dataframe::DataFrameWriteOptions;

        let dir = tempfile::tempdir()?;
        let ctx = session(
            Arc::default(),
            Arc::new(RangeCache::new(crate::RANGE_CACHE_CAPACITY)),
        )?;
        let path = dir.path().join("sample.parquet");
        ctx.sql("SELECT 42 AS value")
            .await?
            .write_parquet(
                path.to_str().unwrap(),
                DataFrameWriteOptions::new().with_single_file_output(true),
                None,
            )
            .await?;
        ctx.read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
            .await?
            .collect()
            .await?;
        let rows = ctx
            .sql("SELECT path FROM metadata_cache() WHERE metadata_size_bytes > 0")
            .await?
            .collect()
            .await?;
        assert_eq!(rows.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
        let filename = path.to_str().unwrap().replace('\'', "''");
        for function in [
            "parquet_metadata",
            "parquet_file_metadata",
            "parquet_page_index",
        ] {
            let rows = ctx
                .sql(&format!("SELECT * FROM {function}('{filename}')"))
                .await?
                .collect()
                .await?;
            assert_eq!(
                rows.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                1,
                "{function}"
            );
        }
        for function in ["statistics_cache", "list_files_cache"] {
            ctx.sql(&format!("SELECT path FROM {function}()"))
                .await?
                .collect()
                .await?;
        }
        Ok(())
    }
}
