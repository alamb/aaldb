use std::sync::Arc;

use datafusion::error::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::object_store::ObjectStore;
use datafusion::prelude::*;
use datafusion_cli::catalog::DynamicObjectStoreCatalog;
use datafusion_cli::object_storage::instrumented::InstrumentedObjectStoreRegistry;
use datafusion_tracing::{
    InstrumentationOptions, RuleInstrumentationOptions, instrument_rules_with_info_spans,
    instrument_with_info_spans,
};
use instrumented_object_store::instrument_object_store;
use url::Url;

pub fn session(
    traced: bool,
    stores: Arc<InstrumentedObjectStoreRegistry>,
) -> Result<SessionContext> {
    let registry: Arc<dyn ObjectStoreRegistry> = if traced {
        Arc::new(TracedStores(stores))
    } else {
        stores
    };
    let runtime = RuntimeEnvBuilder::new()
        .with_object_store_registry(registry)
        .build_arc()?;
    let config = SessionConfig::new().with_information_schema(true);
    let builder = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features();

    let state = if traced {
        // Instrument the final physical plan, after the default optimizer rules.
        // UPSTREAM(W6): datafusion-tracing records metrics via Display. TRACING.md
        // casts counts through VARCHAR until upstream emits typed numeric fields.
        let options = InstrumentationOptions::builder()
            .record_metrics(true)
            .build();
        let state = builder
            .with_physical_optimizer_rule(instrument_with_info_spans!(options: options))
            .build();
        instrument_rules_with_info_spans!(options: RuleInstrumentationOptions::phase_only(), state: state)
    } else {
        builder.build()
    };
    let mut ctx = SessionContext::new_with_state(state).enable_url_table();
    ctx.register_catalog_list(Arc::new(DynamicObjectStoreCatalog::new(
        ctx.state().catalog_list().clone(),
        ctx.state_weak_ref(),
    )));
    datafusion_variant::register_all(&mut ctx)?;
    Ok(ctx)
}

/// Wrap at lookup so stores registered later by the dynamic catalog are traced too.
#[derive(Debug)]
struct TracedStores(Arc<InstrumentedObjectStoreRegistry>);

impl ObjectStoreRegistry for TracedStores {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.0.register_store(url, store)
    }

    fn deregister_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        self.0.deregister_store(url)
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        Ok(instrument_object_store(
            self.0.get_store(url)?,
            url.scheme(),
        ))
    }
}
