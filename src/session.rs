//! The one place a `FlareDB` query session is assembled.
//!
//! The server, the HTTP API and the tests all call
//! [`build_session`], so a change to the session wiring (config, optimizer
//! rule, query planner, HLL UDAF, S3 store) happens once and every test
//! exercises what the server runs.

use std::sync::Arc;

use anyhow::Context as _;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::object_storage::ObjectStorageConfig;
use crate::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

/// The engine's parts that make up one query session.
pub struct SessionParts {
    /// Session config. The caller adds its own extensions (admission, caches,
    /// worker read hooks) to the default `FlareDB` config before building.
    pub config: SessionConfig,
    /// Runtime environment (memory pool, disk manager). `None` uses
    /// `DataFusion`'s default runtime.
    pub runtime_env: Option<Arc<RuntimeEnv>>,
    pub optimizer: StarTreeOptimizer,
    pub query_planner: StarTreeQueryPlanner,
    /// S3 store to register for `s3://{bucket}/` reads, when one is configured.
    pub object_store: Option<Arc<ObjectStorageConfig>>,
}

impl std::fmt::Debug for SessionParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionParts")
            .field("has_runtime_env", &self.runtime_env.is_some())
            .field("has_object_store", &self.object_store.is_some())
            .finish_non_exhaustive()
    }
}

impl SessionParts {
    /// Parts with the default `FlareDB` session config carrying the writer's
    /// sink (admission loads owned tables through it), `DataFusion`'s default
    /// runtime and no object store.
    #[must_use]
    pub fn new(
        optimizer: StarTreeOptimizer,
        query_planner: StarTreeQueryPlanner,
        sink: Arc<crate::iceberg_sink::IcebergSink>,
    ) -> Self {
        Self {
            config: crate::default_session_config().with_extension(sink),
            runtime_env: None,
            optimizer,
            query_planner,
            object_store: None,
        }
    }
}

/// Build a `SessionContext` with the `FlareDB` optimizer rule, query planner,
/// HLL UDAF and (when given) the S3 object store.
///
/// # Errors
/// Returns an error if the S3 object store cannot be registered.
pub fn build_session(parts: SessionParts) -> anyhow::Result<SessionContext> {
    let SessionParts {
        config,
        runtime_env,
        optimizer,
        query_planner,
        object_store,
    } = parts;
    let mut builder = SessionStateBuilder::new()
        .with_config(config.with_information_schema(true))
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_query_planner(Arc::new(query_planner));
    if let Some(runtime_env) = runtime_env {
        builder = builder.with_runtime_env(runtime_env);
    }
    let ctx = SessionContext::new_with_state(builder.build());
    ctx.register_udaf(crate::udaf::distinctcounthll_udaf_owned());
    if let Some(store) = object_store {
        crate::register_s3_object_store(&ctx, &store)
            .context("failed to register S3 object store")?;
    }
    Ok(ctx)
}
