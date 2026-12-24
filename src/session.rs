//! The one place a `FlareDB` query session is assembled.
//!
//! The server, the HTTP API and the tests all call
//! [`build_session`], so a change to the session wiring (config, optimizer
//! rule, query planner, HLL UDAF, S3 store) happens once and every test
//! exercises what the server runs.

use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use anyhow::Context as _;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::bitmap_registry::BitmapRegistry;
use crate::catalog::Catalog;
use crate::column_cache::DecodedColumnCache;
use crate::iceberg_sink::IcebergSink;
use crate::iceberg_startree::{IcebergSegmentSource, IcebergStarTreeRegistry};
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::object_storage::ObjectStorageConfig;
use crate::parquet_metadata_cache::ParquetMetadataCache;
use crate::query_exec::SegmentQueryPlanner;
use crate::schema_provider::OlapSchema;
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

/// What the server's query session is wired from: the storage handles and caches
/// the process owns.
pub struct ServerSessionParts {
    /// The base config (normally [`crate::default_session_config`]); the
    /// session's extensions are added to it here.
    pub config: SessionConfig,
    pub runtime_env: Option<Arc<RuntimeEnv>>,
    /// The `public` schema: every table the catalog holds.
    pub schema: OlapSchema,
    pub catalog: Arc<RwLock<Catalog>>,
    pub data_dir: PathBuf,
    pub index_cache: Arc<StarTreeIndexCache>,
    pub inverted_cache: Arc<InvertedIndexCache>,
    pub bloom_cache: Arc<BloomFilterCache>,
    pub range_cache: Arc<RangeIndexCache>,
    pub column_cache: Arc<DecodedColumnCache>,
    pub metadata_cache: Arc<ParquetMetadataCache>,
    pub sink: Arc<IcebergSink>,
    pub bitmap_registry: BitmapRegistry,
    /// Attached foreign catalogs and their star-trees.
    pub iceberg_registry: Arc<IcebergStarTreeRegistry>,
    pub object_store: Option<Arc<ObjectStorageConfig>>,
}

impl std::fmt::Debug for ServerSessionParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerSessionParts")
            .field("data_dir", &self.data_dir)
            .finish_non_exhaustive()
    }
}

/// Build the server's query session.
///
/// Wires the optimizer, the segment planner, their storage handles and the
/// `public` schema. The server and the query-path test harness both call this,
/// so a test plans a query the way the server does.
///
/// # Errors
/// Returns an error if the object store or the `public` schema cannot be
/// registered.
pub fn build_server_session(parts: ServerSessionParts) -> anyhow::Result<SessionContext> {
    let ServerSessionParts {
        config,
        runtime_env,
        schema,
        catalog,
        data_dir,
        index_cache,
        inverted_cache,
        bloom_cache,
        range_cache,
        column_cache,
        metadata_cache,
        sink,
        bitmap_registry,
        iceberg_registry,
        object_store,
    } = parts;
    let iceberg_source = Arc::new(IcebergSegmentSource::new(
        Arc::clone(&iceberg_registry),
        Arc::clone(&index_cache),
        data_dir.join("iceberg_startree_cache"),
    ));
    let optimizer =
        StarTreeOptimizer::new(Arc::clone(&catalog)).with_iceberg_registry(iceberg_registry);
    let mut planner = SegmentQueryPlanner::new(
        catalog,
        data_dir,
        index_cache,
        Some(inverted_cache),
        Some(bloom_cache),
        Some(range_cache),
    )
    .with_column_cache(Arc::clone(&column_cache))
    .with_metadata_cache(Arc::clone(&metadata_cache))
    .with_bitmap_registry(bitmap_registry)
    .with_iceberg_segment_source(iceberg_source);
    if let Some(store) = &object_store {
        planner = planner.with_object_store_config(Arc::clone(store));
    }
    let config = config
        .with_extension(sink)
        .with_extension(Arc::clone(&column_cache))
        .with_extension(
            crate::iceberg_startree::cache_hooks::WorkerIcebergReadHooks::extension(
                metadata_cache,
                column_cache,
            ),
        );
    let ctx = build_session(SessionParts {
        config,
        runtime_env,
        optimizer,
        query_planner: StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        },
        object_store,
    })?;
    ctx.catalog("datafusion")
        .context("default catalog not found")?
        .register_schema("public", Arc::new(schema))
        .context("failed to register OLAP schema")?;
    Ok(ctx)
}
