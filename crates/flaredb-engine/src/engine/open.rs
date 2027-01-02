//! [`Engine`]: one open database.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::Schema;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionContext;

use super::indexes::{self, StarTreeSet};
use super::notice::Notices;
use super::streaming::{self, IngestionRequest};
use super::{
    EngineState, IndexCaches, StorageWiring, config_files, drop, recovery, spawn_task_monitor,
    startup, tables,
};
use crate::catalog::Catalog;
use crate::file_load::{LoadProgress, load_files};
use crate::health::{HealthRegistry, RecoveryRegistry, TaskHealthRegistry};
use crate::iceberg_sink::{IcebergSink, IcebergSinkConfig};
use crate::indexer::IndexerStatus;
use crate::ingestion::transform::TransformConfig;
use crate::merge::MergeConfig;
use crate::object_storage::ObjectStorageConfig;
use crate::schema_provider::OlapSchema;
use crate::star_tree::StarTreeConfig;
use crate::table_config::TableConfig;
use crate::table_settings::TableSettings;
use crate::write::{SegmentLimits, StreamConnector, TableWriter};

/// The most the Parquet footer cache starts with.
const MAX_FOOTER_CACHE_BYTES: usize = 512 * 1024 * 1024;

/// The size of the `DataFusion` file metadata cache (Parquet footers and page
/// indexes): 10% of the shared memory limit, at most 512 MiB. It is a ceiling
/// outside the shared pool, in the headroom the limit leaves.
fn footer_cache_bytes(memory_limit: usize) -> usize {
    (memory_limit / 10).min(MAX_FOOTER_CACHE_BYTES)
}

/// The default size of the decoded column cache: a fifth of the memory limit.
#[must_use]
pub const fn default_column_cache_bytes(memory_limit: usize) -> usize {
    memory_limit / 5
}

/// The shared memory limit and how it was chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryBudget {
    pub bytes: usize,
    pub source: &'static str,
}

impl MemoryBudget {
    /// The default limit: 75% of the memory this process can use.
    ///
    /// # Errors
    /// The machine's memory cannot be detected.
    pub fn detect() -> Result<Self> {
        let detected = crate::system_memory::detect()?;
        // 75%, in integer math.
        Ok(Self {
            bytes: detected.bytes - detected.bytes / 4,
            source: detected.source,
        })
    }
}

/// The Iceberg catalog every saved segment is committed to.
#[derive(Debug, Clone)]
pub enum IcebergCatalog {
    /// The file catalog, its warehouse at `warehouse` (a local directory or
    /// `s3://bucket/prefix`) or, without one, inside the data directory.
    File { warehouse: Option<String> },
    /// A REST catalog. It needs the S3 object store.
    Rest { uri: String, warehouse: String },
}

/// How to open a database. [`EngineOptions::new`] gives the settings the server
/// runs with when no flag is given.
#[derive(Debug, Clone)]
pub struct EngineOptions {
    /// Where everything local is kept. Created if it does not exist.
    pub data_dir: PathBuf,
    /// The shared memory limit; [`MemoryBudget::detect`] when not set.
    pub memory_limit: Option<MemoryBudget>,
    /// The decoded column cache; a fifth of the memory limit when not set.
    pub column_cache_bytes: Option<usize>,
    /// The limit all upsert key maps share; derived from the memory limit when
    /// not set.
    pub upsert_key_bytes: Option<usize>,
    pub index_cache_bytes: usize,
    pub inverted_cache_bytes: usize,
    pub bloom_cache_bytes: usize,
    pub object_store: Option<ObjectStorageConfig>,
    pub iceberg_catalog: IcebergCatalog,
    /// The namespace tables are created in.
    pub iceberg_namespace: String,
    /// The prefix, in the object store, of star-tree indexes over foreign
    /// Iceberg tables.
    pub iceberg_index_prefix: String,
    /// A directory of JSON table configs applied on open.
    pub load_tables: Option<PathBuf>,
    /// Replaces the Kafka brokers of every table config in `load_tables`.
    pub brokers: Option<String>,
    /// What runs the streams tables declare. Without one, no table streams:
    /// a program writes its own rows with [`Engine::open_writer`].
    pub stream_connector: Option<Arc<dyn StreamConnector>>,
    pub notices: Notices,
}

impl EngineOptions {
    #[must_use]
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            memory_limit: None,
            column_cache_bytes: None,
            upsert_key_bytes: None,
            index_cache_bytes: 256 << 20,
            inverted_cache_bytes: 256 << 20,
            bloom_cache_bytes: 64 << 20,
            object_store: None,
            iceberg_catalog: IcebergCatalog::File { warehouse: None },
            iceberg_namespace: "flaredb".to_owned(),
            iceberg_index_prefix: "flaredb-iceberg-startree".to_owned(),
            load_tables: None,
            brokers: None,
            stream_connector: None,
            notices: Notices::default(),
        }
    }
}

/// Open the sink every writer seals through.
///
/// # Errors
/// The catalog cannot be reached or opened, or a REST catalog has no object
/// store.
pub async fn open_iceberg_sink(
    catalog: &IcebergCatalog,
    namespace: &str,
    data_dir: &Path,
    object_store: Option<&ObjectStorageConfig>,
) -> Result<Arc<IcebergSink>> {
    let sink = match catalog {
        IcebergCatalog::Rest { uri, warehouse } => {
            let store =
                object_store.context("the Iceberg REST sink requires the S3 object store")?;
            let sink = IcebergSink::connect(&IcebergSinkConfig {
                catalog_name: "flaredb-owned".to_owned(),
                uri: uri.clone(),
                warehouse: warehouse.clone(),
                namespace: namespace.to_owned(),
                object_store: store.clone(),
            })
            .await
            .context("failed to connect the owned Iceberg sink")?;
            tracing::info!(
                %uri,
                %warehouse,
                %namespace,
                "Iceberg REST sink configured for seal commits"
            );
            sink
        }
        IcebergCatalog::File { warehouse } => {
            let sink = IcebergSink::open_writer_warehouse(
                data_dir,
                warehouse.as_deref(),
                namespace,
                object_store,
            )
            .await
            .context("failed to open the Iceberg file catalog")?;
            tracing::info!(
                warehouse = warehouse.as_deref().unwrap_or("<data-dir>/warehouse"),
                %namespace,
                "Iceberg file catalog configured for seal commits"
            );
            sink
        }
    };
    Ok(Arc::new(sink))
}

/// One open database: its tables, the session that queries them, and the
/// background work they need.
///
/// [`Engine::open`] brings back every table and its saved rows. Ingestion and
/// index builds that were interrupted restart with [`Engine::resume`], and
/// [`Engine::shutdown`] saves what is still in memory.
///
/// Must be opened and used inside a multi-thread tokio runtime.
#[derive(Debug)]
pub struct Engine {
    ctx: SessionContextDebug,
    data_dir: PathBuf,
    catalog: Arc<RwLock<Catalog>>,
    state: EngineState,
}

/// `SessionContext` has no `Debug`.
struct SessionContextDebug(SessionContext);

impl std::fmt::Debug for SessionContextDebug {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionContext")
    }
}

impl Engine {
    /// Open the database in `options.data_dir`: apply its table configs, then
    /// rebuild every table's saved state from Iceberg. It returns once that is
    /// done, and every table that could be rebuilt is then queryable. No
    /// ingestion is started: an upsert table with a stream that is not stopped
    /// (one created since opening included) refuses [`Engine::open_writer`]
    /// until [`Engine::resume`] is called.
    ///
    /// # Errors
    /// The data directory, the Iceberg catalog or the memory settings cannot be
    /// used, or the saved state cannot be read.
    #[allow(clippy::too_many_lines)]
    pub async fn open(options: EngineOptions) -> Result<Self> {
        // A bad ingestion override fails before any table reads it.
        crate::ingestion::config::validate_environment()?;
        let EngineOptions {
            data_dir: requested_dir,
            memory_limit,
            column_cache_bytes,
            upsert_key_bytes,
            index_cache_bytes,
            inverted_cache_bytes,
            bloom_cache_bytes,
            object_store,
            iceberg_catalog,
            iceberg_namespace,
            iceberg_index_prefix,
            load_tables,
            brokers,
            stream_connector,
            notices,
        } = options;

        std::fs::create_dir_all(&requested_dir).with_context(|| {
            format!(
                "failed to create data directory: {}",
                requested_dir.display()
            )
        })?;
        let data_dir = requested_dir.canonicalize().with_context(|| {
            format!(
                "failed to resolve data directory: {}",
                requested_dir.display()
            )
        })?;

        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let health_registry: HealthRegistry = Arc::new(RwLock::new(HashMap::new()));
        let task_health: TaskHealthRegistry = Arc::new(RwLock::new(HashMap::new()));
        // Seeded once the catalog has been built from Iceberg (FLA-121).
        let recovery_registry = crate::health::new_recovery_registry();

        let inverted_cache = Arc::new(crate::index_cache::InvertedIndexCache::new(
            inverted_cache_bytes,
        ));
        tracing::info!(
            inverted_cache_mb = inverted_cache_bytes / (1024 * 1024),
            "Inverted index LRU cache configured"
        );
        let bloom_cache = Arc::new(crate::index_cache::BloomFilterCache::new(bloom_cache_bytes));
        tracing::info!(
            bloom_cache_mb = bloom_cache_bytes / (1024 * 1024),
            "Bloom filter LRU cache configured"
        );
        let range_cache = Arc::new(crate::index_cache::RangeIndexCache::new(256 * 1024 * 1024));

        let memory_budget = match memory_limit {
            Some(budget) => budget,
            None => MemoryBudget::detect()?,
        };
        let memory_limit_bytes = memory_budget.bytes;
        anyhow::ensure!(
            memory_limit_bytes > 0,
            "the memory limit must be greater than zero"
        );
        let column_cache_bytes =
            column_cache_bytes.unwrap_or_else(|| default_column_cache_bytes(memory_limit_bytes));
        anyhow::ensure!(
            column_cache_bytes <= memory_limit_bytes,
            "the column cache must not exceed the memory limit"
        );
        let upsert_key_bytes = upsert_key_bytes
            .unwrap_or_else(|| crate::upsert::key_store::default_budget_bytes(memory_limit_bytes));
        anyhow::ensure!(
            upsert_key_bytes <= memory_limit_bytes,
            "the upsert key memory must not exceed the memory limit"
        );
        let footer_cache_bytes = footer_cache_bytes(memory_limit_bytes);
        let shared_pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(
            memory_limit_bytes,
        ));
        let memory_pool = Arc::clone(&shared_pool) as Arc<dyn MemoryPool>;
        // The store directory is deleted and rebuilt from Iceberg at every start.
        let upsert_key_store = crate::upsert::key_store::UpsertKeyStore::open(
            &data_dir.join("upsert-keys"),
            upsert_key_bytes,
            &memory_pool,
        )?;
        let column_cache = crate::column_cache::DecodedColumnCache::with_memory_pool(
            column_cache_bytes,
            shared_pool,
            const { std::num::NonZeroUsize::new(16).unwrap() },
        );
        tracing::info!(
            memory_limit_bytes,
            column_cache_bytes,
            upsert_key_bytes,
            footer_cache_bytes,
            memory_limit_from = memory_budget.source,
            "Shared memory pool sized; the column cache and upsert key store are used from it, the Parquet footer cache is outside it"
        );

        let object_store = object_store.map(Arc::new);
        // The catalog-backed scan path is S3-aware: segments carry their
        // parquet_location and store config so remote Parquet resolves.
        let olap_schema = OlapSchema::new(
            Arc::clone(&catalog),
            Arc::clone(&inverted_cache),
            Arc::clone(&bloom_cache),
            Some(Arc::clone(&range_cache)),
        )
        .with_object_store_config(object_store.clone())
        .with_recovery_registry(Arc::clone(&recovery_registry));

        let iceberg_sink = open_iceberg_sink(
            &iceberg_catalog,
            &iceberg_namespace,
            &data_dir,
            object_store.as_deref(),
        )
        .await?;

        let index_cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(
            index_cache_bytes,
        ));
        tracing::info!(
            index_cache_mb = index_cache_bytes / (1024 * 1024),
            "Star-tree index LRU cache configured"
        );

        let mut state = EngineState::new(
            &catalog,
            &data_dir,
            health_registry,
            Arc::clone(&task_health),
            StorageWiring {
                object_store_config: object_store.clone(),
                iceberg_sink,
                upsert_key_store,
                memory_pool: Arc::clone(&memory_pool),
            },
            IndexCaches {
                // A live table's segment handles serve both its scans and its
                // index-answered queries.
                star_tree: Arc::clone(&index_cache),
                inverted: inverted_cache,
                bloom: bloom_cache,
                range: Some(range_cache),
            },
        );
        state.notices = notices;
        state.stream_connector = stream_connector;
        state.ingestion_memory_pool = Some(Arc::clone(&memory_pool));
        tracing::info!(
            "Ingestion segment memory is reserved per table from the shared pool (partitions x 2 x max_segment_bytes for the segment and its dictionary capture during a seal, plus sorted chunks for an unordered sort column); each partition's Kafka client buffers (its read-ahead and any compressed batch unpacked whole) are outside the pool in the --memory-limit headroom; what the upsert primary-key store holds (limited by --upsert-key-memory) and the validity bitmaps are counted as they grow; segments kept alive by readers' snapshots after a seal are unaccounted; an index build counts what it holds while it runs"
        );
        if column_cache_bytes > 0 {
            state.set_decoded_column_cache(Arc::clone(&column_cache));
        }
        // The validity-bitmap registry (populated by recovery) is shared with
        // the native-scan provider, so a bare `SELECT *` on an upsert table
        // excludes invalidated rows.
        let olap_schema = olap_schema.with_bitmap_registry(Arc::clone(&state.bitmap_registry));
        state.recovery = recovery_registry;

        // The config files' tables, then every table's sealed state (and, for
        // an upsert table, its key index and validity) from Iceberg, before any
        // query is served.
        recovery::prepare_committed_state(
            load_tables.as_deref(),
            brokers.as_deref(),
            &data_dir,
            &catalog,
            &state,
        )
        .await?;

        // Nothing reads the local state older versions left behind:
        // `reader-retirement/` and `reader-pending-drops/`. The catalog above is
        // loaded from Iceberg, so a table that is still there stays.
        crate::storage_drop::delete_legacy_retirement_dirs(&data_dir)?;

        // The foreign-Iceberg star-tree registry is shared by the optimizer and
        // the segment source. Its index store is FlareDB's own bucket, never the
        // user's data bucket.
        let iceberg_registry = Arc::clone(&state.iceberg_startree_registry);
        if let Some(ref s3_config) = object_store {
            iceberg_registry
                .set_index_store(Arc::clone(s3_config), &iceberg_index_prefix)
                .context("failed to configure Iceberg star-tree index store")?;
        }
        // Spilled query files stay inside the data directory, whose lock the
        // upsert key store above holds: what a killed server left is removed.
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&memory_pool))
            .with_metadata_cache_limit(footer_cache_bytes)
            .with_disk_manager_builder(crate::query_tmp::prepare(&data_dir)?)
            .build_arc()
            .context("failed to build DataFusion RuntimeEnv")?;
        let ctx = crate::session::build_server_session(crate::session::ServerSessionParts {
            config: crate::default_session_config(),
            runtime_env: Some(runtime_env),
            schema: olap_schema,
            catalog: Arc::clone(&catalog),
            data_dir: data_dir.clone(),
            index_cache,
            column_cache,
            sink: Arc::clone(&state.iceberg_sink),
            iceberg_registry,
            object_store: object_store.clone(),
        })?;
        if let Some(ref s3_config) = object_store {
            tracing::info!(
                endpoint = %s3_config.endpoint,
                bucket = %s3_config.bucket,
                "S3 object storage configured"
            );
        }

        // Files saved or left unmerged before this start.
        for table in catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?
            .list_tables()
        {
            state.indexer.queue().request_maintenance(table);
        }
        state.indexer.start();
        if let Some(handle) = state.indexer.take_handle() {
            spawn_task_monitor("indexer", handle, &task_health);
        }

        Ok(Self {
            ctx: SessionContextDebug(ctx),
            data_dir,
            catalog,
            state,
        })
    }

    /// The session SQL queries run in.
    #[must_use]
    pub const fn session(&self) -> &SessionContext {
        &self.ctx.0
    }

    /// The database's tables, their settings and saved segments.
    #[must_use]
    pub const fn catalog(&self) -> &Arc<RwLock<Catalog>> {
        &self.catalog
    }

    /// The data directory, as an absolute path.
    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// The state of each table's ingestion.
    #[must_use]
    pub const fn ingestion_health(&self) -> &HealthRegistry {
        &self.state.health_registry
    }

    /// Failures of startup steps and background tasks.
    #[must_use]
    pub const fn task_health(&self) -> &TaskHealthRegistry {
        &self.state.task_health
    }

    /// Whether each table is ready, failed to start ingesting or unavailable.
    #[must_use]
    pub const fn recovery_status(&self) -> &RecoveryRegistry {
        &self.state.recovery
    }

    /// The parts the server's commands work on. Not part of the supported
    /// interface.
    pub fn parts(
        &mut self,
    ) -> (
        &SessionContext,
        &Path,
        &Arc<RwLock<Catalog>>,
        &mut EngineState,
    ) {
        (&self.ctx.0, &self.data_dir, &self.catalog, &mut self.state)
    }

    /// Restart the ingestion and index builds that were running when the
    /// database was last used. Saved rows are queryable before, during and after
    /// this. It returns once every stream has been started, which waits for the
    /// brokers of each in turn; a failure is recorded in [`Engine::task_health`]
    /// or the table's ingestion health, and reported.
    pub fn resume(&mut self) {
        let Self {
            ctx,
            data_dir,
            catalog,
            state,
        } = self;
        if let Err(e) = recovery::recover_ingestions(&ctx.0, data_dir, catalog, state) {
            startup::record_startup_error(
                &state.notices,
                &state.task_health,
                "ingestion-recovery",
                &e,
            );
        }
        if let Err(e) = recovery::recover_indexes(catalog, data_dir, state) {
            state
                .notices
                .warn(format_args!("Index recovery error (continuing): {e:#}"));
        }
    }

    /// Create an empty table.
    ///
    /// # Errors
    /// The name is taken or a setting is invalid.
    pub async fn create_table(
        &mut self,
        name: &str,
        schema: &Schema,
        settings: TableSettings,
    ) -> Result<()> {
        tables::ensure_has_fields(schema)?;
        tables::create_table_with_key_index(
            &self.catalog,
            &self.state.iceberg_sink,
            &self.state.pk_index_registry,
            name,
            schema,
            settings,
        )
        .await
    }

    /// Create the table a config describes and start its ingestion, if any.
    ///
    /// # Errors
    /// The config is invalid, the table exists, or ingestion cannot start.
    pub async fn apply_table_config(&mut self, config: &TableConfig) -> Result<()> {
        let applied = config_files::apply_parsed_table_config(
            &self.ctx.0,
            config,
            &self.data_dir,
            &self.catalog,
            &mut self.state,
        )
        .await;
        self.state.indexer.cancel_stale_jobs();
        applied
    }

    /// Load a file, a directory or a glob into a table and return the number of
    /// rows. `progress` hears of each piece and file as it is saved.
    ///
    /// # Errors
    /// A file cannot be read or does not fit the table, or saving fails.
    pub async fn load(
        &mut self,
        path: &str,
        table: &str,
        progress: impl FnMut(&LoadProgress<'_>),
    ) -> Result<usize> {
        self.state
            .ensure_rebuilt(table, "call `stop_ingestion` or `start_ingestion` for it")?;
        load_files(
            &self.catalog,
            &self.data_dir,
            path,
            table,
            &self.state.iceberg_sink,
            &self.state.load_registries(table),
            progress,
        )
        .await
    }

    /// Set a table's star-tree index and queue the builds it needs.
    ///
    /// # Errors
    /// The table does not exist or the config does not fit its schema.
    pub async fn set_star_tree(
        &mut self,
        table: &str,
        config: StarTreeConfig,
    ) -> Result<StarTreeSet> {
        let set = indexes::set_star_tree(
            &self.catalog,
            &self.state.iceberg_sink,
            table,
            config,
            &self.state.indexer,
        )
        .await;
        self.state.indexer.cancel_stale_jobs();
        set
    }

    /// Remove a table's star-tree index. Returns the number of indexed segments.
    ///
    /// # Errors
    /// The table does not exist or the change cannot be saved.
    pub async fn drop_star_tree(&mut self, table: &str) -> Result<usize> {
        let dropped = indexes::drop_star_tree(
            &self.catalog,
            &self.state.iceberg_sink,
            table,
            &self.state.indexer,
        )
        .await;
        self.state.indexer.cancel_stale_jobs();
        dropped
    }

    /// Set a table's inverted-index columns. Returns the builds queued.
    ///
    /// # Errors
    /// The table or a column does not exist, or the change cannot be saved.
    pub async fn set_inverted(&mut self, table: &str, columns: &[String]) -> Result<usize> {
        let set = indexes::set_inverted(
            &self.catalog,
            &self.state.iceberg_sink,
            &self.data_dir,
            table,
            columns,
            &self.state.indexer,
        )
        .await;
        self.state.indexer.cancel_stale_jobs();
        set
    }

    /// Remove a table's inverted indexes.
    ///
    /// # Errors
    /// The table does not exist or the change cannot be saved.
    pub async fn clear_inverted(&mut self, table: &str) -> Result<()> {
        let cleared = indexes::clear_inverted(&self.catalog, &self.state.iceberg_sink, table).await;
        self.state.indexer.cancel_stale_jobs();
        cleared
    }

    /// Set a table's bloom-filter columns.
    ///
    /// # Errors
    /// The table or a column does not exist, or the change cannot be saved.
    pub async fn set_bloom(&mut self, table: &str, columns: &[String]) -> Result<()> {
        let set = indexes::set_bloom(&self.catalog, &self.state.iceberg_sink, table, columns).await;
        self.state.indexer.cancel_stale_jobs();
        set
    }

    /// Remove a table's bloom filters.
    ///
    /// # Errors
    /// The table does not exist or the change cannot be saved.
    pub async fn clear_bloom(&mut self, table: &str) -> Result<()> {
        let cleared = indexes::clear_bloom(&self.catalog, &self.state.iceberg_sink, table).await;
        self.state.indexer.cancel_stale_jobs();
        cleared
    }

    /// Set the size a table's merged files stop at, for later merges; `None`
    /// is the default limits.
    ///
    /// # Errors
    /// The table does not exist or the change cannot be saved.
    pub async fn set_merge_config(
        &mut self,
        table: &str,
        config: Option<MergeConfig>,
    ) -> Result<()> {
        indexes::set_merge_config(&self.catalog, &self.state.iceberg_sink, table, config).await?;
        self.state.indexer.queue().request_maintenance(table);
        Ok(())
    }

    /// Set the columns derived from others as rows arrive.
    ///
    /// # Errors
    /// The table does not exist or the change cannot be saved.
    pub async fn set_transforms(
        &mut self,
        table: &str,
        transforms: Vec<TransformConfig>,
    ) -> Result<()> {
        let set =
            indexes::set_transforms(&self.catalog, &self.state.iceberg_sink, table, transforms)
                .await;
        self.state.indexer.cancel_stale_jobs();
        set
    }

    /// The progress of index builds, over all tables. Every build asked for has
    /// finished when `completed` reaches `total`; a failing one is retried and
    /// stays outstanding.
    #[must_use]
    pub fn index_status(&self) -> IndexerStatus {
        self.state.indexer.status()
    }

    /// Drop a table: stop its ingestion and delete its data.
    ///
    /// # Errors
    /// The table does not exist, or a step of the drop fails.
    pub async fn drop_table(&mut self, table: &str) -> Result<()> {
        let dropped = drop::drop_table_command(
            &self.ctx.0,
            &self.catalog,
            &self.data_dir,
            table,
            &mut self.state,
        )
        .await;
        self.state.indexer.cancel_stale_jobs();
        dropped
    }

    /// Open a table to write rows into it directly. The engine saves them on
    /// [`Engine::flush`], [`Engine::stop_ingestion`] and [`Engine::shutdown`],
    /// and whenever a write fills a segment; a segment's age limit is only
    /// acted on by a write.
    ///
    /// # Errors
    /// The table does not exist, is being written, is unavailable, has a stream
    /// still to be started by [`Engine::resume`] or does not fit the memory
    /// limit.
    pub async fn open_writer(
        &mut self,
        table: &str,
        source: &str,
        limits: SegmentLimits,
    ) -> Result<TableWriter> {
        let opened = streaming::open_writer(
            &self.ctx.0,
            &self.data_dir,
            &self.catalog,
            &mut self.state,
            table,
            source,
            limits,
        )
        .await;
        // It may first rebuild a table that a failed stop left unbuilt.
        self.state.indexer.cancel_stale_jobs();
        opened
    }

    /// Start, or resume, ingesting a Kafka topic into a table.
    ///
    /// # Errors
    /// The table is missing or already ingesting, or ingestion cannot start.
    pub async fn start_ingestion(&mut self, request: IngestionRequest<'_>) -> Result<()> {
        let started = streaming::start_ingestion(
            &self.ctx.0,
            &self.data_dir,
            &self.catalog,
            &mut self.state,
            request,
        )
        .await;
        // It may first rebuild a table that a failed stop left unbuilt.
        self.state.indexer.cancel_stale_jobs();
        started
    }

    /// Save what a table has taken in and stop its ingestion.
    ///
    /// Run it to completion: a call dropped part way can leave the table
    /// neither written nor marked stopped.
    ///
    /// # Errors
    /// The table is not ingesting, or its rows cannot be saved.
    pub async fn stop_ingestion(&mut self, table: &str) -> Result<()> {
        let stopped =
            streaming::handle_stop(table, &self.data_dir, &self.catalog, &mut self.state).await;
        // A failed stop rebuilds the table.
        self.state.indexer.cancel_stale_jobs();
        stopped
    }

    /// Save the rows a table's ingestion holds in memory.
    ///
    /// # Errors
    /// The table is not ingesting, or its rows cannot be saved.
    pub async fn flush(&mut self, table: &str) -> Result<()> {
        streaming::handle_flush(table, &self.data_dir, &self.catalog, &self.state).await
    }

    /// Stop ingestion, saving the rows in memory, and stop index builds.
    ///
    /// Run it to completion: a call dropped part way leaves rows that were not
    /// yet saved unsaved.
    pub async fn shutdown(&mut self) {
        startup::shutdown_state(&mut self.state).await;
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_footer_cache_is_ten_percent_of_the_memory_limit_up_to_512_mib() {
        const MIB: usize = 1024 * 1024;
        assert_eq!(super::footer_cache_bytes(256 * MIB), 256 * MIB / 10);
        assert_eq!(super::footer_cache_bytes(64 * 1024 * MIB), 512 * MIB);
    }
}
