// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Phase 5a: the stateless cold **READ replica** query engine.
//!
//! A read replica is a query-only node that serves an owned table's **committed
//! cold data** purely from the shared Iceberg catalog + the shared index store —
//! with **no local `catalog.json`**, no ingestion, and no mutable/hot tier. It is
//! the "spin up a node, copy the small index files, immediately query terabytes
//! in S3" differentiator: a fresh node hydrates its entire catalog from Iceberg
//! (schema + star-tree config + readiness rediscovered from the shared index
//! store) and answers `GROUP BY` aggregates from the owned Iceberg star-tree
//! (the Phase-4a cold path).
//!
//! This module is the single source of truth for building that engine: both the
//! `--read-replica` binary mode and the container e2e drive [`build_engine`], so
//! the test proves the exact code the binary runs (per the project's
//! query-path-is-a-first-class-test-requirement rule).

use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, ensure};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionContext;

use crate::cache_memory_pool::SharedCacheMemoryPool;
use crate::catalog::Catalog;
use crate::column_cache::DecodedColumnCache;
use crate::iceberg_sink::{IcebergSink, OWNED_CATALOG_NAME};
use crate::iceberg_startree::{IcebergSegmentSource, IcebergStarTreeRegistry};
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::object_storage::ObjectStorageConfig;
use crate::query_exec::SegmentQueryPlanner;
use crate::schema_provider::OlapSchema;
use crate::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use crate::topk_pushdown::TopKPushdown;
use futures::TryStreamExt as _;

/// Tuning knobs for a read-replica engine. Cache sizes mirror the writer's CLI
/// flags so a replica caches indexes the same way; `memory_limit_bytes == 0`
/// means run without a `DataFusion` memory pool.
#[derive(Debug, Clone)]
pub struct ReadReplicaConfig {
    /// Max bytes for the star-tree index LRU cache.
    pub index_cache_bytes: usize,
    /// Max bytes for the inverted index LRU cache.
    pub inverted_cache_bytes: usize,
    /// Max bytes for the bloom filter LRU cache.
    pub bloom_cache_bytes: usize,
    /// Max bytes for the range index LRU cache.
    pub range_cache_bytes: usize,
    /// Decoded column retention ceiling within the shared budget (0 = disabled).
    pub column_cache_bytes: usize,
    /// Shared query and decoded-column limit in bytes (0 = unbounded without caching).
    pub memory_limit_bytes: usize,
    /// Prefix for the **shared** star-tree index store.
    ///
    /// MUST match the writer's prefix (`FLAREDB_ICEBERG_INDEX_PREFIX`) or the
    /// replica cannot rediscover the committed star-tree artifacts and serves
    /// nothing.
    pub index_prefix: String,
}

/// A built read-replica engine.
///
/// Holds the `SessionContext` to serve queries against, plus the catalog
/// hydrated from Iceberg (handed to the HTTP `AppState` for `/health` +
/// `.tables` listing). The catalog has table schemas + configs but **empty**
/// local segment lists — committed cold data is served by the planner from the
/// owned Iceberg star-tree, never from local segment metadata.
pub struct ReadReplicaEngine {
    /// Query context wired with the Phase-4a cold-read planner path.
    pub ctx: SessionContext,
    /// In-memory catalog hydrated purely from Iceberg (no `catalog.json`).
    pub catalog: Arc<RwLock<Catalog>>,
}

// `SessionContext` does not implement `Debug`, so derive is impossible; the
// catalog is behind a lock we must not block on while formatting.
impl std::fmt::Debug for ReadReplicaEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadReplicaEngine").finish_non_exhaustive()
    }
}

impl ReadReplicaConfig {
    fn memory_resources(&self) -> Result<(Arc<DecodedColumnCache>, Arc<SharedCacheMemoryPool>)> {
        ensure!(
            self.column_cache_bytes == 0 || self.memory_limit_bytes > 0,
            "read-replica: decoded column caching requires a shared memory limit"
        );
        ensure!(
            self.column_cache_bytes <= self.memory_limit_bytes,
            "read-replica: column cache ceiling exceeds the shared memory limit"
        );
        let memory_pool = Arc::new(SharedCacheMemoryPool::new(
            if self.memory_limit_bytes == 0 {
                usize::MAX
            } else {
                self.memory_limit_bytes
            },
        ));
        let column_cache = DecodedColumnCache::with_memory_pool(
            self.column_cache_bytes,
            Arc::clone(&memory_pool),
            const { std::num::NonZeroUsize::new(16).unwrap() },
        );
        Ok((column_cache, memory_pool))
    }
}

fn build_replica_runtime(
    config: &ReadReplicaConfig,
    memory_pool: Arc<SharedCacheMemoryPool>,
) -> Result<Arc<datafusion::execution::runtime_env::RuntimeEnv>> {
    let runtime_builder = RuntimeEnvBuilder::new();
    let runtime_builder = if config.memory_limit_bytes > 0 {
        runtime_builder.with_memory_pool(memory_pool)
    } else {
        runtime_builder
    };
    let runtime_env = runtime_builder
        .build_arc()
        .context("read-replica: build DataFusion RuntimeEnv")?;
    Ok(runtime_env)
}

/// Build a stateless cold read-replica engine from a connected Iceberg sink.
///
/// Registers the owned catalog + shared index store on a fresh registry,
/// hydrates the catalog from Iceberg alone via
/// [`IcebergSink::hydrate_replica_catalog`], and wires the same Phase-4a planner
/// path the writer uses for committed cold reads. There is **no ingestion, no
/// recovery, and no mutable tier** — `data_dir` holds only the cached star-tree
/// artifacts (a pure cache, safe to evict).
///
/// # Errors
/// Registry registration, index-store configuration, catalog hydration, runtime
/// environment construction, or schema registration failures.
pub async fn build_engine(
    sink: &Arc<IcebergSink>,
    object_store_config: &Arc<ObjectStorageConfig>,
    data_dir: &Path,
    config: &ReadReplicaConfig,
) -> Result<ReadReplicaEngine> {
    let (column_cache, memory_pool) = config.memory_resources()?;
    // A fresh registry pointed at the SHARED index store: the owned catalog is
    // registered so the planner can resolve owned tables for cold reads, and the
    // index store is set so `hydrate_replica_catalog` can rediscover committed
    // star-tree artifacts (the artifact is the source of truth for readiness).
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    registry
        .register_catalog(
            OWNED_CATALOG_NAME,
            sink.catalog(),
            Some(Arc::clone(object_store_config)),
        )
        .context("read-replica: register owned Iceberg catalog for cold reads")?;
    registry
        .set_index_store(Arc::clone(object_store_config), &config.index_prefix)
        .context("read-replica: configure shared star-tree index store")?;

    // Per-segment upsert validity bitmaps (single-copy step 4.4b): hydration
    // loads each committed upsert segment's validity from the shared store into
    // this registry so the replica excludes dead rows on both the native-scan and
    // aggregation paths.
    let bitmap_registry = crate::bitmap_registry::new_bitmap_registry();
    let catalog = Arc::new(RwLock::new(
        sink.hydrate_replica_catalog(&registry, &bitmap_registry, data_dir)
            .await
            .context("read-replica: hydrate catalog from Iceberg")?,
    ));

    let index_cache = Arc::new(StarTreeIndexCache::new(config.index_cache_bytes));
    let inverted_cache = Arc::new(InvertedIndexCache::new(config.inverted_cache_bytes));
    let bloom_cache = Arc::new(BloomFilterCache::new(config.bloom_cache_bytes));
    let range_cache = Arc::new(RangeIndexCache::new(config.range_cache_bytes));
    let parquet_metadata_cache = Arc::new(
        crate::parquet_metadata_cache::ParquetMetadataCache::new(1024),
    );

    let olap_schema = OlapSchema::new(
        Arc::clone(&catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        Some(Arc::clone(&range_cache)),
        Arc::clone(&parquet_metadata_cache),
    )
    .with_object_store_config(Some(Arc::clone(object_store_config)))
    .with_bitmap_registry(bitmap_registry.clone());

    let iceberg_source = Arc::new(IcebergSegmentSource::new(
        Arc::clone(&registry),
        Arc::clone(&index_cache),
        data_dir.join("iceberg_startree_cache"),
    ));

    let optimizer =
        StarTreeOptimizer::new(Arc::clone(&catalog)).with_iceberg_registry(Arc::clone(&registry));
    let planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        data_dir.to_path_buf(),
        Arc::clone(&index_cache),
        Some(Arc::clone(&inverted_cache)),
        Some(Arc::clone(&bloom_cache)),
        Some(Arc::clone(&range_cache)),
    )
    .with_column_cache(Arc::clone(&column_cache))
    .with_metadata_cache(Arc::clone(&parquet_metadata_cache))
    .with_object_store_config(Arc::clone(object_store_config))
    .with_iceberg_segment_source(Arc::clone(&iceberg_source))
    .with_iceberg_sink(Arc::clone(sink))
    .with_bitmap_registry(bitmap_registry);

    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(planner)],
    };
    let admission = Arc::new(ReplicaAdmission {
        sink: Arc::clone(sink),
        registry: Arc::clone(&registry),
        data_dir: data_dir.to_path_buf(),
        inverted: Arc::clone(&inverted_cache),
        bloom: Arc::clone(&bloom_cache),
        range: Arc::clone(&range_cache),
        metadata: Arc::clone(&parquet_metadata_cache),
        store: Arc::clone(object_store_config),
        memory_pool: Arc::clone(&memory_pool),
        cache: tokio::sync::Mutex::new(std::collections::HashMap::new()),
        pk_cache: tokio::sync::Mutex::new(std::collections::HashMap::new()),
        pk_states: tokio::sync::Mutex::new(std::collections::HashMap::new()),
    });
    let session_config = crate::default_session_config()
        .with_information_schema(true)
        .with_extension(admission)
        .with_extension(Arc::clone(&column_cache));

    let runtime_env = build_replica_runtime(config, memory_pool)?;
    let session_config = with_worker_hooks(session_config, &parquet_metadata_cache, &column_cache);
    let builder = SessionStateBuilder::new()
        .with_config(session_config)
        .with_runtime_env(runtime_env)
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_physical_optimizer_rule(Arc::new(TopKPushdown))
        .with_query_planner(Arc::new(query_planner));
    let state = builder.build();

    let ctx = SessionContext::new_with_state(state);
    ctx.register_udaf(crate::udaf::distinctcounthll_udaf_owned());
    crate::register_s3_object_store(&ctx, object_store_config)
        .context("read-replica: register S3 object store")?;
    ctx.catalog("datafusion")
        .context("read-replica: default DataFusion catalog not found")?
        .register_schema("public", Arc::new(olap_schema))
        .context("read-replica: register OLAP schema")?;

    Ok(ReadReplicaEngine { ctx, catalog })
}

fn with_worker_hooks(
    config: datafusion::execution::config::SessionConfig,
    metadata: &Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
    columns: &Arc<DecodedColumnCache>,
) -> datafusion::execution::config::SessionConfig {
    config.with_extension(
        crate::iceberg_startree::cache_hooks::WorkerIcebergReadHooks::extension(
            Arc::clone(metadata),
            Arc::clone(columns),
        ),
    )
}

/// Fresh storage admission reuses immutable per-view preparation and the worker
/// caches. Each query has a separate catalog container; existing sessions stay intact.
pub struct ReplicaAdmission {
    sink: Arc<IcebergSink>,
    registry: Arc<IcebergStarTreeRegistry>,
    data_dir: std::path::PathBuf,
    inverted: Arc<InvertedIndexCache>,
    bloom: Arc<BloomFilterCache>,
    range: Arc<RangeIndexCache>,
    metadata: Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
    store: Arc<ObjectStorageConfig>,
    memory_pool: Arc<SharedCacheMemoryPool>,
    cache: tokio::sync::Mutex<std::collections::HashMap<String, Arc<PreparedReplicaView>>>,
    pk_states: tokio::sync::Mutex<std::collections::HashMap<String, ReplicaPkState>>,
    pk_cache: tokio::sync::Mutex<
        std::collections::HashMap<String, Arc<Vec<datafusion::arrow::record_batch::RecordBatch>>>,
    >,
}
struct ReplicaPkState {
    identity: String,
    files: Vec<String>,
    manager: crate::upsert::manager::PartitionUpsertManager,
}
impl std::fmt::Debug for ReplicaAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicaAdmission").finish_non_exhaustive()
    }
}

pub struct PreparedReplicaView {
    pub has_deletes: bool,
    pub table: Arc<iceberg::table::Table>,
    pub catalog: Arc<RwLock<Catalog>>,
    pub bitmaps: crate::bitmap_registry::BitmapRegistry,
    pub segment_cache:
        Arc<RwLock<std::collections::HashMap<String, Arc<crate::parquet_segment::ParquetSegment>>>>,
}
impl PreparedReplicaView {
    fn frozen_validity(
        &self,
        name: &str,
    ) -> datafusion::common::Result<Option<std::collections::HashMap<String, roaring::RoaringBitmap>>>
    {
        let catalog = self.catalog.read().map_err(|error| {
            datafusion::common::DataFusionError::Internal(format!(
                "admitted catalog poisoned: {error}"
            ))
        })?;
        let metadata = catalog.get_table(name).cloned().ok_or_else(|| {
            datafusion::common::DataFusionError::Plan("admitted table missing".into())
        })?;
        drop(catalog);
        Ok(if metadata.upsert_config().is_some() {
            let mut validity = std::collections::HashMap::new();
            for segment in metadata.segments() {
                let location = segment.parquet_location.clone().ok_or_else(|| {
                    datafusion::common::DataFusionError::Plan(
                        "upsert validity segment lacks immutable URL".into(),
                    )
                })?;
                let bitmap = crate::bitmap_registry::get_bitmap(&self.bitmaps, name, &segment.id)
                    .ok_or_else(|| {
                    datafusion::common::DataFusionError::Plan(
                        "upsert snapshot lacks frozen validity".into(),
                    )
                })?;
                let bitmap = bitmap
                    .read()
                    .map_err(|error| {
                        datafusion::common::DataFusionError::Internal(format!(
                            "admitted validity poisoned: {error}"
                        ))
                    })?
                    .clone();
                validity.insert(location, bitmap);
            }
            Some(validity)
        } else {
            None
        })
    }
}

impl std::fmt::Debug for PreparedReplicaView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedReplicaView")
            .finish_non_exhaustive()
    }
}
#[derive(Debug)]
pub struct AdmittedViews {
    pub lifetime: Arc<crate::read_lifetime::ReadLifetime>,
    pub tables: tokio::sync::Mutex<std::collections::HashMap<String, Arc<PreparedReplicaView>>>,
}
pub struct ReplicaQueryCatalog {
    pub catalogs: Arc<dyn datafusion::catalog::CatalogProviderList>,
    pub views: Arc<AdmittedViews>,
}
impl std::fmt::Debug for ReplicaQueryCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicaQueryCatalog")
            .finish_non_exhaustive()
    }
}
impl ReplicaAdmission {
    pub fn admit(
        self: &Arc<Self>,
        lifetime: Arc<crate::read_lifetime::ReadLifetime>,
        timeout: std::time::Duration,
    ) -> Result<ReplicaQueryCatalog> {
        use datafusion::catalog::{CatalogProvider, CatalogProviderList};
        let views = Arc::new(AdmittedViews {
            lifetime: Arc::clone(&lifetime),
            tables: tokio::sync::Mutex::new(std::collections::HashMap::new()),
        });
        let schema = Arc::new(ReplicaQuerySchema {
            admission: Arc::clone(self),
            views: Arc::clone(&views),
            lifetime,
            timeout,
        });
        let catalog = Arc::new(datafusion::catalog::MemoryCatalogProvider::new());
        catalog.register_schema("public", schema)?;
        let catalogs = Arc::new(datafusion::catalog::MemoryCatalogProviderList::new());
        catalogs.register_catalog("datafusion".to_owned(), catalog);
        Ok(ReplicaQueryCatalog { catalogs, views })
    }

    async fn prepare(
        &self,
        name: &str,
        lifetime: &Arc<crate::read_lifetime::ReadLifetime>,
        timeout: std::time::Duration,
    ) -> Result<Arc<PreparedReplicaView>> {
        let table = lifetime.run(self.sink.load_owned_table(name)).await??;
        let properties = table.metadata().properties();
        let policy = crate::read_lifetime::ReaderPolicy::from_properties(properties)?;
        policy.validate_timeout(timeout)?;
        let identity = format!(
            "{name}|{}|{:?}|{}",
            table.metadata().uuid(),
            table.metadata_location(),
            policy.policy_id
        );
        let cached = self.cache.lock().await.get(&identity).cloned();
        if let Some(cached) = cached {
            lifetime.check()?;
            return Ok(cached);
        }
        let prepared = self.prepare_loaded(name, table, lifetime).await?;
        let prepared = Arc::new(prepared);
        let mut cache = self.cache.lock().await;
        cache.retain(|key, _| !key.starts_with(&format!("{name}|")));
        cache.insert(identity, Arc::clone(&prepared));
        drop(cache);
        lifetime.check()?;
        Ok(prepared)
    }

    async fn prepare_pk_file(
        &self,
        table: &iceberg::table::Table,
        config: &crate::upsert::UpsertConfig,
        file: &crate::iceberg_sink::CommittedDataFile,
        manager: &mut crate::upsert::manager::PartitionUpsertManager,
        cache_key: String,
        lifetime: &Arc<crate::read_lifetime::ReadLifetime>,
    ) -> Result<()> {
        let cached = self.pk_cache.lock().await.get(&cache_key).cloned();
        if let Some(cached) = cached {
            lifetime.check()?;
            manager.index_segment_batches(&file.segment_id, &cached, None)?;
            return Ok(());
        }
        let mut offset = 0u32;
        let mut projected = Vec::new();
        let mut retained_bytes = 0usize;
        let mut cacheable = true;
        crate::iceberg_sink::stream_pk_columns_bounded(
            table,
            &file.url,
            &config.primary_key_columns,
            Some(Arc::clone(lifetime)),
            |batch| {
                lifetime.check()?;
                manager.index_segment_batch_at(&file.segment_id, &batch, offset)?;
                offset = offset
                    .checked_add(u32::try_from(batch.num_rows())?)
                    .context("PK row count overflow")?;
                retained_bytes = retained_bytes.saturating_add(batch.get_array_memory_size());
                if retained_bytes <= 64 * 1024 * 1024 && cacheable {
                    if let Ok(batch) = self.memory_pool.claim_batch(batch) {
                        projected.push(batch);
                    } else {
                        projected.clear();
                        cacheable = false;
                    }
                } else {
                    projected.clear();
                    cacheable = false;
                }
                Ok(())
            },
        )
        .await?;
        if cacheable {
            let mut cache = self.pk_cache.lock().await;
            while cache
                .values()
                .map(|batches| {
                    batches
                        .iter()
                        .map(datafusion::arrow::record_batch::RecordBatch::get_array_memory_size)
                        .sum::<usize>()
                })
                .sum::<usize>()
                .saturating_add(retained_bytes)
                > 64 * 1024 * 1024
            {
                let Some(key) = cache.keys().next().cloned() else {
                    break;
                };
                cache.remove(&key);
            }
            cache.insert(cache_key, Arc::new(projected));
        }
        Ok(())
    }

    async fn prepare_upsert_visibility(
        &self,
        name: &str,
        table: &iceberg::table::Table,
        config: &crate::upsert::UpsertConfig,
        files: &mut [crate::iceberg_sink::CommittedDataFile],
        bitmaps: &crate::bitmap_registry::BitmapRegistry,
        lifetime: &Arc<crate::read_lifetime::ReadLifetime>,
    ) -> Result<()> {
        files.sort_by_key(|file| crate::iceberg_sink::segment_offset(&file.segment_id));
        let pk_identity = format!(
            "{}|{:?}|{:?}",
            table.metadata().uuid(),
            table.metadata().current_schema(),
            config.primary_key_columns
        );
        let urls: Vec<String> = files.iter().map(|file| file.url.clone()).collect();
        let previous = self.pk_states.lock().await.remove(name);
        let (mut manager, prepared_count) = match previous {
            Some(previous)
                if previous.identity == pk_identity && urls.starts_with(&previous.files) =>
            {
                (previous.manager, previous.files.len())
            }
            _ => (
                crate::upsert::manager::PartitionUpsertManager::new(
                    config.primary_key_columns.clone(),
                ),
                0,
            ),
        };
        let current: std::collections::HashSet<&str> =
            files.iter().map(|file| file.url.as_str()).collect();
        let namespace = format!(
            "{name}|{}|{:?}|{:?}|",
            table.metadata().uuid(),
            table.metadata().current_schema(),
            config.primary_key_columns
        );
        self.pk_cache.lock().await.retain(|key, _| {
            !key.starts_with(&format!("{name}|"))
                || key
                    .strip_prefix(&namespace)
                    .is_some_and(|url| current.contains(url))
        });
        for file in files.iter().skip(prepared_count) {
            self.prepare_pk_file(
                table,
                config,
                file,
                &mut manager,
                format!("{namespace}{}", file.url),
                lifetime,
            )
            .await?;
        }
        lifetime.check()?;
        let by_segment = manager.valid_doc_ids_by_segment();
        self.pk_states.lock().await.insert(
            name.to_owned(),
            ReplicaPkState {
                identity: pk_identity,
                files: urls,
                manager,
            },
        );
        for file in files.iter() {
            let bitmap = by_segment
                .get(&file.segment_id)
                .map_or_else(roaring::RoaringBitmap::new, Clone::clone);
            crate::bitmap_registry::register_bitmap(bitmaps, name, &file.segment_id, bitmap)?;
        }
        Ok(())
    }

    async fn prepare_loaded(
        &self,
        name: &str,
        table: iceberg::table::Table,
        lifetime: &Arc<crate::read_lifetime::ReadLifetime>,
    ) -> Result<PreparedReplicaView> {
        let mut schema: datafusion::arrow::datatypes::Schema =
            table.metadata().current_schema().as_ref().try_into()?;
        if let Some(units) = table
            .metadata()
            .properties()
            .get(crate::iceberg_sink::PROP_TS_UNITS)
        {
            schema = crate::iceberg_schema::denormalize_arrow_schema(&schema, units);
        }
        let mut catalog = Catalog::empty(&self.data_dir);
        // Replica preparation never persists this catalog.
        catalog.create_table(name, Arc::new(schema))?;
        catalog.set_table_storage_identity(
            name,
            table.metadata().uuid().to_string(),
            crate::read_lifetime::ReaderPolicy::from_properties(table.metadata().properties())?,
        )?;
        if let Some(config) = table
            .metadata()
            .properties()
            .get(crate::iceberg_sink::PROP_STAR_TREE_CONFIG)
        {
            let config: crate::star_tree::config::StarTreeConfig = serde_json::from_str(config)?;
            catalog.set_star_tree_config(name, config.clone())?;
            lifetime
                .run(self.registry.discover_ready_artifact_from(
                    OWNED_CATALOG_NAME,
                    &self.sink.namespace().to_url_string(),
                    name,
                    config,
                    &table,
                ))
                .await??;
        }
        let upsert: Option<crate::upsert::UpsertConfig> = table
            .metadata()
            .properties()
            .get(crate::iceberg_sink::PROP_UPSERT_CONFIG)
            .map(|json| serde_json::from_str(json))
            .transpose()?;
        if let Some(config) = &upsert {
            catalog.set_upsert_config(name, config.clone())?;
        }
        let has_deletes = if table.metadata().current_snapshot_id().is_some() {
            let scan = table.scan().build()?;
            let mut tasks = lifetime.run(scan.plan_files()).await??;
            let mut found = false;
            while let Some(task) = lifetime.run(tasks.try_next()).await?? {
                if !task.deletes().is_empty() {
                    found = true;
                    break;
                }
            }
            found
        } else {
            false
        };
        let mut files = lifetime
            .run(IcebergSink::committed_data_files_from(&table, name))
            .await??;
        let bitmaps = crate::bitmap_registry::new_bitmap_registry();
        if let Some(config) = &upsert {
            self.prepare_upsert_visibility(name, &table, config, &mut files, &bitmaps, lifetime)
                .await?;
        }
        for file in files {
            catalog.add_segment(
                name,
                crate::catalog::SegmentMetadata {
                    id: file.segment_id,
                    row_count: usize::try_from(file.record_count)?,
                    size_bytes: file.size_bytes,
                    created_at: chrono::Utc::now(),
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: None,
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: Some(file.url),
                },
            )?;
        }
        lifetime.check()?;
        Ok(PreparedReplicaView {
            has_deletes,
            table: Arc::new(table),
            catalog: Arc::new(RwLock::new(catalog)),
            bitmaps,
            segment_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
        })
    }
}
#[derive(Debug)]
struct ReplicaQuerySchema {
    admission: Arc<ReplicaAdmission>,
    views: Arc<AdmittedViews>,
    lifetime: Arc<crate::read_lifetime::ReadLifetime>,
    timeout: std::time::Duration,
}
#[async_trait::async_trait]
impl datafusion::catalog::SchemaProvider for ReplicaQuerySchema {
    fn table_names(&self) -> Vec<String> {
        Vec::new()
    }
    fn table_exist(&self, _name: &str) -> bool {
        true
    }
    async fn table(
        &self,
        name: &str,
    ) -> datafusion::common::Result<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        let mut views = self.views.tables.lock().await;
        let prepared = if let Some(view) = views.get(name) {
            Arc::clone(view)
        } else {
            let prepared = self
                .admission
                .prepare(name, &self.lifetime, self.timeout)
                .await
                .map_err(|error| datafusion::common::DataFusionError::External(error.into()))?;
            views.insert(name.to_owned(), Arc::clone(&prepared));
            prepared
        };
        drop(views);
        if prepared.has_deletes {
            let snapshot = prepared
                .table
                .metadata()
                .current_snapshot_id()
                .ok_or_else(|| {
                    datafusion::common::DataFusionError::Plan(
                        "delete view lacks current snapshot".to_owned(),
                    )
                })?;
            let validity = prepared.frozen_validity(name)?;
            let provider = crate::iceberg_startree::scan_segment::IcebergScanProvider::new(
                prepared.table.as_ref().clone(),
                crate::index_catalog::SnapshotId(snapshot),
            )
            .map_err(|error| datafusion::common::DataFusionError::External(error.into()))?
            .with_lifetime(Some(Arc::clone(&self.lifetime)));
            let provider = Arc::new(match validity {
                Some(validity) => provider.with_validity(validity),
                None => provider,
            });
            return Ok(Some(provider));
        }
        let schema = OlapSchema::new(
            Arc::clone(&prepared.catalog),
            Arc::clone(&self.admission.inverted),
            Arc::clone(&self.admission.bloom),
            Some(Arc::clone(&self.admission.range)),
            Arc::clone(&self.admission.metadata),
        )
        .with_object_store_config(Some(Arc::clone(&self.admission.store)))
        .with_bitmap_registry(prepared.bitmaps.clone())
        .with_admission_lifetime(Arc::clone(&self.lifetime));
        let result = self
            .lifetime
            .run(datafusion::catalog::SchemaProvider::table(&schema, name))
            .await
            .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))??;
        self.lifetime.check()?;
        let metadata = prepared
            .catalog
            .read()
            .map_err(|error| {
                datafusion::common::DataFusionError::Internal(format!(
                    "admitted catalog poisoned: {error}"
                ))
            })?
            .get_table(name)
            .cloned()
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Plan("admitted table missing".to_owned())
            })?;
        Ok(result.map(|provider| {
            crate::schema_provider::BoundNativeProvider::bind(
                provider,
                Arc::clone(&self.lifetime),
                metadata,
            )
        }))
    }
}
