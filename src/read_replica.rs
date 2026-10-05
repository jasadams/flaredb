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
use crate::zonemap_topk::ZoneMapTopKPrune;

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

    // Shared zone-map registry (FLA-135): populated by the native scan path and
    // read by the ZoneMapTopKPrune rule below, so both the schema-served scan
    // and the pruning rule agree on segment min/max.
    let zone_map_registry = Arc::new(crate::zonemap_prune::ZoneMapRegistry::new());

    let olap_schema = OlapSchema::new(
        Arc::clone(&catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        Some(Arc::clone(&range_cache)),
        Arc::clone(&parquet_metadata_cache),
    )
    .with_object_store_config(Some(Arc::clone(object_store_config)))
    .with_bitmap_registry(bitmap_registry.clone())
    .with_zone_map_registry(Some(Arc::clone(&zone_map_registry)));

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
    .with_object_store_config(Arc::clone(object_store_config))
    .with_iceberg_segment_source(Arc::clone(&iceberg_source))
    .with_iceberg_sink(Arc::clone(sink))
    .with_bitmap_registry(bitmap_registry);

    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(planner)],
    };
    let session_config = crate::default_session_config()
        .with_information_schema(true)
        .with_extension(Arc::clone(&column_cache));

    // Physical-rule order matters: TopKPushdown first shapes the final
    // SortExec(fetch), then ZoneMapTopKPrune reads that shape to drop segments.
    let mut builder = SessionStateBuilder::new()
        .with_config(session_config)
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_physical_optimizer_rule(Arc::new(TopKPushdown))
        .with_physical_optimizer_rule(Arc::new(ZoneMapTopKPrune::new(Arc::clone(
            &zone_map_registry,
        ))))
        .with_query_planner(Arc::new(query_planner));
    if config.memory_limit_bytes > 0 {
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(memory_pool)
            .build_arc()
            .context("read-replica: build DataFusion RuntimeEnv with memory pool")?;
        builder = builder.with_runtime_env(runtime_env);
    }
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
