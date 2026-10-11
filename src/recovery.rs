use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::prelude::SessionContext;

use roaring::RoaringBitmap;
use rust_olap::catalog::Catalog;
use rust_olap::iceberg_sink::OffsetWatermark;
use rust_olap::indexer::{IndexAction, IndexJob};
use rust_olap::ingestion::checkpoint::OffsetCheckpoint;
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::ingestion::task::IngestionTask;
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::star_tree::StarTreeConfig;
use rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;
use rust_olap::table_provider::SegmentTable;
use rust_olap::upsert::manager::PartitionUpsertManager;

use crate::repl::{ActiveIngestion, ReplState};

pub struct TableIndexInfo {
    pub name: String,
    pub star_tree_config: Option<StarTreeConfig>,
    pub inverted_columns: Option<Vec<String>>,
    pub bloom_configs: Option<Vec<rust_olap::catalog::BloomFilterColumnConfig>>,
    pub segments: Vec<rust_olap::catalog::SegmentMetadata>,
}

pub fn collect_star_tree_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref config) = table.star_tree_config else {
        return Vec::new();
    };
    let config_hash = config.config_hash();
    let mut jobs = Vec::new();
    for seg in &table.segments {
        let seg_dir = table_dir.join(&seg.id);
        let tmp_path = seg_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));
        if tmp_path.exists()
            && let Err(e) = std::fs::remove_file(&tmp_path)
        {
            eprintln!("Warning: failed to clean up {}: {e}", tmp_path.display());
        }
        let needs_build = match &seg.index_config_hash {
            None => true,
            Some(existing_hash) if existing_hash != &config_hash => true,
            Some(_) => !seg_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
        };
        if needs_build {
            jobs.push(IndexJob {
                table_name: table.name.clone(),
                segment_id: seg.id.clone(),
                action: IndexAction::StarTree {
                    config: config.clone(),
                    config_hash: config_hash.clone(),
                },
            });
        }
    }
    jobs
}

pub fn collect_inverted_index_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref columns) = table.inverted_columns else {
        return Vec::new();
    };
    let config_hash = rust_olap::catalog::compute_inverted_index_hash(columns);
    let mut jobs = Vec::new();
    for seg in &table.segments {
        let seg_dir = table_dir.join(&seg.id);
        let tmp_path = seg_dir.join(format!(
            "{}.tmp",
            rust_olap::inverted_index::INVERTED_INDEX_FILENAME
        ));
        if tmp_path.exists()
            && let Err(e) = std::fs::remove_file(&tmp_path)
        {
            eprintln!("Warning: failed to clean up {}: {e}", tmp_path.display());
        }
        let needs_build = match &seg.inverted_index_hash {
            None => true,
            Some(existing_hash) if existing_hash != &config_hash => true,
            Some(_) => !seg_dir
                .join(rust_olap::inverted_index::INVERTED_INDEX_FILENAME)
                .exists(),
        };
        if needs_build {
            jobs.push(IndexJob {
                table_name: table.name.clone(),
                segment_id: seg.id.clone(),
                action: IndexAction::InvertedIndex {
                    columns: columns.clone(),
                    config_hash: config_hash.clone(),
                },
            });
        }
    }
    jobs
}

pub fn collect_bloom_filter_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref configs) = table.bloom_configs else {
        return Vec::new();
    };
    let config_hash = rust_olap::catalog::compute_bloom_filter_hash(configs);
    let mut jobs = Vec::new();
    for seg in &table.segments {
        let seg_dir = table_dir.join(&seg.id);
        let rebuilding_path = seg_dir.join("data.parquet.rebuilding");
        if rebuilding_path.exists()
            && let Err(e) = std::fs::remove_file(&rebuilding_path)
        {
            eprintln!(
                "Warning: failed to clean up {}: {e}",
                rebuilding_path.display()
            );
        }
        let needs_build = seg.bloom_filter_hash.as_ref() != Some(&config_hash);
        if needs_build {
            jobs.push(IndexJob {
                table_name: table.name.clone(),
                segment_id: seg.id.clone(),
                action: IndexAction::BloomFilter {
                    configs: configs.clone(),
                    config_hash: config_hash.clone(),
                },
            });
        }
    }
    jobs
}

pub fn recover_indexes(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    repl_state: &ReplState,
) -> Result<()> {
    let tables: Vec<TableIndexInfo> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let has_any_index = table.star_tree_config().is_some()
                    || table.inverted_index_columns().is_some()
                    || table.bloom_filter_columns().is_some();
                if !has_any_index {
                    return None;
                }
                Some(TableIndexInfo {
                    name: name.to_owned(),
                    star_tree_config: table.star_tree_config().cloned(),
                    inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
                    bloom_configs: table
                        .bloom_filter_columns()
                        .map(<[rust_olap::catalog::BloomFilterColumnConfig]>::to_vec),
                    segments: table.segments().to_vec(),
                })
            })
            .collect()
    };

    if tables.is_empty() {
        return Ok(());
    }

    let mut all_jobs: Vec<IndexJob> = Vec::new();
    for table in &tables {
        let table_dir = data_dir.join("tables").join(&table.name);
        all_jobs.extend(collect_star_tree_jobs(table, &table_dir));
        all_jobs.extend(collect_inverted_index_jobs(table, &table_dir));
        all_jobs.extend(collect_bloom_filter_jobs(table, &table_dir));
    }

    if all_jobs.is_empty() {
        return Ok(());
    }

    let job_count = all_jobs.len();
    let tables_needing_indexing = all_jobs
        .iter()
        .map(|j| j.table_name.as_str())
        .collect::<std::collections::HashSet<_>>()
        .len();
    repl_state.indexer.submit(all_jobs);

    println!(
        "Index recovery: {job_count} segments need indexing across {tables_needing_indexing} tables",
    );

    Ok(())
}

/// Recover ingestions, flipping each table's recovery status in the registry as
/// its pipeline resumes (FLA-121).
///
/// After a table's `start_ingestion_pipeline` returns `Ok` (its PK index is
/// rebuilt), the table is marked [`RecoveryStatus::Ready`] so the query gate
/// lifts. A per-table failure marks it [`RecoveryStatus::Failed`] and logs, but
/// never aborts the remaining tables or process startup. Tables without an
/// ingestion config are left as the registry seeded them (Ready).
pub fn recover_ingestions_tracked(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    recovery_registry: &rust_olap::health::RecoveryRegistry,
) -> Result<()> {
    let tables_to_recover: Vec<(String, IngestionConfig)> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let config = table.ingestion_config()?.clone();
                Some((name.to_owned(), config))
            })
            .collect()
    };

    if tables_to_recover.is_empty() {
        return Ok(());
    }

    let total = tables_to_recover.len();
    println!("Recovering {total} ingestion(s)...");

    let mut failures = 0;
    for (table_name, config) in tables_to_recover {
        match resume_ingestion(ctx, data_dir, catalog, repl_state, &table_name, &config) {
            Ok(()) => {
                if let Err(e) = rust_olap::health::mark(
                    recovery_registry,
                    &table_name,
                    rust_olap::health::RecoveryStatus::Ready,
                ) {
                    eprintln!("Warning: failed to mark '{table_name}' ready: {e}");
                }
            }
            Err(e) => {
                eprintln!("Failed to recover ingestion for '{table_name}': {e:#}");
                if let Err(me) = rust_olap::health::mark(
                    recovery_registry,
                    &table_name,
                    rust_olap::health::RecoveryStatus::Failed,
                ) {
                    eprintln!("Warning: failed to mark '{table_name}' failed: {me}");
                }
                failures += 1;
            }
        }
    }

    if failures > 0 {
        eprintln!("{failures} of {total} ingestion(s) failed to recover — run .status for details");
    }

    Ok(())
}

/// Recover ingestions without tracking per-table recovery status (REPL / no-gate
/// callers). Delegates to [`recover_ingestions_tracked`] with a throwaway no-op
/// registry so the two paths stay structurally identical.
pub fn recover_ingestions(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let noop = rust_olap::health::new_recovery_registry();
    recover_ingestions_tracked(ctx, data_dir, catalog, repl_state, &noop)
}

fn resume_ingestion(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: &IngestionConfig,
) -> Result<()> {
    let topic = config.topic.clone();

    start_ingestion_pipeline(ctx, data_dir, catalog, repl_state, table_name, config)?;

    let active = repl_state
        .active_ingestions
        .get(table_name)
        .context("pipeline just started but not in active map")?;
    let checkpoint_path = data_dir
        .join("tables")
        .join(table_name)
        .join("offsets.json");
    if let Ok(checkpoint) = OffsetCheckpoint::load(&checkpoint_path, &topic) {
        for (&p, &offset) in &checkpoint.partitions {
            println!(
                "  Resuming ingestion for '{table_name}' from {topic} partition {p} offset {offset}"
            );
        }
        if checkpoint.partitions.is_empty() {
            println!(
                "  Resuming ingestion for '{table_name}' from {topic} ({} partitions, no prior offsets)",
                active.partition_count
            );
        }
    } else {
        println!(
            "  Resuming ingestion for '{table_name}' from {topic} ({} partitions, no prior offsets)",
            active.partition_count
        );
    }

    Ok(())
}

/// Merge the shared Iceberg offset watermark into the local offset checkpoint,
/// taking the per-partition maximum (Phase 5b: catalog-driven recovery).
///
/// The Iceberg watermark is the durable, shared source of truth for committed
/// segment offsets; the local `offsets.json` checkpoint is a fast-path cache.
/// Both are written at flush time from the same `latest_offset`, so they agree
/// in steady state. They diverge only transiently: the best-effort Iceberg
/// commit can lag a local flush (startup reconciliation later closes the gap),
/// leaving `offsets.json` briefly ahead. Taking the max means a fresh / failover
/// node with no `offsets.json` resumes from the watermark, while the
/// reconciliation crash-window never re-consumes locally-persisted data. Neither
/// store ever records an offset beyond durably-flushed data, so the max can
/// never advance past persisted data — no skip, no data loss.
fn merge_resume_offsets(checkpoint: &mut OffsetCheckpoint, watermark: Option<&OffsetWatermark>) {
    let Some(watermark) = watermark else {
        return;
    };
    for &(partition, offset) in &watermark.offsets {
        let merged = checkpoint
            .get(partition)
            .map_or(offset, |local| local.max(offset));
        checkpoint.update(partition, merged);
    }
}

/// Load a segment's validity bitmap, preferring the **local** `valid_docs.bitmap`
/// and falling back to the **shared index store** (Phase 5c.2) on a local miss.
///
/// Local-first is correct *and* cheap: the flush path writes the local bitmap
/// before publishing the shared version, so the local copy is never staler than
/// the shared one — and a normal restart (local present) never pays a round-trip
/// to the store. The shared fallback is for a **fresh / failover node** that has
/// the segment's data (S3) but no local bitmap: the validity bitmap is the one
/// piece of owned-segment state that is not rebuildable from the Parquet, so the
/// shared store is its only source there.
///
/// The shared fetch runs on the multi-threaded runtime's main worker (the same
/// context as the PK-index rebuild below), where `block_in_place` + `block_on`
/// is valid.
fn load_validity_with_shared_fallback(
    shared: Option<&(Arc<ObjectStorageConfig>, Arc<str>)>,
    table_name: &str,
    segment_id: &str,
    segment_dir: &Path,
) -> Result<Option<RoaringBitmap>> {
    if let Some(local) = rust_olap::parquet_segment::ParquetSegment::load_bitmap(segment_dir)? {
        return Ok(Some(local));
    }
    let Some((config, prefix)) = shared else {
        return Ok(None);
    };
    tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(rust_olap::shared_validity::fetch_current(
            config, prefix, table_name, segment_id,
        ))
    })
    .with_context(|| format!("failed to load shared validity for segment '{segment_id}'"))
}

fn shared_validity_namespace(
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
    table_name: &str,
) -> Result<String> {
    tokio::task::block_in_place(|| {
        let catalog = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("validity namespace catalog poisoned: {error}"))?;
        let table = catalog
            .get_table(table_name)
            .context("validity table missing")?;
        if table.reader_policy().is_none() {
            return Ok(table_name.to_owned());
        }
        let native_uuid = table.table_uuid().to_owned();
        let shared_uuid = if let Some(sink) = &repl_state.iceberg_sink {
            let gate = sink.maintenance_gate();
            let runtime = tokio::runtime::Handle::current();
            let _maintenance = runtime.block_on(gate.lock());
            let ident = iceberg::TableIdent::new(sink.namespace().clone(), table_name.to_owned());
            if runtime.block_on(sink.catalog().table_exists(&ident))? {
                runtime
                    .block_on(sink.load_owned_table(table_name))?
                    .metadata()
                    .uuid()
                    .to_string()
            } else {
                native_uuid
            }
        } else {
            native_uuid
        };
        drop(catalog);
        Ok(format!("{shared_uuid}/{table_name}"))
    })
}

#[allow(clippy::significant_drop_tightening, clippy::too_many_lines)]
pub fn start_ingestion_pipeline(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: &IngestionConfig,
) -> Result<()> {
    let (schema, transform_configs, upsert_config, segment_dirs, row_counts, segment_locations) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog"))?;
        let schema = Arc::clone(table_meta.schema());
        let transforms = table_meta.transform_configs().map(<[_]>::to_vec);
        let upsert = table_meta.upsert_config().cloned();
        let dirs: Vec<(String, PathBuf)> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                (
                    seg.id.clone(),
                    cat.data_dir().join("tables").join(table_name).join(&seg.id),
                )
            })
            .collect();
        let row_counts: Vec<usize> = table_meta
            .segments()
            .iter()
            .map(|seg| seg.row_count)
            .collect();
        // S3 parquet_location per segment (aligned with `dirs`), so the PK-index
        // rebuild below can fetch remote segments into the read-through cache.
        let locations: Vec<Option<String>> = table_meta
            .segments()
            .iter()
            .map(|seg| seg.parquet_location.clone())
            .collect();
        (schema, transforms, upsert, dirs, row_counts, locations)
    };

    let checkpoint_path = data_dir
        .join("tables")
        .join(table_name)
        .join("offsets.json");
    let mut checkpoint = OffsetCheckpoint::load(&checkpoint_path, &config.topic)
        .context("failed to load offset checkpoint")?;

    // Phase 5b: catalog-driven recovery. Seed the resume point from the shared
    // Iceberg offset watermark merged with the local `offsets.json` cache. This
    // lets a fresh/failover node recover its resume offsets from Iceberg alone
    // (no `offsets.json`). The watermark fetch runs on the multi-threaded
    // runtime's main worker — the same context as the PK-index rebuild below —
    // where `block_in_place` + `block_on` is valid.
    if let Some(sink) = repl_state.iceberg_sink.as_ref() {
        let watermark = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(sink.current_watermark(table_name))
        });
        merge_resume_offsets(&mut checkpoint, watermark.as_ref());
    }

    let partition_count =
        rust_olap::ingestion::task::fetch_partition_count(config).with_context(|| {
            format!(
                "failed to fetch partition count for topic '{}'",
                config.topic
            )
        })?;

    let mut partition_segments: Vec<Arc<MutableSegment>> = Vec::with_capacity(
        usize::try_from(partition_count).context("partition count exceeds usize")?,
    );
    for p in 0..partition_count {
        let start_offset = checkpoint.get(p).map_or(0, |o| o + 1);
        let seg = Arc::new(if upsert_config.is_some() {
            MutableSegment::new_with_upsert(Arc::clone(&schema), p, start_offset)
        } else {
            MutableSegment::new(Arc::clone(&schema), p, start_offset)
        });
        partition_segments.push(seg);
    }
    let mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>> = Arc::new(RwLock::new(
        partition_segments.iter().map(Arc::clone).collect(),
    ));

    let segments: Vec<Arc<rust_olap::parquet_segment::ParquetSegment>> = segment_dirs
        .iter()
        .zip(&row_counts)
        .map(|((_, dir), row_count)| {
            Arc::new(rust_olap::parquet_segment::ParquetSegment::new(
                dir.clone(),
                Arc::clone(&schema),
                None,
                None,
                *row_count,
            ))
        })
        .collect();
    let immutable_table: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::clone(&repl_state.parquet_metadata_cache),
    ));

    let mutable_provider = Arc::new(
        MutableTableProvider::new(
            Arc::clone(&schema),
            immutable_table,
            Arc::clone(&mutable_segments),
            Arc::clone(&repl_state.parquet_metadata_cache),
        )
        .with_upsert_registry(Arc::clone(&repl_state.pk_index_registry))
        .with_object_store_config(repl_state.object_store_config.clone())
        // Share the process-wide index LRU caches so the live native-scan path's
        // immutable segments use the same caches as OlapSchema / SegmentQuery
        // (FLA-113). All four caches are shared Arcs threaded from ReplState; the
        // star-tree one is zero-budget (constructed once in main.rs) because the
        // native-scan path does not consult star-tree indexes (mirrors
        // OlapSchema::table).
        .with_index_caches(
            Arc::clone(&repl_state.star_tree_cache),
            Some(Arc::clone(&repl_state.inverted_cache)),
            Some(Arc::clone(&repl_state.bloom_cache)),
            repl_state.range_cache.as_ref().map(Arc::clone),
        )
        // Share the SAME validity-bitmap registry the writer hydrates below and
        // that OlapSchema uses, so the immutable snapshot rebuilt by
        // refresh_immutable_from_catalog carries each committed upsert segment's
        // valid_doc_ids and excludes invalidated rows (FLA-127). The refresh that
        // consumes this registry is deliberately ordered AFTER the hydration loop.
        .with_bitmap_registry(Arc::clone(&repl_state.bitmap_registry)),
    );

    // The shared index store (Phase 5c.2), if configured — the durable home of
    // validity bitmaps for a fresh / failover node with no local copy.
    let validity_store = repl_state.iceberg_startree_registry.shared_index_store();
    let validity_namespace = shared_validity_namespace(catalog, repl_state, table_name)?;

    // Load existing validity bitmaps into the registry for upsert tables
    // (local cache first, shared store fallback for a fresh/failover node).
    if upsert_config.is_some() {
        for (seg_id, seg_dir) in &segment_dirs {
            match load_validity_with_shared_fallback(
                validity_store.as_ref(),
                &validity_namespace,
                seg_id,
                seg_dir,
            ) {
                Ok(Some(bitmap)) => {
                    rust_olap::bitmap_registry::register_bitmap(
                        &repl_state.bitmap_registry,
                        table_name,
                        seg_id,
                        bitmap,
                    )?;
                }
                Ok(None) => {} // No bitmap file — append-only segment or not flushed yet
                Err(e) => {
                    tracing::warn!(
                        table = %table_name,
                        segment_id = %seg_id,
                        error = %e,
                        "failed to load validity bitmap into registry"
                    );
                }
            }
        }
    }

    // Rebuild the immutable snapshot from the catalog NOW — after the validity
    // bitmaps are hydrated above — for two reasons:
    //   1. S3-backed segments carry their parquet_location + store config (the
    //      initial build above uses local-only ParquetSegment::new), so the
    //      DataFusion-native scan path streams them instead of resolving a
    //      removed local data.parquet (FLA-108).
    //   2. Committed upsert segments pick up their hydrated validity bitmaps from
    //      the shared registry, so a fresh/failover node serving cold segments
    //      BEFORE its first flush excludes invalidated rows rather than returning
    //      physical, un-deduplicated counts (FLA-127). Ordering matters: the
    //      hydration loop above must run first, hence the refresh sits here.
    mutable_provider
        .refresh_immutable_from_catalog(catalog, table_name)
        .context("failed to build immutable snapshot for live provider")?;

    // INVARIANT: the provider is registered (and thus query-visible) ONLY AFTER
    // its immutable snapshot has been refreshed above. The HTTP server serves
    // during background recovery, and `seed_recovery_registry` gates ONLY
    // ingestion+upsert tables as `Recovering` — an append-only S3-backed table is
    // `Ready` immediately, so any window between registration and refresh would
    // let a query hit the initial local-only ParquetSegment::new snapshot and
    // resolve an S3 segment to a removed local data.parquet (FLA-108), and (for
    // an upsert table) serve without validity (FLA-127). Registering after the
    // refresh closes that window. Nothing between the old registration site and
    // the refresh depended on the ctx-registered table: the hydration loop uses
    // `bitmap_registry` directly, and the PK rebuild below uses
    // `pk_index_registry` — neither touches the SessionContext-registered table.
    let table_ref = format!("public.{table_name}");
    if let Err(e) = ctx.deregister_table(&table_ref) {
        eprintln!("Warning: failed to deregister existing table '{table_name}': {e:#}");
    }
    ctx.register_table(
        table_ref,
        Arc::clone(&mutable_provider) as Arc<dyn datafusion::catalog::TableProvider>,
    )
    .context("failed to register MutableTableProvider with DataFusion")?;

    // Register the live provider so background tasks (compaction) can refresh
    // its immutable snapshot when the segment set changes outside the flush
    // path.
    rust_olap::ingestion::mutable_table_provider::register_table_provider(
        &repl_state.table_provider_registry,
        table_name,
        Arc::clone(&mutable_provider),
    )?;

    let topic = config.topic.clone();

    // For upsert tables, create ONE shared PartitionUpsertManager outside the
    // per-partition loop and register it once in the PK registry. This avoids
    // the clobber bug where N partitions each insert() into the registry and
    // only the last partition's manager survives.
    let shared_upsert_manager = if let Some(ref uc) = upsert_config {
        let mut mgr = PartitionUpsertManager::new(uc.primary_key_columns.clone());
        if !segment_dirs.is_empty() {
            // Rebuild the PK index oldest-first (last-writer-wins). Local
            // segments read their Parquet from disk; S3-backed segments stream
            // their PK columns from object storage into memory — no local copy
            // (compute/storage separation). The validity bitmap always lives
            // locally alongside the segment dir. Streaming runs on the
            // multi-threaded runtime's main worker, where block_in_place +
            // block_on is valid.
            let pk_cols = uc.primary_key_columns.clone();
            for ((seg_id, seg_dir), location) in segment_dirs.iter().zip(&segment_locations) {
                if let Some(url) = location {
                    let s3_config = repl_state.object_store_config.as_ref().with_context(|| {
                        format!(
                            "segment '{seg_id}' is stored in S3 ({url}) but no object storage \
                             config is available for PK index rebuild"
                        )
                    })?;
                    let (_, batches) = tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current().block_on(
                            rust_olap::object_storage::read_record_batches(
                                s3_config,
                                url,
                                Some(&pk_cols),
                            ),
                        )
                    })
                    .with_context(|| {
                        format!("failed to stream S3 segment '{seg_id}' for PK index rebuild")
                    })?;
                    let bitmap = load_validity_with_shared_fallback(
                        validity_store.as_ref(),
                        &validity_namespace,
                        seg_id,
                        seg_dir,
                    )
                    .with_context(|| {
                        format!("failed to load validity bitmap for segment '{seg_id}'")
                    })?;
                    mgr.index_segment_batches(seg_id, &batches, bitmap.as_ref())
                        .with_context(|| format!("failed to index S3 segment '{seg_id}'"))?;
                } else {
                    mgr.rebuild_from_segments(std::slice::from_ref(&(
                        seg_id.clone(),
                        seg_dir.clone(),
                    )))
                    .context("failed to rebuild PK index from existing segments")?;
                }
            }
            println!(
                "Rebuilt PK index for '{table_name}': {} entries from {} segments",
                mgr.len(),
                segment_dirs.len(),
            );
        }
        let arc = Arc::new(std::sync::Mutex::new(mgr));
        repl_state
            .pk_index_registry
            .write()
            .map_err(|e| anyhow::anyhow!("pk registry lock: {e}"))?
            .insert(table_name.to_owned(), Arc::clone(&arc));
        Some(arc)
    } else {
        None
    };

    let mut tasks = Vec::with_capacity(partition_segments.len());
    for (idx, mutable_segment) in partition_segments.into_iter().enumerate() {
        let partition =
            i32::try_from(idx).context("partition index exceeds i32 in task spawn loop")?;
        let task = IngestionTask::start(
            config.clone(),
            Arc::clone(&schema),
            Arc::clone(&mutable_segment),
            Arc::clone(catalog),
            data_dir.to_path_buf(),
            &checkpoint,
            partition,
            Arc::clone(&mutable_provider),
            transform_configs.clone(),
            shared_upsert_manager.as_ref().map(Arc::clone),
            Arc::clone(&repl_state.health_registry),
            Arc::clone(&repl_state.memory_pressure_flag),
            Arc::clone(&repl_state.mutable_segments_registry),
            Arc::clone(&repl_state.bitmap_registry),
            repl_state.object_store_config.clone(),
            repl_state.iceberg_sink.clone(),
            validity_store.clone(),
        )
        .with_context(|| format!("failed to start ingestion task for partition {partition}"))?;
        tasks.push(task);
    }

    {
        let mut registry = repl_state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?;
        registry.insert(table_name.to_owned(), Arc::clone(&mutable_segments));
    }

    repl_state.active_ingestions.insert(
        table_name.to_owned(),
        ActiveIngestion {
            tasks,
            mutable_segments,
            topic,
            partition_count,
        },
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use roaring::RoaringBitmap;
    use rust_olap::object_storage::ObjectStorageConfig;

    use super::{
        OffsetCheckpoint, OffsetWatermark, load_validity_with_shared_fallback, merge_resume_offsets,
    };

    const TOPIC: &str = "events";

    /// Phase 5c.2 read precedence: local `valid_docs.bitmap` first, shared index
    /// store as the fallback for a fresh/failover node, else `None`. Runs on a
    /// multi-thread runtime so the helper's `block_in_place` is valid.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn validity_prefers_local_then_shared_then_none() {
        let tmp = tempfile::tempdir().expect("tmp");
        let seg_dir = tmp.path().join("seg");
        std::fs::create_dir_all(&seg_dir).expect("seg dir");

        let store = ObjectStorageConfig {
            endpoint: "memory://".to_owned(),
            bucket: "t-recovery-validity".to_owned(),
            access_key_id: "x".to_owned(),
            secret_access_key: "x".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        let shared = Some((Arc::new(store.clone()), Arc::<str>::from("idx")));

        // (a) No local, no shared version → None.
        assert!(
            load_validity_with_shared_fallback(shared.as_ref(), "events", "seg", &seg_dir)
                .unwrap()
                .is_none(),
            "no local + no shared must resolve to None"
        );

        // (b) No local, shared present → the shared bitmap (failover path).
        let mut shared_bm = RoaringBitmap::new();
        shared_bm.insert_range(0..10);
        shared_bm.remove(3);
        rust_olap::shared_validity::publish_next(&store, "idx", "events", "seg", &shared_bm)
            .await
            .unwrap();
        let got = load_validity_with_shared_fallback(shared.as_ref(), "events", "seg", &seg_dir)
            .unwrap()
            .expect("shared bitmap present");
        assert_eq!(
            got.len(),
            9,
            "shared fallback must reconstruct the validity"
        );
        assert!(!got.contains(3), "shared invalidation must survive");

        // (c) Local present → local wins over a differing shared version (local is
        //     never staler — flush writes it before publishing shared).
        let mut local_bm = RoaringBitmap::new();
        local_bm.insert_range(0..5);
        let mut buf = Vec::new();
        local_bm.serialize_into(&mut buf).unwrap();
        std::fs::write(seg_dir.join("valid_docs.bitmap"), buf).unwrap();
        let got = load_validity_with_shared_fallback(shared.as_ref(), "events", "seg", &seg_dir)
            .unwrap()
            .expect("local bitmap present");
        assert_eq!(got.len(), 5, "local cache must win over the shared store");
    }

    /// The seed offset `start_ingestion_pipeline` would compute for a partition:
    /// `checkpoint.get(p) + 1`, or 0 (`Offset::Beginning`) when absent. The tests
    /// assert this real resume metric, not the raw stored value.
    fn resume(checkpoint: &OffsetCheckpoint, partition: i32) -> i64 {
        checkpoint.get(partition).map_or(0, |o| o + 1)
    }

    /// Phase 5b: a fresh / failover node with NO `offsets.json` (empty checkpoint)
    /// must recover its resume point from the shared Iceberg watermark alone.
    #[test]
    fn fresh_node_resumes_from_iceberg_watermark() {
        let mut checkpoint = OffsetCheckpoint::new(TOPIC.to_owned());
        let watermark = OffsetWatermark::new(TOPIC, vec![(0, 100), (1, 250)]);
        merge_resume_offsets(&mut checkpoint, Some(&watermark));
        assert_eq!(
            resume(&checkpoint, 0),
            101,
            "p0 must resume from watermark+1"
        );
        assert_eq!(
            resume(&checkpoint, 1),
            251,
            "p1 must resume from watermark+1"
        );
    }

    /// When Iceberg is ahead of a stale local cache, the watermark wins.
    #[test]
    fn iceberg_ahead_of_local_cache_wins() {
        let mut checkpoint = OffsetCheckpoint::new(TOPIC.to_owned());
        checkpoint.update(0, 50);
        merge_resume_offsets(
            &mut checkpoint,
            Some(&OffsetWatermark::new(TOPIC, vec![(0, 100)])),
        );
        assert_eq!(
            resume(&checkpoint, 0),
            101,
            "the higher Iceberg offset wins"
        );
    }

    /// Reconciliation crash-window: `offsets.json` is briefly ahead of a
    /// best-effort Iceberg commit that lagged. The local cache must win so we
    /// never re-consume data already persisted locally (no double-count).
    #[test]
    fn local_cache_ahead_of_iceberg_is_preserved() {
        let mut checkpoint = OffsetCheckpoint::new(TOPIC.to_owned());
        checkpoint.update(0, 100);
        merge_resume_offsets(
            &mut checkpoint,
            Some(&OffsetWatermark::new(TOPIC, vec![(0, 50)])),
        );
        assert_eq!(
            resume(&checkpoint, 0),
            101,
            "the higher local offset must be preserved (crash window)"
        );
    }

    /// No sink / no committed snapshot yet → no watermark → the local cache is
    /// used unchanged (today's behavior preserved).
    #[test]
    fn no_watermark_leaves_local_cache_unchanged() {
        let mut checkpoint = OffsetCheckpoint::new(TOPIC.to_owned());
        checkpoint.update(0, 42);
        merge_resume_offsets(&mut checkpoint, None);
        assert_eq!(
            resume(&checkpoint, 0),
            43,
            "no watermark must not alter the cache"
        );
    }

    /// Per-partition merge is independent: each partition takes its own max, and
    /// a partition present only in the watermark (fresh) or only locally (no
    /// Iceberg commit yet) is handled correctly.
    #[test]
    fn per_partition_merge_is_independent() {
        let mut checkpoint = OffsetCheckpoint::new(TOPIC.to_owned());
        checkpoint.update(0, 10); // local ahead
        checkpoint.update(1, 5); // iceberg ahead
        checkpoint.update(3, 99); // local only (no watermark entry)
        let watermark = OffsetWatermark::new(TOPIC, vec![(0, 7), (1, 80), (2, 30)]);
        merge_resume_offsets(&mut checkpoint, Some(&watermark));
        assert_eq!(resume(&checkpoint, 0), 11, "p0: local 10 > iceberg 7");
        assert_eq!(resume(&checkpoint, 1), 81, "p1: iceberg 80 > local 5");
        assert_eq!(resume(&checkpoint, 2), 31, "p2: watermark-only");
        assert_eq!(resume(&checkpoint, 3), 100, "p3: local-only, untouched");
    }
}
