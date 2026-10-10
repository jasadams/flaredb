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
#[cfg(test)]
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

fn validate_local_shared_versions(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    data_dir: &Path,
    registry: &rust_olap::bitmap_registry::BitmapRegistry,
    config: Option<&ObjectStorageConfig>,
) -> Result<()> {
    let count = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .get_table(table_name)
        .context("shared validity table missing")?
        .segments()
        .len();
    let allocator = rust_olap::bitmap_registry::allocator(registry)?;
    for index in 0..count {
        let reference = {
            let cat = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            let table = cat
                .get_table(table_name)
                .context("shared validity table missing")?;
            let segment = table
                .segments()
                .get(index)
                .context("startup segment generation changed")?;
            let reference = table.committed_validity().get(&segment.id).cloned();
            drop(cat);
            reference
        };
        let Some(reference) = reference.filter(|reference| reference.shared.is_some()) else {
            continue;
        };
        let bytes = std::fs::metadata(data_dir.join(&reference.bitmap_relative_path))?.len();
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(
                rust_olap::shared_validity::validate_local_reference(
                    config,
                    &reference,
                    bytes,
                    allocator.as_deref(),
                ),
            )
        })?;
    }
    Ok(())
}

/// Select only exact committed authority; legacy sidecars are provisional.
fn authoritative_recovery_bitmap(
    catalog: &Arc<RwLock<Catalog>>,
    table: &str,
    segment: &str,
    root: &Path,
    snapshot: Option<&rust_olap::iceberg_sink::StartupSnapshot>,
    allocator: &rust_olap::BitmapAllocationPolicy,
) -> Result<Option<rust_olap::RecoveryBitmap>> {
    let cat = catalog
        .read()
        .map_err(|error| anyhow::anyhow!("catalog recovery lock poisoned: {error}"))?;
    let metadata = cat.get_table(table).context("recovery table missing")?;
    let selected = rust_olap::RecoverySegment::snapshot(
        metadata
            .segment(segment)
            .context("recovery segment missing")?,
        allocator,
    )?;
    let reference = metadata
        .committed_validity()
        .get(segment)
        .map(|reference| rust_olap::RecoveryReference::snapshot(reference, allocator))
        .transpose()?;
    drop(cat);
    if let Some(snapshot) = snapshot {
        let bitmap = snapshot
            .validity
            .get(segment)
            .context("pinned upsert snapshot validity missing")?;
        return Ok(Some(rust_olap::RecoveryBitmap::build(
            selected.row_count,
            allocator,
            || Ok(bitmap.clone()),
        )?));
    }
    reference
        .map(|reference| {
            rust_olap::load_committed_validity(root, table, &selected, &reference, allocator)
        })
        .transpose()
}

/// Native legacy migration reuses the already rebuilt disk manager. Stage one
/// mask at a time; one catalog checkpoint publishes the selected generation.
fn migrate_native_masks(
    catalog: &Arc<RwLock<Catalog>>,
    root: &Path,
    table: &str,
    registry: &rust_olap::bitmap_registry::BitmapRegistry,
    manager: &PartitionUpsertManager,
    shared: Option<&(Arc<ObjectStorageConfig>, Arc<str>)>,
    legacy: bool,
) -> Result<()> {
    let allocator = rust_olap::bitmap_registry::allocator(registry)?;
    let count = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("migration catalog lock: {e}"))?
        .get_table(table)
        .context("migration table missing")?
        .segments()
        .len();
    let mut staged = legacy
        .then(|| rust_olap::StartupValidity::new(count, &allocator))
        .transpose()?;
    for index in 0..count {
        let selected = {
            let cat = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("migration catalog lock: {e}"))?;
            rust_olap::RecoverySegment::snapshot(
                cat.get_table(table)
                    .context("migration table missing")?
                    .segments()
                    .get(index)
                    .context("migration selected generation changed")?,
                &allocator,
            )?
        };
        let bitmap = rust_olap::RecoveryBitmap::build(selected.row_count, &allocator, || {
            manager.segment_valid_doc_ids(&selected.id)
        })?;
        if let Some(staged) = &mut staged {
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current()
                    .block_on(staged.stage(root, table, &selected, &bitmap, shared, &allocator))
            })?;
        }
        let invalid = selected
            .row_count
            .checked_sub(usize::try_from(bitmap.len())?)
            .context("recovery valid row count exceeds physical extent")?;
        catalog
            .write()
            .map_err(|e| anyhow::anyhow!("migration catalog lock: {e}"))?
            .update_segment_invalid_rows(table, &selected.id, invalid)?;
        bitmap.install(registry, table, &selected.id)?;
    }
    if let Some(staged) = staged {
        catalog
            .write()
            .map_err(|e| anyhow::anyhow!("migration catalog lock: {e}"))?
            .publish_native_validity_migration(table, staged)?;
        tracing::info!(
            table,
            segments = count,
            protocol = 1,
            "checkpointed legacy physical PK validity reconstruction"
        );
    }
    Ok(())
}

/// Stream projected physical rows while applying an exact committed mask.
fn rebuild_local_projected(
    manager: &mut PartitionUpsertManager,
    segment: &str,
    directory: &Path,
    bitmap: Option<&RoaringBitmap>,
) -> Result<()> {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let path = directory.join("data.parquet");
    let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path)?)?;
    let columns = manager
        .projected_columns()
        .iter()
        .map(|column| builder.schema().index_of(column).map_err(Into::into))
        .collect::<Result<Vec<_>>>()?;
    let projection =
        datafusion::parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), columns);
    let reader = builder
        .with_projection(projection)
        .with_batch_size(1024)
        .build()?;
    let mut next = 0;
    for batch in reader {
        next = manager.index_segment_batches_at(segment, &[batch?], bitmap, next)?;
    }
    Ok(())
}

#[cfg(test)]
static MANUAL_RECOVERY_FAILURE: std::sync::Mutex<Option<usize>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) fn fail_next_manual_recovery(catalog: &Arc<RwLock<Catalog>>) {
    *MANUAL_RECOVERY_FAILURE.lock().unwrap() = Some(Arc::as_ptr(catalog).addr());
}

#[cfg(test)]
type RecoverySelectionPause = (
    usize,
    std::sync::mpsc::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);
#[cfg(test)]
static RECOVERY_SELECTION_PAUSE: std::sync::Mutex<Option<RecoverySelectionPause>> =
    std::sync::Mutex::new(None);
#[cfg(test)]
pub(crate) fn pause_next_manual_recovery(
    catalog: &Arc<RwLock<Catalog>>,
) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (started, started_rx) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel();
    *RECOVERY_SELECTION_PAUSE.lock().unwrap() =
        Some((Arc::as_ptr(catalog).addr(), started, release_rx));
    (started_rx, release)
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
    let publication =
        rust_olap::bitmap_registry::publication_lock(&repl_state.bitmap_registry, table_name)?;
    let _publication = publication
        .try_lock()
        .context("table maintenance is publishing; retry INGEST")?;
    // Command coordination closes only the old provider, without retaining its
    // publication lock across object-store/PK recovery. Failure leaves it closed;
    // the fully rebuilt new provider is registered below after masks are installed.
    let old_provider = repl_state
        .table_provider_registry
        .read()
        .map_err(|error| anyhow::anyhow!("recovery provider registry lock poisoned: {error}"))?
        .get(table_name)
        .cloned();
    if let Some(old) = old_provider {
        old.close_for_recovery()?;
    }
    #[cfg(test)]
    {
        let mut failure = MANUAL_RECOVERY_FAILURE.lock().unwrap();
        if *failure == Some(Arc::as_ptr(catalog).addr()) {
            failure.take();
            anyhow::bail!("injected failure after old provider recovery close");
        }
    }

    let startup = if let Some(sink) = repl_state.iceberg_sink.as_ref() {
        let primary_keys = {
            let cat = catalog
                .read()
                .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
            cat.get_table(table_name)
                .and_then(|table| table.upsert_config())
                .map_or_else(Vec::new, |config| config.primary_key_columns.clone())
        };
        let shared = repl_state.iceberg_startree_registry.shared_index_store();
        let snapshot = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(sink.startup_snapshot(
                table_name,
                shared.as_ref().map(|(config, _)| config.as_ref()),
                &primary_keys,
                rust_olap::bitmap_registry::allocator(&repl_state.bitmap_registry)?,
            ))
        })?;
        let mut cat = catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        let table = cat
            .get_table(table_name)
            .context("owned adapter table missing")?;
        for segment in table.segments() {
            if segment.parquet_location.is_none()
                && !snapshot
                    .files
                    .iter()
                    .any(|file| file.segment_id == segment.id)
            {
                anyhow::bail!(
                    "owned snapshot does not contain native local segment '{}'; explicit local-to-Iceberg migration required",
                    segment.id
                );
            }
        }
        let mut segments = Vec::with_capacity(snapshot.files.len());
        for file in &snapshot.files {
            let previous = table
                .segment(&file.segment_id)
                .filter(|segment| segment.parquet_location.as_deref() == Some(file.url.as_str()));
            segments.push(
                previous
                    .cloned()
                    .unwrap_or(rust_olap::catalog::SegmentMetadata {
                        id: file.segment_id.clone(),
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
                        parquet_location: Some(file.url.clone()),
                    }),
            );
        }
        cat.replace_adapter_segments(table_name, segments)?;
        Some(snapshot)
    } else {
        None
    };

    if repl_state.iceberg_sink.is_none() {
        let shared = repl_state.iceberg_startree_registry.shared_index_store();
        validate_local_shared_versions(
            catalog,
            table_name,
            data_dir,
            &repl_state.bitmap_registry,
            shared.as_ref().map(|(config, _)| config.as_ref()),
        )?;
    }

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

    #[cfg(test)]
    {
        let pause = {
            let mut pause = RECOVERY_SELECTION_PAUSE.lock().unwrap();
            if pause
                .as_ref()
                .is_some_and(|(owner, _, _)| *owner == Arc::as_ptr(catalog).addr())
            {
                pause.take()
            } else {
                None
            }
        };
        if let Some((_, started, release)) = pause {
            started.send(()).unwrap();
            release.recv().unwrap();
        }
    }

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
        // An absent table starts empty; all other catalog errors must prevent
        // recovery from silently accepting an incomplete committed-ID cache.
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(sink.warm_committed_segment_cache(table_name))
        })?;
        checkpoint = OffsetCheckpoint::new(config.topic.clone());
        let watermark = startup
            .as_ref()
            .and_then(|snapshot| snapshot.watermark.as_ref());
        if let Some(watermark) = watermark {
            anyhow::ensure!(
                watermark.topic == config.topic,
                "owned snapshot Kafka topic changed"
            );
            merge_resume_offsets(&mut checkpoint, Some(watermark));
        }
    }

    if repl_state.iceberg_sink.is_none() {
        let cat = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        if let Some(table) = cat.get_table(table_name) {
            for (&partition, &offset) in table.committed_offsets() {
                checkpoint.update(partition, offset);
            }
        }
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
        let start_offset = checkpoint
            .get(p)
            .map(|offset| {
                offset
                    .checked_add(1)
                    .context("source checkpoint offset exceeds i64")
            })
            .transpose()?
            .unwrap_or(0);
        let seg = if upsert_config.is_some() {
            MutableSegment::new_with_upsert(Arc::clone(&schema), p, start_offset)
        } else {
            MutableSegment::new(Arc::clone(&schema), p, start_offset)
        };
        let seg = if let Some(pool) = &repl_state.worker_memory_pool {
            if pool.seal_headroom_bytes() == 0 {
                anyhow::bail!("streaming ingestion requires nonzero --seal-headroom for progress");
            }
            let partitions = usize::try_from(partition_count).context("invalid partition count")?;
            let default_limit = (pool.normal_limit_bytes() / partitions.max(1) / 2)
                .min(pool.seal_headroom_bytes() / 8);
            let byte_limit = config
                .max_segment_bytes
                .map(usize::try_from)
                .transpose()
                .context("segment byte limit exceeds usize")?
                .unwrap_or(default_limit);
            seg.with_worker_memory(Arc::clone(pool), byte_limit)?
        } else {
            seg
        };
        let seg = Arc::new(seg);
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

    // Exact snapshot/descriptor masks are supplied during projected PK rebuild.
    // Legacy independent sidecars can include an uncommitted mutable successor
    // and must never be accepted as startup visibility authority.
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

    let topic = config.topic.clone();

    // For upsert tables, create ONE shared PartitionUpsertManager outside the
    // per-partition loop and register it once in the PK registry. This avoids
    // the clobber bug where N partitions each insert() into the registry and
    // only the last partition's manager survives.
    let shared_upsert_manager = if let Some(ref uc) = upsert_config {
        let cache_budget: Option<std::sync::Arc<dyn rust_olap::upsert::store::PkMemoryBudget>> =
            repl_state
                .worker_memory_pool
                .as_ref()
                .map(Arc::clone)
                .map(|pool| {
                    std::sync::Arc::new(rust_olap::upsert::store::SharedPkMemoryBudget::new(pool))
                        as std::sync::Arc<dyn rust_olap::upsert::store::PkMemoryBudget>
                });
        let store_config = rust_olap::upsert::store::StoreConfig::from_env()?;
        let existing = repl_state
            .pk_index_registry
            .read()
            .map_err(|error| anyhow::anyhow!("pk registry lock: {error}"))?
            .get(table_name)
            .cloned();
        let arc = match existing {
            Some(existing) => existing,
            None => Arc::new(std::sync::Mutex::new(PartitionUpsertManager::open(
                uc.primary_key_columns.clone(),
                uc.comparison_column.clone(),
                &data_dir
                    .join("tables")
                    .join(table_name)
                    .join("primary_keys.redb"),
                store_config,
                cache_budget.as_ref(),
            )?)),
        };
        // Keep the same manager for STOP -> INGEST and existing compaction refs.
        // Register before rebuilding so a failure retains a visible admission fence.
        repl_state
            .pk_index_registry
            .write()
            .map_err(|error| anyhow::anyhow!("pk registry lock: {error}"))?
            .insert(table_name.to_owned(), Arc::clone(&arc));
        let mut mgr = arc
            .lock()
            .map_err(|error| anyhow::anyhow!("pk manager recovery lock: {error}"))?;
        anyhow::ensure!(
            mgr.matches_configuration(
                &uc.primary_key_columns,
                uc.comparison_column.as_deref(),
                store_config
            ),
            "primary-key configuration changed while its store is open; restart before rebuilding with the new configuration"
        );
        mgr.begin_rebuild()?;
        mgr.reconcile_retirements(|id| segment_dirs.iter().any(|(active, _)| active == id))?;
        let rebuilt_at = std::time::Instant::now();
        let allocator = rust_olap::bitmap_registry::allocator(&repl_state.bitmap_registry)?;
        let native_legacy = startup.is_none() && {
            let cat = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("legacy catalog lock: {e}"))?;
            let table = cat.get_table(table_name).context("legacy table missing")?;
            table
                .segments()
                .iter()
                .any(|segment| !table.committed_validity().contains_key(&segment.id))
        };
        if !segment_dirs.is_empty() {
            // Rebuild the PK index oldest-first (last-writer-wins). Local
            // segments read their Parquet from disk; S3-backed segments stream
            // their PK columns from object storage into memory — no local copy
            // (compute/storage separation). The validity bitmap always lives
            // locally alongside the segment dir. Streaming runs on the
            // multi-threaded runtime's main worker, where block_in_place +
            // block_on is valid.
            let pk_cols = mgr.projected_columns();
            for ((seg_id, seg_dir), location) in segment_dirs.iter().zip(&segment_locations) {
                let bitmap = authoritative_recovery_bitmap(
                    catalog,
                    table_name,
                    seg_id,
                    data_dir,
                    startup.as_ref(),
                    &allocator,
                )?;
                if let Some(url) = location {
                    let s3_config = repl_state.object_store_config.as_ref().with_context(|| {
                        format!(
                            "segment '{seg_id}' is stored in S3 ({url}) but no object storage \
                             config is available for PK index rebuild"
                        )
                    })?;
                    tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current().block_on(async {
                            use futures::StreamExt;
                            let (_, mut stream) = rust_olap::object_storage::stream_record_batches(
                                s3_config,
                                url,
                                Some(&pk_cols),
                            )
                            .await?;
                            let mut next = 0;
                            while let Some(batch) = stream.next().await {
                                next = mgr.index_segment_batches_at(
                                    seg_id,
                                    &[batch?],
                                    bitmap.as_deref(),
                                    next,
                                )?;
                            }
                            anyhow::Ok(())
                        })
                    })?;
                } else {
                    rebuild_local_projected(&mut mgr, seg_id, seg_dir, bitmap.as_deref())?;
                }
            }
            println!(
                "Rebuilt PK index for '{table_name}': {} entries from {} segments",
                mgr.len()?,
                segment_dirs.len(),
            );
        }
        // Regenerate live validity from committed physical ground truth. An
        // uncheckpointed producer's persisted invalidation cannot hide the
        // previous durable row before Kafka replay reconstructs its successor.
        migrate_native_masks(
            catalog,
            data_dir,
            table_name,
            &repl_state.bitmap_registry,
            &mgr,
            validity_store.as_ref(),
            native_legacy,
        )?;
        mgr.flush()?;
        mgr.publish_metrics(table_name)?;
        for partition in 0..partition_count {
            if let Some(offset) = mgr.covered_offset(partition)? {
                if startup.is_some() {
                    anyhow::ensure!(
                        checkpoint
                            .get(partition)
                            .is_some_and(|committed| offset <= committed),
                        "local PK coverage exceeds the pinned Iceberg snapshot watermark"
                    );
                } else {
                    checkpoint.update(partition, offset);
                }
            }
        }
        mutable_provider
            .refresh_immutable_from_catalog(catalog, table_name)
            .context("install regenerated committed validity handles")?;
        metrics::histogram!("flaredb_pk_rebuild_seconds", "table" => table_name.to_owned())
            .record(rebuilt_at.elapsed().as_secs_f64());
        mgr.finish_rebuild()?;
        drop(mgr);
        Some(arc)
    } else {
        None
    };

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

    // Admit all permanent queues plus one raw ingress slot together before
    // spawning any consumer. Otherwise individually feasible partitions could
    // occupy the entire normal lane and permanently prevent their first record.
    let native_per_partition = IngestionTask::native_quota(config)?;
    let mut native_grant = repl_state.worker_memory_pool.as_ref().map(|pool| {
        let all_native = native_per_partition.checked_mul(partition_segments.len()).context("partition native quota overflow")?;
        let startup = all_native.checked_add(config.max_record_bytes).context("native/raw startup quota overflow")?;
        let mut grant = pool.try_reserve(rust_olap::cache_memory_pool::WorkerMemoryKind::NativeIngress, startup).with_context(|| format!("all {} Kafka partitions plus one raw record slot cannot fit worker capacity; reduce FLAREDB_KAFKA_QUEUE_KIB or FLAREDB_MAX_RECORD_BYTES", partition_segments.len()))?;
        grant.shrink(config.max_record_bytes);
        Ok::<_, anyhow::Error>(grant)
    }).transpose()?;

    let mut tasks = Vec::with_capacity(partition_segments.len());
    let mutation_coordinator =
        rust_olap::ingestion::mutation_coordination::TableMutationCoordinator::new(
            partition_segments.len(),
            repl_state.worker_memory_pool.as_ref(),
        )?;
    for (idx, mutable_segment) in partition_segments.into_iter().enumerate() {
        let partition =
            i32::try_from(idx).context("partition index exceeds i32 in task spawn loop")?;
        let task = IngestionTask::start(
            config.clone(),
            Arc::clone(&repl_state.seal_limiter),
            repl_state.worker_memory_pool.clone(),
            native_grant
                .as_mut()
                .map(|grant| grant.split_off(native_per_partition))
                .transpose()?,
            Arc::clone(&mutation_coordinator),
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
