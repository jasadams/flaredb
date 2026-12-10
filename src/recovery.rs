use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::prelude::SessionContext;

use rust_olap::catalog::Catalog;
use rust_olap::iceberg_sink::OffsetWatermark;
use rust_olap::index_state::SidecarKind;
use rust_olap::indexer::{IndexAction, IndexJob};
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::ingestion::task::IngestionTask;
use rust_olap::star_tree::StarTreeConfig;
use rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;
use rust_olap::table_provider::SegmentTable;
use rust_olap::upsert::manager::PartitionUpsertManager;

use crate::repl::{ActiveIngestion, ReplState};

pub struct TableIndexInfo {
    pub name: String,
    pub star_tree_config: Option<StarTreeConfig>,
    pub inverted_columns: Option<Vec<String>>,
    pub range_columns: Option<Vec<String>>,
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
        let needs_build = match seg.indexes.config_hash(SidecarKind::StarTree) {
            None => true,
            Some(existing_hash) if existing_hash != config_hash => true,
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
        let needs_build = match seg.indexes.config_hash(SidecarKind::Inverted) {
            None => true,
            Some(existing_hash) if existing_hash != config_hash => true,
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

pub fn collect_range_index_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref columns) = table.range_columns else {
        return Vec::new();
    };
    let config_hash = rust_olap::catalog::compute_range_index_hash(columns);
    table
        .segments
        .iter()
        .filter(|seg| {
            let seg_dir = table_dir.join(&seg.id);
            match seg.indexes.config_hash(SidecarKind::Range) {
                None => true,
                Some(existing) if existing != config_hash => true,
                Some(_) => columns
                    .iter()
                    .any(|column| !seg_dir.join(format!("range_{column}.idx")).exists()),
            }
        })
        .map(|seg| IndexJob {
            table_name: table.name.clone(),
            segment_id: seg.id.clone(),
            action: IndexAction::RangeIndex {
                columns: columns.clone(),
                config_hash: config_hash.clone(),
            },
        })
        .collect()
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
                // A table whose committed state could not be rebuilt has no
                // segments to index.
                if rust_olap::health::status_nonblocking(&repl_state.recovery, name)
                    == Some(rust_olap::health::RecoveryStatus::Unavailable)
                {
                    return None;
                }
                let table = cat.get_table(name)?;
                let has_any_index = table.star_tree_config().is_some()
                    || table.inverted_index_columns().is_some()
                    || table.range_index_columns().is_some();
                if !has_any_index {
                    return None;
                }
                Some(TableIndexInfo {
                    name: name.to_owned(),
                    star_tree_config: table.star_tree_config().cloned(),
                    inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
                    range_columns: table.range_index_columns().map(<[String]>::to_vec),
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
        all_jobs.extend(collect_range_index_jobs(table, &table_dir));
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

/// The startup order. The in-memory catalog is first made to hold the tables
/// Iceberg holds, with the settings their Iceberg tables declare. The tables the
/// config files describe then exist (created, or their settings synced). Then
/// every table's sealed state is rebuilt from Iceberg. Only after that may a
/// query be served or an ingestion started.
///
/// # Errors
/// Iceberg cannot be listed, or the catalog cannot be read or saved.
pub async fn prepare_committed_state(
    config_dir: Option<&Path>,
    brokers: Option<&str>,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
) -> Result<()> {
    let definition_failures =
        rust_olap::committed_recovery::load_catalog_from_iceberg(catalog, &repl_state.iceberg_sink)
            .await?;
    if let Some(dir) = config_dir
        && let Err(e) = crate::table_config_loader::load_table_configs(
            dir,
            catalog,
            brokers,
            &repl_state.iceberg_sink,
            &definition_failures
                .iter()
                .map(|failure| failure.table.clone())
                .collect(),
        )
        .await
    {
        crate::record_startup_error(&repl_state.task_health, "table-config-loader", &e);
    }
    crate::seed_recovery_registry(&repl_state.recovery, catalog)?;
    for failure in definition_failures {
        eprintln!(
            "Failed to read the definition of '{}': {:#}",
            failure.table, failure.error
        );
        rust_olap::health::mark_unavailable(
            &repl_state.recovery,
            &failure.table,
            &format!("{:#}", failure.error),
        )?;
        record_ingestion_failure(&repl_state.health_registry, &failure.table, &failure.error)?;
    }
    recover_committed_tables(data_dir, catalog, repl_state).await
}

/// Rebuild every table's committed state from Iceberg before any query is served
/// (see [`rust_olap::committed_recovery`]). A table that cannot be rebuilt is
/// marked `Unavailable` with the cause: queries against it are refused with that
/// cause and its ingestion is not started.
///
/// # Errors
/// The catalog cannot be read or saved.
pub async fn recover_committed_tables(
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
) -> Result<()> {
    let recovery = &repl_state.recovery;
    let failures = rust_olap::committed_recovery::recover_committed_tables(
        data_dir,
        catalog,
        rust_olap::committed_recovery::RecoveryTargets {
            sink: &repl_state.iceberg_sink,
            bitmap_registry: &repl_state.bitmap_registry,
            pk_index_registry: &repl_state.pk_index_registry,
            parquet_metadata_cache: &repl_state.parquet_metadata_cache,
            star_tree_cache: &repl_state.star_tree_cache,
            inverted_cache: &repl_state.inverted_cache,
            bloom_cache: &repl_state.bloom_cache,
            range_cache: repl_state.range_cache.as_deref(),
        },
    )
    .await?;
    for failure in failures {
        eprintln!(
            "Failed to recover committed state of '{}': {:#}",
            failure.table, failure.error
        );
        rust_olap::health::mark_unavailable(
            recovery,
            &failure.table,
            &format!("{:#}", failure.error),
        )?;
        record_ingestion_failure(&repl_state.health_registry, &failure.table, &failure.error)?;
    }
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
    let mut tables_to_recover: Vec<(String, IngestionConfig)> = {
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
    // A table whose committed state could not be rebuilt starts no ingestion.
    tables_to_recover.retain(|(name, _)| {
        rust_olap::health::status_nonblocking(recovery_registry, name)
            != Some(rust_olap::health::RecoveryStatus::Unavailable)
    });

    if tables_to_recover.is_empty() {
        return Ok(());
    }

    let budget = repl_state
        .ingestion_budget
        .as_ref()
        .context("writer ingestion budget missing")?
        .clone();
    let mut partition_capacity = 0usize;
    let mut minimum_input_capture = 0usize;
    let mut source_baseline_bytes = 0usize;
    for (table, config) in &tables_to_recover {
        let partitions =
            usize::try_from(rust_olap::ingestion::task::fetch_partition_count(config)?)?;
        let schema = {
            let cat = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("catalog sizing poisoned: {e}"))?;
            Arc::clone(
                cat.get_table(table)
                    .context("configured table disappeared during startup")?
                    .schema(),
            )
        };
        partition_capacity = partition_capacity
            .checked_add(partitions)
            .context("startup partition count overflow")?;
        minimum_input_capture =
            minimum_input_capture.max(MutableSegment::minimum_managed_input_capture(&schema)?);
        source_baseline_bytes = MutableSegment::managed_baseline_bytes(&schema)?
            .checked_mul(partitions)
            .and_then(|bytes| source_baseline_bytes.checked_add(bytes))
            .context("source baseline overflow")?;
    }
    repl_state.ingestion_runtime =
        Some(Arc::new(rust_olap::ingestion::task::IngestionRuntime::new(
            budget,
            partition_capacity,
            source_baseline_bytes,
            minimum_input_capture,
        )?));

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
                record_ingestion_failure(&repl_state.health_registry, &table_name, &e)?;
                failures += 1;
            }
        }
    }

    if let Some(runtime) = &repl_state.ingestion_runtime {
        runtime.start()?;
    }

    if failures > 0 {
        eprintln!("{failures} of {total} ingestion(s) failed to recover — run .status for details");
    }

    Ok(())
}

pub fn record_ingestion_failure(
    registry: &rust_olap::health::HealthRegistry,
    table_name: &str,
    error: &anyhow::Error,
) -> Result<()> {
    registry
        .write()
        .map_err(|error| anyhow::anyhow!("ingestion health poisoned: {error}"))?
        .insert(
            table_name.to_owned(),
            rust_olap::health::TableHealth {
                status: "error".to_owned(),
                last_flush_at: None,
                flush_count: 0,
                latest_offset: None,
                partition: None,
                error: Some(format!("{error:#}")),
            },
        );
    Ok(())
}

/// Recover ingestions for callers that have no listener to gate (the REPL),
/// against the recovery registry the state carries so an `Unavailable` table is
/// still skipped.
pub fn recover_ingestions(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let registry = Arc::clone(&repl_state.recovery);
    recover_ingestions_tracked(ctx, data_dir, catalog, repl_state, &registry)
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
    for source in active
        .mutable_segments
        .read()
        .map_err(|e| anyhow::anyhow!("mutable segments lock poisoned: {e}"))?
        .iter()
    {
        println!(
            "  Resuming ingestion for '{table_name}' from {topic} partition {} offset {}",
            source.partition(),
            source.start_offset()
        );
    }

    Ok(())
}

/// Admit the complete first-start fixed layout before publishing a command's
/// ingestion configuration. The temporary sources validate actual baseline
/// allocation under existing reader pins; they are released before intake.
pub fn preflight_ingestion_start(
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
    table_name: &str,
    config: &IngestionConfig,
) -> Result<Arc<rust_olap::ingestion::task::IngestionRuntime>> {
    let schema = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog preflight poisoned: {e}"))?;
        Arc::clone(
            cat.get_table(table_name)
                .context("ingestion table missing")?
                .schema(),
        )
    };
    let count = usize::try_from(rust_olap::ingestion::task::fetch_partition_count(config)?)?;
    if let Some(runtime) = repl_state.ingestion_runtime.as_ref() {
        runtime.check_registration(count)?;
        return Ok(Arc::clone(runtime));
    }
    let budget = repl_state
        .ingestion_budget
        .as_ref()
        .context("writer ingestion budget missing")?
        .clone();
    let baseline = MutableSegment::managed_baseline_bytes(&schema)?
        .checked_mul(count)
        .context("source baseline overflow")?;
    let runtime = Arc::new(rust_olap::ingestion::task::IngestionRuntime::new(
        budget.clone(),
        count,
        baseline,
        MutableSegment::minimum_managed_input_capture(&schema)?,
    )?);
    let probe_bytes = count
        .checked_mul(std::mem::size_of::<Arc<MutableSegment>>())
        .context("startup probe directory overflow")?;
    let _probe_credit = budget.try_reserve_class(
        probe_bytes,
        rust_olap::memory_budget::AllocationClass::RuntimeOverhead,
    )?;
    let mut sources = Vec::new();
    sources.try_reserve_exact(count)?;
    for partition in 0..count {
        sources.push(Arc::new(MutableSegment::new_managed(
            Arc::clone(&schema),
            i32::try_from(partition)?,
            0,
            budget.clone(),
            false,
        )?));
    }
    drop(sources);
    Ok(runtime)
}

/// Start the pipeline of one ingestion table: one mutable segment and task per
/// source partition, resuming one past the offset each partition last committed
/// to Iceberg.
///
/// The table's sealed segments, and for an upsert table its primary-key index and
/// validity, are the ones the startup step ([`crate::committed_recovery`]) built
/// from Iceberg; a table first started here has none.
pub fn start_ingestion_pipeline(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: &IngestionConfig,
) -> Result<()> {
    anyhow::ensure!(
        rust_olap::health::status_nonblocking(&repl_state.recovery, table_name)
            != Some(rust_olap::health::RecoveryStatus::Unavailable),
        "table '{table_name}' is unavailable: its committed state could not be rebuilt from Iceberg, so ingestion will not start"
    );
    let watermark = committed_watermark(repl_state, table_name, config)?;
    let PipelineInputs {
        schema,
        transforms: transform_configs,
        upsert: upsert_config,
    } = table_pipeline_inputs(catalog, table_name)?;
    let (partition_count, started_runtime) = ensure_runtime(repl_state, config, &schema)?;
    let committed_offsets = committed_resume_offsets(watermark.as_ref(), partition_count);
    let partition_segments = new_partition_sources(
        repl_state,
        &schema,
        upsert_config.is_some(),
        &committed_offsets,
    )?;
    let mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>> = Arc::new(RwLock::new(
        partition_segments.iter().map(Arc::clone).collect(),
    ));
    let mutable_provider =
        live_provider(catalog, repl_state, table_name, &schema, &mutable_segments)?;

    let shared_upsert_manager =
        shared_upsert_manager(repl_state, table_name, upsert_config.as_ref())?;

    // INVARIANT: the provider is registered (and thus query-visible) ONLY AFTER
    // its immutable snapshot has been refreshed in `live_provider`. The HTTP
    // server serves during background recovery, and `seed_recovery_registry`
    // gates ONLY ingestion+upsert tables as `Recovering` — an append-only
    // S3-backed table is `Ready` immediately, so any window between registration
    // and refresh would let a query hit a snapshot without its object-store
    // identity (FLA-108) and (for an upsert table) serve without validity
    // (FLA-127).
    let table_ref = format!("public.{table_name}");
    if let Err(e) = ctx.deregister_table(&table_ref) {
        eprintln!("Warning: failed to deregister existing table '{table_name}': {e:#}");
    }
    ctx.register_table(
        table_ref,
        Arc::clone(&mutable_provider) as Arc<dyn datafusion::catalog::TableProvider>,
    )
    .context("failed to register MutableTableProvider with DataFusion")?;

    // Register the live provider so background tasks (index builds) can refresh
    // its immutable snapshot when the segment set changes outside the flush
    // path.
    rust_olap::ingestion::mutable_table_provider::register_table_provider(
        &repl_state.table_provider_registry,
        table_name,
        Arc::clone(&mutable_provider),
    )?;

    let mut tasks = Vec::with_capacity(partition_segments.len());
    for ((idx, mutable_segment), committed) in partition_segments
        .into_iter()
        .enumerate()
        .zip(committed_offsets)
    {
        let partition =
            i32::try_from(idx).context("partition index exceeds i32 in task spawn loop")?;
        let task = IngestionTask::start(
            config.clone(),
            Arc::clone(&schema),
            Arc::clone(&mutable_segment),
            Arc::clone(catalog),
            data_dir.to_path_buf(),
            committed,
            partition,
            Arc::clone(&mutable_provider),
            transform_configs.clone(),
            shared_upsert_manager.as_ref().map(Arc::clone),
            Arc::clone(&repl_state.health_registry),
            Arc::clone(&repl_state.memory_pressure_flag),
            Arc::clone(&repl_state.bitmap_registry),
            Arc::clone(&repl_state.iceberg_sink),
            repl_state
                .ingestion_runtime
                .as_ref()
                .context("ingestion runtime missing")?,
        )
        .with_context(|| format!("failed to start ingestion task for partition {partition}"))?;
        tasks.push(task);
    }

    repl_state
        .mutable_segments_registry
        .write()
        .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?
        .insert(table_name.to_owned(), Arc::clone(&mutable_segments));
    repl_state.active_ingestions.insert(
        table_name.to_owned(),
        ActiveIngestion {
            tasks,
            mutable_segments,
            topic: config.topic.clone(),
            partition_count,
        },
    );
    if started_runtime {
        repl_state
            .ingestion_runtime
            .as_ref()
            .context("ingestion runtime missing")?
            .start()?;
    }
    Ok(())
}

/// What the catalog says the table's pipeline is built from.
struct PipelineInputs {
    schema: SchemaRef,
    transforms: Option<Vec<rust_olap::ingestion::transform::TransformConfig>>,
    upsert: Option<rust_olap::upsert::UpsertConfig>,
}

fn table_pipeline_inputs(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
) -> Result<PipelineInputs> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table_meta = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found in catalog"))?;
    let inputs = PipelineInputs {
        schema: Arc::clone(table_meta.schema()),
        transforms: table_meta.transform_configs().map(<[_]>::to_vec),
        upsert: table_meta.upsert_config().cloned(),
    };
    drop(cat);
    Ok(inputs)
}

/// One `PartitionUpsertManager` is shared by every partition of an upsert table
/// and registered once in the PK registry, so N partitions never clobber each
/// other. The startup step registered the one rebuilt from Iceberg; a table first
/// started here gets an empty one.
fn shared_upsert_manager(
    repl_state: &ReplState,
    table_name: &str,
    upsert: Option<&rust_olap::upsert::UpsertConfig>,
) -> Result<Option<Arc<std::sync::Mutex<PartitionUpsertManager>>>> {
    let Some(upsert) = upsert else {
        return Ok(None);
    };
    Ok(Some(rust_olap::upsert::shared_manager(
        &repl_state.pk_index_registry,
        table_name,
        upsert,
    )?))
}

/// The offsets the table's Iceberg commits have recorded, checked against the
/// configured replay source.
fn committed_watermark(
    repl_state: &ReplState,
    table_name: &str,
    config: &IngestionConfig,
) -> Result<Option<OffsetWatermark>> {
    let watermark = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current()
            .block_on(repl_state.iceberg_sink.committed_watermark(table_name))
    })?;
    if let Some(watermark) = watermark.as_ref() {
        anyhow::ensure!(
            watermark.topic == config.topic,
            "committed watermark topic differs from configured replay source"
        );
    }
    Ok(watermark)
}

/// The offset each of `partition_count` source partitions last committed, in
/// partition order. Ingestion resumes one past each.
fn committed_resume_offsets(
    watermark: Option<&OffsetWatermark>,
    partition_count: i32,
) -> Vec<Option<i64>> {
    (0..partition_count)
        .map(|partition| watermark.and_then(|mark| mark.offset(partition)))
        .collect()
}

/// Make sure the shared ingestion runtime exists and admits this table's
/// partitions. Returns the partition count and whether this call created the
/// runtime, which the caller then starts once the table is registered.
fn ensure_runtime(
    repl_state: &mut ReplState,
    config: &IngestionConfig,
    schema: &SchemaRef,
) -> Result<(i32, bool)> {
    let partition_count =
        rust_olap::ingestion::task::fetch_partition_count(config).with_context(|| {
            format!(
                "failed to fetch partition count for topic '{}'",
                config.topic
            )
        })?;
    let created = repl_state.ingestion_runtime.is_none();
    if created {
        let budget = repl_state
            .ingestion_budget
            .as_ref()
            .context("writer ingestion budget missing")?
            .clone();
        repl_state.ingestion_runtime =
            Some(Arc::new(rust_olap::ingestion::task::IngestionRuntime::new(
                budget,
                usize::try_from(partition_count)?,
                MutableSegment::managed_baseline_bytes(schema)?
                    .checked_mul(usize::try_from(partition_count)?)
                    .context("source baseline overflow")?,
                MutableSegment::minimum_managed_input_capture(schema)?,
            )?));
    }
    repl_state
        .ingestion_runtime
        .as_ref()
        .context("ingestion runtime missing")?
        .check_registration(usize::try_from(partition_count)?)?;
    Ok((partition_count, created))
}

/// One mutable segment per source partition, starting one past its committed
/// offset.
fn new_partition_sources(
    repl_state: &ReplState,
    schema: &SchemaRef,
    upsert: bool,
    committed_offsets: &[Option<i64>],
) -> Result<Vec<Arc<MutableSegment>>> {
    let runtime = repl_state
        .ingestion_runtime
        .as_ref()
        .context("ingestion runtime not initialized")?;
    committed_offsets
        .iter()
        .enumerate()
        .map(|(partition, committed)| {
            Ok(Arc::new(MutableSegment::new_managed(
                Arc::clone(schema),
                i32::try_from(partition).context("partition index exceeds i32")?,
                committed.map_or(0, |offset| offset + 1),
                runtime.budget(),
                upsert,
            )?))
        })
        .collect()
}

/// The queryable provider of an ingestion table: the sealed segments the
/// catalog holds (with their object-store identity and, for an upsert table,
/// their validity) plus the live mutable sources.
fn live_provider(
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
    table_name: &str,
    schema: &SchemaRef,
    mutable_segments: &Arc<RwLock<Vec<Arc<MutableSegment>>>>,
) -> Result<Arc<MutableTableProvider>> {
    let immutable_table: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(SegmentTable::new(
        Arc::clone(schema),
        Vec::new(),
        Arc::clone(&repl_state.parquet_metadata_cache),
    ));
    let provider = Arc::new(
        MutableTableProvider::new(
            Arc::clone(schema),
            immutable_table,
            Arc::clone(mutable_segments),
            Arc::clone(&repl_state.parquet_metadata_cache),
        )?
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
        // Share the SAME validity-bitmap registry the startup step filled and
        // that OlapSchema uses, so the immutable snapshot carries each committed
        // upsert segment's valid_doc_ids and excludes invalidated rows (FLA-127).
        .with_bitmap_registry(Arc::clone(&repl_state.bitmap_registry)),
    );
    provider
        .refresh_immutable_from_catalog(catalog, table_name)
        .context("failed to build immutable snapshot for live provider")?;
    Ok(provider)
}

#[cfg(test)]
#[path = "recovery_acceptance.rs"]
mod acceptance;
