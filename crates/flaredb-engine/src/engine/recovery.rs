use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::prelude::SessionContext;

use crate::catalog::Catalog;
use crate::iceberg_sink::OffsetWatermark;
use crate::indexer::IndexJob;
pub use crate::indexer::{
    TableIndexInfo, collect_inverted_index_jobs, collect_range_index_jobs, collect_star_tree_jobs,
};
use crate::ingestion::config::IngestionConfig;
use crate::ingestion::live_table::LiveTable;
use crate::ingestion::mutable_segment::MutableSegment;
use crate::upsert::manager::PartitionUpsertManager;
use crate::write::{SegmentLimits, TableWriter, WriterParts};

use super::notice::Notices;
use super::{ActiveIngestion, EngineState};

pub fn recover_indexes(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    state: &EngineState,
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
                if crate::health::status_nonblocking(&state.recovery, name)
                    == Some(crate::health::RecoveryStatus::Unavailable)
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
                Some(TableIndexInfo::new(name, table, table.segments().to_vec()))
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
    state.indexer.submit(all_jobs);

    state.notices.info(format_args!(
        "Index recovery: {job_count} index builds needed across {tables_needing_indexing} tables",
    ));

    Ok(())
}

/// The startup order.
///
/// The in-memory catalog is first made to hold the tables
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
    state: &EngineState,
) -> Result<()> {
    let load =
        crate::committed_recovery::load_catalog_from_iceberg(catalog, &state.iceberg_sink).await?;
    for name in &load.not_in_iceberg {
        state.notices.warn(format_args!(
            "Table '{name}' is in the catalog but not in Iceberg, so it is dropped from memory"
        ));
    }
    let definition_failures = load.failures;
    let iceberg_tables = load.iceberg_tables;
    if let Some(dir) = config_dir
        && let Err(e) = crate::engine::config_files::load_table_configs(
            dir,
            catalog,
            brokers,
            &state.iceberg_sink,
            &state.pk_index_registry,
            &definition_failures
                .iter()
                .map(|failure| failure.table.clone())
                .collect::<std::collections::HashSet<_>>(),
            &state.notices,
        )
        .await
    {
        super::startup::record_startup_error(
            &state.notices,
            &state.task_health,
            "table-config-loader",
            &e,
        );
    }
    super::startup::seed_recovery_registry(&state.recovery, catalog)?;
    for failure in definition_failures {
        state.notices.warn(format_args!(
            "Failed to read the definition of '{}': {:#}",
            failure.table, failure.error
        ));
        record_unavailable_table(state, &failure.table, &failure.error)?;
    }
    // The complete Iceberg listing that installed the catalog is the authority
    // for which local directories belong to a table that exists. A failed
    // listing already aborted startup; nothing was removed.
    remove_local_tables_absent_from_iceberg(data_dir, catalog, &iceberg_tables, &state.notices)?;
    recover_committed_tables(data_dir, catalog, state).await
}

/// Returns every table UUID recorded by the directory's segment index records,
/// in directory order; records without a UUID contribute nothing.
fn local_record_uuids(table_dir: &Path) -> Result<Vec<String>> {
    let mut uuids = Vec::new();
    for entry in std::fs::read_dir(table_dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let Some(record) = crate::index_state::IndexRecord::read(&entry.path())? else {
            continue;
        };
        if let Some(uuid) = record.table_uuid {
            uuids.push(uuid);
        }
    }
    Ok(uuids)
}

/// Delete local table directories that belong to no table that exists, and
/// directories still bound to a dropped generation of a reused table name.
///
/// A DROP deletes the Iceberg table first (the durable step) and then the local
/// table directory. A crash between the two leaves the directory behind; a
/// table of that name no longer exists, or its Iceberg UUID differs from the
/// one the directory records, so the directory is garbage and is removed here.
///
/// A directory is kept when its name is in the complete Iceberg listing (even
/// if its definition could not be installed and it is not in the catalog) or in
/// the recovered catalog (an `Unavailable` table). A directory with no index
/// record cannot be proven stale and is kept; committed recovery binds or
/// retires each record by its committed-file identity.
fn remove_local_tables_absent_from_iceberg(
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    iceberg_tables: &[String],
    notices: &Notices,
) -> Result<()> {
    let tables_dir = data_dir.join("tables");
    let entries = match std::fs::read_dir(&tables_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(error).with_context(|| {
                format!("list local table directories in '{}'", tables_dir.display())
            });
        }
    };
    let catalog_tables: std::collections::HashMap<String, String> = {
        let catalog = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        catalog
            .list_tables()
            .into_iter()
            .filter_map(|name| {
                catalog
                    .get_table(name)
                    .map(|table| (name.to_owned(), table.table_uuid().to_owned()))
            })
            .collect()
    };
    let iceberg_tables: std::collections::HashSet<&str> =
        iceberg_tables.iter().map(String::as_str).collect();
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = entry.path();
        let Some(current_uuid) = catalog_tables.get(&name) else {
            if iceberg_tables.contains(name.as_str()) {
                // Iceberg holds the table but its definition could not be
                // installed: keep its local state rather than delete a live
                // table's directory.
                continue;
            }
            std::fs::remove_dir_all(&path).with_context(|| {
                format!(
                    "delete local directory '{}' of a table Iceberg does not hold",
                    path.display()
                )
            })?;
            notices.warn(format_args!(
                "Deleted local state of '{name}': Iceberg does not hold the table"
            ));
            continue;
        };
        let recorded_uuids = local_record_uuids(&path)?;
        if recorded_uuids.is_empty() {
            // No index record names a generation (the table has no sidecars, or
            // the state predates the field): keep it and let committed recovery
            // bind or retire it by its committed-file identity.
            continue;
        }
        if recorded_uuids.iter().any(|uuid| uuid != current_uuid) {
            std::fs::remove_dir_all(&path).with_context(|| {
                format!(
                    "delete local directory '{}' of a dropped table generation",
                    path.display()
                )
            })?;
            notices.warn(format_args!(
                "Deleted local state of '{name}': its index records name another table generation"
            ));
        }
    }
    Ok(())
}

/// Rebuild every table's committed state from Iceberg before any query is served
/// (see [`crate::committed_recovery`]).
///
/// A table that cannot be rebuilt is
/// marked `Unavailable` with the cause: queries against it are refused with that
/// cause and its ingestion is not started.
///
/// # Errors
/// The catalog cannot be read or saved.
pub async fn recover_committed_tables(
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &EngineState,
) -> Result<()> {
    let failures = crate::committed_recovery::recover_committed_tables(
        data_dir,
        catalog,
        crate::engine::recovery_targets(state),
    )
    .await?;
    for failure in failures {
        state.notices.warn(format_args!(
            "Failed to recover committed state of '{}': {:#}",
            failure.table, failure.error
        ));
        record_unavailable_table(state, &failure.table, &failure.error)?;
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
pub(crate) fn recover_ingestions_tracked(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
) -> Result<()> {
    let mut tables_to_recover: Vec<(String, IngestionConfig)> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let config = table.running_ingestion_config()?.clone();
                Some((name.to_owned(), config))
            })
            .collect()
    };
    // A table whose committed state could not be rebuilt starts no ingestion.
    tables_to_recover.retain(|(name, _)| {
        crate::health::status_nonblocking(&state.recovery, name)
            != Some(crate::health::RecoveryStatus::Unavailable)
    });

    // A table that is already ingesting keeps its pipeline: a second one would
    // replace it without stopping it.
    for (table_name, _) in &tables_to_recover {
        if state.active_ingestions.contains_key(table_name) {
            crate::health::mark(
                &state.recovery,
                table_name,
                crate::health::RecoveryStatus::Ready,
            )?;
        }
    }
    tables_to_recover.retain(|(name, _)| !state.active_ingestions.contains_key(name));

    if tables_to_recover.is_empty() {
        return Ok(());
    }

    let total = tables_to_recover.len();
    state
        .notices
        .info(format_args!("Recovering {total} ingestion(s)..."));

    let mut failures = 0;
    for (table_name, config) in tables_to_recover {
        match resume_ingestion(ctx, data_dir, catalog, state, &table_name, &config) {
            Ok(()) => {
                if let Err(e) = crate::health::mark(
                    &state.recovery,
                    &table_name,
                    crate::health::RecoveryStatus::Ready,
                ) {
                    state.notices.warn(format_args!(
                        "Warning: failed to mark '{table_name}' ready: {e}"
                    ));
                }
            }
            Err(e) => {
                state.notices.warn(format_args!(
                    "Failed to recover ingestion for '{table_name}': {e:#}"
                ));
                record_ingestion_start_failure(state, &table_name, &e)?;
                failures += 1;
            }
        }
    }

    if failures > 0 {
        state.notices.warn(format_args!(
            "{failures} of {total} ingestion(s) failed to recover — run .status for details"
        ));
    }

    Ok(())
}

/// Mark a table whose committed state cannot be rebuilt `Unavailable` and
/// record the cause in ingestion health. Startup and a refused-drop rebuild share
/// this policy.
///
/// # Errors
/// A health registry lock is poisoned.
pub(crate) fn record_unavailable_table(
    state: &EngineState,
    table_name: &str,
    error: &anyhow::Error,
) -> Result<()> {
    crate::health::mark_unavailable(&state.recovery, table_name, &format!("{error:#}"))?;
    record_ingestion_failure(&state.health_registry, table_name, error)
}

/// Record a failed ingestion start exactly as startup does: mark the table
/// `Failed` and record the cause in the shared ingestion health registry.
///
/// # Errors
/// The health registry lock is poisoned.
pub(crate) fn record_ingestion_start_failure(
    state: &EngineState,
    table_name: &str,
    error: &anyhow::Error,
) -> Result<()> {
    let marked = crate::health::mark(
        &state.recovery,
        table_name,
        crate::health::RecoveryStatus::Failed,
    );
    let recorded = record_ingestion_failure(&state.health_registry, table_name, error);
    match (marked, recorded) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(mark), Ok(())) => Err(mark),
        (Ok(()), Err(record)) => Err(record),
        (Err(mark), Err(record)) => Err(anyhow::anyhow!(
            "marking '{table_name}' failed: {mark:#}; recording the failure failed: {record:#}"
        )),
    }
}

pub(crate) fn record_ingestion_failure(
    registry: &crate::health::HealthRegistry,
    table_name: &str,
    error: &anyhow::Error,
) -> Result<()> {
    registry
        .write()
        .map_err(|error| anyhow::anyhow!("ingestion health poisoned: {error}"))?
        .insert(
            table_name.to_owned(),
            crate::health::TableHealth {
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
pub(crate) fn recover_ingestions(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
) -> Result<()> {
    recover_ingestions_tracked(ctx, data_dir, catalog, state)
}

fn resume_ingestion(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
    table_name: &str,
    config: &IngestionConfig,
) -> Result<()> {
    let topic = config.topic.clone();

    start_ingestion_pipeline(ctx, data_dir, catalog, state, table_name, config)?;

    let active = state
        .active_ingestions
        .get(table_name)
        .context("pipeline just started but not in active map")?;
    for source in active
        .mutable_segments
        .read()
        .map_err(|e| anyhow::anyhow!("mutable segments lock poisoned: {e}"))?
        .iter()
    {
        state.notices.info(format_args!(
            "  Resuming ingestion for '{table_name}' from {topic} partition {} offset {}",
            source.partition(),
            source.start_offset()
        ));
    }

    Ok(())
}

/// Undo the session/provider/mutable registrations of a table whose activation
/// failed. Every step is attempted; the error is only for a poisoned registry.
fn unregister_started_table(ctx: &SessionContext, state: &EngineState, table_name: &str) {
    if let Err(error) = ctx.deregister_table(format!("public.{table_name}")) {
        tracing::warn!(table = %table_name, "failed to deregister table after failed start: {error:#}");
    }
    if let Err(error) = crate::ingestion::live_table::deregister_live_table(
        &state.table_provider_registry,
        table_name,
    ) {
        tracing::warn!(table = %table_name, "provider registry after failed start: {error:#}");
    }
    match state.mutable_segments_registry.write() {
        Ok(mut registry) => {
            registry.remove(table_name);
        }
        Err(error) => {
            tracing::warn!(table = %table_name, "mutable segments registry after failed start: {error}");
        }
    }
}

/// Stop a source whose start failed after registration and give back the
/// partitions that never activated.
///
/// Registration succeeded before this runs. A partition registration failure is
/// recorded in the table's health and does not fail activation; the failure
/// that reaches here after activation is the health report itself (a poisoned
/// health registry lock). Every partition context shares the source's
/// reservation slot, so dropping the source on return releases the reservation
/// only after the last context drops: a running task keeps it alive until the
/// dispatcher retires it, and pending contexts release it immediately. A
/// reservation refusal happens before any partition registers and leaves
/// nothing to retire.
fn stop_unregistered_source(source: &crate::ingestion::source::LiveSource) {
    source.request_shutdown();
    source.release_pending();
    for task in source.tasks() {
        task.request_shutdown();
    }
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
    state: &mut EngineState,
    table_name: &str,
    config: &IngestionConfig,
) -> Result<()> {
    anyhow::ensure!(
        crate::health::status_nonblocking(&state.recovery, table_name)
            != Some(crate::health::RecoveryStatus::Unavailable),
        "table '{table_name}' is unavailable: its committed state could not be rebuilt from Iceberg, so ingestion will not start"
    );
    let watermark = committed_watermark(state, table_name, config)?;
    let PipelineInputs {
        schema,
        transforms: transform_configs,
        upsert: upsert_config,
    } = table_pipeline_inputs(catalog, table_name)?;
    // A schema ingestion cannot buffer never reserves memory or probes a topic.
    MutableSegment::validate_schema(&schema)
        .with_context(|| format!("table '{table_name}' cannot be ingested"))?;
    let runtime = ensure_runtime(state)?;
    let mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>> = Arc::new(RwLock::new(Vec::new()));
    let mutable_provider = live_provider(catalog, state, table_name, &schema, &mutable_segments)?;

    let shared_upsert_manager = shared_upsert_manager(state, table_name, upsert_config.as_ref())?;

    // The table reserves its worst case and probes its topic before it becomes
    // query-visible: a table that does not fit the shared pool does not start.
    let metadata = Arc::new(crate::ingestion::task::TopicMetadata::new(
        config,
        state.source_metadata_timeout,
    )?);
    let reservation = runtime.reserve_table(config)?;
    // A new source reports its own health: what an earlier run of this table
    // recorded is not about it.
    crate::health::clear_table_health(&state.health_registry, table_name)?;
    let (memory_pool, index_queue) = runtime.writer_resources();
    let writer = TableWriter::new(
        WriterParts {
            table_name: table_name.to_owned(),
            source: config.topic.clone(),
            limits: segment_limits(config),
            schema,
            transforms: transform_configs,
            upsert_manager: shared_upsert_manager,
            catalog: Arc::clone(catalog),
            data_dir: data_dir.to_path_buf(),
            provider: Arc::clone(&mutable_provider),
            bitmap_registry: Arc::clone(&state.bitmap_registry),
            iceberg_sink: Arc::clone(&state.iceberg_sink),
            memory_pool,
            index_queue,
            watermark,
        },
        reservation,
    )?;
    let source = crate::ingestion::source::LiveSource::new(
        crate::ingestion::source::TableSource {
            notices: state.notices.clone(),
            config: config.clone(),
            health_registry: Arc::clone(&state.health_registry),
            runtime,
        },
        writer,
    );
    // INVARIANT: the provider is registered (and thus query-visible) ONLY AFTER
    // its immutable snapshot has been refreshed in `live_provider`. The HTTP
    // server serves during background recovery, and `seed_recovery_registry`
    // gates ONLY ingestion+upsert tables as `Recovering` — an append-only
    // S3-backed table is `Ready` immediately, so any window between registration
    // and refresh would let a query hit a snapshot without its object-store
    // identity (FLA-108) and (for an upsert table) serve without validity
    // (FLA-127).
    let table_ref = format!("public.{table_name}");
    let registered = (|| -> Result<()> {
        if let Err(e) = ctx.deregister_table(&table_ref) {
            state.notices.warn(format_args!(
                "Warning: failed to deregister existing table '{table_name}': {e:#}"
            ));
        }
        ctx.register_table(
            table_ref,
            Arc::new(crate::table_provider::FlareTable::live(Arc::clone(
                &mutable_provider,
            ))),
        )
        .context("failed to register the live table with DataFusion")?;

        // Register the live provider so background tasks (index builds) can
        // refresh its immutable snapshot when the segment set changes outside
        // the flush path.
        crate::ingestion::live_table::register_live_table(
            &state.table_provider_registry,
            table_name,
            Arc::clone(&mutable_provider),
        )?;
        state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?
            .insert(table_name.to_owned(), Arc::clone(&mutable_segments));
        Ok(())
    })();
    if let Err(error) = registered {
        // A partial registration (session table done, provider registry or
        // mutable registry failed) must be undone before returning.
        unregister_started_table(ctx, state, table_name);
        return Err(error);
    }
    // Register before activating: on a registration failure nothing was
    // started, and on an activation failure the registrations are undone.
    if let Err(error) = source.refresh_now(&metadata) {
        stop_unregistered_source(&source);
        unregister_started_table(ctx, state, table_name);
        return Err(error);
    }

    let watcher = tokio::spawn(Arc::clone(&source).watch(metadata, state.source_refresh_interval));
    state.active_ingestions.insert(
        table_name.to_owned(),
        ActiveIngestion {
            source,
            watcher: Some(watcher),
            mutable_segments,
            topic: config.topic.clone(),
        },
    );
    Ok(())
}

const fn segment_limits(config: &IngestionConfig) -> SegmentLimits {
    SegmentLimits {
        max_rows: config.max_rows_per_segment,
        max_bytes: config.max_segment_bytes,
        max_duration: config.max_segment_duration,
    }
}

/// What the catalog says the table's pipeline is built from.
struct PipelineInputs {
    schema: SchemaRef,
    transforms: Option<Vec<crate::ingestion::transform::TransformConfig>>,
    upsert: Option<crate::upsert::UpsertConfig>,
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
/// other. CREATE or the startup step registered it (its keyspace and memtable
/// memory are reserved then, not here).
fn shared_upsert_manager(
    state: &EngineState,
    table_name: &str,
    upsert: Option<&crate::upsert::UpsertConfig>,
) -> Result<Option<Arc<std::sync::Mutex<PartitionUpsertManager>>>> {
    if upsert.is_none() {
        return Ok(None);
    }
    Ok(Some(state.pk_index_registry.shared_manager(table_name)?))
}

/// The offsets the table's Iceberg commits have recorded, checked against the
/// configured replay source.
fn committed_watermark(
    state: &EngineState,
    table_name: &str,
    config: &IngestionConfig,
) -> Result<Option<OffsetWatermark>> {
    let watermark = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current()
            .block_on(state.iceberg_sink.committed_watermark(table_name))
    })?;
    if let Some(watermark) = watermark.as_ref() {
        anyhow::ensure!(
            watermark.topic == config.topic,
            "committed watermark topic differs from configured replay source"
        );
    }
    Ok(watermark)
}

/// The shared ingestion runtime, created on first use. Its dispatcher starts
/// when the first table's partitions are activated.
fn ensure_runtime(
    state: &mut EngineState,
) -> Result<Arc<crate::ingestion::task::IngestionRuntime>> {
    if state.ingestion_runtime.is_none() {
        let memory_pool = state
            .ingestion_memory_pool
            .as_ref()
            .context("writer ingestion memory pool missing")?
            .clone();
        state.ingestion_runtime = Some(Arc::new(
            crate::ingestion::task::IngestionRuntime::new(memory_pool, state.indexer.queue())
                .with_kafka_read_ahead(state.kafka_read_ahead_bytes),
        ));
    }
    state
        .ingestion_runtime
        .as_ref()
        .map(Arc::clone)
        .context("ingestion runtime missing")
}

/// The queryable provider of an ingestion table: the sealed segments the
/// catalog holds (with their object-store identity and, for an upsert table,
/// their validity) plus the live mutable sources.
fn live_provider(
    catalog: &Arc<RwLock<Catalog>>,
    state: &EngineState,
    table_name: &str,
    schema: &SchemaRef,
    mutable_segments: &Arc<RwLock<Vec<Arc<MutableSegment>>>>,
) -> Result<Arc<LiveTable>> {
    let provider = LiveTable::new(
            Arc::clone(schema),
            Vec::new(),
            Arc::clone(mutable_segments),
        )?
        .with_object_store_config(state.object_store_config.clone())
        // The process-wide index LRU caches, as OlapSchema's tables use: a live
        // table's segment handles serve both its scans and its index-answered
        // queries (FLA-113).
        .with_index_caches(
            Arc::clone(&state.star_tree_cache),
            Some(Arc::clone(&state.inverted_cache)),
            Some(Arc::clone(&state.bloom_cache)),
            state.range_cache.as_ref().map(Arc::clone),
        )
        // Share the SAME validity-bitmap registry the startup step filled and
        // that OlapSchema uses, so the immutable snapshot carries each committed
        // upsert segment's valid_doc_ids and excludes invalidated rows (FLA-127).
        .with_bitmap_registry(Arc::clone(&state.bitmap_registry));
    let provider = match &state.decoded_column_cache {
        Some(cache) => provider.with_column_cache(Arc::clone(cache)),
        None => provider,
    };
    let provider = match &state.ingestion_memory_pool {
        Some(pool) => provider.with_memory_pool(pool),
        None => provider,
    };
    let provider = Arc::new(provider);
    provider
        .refresh_from_catalog(catalog, table_name)
        .context("failed to build immutable snapshot for live provider")?;
    Ok(provider)
}
