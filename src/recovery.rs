use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::prelude::SessionContext;

use rust_olap::catalog::Catalog;
use rust_olap::iceberg_sink::OffsetWatermark;
use rust_olap::indexer::{IndexAction, IndexJob};
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::star_tree::StarTreeConfig;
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
        let needs_build = match seg.indexes.star_tree.as_ref() {
            None => true,
            Some(existing) if existing.config_hash != config_hash => true,
            Some(existing) => !existing.files_exist(&seg_dir),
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
        let needs_build = match seg.indexes.inverted.as_ref() {
            None => true,
            Some(existing) if existing.config_hash != config_hash => true,
            Some(existing) => !existing.files_exist(&seg_dir),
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
            match seg.indexes.range.as_ref() {
                None => true,
                Some(existing) if existing.config_hash != config_hash => true,
                Some(existing) => !existing.files_exist(&seg_dir),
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
    let load =
        rust_olap::committed_recovery::load_catalog_from_iceberg(catalog, &repl_state.iceberg_sink)
            .await?;
    let definition_failures = load.failures;
    let iceberg_tables = load.iceberg_tables;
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
        record_unavailable_table(repl_state, &failure.table, &failure.error)?;
    }
    // The complete Iceberg listing that installed the catalog is the authority
    // for which local directories belong to a table that exists. A failed
    // listing already aborted startup; nothing was removed.
    remove_local_tables_absent_from_iceberg(data_dir, catalog, &iceberg_tables)?;
    recover_committed_tables(data_dir, catalog, repl_state).await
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
        let Some(record) = rust_olap::index_state::IndexRecord::read(&entry.path())? else {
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
            eprintln!("Deleted local state of '{name}': Iceberg does not hold the table");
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
            eprintln!(
                "Deleted local state of '{name}': its index records name another table generation"
            );
        }
    }
    Ok(())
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
        record_unavailable_table(repl_state, &failure.table, &failure.error)?;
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
        rust_olap::health::status_nonblocking(&repl_state.recovery, name)
            != Some(rust_olap::health::RecoveryStatus::Unavailable)
    });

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
                    &repl_state.recovery,
                    &table_name,
                    rust_olap::health::RecoveryStatus::Ready,
                ) {
                    eprintln!("Warning: failed to mark '{table_name}' ready: {e}");
                }
            }
            Err(e) => {
                eprintln!("Failed to recover ingestion for '{table_name}': {e:#}");
                record_ingestion_start_failure(repl_state, &table_name, &e)?;
                failures += 1;
            }
        }
    }

    if failures > 0 {
        eprintln!("{failures} of {total} ingestion(s) failed to recover — run .status for details");
    }

    Ok(())
}

/// Mark a table whose committed state cannot be rebuilt `Unavailable` and
/// record the cause in ingestion health. Startup and a refused-drop rebuild share
/// this policy.
///
/// # Errors
/// A health registry lock is poisoned.
pub fn record_unavailable_table(
    repl_state: &ReplState,
    table_name: &str,
    error: &anyhow::Error,
) -> Result<()> {
    rust_olap::health::mark_unavailable(&repl_state.recovery, table_name, &format!("{error:#}"))?;
    record_ingestion_failure(&repl_state.health_registry, table_name, error)
}

/// Record a failed ingestion start exactly as startup does: mark the table
/// `Failed` and record the cause in the shared ingestion health registry.
///
/// # Errors
/// The health registry lock is poisoned.
pub fn record_ingestion_start_failure(
    repl_state: &ReplState,
    table_name: &str,
    error: &anyhow::Error,
) -> Result<()> {
    let marked = rust_olap::health::mark(
        &repl_state.recovery,
        table_name,
        rust_olap::health::RecoveryStatus::Failed,
    );
    let recorded = record_ingestion_failure(&repl_state.health_registry, table_name, error);
    match (marked, recorded) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(mark), Ok(())) => Err(mark),
        (Ok(()), Err(record)) => Err(record),
        (Err(mark), Err(record)) => Err(anyhow::anyhow!(
            "marking '{table_name}' failed: {mark:#}; recording the failure failed: {record:#}"
        )),
    }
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
    recover_ingestions_tracked(ctx, data_dir, catalog, repl_state)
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

/// Probe/register/activate one started source. Test-only probe injection lets a
/// test supply a multi-partition answer without a broker.
fn probe_and_start(
    source: &crate::table_source::LiveSource,
    metadata: &rust_olap::ingestion::task::TopicMetadata,
    probe: Option<Result<Option<i32>>>,
) -> Result<()> {
    probe.map_or_else(
        || source.refresh_now(metadata),
        |probe| source.apply_probe(probe),
    )
}

/// Undo the session/provider/mutable registrations of a table whose activation
/// failed. Every step is attempted; the error is only for a poisoned registry.
fn unregister_started_table(ctx: &SessionContext, repl_state: &ReplState, table_name: &str) {
    if let Err(error) = ctx.deregister_table(format!("public.{table_name}")) {
        tracing::warn!(table = %table_name, "failed to deregister table after failed start: {error:#}");
    }
    if let Err(error) = rust_olap::ingestion::mutable_table_provider::deregister_table_provider(
        &repl_state.table_provider_registry,
        table_name,
    ) {
        tracing::warn!(table = %table_name, "provider registry after failed start: {error:#}");
    }
    match repl_state.mutable_segments_registry.write() {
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
fn stop_unregistered_source(source: &crate::table_source::LiveSource) {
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
    repl_state: &mut ReplState,
    table_name: &str,
    config: &IngestionConfig,
) -> Result<()> {
    start_ingestion_pipeline_with(ctx, data_dir, catalog, repl_state, table_name, config, None)
}

/// Test-only entry point that supplies the topic metadata answer, so a
/// multi-partition refusal is exercised through the real start path.
#[cfg(test)]
pub(crate) fn start_ingestion_pipeline_with_probe(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: &IngestionConfig,
    probe: Result<Option<i32>>,
) -> Result<()> {
    start_ingestion_pipeline_with(
        ctx,
        data_dir,
        catalog,
        repl_state,
        table_name,
        config,
        Some(probe),
    )
}

fn start_ingestion_pipeline_with(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: &IngestionConfig,
    probe: Option<Result<Option<i32>>>,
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
    // A schema ingestion cannot buffer never reserves memory or probes a topic.
    MutableSegment::validate_schema(&schema)
        .with_context(|| format!("table '{table_name}' cannot be ingested"))?;
    let runtime = ensure_runtime(repl_state)?;
    let mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>> = Arc::new(RwLock::new(Vec::new()));
    let mutable_provider =
        live_provider(catalog, repl_state, table_name, &schema, &mutable_segments)?;

    let shared_upsert_manager =
        shared_upsert_manager(repl_state, table_name, upsert_config.as_ref())?;

    // The table reserves its worst case and probes its topic before it becomes
    // query-visible: a table that does not fit the shared pool does not start.
    let metadata = Arc::new(rust_olap::ingestion::task::TopicMetadata::new(
        config,
        repl_state.source_metadata_timeout,
    )?);
    let reservation = runtime.reserve_table(config)?;
    let source = crate::table_source::LiveSource::new(
        crate::table_source::TableSource {
            config: config.clone(),
            schema,
            upsert: upsert_config.is_some(),
            transforms: transform_configs,
            catalog: Arc::clone(catalog),
            data_dir: data_dir.to_path_buf(),
            provider: Arc::clone(&mutable_provider),
            upsert_manager: shared_upsert_manager,
            health_registry: Arc::clone(&repl_state.health_registry),
            bitmap_registry: Arc::clone(&repl_state.bitmap_registry),
            iceberg_sink: Arc::clone(&repl_state.iceberg_sink),
            runtime,
            watermark,
        },
        reservation,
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
            eprintln!("Warning: failed to deregister existing table '{table_name}': {e:#}");
        }
        ctx.register_table(
            table_ref,
            Arc::clone(&mutable_provider) as Arc<dyn datafusion::catalog::TableProvider>,
        )
        .context("failed to register MutableTableProvider with DataFusion")?;

        // Register the live provider so background tasks (index builds) can
        // refresh its immutable snapshot when the segment set changes outside
        // the flush path.
        rust_olap::ingestion::mutable_table_provider::register_table_provider(
            &repl_state.table_provider_registry,
            table_name,
            Arc::clone(&mutable_provider),
        )?;
        repl_state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?
            .insert(table_name.to_owned(), Arc::clone(&mutable_segments));
        Ok(())
    })();
    if let Err(error) = registered {
        // A partial registration (session table done, provider registry or
        // mutable registry failed) must be undone before returning.
        unregister_started_table(ctx, repl_state, table_name);
        return Err(error);
    }
    // Register before activating: on a registration failure nothing was
    // started, and on an activation failure the registrations are undone.
    if let Err(error) = probe_and_start(&source, &metadata, probe) {
        stop_unregistered_source(&source);
        unregister_started_table(ctx, repl_state, table_name);
        return Err(error);
    }

    let watcher =
        tokio::spawn(Arc::clone(&source).watch(metadata, repl_state.source_refresh_interval));
    repl_state.active_ingestions.insert(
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

/// The shared ingestion runtime, created on first use. Its dispatcher starts
/// when the first table's partitions are activated.
fn ensure_runtime(
    repl_state: &mut ReplState,
) -> Result<Arc<rust_olap::ingestion::task::IngestionRuntime>> {
    if repl_state.ingestion_runtime.is_none() {
        let memory_pool = repl_state
            .ingestion_memory_pool
            .as_ref()
            .context("writer ingestion memory pool missing")?
            .clone();
        repl_state.ingestion_runtime = Some(Arc::new(
            rust_olap::ingestion::task::IngestionRuntime::new(memory_pool),
        ));
    }
    repl_state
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
        .refresh_from_catalog(catalog, table_name)
        .context("failed to build immutable snapshot for live provider")?;
    Ok(provider)
}

#[cfg(test)]
#[path = "recovery_acceptance.rs"]
mod acceptance;
