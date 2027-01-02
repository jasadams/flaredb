//! DROP TABLE, and what it puts back when Iceberg refuses it.

use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::prelude::SessionContext;

use super::{EngineState, rebuild_table_from_iceberg};
use crate::catalog::Catalog;

/// The production DROP TABLE command.
///
/// Ingestion is stopped and joined first, so no seal can commit into the
/// Iceberg table after it is dropped. Then the table leaves memory, its Iceberg
/// table is dropped (the durable step), its per-table registries are released
/// and its local directory is deleted.
pub async fn drop_table_command(
    ctx: &SessionContext,
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
    state: &mut EngineState,
) -> Result<()> {
    // A merge commits to the table and reads its folder.
    let merges_blocked = state.indexer.block_merges(table_name).await;
    let written = state
        .active_ingestions
        .get(table_name)
        .map(|active| active.stream.is_some());
    // What a refused DROP puts back: the published provider (session and
    // registry) and the partition mutable-segment list.
    let provider_handle =
        crate::ingestion::live_table::get_live_table(&state.table_provider_registry, table_name);
    let mutable_segments = state
        .mutable_segments_registry
        .read()
        .map_err(|error| anyhow::anyhow!("mutable segments registry poisoned: {error}"))?
        .get(table_name)
        .cloned();
    stop_ingestion_for_drop(table_name, state).await;
    // An ingestion-registered provider (OlapSchema override) must not keep the
    // dropped table planable after its catalog entry is gone. Keep it so a
    // refused DROP can put it back.
    let session_provider = ctx
        .deregister_table(format!("public.{table_name}"))
        .with_context(|| format!("failed to deregister table '{table_name}' from the session"))?;
    let dropped = handle_drop(
        catalog,
        data_dir,
        table_name,
        state.decoded_column_cache.as_deref(),
        &state.iceberg_sink,
        &state.recovery,
        crate::storage_drop::DropRegistries {
            bitmaps: &state.bitmap_registry,
            pk_index: &state.pk_index_registry,
            table_providers: &state.table_provider_registry,
            mutable_segments: &state.mutable_segments_registry,
            health: &state.health_registry,
        },
    )
    .await;
    if dropped.is_ok() {
        state
            .notices
            .info(format_args!("Dropped table '{table_name}'"));
    }
    let refusal = dropped.as_ref().err().and_then(|error| {
        error
            .downcast_ref::<crate::storage_drop::DropNotPublished>()
            .map(ToString::to_string)
    });
    if let Some(refusal) = refusal {
        restore_after_refused_drop(
            RefusedDropRestore {
                ctx,
                catalog,
                data_dir,
                table_name,
                session_provider,
                provider_handle,
                mutable_segments,
                written,
                refusal: &refusal,
            },
            state,
        )
        .await?;
    }
    // A DROP can fail after the table has left; nothing pending may outlive it.
    if catalog
        .read()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
        .get_table(table_name)
        .is_none()
    {
        state.stop_recovery_pending.remove(table_name);
        state.indexer.merge_resolved(table_name);
    }
    drop(merges_blocked);
    // A refused DROP leaves a table that may have files to merge.
    state.indexer.queue().request_maintenance(table_name);
    dropped
}

/// What [`restore_after_refused_drop`] puts back after a refused Iceberg drop.
struct RefusedDropRestore<'a> {
    ctx: &'a SessionContext,
    catalog: &'a Arc<RwLock<Catalog>>,
    data_dir: &'a Path,
    table_name: &'a str,
    session_provider: Option<Arc<dyn datafusion::catalog::TableProvider>>,
    provider_handle: Option<Arc<crate::ingestion::live_table::LiveTable>>,
    mutable_segments:
        Option<Arc<RwLock<Vec<Arc<crate::ingestion::mutable_segment::MutableSegment>>>>>,
    /// Whether the table had a writer, and if so whether a stream held it.
    written: Option<bool>,
    /// The refusal, so a restart failure reports both causes.
    refusal: &'a str,
}

/// Put back what [`drop_table_command`] stopped before a refused Iceberg drop.
///
/// A writer was aborted, so memory may lag a seal that committed before the
/// abort, and a merge cancelled during its commit may have landed: either way
/// the table is rebuilt from Iceberg first. A program's own writer stays
/// closed, its unsaved rows discarded. A streaming table restarts
/// through the normal start path and the DROP checks that all its partitions
/// registered; a failed restart stops its new source, restores the captured
/// provider and mutable segments, and records the failure like a normal start.
async fn restore_after_refused_drop(
    restore: RefusedDropRestore<'_>,
    state: &mut EngineState,
) -> Result<()> {
    // A merge cancelled during its commit may have landed: only Iceberg tells.
    let unresolved = state.indexer.merge_unresolved(restore.table_name);
    if restore.written.is_none() && !unresolved {
        restore_captured_provider(
            restore.ctx,
            restore.catalog,
            restore.table_name,
            restore.session_provider,
            restore.provider_handle,
            restore.mutable_segments,
            state,
        )?;
        // A build that fell due while the table was out of the catalog was
        // discarded as no longer applying.
        return state.indexer.queue().submit_missing(
            restore.catalog,
            restore.data_dir,
            restore.table_name,
        );
    }
    let streaming = restore.written == Some(true);
    if let Err(error) =
        rebuild_table_from_iceberg(restore.catalog, restore.data_dir, state, restore.table_name)
            .await
    {
        let failure = anyhow::anyhow!(
            "DROP of '{}' aborted ({}); rebuilding from Iceberg failed: {error:#}",
            restore.table_name,
            restore.refusal
        );
        let record =
            crate::engine::recovery::record_unavailable_table(state, restore.table_name, &error);
        return match record {
            Ok(()) => Err(failure),
            Err(record_error) => Err(anyhow::anyhow!(
                "{failure:#}; recording the failure failed: {record_error:#}"
            )),
        };
    }
    state.indexer.merge_resolved(restore.table_name);
    if let Err(error) = refresh_captured_provider(
        restore.provider_handle.as_ref(),
        restore.catalog,
        restore.table_name,
    ) {
        let failure = anyhow::anyhow!(
            "DROP of '{}' aborted ({}); refreshing the rebuilt provider failed: {error:#}",
            restore.table_name,
            restore.refusal
        );
        let record = crate::engine::recovery::record_ingestion_start_failure(
            state,
            restore.table_name,
            &error,
        );
        return match record {
            Ok(()) => Err(failure),
            Err(record_error) => Err(anyhow::anyhow!(
                "{failure:#}; recording the failure failed: {record_error:#}"
            )),
        };
    }
    if streaming {
        return restart_refused_drop(restore, state).await;
    }
    if let Some(provider) = &restore.provider_handle {
        provider.clear_mutable(restore.table_name)?;
    }
    restore_captured_provider(
        restore.ctx,
        restore.catalog,
        restore.table_name,
        restore.session_provider,
        restore.provider_handle,
        None,
        state,
    )
}

/// Restart a refused drop's ingestion from Iceberg and verify every broker
/// partition registered; a failed start is stopped completely and undone once.
async fn restart_refused_drop(
    restore: RefusedDropRestore<'_>,
    state: &mut EngineState,
) -> Result<()> {
    let RefusedDropRestore {
        ctx,
        catalog,
        data_dir,
        table_name,
        session_provider,
        provider_handle,
        mutable_segments,
        written: _,
        refusal,
    } = restore;
    let config = catalog
        .read()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
        .get_table(table_name)
        .and_then(|table| table.ingestion_config().cloned());
    let Some(config) = config else {
        let inconsistency = anyhow::anyhow!(
            "the table has no ingestion configuration to restart, though it was ingesting"
        );
        let restore = restore_captured_provider(
            ctx,
            catalog,
            table_name,
            session_provider,
            provider_handle,
            mutable_segments,
            state,
        );
        let record = crate::engine::recovery::record_ingestion_start_failure(
            state,
            table_name,
            &inconsistency,
        );
        let mut causes = vec![format!("{inconsistency:#}")];
        if let Err(error) = restore {
            causes.push(format!("restoring the captured provider failed: {error:#}"));
        }
        if let Err(error) = record {
            causes.push(format!("recording the failure failed: {error:#}"));
        }
        return Err(anyhow::anyhow!(
            "DROP of '{table_name}' aborted ({refusal}) and the table's ingestion could not be restarted: {}",
            causes.join("; ")
        ));
    };
    let restarted = crate::engine::recovery::start_ingestion_pipeline(
        ctx, data_dir, catalog, state, table_name, &config,
    );
    let registered = restarted.and_then(|()| all_partitions_registered(state, table_name, &config));
    match registered {
        Ok(()) => {
            // A normal recovered start marks the table Ready once its pipeline
            // resumes; do the same for a restarted one.
            if let Err(error) = crate::health::mark(
                &state.recovery,
                table_name,
                crate::health::RecoveryStatus::Ready,
            ) {
                state.notices.warn(format_args!(
                    "Warning: failed to mark '{table_name}' ready: {error}"
                ));
            }
            Ok(())
        }
        Err(restart) => {
            let undo = undo_started_source(ctx, table_name, state).await;
            let restore = restore_captured_provider(
                ctx,
                catalog,
                table_name,
                session_provider,
                provider_handle,
                mutable_segments,
                state,
            );
            let record = crate::engine::recovery::record_ingestion_start_failure(
                state, table_name, &restart,
            );
            let mut causes = vec![format!("restarting its ingestion failed ({restart:#})")];
            if let Err(error) = undo {
                causes.push(format!("undoing the partial start failed: {error:#}"));
            }
            if let Err(error) = restore {
                causes.push(format!("restoring the captured provider failed: {error:#}"));
            }
            if let Err(error) = record {
                causes.push(format!("recording the failure failed: {error:#}"));
            }
            Err(anyhow::anyhow!(
                "DROP of '{table_name}' aborted ({refusal}) and {}",
                causes.join("; ")
            ))
        }
    }
}

/// Stop a failed restart's new source completely (its tasks are aborted and
/// awaited) and remove its session, provider and mutable-segment registrations.
pub(crate) async fn undo_started_source(
    ctx: &SessionContext,
    table_name: &str,
    state: &mut EngineState,
) -> Result<()> {
    let mut failures = Vec::new();
    if let Some(mut active) = state.active_ingestions.remove(table_name) {
        active.stop_for_drop().await;
    }
    if let Err(error) = ctx.deregister_table(format!("public.{table_name}")) {
        failures.push(format!("session deregistration: {error}"));
    }
    if let Err(error) = crate::ingestion::live_table::deregister_live_table(
        &state.table_provider_registry,
        table_name,
    ) {
        failures.push(format!("provider registry: {error}"));
    }
    match state.mutable_segments_registry.write() {
        Ok(mut registry) => {
            registry.remove(table_name);
        }
        Err(error) => failures.push(format!("mutable segments registry: {error}")),
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(anyhow::anyhow!(
            "failed to undo the started ingestion: {}",
            failures.join("; ")
        ))
    }
}

/// Whether every partition the broker reports for the table is registered on its
/// restarted source. A missing topic has nothing to register.
pub(crate) fn all_partitions_registered(
    state: &EngineState,
    table_name: &str,
    config: &crate::ingestion::config::IngestionConfig,
) -> Result<()> {
    let expected = state
        .stream_connector
        .as_ref()
        .context(super::recovery::NO_STREAM_CONNECTOR)?
        .source_partitions(config)?;
    let Some(expected) = expected else {
        return Ok(());
    };
    let active = state
        .active_ingestions
        .get(table_name)
        .with_context(|| format!("restarted ingestion for '{table_name}' is missing"))?;
    anyhow::ensure!(
        active.partition_count() >= expected,
        "registered {} of {expected} partitions",
        active.partition_count()
    );
    Ok(())
}

/// Re-register the captured provider and mutable-segment list in the session and
/// the registries, so they agree with what queries and the planner see.
pub(crate) fn restore_captured_provider(
    ctx: &SessionContext,
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    session_provider: Option<Arc<dyn datafusion::catalog::TableProvider>>,
    provider_handle: Option<Arc<crate::ingestion::live_table::LiveTable>>,
    mutable_segments: Option<
        Arc<RwLock<Vec<Arc<crate::ingestion::mutable_segment::MutableSegment>>>>,
    >,
    state: &EngineState,
) -> Result<()> {
    if let Some(provider) = provider_handle {
        crate::ingestion::live_table::register_live_table(
            &state.table_provider_registry,
            catalog,
            table_name,
            Arc::clone(&provider),
        )?;
        ctx.register_table(
            format!("public.{table_name}"),
            Arc::new(crate::table_provider::FlareTable::live(provider)),
        )?;
    } else if let Some(provider) = session_provider {
        ctx.register_table(format!("public.{table_name}"), provider)?;
    }
    if let Some(segments) = mutable_segments {
        state
            .mutable_segments_registry
            .write()
            .map_err(|error| anyhow::anyhow!("mutable segments registry poisoned: {error}"))?
            .insert(table_name.to_owned(), segments);
    }
    Ok(())
}

/// Stop the table's ingestion, if it has one. Every partition task is aborted
/// and awaited with no deadline; a task that ended with an error has still
/// ended, which is all the DROP needs. The Iceberg ingestion configuration is
/// not rewritten: the table is about to be dropped.
pub(crate) async fn stop_ingestion_for_drop(table_name: &str, state: &mut EngineState) {
    let Some(mut active) = state.active_ingestions.remove(table_name) else {
        return;
    };
    active.stop_for_drop().await;
}

/// Point the captured provider at the rebuilt catalog: its mutable rows belong
/// to the aborted tasks and its sealed segments may predate an in-flight seal.
pub(crate) fn refresh_captured_provider(
    provider: Option<&Arc<crate::ingestion::live_table::LiveTable>>,
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
) -> Result<()> {
    if let Some(provider) = provider {
        provider.clear_mutable(table_name)?;
        provider.refresh_from_catalog(catalog, table_name)?;
    }
    Ok(())
}

pub async fn handle_drop(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
    decoded_column_cache: Option<&crate::column_cache::DecodedColumnCache>,
    sink: &Arc<crate::iceberg_sink::IcebergSink>,
    recovery: &crate::health::RecoveryRegistry,
    registries: crate::storage_drop::DropRegistries<'_>,
) -> Result<()> {
    let dropped = crate::storage_drop::drop_table(
        Arc::clone(catalog),
        data_dir.to_owned(),
        table_name.to_owned(),
        Arc::clone(sink),
        registries,
    )
    .await;
    match dropped {
        Ok(locations) => {
            cleanup_dropped_table(decoded_column_cache, recovery, table_name, &locations)?;
            Ok(())
        }
        Err(error) => {
            // The table has left memory and its Iceberg table is gone or its
            // outcome is unknown: the name is no longer served, so its cache
            // entries and recovery mark must not outlive it either.
            if let Some(step) = error.downcast_ref::<crate::storage_drop::DropAfterDurableStep>() {
                cleanup_dropped_table(decoded_column_cache, recovery, table_name, &step.locations)?;
            }
            Err(error)
        }
    }
}

/// Drop the name's disposable state: decoded-cache entries for its data files
/// and its recovery mark. The name may be created again, and nothing recorded
/// about the dropped table applies to the new one.
pub(crate) fn cleanup_dropped_table(
    cache: Option<&crate::column_cache::DecodedColumnCache>,
    recovery: &crate::health::RecoveryRegistry,
    table_name: &str,
    locations: &[String],
) -> Result<()> {
    if let Some(cache) = cache {
        for location in locations {
            cache.invalidate_location(location);
        }
    }
    crate::health::remove(recovery, table_name)
}

#[cfg(all(test, unix))]
mod tests {
    use std::num::NonZeroU64;
    use std::os::unix::fs::PermissionsExt;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use crate::engine::{Engine, EngineOptions};
    use crate::iceberg_sink::{RowGroupLimit, SegmentWriteConfig};
    use crate::merge::MergeConfig;
    use crate::table_settings::TableSettings;

    /// A merge cancelled during its commit may have landed or not, and memory
    /// holds the old files either way: a refused DROP reads the table from
    /// Iceberg again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_drop_after_an_unresolved_merge_reads_the_table_from_iceberg() {
        for landed in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let data_dir = directory.path().join("data");
            let mut engine = Engine::open(EngineOptions::new(&data_dir)).await.unwrap();
            let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
            let settings = TableSettings {
                // Every file is full, so nothing merges by itself.
                merge: Some(MergeConfig {
                    max_file_rows: NonZeroU64::new(1),
                    max_file_bytes: None,
                }),
                ..TableSettings::default()
            };
            engine.create_table("t", &schema, settings).await.unwrap();
            for id in 0..3 {
                let csv = directory.path().join(format!("{id}.csv"));
                std::fs::write(&csv, format!("id\n{id}\n")).unwrap();
                engine
                    .load(csv.to_str().unwrap(), "t", |_| {})
                    .await
                    .unwrap();
            }
            let replaced: Vec<String> = engine
                .catalog()
                .read()
                .unwrap()
                .get_table("t")
                .unwrap()
                .segments()
                .iter()
                .map(|segment| segment.parquet_location.clone())
                .collect();
            let sink = std::sync::Arc::clone(&engine.parts().3.iceberg_sink);
            if landed {
                let schema = sink.data_file_schema("t").await.unwrap();
                let rows = datafusion::arrow::array::RecordBatch::try_new(
                    schema,
                    vec![std::sync::Arc::new(
                        datafusion::arrow::array::Int64Array::from(vec![0, 1, 2]),
                    )],
                )
                .unwrap();
                let file = sink
                    .write_data_file(
                        "t",
                        futures::stream::iter([Ok(rows)]),
                        SegmentWriteConfig::default(),
                        RowGroupLimit {
                            rows: 10,
                            bytes: 1 << 20,
                        },
                    )
                    .await
                    .unwrap();
                sink.commit_merge("t", &replaced, file, "t__merge__test", None)
                    .await
                    .unwrap();
            }
            engine
                .parts()
                .3
                .indexer
                .merge_control()
                .begin("t")
                .await
                .unwrap()
                .leave_unresolved();

            // The catalog's pointer directory is read-only: the drop is refused.
            let pointers = data_dir.join("iceberg_catalog/tables");
            let mode = |mode| {
                std::fs::set_permissions(&pointers, std::fs::Permissions::from_mode(mode)).unwrap();
            };
            mode(0o555);
            let refused = engine.drop_table("t").await;
            mode(0o755);

            assert!(refused.is_err());
            let segments = engine
                .catalog()
                .read()
                .unwrap()
                .get_table("t")
                .unwrap()
                .segments()
                .len();
            assert_eq!(segments, if landed { 1 } else { 3 }, "landed {landed}");
            assert!(!engine.parts().3.indexer.merge_unresolved("t"));
            engine.shutdown().await;
        }
    }
}
