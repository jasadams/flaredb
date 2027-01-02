//! Streaming into a table: start, stop, and flush.

use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionContext;

use super::recovery::{NO_STREAM_CONNECTOR, open_table_writer, start_ingestion_pipeline};
use super::{ActiveIngestion, EngineState};
use crate::catalog::Catalog;
use crate::ingestion::config::{IngestionConfig, validate_segment_limits};
use crate::ingestion::live_table::LiveTable;
use crate::ingestion::mutable_segment::MutableSegment;
use crate::write::{SegmentLimits, TableWriter};

/// What to ingest: a topic into a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestionRequest<'a> {
    pub topic: &'a str,
    pub table_name: &'a str,
    /// The brokers, when they are to change.
    pub brokers: Option<String>,
    pub read_ahead: ReadAheadArg,
}

/// Start streaming `topic` into `table_name`: `.ingest`.
///
/// # Errors
/// The table does not exist or is already streaming, the settings are invalid,
/// or ingestion cannot start (the table's earlier settings are then restored).
pub async fn start_ingestion(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
    request: IngestionRequest<'_>,
) -> Result<()> {
    let IngestionRequest {
        topic,
        table_name,
        brokers,
        read_ahead,
    } = request;
    anyhow::ensure!(state.stream_connector.is_some(), NO_STREAM_CONNECTOR);
    release_closed_writer(table_name, data_dir, catalog, state).await?;
    if state.active_ingestions.contains_key(table_name) {
        bail!("ingestion is already active for table '{table_name}'");
    }

    {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        if cat.get_table(table_name).is_none() {
            bail!("table '{table_name}' not found in catalog");
        }
    }
    if state.stop_recovery_pending.contains(table_name) {
        recover_stopped_table(table_name, data_dir, catalog, state).await?;
    }

    let previous_config = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .get_table(table_name)
        .and_then(|table| table.ingestion_config())
        .cloned();
    let config = resume_config(
        previous_config.as_ref(),
        table_name,
        topic,
        brokers,
        read_ahead,
    )?;
    config
        .validate()
        .with_context(|| format!("invalid ingestion config for table '{table_name}'"))?;

    let restore_registrations = capture_table_registrations(ctx, catalog, state, table_name)?;
    let started = async {
        state
            .iceberg_sink
            .update_table_config(catalog, table_name, |settings| {
                settings.ingestion = Some(config.clone());
            })
            .await
            .context("failed to save ingestion config to Iceberg")?;
        start_ingestion_pipeline(ctx, data_dir, catalog, state, table_name, &config)?;
        Ok(())
    }
    .await;
    if let Err(error) = started {
        state.active_ingestions.remove(table_name);
        let restored = restore_registrations();
        state
            .iceberg_sink
            .update_table_config(catalog, table_name, |settings| {
                settings.ingestion = previous_config;
            })
            .await
            .context("failed to restore ingestion configuration after refused startup")?;
        restored.context("failed to restore table registrations after refused startup")?;
        return Err(error);
    }
    // An earlier failed start of this table is no longer what to report.
    crate::health::mark(
        &state.recovery,
        table_name,
        crate::health::RecoveryStatus::Ready,
    )?;

    report_started(state, topic, table_name)
}

/// Say what a started stream is doing: consuming, or why not yet.
fn report_started(state: &EngineState, topic: &str, table_name: &str) -> Result<()> {
    let partition_count = state
        .active_ingestions
        .get(table_name)
        .map_or(0, ActiveIngestion::partition_count);
    if partition_count > 0 {
        state.notices.info(format_args!(
            "Ingestion started: {topic} ({partition_count} partitions) -> {table_name}"
        ));
    } else {
        // Registered, but nothing is consuming yet: say why.
        let reason = state
            .health_registry
            .read()
            .map_err(|e| anyhow::anyhow!("ingestion health poisoned: {e}"))?
            .get(table_name)
            .map_or_else(
                || "no status reported yet".to_owned(),
                |health| {
                    format!(
                        "{}{}",
                        health.status,
                        health
                            .error
                            .as_deref()
                            .map_or_else(String::new, |error| format!(": {error}"))
                    )
                },
            );
        state.notices.info(format_args!(
            "Ingestion registered: {topic} -> {table_name}; not consuming yet ({reason})"
        ));
    }

    Ok(())
}

/// Open a table for a program that writes its own rows: the engine saves what
/// the writer holds on `.flush`, `.stop` and shutdown, as for a stream.
///
/// `source` names what the rows are replayed from; saved positions are recorded
/// against it, and a table that has one saved under another name is refused.
///
/// # Errors
/// The source name or a limit is not allowed, or the table does not exist, is
/// being written, has a stream still to be resumed, is unavailable, or does not
/// fit the memory limit.
pub async fn open_writer(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
    table_name: &str,
    source: &str,
    limits: SegmentLimits,
) -> Result<TableWriter> {
    // Saved positions are recorded as `source:partition=offset,...`.
    anyhow::ensure!(
        !source.is_empty() && !source.contains([':', '=', ',']),
        "source name '{source}' must not be empty or contain ':', '=' or ','"
    );
    validate_segment_limits(limits.max_rows, limits.max_duration, limits.max_bytes)?;
    anyhow::ensure!(
        state.resumed || !has_stream_to_resume(table_name, catalog, state)?,
        "table '{table_name}' has a stream still to be resumed: call `resume` first"
    );
    release_closed_writer(table_name, data_dir, catalog, state).await?;
    anyhow::ensure!(
        !state.active_ingestions.contains_key(table_name),
        "table '{table_name}' is already being written"
    );
    state.ensure_rebuilt(table_name, "stop its ingestion")?;
    let active = open_table_writer(ctx, data_dir, catalog, state, table_name, source, limits)?;
    let writer = active.writer.clone();
    state
        .active_ingestions
        .insert(table_name.to_owned(), active);
    Ok(writer)
}

/// Whether `table_name` is an upsert table with a stream that `resume` starts.
/// A writer opened first would take the table's slot, and the stream would
/// never start. An unavailable table starts no stream.
fn has_stream_to_resume(
    table_name: &str,
    catalog: &Arc<RwLock<Catalog>>,
    state: &EngineState,
) -> Result<bool> {
    if crate::health::status_nonblocking(&state.recovery, table_name)
        == Some(crate::health::RecoveryStatus::Unavailable)
    {
        return Ok(false);
    }
    Ok(catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .get_table(table_name)
        .is_some_and(|table| {
            table.running_ingestion_config().is_some() && table.upsert_config().is_some()
        }))
}

/// Forget a writer its holder has closed, so the table can be opened again.
async fn release_closed_writer(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
) -> Result<()> {
    if state
        .active_ingestions
        .get(table_name)
        .is_some_and(|active| active.stream.is_none() && active.writer.is_closed())
    {
        handle_stop(table_name, data_dir, catalog, state).await?;
    }
    Ok(())
}

/// The settings `.ingest` starts a table with. A table that has stored ingestion
/// settings (it was stopped, or its start failed) resumes from them: only what
/// the command line names (topic, brokers, read-ahead) changes. A table without
/// settings starts from the defaults.
pub(crate) fn resume_config(
    stored: Option<&IngestionConfig>,
    table_name: &str,
    topic: &str,
    brokers: Option<String>,
    read_ahead: ReadAheadArg,
) -> Result<IngestionConfig> {
    let mut config = match stored {
        Some(stored) => {
            let mut config = stored.clone();
            topic.clone_into(&mut config.topic);
            config.stopped = false;
            config
        }
        None => IngestionConfig::new(
            DEFAULT_BROKERS.to_owned(),
            topic.to_owned(),
            table_name.to_owned(),
            format!("rust-olap-{table_name}"),
        )
        .with_table_overrides(None, None, None)?,
    };
    if let Some(brokers) = brokers {
        config.kafka_brokers = brokers;
    }
    match read_ahead {
        ReadAheadArg::Keep => {}
        ReadAheadArg::FollowNode => config.kafka_read_ahead_bytes = None,
        ReadAheadArg::Bytes(bytes) => config.kafka_read_ahead_bytes = Some(bytes),
    }
    Ok(config)
}

/// Capture only the table being started. Registry values are cloned handles, so
/// refusal restores the exact previously published provider/validity identities.
pub(crate) fn capture_table_registrations(
    ctx: &SessionContext,
    catalog: &Arc<RwLock<Catalog>>,
    state: &EngineState,
    table: &str,
) -> Result<impl FnOnce() -> Result<()> + use<>> {
    let table_ref = format!("public.{table}");
    let provider = if ctx.table_exist(&table_ref)? {
        Some(tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(ctx.table_provider(&table_ref))
        })?)
    } else {
        None
    };
    let mutable = capture_entry(&state.mutable_segments_registry, table)?;
    let published = capture_entry(&state.table_provider_registry, table)?;
    let pk = {
        let registry = Arc::clone(&state.pk_index_registry);
        let captured = registry.get(table)?;
        let table = table.to_owned();
        move || registry.restore(&table, captured)
    };
    let bitmaps = {
        let registry = Arc::clone(&state.bitmap_registry);
        let captured = crate::bitmap_registry::table_validity(&registry, table)?;
        let table = table.to_owned();
        move || crate::bitmap_registry::restore_table_validity(&registry, &table, captured)
    };
    let health = capture_health(&state.health_registry, table)?;
    let ctx = ctx.clone();
    let providers = Arc::clone(&state.table_provider_registry);
    let catalog = Arc::clone(catalog);
    let name = table.to_owned();
    Ok(move || {
        // Execute every restore even if one poisoned registry reports an error.
        let restored = [mutable(), published(), pk(), bitmaps(), health()];
        // The provider put back was captured before: files may have been merged
        // since, and it was not in the registry to be refreshed.
        let refreshed = crate::ingestion::live_table::get_live_table(&providers, &name)
            .map_or(Ok(()), |live| live.refresh_from_catalog(&catalog, &name));
        let provider_restored = (|| -> Result<()> {
            ctx.deregister_table(&table_ref)?;
            if let Some(provider) = provider {
                ctx.register_table(table_ref, provider)?;
            }
            Ok(())
        })();
        for result in restored {
            result?;
        }
        refreshed?;
        provider_restored
    })
}

pub(crate) fn capture_health(
    registry: &crate::health::HealthRegistry,
    table: &str,
) -> Result<impl FnOnce() -> Result<()> + use<>> {
    let previous: Vec<_> = registry
        .read()
        .map_err(|e| anyhow::anyhow!("ingestion health snapshot poisoned: {e}"))?
        .iter()
        .filter(|(name, _)| crate::health::is_table_entry(name, table))
        .map(|(name, health)| (name.clone(), health.clone()))
        .collect();
    let table = table.to_owned();
    let registry = Arc::clone(registry);
    Ok(move || {
        let mut registry = registry
            .write()
            .map_err(|e| anyhow::anyhow!("ingestion health rollback poisoned: {e}"))?;
        registry.retain(|name, _| !crate::health::is_table_entry(name, &table));
        registry.extend(previous);
        drop(registry);
        Ok(())
    })
}

pub(crate) fn capture_entry<T: Clone>(
    registry: &Arc<RwLock<std::collections::HashMap<String, T>>>,
    table: &str,
) -> Result<impl FnOnce() -> Result<()> + use<T>> {
    let previous = registry
        .read()
        .map_err(|e| anyhow::anyhow!("ingestion registration snapshot poisoned: {e}"))?
        .get(table)
        .cloned();
    let registry = Arc::clone(registry);
    let table = table.to_owned();
    Ok(move || {
        let mut registry = registry
            .write()
            .map_err(|e| anyhow::anyhow!("ingestion registration rollback poisoned: {e}"))?;
        if let Some(previous) = previous {
            registry.insert(table, previous);
        } else {
            registry.remove(&table);
        }
        drop(registry);
        Ok(())
    })
}

pub async fn handle_stop(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
) -> Result<()> {
    let Some(mut active) = state.active_ingestions.remove(table_name) else {
        if state.stop_recovery_pending.contains(table_name) {
            return recover_stopped_table(table_name, data_dir, catalog, state).await;
        }
        bail!("no active ingestion for table '{table_name}'");
    };
    let stopped = active.stop().await;
    // Nothing reads the table any more, so it has no ingestion to report. A
    // failed stop's rebuild records its own error below.
    let unreported = crate::health::clear_table_health(&state.health_registry, table_name);
    if let Err(stop_error) = stopped {
        // A failed stop still finishes the stop: the rows past the committed
        // offset are discarded (Kafka replays them) and only then is the
        // reservation released. The exception is a poisoned registry lock or a
        // missing provider, where clearing fails; the release still runs
        // because the dropped source would release anyway, and the error names
        // both failures. The table can be ingested again.
        let cleared = clear_stopped_table(table_name, data_dir, catalog, state).await;
        let cleared = unreported.and(cleared);
        active.writer.release_memory();
        return Err(match cleared {
            Ok(()) => stop_error,
            Err(error) => anyhow::anyhow!(
                "stopping '{table_name}' failed ({stop_error:#}) and finishing the stop failed ({error:#})"
            ),
        });
    }

    unreported?;

    // The unsealed segments a stop leaves behind (read once the tasks have
    // ended, so a successor or a partition added meanwhile is in the list): a
    // successful stop sealed their rows, and the key index forgets them.
    let (discarded, list_error) = match active.mutable_segments.read() {
        Ok(list) => (list.clone(), None),
        Err(error) => (
            Vec::new(),
            Some(anyhow::anyhow!(
                "the mutable segment list of '{table_name}' is poisoned: {error}"
            )),
        ),
    };

    {
        let mut registry = state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?;
        registry.remove(table_name);
    }

    // Retain the published provider and validity generation for queries
    // after stop; rebuilding a local-only FlareTable would lose
    // object-store identity and upsert validity.
    let provider =
        crate::ingestion::live_table::get_live_table(&state.table_provider_registry, table_name)
            .context("published ingestion provider missing during stop")?;
    {
        provider.clear_mutable(table_name)?;
    }
    // The key index's cleanup comes last of the in-memory steps and does not stop
    // the stop: a failure is reported after the table is marked stopped.
    let forgotten = forget_discarded(table_name, state, &discarded);

    // A program's own writer says nothing about the table's stream settings.
    if active.stream.is_some() {
        state
            .iceberg_sink
            .update_table_config(catalog, table_name, |settings| {
                if let Some(ingestion) = settings.ingestion.as_mut() {
                    ingestion.stopped = true;
                }
            })
            .await
            .context("failed to mark the table's ingestion stopped in Iceberg")?;
    }

    state
        .notices
        .info(format_args!("Ingestion stopped for '{table_name}'"));

    let cleanup = "the table is stopped, but its key index was not cleaned";
    list_error.map_or_else(
        || forgotten.context(cleanup),
        |error| Err(error.context(cleanup)),
    )
}

/// Tell an upsert table's key index that its unsealed mutable segments are gone:
/// their buffers are released and the keys whose latest row was in them are
/// removed (one scan of the keyspace).
pub(crate) fn forget_discarded(
    table_name: &str,
    state: &EngineState,
    discarded: &[Arc<MutableSegment>],
) -> Result<()> {
    let Some(manager) = state.pk_index_registry.get(table_name)? else {
        return Ok(());
    };
    let mut manager = manager
        .lock()
        .map_err(|e| anyhow::anyhow!("upsert manager poisoned: {e}"))?;
    // Writing the key index can wait for memtables to flush.
    crate::blocking::in_place(|| manager.discard_mutables(discarded))?;
    drop(manager);
    Ok(())
}

/// Finish a stop whose tasks failed to persist: release the table's mutable
/// segment registration and discard its unsealed rows. An upsert table is rebuilt
/// from Iceberg, because those rows had superseded committed ones. The caller
/// releases the reservation after this, so unsealed memory is accounted until it
/// is actually gone.
pub(crate) async fn clear_stopped_table(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
) -> Result<()> {
    {
        let mut registry = state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?;
        registry.remove(table_name);
    }
    let upsert = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .get_table(table_name)
        .is_some_and(|table| table.upsert_config().is_some());
    if upsert {
        recover_stopped_table(table_name, data_dir, catalog, state).await
    } else {
        stopped_provider(table_name, state)?.clear_mutable(table_name)
    }
}

pub(crate) fn stopped_provider(table_name: &str, state: &EngineState) -> Result<Arc<LiveTable>> {
    crate::ingestion::live_table::get_live_table(&state.table_provider_registry, table_name)
        .context("published ingestion provider missing while finishing a failed stop")
}

/// Rebuild an upsert table from Iceberg after a failed stop. A rebuild that
/// fails leaves the table `Unavailable` and pending, so that `.stop` or
/// `.ingest` retries it once the cause is gone.
pub(crate) async fn recover_stopped_table(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
) -> Result<()> {
    let provider = stopped_provider(table_name, state)?;
    let recovered = crate::committed_recovery::recover_after_failed_stop(
        data_dir,
        catalog,
        crate::engine::recovery_targets(state),
        &provider,
        table_name,
    )
    .await;
    if let Err(error) = recovered {
        let error = anyhow::anyhow!(
            "rebuilding '{table_name}' from Iceberg failed: {error:#}. The table is unavailable; once the cause is fixed, run `.stop {table_name}` or `.ingest <topic> {table_name}` to rebuild it (no restart needed)"
        );
        state.stop_recovery_pending.insert(table_name.to_owned());
        // Queries are refused before the empty table is published, so none reads
        // it as a table with no rows.
        let refused = crate::engine::recovery::record_unavailable_table(state, table_name, &error);
        let emptied =
            crate::committed_recovery::publish_no_segments(catalog, &provider, table_name);
        refused.and(emptied).with_context(|| format!("{error:#}"))?;
        return Err(error);
    }
    state
        .indexer
        .queue()
        .submit_missing(catalog, data_dir, table_name)?;
    if state.stop_recovery_pending.remove(table_name) {
        crate::health::mark(
            &state.recovery,
            table_name,
            crate::health::RecoveryStatus::Ready,
        )?;
        state
            .health_registry
            .write()
            .map_err(|e| anyhow::anyhow!("ingestion health poisoned: {e}"))?
            .remove(table_name);
        state.notices.info(format_args!(
            "Rebuilt '{table_name}' from Iceberg; it is available again"
        ));
    }
    Ok(())
}

pub async fn handle_flush(
    table_name: &str,
    _data_dir: &Path,
    _catalog: &Arc<RwLock<Catalog>>,
    state: &EngineState,
) -> Result<()> {
    let active = state
        .active_ingestions
        .get(table_name)
        .with_context(|| format!("no active ingestion for table '{table_name}'"))?;
    active.writer.flush().await?;
    state
        .notices
        .info(format_args!("Flushed admitted rows for '{table_name}'"));
    Ok(())
}

pub(crate) const DEFAULT_BROKERS: &str = "localhost:9092";

/// What `--read-ahead` asked for on `.ingest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadAheadArg {
    /// Not given: keep the table's stored setting.
    Keep,
    /// `--read-ahead default`: clear the table's setting so it follows the
    /// node's `--kafka-read-ahead`.
    FollowNode,
    Bytes(u64),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resuming_keeps_stored_settings_and_changes_only_what_is_named() {
        let mut stored = IngestionConfig::new(
            "broker:9092".to_owned(),
            "old-topic".to_owned(),
            "t".to_owned(),
            "my-group".to_owned(),
        );
        stored.max_segment_bytes = 4 * 1024 * 1024;
        stored.max_rows_per_segment = 77;
        stored.kafka_read_ahead_bytes = Some(2 * 1024 * 1024);
        stored.stopped = true;

        let kept =
            resume_config(Some(&stored), "t", "new-topic", None, ReadAheadArg::Keep).unwrap();
        assert_eq!(kept.topic, "new-topic");
        assert_eq!(kept.kafka_brokers, "broker:9092");
        assert_eq!(kept.group_id, "my-group");
        assert_eq!(kept.max_segment_bytes, 4 * 1024 * 1024);
        assert_eq!(kept.max_rows_per_segment, 77);
        assert_eq!(kept.kafka_read_ahead_bytes, Some(2 * 1024 * 1024));
        assert!(!kept.stopped);

        let changed = resume_config(
            Some(&stored),
            "t",
            "old-topic",
            Some("other:9092".to_owned()),
            ReadAheadArg::Bytes(8 * 1024 * 1024),
        )
        .unwrap();
        assert_eq!(changed.kafka_brokers, "other:9092");
        assert_eq!(changed.kafka_read_ahead_bytes, Some(8 * 1024 * 1024));
        assert_eq!(changed.max_segment_bytes, 4 * 1024 * 1024);

        let cleared = resume_config(
            Some(&stored),
            "t",
            "old-topic",
            None,
            ReadAheadArg::FollowNode,
        )
        .unwrap();
        assert_eq!(cleared.kafka_read_ahead_bytes, None);

        let fresh = resume_config(None, "t", "topic", None, ReadAheadArg::Keep).unwrap();
        assert_eq!(fresh.kafka_brokers, DEFAULT_BROKERS);
        assert_eq!(fresh.group_id, "rust-olap-t");
    }
}
