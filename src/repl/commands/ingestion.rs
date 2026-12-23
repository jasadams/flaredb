use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionContext;

use rust_olap::catalog::Catalog;
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;

use crate::recovery::start_ingestion_pipeline;
use crate::repl::ReplState;

pub async fn handle_ingest(
    ctx: &SessionContext,
    args: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let IngestArgs {
        topic,
        table_name,
        brokers,
        read_ahead,
    } = parse_ingest_args(args)?;

    if repl_state.active_ingestions.contains_key(table_name) {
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
    if repl_state.stop_recovery_pending.contains(table_name) {
        recover_stopped_table(table_name, data_dir, catalog, repl_state).await?;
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

    let previous_runtime = repl_state.ingestion_runtime.clone();
    let restore_registrations = capture_table_registrations(ctx, repl_state, table_name)?;
    let started = async {
        repl_state
            .iceberg_sink
            .update_table_config(catalog, table_name, |settings| {
                settings.ingestion = Some(config.clone());
            })
            .await
            .context("failed to save ingestion config to Iceberg")?;
        start_ingestion_pipeline(ctx, data_dir, catalog, repl_state, table_name, &config)?;
        Ok(())
    }
    .await;
    if let Err(error) = started {
        repl_state.active_ingestions.remove(table_name);
        repl_state.ingestion_runtime = previous_runtime;
        let restored = restore_registrations();
        repl_state
            .iceberg_sink
            .update_table_config(catalog, table_name, |settings| {
                settings.ingestion = previous_config;
            })
            .await
            .context("failed to restore ingestion configuration after refused startup")?;
        restored.context("failed to restore table registrations after refused startup")?;
        return Err(error);
    }

    let partition_count = repl_state
        .active_ingestions
        .get(table_name)
        .map_or(0, super::super::ActiveIngestion::partition_count);
    if partition_count > 0 {
        println!("Ingestion started: {topic} ({partition_count} partitions) -> {table_name}");
    } else {
        // Registered, but nothing is consuming yet: say why.
        let reason = repl_state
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
        println!("Ingestion registered: {topic} -> {table_name}; not consuming yet ({reason})");
    }

    Ok(())
}

/// The settings `.ingest` starts a table with. A table that has stored ingestion
/// settings (it was stopped, or its start failed) resumes from them: only what
/// the command line names (topic, brokers, read-ahead) changes. A table without
/// settings starts from the defaults.
fn resume_config(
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
fn capture_table_registrations(
    ctx: &SessionContext,
    state: &ReplState,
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
        let captured = rust_olap::bitmap_registry::table_validity(&registry, table)?;
        let table = table.to_owned();
        move || rust_olap::bitmap_registry::restore_table_validity(&registry, &table, captured)
    };
    let health = capture_health(&state.health_registry, table)?;
    let ctx = ctx.clone();
    Ok(move || {
        // Execute every restore even if one poisoned registry reports an error.
        let restored = [mutable(), published(), pk(), bitmaps(), health()];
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
        provider_restored
    })
}

fn capture_health(
    registry: &rust_olap::health::HealthRegistry,
    table: &str,
) -> Result<impl FnOnce() -> Result<()> + use<>> {
    let prefix = format!("{table}:p");
    let previous: Vec<_> = registry
        .read()
        .map_err(|e| anyhow::anyhow!("ingestion health snapshot poisoned: {e}"))?
        .iter()
        .filter(|(name, _)| name.as_str() == table || name.starts_with(&prefix))
        .map(|(name, health)| (name.clone(), health.clone()))
        .collect();
    let table = table.to_owned();
    let registry = Arc::clone(registry);
    Ok(move || {
        let mut registry = registry
            .write()
            .map_err(|e| anyhow::anyhow!("ingestion health rollback poisoned: {e}"))?;
        registry.retain(|name, _| name != &table && !name.starts_with(&prefix));
        registry.extend(previous);
        drop(registry);
        Ok(())
    })
}

fn capture_entry<T: Clone>(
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
    repl_state: &mut ReplState,
) -> Result<()> {
    let Some(mut active) = repl_state.active_ingestions.remove(table_name) else {
        if repl_state.stop_recovery_pending.contains(table_name) {
            return recover_stopped_table(table_name, data_dir, catalog, repl_state).await;
        }
        bail!("no active ingestion for table '{table_name}'");
    };
    if let Err(stop_error) = active.stop().await {
        // A failed stop still finishes the stop: the rows past the committed
        // offset are discarded (Kafka replays them) and only then is the
        // reservation released. The exception is a poisoned registry lock or a
        // missing provider, where clearing fails; the release still runs
        // because the dropped source would release anyway, and the error names
        // both failures. The table can be ingested again.
        let cleared = clear_stopped_table(table_name, data_dir, catalog, repl_state).await;
        active.source.release_memory();
        return Err(match cleared {
            Ok(()) => stop_error,
            Err(error) => anyhow::anyhow!(
                "stopping '{table_name}' failed ({stop_error:#}) and finishing the stop failed ({error:#})"
            ),
        });
    }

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
        let mut registry = repl_state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?;
        registry.remove(table_name);
    }

    // Retain the published provider and validity generation for queries
    // after stop; rebuilding a local-only SegmentTable would lose
    // object-store identity and upsert validity.
    let provider = rust_olap::ingestion::mutable_table_provider::get_table_provider(
        &repl_state.table_provider_registry,
        table_name,
    )
    .context("published ingestion provider missing during stop")?;
    {
        provider.clear_mutable(table_name)?;
    }
    // The key index's cleanup comes last of the in-memory steps and does not stop
    // the stop: a failure is reported after the table is marked stopped.
    let forgotten = forget_discarded(table_name, repl_state, &discarded);

    repl_state
        .iceberg_sink
        .update_table_config(catalog, table_name, |settings| {
            if let Some(ingestion) = settings.ingestion.as_mut() {
                ingestion.stopped = true;
            }
        })
        .await
        .context("failed to mark the table's ingestion stopped in Iceberg")?;

    if repl_state.active_ingestions.is_empty()
        && let Some(runtime) = repl_state.ingestion_runtime.take()
    {
        runtime.shutdown().await?;
    }

    println!("Ingestion stopped for '{table_name}'");

    let cleanup = "the table is stopped, but its key index was not cleaned";
    list_error.map_or_else(
        || forgotten.context(cleanup),
        |error| Err(error.context(cleanup)),
    )
}

/// Tell an upsert table's key index that its unsealed mutable segments are gone:
/// their buffers are released and the keys whose latest row was in them are
/// removed (one scan of the keyspace).
fn forget_discarded(
    table_name: &str,
    repl_state: &ReplState,
    discarded: &[Arc<MutableSegment>],
) -> Result<()> {
    let Some(manager) = repl_state.pk_index_registry.get(table_name)? else {
        return Ok(());
    };
    let mut manager = manager
        .lock()
        .map_err(|e| anyhow::anyhow!("upsert manager poisoned: {e}"))?;
    // Writing the key index can wait for memtables to flush.
    rust_olap::blocking::in_place(|| manager.discard_mutables(discarded))?;
    drop(manager);
    Ok(())
}

/// Finish a stop whose tasks failed to persist: release the table's mutable
/// segment registration and discard its unsealed rows. An upsert table is rebuilt
/// from Iceberg, because those rows had superseded committed ones. The caller
/// releases the reservation after this, so unsealed memory is accounted until it
/// is actually gone.
async fn clear_stopped_table(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    {
        let mut registry = repl_state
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
        recover_stopped_table(table_name, data_dir, catalog, repl_state).await
    } else {
        stopped_provider(table_name, repl_state)?.clear_mutable(table_name)
    }
}

fn stopped_provider(table_name: &str, repl_state: &ReplState) -> Result<Arc<MutableTableProvider>> {
    rust_olap::ingestion::mutable_table_provider::get_table_provider(
        &repl_state.table_provider_registry,
        table_name,
    )
    .context("published ingestion provider missing while finishing a failed stop")
}

/// Rebuild an upsert table from Iceberg after a failed stop. A rebuild that
/// fails leaves the table `Unavailable` and pending, so that `.stop` or
/// `.ingest` retries it once the cause is gone.
async fn recover_stopped_table(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let provider = stopped_provider(table_name, repl_state)?;
    let recovered = rust_olap::committed_recovery::recover_after_failed_stop(
        data_dir,
        catalog,
        crate::repl::recovery_targets(repl_state),
        &provider,
        table_name,
    )
    .await;
    if let Err(error) = recovered {
        let error = anyhow::anyhow!(
            "rebuilding '{table_name}' from Iceberg failed: {error:#}. The table is unavailable; once the cause is fixed, run `.stop {table_name}` or `.ingest <topic> {table_name}` to rebuild it (no restart needed)"
        );
        repl_state
            .stop_recovery_pending
            .insert(table_name.to_owned());
        // Queries are refused before the empty table is published, so none reads
        // it as a table with no rows.
        let refused = crate::recovery::record_unavailable_table(repl_state, table_name, &error);
        let emptied =
            rust_olap::committed_recovery::publish_no_segments(catalog, &provider, table_name);
        refused.and(emptied).with_context(|| format!("{error:#}"))?;
        return Err(error);
    }
    repl_state
        .indexer
        .queue()
        .submit_missing(catalog, data_dir, table_name)?;
    if repl_state.stop_recovery_pending.remove(table_name) {
        rust_olap::health::mark(
            &repl_state.recovery,
            table_name,
            rust_olap::health::RecoveryStatus::Ready,
        )?;
        repl_state
            .health_registry
            .write()
            .map_err(|e| anyhow::anyhow!("ingestion health poisoned: {e}"))?
            .remove(table_name);
        println!("Rebuilt '{table_name}' from Iceberg; it is available again");
    }
    Ok(())
}

pub async fn handle_flush(
    table_name: &str,
    _data_dir: &Path,
    _catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
) -> Result<()> {
    let active = repl_state
        .active_ingestions
        .get(table_name)
        .with_context(|| format!("no active ingestion for table '{table_name}'"))?;
    for task in active.source.tasks() {
        task.flush().await?;
    }
    println!("Flushed admitted rows for '{table_name}'");
    Ok(())
}

pub fn handle_status(repl_state: &ReplState) {
    if let Some(runtime) = repl_state.ingestion_runtime.as_ref() {
        println!("  {}", runtime.diagnostics());
    }

    if repl_state.active_ingestions.is_empty() {
        println!("No active ingestion tasks.");
        return;
    }

    for (table_name, active) in &repl_state.active_ingestions {
        let mut total_rows: u64 = 0;
        let mut total_errors: u64 = 0;
        let mut total_flushes: u64 = 0;
        let tasks = active.source.tasks();
        for task in &tasks {
            let stats = task.stats();
            total_rows += stats.rows_ingested();
            total_errors += stats.errors();
            total_flushes += stats.flushes();
        }

        let (seg_rows, seg_age_secs) = {
            let guard = active.mutable_segments.read();
            match guard {
                Ok(segs) => {
                    let r: usize = segs.iter().map(|s| s.num_rows()).sum();
                    let age = segs
                        .first()
                        .map_or(0.0, |s| s.created_at().elapsed().as_secs_f64());
                    (r, age)
                }
                Err(e) => {
                    eprintln!("Warning: mutable segments lock poisoned for '{table_name}': {e}");
                    (0, 0.0)
                }
            }
        };

        println!(
            "  {table_name}: ingesting from {} ({} partitions)",
            active.topic,
            active.partition_count()
        );
        if let Ok(health) = repl_state.health_registry.read()
            && let Some(entry) = health.get(table_name)
        {
            println!(
                "    status: {}{}",
                entry.status,
                entry
                    .error
                    .as_deref()
                    .map_or_else(String::new, |error| format!(" ({error})"))
            );
        }
        println!("{}", run_counts(total_rows, total_errors, total_flushes));
        println!("    in memory, not yet saved: {seg_rows} rows ({seg_age_secs:.1}s old)");
        for task in &tasks {
            println!(
                "{}",
                offsets_line(task.stats().source_offset(), task.stats().durable_offset())
            );
        }
    }
}

/// The counters of the running tasks. They are held in memory, so they start at
/// zero whenever `.ingest` or a restart starts new tasks.
fn run_counts(records: u64, rejected: u64, saved: u64) -> String {
    format!(
        "    since this start (.ingest or restart): records ingested: {records}, rejected: {rejected}, segments saved: {saved}"
    )
}

/// Kafka positions, which carry over a stop or restart: the last offset read and
/// the last one committed to Iceberg. `-1` is a partition with neither.
fn offsets_line(read: i64, saved: i64) -> String {
    let show = |offset: i64| {
        if offset < 0 {
            "none".to_owned()
        } else {
            offset.to_string()
        }
    };
    format!(
        "    Kafka offsets: last read {}, last saved {}",
        show(read),
        show(saved)
    )
}

const DEFAULT_BROKERS: &str = "localhost:9092";

/// What `--read-ahead` asked for on `.ingest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadAheadArg {
    /// Not given: keep the table's stored setting.
    Keep,
    /// `--read-ahead default`: clear the table's setting so it follows the
    /// node's `--kafka-read-ahead`.
    FollowNode,
    Bytes(u64),
}

#[derive(Debug)]
struct IngestArgs<'a> {
    topic: &'a str,
    table_name: &'a str,
    brokers: Option<String>,
    read_ahead: ReadAheadArg,
}

fn parse_ingest_args(args: &str) -> Result<IngestArgs<'_>> {
    let parts: Vec<&str> = args.split_whitespace().collect();

    if parts.len() < 2 {
        bail!(
            "Usage: .ingest <topic> <table_name> [--brokers host:port] [--read-ahead 4M|default]"
        );
    }
    let mut parsed = IngestArgs {
        topic: parts[0],
        table_name: parts[1],
        brokers: None,
        read_ahead: ReadAheadArg::Keep,
    };

    let mut i = 2;
    while i < parts.len() {
        if parts[i] == "--brokers" {
            if i + 1 >= parts.len() {
                bail!("--brokers requires a value (e.g. --brokers localhost:9092)");
            }
            parsed.brokers = Some(parts[i + 1].to_owned());
            i += 2;
        } else if parts[i] == "--read-ahead" {
            if i + 1 >= parts.len() {
                bail!("--read-ahead requires a size (e.g. --read-ahead 4M) or 'default'");
            }
            parsed.read_ahead = if parts[i + 1] == "default" {
                ReadAheadArg::FollowNode
            } else {
                let bytes = crate::cli::parse_memory_size(parts[i + 1])
                    .with_context(|| format!("invalid --read-ahead value: '{}'", parts[i + 1]))?;
                ReadAheadArg::Bytes(u64::try_from(bytes).context("--read-ahead exceeds u64")?)
            };
            i += 2;
        } else {
            bail!("Unknown argument: {}", parts[i]);
        }
    }

    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_says_what_each_number_covers() {
        assert_eq!(
            run_counts(100, 2, 1),
            "    since this start (.ingest or restart): records ingested: 100, rejected: 2, segments saved: 1"
        );
        assert_eq!(
            offsets_line(1299, 999),
            "    Kafka offsets: last read 1299, last saved 999"
        );
        assert_eq!(
            offsets_line(-1, -1),
            "    Kafka offsets: last read none, last saved none"
        );
    }

    #[test]
    fn ingest_parses_an_optional_read_ahead_with_the_memory_size_syntax() {
        let args = parse_ingest_args("events t --brokers b:9092").unwrap();
        assert_eq!((args.topic, args.table_name), ("events", "t"));
        assert_eq!(args.brokers.as_deref(), Some("b:9092"));
        assert_eq!(args.read_ahead, ReadAheadArg::Keep);

        let args = parse_ingest_args("events t --read-ahead 8M").unwrap();
        assert_eq!(args.brokers, None);
        assert_eq!(args.read_ahead, ReadAheadArg::Bytes(8 * 1024 * 1024));

        let args = parse_ingest_args("events t --read-ahead default").unwrap();
        assert_eq!(args.read_ahead, ReadAheadArg::FollowNode);

        let error = parse_ingest_args("events t --read-ahead nope")
            .unwrap_err()
            .to_string();
        assert!(error.contains("invalid --read-ahead value"), "{error}");
    }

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
