use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionContext;

use flaredb_engine::catalog::Catalog;
use flaredb_engine::engine::EngineState;
use flaredb_engine::engine::streaming::{IngestionRequest, ReadAheadArg, start_ingestion};
use flaredb_engine::health::is_table_entry;

pub async fn handle_ingest(
    ctx: &SessionContext,
    args: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut EngineState,
) -> Result<()> {
    start_ingestion(ctx, data_dir, catalog, repl_state, parse_ingest_args(args)?).await
}

pub fn handle_status(repl_state: &EngineState) {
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
        for line in partition_errors(repl_state, table_name) {
            println!("{line}");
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

/// What stopped each partition that stopped, in partition order.
fn partition_errors(repl_state: &EngineState, table_name: &str) -> Vec<String> {
    let Ok(health) = repl_state.health_registry.read() else {
        return Vec::new();
    };
    let mut stopped: Vec<_> = health
        .iter()
        .filter(|(name, entry)| {
            is_table_entry(name, table_name)
                && entry.partition.is_some()
                && entry.status != "consuming"
        })
        .filter_map(|(_, entry)| {
            let error = entry.error.as_deref()?;
            Some((entry.partition, entry.status.clone(), error.to_owned()))
        })
        .collect();
    stopped.sort_by_key(|(partition, ..)| *partition);
    stopped
        .into_iter()
        .map(|(partition, status, error)| {
            format!(
                "    partition {}: {status} ({error})",
                partition.unwrap_or_default()
            )
        })
        .collect()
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

fn parse_ingest_args(args: &str) -> Result<IngestionRequest<'_>> {
    let parts: Vec<&str> = args.split_whitespace().collect();

    if parts.len() < 2 {
        bail!(
            "Usage: .ingest <topic> <table_name> [--brokers host:port] [--read-ahead 4M|default]"
        );
    }
    let mut parsed = IngestionRequest {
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
}
