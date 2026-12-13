use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionContext;

use rust_olap::catalog::Catalog;
use rust_olap::ingestion::config::IngestionConfig;

use crate::recovery::start_ingestion_pipeline;
use crate::repl::ReplState;

pub async fn handle_ingest(
    ctx: &SessionContext,
    args: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let (topic, table_name, brokers) = parse_ingest_args(args)?;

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

    let config = IngestionConfig::new(
        brokers,
        topic.to_owned(),
        table_name.to_owned(),
        format!("rust-olap-{table_name}"),
    )
    .with_table_overrides(None, None, None)?;
    config
        .validate()
        .with_context(|| format!("invalid ingestion config for table '{table_name}'"))?;

    let previous_config = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .get_table(table_name)
        .and_then(|table| table.ingestion_config())
        .cloned();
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
    let pk = capture_entry(&state.pk_index_registry, table)?;
    let bitmaps = capture_entry(&state.bitmap_registry, table)?;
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
    ctx: &SessionContext,
    table_name: &str,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let mut active = repl_state
        .active_ingestions
        .remove(table_name)
        .with_context(|| format!("no active ingestion for table '{table_name}'"))?;

    if let Err(stop_error) = active.stop().await {
        // A failed stop still finishes the stop: the rows past the committed
        // offset are discarded (Kafka replays them), the provider's mutable
        // rows are cleared, and only then is the reservation released. The
        // exception is a poisoned registry lock or a missing provider, where
        // clearing fails; the release still runs because the dropped source
        // would release anyway, and the error names both failures. The table
        // can be ingested again.
        let cleared = clear_stopped_table(table_name, repl_state);
        active.source.release_memory();
        return Err(match cleared {
            Ok(()) => stop_error,
            Err(error) => anyhow::anyhow!(
                "stopping '{table_name}' failed ({stop_error:#}) and clearing its rows failed ({error:#})"
            ),
        });
    }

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

    repl_state
        .iceberg_sink
        .update_table_config(catalog, table_name, |settings| {
            settings.ingestion = None;
        })
        .await
        .context("failed to clear ingestion config in Iceberg")?;

    if repl_state.active_ingestions.is_empty()
        && let Some(runtime) = repl_state.ingestion_runtime.take()
    {
        runtime.shutdown().await?;
    }
    let _ = ctx;

    println!("Ingestion stopped for '{table_name}'");

    Ok(())
}

/// Finish a stop whose tasks failed to persist: release the table's mutable
/// segment registration and rows. The caller releases the reservation after this
/// succeeds, so unsealed memory is accounted until it is actually gone.
fn clear_stopped_table(table_name: &str, repl_state: &ReplState) -> Result<()> {
    {
        let mut registry = repl_state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?;
        registry.remove(table_name);
    }
    let provider = rust_olap::ingestion::mutable_table_provider::get_table_provider(
        &repl_state.table_provider_registry,
        table_name,
    )
    .context("published ingestion provider missing while finishing a failed stop")?;
    provider.clear_mutable(table_name)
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
        println!("    rows: {total_rows}  errors: {total_errors}  flushes: {total_flushes}");
        println!("    mutable segments: {seg_rows} rows ({seg_age_secs:.1}s old)");
        for task in &tasks {
            println!(
                "    source offset: {}  durable offset: {}",
                task.stats().source_offset(),
                task.stats().durable_offset()
            );
        }
    }
}

fn parse_ingest_args(args: &str) -> Result<(&str, &str, String)> {
    let parts: Vec<&str> = args.split_whitespace().collect();

    if parts.len() < 2 {
        bail!("Usage: .ingest <topic> <table_name> [--brokers host:port]");
    }

    let topic = parts[0];
    let table_name = parts[1];
    let mut brokers = "localhost:9092".to_owned();

    let mut i = 2;
    while i < parts.len() {
        if parts[i] == "--brokers" {
            if i + 1 >= parts.len() {
                bail!("--brokers requires a value (e.g. --brokers localhost:9092)");
            }
            parts[i + 1].clone_into(&mut brokers);
            i += 2;
        } else {
            bail!("Unknown argument: {}", parts[i]);
        }
    }

    Ok((topic, table_name, brokers))
}
