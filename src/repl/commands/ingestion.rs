use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionContext;

use rust_olap::catalog::Catalog;
use rust_olap::ingestion::checkpoint::OffsetCheckpoint;
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::table_provider::SegmentTable;

use crate::recovery::start_ingestion_pipeline;
use crate::repl::ReplState;

pub fn handle_ingest(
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
    .with_table_overrides(None, None, None);
    config
        .validate()
        .with_context(|| format!("invalid ingestion config for table '{table_name}'"))?;

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.set_ingestion_config(table_name, config.clone())
            .context("failed to save ingestion config to catalog")?;
        cat.save()
            .context("failed to save catalog after setting ingestion config")?;
    }

    start_ingestion_pipeline(ctx, data_dir, catalog, repl_state, table_name, &config)?;

    let partition_count = repl_state
        .active_ingestions
        .get(table_name)
        .map_or(1, |a| a.partition_count);
    println!("Ingestion started: {topic} ({partition_count} partitions) -> {table_name}");

    Ok(())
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

    for (i, task) in active.tasks.iter_mut().enumerate() {
        task.shutdown()
            .await
            .with_context(|| format!("failed to shut down ingestion task for partition {i}"))?;
    }

    {
        let mut registry = repl_state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?;
        registry.remove(table_name);
    }

    rust_olap::bitmap_registry::remove_table_bitmaps(&repl_state.bitmap_registry, table_name)?;

    rust_olap::ingestion::mutable_table_provider::deregister_table_provider(
        &repl_state.table_provider_registry,
        table_name,
    )?;

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.clear_ingestion_config(table_name)
            .context("failed to clear ingestion config from catalog")?;
        cat.save()
            .context("failed to save catalog after clearing ingestion config")?;
    }

    let (table_schema, segment_dirs) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog after stop"))?;
        let dirs: Vec<(std::path::PathBuf, usize)> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                (
                    cat.data_dir().join("tables").join(table_name).join(&seg.id),
                    seg.row_count,
                )
            })
            .collect();
        let s = Arc::clone(table_meta.schema());
        drop(cat);
        (s, dirs)
    };

    let table_ref = format!("public.{table_name}");
    if let Err(e) = ctx.deregister_table(&table_ref) {
        eprintln!("Warning: failed to deregister table '{table_name}' during stop: {e:#}");
    }
    let segments: Vec<Arc<rust_olap::parquet_segment::ParquetSegment>> = segment_dirs
        .iter()
        .map(|(dir, row_count)| {
            Arc::new(rust_olap::parquet_segment::ParquetSegment::new(
                dir.clone(),
                Arc::clone(&table_schema),
                None,
                None,
                *row_count,
            ))
        })
        .collect();
    let segment_table = SegmentTable::new(
        table_schema,
        segments,
        Arc::clone(&repl_state.parquet_metadata_cache),
    );
    ctx.register_table(table_ref, Arc::new(segment_table))
        .context("failed to re-register SegmentTable after ingestion stop")?;

    println!("Ingestion stopped for '{table_name}'");

    Ok(())
}

pub async fn handle_flush(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
) -> Result<()> {
    let active = repl_state
        .active_ingestions
        .get(table_name)
        .with_context(|| format!("no active ingestion for table '{table_name}'"))?;

    let segments_snapshot: Vec<Arc<MutableSegment>> = {
        let guard = active
            .mutable_segments
            .read()
            .map_err(|e| anyhow::anyhow!("mutable segments lock poisoned: {e}"))?;
        guard.clone()
    };

    let (
        schema,
        star_tree_config,
        inverted_index_columns,
        bloom_filter_columns,
        sorted_column,
        no_dictionary_columns,
    ) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .context("table disappeared from catalog during flush")?;
        let s = Arc::clone(table_meta.schema());
        let stc = table_meta.star_tree_config().cloned();
        let inv = table_meta.inverted_index_columns().map(<[_]>::to_vec);
        let bloom = table_meta.bloom_filter_columns().map(<[_]>::to_vec);
        let sc = table_meta.sorted_column().map(String::from);
        let ndc = table_meta.no_dictionary_columns().map(<[_]>::to_vec);
        drop(cat);
        (s, stc, inv, bloom, sc, ndc)
    };

    let mut total_flushed: usize = 0;

    for seg in &segments_snapshot {
        let (frozen, latest_offset) = seg
            .freeze()
            .context("failed to freeze mutable segment during manual flush")?;

        if frozen.is_empty() {
            continue;
        }

        let row_count: usize = frozen
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum();
        total_flushed += row_count;

        let segment_meta = flush_batches(
            frozen,
            table_name,
            data_dir,
            Arc::clone(&schema),
            star_tree_config.as_ref(),
            inverted_index_columns.as_deref(),
            bloom_filter_columns.as_deref(),
            None,
            sorted_column.as_deref(),
            no_dictionary_columns.as_deref(),
            seg.partition(),
            latest_offset,
            repl_state.object_store_config.as_deref(),
        )
        .await
        .context("failed to flush batches to Parquet during manual flush")?;

        if let Some(meta) = segment_meta {
            let mut cat = catalog
                .write()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.add_segment(table_name, meta)
                .context("failed to add flushed segment to catalog")?;
            cat.save()
                .context("failed to save catalog after manual flush")?;
        }

        let checkpoint_path = data_dir
            .join("tables")
            .join(table_name)
            .join("offsets.json");
        let mut checkpoint = OffsetCheckpoint::load(&checkpoint_path, &active.topic)
            .context("failed to load offset checkpoint during manual flush")?;
        checkpoint.update(seg.partition(), latest_offset);
        checkpoint
            .save(&checkpoint_path)
            .context("failed to save offset checkpoint during manual flush")?;
    }

    println!("Flushed {total_flushed} rows for '{table_name}'");

    Ok(())
}

pub fn handle_status(repl_state: &ReplState) {
    if repl_state.active_ingestions.is_empty() {
        println!("No active ingestion tasks.");
        return;
    }

    for (table_name, active) in &repl_state.active_ingestions {
        let mut total_rows: u64 = 0;
        let mut total_errors: u64 = 0;
        let mut total_flushes: u64 = 0;
        for task in &active.tasks {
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
            active.topic, active.partition_count
        );
        println!("    rows: {total_rows}  errors: {total_errors}  flushes: {total_flushes}");
        println!("    mutable segments: {seg_rows} rows ({seg_age_secs:.1}s old)");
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
