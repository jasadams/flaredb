mod catalog;
mod ingestion;
mod schema_provider;
mod segment;
mod star_tree;
mod table_provider;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::Parser;
use datafusion::prelude::*;
use rustyline::DefaultEditor;

use crate::catalog::Catalog;
use crate::ingestion::checkpoint::OffsetCheckpoint;
use crate::ingestion::config::IngestionConfig;
use crate::ingestion::flush::flush_batches;
use crate::ingestion::mutable_segment::MutableSegment;
use crate::ingestion::mutable_table_provider::MutableTableProvider;
use crate::ingestion::task::IngestionTask;
use crate::schema_provider::OlapSchema;
use crate::segment::write_segment;
use crate::table_provider::SegmentTable;

/// rust-olap — a single-binary columnar OLAP database
#[derive(Debug, Parser)]
#[command(version, about)]
struct Cli {
    /// Directory for persistent data storage (catalog, segments)
    #[arg(long, default_value = "./data")]
    data_dir: PathBuf,
}

/// Tracks the state of a single active streaming ingestion pipeline.
struct ActiveIngestion {
    task: IngestionTask,
    mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
    topic: String,
    partition: i32,
}

/// Mutable REPL state shared across command handlers.
struct ReplState {
    active_ingestions: HashMap<String, ActiveIngestion>,
}

impl ReplState {
    fn new() -> Self {
        Self {
            active_ingestions: HashMap::new(),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    std::fs::create_dir_all(&cli.data_dir).with_context(|| {
        format!(
            "failed to create data directory: {}",
            cli.data_dir.display()
        )
    })?;

    let data_dir = cli.data_dir.canonicalize().with_context(|| {
        format!(
            "failed to resolve data directory: {}",
            cli.data_dir.display()
        )
    })?;

    let catalog = Catalog::load(&data_dir).context("failed to load catalog")?;
    let catalog_arc = Arc::new(RwLock::new(catalog));

    let olap_schema = OlapSchema::new(Arc::clone(&catalog_arc));

    let ctx = SessionContext::new();

    ctx.catalog("datafusion")
        .context("default catalog not found")?
        .register_schema("public", Arc::new(olap_schema))
        .context("failed to register OLAP schema")?;

    let mut repl_state = ReplState::new();

    // Recover any ingestions that were active before the last shutdown.
    recover_ingestions(&ctx, &data_dir, &catalog_arc, &mut repl_state)?;

    println!("rust-olap v{}", env!("CARGO_PKG_VERSION"));
    println!("Data directory: {}", data_dir.display());
    println!("Commands:");
    println!(
        "  .load <path> <table_name>                   — load a CSV or Parquet file as a table"
    );
    println!("  .tables                                     — list registered tables");
    println!("  .schema <table_name>                        — show table schema");
    println!("  .drop <table_name>                          — drop a table and delete its data");
    println!(
        "  .ingest <topic> <table> [--brokers host:port] — start streaming ingestion from Kafka"
    );
    println!("  .stop <table_name>                          — stop streaming ingestion and flush");
    println!(
        "  .flush <table_name>                         — force-flush mutable segments to Parquet"
    );
    println!("  .status                                     — show active ingestion tasks");
    println!("  .quit                                       — exit");
    println!("  <SQL>                                       — run a SQL query");
    println!();

    repl_loop(&ctx, &data_dir, &catalog_arc, &mut repl_state).await
}

async fn repl_loop(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let mut rl = DefaultEditor::new()?;

    loop {
        let line = match rl.readline("sql> ") {
            Ok(line) => line,
            Err(
                rustyline::error::ReadlineError::Interrupted | rustyline::error::ReadlineError::Eof,
            ) => break,
            Err(e) => {
                eprintln!("Error: {e}");
                break;
            }
        };

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let _ = rl.add_history_entry(trimmed);

        match handle_input(ctx, trimmed, data_dir, catalog, repl_state).await {
            Ok(should_quit) => {
                if should_quit {
                    break;
                }
            }
            Err(e) => eprintln!("Error: {e:#}"),
        }
    }

    Ok(())
}

async fn handle_input(
    ctx: &SessionContext,
    input: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<bool> {
    if input.eq_ignore_ascii_case(".quit") || input.eq_ignore_ascii_case(".exit") {
        return Ok(true);
    }

    if input.eq_ignore_ascii_case(".tables") {
        handle_tables(catalog)?;
        return Ok(false);
    }

    if input.eq_ignore_ascii_case(".status") {
        handle_status(repl_state);
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".schema") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .schema <table_name>");
            return Ok(false);
        }
        handle_schema(catalog, table_name)?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".drop") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .drop <table_name>");
            return Ok(false);
        }
        handle_drop(catalog, data_dir, table_name)?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".load") {
        let parts: Vec<&str> = rest.split_whitespace().collect();
        if parts.len() != 2 {
            println!("Usage: .load <path> <table_name>");
            return Ok(false);
        }
        let path = parts[0];
        let table_name = parts[1];
        handle_load(catalog, data_dir, path, table_name).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".ingest") {
        handle_ingest(ctx, rest.trim(), data_dir, catalog, repl_state)?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".stop") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .stop <table_name>");
            return Ok(false);
        }
        handle_stop(ctx, table_name, catalog, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".flush") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .flush <table_name>");
            return Ok(false);
        }
        handle_flush(table_name, data_dir, catalog, repl_state).await?;
        return Ok(false);
    }

    if input.starts_with('.') {
        println!("Unknown command: {input}");
        return Ok(false);
    }

    let start = Instant::now();
    let df = ctx.sql(input).await?;
    let results = df.collect().await?;
    let elapsed = start.elapsed();

    let row_count: usize = results
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum();

    datafusion::common::arrow::util::pretty::print_batches(&results)?;
    println!("{row_count} row(s) in {elapsed:.2?}");

    Ok(false)
}

/// Scan the catalog for tables with saved ingestion configs and auto-resume
/// ingestion from the checkpointed offsets.
///
/// This is called once during startup, after the catalog and DataFusion schema
/// have been initialized. Each table that has a saved `ingestion_config` is
/// treated as if the user had typed `.ingest` for it.
fn recover_ingestions(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    // Collect tables that need recovery while holding the read lock briefly.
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
        if let Err(e) = resume_ingestion(ctx, data_dir, catalog, repl_state, &table_name, config) {
            eprintln!("Failed to recover ingestion for '{table_name}': {e:#}");
            failures += 1;
        }
    }

    if failures > 0 {
        eprintln!("{failures} of {total} ingestion(s) failed to recover — run .status for details");
    }

    Ok(())
}

/// Resume ingestion for a single table using a saved ingestion config.
///
/// Loads the offset checkpoint, creates mutable segments, registers a
/// `MutableTableProvider` with DataFusion, and starts the `IngestionTask`.
fn resume_ingestion(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: IngestionConfig,
) -> Result<()> {
    let schema = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog"))?;
        Arc::clone(table_meta.schema())
    };

    // Load offset checkpoint.
    let checkpoint_path = data_dir
        .join("tables")
        .join(table_name)
        .join("offsets.json");
    let checkpoint = OffsetCheckpoint::load(&checkpoint_path, &config.topic)
        .context("failed to load offset checkpoint")?;

    let partition: i32 = 0;
    let start_offset = checkpoint.get(partition).map_or(0, |o| o + 1);

    // Create the mutable segment and shared segment list.
    let mutable_segment = Arc::new(MutableSegment::new(
        Arc::clone(&schema),
        partition,
        start_offset,
    ));
    let mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>> =
        Arc::new(RwLock::new(vec![Arc::clone(&mutable_segment)]));

    // Build a SegmentTable from existing catalog segments as the immutable base.
    let immutable_table: Arc<dyn datafusion::catalog::TableProvider> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .context("table disappeared from catalog")?;
        let segment_paths: Vec<PathBuf> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                cat.data_dir()
                    .join("tables")
                    .join(table_name)
                    .join(&seg.id)
                    .join("data.parquet")
            })
            .collect();
        Arc::new(SegmentTable::new(Arc::clone(&schema), segment_paths))
    };

    // Register the MutableTableProvider with DataFusion.
    let mutable_provider = MutableTableProvider::new(
        Arc::clone(&schema),
        immutable_table,
        Arc::clone(&mutable_segments),
    );
    let table_ref = format!("public.{table_name}");
    if let Err(e) = ctx.deregister_table(&table_ref) {
        eprintln!("Warning: failed to deregister existing table '{table_name}': {e:#}");
    }
    ctx.register_table(table_ref, Arc::new(mutable_provider))
        .context("failed to register MutableTableProvider with DataFusion")?;

    let topic = config.topic.clone();

    // Start the ingestion task.
    let task = IngestionTask::start(
        config,
        Arc::clone(&schema),
        Arc::clone(&mutable_segment),
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        &checkpoint,
        partition,
    )
    .context("failed to start ingestion task")?;

    // Log recovery with partition and offset details.
    for (&p, &offset) in &checkpoint.partitions {
        println!(
            "  Resuming ingestion for '{table_name}' from {topic} partition {p} offset {offset}"
        );
    }
    if checkpoint.partitions.is_empty() {
        println!("  Resuming ingestion for '{table_name}' from {topic} (no prior offsets)");
    }

    repl_state.active_ingestions.insert(
        table_name.to_owned(),
        ActiveIngestion {
            task,
            mutable_segments,
            topic,
            partition,
        },
    );

    Ok(())
}

fn handle_tables(catalog: &Arc<RwLock<Catalog>>) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let mut names: Vec<&str> = cat.list_tables();
    names.sort_unstable();
    let table_info: Vec<(String, usize, usize)> = names
        .iter()
        .filter_map(|name| {
            cat.get_table(name).map(|table| {
                let segment_count = table.segments().len();
                let total_rows: usize = table.segments().iter().map(|s| s.row_count).sum();
                ((*name).to_owned(), segment_count, total_rows)
            })
        })
        .collect();
    drop(cat);

    if table_info.is_empty() {
        println!("No tables registered. Use .load <path> <table_name>");
        return Ok(());
    }

    for (name, segment_count, total_rows) in &table_info {
        println!("  {name}  ({segment_count} segments, {total_rows} rows)");
    }

    Ok(())
}

fn handle_schema(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?;
    let schema = Arc::clone(table.schema());
    drop(cat);

    for field in schema.fields() {
        println!("  {:<30} {}", field.name(), field.data_type());
    }

    Ok(())
}

fn handle_drop(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path, table_name: &str) -> Result<()> {
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.drop_table(table_name)?;
        cat.save().context("failed to save catalog after drop")?;
    }

    let table_dir = data_dir.join("tables").join(table_name);
    if table_dir.exists() {
        std::fs::remove_dir_all(&table_dir).with_context(|| {
            format!("failed to delete table directory: {}", table_dir.display())
        })?;
    }

    println!("Dropped table '{table_name}'");
    Ok(())
}

async fn handle_load(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    path: &str,
    table_name: &str,
) -> Result<()> {
    let source_path = Path::new(path);
    if !source_path.exists() {
        bail!("File not found: {path}");
    }

    let (schema, metadata) = write_segment(source_path, table_name, data_dir).await?;
    let row_count = metadata.row_count;
    let segment_id = metadata.id.clone();

    let cleanup_segment = |reason: &str| {
        let segment_dir = data_dir.join("tables").join(table_name).join(&segment_id);
        if segment_dir.exists() {
            match std::fs::remove_dir_all(&segment_dir) {
                Ok(()) => {
                    eprintln!("Cleaned up orphaned segment {segment_id} after {reason}");
                }
                Err(e) => {
                    eprintln!("Warning: failed to clean up orphaned segment {segment_id}: {e}");
                }
            }
        }
    };

    let save_result = {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        // Validate schema compatibility before modifying the catalog.
        if let Err(e) = cat.validate_schema(table_name, &schema) {
            cleanup_segment("schema validation failure");
            return Err(e);
        }

        if cat.get_table(table_name).is_none() {
            cat.create_table(table_name, schema)?;
        }

        cat.add_segment(table_name, metadata)?;
        cat.save().context("failed to save catalog after load")
    };

    if let Err(e) = &save_result {
        cleanup_segment("save failure");
        return Err(anyhow::anyhow!("{e:#}"));
    }

    println!("Loaded {row_count} rows into '{table_name}' from {path}");
    Ok(())
}

/// Parse the `.ingest` command arguments.
///
/// Expects: `<topic> <table_name> [--brokers host:port]`
/// Returns `(topic, table_name, brokers)`.
fn parse_ingest_args(args: &str) -> Result<(&str, &str, String)> {
    let parts: Vec<&str> = args.split_whitespace().collect();

    if parts.len() < 2 {
        bail!("Usage: .ingest <topic> <table_name> [--brokers host:port]");
    }

    let topic = parts[0];
    let table_name = parts[1];
    let mut brokers = "localhost:9092".to_owned();

    // Parse optional --brokers flag.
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

/// Start streaming ingestion from a Kafka topic into an existing table.
fn handle_ingest(
    ctx: &SessionContext,
    args: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let (topic, table_name, brokers) = parse_ingest_args(args)?;

    // Reject if already ingesting into this table.
    if repl_state.active_ingestions.contains_key(table_name) {
        bail!("ingestion is already active for table '{table_name}'");
    }

    // Validate table exists and get its schema.
    let schema = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog"))?;
        let s = Arc::clone(table_meta.schema());
        drop(cat);
        s
    };

    // Load offset checkpoint.
    let checkpoint_path = data_dir
        .join("tables")
        .join(table_name)
        .join("offsets.json");
    let checkpoint = OffsetCheckpoint::load(&checkpoint_path, topic)
        .context("failed to load offset checkpoint")?;

    // Use partition 0 for now (multi-partition support is future work).
    let partition: i32 = 0;
    let start_offset = checkpoint.get(partition).map_or(0, |o| o + 1);

    // Create the mutable segment and shared segment list.
    let mutable_segment = Arc::new(MutableSegment::new(
        Arc::clone(&schema),
        partition,
        start_offset,
    ));
    let mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>> =
        Arc::new(RwLock::new(vec![Arc::clone(&mutable_segment)]));

    // Build a SegmentTable from the existing catalog segments as the immutable
    // backing table.
    let immutable_table: Arc<dyn datafusion::catalog::TableProvider> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .context("table disappeared from catalog")?;
        let segment_paths: Vec<PathBuf> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                cat.data_dir()
                    .join("tables")
                    .join(table_name)
                    .join(&seg.id)
                    .join("data.parquet")
            })
            .collect();
        let table = Arc::new(SegmentTable::new(Arc::clone(&schema), segment_paths));
        drop(cat);
        table
    };

    // Create the MutableTableProvider and register it with DataFusion,
    // replacing the existing table resolution.
    let mutable_provider = MutableTableProvider::new(
        Arc::clone(&schema),
        immutable_table,
        Arc::clone(&mutable_segments),
    );
    let table_ref = format!("public.{table_name}");
    if let Err(e) = ctx.deregister_table(&table_ref) {
        eprintln!("Warning: failed to deregister existing table '{table_name}': {e:#}");
    }
    ctx.register_table(table_ref, Arc::new(mutable_provider))
        .context("failed to register MutableTableProvider with DataFusion")?;

    // Create the ingestion config.
    let config = IngestionConfig::new(
        brokers,
        topic.to_owned(),
        table_name.to_owned(),
        format!("rust-olap-{table_name}"),
    );

    // Persist the ingestion config before starting the task so a crash
    // between here and task startup doesn't lose recoverability.
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.set_ingestion_config(table_name, config.clone())
            .context("failed to save ingestion config to catalog")?;
        cat.save()
            .context("failed to save catalog after setting ingestion config")?;
    }

    let task = IngestionTask::start(
        config,
        Arc::clone(&schema),
        Arc::clone(&mutable_segment),
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        &checkpoint,
        partition,
    )
    .context("failed to start ingestion task")?;

    repl_state.active_ingestions.insert(
        table_name.to_owned(),
        ActiveIngestion {
            task,
            mutable_segments,
            topic: topic.to_owned(),
            partition,
        },
    );

    println!("Ingestion started: {topic} (partition {partition}) -> {table_name}");

    Ok(())
}

/// Stop streaming ingestion for a table, flush remaining data, and restore
/// the immutable table provider.
async fn handle_stop(
    ctx: &SessionContext,
    table_name: &str,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let mut active = repl_state
        .active_ingestions
        .remove(table_name)
        .with_context(|| format!("no active ingestion for table '{table_name}'"))?;

    // Shutdown the task (this flushes remaining data internally).
    active
        .task
        .shutdown()
        .await
        .context("failed to shut down ingestion task")?;

    // Clear the ingestion config so it won't auto-resume on next startup.
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.clear_ingestion_config(table_name)
            .context("failed to clear ingestion config from catalog")?;
        cat.save()
            .context("failed to save catalog after clearing ingestion config")?;
    }

    // Re-register the table with a fresh SegmentTable built from the updated
    // catalog (which now includes any segments flushed during ingestion).
    let (table_schema, segment_paths) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog after stop"))?;
        let segment_paths: Vec<PathBuf> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                cat.data_dir()
                    .join("tables")
                    .join(table_name)
                    .join(&seg.id)
                    .join("data.parquet")
            })
            .collect();
        let s = Arc::clone(table_meta.schema());
        drop(cat);
        (s, segment_paths)
    };

    // Deregister the MutableTableProvider and register a fresh SegmentTable.
    let table_ref = format!("public.{table_name}");
    if let Err(e) = ctx.deregister_table(&table_ref) {
        eprintln!("Warning: failed to deregister table '{table_name}' during stop: {e:#}");
    }
    let segment_table = SegmentTable::new(table_schema, segment_paths);
    ctx.register_table(table_ref, Arc::new(segment_table))
        .context("failed to re-register SegmentTable after ingestion stop")?;

    println!("Ingestion stopped for '{table_name}'");

    Ok(())
}

/// Force-flush mutable segments to Parquet without stopping ingestion.
///
/// Freezes each mutable segment (which atomically drains the internal buffer),
/// writes the frozen data to disk, and updates the catalog and checkpoint.
/// The existing `MutableSegment` objects remain valid — `freeze()` resets their
/// internal buffer so the `IngestionTask` naturally continues writing new data
/// into the same segment reference.
async fn handle_flush(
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

    let schema = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .context("table disappeared from catalog during flush")?;
        let s = Arc::clone(table_meta.schema());
        drop(cat);
        s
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

        let segment_meta = flush_batches(frozen, table_name, data_dir, Arc::clone(&schema))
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

        // Update the offset checkpoint.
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

/// Display the status of all active ingestion tasks.
fn handle_status(repl_state: &ReplState) {
    if repl_state.active_ingestions.is_empty() {
        println!("No active ingestion tasks.");
        return;
    }

    for (table_name, active) in &repl_state.active_ingestions {
        let stats = active.task.stats();
        let rows = stats.rows_ingested();
        let errors = stats.errors();
        let flushes = stats.flushes();

        // Summarize mutable segment state.
        let (seg_rows, seg_age_secs) = {
            let guard = active.mutable_segments.read();
            match guard {
                Ok(segs) => {
                    let r: usize = segs.iter().map(|s| s.row_count()).sum();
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
            "  {table_name}: ingesting from {} (partition {})",
            active.topic, active.partition
        );
        println!("    rows: {rows}  errors: {errors}  flushes: {flushes}");
        println!("    mutable segment: {seg_rows} rows ({seg_age_secs:.1}s old)");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    #[tokio::test]
    async fn handle_load_rejects_incompatible_schema() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_a = write_csv(
            &csv_dir,
            "cities.csv",
            "city,country,population\nTokyo,Japan,13960000\n",
        );
        let csv_b = write_csv(
            &csv_dir,
            "weather.csv",
            "location,temperature,humidity\nTokyo,25,60\n",
        );

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));

        handle_load(&catalog_arc, &data_dir, csv_a.to_str().unwrap(), "cities")
            .await
            .expect("first load should succeed");

        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table should exist");
            assert_eq!(
                table.segments().len(),
                1,
                "should have 1 segment after first load"
            );
        }

        let result = handle_load(&catalog_arc, &data_dir, csv_b.to_str().unwrap(), "cities").await;
        assert!(
            result.is_err(),
            "second load should fail due to schema mismatch"
        );

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("schema mismatch"),
            "error should mention schema mismatch, got: {err_msg}"
        );

        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table should still exist");
            assert_eq!(
                table.segments().len(),
                1,
                "should still have 1 segment — incompatible load should not add a segment"
            );
        }

        let tables_dir = data_dir.join("tables").join("cities");
        let segment_dirs: Vec<_> = std::fs::read_dir(&tables_dir)
            .expect("read tables/cities dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().is_dir())
            .collect();
        assert_eq!(
            segment_dirs.len(),
            1,
            "should have exactly 1 segment directory — rejected segment should be cleaned up"
        );
    }
}
