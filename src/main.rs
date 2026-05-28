mod catalog;
mod schema_provider;
mod segment;
mod table_provider;

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::Parser;
use datafusion::prelude::*;
use rustyline::DefaultEditor;

use crate::catalog::Catalog;
use crate::schema_provider::OlapSchema;
use crate::segment::write_segment;

/// rust-olap — a single-binary columnar OLAP database
#[derive(Debug, Parser)]
#[command(version, about)]
struct Cli {
    /// Directory for persistent data storage (catalog, segments)
    #[arg(long, default_value = "./data")]
    data_dir: PathBuf,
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

    println!("rust-olap v{}", env!("CARGO_PKG_VERSION"));
    println!("Data directory: {}", data_dir.display());
    println!("Commands:");
    println!("  .load <path> <table_name>  — load a CSV or Parquet file as a table");
    println!("  .tables                    — list registered tables");
    println!("  .schema <table_name>       — show table schema");
    println!("  .drop <table_name>         — drop a table and delete its data");
    println!("  .quit                      — exit");
    println!("  <SQL>                      — run a SQL query");
    println!();

    repl_loop(&ctx, &data_dir, &catalog_arc).await
}

async fn repl_loop(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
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

        match handle_input(ctx, trimmed, data_dir, catalog).await {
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
) -> Result<bool> {
    if input.eq_ignore_ascii_case(".quit") || input.eq_ignore_ascii_case(".exit") {
        return Ok(true);
    }

    if input.eq_ignore_ascii_case(".tables") {
        handle_tables(catalog)?;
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

    let save_result = {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        if cat.get_table(table_name).is_none() {
            cat.create_table(table_name, schema)?;
        }

        cat.add_segment(table_name, metadata)?;
        cat.save().context("failed to save catalog after load")
    };

    if let Err(e) = &save_result {
        let segment_dir = data_dir.join("tables").join(table_name).join(&segment_id);
        if segment_dir.exists() {
            let _ = std::fs::remove_dir_all(&segment_dir);
        }
        eprintln!("Cleaned up orphaned segment {segment_id} after save failure");
        return Err(anyhow::anyhow!("{e:#}"));
    }

    println!("Loaded {row_count} rows into '{table_name}' from {path}");
    Ok(())
}
