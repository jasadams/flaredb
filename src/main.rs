pub(crate) mod catalog;
pub(crate) mod schema_provider;
pub(crate) mod segment;
pub(crate) mod table_provider;

use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::Parser;
use datafusion::prelude::*;
use rustyline::DefaultEditor;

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

    let ctx = SessionContext::new();

    println!("rust-olap v{}", env!("CARGO_PKG_VERSION"));
    println!("Data directory: {}", data_dir.display());
    println!("Commands:");
    println!("  .load <path> <table_name>  — register a CSV or Parquet file as a table");
    println!("  .tables                    — list registered tables");
    println!("  .schema <table_name>       — show table schema");
    println!("  .quit                      — exit");
    println!("  <SQL>                      — run a SQL query");
    println!();

    repl_loop(&ctx, &data_dir).await
}

async fn repl_loop(ctx: &SessionContext, _data_dir: &Path) -> Result<()> {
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

        match handle_input(ctx, trimmed).await {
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

async fn handle_input(ctx: &SessionContext, input: &str) -> Result<bool> {
    if input.eq_ignore_ascii_case(".quit") || input.eq_ignore_ascii_case(".exit") {
        return Ok(true);
    }

    if input.eq_ignore_ascii_case(".tables") {
        let catalog = ctx
            .catalog("datafusion")
            .context("default catalog not found")?;
        let schema = catalog
            .schema("public")
            .context("public schema not found")?;
        let tables = schema.table_names();
        if tables.is_empty() {
            println!("No tables registered. Use .load <path> <table_name>");
        } else {
            for name in tables {
                println!("  {name}");
            }
        }
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".schema") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .schema <table_name>");
            return Ok(false);
        }
        let df = ctx
            .sql(&format!("SELECT * FROM \"{table_name}\" LIMIT 0"))
            .await?;
        let schema = df.schema();
        for field in schema.fields() {
            println!("  {:<30} {}", field.name(), field.data_type());
        }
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
        load_file(ctx, path, table_name).await?;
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

async fn load_file(ctx: &SessionContext, path: &str, table_name: &str) -> Result<()> {
    let p = Path::new(path);
    if !p.exists() {
        bail!("File not found: {path}");
    }

    let ext = p.extension().and_then(|e| e.to_str()).unwrap_or("");
    match ext {
        "csv" => {
            ctx.register_csv(table_name, path, CsvReadOptions::new())
                .await?;
        }
        "parquet" => {
            ctx.register_parquet(table_name, path, ParquetReadOptions::default())
                .await?;
        }
        _ => {
            bail!("Unsupported file type: .{ext} (use .csv or .parquet)");
        }
    }

    let df = ctx
        .sql(&format!("SELECT COUNT(*) AS rows FROM \"{table_name}\""))
        .await?;
    let results = df.collect().await?;
    datafusion::common::arrow::util::pretty::print_batches(&results)?;
    println!("Registered '{table_name}' from {path}");

    Ok(())
}
