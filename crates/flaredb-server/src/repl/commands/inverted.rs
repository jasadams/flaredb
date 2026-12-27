use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};

use flaredb_engine::catalog::Catalog;
use flaredb_engine::iceberg_sink::IcebergSink;
use flaredb_engine::indexer::{BackgroundIndexer, TableIndexInfo, collect_inverted_index_jobs};

pub async fn handle_inverted(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    data_dir: &Path,
    rest: &str,
    indexer: &BackgroundIndexer,
) -> Result<()> {
    if rest.is_empty() {
        println!("Usage: .inverted <table> set <col1,col2,...>");
        println!("       .inverted <table> show");
        println!("       .inverted <table> clear");
        return Ok(());
    }

    let Some(space_idx) = rest.find(char::is_whitespace) else {
        println!("Usage: .inverted <table> set <col1,col2,...> | show | clear");
        return Ok(());
    };
    let table_name = rest[..space_idx].trim();
    let subcmd = rest[space_idx..].trim();

    if table_name.is_empty() || subcmd.is_empty() {
        println!("Usage: .inverted <table> set <col1,col2,...> | show | clear");
        return Ok(());
    }

    if let Some(set_args) = subcmd.strip_prefix("set") {
        let columns_str = set_args.trim();
        if columns_str.is_empty() {
            println!("Usage: .inverted <table> set <col1,col2,...>");
            return Ok(());
        }
        handle_inverted_set(catalog, sink, data_dir, table_name, columns_str, indexer).await?;
    } else if subcmd == "show" {
        handle_inverted_show(catalog, table_name)?;
    } else if subcmd == "clear" {
        handle_inverted_clear(catalog, sink, table_name).await?;
    } else {
        println!("Unknown .inverted subcommand: {subcmd}");
        println!("Usage: .inverted <table> set <col1,col2,...> | show | clear");
    }

    Ok(())
}

async fn handle_inverted_set(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    data_dir: &Path,
    table_name: &str,
    columns_str: &str,
    indexer: &BackgroundIndexer,
) -> Result<()> {
    let columns: Vec<String> = columns_str
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();

    if columns.is_empty() {
        bail!("no columns specified");
    }

    sink.update_table_config(catalog, table_name, |settings| {
        settings.inverted_columns = Some(columns.clone());
    })
    .await?;

    let info = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table = cat
            .get_table(table_name)
            .context("table disappeared after setting columns")?;
        let info = TableIndexInfo::new(table_name, table, table.segments().to_vec());
        drop(cat);
        info
    };
    let jobs = collect_inverted_index_jobs(&info, &data_dir.join("tables").join(table_name));
    let job_count = jobs.len();
    indexer.submit(jobs);

    println!(
        "Inverted index columns set for '{table_name}': {}. \
         Background indexing started for {job_count} segments.",
        columns.join(", ")
    );

    Ok(())
}

fn handle_inverted_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let columns = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        let cols = table_meta.inverted_index_columns().map(<[_]>::to_vec);
        drop(cat);
        cols
    };

    match columns {
        Some(cols) if !cols.is_empty() => {
            println!(
                "Inverted index columns for '{table_name}': {}",
                cols.join(", ")
            );
        }
        _ => {
            println!("No inverted index columns configured for '{table_name}'.");
        }
    }

    Ok(())
}

async fn handle_inverted_clear(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
) -> Result<()> {
    sink.update_table_config(catalog, table_name, |settings| {
        settings.inverted_columns = None;
    })
    .await?;

    println!("Inverted index columns cleared for '{table_name}'");

    Ok(())
}
