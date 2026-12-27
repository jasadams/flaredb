use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};

use flaredb_engine::catalog::Catalog;
use flaredb_engine::engine::indexes;
use flaredb_engine::iceberg_sink::IcebergSink;

pub async fn handle_bloom(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    rest: &str,
) -> Result<()> {
    if rest.is_empty() {
        println!("Usage: .bloom <table> set <col1,col2,...>");
        println!("       .bloom <table> show");
        println!("       .bloom <table> clear");
        return Ok(());
    }

    let Some(space_idx) = rest.find(char::is_whitespace) else {
        println!("Usage: .bloom <table> set <col1,col2,...> | show | clear");
        return Ok(());
    };
    let table_name = rest[..space_idx].trim();
    let subcmd = rest[space_idx..].trim();

    if table_name.is_empty() || subcmd.is_empty() {
        println!("Usage: .bloom <table> set <col1,col2,...> | show | clear");
        return Ok(());
    }

    if let Some(set_args) = subcmd.strip_prefix("set") {
        let columns_str = set_args.trim();
        if columns_str.is_empty() {
            println!("Usage: .bloom <table> set <col1,col2,...>");
            return Ok(());
        }
        handle_bloom_set(catalog, sink, table_name, columns_str).await?;
    } else if subcmd == "show" {
        handle_bloom_show(catalog, table_name)?;
    } else if subcmd == "clear" {
        handle_bloom_clear(catalog, sink, table_name).await?;
    } else {
        println!("Unknown .bloom subcommand: {subcmd}");
        println!("Usage: .bloom <table> set <col1,col2,...> | show | clear");
    }

    Ok(())
}

async fn handle_bloom_set(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
    columns_str: &str,
) -> Result<()> {
    let columns: Vec<String> = columns_str
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();

    indexes::set_bloom(catalog, sink, table_name, &columns).await?;

    println!(
        "Bloom filter columns set for '{table_name}': {}",
        columns.join(", ")
    );

    Ok(())
}

fn handle_bloom_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let configs = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        let cfgs = table_meta.bloom_filter_columns().map(<[_]>::to_vec);
        drop(cat);
        cfgs
    };

    match configs {
        Some(cfgs) if !cfgs.is_empty() => {
            println!("Bloom filter columns for '{table_name}':");
            for cfg in &cfgs {
                if let Some(ndv) = cfg.ndv {
                    println!("  {} (fpp={}, ndv={})", cfg.column, cfg.fpp, ndv);
                } else {
                    println!("  {} (fpp={})", cfg.column, cfg.fpp);
                }
            }
        }
        _ => {
            println!("No bloom filter columns configured for '{table_name}'.");
        }
    }

    Ok(())
}

async fn handle_bloom_clear(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
) -> Result<()> {
    indexes::clear_bloom(catalog, sink, table_name).await?;

    println!("Bloom filter columns cleared for '{table_name}'");

    Ok(())
}
