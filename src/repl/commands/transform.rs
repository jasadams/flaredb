use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};

use rust_olap::catalog::Catalog;
use rust_olap::iceberg_sink::IcebergSink;

pub async fn handle_transform(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    rest: &str,
) -> Result<()> {
    if rest.is_empty() {
        println!("Usage: .transform <table> set '<json>' | show | clear");
        return Ok(());
    }

    let Some(space_idx) = rest.find(char::is_whitespace) else {
        println!("Usage: .transform <table> set '<json>' | show | clear");
        return Ok(());
    };
    let table_name = rest[..space_idx].trim();
    let subcmd = rest[space_idx..].trim();

    if table_name.is_empty() || subcmd.is_empty() {
        println!("Usage: .transform <table> set '<json>' | show | clear");
        return Ok(());
    }

    if let Some(set_args) = subcmd.strip_prefix("set") {
        let json_config = set_args.trim();
        if json_config.is_empty() {
            println!("Usage: .transform <table> set '<json_array>'");
            return Ok(());
        }
        handle_transform_set(catalog, sink, table_name, json_config).await?;
    } else if subcmd == "show" {
        handle_transform_show(catalog, table_name)?;
    } else if subcmd == "clear" {
        handle_transform_clear(catalog, sink, table_name).await?;
    } else {
        println!("Unknown .transform subcommand: {subcmd}");
        println!("Usage: .transform <table> set '<json>' | show | clear");
    }

    Ok(())
}

async fn handle_transform_set(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
    json_config: &str,
) -> Result<()> {
    let json_config = json_config
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(json_config)
        .trim();

    let configs: Vec<rust_olap::ingestion::transform::TransformConfig> =
        serde_json::from_str(json_config)
            .with_context(|| format!("failed to parse transform config JSON: {json_config}"))?;

    sink.update_table_config(catalog, table_name, |settings| {
        settings.transforms = Some(configs);
    })
    .await?;

    println!("Transform configs saved for '{table_name}'");
    Ok(())
}

fn handle_transform_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let configs = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        let configs = table_meta.transform_configs().map(<[_]>::to_vec);
        drop(cat);
        configs
    };

    let Some(configs) = configs else {
        println!("No transform configs set for '{table_name}'.");
        return Ok(());
    };

    let json = serde_json::to_string_pretty(&configs)
        .context("failed to serialize transform configs for display")?;
    println!("Transform configs for '{table_name}':");
    println!("{json}");

    Ok(())
}

async fn handle_transform_clear(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
) -> Result<()> {
    sink.update_table_config(catalog, table_name, |settings| {
        settings.transforms = None;
    })
    .await?;

    println!("Transform configs cleared for '{table_name}'");
    Ok(())
}
