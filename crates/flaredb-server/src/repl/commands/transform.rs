use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};

use flaredb_engine::catalog::Catalog;
use flaredb_engine::iceberg_sink::IcebergSink;

/// What `.transform` offers. A transform changes how an existing derived column is
/// computed; the table's columns cannot be added or removed.
pub const USAGE: &str = "Usage: .transform <table> set '<json_array>' | show\n\
     A transform changes how an existing derived column is computed; it cannot add or remove columns.";

pub async fn handle_transform(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    rest: &str,
) -> Result<()> {
    if rest.is_empty() {
        println!("{USAGE}");
        return Ok(());
    }

    let Some(space_idx) = rest.find(char::is_whitespace) else {
        println!("{USAGE}");
        return Ok(());
    };
    let table_name = rest[..space_idx].trim();
    let subcmd = rest[space_idx..].trim();

    if table_name.is_empty() || subcmd.is_empty() {
        println!("{USAGE}");
        return Ok(());
    }

    if let Some(set_args) = subcmd.strip_prefix("set") {
        let json_config = set_args.trim();
        if json_config.is_empty() {
            println!("{USAGE}");
            return Ok(());
        }
        handle_transform_set(catalog, sink, table_name, json_config).await?;
    } else if subcmd == "show" {
        handle_transform_show(catalog, table_name)?;
    } else {
        println!("Unknown .transform subcommand: {subcmd}");
        println!("{USAGE}");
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

    let configs: Vec<flaredb_engine::ingestion::transform::TransformConfig> =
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_usage_offers_no_clear_and_says_columns_cannot_change() {
        assert!(!USAGE.contains("clear"));
        assert!(USAGE.contains("cannot add or remove columns"));
    }

    #[tokio::test]
    async fn clear_is_an_unknown_subcommand() {
        let dir = tempfile::tempdir().unwrap();
        let sink = IcebergSink::open_writer_warehouse(dir.path(), None, "flaredb", None)
            .await
            .unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        handle_transform(&catalog, &sink, "t clear").await.unwrap();
        assert!(sink.list_owned_tables().await.unwrap().is_empty());
    }
}
