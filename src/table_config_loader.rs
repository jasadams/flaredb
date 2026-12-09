use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionContext;

use rust_olap::catalog::{Catalog, FieldDef};
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::table_config::TableConfig;

use crate::recovery::start_ingestion_pipeline;
use crate::repl::ReplState;
use crate::repl::commands::retention::parse_duration;

pub fn apply_table_config(
    ctx: &SessionContext,
    config_path: &Path,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let contents = std::fs::read_to_string(config_path)
        .with_context(|| format!("failed to read config file: {}", config_path.display()))?;
    let config: TableConfig = serde_json::from_str(&contents)
        .with_context(|| format!("failed to parse table config: {}", config_path.display()))?;
    apply_parsed_table_config(ctx, &config, data_dir, catalog, repl_state)
}

pub fn apply_parsed_table_config(
    ctx: &SessionContext,
    config: &TableConfig,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    register_table_config(config, catalog)?;
    if let Some(ic) = ingestion_config(config)? {
        start_ingestion_pipeline(ctx, data_dir, catalog, repl_state, &config.table_name, &ic)?;
    }
    Ok(())
}

fn ingestion_config(config: &TableConfig) -> Result<Option<IngestionConfig>> {
    config
        .ingestion_config
        .as_ref()
        .map(|ingestion| {
            let ic = IngestionConfig::new(
                ingestion.brokers.clone(),
                ingestion.topic.clone(),
                config.table_name.clone(),
                ingestion
                    .group_id
                    .clone()
                    .unwrap_or_else(|| format!("rust-olap-{}", config.table_name)),
            )
            .with_table_overrides(
                ingestion.max_rows_per_segment,
                ingestion.max_segment_bytes,
                ingestion.max_segment_duration_secs,
            );
            ic.validate().with_context(|| {
                format!("invalid ingestion config for table '{}'", config.table_name)
            })?;
            Ok(ic)
        })
        .transpose()
}

/// Register configuration without finalizing or starting the node's intake pool.
fn register_table_config(config: &TableConfig, catalog: &Arc<RwLock<Catalog>>) -> Result<()> {
    // Validate before creating/persisting any part of this table.
    let ingestion = ingestion_config(config)?;
    let table_name = &config.table_name;
    println!("Creating table '{table_name}'");

    if config.schema.is_empty() {
        bail!("table config must have at least one schema field");
    }
    let fields: Vec<datafusion::arrow::datatypes::Field> = config
        .schema
        .iter()
        .map(FieldDef::to_arrow_field)
        .collect::<anyhow::Result<_>>()?;
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));

    let star_tree_config = config
        .index_config
        .as_ref()
        .and_then(|ic| ic.star_tree_config.clone());

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.create_table_with_config(table_name, schema, None, config.upsert_config.clone())?;

        if let Some(ref transforms) = config.transform_configs {
            cat.set_transform_configs(table_name, transforms.clone())
                .with_context(|| format!("failed to set transforms on '{table_name}'"))?;
            println!("  Transforms: {} derived columns", transforms.len());
        }

        if let Some(ref ic) = config.index_config {
            if let Some(ref cols) = ic.inverted_index_columns {
                cat.set_inverted_index_columns(table_name, cols.clone())
                    .with_context(|| format!("failed to set inverted indexes on '{table_name}'"))?;
                println!("  Inverted indexes: {}", cols.join(", "));
            }
            if let Some(ref cols) = ic.range_index_columns {
                cat.set_range_index_columns(table_name, cols.clone())
                    .with_context(|| format!("failed to set range indexes on '{table_name}'"))?;
                println!("  Range indexes: {}", cols.join(", "));
            }
            if let Some(bloom_configs) = ic.bloom_filter_column_configs() {
                let col_names: Vec<String> =
                    bloom_configs.iter().map(|c| c.column.clone()).collect();
                cat.set_bloom_filter_columns(table_name, bloom_configs)
                    .with_context(|| format!("failed to set bloom filters on '{table_name}'"))?;
                println!("  Bloom filters: {}", col_names.join(", "));
            }
        }

        if let Some(ref stc) = star_tree_config {
            cat.set_star_tree_config(table_name, stc.clone())?;
            println!("  Star-tree index: configured");
        }

        if let Some(ref ic) = config.index_config
            && let Some(ref col) = ic.sorted_column
        {
            cat.set_sorted_column(table_name, col.clone())
                .with_context(|| format!("failed to set sorted column on '{table_name}'"))?;
            println!("  Sorted column: {col}");
        }

        if let Some(ref rc) = config.retention_config {
            let duration = parse_duration(&rc.period)?;
            cat.set_retention_period(table_name, duration)
                .with_context(|| format!("failed to set retention on '{table_name}'"))?;
            println!("  Retention: {}", rc.period);
        }

        cat.save().context("failed to save catalog")?;
    }

    if let Some(ref uc) = config.upsert_config {
        println!("  Upsert: PK({})", uc.primary_key_columns.join(", "));
    }

    if let Some(ic) = ingestion {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.set_ingestion_config(table_name, ic)?;
        cat.save()?;
    }

    println!("Table '{table_name}' registered.");
    Ok(())
}

/// Stage every file before startup recovery sizes and starts the shared pool.
pub fn load_table_configs(
    tables_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    broker_override: Option<&str>,
) -> Result<()> {
    let mut configs: Vec<PathBuf> = std::fs::read_dir(tables_dir)
        .with_context(|| {
            format!(
                "failed to read table configs directory: {}",
                tables_dir.display()
            )
        })?
        .filter_map(|entry| match entry {
            Ok(entry) => {
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) == Some("json") {
                    Some(path)
                } else {
                    None
                }
            }
            Err(e) => {
                eprintln!("Warning: failed to read directory entry: {e}");
                None
            }
        })
        .collect();
    configs.sort();

    if configs.is_empty() {
        println!("No table configs found in {}", tables_dir.display());
        return Ok(());
    }

    let mut loaded = 0;
    let mut skipped = 0;

    for config_path in &configs {
        let contents = std::fs::read_to_string(config_path)
            .with_context(|| format!("failed to read config: {}", config_path.display()))?;
        let mut config: TableConfig = serde_json::from_str(&contents)
            .with_context(|| format!("failed to parse config: {}", config_path.display()))?;

        if let Some(brokers) = broker_override
            && let Some(ref mut ingestion) = config.ingestion_config
        {
            brokers.clone_into(&mut ingestion.brokers);
        }

        let table_name = &config.table_name;

        let exists = {
            let cat = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.get_table(table_name).is_some()
        };

        if exists {
            let updated = sync_index_config_from_file(catalog, &config).with_context(|| {
                format!("failed to sync index config for existing table '{table_name}'")
            })?;
            if updated {
                println!("Table '{table_name}' already exists, index config updated");
            } else {
                println!("Table '{table_name}' already exists, config unchanged");
            }
            skipped += 1;
            continue;
        }

        register_table_config(&config, catalog).with_context(|| {
            format!(
                "failed to apply table config from {}",
                config_path.display()
            )
        })?;
        loaded += 1;
    }

    println!("Table configs: {loaded} loaded, {skipped} already existed");
    Ok(())
}

pub fn sync_index_config_from_file(
    catalog: &Arc<RwLock<Catalog>>,
    config: &TableConfig,
) -> Result<bool> {
    let table_name = &config.table_name;
    let mut cat = catalog
        .write()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let Some(ref ic) = config.index_config else {
        return Ok(false);
    };

    let mut changed = false;

    let desired_inverted = ic.inverted_index_columns.clone();
    let current_inverted = {
        let table = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.inverted_index_columns().map(<[String]>::to_vec)
    };
    if desired_inverted != current_inverted {
        if let Some(ref cols) = desired_inverted {
            println!("  Updating inverted indexes: {}", cols.join(", "));
            cat.set_inverted_index_columns(table_name, cols.clone())?;
        } else {
            println!("  Clearing inverted indexes");
            cat.clear_inverted_index_columns(table_name)?;
        }
        changed = true;
    }

    let desired_bloom = ic.bloom_filter_column_configs();
    let current_bloom = {
        let table = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table
            .bloom_filter_columns()
            .map(<[rust_olap::catalog::BloomFilterColumnConfig]>::to_vec)
    };
    if desired_bloom != current_bloom {
        if let Some(configs) = desired_bloom {
            let col_names: Vec<String> = configs.iter().map(|c| c.column.clone()).collect();
            println!("  Updating bloom filters: {}", col_names.join(", "));
            cat.set_bloom_filter_columns(table_name, configs)?;
        } else {
            println!("  Clearing bloom filters");
            cat.clear_bloom_filter_columns(table_name)?;
        }
        changed = true;
    }

    let desired_star_tree = ic.star_tree_config.clone();
    let current_star_tree = {
        let table = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.star_tree_config().cloned()
    };
    if desired_star_tree != current_star_tree {
        if let Some(ref stc) = desired_star_tree {
            println!("  Updating star-tree config");
            cat.set_star_tree_config(table_name, stc.clone())?;
        } else {
            println!("  Clearing star-tree config");
            cat.clear_star_tree_config(table_name)?;
        }
        changed = true;
    }

    if changed {
        cat.save()
            .context("failed to save catalog after index config sync")?;
    }
    drop(cat);

    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(name: &str, group: Option<&str>) -> TableConfig {
        let mut value = serde_json::json!({
            "tableName":name,"schema":[{"name":"id","type":"Int64","nullable":false}],
            "ingestionConfig":{"topic":"shared-events","brokers":"broker:9092"}
        });
        if let Some(group) = group {
            value["ingestionConfig"]["groupId"] = serde_json::json!(group);
        }
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn index_config_range_columns_are_applied_to_the_new_table() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        let config: TableConfig = serde_json::from_value(serde_json::json!({
            "tableName": "ranged",
            "schema": [{"name": "id", "type": "Int64", "nullable": false}],
            "indexConfig": {"rangeIndexColumns": ["id"]},
        }))
        .unwrap();
        register_table_config(&config, &catalog).unwrap();
        let restored = Catalog::load(dir.path()).unwrap();
        assert_eq!(
            restored.get_table("ranged").unwrap().range_index_columns(),
            Some(["id".to_owned()].as_slice()),
            "rangeIndexColumns of a table config must reach the catalog"
        );
    }

    #[test]
    fn a_non_int64_range_column_fails_the_config_load_with_a_clear_message() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        let config: TableConfig = serde_json::from_value(serde_json::json!({
            "tableName": "ranged",
            "schema": [{"name": "label", "type": "Utf8", "nullable": false}],
            "indexConfig": {"rangeIndexColumns": ["label"]},
        }))
        .unwrap();
        let error = register_table_config(&config, &catalog).unwrap_err();
        assert!(format!("{error:#}").contains("must be Int64"), "{error:#}");
    }

    #[test]
    fn configured_sources_register_and_restore_all_groups_before_intake() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        for (table, group) in [
            ("events", None),
            ("profiles", Some("test-profiles")),
            ("sessions", Some("test-sessions")),
        ] {
            register_table_config(&config(table, group), &catalog).unwrap();
        }
        let restored = Catalog::load(dir.path()).unwrap();
        assert_eq!(restored.list_tables().len(), 3);
        for (table, group) in [
            ("events", "rust-olap-events"),
            ("profiles", "test-profiles"),
            ("sessions", "test-sessions"),
        ] {
            let actual = restored
                .get_table(table)
                .unwrap()
                .ingestion_config()
                .unwrap();
            assert_eq!(actual.group_id, group);
            assert_eq!(actual.topic, "shared-events");
        }
    }

    #[test]
    fn invalid_ingestion_config_does_not_persist_table() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        let mut config = config("invalid", Some("valid-group"));
        config.ingestion_config.as_mut().unwrap().topic.clear();
        assert!(register_table_config(&config, &catalog).is_err());
        assert!(catalog.read().unwrap().get_table("invalid").is_none());
        assert!(
            Catalog::load(dir.path())
                .unwrap()
                .get_table("invalid")
                .is_none()
        );
    }
}
