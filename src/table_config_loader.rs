use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionContext;

use rust_olap::catalog::{Catalog, FieldDef};
use rust_olap::iceberg_sink::IcebergSink;
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::table_config::{IndexConfig, TableConfig};
use rust_olap::table_settings::TableSettings;

use crate::recovery::start_ingestion_pipeline;
use crate::repl::ReplState;

pub async fn apply_table_config(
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
    apply_parsed_table_config(ctx, &config, data_dir, catalog, repl_state).await
}

pub async fn apply_parsed_table_config(
    ctx: &SessionContext,
    config: &TableConfig,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    register_table_config(config, catalog, &repl_state.iceberg_sink).await?;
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

/// Every setting a config file describes.
fn settings_from_file(config: &TableConfig) -> Result<TableSettings> {
    let index = config.index_config.as_ref();
    Ok(TableSettings {
        star_tree: index.and_then(|ic| ic.star_tree_config.clone()),
        upsert: config.upsert_config.clone(),
        inverted_columns: index.and_then(|ic| ic.inverted_index_columns.clone()),
        bloom_columns: index.and_then(IndexConfig::bloom_filter_column_configs),
        range_columns: index.and_then(|ic| ic.range_index_columns.clone()),
        sorted_column: index.and_then(|ic| ic.sorted_column.clone()),
        no_dictionary_columns: None,
        transforms: config.transform_configs.clone(),
        ingestion: ingestion_config(config)?,
    })
}

/// Create the table a config file describes, in Iceberg and in memory, without
/// starting ingestion or the node's intake pool.
async fn register_table_config(
    config: &TableConfig,
    catalog: &RwLock<Catalog>,
    sink: &IcebergSink,
) -> Result<()> {
    // Validate before creating any part of this table.
    let settings = settings_from_file(config)?;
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
    let schema = datafusion::arrow::datatypes::Schema::new(fields);

    if let Some(transforms) = &settings.transforms {
        println!("  Transforms: {} derived columns", transforms.len());
    }
    if let Some(cols) = &settings.inverted_columns {
        println!("  Inverted indexes: {}", cols.join(", "));
    }
    if let Some(cols) = &settings.range_columns {
        println!("  Range indexes: {}", cols.join(", "));
    }
    if let Some(configs) = &settings.bloom_columns {
        let names: Vec<&str> = configs.iter().map(|c| c.column.as_str()).collect();
        println!("  Bloom filters: {}", names.join(", "));
    }
    if settings.star_tree.is_some() {
        println!("  Star-tree index: configured");
    }
    if let Some(col) = &settings.sorted_column {
        println!("  Sorted column: {col}");
    }
    if let Some(uc) = &settings.upsert {
        println!("  Upsert: PK({})", uc.primary_key_columns.join(", "));
    }

    sink.create_table(catalog, table_name, &schema, settings)
        .await?;
    println!("Table '{table_name}' registered.");
    Ok(())
}

/// Stage every file before startup recovery sizes and starts the shared pool.
pub async fn load_table_configs(
    tables_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    broker_override: Option<&str>,
    sink: &IcebergSink,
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
            let updated = sync_index_config_from_file(catalog, &config, sink)
                .await
                .with_context(|| {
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

        register_table_config(&config, catalog, sink)
            .await
            .with_context(|| {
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

/// Make an existing table's inverted, bloom and star-tree settings those of its
/// config file, in one Iceberg commit. Returns whether anything changed.
pub async fn sync_index_config_from_file(
    catalog: &RwLock<Catalog>,
    config: &TableConfig,
    sink: &IcebergSink,
) -> Result<bool> {
    let table_name = &config.table_name;
    let Some(ref ic) = config.index_config else {
        return Ok(false);
    };
    let desired_inverted = ic.inverted_index_columns.clone();
    let desired_bloom = ic.bloom_filter_column_configs();
    let desired_star_tree = ic.star_tree_config.clone();
    let current = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?
        .settings();

    let describe = |label: &str, set: bool| {
        println!("  {} {label}", if set { "Updating" } else { "Clearing" });
    };
    let inverted_changed = desired_inverted != current.inverted_columns;
    if inverted_changed {
        describe("inverted indexes", desired_inverted.is_some());
    }
    let bloom_changed = desired_bloom != current.bloom_columns;
    if bloom_changed {
        describe("bloom filters", desired_bloom.is_some());
    }
    let star_tree_changed = desired_star_tree != current.star_tree;
    if star_tree_changed {
        describe("star-tree config", desired_star_tree.is_some());
    }
    let changed = inverted_changed || bloom_changed || star_tree_changed;
    if changed {
        sink.update_table_config(catalog, table_name, |settings| {
            settings.inverted_columns = desired_inverted;
            settings.bloom_columns = desired_bloom;
            settings.star_tree = desired_star_tree;
        })
        .await?;
    }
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

    async fn sink(dir: &Path) -> IcebergSink {
        IcebergSink::open_writer_warehouse(dir, None, "flaredb", None)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn index_config_range_columns_are_applied_to_the_new_table() {
        let dir = tempfile::tempdir().unwrap();
        let sink = sink(dir.path()).await;
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        let config: TableConfig = serde_json::from_value(serde_json::json!({
            "tableName": "ranged",
            "schema": [{"name": "id", "type": "Int64", "nullable": false}],
            "indexConfig": {"rangeIndexColumns": ["id"]},
        }))
        .unwrap();
        register_table_config(&config, &catalog, &sink)
            .await
            .unwrap();
        let (_, declared) = sink.table_definition("ranged").await.unwrap();
        assert_eq!(
            declared.range_columns,
            Some(vec!["id".to_owned()]),
            "rangeIndexColumns of a table config must reach the Iceberg table"
        );
    }

    #[tokio::test]
    async fn a_non_int64_range_column_fails_the_config_load_with_a_clear_message() {
        let dir = tempfile::tempdir().unwrap();
        let sink = sink(dir.path()).await;
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        let config: TableConfig = serde_json::from_value(serde_json::json!({
            "tableName": "ranged",
            "schema": [{"name": "label", "type": "Utf8", "nullable": false}],
            "indexConfig": {"rangeIndexColumns": ["label"]},
        }))
        .unwrap();
        let error = register_table_config(&config, &catalog, &sink)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("must be Int64"), "{error:#}");
        assert!(sink.list_owned_tables().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn configured_sources_register_and_restore_all_groups_before_intake() {
        let dir = tempfile::tempdir().unwrap();
        let sink = sink(dir.path()).await;
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        for (table, group) in [
            ("events", None),
            ("profiles", Some("test-profiles")),
            ("sessions", Some("test-sessions")),
        ] {
            register_table_config(&config(table, group), &catalog, &sink)
                .await
                .unwrap();
        }
        assert_eq!(sink.list_owned_tables().await.unwrap().len(), 3);
        for (table, group) in [
            ("events", "rust-olap-events"),
            ("profiles", "test-profiles"),
            ("sessions", "test-sessions"),
        ] {
            let (_, declared) = sink.table_definition(table).await.unwrap();
            let actual = declared.ingestion.unwrap();
            assert_eq!(actual.group_id, group);
            assert_eq!(actual.topic, "shared-events");
        }
    }

    #[tokio::test]
    async fn invalid_ingestion_config_does_not_persist_table() {
        let dir = tempfile::tempdir().unwrap();
        let sink = sink(dir.path()).await;
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        let mut config = config("invalid", Some("valid-group"));
        config.ingestion_config.as_mut().unwrap().topic.clear();
        assert!(
            register_table_config(&config, &catalog, &sink)
                .await
                .is_err()
        );
        assert!(catalog.read().unwrap().get_table("invalid").is_none());
        assert!(sink.list_owned_tables().await.unwrap().is_empty());
    }
}
