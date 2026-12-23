use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionContext;

use rust_olap::catalog::{Catalog, FieldDef};
use rust_olap::iceberg_sink::IcebergSink;
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::table_config::{IndexConfig, TableConfig};
use rust_olap::table_settings::TableSettings;
use rust_olap::upsert::PkIndexRegistry;

use crate::recovery::start_ingestion_pipeline;
use crate::repl::ReplState;
use crate::repl::commands::table::create_table_with_key_index;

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
    register_table_config(
        config,
        catalog,
        &repl_state.iceberg_sink,
        &repl_state.pk_index_registry,
    )
    .await?;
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
            )?
            .with_kafka_read_ahead(ingestion.kafka_read_ahead_bytes);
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
    pk_index: &PkIndexRegistry,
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

    create_table_with_key_index(catalog, sink, pk_index, table_name, &schema, settings).await?;
    println!("Table '{table_name}' registered.");
    Ok(())
}

/// Stage every file before startup recovery sizes and starts the shared pool.
///
/// # Errors
/// A file that cannot be read or parsed is skipped and the others are still
/// applied; the error then names each such file.
pub async fn load_table_configs(
    tables_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    broker_override: Option<&str>,
    sink: &IcebergSink,
    pk_index: &PkIndexRegistry,
    unreadable: &std::collections::HashSet<String>,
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

    let mut parsed = Vec::with_capacity(configs.len());
    let mut failures = Vec::new();
    for config_path in configs {
        match read_table_config(&config_path) {
            Ok(mut config) => {
                if let Some(brokers) = broker_override
                    && let Some(ref mut ingestion) = config.ingestion_config
                {
                    brokers.clone_into(&mut ingestion.brokers);
                }
                parsed.push((config_path, config));
            }
            Err(error) => failures.push(format!("{error:#}")),
        }
    }

    let applied = apply_config_files(&parsed, catalog, sink, pk_index, unreadable).await;
    if failures.is_empty() {
        return applied;
    }
    if let Err(error) = applied {
        failures.push(format!("{error:#}"));
    }
    bail!("table config files not loaded: {}", failures.join("; "))
}

fn read_table_config(config_path: &Path) -> Result<TableConfig> {
    let contents = std::fs::read_to_string(config_path)
        .with_context(|| format!("failed to read config: {}", config_path.display()))?;
    serde_json::from_str(&contents)
        .with_context(|| format!("failed to parse config: {}", config_path.display()))
}

/// Create the tables the parsed files describe, or sync an existing table's
/// index settings.
async fn apply_config_files(
    configs: &[(PathBuf, TableConfig)],
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    pk_index: &PkIndexRegistry,
    unreadable: &std::collections::HashSet<String>,
) -> Result<()> {
    let mut loaded = 0;
    let mut skipped = 0;

    for (config_path, config) in configs {
        let table_name = &config.table_name;

        if unreadable.contains(table_name) {
            eprintln!(
                "Table '{table_name}' is in Iceberg but its definition cannot be read, \
                 so its config file {} is skipped",
                config_path.display()
            );
            skipped += 1;
            continue;
        }

        let exists = {
            let cat = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.get_table(table_name).is_some()
        };

        if exists {
            let updated = sync_index_config_from_file(catalog, config, sink)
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

        register_table_config(config, catalog, sink, pk_index)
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
        .settings()
        .clone();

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

    fn test_pk_index() -> PkIndexRegistry {
        rust_olap::upsert::new_temporary_pk_index_registry().unwrap()
    }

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
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        let config: TableConfig = serde_json::from_value(serde_json::json!({
            "tableName": "ranged",
            "schema": [{"name": "id", "type": "Int64", "nullable": false}],
            "indexConfig": {"rangeIndexColumns": ["id"]},
        }))
        .unwrap();
        register_table_config(&config, &catalog, &sink, &test_pk_index())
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
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        let config: TableConfig = serde_json::from_value(serde_json::json!({
            "tableName": "ranged",
            "schema": [{"name": "label", "type": "Utf8", "nullable": false}],
            "indexConfig": {"rangeIndexColumns": ["label"]},
        }))
        .unwrap();
        let error = register_table_config(&config, &catalog, &sink, &test_pk_index())
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("must be Int64"), "{error:#}");
        assert!(sink.list_owned_tables().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn configured_sources_register_and_restore_all_groups_before_intake() {
        let dir = tempfile::tempdir().unwrap();
        let sink = sink(dir.path()).await;
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        for (table, group) in [
            ("events", None),
            ("profiles", Some("test-profiles")),
            ("sessions", Some("test-sessions")),
        ] {
            register_table_config(&config(table, group), &catalog, &sink, &test_pk_index())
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
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        let mut config = config("invalid", Some("valid-group"));
        config.ingestion_config.as_mut().unwrap().topic.clear();
        assert!(
            register_table_config(&config, &catalog, &sink, &test_pk_index())
                .await
                .is_err()
        );
        assert!(catalog.read().unwrap().get_table("invalid").is_none());
        assert!(sink.list_owned_tables().await.unwrap().is_empty());
    }

    fn cities_config() -> TableConfig {
        serde_json::from_value(serde_json::json!({
            "tableName": "cities",
            "schema": [
                {"name": "city", "type": "Utf8", "nullable": false},
                {"name": "country", "type": "Utf8", "nullable": false},
                {"name": "pop", "type": "Int64", "nullable": false}
            ],
            "transformConfigs": [
                {"columnName": "initial", "transformFunction": "substr(city, 0, 1)"}
            ],
            "indexConfig": {
                "invertedIndexColumns": ["city"],
                "bloomFilterColumns": ["city"],
                "rangeIndexColumns": ["pop"],
                "sortedColumn": "pop",
                "starTreeConfig": {
                    "dimensions_split_order": ["country"],
                    "metric_aggregations": [{"column": "pop", "functions": ["SUM"]}]
                }
            },
            "ingestionConfig": {"topic": "cities", "brokers": "broker:9092", "groupId": "g"}
        }))
        .unwrap()
    }

    /// Everything a restart knows of a table: the tables and settings Iceberg holds.
    async fn restart(dir: &Path) -> (Arc<RwLock<Catalog>>, IcebergSink) {
        let sink = sink(dir).await;
        let catalog = Arc::new(RwLock::new(Catalog::new(dir)));
        let failures = rust_olap::committed_recovery::load_catalog_from_iceberg(&catalog, &sink)
            .await
            .unwrap()
            .failures;
        assert!(failures.is_empty(), "{failures:?}");
        (catalog, sink)
    }

    #[tokio::test]
    async fn repl_commands_write_iceberg_properties_that_a_restart_rebuilds() {
        use crate::repl::commands::{
            bloom::handle_bloom, index::handle_index, inverted::handle_inverted,
            transform::handle_transform,
        };
        let dir = tempfile::tempdir().unwrap();
        let sink = sink(dir.path()).await;
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        register_table_config(&cities_config(), &catalog, &sink, &test_pk_index())
            .await
            .unwrap();
        let indexer = rust_olap::indexer::BackgroundIndexer::new(
            Arc::clone(&catalog),
            dir.path().to_path_buf(),
        );

        handle_inverted(
            &catalog,
            &sink,
            dir.path(),
            "cities set city,country",
            &indexer,
        )
        .await
        .unwrap();
        handle_bloom(&catalog, &sink, "cities set country")
            .await
            .unwrap();
        handle_index(
            &catalog,
            &sink,
            dir.path(),
            r#"cities set '{"dimensions_split_order":["country","city"],"metric_aggregations":[{"column":"pop","functions":["SUM","COUNT"]}],"max_leaf_records":5}'"#,
            &indexer,
        )
        .await
        .unwrap();
        handle_transform(
            &catalog,
            &sink,
            r#"cities set '[{"columnName":"initial","transformFunction":"substr(city, 0, 2)"}]'"#,
        )
        .await
        .unwrap();
        let expected = catalog
            .read()
            .unwrap()
            .get_table("cities")
            .unwrap()
            .settings()
            .clone();
        assert_eq!(
            expected.inverted_columns,
            Some(vec!["city".to_owned(), "country".to_owned()])
        );
        drop(sink);

        let (restored, sink) = restart(dir.path()).await;
        let rebuilt = restored.read().unwrap();
        let table = rebuilt.get_table("cities").expect("the table is rebuilt");
        assert_eq!(
            table.settings().to_properties().unwrap(),
            expected.to_properties().unwrap()
        );
        assert_eq!(table.star_tree_config().unwrap().max_leaf_records, 5);
        assert!(table.schema().field_with_name("initial").is_ok());
        assert_eq!(
            sink.table_definition("cities")
                .await
                .unwrap()
                .1
                .to_properties()
                .unwrap(),
            expected.to_properties().unwrap(),
            "Iceberg holds what memory holds"
        );
        drop(rebuilt);

        // Clearing is a change too.
        handle_inverted(&restored, &sink, dir.path(), "cities clear", &indexer)
            .await
            .unwrap();
        handle_bloom(&restored, &sink, "cities clear")
            .await
            .unwrap();
        let (cleared, _) = {
            drop(sink);
            restart(dir.path()).await
        };
        let cleared = cleared.read().unwrap();
        let table = cleared.get_table("cities").unwrap();
        assert!(table.inverted_index_columns().is_none());
        assert!(table.bloom_filter_columns().is_none());
        assert!(table.star_tree_config().is_some());
    }

    #[tokio::test]
    async fn a_created_table_exists_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let sink = sink(dir.path()).await;
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        crate::repl::commands::table::handle_create(
            &catalog,
            &sink,
            &rust_olap::upsert::new_temporary_pk_index_registry().unwrap(),
            r#"accounts '[{"name":"id","type":"Int64","nullable":false}]' --upsert '{"mode":"FULL","primary_key_columns":["id"]}'"#,
        )
        .await
        .unwrap();
        drop(sink);
        let (restored, _sink) = restart(dir.path()).await;
        let restored = restored.read().unwrap();
        let table = restored
            .get_table("accounts")
            .expect("created, never loaded");
        assert!(table.segments().is_empty());
        assert_eq!(
            table.upsert_config().unwrap().primary_key_columns,
            ["id".to_owned()]
        );
    }

    /// Iceberg holds commits for `t`, the catalog lacks it, and a runtime
    /// `.table`/`.create` names it: refused, with nothing changed. Only the startup
    /// step rebuilds a table's committed state, and it then serves the rows.
    #[tokio::test]
    async fn a_name_iceberg_already_holds_is_refused_at_runtime_and_rebuilt_at_startup() {
        let dir = tempfile::tempdir().unwrap();
        let sink = sink(dir.path()).await;
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        let config = cities_config();
        register_table_config(&config, &catalog, &sink, &test_pk_index())
            .await
            .unwrap();
        let schema = datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "city",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
            datafusion::arrow::datatypes::Field::new(
                "country",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
            datafusion::arrow::datatypes::Field::new(
                "pop",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
            datafusion::arrow::datatypes::Field::new(
                "initial",
                datafusion::arrow::datatypes::DataType::Utf8,
                true,
            ),
        ]);
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(datafusion::arrow::array::StringArray::from(vec!["Oslo"])),
                Arc::new(datafusion::arrow::array::StringArray::from(vec!["NO"])),
                Arc::new(datafusion::arrow::array::Int64Array::from(vec![7])),
                Arc::new(datafusion::arrow::array::StringArray::from(vec!["O"])),
            ],
        )
        .unwrap();
        sink.commit_segment(rust_olap::iceberg_sink::SegmentCommit {
            table: "cities",
            arrow_schema: &schema,
            batches: &[batch],
            segment_id: "cities__p0__o41",
            watermark: &rust_olap::iceberg_sink::OffsetWatermark::new("cities", vec![(0, 41)]),
            schema_id: 0,
            write_config: rust_olap::iceberg_sink::SegmentWriteConfig::default(),
        })
        .await
        .unwrap();
        let properties = sink
            .table_definition("cities")
            .await
            .unwrap()
            .1
            .to_properties()
            .unwrap();

        // The catalog lacks the table, as if it had never been loaded.
        let empty = Arc::new(RwLock::new(Catalog::new(dir.path())));
        let error = register_table_config(&config, &empty, &sink, &test_pk_index())
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("already exists in Iceberg"),
            "{error:#}"
        );
        assert!(empty.read().unwrap().get_table("cities").is_none());
        assert_eq!(
            sink.table_definition("cities")
                .await
                .unwrap()
                .1
                .to_properties()
                .unwrap(),
            properties,
            "the refused table changed nothing in Iceberg"
        );
        assert_eq!(sink.committed_data_files("cities").await.unwrap().len(), 1);
        let error = crate::repl::commands::table::handle_create(
            &empty,
            &sink,
            &rust_olap::upsert::new_temporary_pk_index_registry().unwrap(),
            r#"cities '[{"name":"id","type":"Int64","nullable":false}]'"#,
        )
        .await
        .unwrap_err();
        assert!(
            format!("{error:#}").contains("already exists in Iceberg"),
            "{error:#}"
        );

        // The startup step is the way back: the committed rows are there and
        // ingestion resumes one past the committed offset.
        drop(sink);
        let (restored, sink) = restart(dir.path()).await;
        let failures = {
            let targets = (
                rust_olap::bitmap_registry::new_bitmap_registry(),
                rust_olap::upsert::new_temporary_pk_index_registry().unwrap(),
                rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(16),
                rust_olap::index_cache::StarTreeIndexCache::new(0),
                rust_olap::index_cache::InvertedIndexCache::new(0),
                rust_olap::index_cache::BloomFilterCache::new(0),
            );
            rust_olap::committed_recovery::recover_committed_tables(
                dir.path(),
                &restored,
                rust_olap::committed_recovery::RecoveryTargets {
                    sink: &sink,
                    bitmap_registry: &targets.0,
                    pk_index_registry: &targets.1,
                    parquet_metadata_cache: &targets.2,
                    star_tree_cache: &targets.3,
                    inverted_cache: &targets.4,
                    bloom_cache: &targets.5,
                    range_cache: None,
                },
            )
            .await
            .unwrap()
        };
        assert!(failures.is_empty(), "{failures:?}");
        let catalog = restored.read().unwrap();
        let table = catalog.get_table("cities").unwrap();
        assert_eq!(table.segments().len(), 1);
        assert_eq!(table.segments()[0].row_count, 1);
        assert_eq!(
            sink.committed_watermark("cities")
                .await
                .unwrap()
                .unwrap()
                .offset(0),
            Some(41)
        );
    }

    /// One table whose stored configuration cannot be decoded does not stop the
    /// config files after it.
    #[tokio::test]
    async fn an_unreadable_table_skips_its_config_file_and_the_others_still_load() {
        use iceberg::CatalogBuilder;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::transaction::{ApplyTransactionAction, Transaction};
        let dir = tempfile::tempdir().unwrap();
        // A catalog that accepts a direct property change: the file catalog of a
        // writer refuses one, so a malformed property can only be planted here.
        let memory = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
            .load(
                "owned",
                std::collections::HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    dir.path().join("warehouse").to_str().unwrap().to_owned(),
                )]),
            )
            .await
            .unwrap();
        let memory = Arc::new(memory);
        let sink = IcebergSink::with_catalog(memory.clone(), "flaredb");
        let schema = datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]);
        sink.create_iceberg_table("a", &schema, &TableSettings::default(), "native-uuid")
            .await
            .unwrap();
        let table = sink.load_owned_table("a").await.unwrap();
        let tx = Transaction::new(&table);
        tx.update_table_properties()
            .set(
                rust_olap::table_settings::PROP_INVERTED_COLUMNS.to_owned(),
                "not json".to_owned(),
            )
            .apply(tx.clone())
            .unwrap()
            .commit(memory.as_ref())
            .await
            .unwrap();

        let configs = tempfile::tempdir().unwrap();
        for name in ["a", "b"] {
            std::fs::write(
                configs.path().join(format!("{name}.json")),
                serde_json::to_vec(&serde_json::json!({
                    "tableName": name,
                    "schema": [{"name": "id", "type": "Int64", "nullable": false}],
                }))
                .unwrap(),
            )
            .unwrap();
        }
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        let failures = rust_olap::committed_recovery::load_catalog_from_iceberg(&catalog, &sink)
            .await
            .unwrap()
            .failures;
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].table, "a");
        let unreadable = failures.iter().map(|f| f.table.clone()).collect();
        load_table_configs(
            configs.path(),
            &catalog,
            None,
            &sink,
            &test_pk_index(),
            &unreadable,
        )
        .await
        .unwrap();
        let held = catalog.read().unwrap();
        assert!(held.get_table("b").is_some(), "the later file was loaded");
        assert!(
            held.get_table("a").is_none(),
            "the unreadable table is not invented"
        );
    }

    /// A file that cannot be parsed is reported by name and the rest still load.
    #[tokio::test]
    async fn an_unparsable_config_file_is_named_and_the_others_still_load() {
        let dir = tempfile::tempdir().unwrap();
        let sink = sink(dir.path()).await;
        let configs = tempfile::tempdir().unwrap();
        for (name, upsert) in [
            (
                "a",
                r#"{"mode":"FULL","primary_key_columns":["id"],"max_entries":100}"#,
            ),
            ("b", r#"{"mode":"FULL","primary_key_columns":["id"]}"#),
        ] {
            std::fs::write(
                configs.path().join(format!("{name}.json")),
                format!(
                    r#"{{"tableName":"{name}","schema":[{{"name":"id","type":"Int64","nullable":false}}],"upsertConfig":{upsert}}}"#
                ),
            )
            .unwrap();
        }
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));

        let error = load_table_configs(
            configs.path(),
            &catalog,
            None,
            &sink,
            &test_pk_index(),
            &std::collections::HashSet::new(),
        )
        .await
        .unwrap_err();

        let error = format!("{error:#}");
        assert!(error.contains("a.json"), "{error}");
        assert!(error.contains("unknown field `max_entries`"), "{error}");
        assert_eq!(catalog.read().unwrap().list_tables(), ["b"]);
    }

    /// A table created before `max_entries` was removed still carries it in its
    /// property: that table is unavailable with that cause, the others load.
    #[tokio::test]
    async fn a_table_property_with_an_unknown_upsert_field_fails_only_that_table() {
        use iceberg::CatalogBuilder;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::transaction::{ApplyTransactionAction, Transaction};
        let dir = tempfile::tempdir().unwrap();
        let memory = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
            .load(
                "owned",
                std::collections::HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    dir.path().join("warehouse").to_str().unwrap().to_owned(),
                )]),
            )
            .await
            .unwrap();
        let memory = Arc::new(memory);
        let sink = IcebergSink::with_catalog(memory.clone(), "flaredb");
        let schema = datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]);
        for name in ["capped", "plain"] {
            sink.create_iceberg_table(name, &schema, &TableSettings::default(), name)
                .await
                .unwrap();
        }
        let table = sink.load_owned_table("capped").await.unwrap();
        let tx = Transaction::new(&table);
        tx.update_table_properties()
            .set(
                rust_olap::table_settings::PROP_UPSERT_CONFIG.to_owned(),
                r#"{"mode":"FULL","primary_key_columns":["id"],"max_entries":100}"#.to_owned(),
            )
            .apply(tx.clone())
            .unwrap()
            .commit(memory.as_ref())
            .await
            .unwrap();

        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        let failures = rust_olap::committed_recovery::load_catalog_from_iceberg(&catalog, &sink)
            .await
            .unwrap()
            .failures;

        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].table, "capped");
        let cause = format!("{:#}", failures[0].error);
        assert!(cause.contains("unknown field `max_entries`"), "{cause}");
        assert!(catalog.read().unwrap().get_table("plain").is_some());
    }

    /// A table created before `flaredb.declared_schema` existed is a load
    /// failure naming it, and is not installed.
    #[tokio::test]
    async fn a_flaredb_table_without_a_declared_schema_is_a_load_failure() {
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog as _, CatalogBuilder, NamespaceIdent, TableCreation};
        let dir = tempfile::tempdir().unwrap();
        let memory = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
            .load(
                "owned",
                std::collections::HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    dir.path().join("warehouse").to_str().unwrap().to_owned(),
                )]),
            )
            .await
            .unwrap();
        let namespace = NamespaceIdent::new("flaredb".to_owned());
        memory
            .create_namespace(&namespace, std::collections::HashMap::new())
            .await
            .unwrap();
        let schema = iceberg::arrow::arrow_schema_to_schema_auto_assign_ids(
            &datafusion::arrow::datatypes::Schema::new(vec![
                datafusion::arrow::datatypes::Field::new(
                    "id",
                    datafusion::arrow::datatypes::DataType::Int64,
                    false,
                ),
            ]),
        )
        .unwrap();
        memory
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("old".to_owned())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();
        let sink = IcebergSink::with_catalog(Arc::new(memory), "flaredb");
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
        let failures = rust_olap::committed_recovery::load_catalog_from_iceberg(&catalog, &sink)
            .await
            .unwrap()
            .failures;
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].table, "old");
        let message = format!("{:#}", failures[0].error);
        assert!(
            message.contains("'old'") && message.contains("recreate it"),
            "{message}"
        );
        assert!(catalog.read().unwrap().get_table("old").is_none());
    }
}
