use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};

use rust_olap::catalog::{Catalog, SegmentMetadata, TableMetadata};
use rust_olap::iceberg_sink::IcebergSink;
use rust_olap::index_state::SidecarKind;
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use rust_olap::star_tree::StarTreeConfig;
pub async fn handle_index(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    data_dir: &Path,
    rest: &str,
    indexer: &BackgroundIndexer,
) -> Result<()> {
    if rest.is_empty() {
        handle_index_list(catalog)?;
        return Ok(());
    }

    let Some(space_idx) = rest.find(char::is_whitespace) else {
        println!("Usage: .index <table> set '<json>' | drop | status | show");
        return Ok(());
    };
    let table_name = rest[..space_idx].trim();
    let subcmd = rest[space_idx..].trim();

    if table_name.is_empty() || subcmd.is_empty() {
        println!("Usage: .index <table> set '<json>' | drop | status | show");
        return Ok(());
    }

    if let Some(set_args) = subcmd.strip_prefix("set") {
        let json_config = set_args.trim();
        if json_config.is_empty() {
            println!("Usage: .index <table> set '<json_config>'");
            return Ok(());
        }
        handle_index_set(catalog, sink, table_name, json_config, indexer).await?;
    } else if subcmd == "drop" {
        handle_index_drop(catalog, sink, data_dir, table_name, indexer).await?;
    } else if subcmd == "status" {
        handle_index_status(catalog, table_name, indexer)?;
    } else if subcmd == "show" {
        handle_index_show(catalog, table_name)?;
    } else {
        println!("Unknown .index subcommand: {subcmd}");
        println!("Usage: .index <table> set '<json>' | drop | status | show");
    }

    Ok(())
}

pub async fn handle_index_set(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
    json_config: &str,
    indexer: &BackgroundIndexer,
) -> Result<()> {
    let json_config = json_config
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(json_config)
        .trim();

    let config: StarTreeConfig = serde_json::from_str(json_config)
        .with_context(|| format!("failed to parse star-tree config JSON: {json_config}"))?;

    let config_hash = config.config_hash();

    let existing_hash = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name)
            .and_then(|t| t.star_tree_config())
            .map(StarTreeConfig::config_hash)
    };

    let is_unchanged = existing_hash.as_deref() == Some(config_hash.as_str());
    if is_unchanged {
        println!("Index config unchanged");
        return Ok(());
    }

    let is_rebuild = existing_hash.is_some();

    sink.update_table_config(catalog, table_name, |settings| {
        settings.star_tree = Some(config.clone());
    })
    .await?;

    let jobs: Vec<IndexJob> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .context("table disappeared after setting config")?;

        let collected: Vec<IndexJob> = table_meta
            .segments()
            .iter()
            .filter_map(|seg| {
                if !is_rebuild
                    && seg.indexes.config_hash(SidecarKind::StarTree) == Some(config_hash.as_str())
                {
                    return None;
                }

                Some(IndexJob {
                    table_name: table_name.to_owned(),
                    segment_id: seg.id.clone(),
                    action: IndexAction::StarTree {
                        config: config.clone(),
                        config_hash: config_hash.clone(),
                    },
                })
            })
            .collect();
        drop(cat);
        collected
    };

    let job_count = jobs.len();
    indexer.submit(jobs);

    if is_rebuild {
        println!("Index config updated for '{table_name}'. Rebuilding all {job_count} segments.");
    } else {
        println!(
            "Index config saved for '{table_name}'. \
             Background indexing started for {job_count} segments."
        );
    }

    Ok(())
}

async fn handle_index_drop(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    _data_dir: &Path,
    table_name: &str,
    indexer: &BackgroundIndexer,
) -> Result<()> {
    let indexed_segment_ids = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        if table_meta.star_tree_config().is_none() {
            anyhow::bail!("no star-tree index configured for '{table_name}'");
        }

        let ids = table_meta
            .segments()
            .iter()
            .filter(|seg| seg.indexes.star_tree.is_some())
            .map(|seg| seg.id.clone())
            .collect::<Vec<String>>();
        drop(cat);
        ids
    };

    sink.update_table_config(catalog, table_name, |settings| {
        settings.star_tree = None;
    })
    .await?;

    let jobs: Vec<IndexJob> = indexed_segment_ids
        .into_iter()
        .map(|seg_id| IndexJob {
            table_name: table_name.to_owned(),
            segment_id: seg_id,
            action: IndexAction::DeleteStarTree,
        })
        .collect();

    let job_count = jobs.len();
    indexer.submit(jobs);

    println!("Index dropped for '{table_name}'. Cleaning up {job_count} star-tree files.");

    Ok(())
}

/// The config hash a segment's index of `kind` must record to be the table's
/// configured one, or `None` when the table has no such index.
pub(super) fn configured_index_hash(table: &TableMetadata, kind: SidecarKind) -> Option<String> {
    match kind {
        SidecarKind::StarTree => table.star_tree_config().map(StarTreeConfig::config_hash),
        SidecarKind::Inverted => table
            .inverted_index_columns()
            .map(rust_olap::catalog::compute_inverted_index_hash),
        SidecarKind::Range => table
            .range_index_columns()
            .map(rust_olap::catalog::compute_range_index_hash),
    }
}

/// How many of `segments` have the index of `kind` built from `config_hash`.
pub(super) fn indexed_segments(
    segments: &[SegmentMetadata],
    kind: SidecarKind,
    config_hash: &str,
) -> usize {
    segments
        .iter()
        .filter(|segment| segment.indexes.config_hash(kind) == Some(config_hash))
        .count()
}

fn handle_index_status(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    indexer: &BackgroundIndexer,
) -> Result<()> {
    for line in index_status_lines(catalog, table_name, indexer)? {
        println!("{line}");
    }
    Ok(())
}

/// What `.index <table> status` prints: every configured index with the segments
/// that have it, and the builds that are queued or waiting to be retried.
fn index_status_lines(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    indexer: &BackgroundIndexer,
) -> Result<Vec<String>> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let table_meta = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?;

    let total_segments = table_meta.segments().len();
    let mut lines = vec![format!("Index status for '{table_name}':")];
    // (label, segments that have the index)
    let mut kinds = Vec::new();
    if let Some(config) = table_meta.star_tree_config() {
        lines.push(format!(
            "  Config: {} dimensions, {} metrics",
            config.dimensions_split_order.len(),
            config.metric_aggregations.len()
        ));
    }
    for (label, kind) in [
        ("Star-tree", SidecarKind::StarTree),
        ("Inverted", SidecarKind::Inverted),
        ("Range", SidecarKind::Range),
    ] {
        if let Some(hash) = configured_index_hash(table_meta, kind) {
            kinds.push((label, indexed_segments(table_meta.segments(), kind, &hash)));
        }
    }
    drop(cat);
    anyhow::ensure!(!kinds.is_empty(), "no index configured for '{table_name}'");

    for (label, indexed_segments) in kinds {
        let progress_pct = (indexed_segments * 100)
            .checked_div(total_segments)
            .unwrap_or(0);
        lines.push(format!(
            "  {label}: {total_segments} segments total, {indexed_segments} indexed ({progress_pct}%)"
        ));
    }
    lines.push(format!(
        "  Index builds: {} pending",
        indexer.pending_for_table(table_name)
    ));
    if let Some((waiting, error)) = indexer.queue().waiting_for_table(table_name) {
        lines.push(format!(
            "  Waiting to retry: {waiting}, last error: {error}"
        ));
    }
    if let Some((unindexable, error)) = indexer.queue().unindexable_for_table(table_name) {
        lines.push(format!(
            "  Not retried: {unindexable}, the data cannot be indexed: {error}"
        ));
    }
    Ok(lines)
}

fn handle_index_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let config = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        let config = table_meta.star_tree_config().cloned();
        drop(cat);
        config
    };

    let Some(config) = config else {
        println!("No star-tree index configured for '{table_name}'.");
        return Ok(());
    };

    let json = serde_json::to_string_pretty(&config)
        .context("failed to serialize star-tree config for display")?;

    println!("Star-tree config for '{table_name}':");
    println!("{json}");

    Ok(())
}

pub fn handle_index_list(catalog: &Arc<RwLock<Catalog>>) -> Result<()> {
    let mut indexed_tables: Vec<(String, usize, usize)> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let config = table.star_tree_config()?;
                Some((
                    name.to_owned(),
                    config.dimensions_split_order.len(),
                    config.metric_aggregations.len(),
                ))
            })
            .collect()
    };

    if indexed_tables.is_empty() {
        println!("No tables have star-tree indexes configured.");
        return Ok(());
    }

    indexed_tables.sort_unstable_by(|(a, _, _), (b, _, _)| a.cmp(b));

    println!("Tables with star-tree indexes:");
    for (name, dim_count, metric_count) in &indexed_tables {
        println!("  {name}  ({dim_count} dimensions, {metric_count} metrics)");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use rust_olap::file_load::{LoadRegistries, load_file_reporting};
    use rust_olap::iceberg_sink::IcebergSink;
    use rust_olap::table_settings::TableSettings;

    use super::*;

    #[tokio::test]
    async fn status_shows_a_segment_without_its_index_as_not_indexed_and_why_it_waits() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let csv = dir.path().join("events.csv");
        std::fs::write(&csv, "id,name\n1,a\n").unwrap();
        let sink = IcebergSink::open_writer_warehouse(&data_dir, None, "flaredb", None)
            .await
            .unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]);
        sink.create_table(
            &catalog,
            "events",
            &schema,
            TableSettings {
                inverted_columns: Some(vec!["name".to_owned()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());
        let registries = LoadRegistries {
            index_queue: indexer.queue(),
            ..LoadRegistries::temporary().unwrap()
        };
        // A plain file where the table's directory goes: the index cannot be
        // written.
        let table_dir = data_dir.join("tables").join("events");
        std::fs::create_dir_all(data_dir.join("tables")).unwrap();
        std::fs::write(&table_dir, "in the way").unwrap();
        load_file_reporting(&catalog, &data_dir, &csv, "events", &sink, &registries)
            .await
            .unwrap();

        let lines = index_status_lines(&catalog, "events", &indexer).unwrap();
        assert_eq!(
            lines[1..3],
            [
                "  Inverted: 1 segments total, 0 indexed (0%)",
                "  Index builds: 1 pending",
            ]
        );
        assert!(
            lines[3].starts_with("  Waiting to retry: 1, last error: "),
            "{lines:?}"
        );
    }

    #[tokio::test]
    async fn a_build_the_data_cannot_satisfy_is_not_retried_from_a_seal_or_the_indexer() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let csv = dir.path().join("events.csv");
        std::fs::write(&csv, format!("name,v\na,{}\n", u64::MAX)).unwrap();
        let sink = IcebergSink::open_writer_warehouse(&data_dir, None, "flaredb", None)
            .await
            .unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let schema = Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("v", DataType::UInt64, true),
        ]);
        let config: StarTreeConfig = serde_json::from_str(
            r#"{"dimensions_split_order":["name"],"metric_aggregations":[{"column":"v","functions":["SUM"]}]}"#,
        )
        .unwrap();
        let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());
        let registries = LoadRegistries {
            index_queue: indexer.queue(),
            ..LoadRegistries::temporary().unwrap()
        };
        let not_retried = |lines: &[String]| {
            assert_eq!(lines[3], "  Index builds: 1 pending", "{lines:?}");
            assert_eq!(lines.len(), 5, "{lines:?}");
            assert!(
                lines[4].starts_with("  Not retried: 1, the data cannot be indexed: ")
                    && lines[4].contains("metric column 'v'")
                    && lines[4].contains("exceeds i64::MAX"),
                "{lines:?}"
            );
        };

        // The seal's own build fails.
        sink.create_table(
            &catalog,
            "events",
            &schema,
            TableSettings {
                star_tree: Some(config.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        load_file_reporting(&catalog, &data_dir, &csv, "events", &sink, &registries)
            .await
            .unwrap();
        not_retried(&index_status_lines(&catalog, "events", &indexer).unwrap());

        // The background build of a segment sealed before the index existed.
        sink.create_table(&catalog, "later", &schema, TableSettings::default())
            .await
            .unwrap();
        load_file_reporting(&catalog, &data_dir, &csv, "later", &sink, &registries)
            .await
            .unwrap();
        let json = serde_json::to_string(&config).unwrap();
        handle_index_set(&catalog, &sink, "later", &json, &indexer)
            .await
            .unwrap();
        indexer.start();
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            while indexer.queue().unindexable_for_table("later").is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the build fails");
        indexer.shutdown().await;
        not_retried(&index_status_lines(&catalog, "later", &indexer).unwrap());
    }
}
