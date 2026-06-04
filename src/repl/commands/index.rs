use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};

use rust_olap::catalog::Catalog;
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use rust_olap::star_tree::StarTreeConfig;
pub fn handle_index(
    catalog: &Arc<RwLock<Catalog>>,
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
        handle_index_set(catalog, table_name, json_config, indexer)?;
    } else if subcmd == "drop" {
        handle_index_drop(catalog, data_dir, table_name, indexer)?;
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

pub fn handle_index_set(
    catalog: &Arc<RwLock<Catalog>>,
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

    if is_rebuild {
        indexer.cancel_jobs_for_table(table_name);
    }

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.set_star_tree_config(table_name, config.clone())?;
        cat.save()
            .context("failed to save catalog after setting star-tree config")?;
    }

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
                    && seg
                        .index_config_hash
                        .as_ref()
                        .is_some_and(|h| h == &config_hash)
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

#[allow(clippy::significant_drop_tightening)]
fn handle_index_drop(
    catalog: &Arc<RwLock<Catalog>>,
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

        table_meta
            .segments()
            .iter()
            .filter(|seg| seg.index_config_hash.is_some())
            .map(|seg| seg.id.clone())
            .collect::<Vec<String>>()
    };

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.clear_star_tree_config(table_name)?;
        cat.save()
            .context("failed to save catalog after dropping star-tree config")?;
    }

    let jobs: Vec<IndexJob> = indexed_segment_ids
        .into_iter()
        .map(|seg_id| IndexJob {
            table_name: table_name.to_owned(),
            segment_id: seg_id,
            action: IndexAction::DeleteStarTree,
        })
        .collect();

    indexer.cancel_jobs_for_table(table_name);

    let job_count = jobs.len();
    indexer.submit(jobs);

    println!("Index dropped for '{table_name}'. Cleaning up {job_count} star-tree files.");

    Ok(())
}

fn handle_index_status(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    indexer: &BackgroundIndexer,
) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let table_meta = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?;

    let config = table_meta
        .star_tree_config()
        .with_context(|| format!("no star-tree index configured for '{table_name}'"))?;

    let config_hash = config.config_hash();
    let dim_count = config.dimensions_split_order.len();
    let metric_count = config.metric_aggregations.len();

    let total_segments = table_meta.segments().len();
    let indexed_segments = table_meta
        .segments()
        .iter()
        .filter(|seg| seg.index_config_hash.as_deref() == Some(config_hash.as_str()))
        .count();

    drop(cat);

    let pending = indexer.pending_for_table(table_name);

    let progress_pct = (indexed_segments * 100)
        .checked_div(total_segments)
        .unwrap_or(0);

    println!("Index status for '{table_name}':");
    println!("  Config: {dim_count} dimensions, {metric_count} metrics");
    println!("  Segments: {total_segments} total, {indexed_segments} indexed, {pending} pending");
    println!("  Progress: {progress_pct}%");

    Ok(())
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

