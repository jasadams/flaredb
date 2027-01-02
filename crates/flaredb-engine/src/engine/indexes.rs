//! A table's index settings: change them, and queue the builds they need.

use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};

use crate::catalog::{BloomFilterColumnConfig, Catalog, SegmentMetadata, TableMetadata};
use crate::iceberg_sink::IcebergSink;
use crate::index_state::SidecarKind;
use crate::indexer::{
    BackgroundIndexer, IndexAction, IndexJob, TableIndexInfo, collect_inverted_index_jobs,
};
use crate::ingestion::transform::TransformConfig;
use crate::merge::MergeConfig;
use crate::star_tree::StarTreeConfig;

/// What setting a star-tree config did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StarTreeSet {
    /// The table already has this config.
    Unchanged,
    /// Builds queued for segments that had no star-tree.
    Built { segments: usize },
    /// Builds queued for every segment, to replace another config.
    Rebuilt { segments: usize },
}

/// Set the table's star-tree config and queue the builds it needs.
///
/// # Errors
/// The table does not exist, the config does not fit it, or Iceberg cannot be
/// updated.
pub async fn set_star_tree(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
    config: StarTreeConfig,
    indexer: &BackgroundIndexer,
) -> Result<StarTreeSet> {
    let (config_hash, existing_hash) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        let schema = Arc::clone(table.schema());
        let existing = table.star_tree_config().cloned();
        drop(cat);
        (
            config.config_hash(&schema)?,
            existing.map(|c| c.config_hash(&schema)).transpose()?,
        )
    };

    let is_unchanged = existing_hash.as_deref() == Some(config_hash.as_str());
    if is_unchanged {
        return Ok(StarTreeSet::Unchanged);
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

    let segments = jobs.len();
    indexer.submit(jobs);

    Ok(if is_rebuild {
        StarTreeSet::Rebuilt { segments }
    } else {
        StarTreeSet::Built { segments }
    })
}

/// Remove the table's star-tree config and queue the removal of its files.
/// Returns how many segments had one.
///
/// # Errors
/// The table does not exist or has no star-tree, or Iceberg cannot be updated.
pub async fn drop_star_tree(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
    indexer: &BackgroundIndexer,
) -> Result<usize> {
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

    Ok(job_count)
}

/// Set the table's inverted-index columns and queue their builds. Returns the
/// number of segments queued.
///
/// # Errors
/// No column is named, or Iceberg cannot be updated.
pub async fn set_inverted(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    data_dir: &Path,
    table_name: &str,
    columns: &[String],
    indexer: &BackgroundIndexer,
) -> Result<usize> {
    if columns.is_empty() {
        bail!("no columns specified");
    }

    sink.update_table_config(catalog, table_name, |settings| {
        settings.inverted_columns = Some(columns.to_vec());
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
    Ok(job_count)
}

/// # Errors
/// The table does not exist or Iceberg cannot be updated.
pub async fn clear_inverted(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
) -> Result<()> {
    sink.update_table_config(catalog, table_name, |settings| {
        settings.inverted_columns = None;
    })
    .await
}

/// Set the columns that get bloom filters in segments saved from now on.
///
/// # Errors
/// No column is named, or Iceberg cannot be updated.
pub async fn set_bloom(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
    columns: &[String],
) -> Result<()> {
    if columns.is_empty() {
        bail!("no columns specified");
    }

    let configs: Vec<BloomFilterColumnConfig> = columns
        .iter()
        .map(|column| BloomFilterColumnConfig {
            column: column.clone(),
            fpp: 0.01,
            ndv: None,
        })
        .collect();

    sink.update_table_config(catalog, table_name, |settings| {
        settings.bloom_columns = Some(configs);
    })
    .await
}

/// # Errors
/// The table does not exist or Iceberg cannot be updated.
pub async fn clear_bloom(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
) -> Result<()> {
    sink.update_table_config(catalog, table_name, |settings| {
        settings.bloom_columns = None;
    })
    .await
}

/// Set the size a table's merged files stop at; `None` is the default limits.
///
/// # Errors
/// The table does not exist or Iceberg cannot be updated.
pub async fn set_merge_config(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
    config: Option<MergeConfig>,
) -> Result<()> {
    sink.update_table_config(catalog, table_name, |settings| {
        settings.merge = config;
    })
    .await
}

/// # Errors
/// The table does not exist or Iceberg cannot be updated.
pub async fn set_transforms(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &IcebergSink,
    table_name: &str,
    configs: Vec<TransformConfig>,
) -> Result<()> {
    sink.update_table_config(catalog, table_name, |settings| {
        settings.transforms = Some(configs);
    })
    .await
}

/// The config hash a segment's index of `kind` must record to be the table's
/// configured one, or `None` when the table has no such index.
pub fn configured_index_hash(table: &TableMetadata, kind: SidecarKind) -> Result<Option<String>> {
    Ok(match kind {
        SidecarKind::StarTree => table
            .star_tree_config()
            .map(|config| config.config_hash(table.schema()))
            .transpose()?,
        SidecarKind::Inverted => table
            .inverted_index_columns()
            .map(crate::catalog::compute_inverted_index_hash),
        SidecarKind::Range => table
            .range_index_columns()
            .map(crate::catalog::compute_range_index_hash),
    })
}

/// How many of `segments` have the index of `kind` built from `config_hash`.
pub fn indexed_segments(
    segments: &[SegmentMetadata],
    kind: SidecarKind,
    config_hash: &str,
) -> usize {
    segments
        .iter()
        .filter(|segment| segment.indexes.config_hash(kind) == Some(config_hash))
        .count()
}
