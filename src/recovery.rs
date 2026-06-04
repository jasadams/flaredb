use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::prelude::SessionContext;

use rust_olap::catalog::Catalog;
use rust_olap::indexer::{IndexAction, IndexJob};
use rust_olap::ingestion::checkpoint::OffsetCheckpoint;
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::ingestion::task::IngestionTask;
use rust_olap::star_tree::StarTreeConfig;
use rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;
use rust_olap::table_provider::SegmentTable;

use crate::repl::{ActiveIngestion, ReplState};

pub struct TableIndexInfo {
    pub name: String,
    pub star_tree_config: Option<StarTreeConfig>,
    pub inverted_columns: Option<Vec<String>>,
    pub bloom_configs: Option<Vec<rust_olap::catalog::BloomFilterColumnConfig>>,
    pub segments: Vec<rust_olap::catalog::SegmentMetadata>,
}

pub fn collect_star_tree_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref config) = table.star_tree_config else {
        return Vec::new();
    };
    let config_hash = config.config_hash();
    let mut jobs = Vec::new();
    for seg in &table.segments {
        let seg_dir = table_dir.join(&seg.id);
        let tmp_path = seg_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));
        if tmp_path.exists()
            && let Err(e) = std::fs::remove_file(&tmp_path)
        {
            tracing::warn!("failed to clean up {}: {e}", tmp_path.display());
        }
        let needs_build = match &seg.index_config_hash {
            None => true,
            Some(existing_hash) if existing_hash != &config_hash => true,
            Some(_) => !seg_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
        };
        if needs_build {
            jobs.push(IndexJob {
                table_name: table.name.clone(),
                segment_id: seg.id.clone(),
                action: IndexAction::StarTree {
                    config: config.clone(),
                    config_hash: config_hash.clone(),
                },
            });
        }
    }
    jobs
}

pub fn collect_inverted_index_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref columns) = table.inverted_columns else {
        return Vec::new();
    };
    let config_hash = rust_olap::catalog::compute_inverted_index_hash(columns);
    let mut jobs = Vec::new();
    for seg in &table.segments {
        let seg_dir = table_dir.join(&seg.id);
        let tmp_path = seg_dir.join(format!(
            "{}.tmp",
            rust_olap::inverted_index::INVERTED_INDEX_FILENAME
        ));
        if tmp_path.exists()
            && let Err(e) = std::fs::remove_file(&tmp_path)
        {
            tracing::warn!("failed to clean up {}: {e}", tmp_path.display());
        }
        let needs_build = match &seg.inverted_index_hash {
            None => true,
            Some(existing_hash) if existing_hash != &config_hash => true,
            Some(_) => !seg_dir
                .join(rust_olap::inverted_index::INVERTED_INDEX_FILENAME)
                .exists(),
        };
        if needs_build {
            jobs.push(IndexJob {
                table_name: table.name.clone(),
                segment_id: seg.id.clone(),
                action: IndexAction::InvertedIndex {
                    columns: columns.clone(),
                    config_hash: config_hash.clone(),
                },
            });
        }
    }
    jobs
}

pub fn collect_bloom_filter_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref configs) = table.bloom_configs else {
        return Vec::new();
    };
    let config_hash = rust_olap::catalog::compute_bloom_filter_hash(configs);
    let mut jobs = Vec::new();
    for seg in &table.segments {
        let seg_dir = table_dir.join(&seg.id);
        let rebuilding_path = seg_dir.join("data.parquet.rebuilding");
        if rebuilding_path.exists()
            && let Err(e) = std::fs::remove_file(&rebuilding_path)
        {
            tracing::warn!("failed to clean up {}: {e}", rebuilding_path.display());
        }
        let needs_build = seg.bloom_filter_hash.as_ref() != Some(&config_hash);
        if needs_build {
            jobs.push(IndexJob {
                table_name: table.name.clone(),
                segment_id: seg.id.clone(),
                action: IndexAction::BloomFilter {
                    configs: configs.clone(),
                    config_hash: config_hash.clone(),
                },
            });
        }
    }
    jobs
}

pub fn recover_indexes(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    repl_state: &ReplState,
) -> Result<()> {
    let tables: Vec<TableIndexInfo> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let has_any_index = table.star_tree_config().is_some()
                    || table.inverted_index_columns().is_some()
                    || table.bloom_filter_columns().is_some();
                if !has_any_index {
                    return None;
                }
                Some(TableIndexInfo {
                    name: name.to_owned(),
                    star_tree_config: table.star_tree_config().cloned(),
                    inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
                    bloom_configs: table
                        .bloom_filter_columns()
                        .map(<[rust_olap::catalog::BloomFilterColumnConfig]>::to_vec),
                    segments: table.segments().to_vec(),
                })
            })
            .collect()
    };

    if tables.is_empty() {
        return Ok(());
    }

    let mut all_jobs: Vec<IndexJob> = Vec::new();
    for table in &tables {
        let table_dir = data_dir.join("tables").join(&table.name);
        all_jobs.extend(collect_star_tree_jobs(table, &table_dir));
        all_jobs.extend(collect_inverted_index_jobs(table, &table_dir));
        all_jobs.extend(collect_bloom_filter_jobs(table, &table_dir));
    }

    if all_jobs.is_empty() {
        return Ok(());
    }

    let job_count = all_jobs.len();
    let tables_needing_indexing = all_jobs
        .iter()
        .map(|j| j.table_name.as_str())
        .collect::<std::collections::HashSet<_>>()
        .len();
    repl_state.indexer.submit(all_jobs);

    println!(
        "Index recovery: {job_count} segments need indexing across {tables_needing_indexing} tables",
    );

    Ok(())
}

pub fn recover_ingestions(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let tables_to_recover: Vec<(String, IngestionConfig)> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let config = table.ingestion_config()?.clone();
                Some((name.to_owned(), config))
            })
            .collect()
    };

    if tables_to_recover.is_empty() {
        return Ok(());
    }

    let total = tables_to_recover.len();
    println!("Recovering {total} ingestion(s)...");

    let mut failures = 0;
    for (table_name, config) in tables_to_recover {
        if let Err(e) = resume_ingestion(ctx, data_dir, catalog, repl_state, &table_name, config) {
            tracing::error!(table = %table_name, "failed to recover ingestion: {e:#}");
            failures += 1;
        }
    }

    if failures > 0 {
        tracing::error!("{failures} of {total} ingestion(s) failed to recover — run .status for details");
    }

    Ok(())
}

fn resume_ingestion(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: IngestionConfig,
) -> Result<()> {
    let topic = config.topic.clone();

    start_ingestion_pipeline(ctx, data_dir, catalog, repl_state, table_name, config)?;

    let active = repl_state
        .active_ingestions
        .get(table_name)
        .context("pipeline just started but not in active map")?;
    let checkpoint_path = data_dir
        .join("tables")
        .join(table_name)
        .join("offsets.json");
    if let Ok(checkpoint) = OffsetCheckpoint::load(&checkpoint_path, &topic) {
        for (&p, &offset) in &checkpoint.partitions {
            tracing::info!(
                table = %table_name,
                topic = %topic,
                partition = p,
                offset,
                "resuming ingestion from checkpoint",
            );
        }
        if checkpoint.partitions.is_empty() {
            tracing::info!(
                table = %table_name,
                topic = %topic,
                "resuming ingestion (no prior offsets)",
            );
        }
    } else {
        tracing::info!(
            table = %table_name,
            topic = %topic,
            partition = active.partition,
            "resuming ingestion (no checkpoint file)",
        );
    }

    Ok(())
}

#[allow(clippy::significant_drop_tightening, clippy::too_many_lines)]
pub fn start_ingestion_pipeline(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: IngestionConfig,
) -> Result<()> {
    let (schema, transform_configs, upsert_config, segment_dirs, row_counts) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog"))?;
        let schema = Arc::clone(table_meta.schema());
        let transforms = table_meta.transform_configs().map(<[_]>::to_vec);
        let upsert = table_meta.upsert_config().cloned();
        let dirs: Vec<(String, PathBuf)> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                (
                    seg.id.clone(),
                    cat.data_dir().join("tables").join(table_name).join(&seg.id),
                )
            })
            .collect();
        let row_counts: Vec<usize> = table_meta
            .segments()
            .iter()
            .map(|seg| seg.row_count)
            .collect();
        (schema, transforms, upsert, dirs, row_counts)
    };

    let checkpoint_path = data_dir
        .join("tables")
        .join(table_name)
        .join("offsets.json");
    let checkpoint = OffsetCheckpoint::load(&checkpoint_path, &config.topic)
        .context("failed to load offset checkpoint")?;

    let partition: i32 = 0;
    let start_offset = checkpoint.get(partition).map_or(0, |o| o + 1);

    let mutable_segment = Arc::new(if upsert_config.is_some() {
        MutableSegment::new_with_upsert(Arc::clone(&schema), partition, start_offset)
    } else {
        MutableSegment::new(Arc::clone(&schema), partition, start_offset)
    });
    let mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>> =
        Arc::new(RwLock::new(vec![Arc::clone(&mutable_segment)]));

    let segments: Vec<Arc<rust_olap::parquet_segment::ParquetSegment>> = segment_dirs
        .iter()
        .zip(&row_counts)
        .map(|((_, dir), row_count)| {
            Arc::new(rust_olap::parquet_segment::ParquetSegment::new(
                dir.clone(),
                Arc::clone(&schema),
                None,
                None,
                *row_count,
            ))
        })
        .collect();
    let immutable_table: Arc<dyn datafusion::catalog::TableProvider> =
        Arc::new(SegmentTable::new(Arc::clone(&schema), segments));

    let mutable_provider = Arc::new(MutableTableProvider::new(
        Arc::clone(&schema),
        immutable_table,
        Arc::clone(&mutable_segments),
    ));
    let table_ref = format!("public.{table_name}");
    if let Err(e) = ctx.deregister_table(&table_ref) {
        tracing::warn!(table = %table_name, "failed to deregister existing table: {e:#}");
    }
    ctx.register_table(
        table_ref,
        Arc::clone(&mutable_provider) as Arc<dyn datafusion::catalog::TableProvider>,
    )
    .context("failed to register MutableTableProvider with DataFusion")?;

    // Load existing validity bitmaps into the registry for upsert tables.
    if upsert_config.is_some() {
        for (seg_id, seg_dir) in &segment_dirs {
            match rust_olap::parquet_segment::ParquetSegment::load_bitmap(seg_dir) {
                Ok(Some(bitmap)) => {
                    rust_olap::bitmap_registry::register_bitmap(
                        &repl_state.bitmap_registry,
                        table_name,
                        seg_id,
                        bitmap,
                    )?;
                }
                Ok(None) => {} // No bitmap file — append-only segment or not flushed yet
                Err(e) => {
                    tracing::warn!(
                        table = %table_name,
                        segment_id = %seg_id,
                        error = %e,
                        "failed to load validity bitmap into registry"
                    );
                }
            }
        }
    }

    let topic = config.topic.clone();

    let task = IngestionTask::start(
        config,
        Arc::clone(&schema),
        Arc::clone(&mutable_segment),
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        &checkpoint,
        partition,
        mutable_provider,
        transform_configs,
        upsert_config,
        &segment_dirs,
        Arc::clone(&repl_state.health_registry),
        Arc::clone(&repl_state.memory_pressure_flag),
        Arc::clone(&repl_state.mutable_segments_registry),
        Some(Arc::clone(&repl_state.pk_index_registry)),
        Arc::clone(&repl_state.bitmap_registry),
    )
    .context("failed to start ingestion task")?;

    {
        let mut registry = repl_state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?;
        registry.insert(table_name.to_owned(), Arc::clone(&mutable_segments));
    }

    repl_state.active_ingestions.insert(
        table_name.to_owned(),
        ActiveIngestion {
            task,
            mutable_segments,
            topic,
            partition,
        },
    );

    Ok(())
}
