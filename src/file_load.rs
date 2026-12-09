// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Load a CSV or Parquet file into a table as one sealed segment.
//!
//! The file is read into memory (transforms applied) and sealed by
//! [`seal_segment`], the one seal every segment goes through: one Iceberg commit,
//! with the star-tree, inverted and range indexes built at load and the bloom
//! filters written into the data file. Nothing is left for the indexer to build.

use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;

use crate::catalog::{BloomFilterColumnConfig, Catalog, SegmentMetadata};
use crate::iceberg_sink::{IcebergSink, OffsetWatermark, SegmentWriteConfig};
use crate::ingestion::flush::{SealIndexConfig, SealInput, seal_segment};
use crate::ingestion::transform::TransformConfig;
use crate::segment::read_source_batches;
use crate::star_tree::StarTreeConfig;

/// What `.load` reads from the table's configuration, owned so the catalog lock
/// is not held across the read and the seal.
struct TableIndexConfig {
    transforms: Option<Vec<TransformConfig>>,
    star_tree: Option<StarTreeConfig>,
    inverted_index_columns: Option<Vec<String>>,
    range_index_columns: Option<Vec<String>>,
    bloom_filter_columns: Option<Vec<BloomFilterColumnConfig>>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
}

/// Load `source_path` (CSV or Parquet) into `table_name` as one sealed segment,
/// creating the table from the file's schema when it does not exist. Returns the
/// number of rows loaded.
///
/// The segment id is a ULID and its commit records no Kafka offsets.
///
/// # Errors
/// The file is missing, unreadable or empty, its schema does not match the
/// table, the seal fails, or the catalog cannot be saved. A schema mismatch is
/// found before the seal, so it leaves no Iceberg commit behind.
pub async fn load_file(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    source_path: &Path,
    table_name: &str,
    sink: &IcebergSink,
) -> Result<usize> {
    if !source_path.exists() {
        bail!("File not found: {}", source_path.display());
    }

    let config = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.ensure_publication_ready()?;
        let table = cat.get_table(table_name);
        let config = TableIndexConfig {
            transforms: table.and_then(|t| t.transform_configs().map(<[_]>::to_vec)),
            star_tree: table.and_then(|t| t.star_tree_config().cloned()),
            inverted_index_columns: table
                .and_then(|t| t.inverted_index_columns().map(<[_]>::to_vec)),
            range_index_columns: table.and_then(|t| t.range_index_columns().map(<[_]>::to_vec)),
            bloom_filter_columns: table.and_then(|t| t.bloom_filter_columns().map(<[_]>::to_vec)),
            sorted_column: table.and_then(|t| t.sorted_column().map(String::from)),
            no_dictionary_columns: table.and_then(|t| t.no_dictionary_columns().map(<[_]>::to_vec)),
        };
        drop(cat);
        config
    };

    let (schema, batches) = read_source_batches(source_path, config.transforms.as_deref()).await?;

    // Checked before the seal: the Iceberg commit cannot be taken back.
    catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .validate_schema(table_name, &schema)?;

    // A new table is registered in memory first: the seal needs its native
    // generation, which the sink fences after a drop of an earlier table of the
    // same name. Nothing is saved until the seal succeeded.
    let (previous, native_uuid) = {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.ensure_publication_ready()?;
        let previous = cat.get_table(table_name).cloned();
        if previous.is_none() {
            cat.create_table(table_name, Arc::clone(&schema))?;
        }
        let uuid = cat
            .get_table(table_name)
            .map(|table| table.table_uuid().to_owned())
            .with_context(|| format!("table '{table_name}' vanished during load"))?;
        drop(cat);
        (previous, uuid)
    };

    let sealed = seal_loaded(
        sink,
        LoadedSegment {
            batches,
            table_name,
            data_dir,
            schema: Arc::clone(&schema),
            indexes: SealIndexConfig {
                star_tree: config.star_tree.as_ref(),
                inverted_index_columns: config.inverted_index_columns.as_deref(),
                range_index_columns: config.range_index_columns.as_deref(),
            },
            native_uuid: Some(&native_uuid),
            write_config: SegmentWriteConfig {
                bloom_filter_columns: config.bloom_filter_columns.as_deref(),
                sorted_column: config.sorted_column.as_deref(),
                no_dictionary_columns: config.no_dictionary_columns.as_deref(),
            },
        },
    )
    .await;
    let segment = match sealed {
        Ok(Some(segment)) => segment,
        failed => {
            if previous.is_none() {
                catalog
                    .write()
                    .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
                    .drop_table(table_name)?;
            }
            return Err(match failed {
                Err(error) => error,
                _ => anyhow::anyhow!("{} has no rows to load", source_path.display()),
            });
        }
    };
    let row_count = segment.row_count;

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        save_loaded_membership(&mut cat, table_name, previous, segment)?;
    }

    Ok(row_count)
}

/// Rows read from a file, ready to seal as one segment that has no source
/// offsets.
#[derive(Debug)]
pub struct LoadedSegment<'a> {
    /// The rows, with transforms applied.
    pub batches: Vec<RecordBatch>,
    /// The table the segment belongs to.
    pub table_name: &'a str,
    /// Where the segment directory with the sidecar indexes goes.
    pub data_dir: &'a Path,
    /// The schema of `batches`, derived columns included.
    pub schema: SchemaRef,
    /// Sidecar indexes to build.
    pub indexes: SealIndexConfig<'a>,
    /// The table's native generation, when the table already exists.
    pub native_uuid: Option<&'a str>,
    /// Parquet write tuning (bloom, sorted and no-dictionary columns).
    pub write_config: SegmentWriteConfig<'a>,
}

/// Seal `segment` through [`seal_segment`] as a segment with a ULID id and an
/// empty offset watermark. Returns `None` when there are no rows. Registers
/// nothing in the catalog.
///
/// # Errors
/// As [`seal_segment`].
pub async fn seal_loaded(
    sink: &IcebergSink,
    segment: LoadedSegment<'_>,
) -> Result<Option<SegmentMetadata>> {
    let LoadedSegment {
        batches,
        table_name,
        data_dir,
        schema,
        indexes,
        native_uuid,
        write_config,
    } = segment;
    seal_segment(
        sink,
        SealInput {
            batches,
            table_name,
            data_dir,
            schema,
            indexes,
            segment_id: ulid::Ulid::new().to_string(),
            watermark: &OffsetWatermark::new(table_name, Vec::new()),
            native_uuid,
            write_config,
        },
    )
    .await
}

fn save_loaded_membership(
    catalog: &mut Catalog,
    table_name: &str,
    previous: Option<crate::catalog::TableMetadata>,
    metadata: SegmentMetadata,
) -> Result<()> {
    catalog.add_segment(table_name, metadata)?;
    let result = catalog.save().context("failed to save catalog after load");
    if result
        .as_ref()
        .is_err_and(|error| !error.is::<crate::catalog::CatalogPublicationUncertain>())
    {
        if let Some(previous) = previous {
            catalog.insert_table_snapshot(table_name.to_owned(), previous)?;
        } else {
            catalog.drop_table(table_name)?;
        }
    }
    result
}
