use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::config::TableParquetOptions;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::Encoding;
use datafusion::parquet::file::metadata::SortingColumn;
use datafusion::parquet::file::properties::{DEFAULT_MAX_ROW_GROUP_ROW_COUNT, WriterProperties};
use datafusion::prelude::*;

fn parquet_row_group_size() -> usize {
    std::env::var("FLAREDB_ROW_GROUP_SIZE")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_ROW_GROUP_ROW_COUNT)
}

use crate::catalog::{BloomFilterColumnConfig, SegmentMetadata};
use crate::ingestion::transform::{TransformConfig, apply_transforms, compute_full_schema};
use crate::inverted_index;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::builder::StarTreeBuilder;
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

/// Build `WriterProperties` with bloom filter settings for the given columns.
///
/// Merges the bloom filter configs into the base writer properties (row group
/// size). Each configured column gets SBBF enabled with its FPP and optional
/// NDV hint.
///
/// Note on CRC checksums: the `parquet` crate's `crc` feature is enabled,
/// which provides automatic CRC32 verification on reads for any Parquet files
/// that contain page-level CRC checksums (e.g., files written by Spark,
/// Impala, or Trino). Write-side CRC generation is not yet supported by the
/// upstream parquet crate (tracked as a TODO in `CompressedPage::to_thrift_header`).
pub(crate) fn build_writer_properties(
    bloom_configs: Option<&[BloomFilterColumnConfig]>,
    sorting_columns: Option<Vec<SortingColumn>>,
    schema: &SchemaRef,
    sorted_column: Option<&str>,
    no_dictionary_columns: Option<&[String]>,
) -> WriterProperties {
    let mut builder = WriterProperties::builder()
        .set_max_row_group_row_count(Some(parquet_row_group_size()))
        .set_data_page_row_count_limit(2_000)
        .set_data_page_size_limit(64 * 1024);

    if let Some(configs) = bloom_configs {
        for config in configs {
            let col_path =
                datafusion::parquet::schema::types::ColumnPath::from(config.column.as_str());
            builder = builder
                .set_column_bloom_filter_enabled(col_path.clone(), true)
                .set_column_bloom_filter_fpp(col_path.clone(), config.fpp);
            if let Some(ndv) = config.ndv {
                builder = builder.set_column_bloom_filter_ndv(col_path, ndv);
            }
        }
    }

    if let Some(sorting) = sorting_columns {
        builder = builder.set_sorting_columns(Some(sorting));
    }

    // --- Per-column encoding overrides ---
    //
    // Sorted columns benefit from delta encodings that exploit ordering:
    //   - Integer/timestamp → DELTA_BINARY_PACKED (varint deltas)
    //   - String → DELTA_BYTE_ARRAY (prefix compression for sorted strings)
    //
    // No-dictionary columns (high cardinality) benefit from delta encodings
    // that avoid the dictionary overhead:
    //   - String → DELTA_LENGTH_BYTE_ARRAY (length-prefixed, no dictionary)
    //   - Integer → DELTA_BINARY_PACKED

    if let Some(col_name) = sorted_column
        && let Ok(field) = schema.field_with_name(col_name)
    {
        let col_path = datafusion::parquet::schema::types::ColumnPath::from(col_name);
        let encoding = match field.data_type() {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Timestamp(_, _) => Some(Encoding::DELTA_BINARY_PACKED),
            DataType::Utf8 | DataType::LargeUtf8 => Some(Encoding::DELTA_BYTE_ARRAY),
            _ => None,
        };
        if let Some(enc) = encoding {
            builder = builder
                .set_column_encoding(col_path.clone(), enc)
                .set_column_dictionary_enabled(col_path, false);
        }
    }

    if let Some(columns) = no_dictionary_columns {
        for col_name in columns {
            // Skip if this column is already handled as the sorted column.
            if sorted_column == Some(col_name.as_str()) {
                continue;
            }
            if let Ok(field) = schema.field_with_name(col_name) {
                let col_path =
                    datafusion::parquet::schema::types::ColumnPath::from(col_name.as_str());
                let encoding = match field.data_type() {
                    DataType::Utf8 | DataType::LargeUtf8 => Some(Encoding::DELTA_LENGTH_BYTE_ARRAY),
                    DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Timestamp(_, _) => Some(Encoding::DELTA_BINARY_PACKED),
                    _ => None,
                };
                if let Some(enc) = encoding {
                    builder = builder
                        .set_column_encoding(col_path.clone(), enc)
                        .set_column_dictionary_enabled(col_path, false);
                }
            }
        }
    }

    builder.build()
}

/// Resolve `SortingColumn` metadata from the Arrow schema and the table's
/// `sorted_column` config.
///
/// Returns `None` when no sorted column is configured or the column name is
/// not present in the schema (e.g., a schema mismatch that should surface
/// elsewhere).
pub(crate) fn resolve_sorting_columns(
    schema: &SchemaRef,
    sorted_column: Option<&str>,
) -> Option<Vec<SortingColumn>> {
    let col_name = sorted_column?;
    let col_idx = schema.index_of(col_name).ok()?;
    Some(vec![SortingColumn {
        column_idx: i32::try_from(col_idx).ok()?,
        descending: false,
        // ASC NULLS LAST (FLA-126): match SQL's `ORDER BY col ASC` default
        // (NULLS LAST) and the read-side `output_ordering` the cold scan
        // declares, so the optimizer can satisfy the ORDER BY directly from the
        // scan without a blocking SortExec. NB: `nulls_first` only changes the
        // physical row order when the sort column is NULLABLE — for a
        // non-nullable sort column (e.g. `event_time`) it is a no-op and old
        // NULLS-FIRST segments remain byte-compatible. If the sort column CAN be
        // null, pre-FLA-126 (NULLS FIRST) and post-FLA-126 (NULLS LAST) segments
        // disagree on null placement and would need a compaction/rewrite
        // follow-up before the read-side ordering is sound across the mix.
        nulls_first: false,
    }])
}

/// Write a slice of `RecordBatch`es to a Parquet file with the configured
/// row group size and optional bloom filter settings.
fn write_batches_to_parquet(
    parquet_path: &Path,
    schema: &SchemaRef,
    batches: &[datafusion::arrow::array::RecordBatch],
    bloom_filter_columns: Option<&[BloomFilterColumnConfig]>,
    sorted_column: Option<&str>,
    no_dictionary_columns: Option<&[String]>,
) -> Result<()> {
    let file = std::fs::File::create(parquet_path)
        .with_context(|| format!("failed to create Parquet file: {}", parquet_path.display()))?;
    let sorting = resolve_sorting_columns(schema, sorted_column);
    let props = build_writer_properties(
        bloom_filter_columns,
        sorting,
        schema,
        sorted_column,
        no_dictionary_columns,
    );
    let mut writer = ArrowWriter::try_new(file, Arc::clone(schema), Some(props))
        .context("failed to create ArrowWriter")?;

    for batch in batches {
        writer
            .write(batch)
            .context("failed to write batch to Parquet")?;
    }

    writer.close().context("failed to close ArrowWriter")?;
    Ok(())
}

/// Read a source file (CSV or Parquet) into a `DataFrame`.
async fn read_source_file(source_path: &Path) -> Result<DataFrame> {
    let ext = source_path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");

    let ctx = SessionContext::new();
    match ext {
        "csv" => ctx
            .read_csv(
                source_path
                    .to_str()
                    .context("source path is not valid UTF-8")?,
                CsvReadOptions::new(),
            )
            .await
            .with_context(|| format!("failed to read CSV file: {}", source_path.display())),
        "parquet" => ctx
            .read_parquet(
                source_path
                    .to_str()
                    .context("source path is not valid UTF-8")?,
                ParquetReadOptions::default(),
            )
            .await
            .with_context(|| format!("failed to read Parquet file: {}", source_path.display())),
        _ => {
            bail!("Unsupported file type: .{ext} (use .csv or .parquet)");
        }
    }
}

/// Write a new segment from a source file (CSV or Parquet) into the data directory.
///
/// Creates `{data_dir}/tables/{table_name}/{segment_id}/data.parquet` and returns
/// the inferred Arrow schema together with the segment's metadata.
///
/// If `transforms` is provided, derived columns are computed and appended to
/// each batch before writing to Parquet. The returned schema includes the
/// derived columns.
///
/// When `object_store_config` is `Some`, after writing and indexing locally the
/// Parquet file is uploaded to S3 and the local copy is removed. The returned
/// `SegmentMetadata` will have `parquet_location` set to the S3 URL. All index
/// files remain on local disk. If the upload fails, an error is returned — no
/// fallback to keeping the local file.
#[allow(clippy::too_many_lines)]
#[expect(
    clippy::too_many_arguments,
    reason = "write_segment needs all these parameters; a config struct would add indirection for no benefit"
)]
pub async fn write_segment(
    source_path: &Path,
    table_name: &str,
    data_dir: &Path,
    transforms: Option<&[TransformConfig]>,
    inverted_index_columns: Option<&[String]>,
    bloom_filter_columns: Option<&[BloomFilterColumnConfig]>,
    sorted_column: Option<&str>,
    no_dictionary_columns: Option<&[String]>,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
) -> Result<(SchemaRef, SegmentMetadata)> {
    let df = read_source_file(source_path).await?;

    // Capture the base Arrow schema before consuming the DataFrame.
    let base_schema: SchemaRef = Arc::clone(df.schema().inner());

    // Generate a ULID segment ID.
    let segment_id = ulid::Ulid::new().to_string();

    // Create the segment directory.
    let segment_dir = data_dir.join("tables").join(table_name).join(&segment_id);
    std::fs::create_dir_all(&segment_dir).with_context(|| {
        format!(
            "failed to create segment directory: {}",
            segment_dir.display()
        )
    })?;

    let parquet_path = segment_dir.join("data.parquet");

    // When transforms are configured, we need to collect, transform, and write
    // manually (DataFrame::write_parquet consumes the DataFrame without letting
    // us modify batches in between).
    //
    // When inverted index columns are configured without transforms, we also
    // need to collect batches so we can build the index from them.
    let needs_collect = transforms.is_some_and(|t| !t.is_empty())
        || inverted_index_columns.is_some_and(|c| !c.is_empty())
        || bloom_filter_columns.is_some_and(|c| !c.is_empty())
        || no_dictionary_columns.is_some_and(|c| !c.is_empty());

    let (schema, row_count, collected_batches) =
        if let Some(transforms) = transforms.filter(|t| !t.is_empty()) {
            let full_schema = Arc::new(compute_full_schema(&base_schema, transforms));

            let batches = df
                .collect()
                .await
                .context("failed to collect DataFrame for transform")?;

            let transformed_batches: Vec<_> = batches
                .iter()
                .map(|b| apply_transforms(b, transforms))
                .collect::<Result<_>>()
                .context("failed to apply transforms during segment write")?;

            let total_rows: usize = transformed_batches
                .iter()
                .map(datafusion::arrow::array::RecordBatch::num_rows)
                .sum();

            write_batches_to_parquet(
                &parquet_path,
                &full_schema,
                &transformed_batches,
                bloom_filter_columns,
                sorted_column,
                no_dictionary_columns,
            )?;

            (full_schema, total_rows, Some(transformed_batches))
        } else if needs_collect {
            // No transforms but we need batches for the inverted index.
            let batches = df
                .collect()
                .await
                .context("failed to collect DataFrame for inverted index")?;

            let total_rows: usize = batches
                .iter()
                .map(datafusion::arrow::array::RecordBatch::num_rows)
                .sum();

            write_batches_to_parquet(
                &parquet_path,
                &base_schema,
                &batches,
                bloom_filter_columns,
                sorted_column,
                no_dictionary_columns,
            )?;

            (base_schema, total_rows, Some(batches))
        } else {
            // No transforms, no inverted index — use the original DataFrame write path.
            let row_count = df
                .clone()
                .count()
                .await
                .context("failed to count rows in source file")?;

            let mut parquet_opts = TableParquetOptions::default();
            parquet_opts.global.max_row_group_size = parquet_row_group_size();
            parquet_opts.global.data_page_row_count_limit = 2_000;
            parquet_opts.global.data_pagesize_limit = 64 * 1024;

            df.write_parquet(
                parquet_path
                    .to_str()
                    .context("segment path is not valid UTF-8")?,
                DataFrameWriteOptions::new().with_single_file_output(true),
                Some(parquet_opts),
            )
            .await
            .with_context(|| {
                format!(
                    "failed to write Parquet segment: {}",
                    parquet_path.display()
                )
            })?;

            (base_schema, row_count, None)
        };

    // Build inverted index if columns are configured and we have batches.
    if let (Some(inv_columns), Some(batches)) = (
        inverted_index_columns.filter(|c| !c.is_empty()),
        &collected_batches,
    ) {
        inverted_index::build_and_write(&segment_dir, batches, inv_columns)
            .context("failed to build inverted index during segment write")?;
    }

    // Read back the file size from the written Parquet file.
    let size_bytes = std::fs::metadata(&parquet_path)
        .with_context(|| {
            format!(
                "failed to read metadata for Parquet file: {}",
                parquet_path.display()
            )
        })?
        .len();

    let mut metadata = SegmentMetadata {
        id: segment_id,
        row_count,
        size_bytes,
        created_at: Utc::now(),
        index_config_hash: None,
        index_size_bytes: None,
        indexed_at: None,
        invalid_row_count: None,
        inverted_index_hash: None,
        bloom_filter_hash: None,
        range_index_hash: None,
        parquet_location: None,
    };

    // When S3 is configured, upload the Parquet file and remove the local copy.
    // All index files remain on disk. No fallback: if the upload fails we
    // return an error and the segment is not registered in the catalog.
    if let Some(config) = object_store_config {
        let store = crate::object_storage::build_object_store(config)?;
        let key = config.segment_key(table_name, &metadata.id);
        let s3_url = config.segment_url(table_name, &metadata.id);
        crate::object_storage::upload_to_object_store(&store, &parquet_path, &key)
            .await
            .with_context(|| {
                format!(
                    "failed to upload segment '{}' to S3 (key: {key})",
                    metadata.id
                )
            })?;
        std::fs::remove_file(&parquet_path).with_context(|| {
            format!(
                "uploaded segment '{}' to S3 but failed to remove local copy: {}",
                metadata.id,
                parquet_path.display()
            )
        })?;
        metadata.parquet_location = Some(s3_url);
        tracing::info!(
            segment_id = %metadata.id,
            key = %key,
            size_bytes = metadata.size_bytes,
            "segment Parquet uploaded to S3, local copy removed"
        );
    }

    Ok((schema, metadata))
}

/// Build (or rebuild) a star-tree index for an existing segment.
///
/// Reads the segment's `data.parquet`, builds a star-tree index using the
/// provided config, and writes `startree.idx` next to the Parquet file.
/// Returns the index file size in bytes (0 if the segment was empty).
///
/// The write is atomic: data is first written to `startree.idx.tmp`, then
/// renamed to `startree.idx`. This prevents corrupt index files if the
/// process crashes mid-write.
///
/// `segment_dir` must point to a directory containing `data.parquet`.
pub async fn build_star_tree_for_segment(
    segment_dir: &Path,
    config: &StarTreeConfig,
    transforms: Option<&[TransformConfig]>,
) -> Result<u64> {
    let parquet_path = segment_dir.join("data.parquet");
    if !parquet_path.exists() {
        bail!(
            "data.parquet not found in segment directory: {}",
            segment_dir.display()
        );
    }

    // Read the Parquet data into RecordBatches.
    let ctx = SessionContext::new();
    let df = ctx
        .read_parquet(
            parquet_path
                .to_str()
                .context("segment path is not valid UTF-8")?,
            ParquetReadOptions::default(),
        )
        .await
        .with_context(|| {
            format!(
                "failed to read Parquet file for star-tree build: {}",
                parquet_path.display()
            )
        })?;

    let raw_batches = df.collect().await.with_context(|| {
        format!(
            "failed to collect batches for star-tree build: {}",
            parquet_path.display()
        )
    })?;

    build_star_tree_from_batches(segment_dir, raw_batches, config, transforms)
}

/// Build and persist a star-tree index from in-memory record batches.
///
/// Same as [`build_star_tree_for_segment`] but takes pre-read batches instead of
/// reading `segment_dir/data.parquet`. The background indexer uses this for
/// S3-backed segments, whose Parquet is streamed from object storage into
/// memory rather than copied to local disk.
pub fn build_star_tree_from_batches(
    segment_dir: &Path,
    raw_batches: Vec<datafusion::arrow::array::RecordBatch>,
    config: &StarTreeConfig,
    transforms: Option<&[TransformConfig]>,
) -> Result<u64> {
    if raw_batches.is_empty() {
        // Empty segment — nothing to index.
        return Ok(0);
    }

    // Apply transforms if provided, so that derived columns (e.g. event_date)
    // are available as star-tree dimensions even when the Parquet file was
    // written before transforms were configured.
    //
    // Skip transforms whose derived column already exists in the Parquet —
    // segments flushed after transforms were configured already have those
    // columns baked in. Re-deriving them would produce duplicate columns.
    let batches = if let Some(transforms) = transforms.filter(|t| !t.is_empty()) {
        let existing_schema = raw_batches[0].schema();
        let missing: Vec<TransformConfig> = transforms
            .iter()
            .filter(|tc| existing_schema.index_of(&tc.derived_column).is_err())
            .cloned()
            .collect();
        if missing.is_empty() {
            raw_batches
        } else {
            raw_batches
                .iter()
                .map(|b| apply_transforms(b, &missing))
                .collect::<Result<Vec<_>>>()
                .context("failed to apply transforms during star-tree build")?
        }
    } else {
        raw_batches
    };

    // Build the star-tree index.
    let index = StarTreeBuilder::build(&batches, config).with_context(|| {
        format!(
            "failed to build star-tree index for segment: {}",
            segment_dir.display()
        )
    })?;

    // Write atomically: write to a temporary file, then rename to the final path.
    let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);
    let tmp_path = segment_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));

    index
        .write_to(&tmp_path)
        .with_context(|| format!("failed to write star-tree index: {}", tmp_path.display()))?;

    std::fs::File::open(&tmp_path)
        .and_then(|f| f.sync_all())
        .context("failed to fsync star-tree index temp file")?;

    std::fs::rename(&tmp_path, &idx_path).with_context(|| {
        format!(
            "failed to rename temporary index {} → {}",
            tmp_path.display(),
            idx_path.display()
        )
    })?;

    let size_bytes = std::fs::metadata(&idx_path)
        .with_context(|| {
            format!(
                "failed to read metadata for star-tree index: {}",
                idx_path.display()
            )
        })?
        .len();

    Ok(size_bytes)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::parquet::file::reader::FileReader;
    use tempfile::TempDir;

    #[tokio::test]
    async fn write_segment_from_csv() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let source = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/sample.csv");
        assert!(source.exists(), "data/sample.csv must exist for this test");

        let (schema, metadata) = write_segment(
            &source, "cities", data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");

        // Verify the Parquet file was created.
        let parquet_path = data_dir
            .join("tables")
            .join("cities")
            .join(&metadata.id)
            .join("data.parquet");
        assert!(
            parquet_path.exists(),
            "data.parquet should exist at {}",
            parquet_path.display()
        );

        // Verify row count matches sample.csv (15 city records).
        assert_eq!(
            metadata.row_count, 15,
            "row count should match sample.csv (15 rows)"
        );

        // Verify file size is non-zero.
        assert!(
            metadata.size_bytes > 0,
            "Parquet file size should be greater than zero"
        );

        // Verify the segment ID is a valid ULID (26 characters, alphanumeric).
        assert_eq!(
            metadata.id.len(),
            26,
            "ULID segment ID should be 26 characters"
        );

        // Verify schema has the expected columns from sample.csv.
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec!["city", "country", "population", "area_km2", "founded_year"],
            "schema should match CSV columns"
        );

        // Verify we can read back the Parquet file with correct row count.
        let ctx = SessionContext::new();
        let verify_df = ctx
            .read_parquet(
                parquet_path.to_str().expect("path should be valid UTF-8"),
                ParquetReadOptions::default(),
            )
            .await
            .expect("should read back Parquet file");
        let verify_count = verify_df.count().await.expect("should count rows");
        assert_eq!(verify_count, 15, "re-read Parquet should contain 15 rows");
    }

    #[tokio::test]
    async fn build_star_tree_for_segment_creates_index() {
        use crate::star_tree::config::{AggregationFunction, MetricAggregation};

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = csv_dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\nNYC,US,8000000\nLA,US,4000000\nBerlin,DE,3700000\n",
        )
        .expect("write CSV");

        let (_schema, metadata) = write_segment(
            &csv_path, "cities", data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&metadata.id);

        // Before: no star-tree index.
        assert!(
            !segment_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
            "startree.idx should not exist before build"
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let index_size = build_star_tree_for_segment(&segment_dir, &config, None)
            .await
            .expect("build_star_tree_for_segment should succeed");

        // After: star-tree index exists and is non-empty.
        let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);
        assert!(idx_path.exists(), "startree.idx should exist after build");
        assert!(index_size > 0, "returned index size should be non-zero");
        assert_eq!(
            std::fs::metadata(&idx_path).unwrap().len(),
            index_size,
            "returned size should match actual file size on disk"
        );
    }

    #[tokio::test]
    async fn build_star_tree_atomic_write_no_tmp_file_remains() {
        use crate::star_tree::config::{AggregationFunction, MetricAggregation};

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = csv_dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\nNYC,US,8000000\nLA,US,4000000\nBerlin,DE,3700000\n",
        )
        .expect("write CSV");

        let (_schema, metadata) = write_segment(
            &csv_path, "cities", data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&metadata.id);

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let index_size = build_star_tree_for_segment(&segment_dir, &config, None)
            .await
            .expect("build_star_tree_for_segment should succeed");

        // The temporary file must not remain after a successful build.
        let tmp_path = segment_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));
        assert!(
            !tmp_path.exists(),
            "startree.idx.tmp should not remain after successful build"
        );

        // The final index file must exist.
        let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);
        assert!(idx_path.exists(), "startree.idx should exist after build");

        // The returned size must match the actual file size on disk.
        let actual_size = std::fs::metadata(&idx_path)
            .expect("should read index metadata")
            .len();
        assert_eq!(
            index_size, actual_size,
            "returned size ({index_size}) should match actual file size ({actual_size})"
        );

        // Sanity: size must be non-zero for a non-empty segment.
        assert!(index_size > 0, "index size should be non-zero");
    }

    #[tokio::test]
    async fn build_star_tree_fails_for_missing_parquet() {
        use crate::star_tree::config::{AggregationFunction, MetricAggregation};

        let tmp = TempDir::new().expect("should create temp dir");
        let fake_dir = tmp.path().join("no_such_segment");
        std::fs::create_dir_all(&fake_dir).expect("create dir");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let result = build_star_tree_for_segment(&fake_dir, &config, None).await;
        assert!(result.is_err(), "should fail when data.parquet is missing");
    }

    #[tokio::test]
    async fn write_segment_with_bloom_filter_produces_bloom_metadata() {
        use crate::catalog::BloomFilterColumnConfig;

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = csv_dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\nNYC,US,8000000\nLA,US,4000000\nBerlin,DE,3700000\n",
        )
        .expect("write CSV");

        let bloom_configs = vec![
            BloomFilterColumnConfig {
                column: "city".to_owned(),
                fpp: 0.01,
                ndv: None,
            },
            BloomFilterColumnConfig {
                column: "country".to_owned(),
                fpp: 0.05,
                ndv: Some(200),
            },
        ];

        let (_schema, metadata) = write_segment(
            &csv_path,
            "cities",
            data_dir,
            None,
            None,
            Some(&bloom_configs),
            None,
            None,
            None,
        )
        .await
        .expect("write_segment with bloom filters should succeed");

        // Verify the Parquet file exists and has bloom filter metadata.
        let parquet_path = data_dir
            .join("tables")
            .join("cities")
            .join(&metadata.id)
            .join("data.parquet");
        assert!(parquet_path.exists(), "data.parquet should exist");

        // Open the Parquet file and check bloom filter offsets in row group
        // metadata.
        let file =
            std::fs::File::open(&parquet_path).expect("should open Parquet file for inspection");
        let reader = datafusion::parquet::file::reader::SerializedFileReader::new(file)
            .expect("should create Parquet reader");
        let file_metadata = reader.metadata().file_metadata();
        assert!(
            file_metadata.num_rows() > 0,
            "Parquet file should have rows"
        );

        let row_group = reader.metadata().row_group(0);

        // Find the bloom filter offsets for the configured columns. Parquet
        // stores them as optional i64 in column chunk metadata.
        let mut found_city_bloom = false;
        let mut found_country_bloom = false;

        for col_idx in 0..row_group.num_columns() {
            let col_meta = row_group.column(col_idx);
            let col_name = col_meta.column_descr().name();
            if col_name == "city" && col_meta.bloom_filter_offset().is_some() {
                found_city_bloom = true;
            }
            if col_name == "country" && col_meta.bloom_filter_offset().is_some() {
                found_country_bloom = true;
            }
        }

        assert!(
            found_city_bloom,
            "bloom filter offset should exist for 'city' column"
        );
        assert!(
            found_country_bloom,
            "bloom filter offset should exist for 'country' column"
        );

        // Verify that non-configured columns do NOT have bloom filters.
        for col_idx in 0..row_group.num_columns() {
            let col_meta = row_group.column(col_idx);
            let col_name = col_meta.column_descr().name();
            if col_name == "population" {
                assert!(
                    col_meta.bloom_filter_offset().is_none(),
                    "population column should NOT have a bloom filter"
                );
            }
        }
    }

    #[tokio::test]
    async fn bloom_filter_pruning_verified_via_metrics() {
        use crate::catalog::BloomFilterColumnConfig;
        use datafusion::physical_plan::metrics::MetricValue;
        use datafusion::physical_plan::{ExecutionPlan, collect};

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        // Create a CSV with a high-cardinality `id` column (100 unique values)
        // so the bloom filter has meaningful content to test against.
        let mut csv_content = String::from("id,value\n");
        for i in 1..=100 {
            csv_content.push_str(&format!("id_{i:03},{i}\n"));
        }
        let csv_path = csv_dir.join("bloom_pruning.csv");
        std::fs::write(&csv_path, &csv_content).expect("write CSV");

        let bloom_configs = vec![BloomFilterColumnConfig {
            column: "id".to_owned(),
            fpp: 0.01,
            ndv: Some(100),
        }];

        let (_schema, metadata) = write_segment(
            &csv_path,
            "bloom_test",
            data_dir,
            None,
            None,
            Some(&bloom_configs),
            None,
            None,
            None,
        )
        .await
        .expect("write_segment with bloom filters should succeed");

        let parquet_path = data_dir
            .join("tables")
            .join("bloom_test")
            .join(&metadata.id)
            .join("data.parquet");
        assert!(parquet_path.exists(), "data.parquet should exist");

        // Register the Parquet file in DataFusion and query for a value that
        // does NOT exist.  The bloom filter should prune the row group.
        let ctx = SessionContext::new();
        ctx.register_parquet(
            "segment",
            parquet_path.to_str().expect("path should be valid UTF-8"),
            ParquetReadOptions::default(),
        )
        .await
        .expect("should register Parquet file");

        // Query for a value that falls within the column's min/max range
        // (so statistics-based pruning does NOT eliminate the row group) but
        // is not actually present in the data.  The bloom filter should prune
        // it.  Data range: id_001..id_100.  "id_050_absent" is lexicographically
        // between id_001 and id_100 but absent from the dataset.
        let df = ctx
            .sql("SELECT * FROM segment WHERE id = 'id_050_absent'")
            .await
            .expect("SQL query should parse");

        // Build the physical plan, then execute while retaining the plan Arc
        // so we can inspect its metrics after execution completes.
        let task_ctx = Arc::new(df.task_ctx());
        let plan = df
            .create_physical_plan()
            .await
            .expect("should create physical plan");

        let results = collect(Arc::clone(&plan), task_ctx)
            .await
            .expect("query execution should succeed");

        // The non-existent value must return zero rows.
        let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows, 0,
            "query for non-existent id should return 0 rows"
        );

        fn find_bloom_pruned(plan: &dyn ExecutionPlan) -> Option<usize> {
            if let Some(metrics) = plan.metrics() {
                if let Some(value) = metrics.sum_by_name("row_groups_pruned_bloom_filter") {
                    let pruned = match value {
                        MetricValue::PruningMetrics {
                            pruning_metrics, ..
                        } => pruning_metrics.pruned(),
                        _ => value.as_usize(),
                    };
                    if pruned > 0 {
                        return Some(pruned);
                    }
                }
            }
            for child in plan.children() {
                if let Some(pruned) = find_bloom_pruned(child.as_ref()) {
                    return Some(pruned);
                }
            }
            None
        }

        let bloom_pruned = find_bloom_pruned(plan.as_ref())
            .expect("should find row_groups_pruned_bloom_filter metric in execution plan");
        assert!(
            bloom_pruned > 0,
            "at least one row group should be pruned by bloom filter, got {bloom_pruned}"
        );
    }

    #[tokio::test]
    async fn write_segment_without_bloom_filter_has_no_bloom_metadata() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = csv_dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\nNYC,US,8000000\nLA,US,4000000\nBerlin,DE,3700000\n",
        )
        .expect("write CSV");

        let (_schema, metadata) = write_segment(
            &csv_path, "cities", data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");

        let parquet_path = data_dir
            .join("tables")
            .join("cities")
            .join(&metadata.id)
            .join("data.parquet");

        let file =
            std::fs::File::open(&parquet_path).expect("should open Parquet file for inspection");
        let reader = datafusion::parquet::file::reader::SerializedFileReader::new(file)
            .expect("should create Parquet reader");
        let row_group = reader.metadata().row_group(0);

        // No columns should have bloom filter offsets.
        for col_idx in 0..row_group.num_columns() {
            let col_meta = row_group.column(col_idx);
            assert!(
                col_meta.bloom_filter_offset().is_none(),
                "column '{}' should NOT have a bloom filter when unconfigured",
                col_meta.column_descr().name()
            );
        }
    }

    /// Serialize a thrift struct to bytes using the compact protocol.
    #[allow(deprecated)]
    fn serialize_thrift<T: parquet::thrift::TSerializable>(value: &T) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut protocol = parquet::thrift::TCompactOutputProtocol::new(&mut buf);
        value
            .write_to_out_protocol(&mut protocol)
            .expect("thrift serialization should succeed");
        buf
    }

    /// Build the thrift `FileMetaData` footer for a single INT32 column.
    #[allow(deprecated)]
    fn build_int32_footer(
        num_values: usize,
        data_page_offset: i64,
        column_total_size: i64,
    ) -> parquet::format::FileMetaData {
        use parquet::format::{
            self, ColumnChunk, ColumnMetaData, CompressionCodec, Encoding, FieldRepetitionType,
            FileMetaData, RowGroup, SchemaElement, Type,
        };

        let num_values_i64 = i64::try_from(num_values).expect("num values fits in i64");

        let schema = vec![
            SchemaElement::new(
                None::<Type>,
                None::<i32>,
                None::<FieldRepetitionType>,
                "schema".to_owned(),
                1_i32,
                None::<format::ConvertedType>,
                None::<i32>,
                None::<i32>,
                None::<i32>,
                None::<format::LogicalType>,
            ),
            SchemaElement::new(
                Type::INT32,
                None::<i32>,
                FieldRepetitionType::REQUIRED,
                "value".to_owned(),
                None::<i32>,
                None::<format::ConvertedType>,
                None::<i32>,
                None::<i32>,
                None::<i32>,
                None::<format::LogicalType>,
            ),
        ];

        let col_metadata = ColumnMetaData::new(
            Type::INT32,
            vec![Encoding::PLAIN],
            vec!["value".to_owned()],
            CompressionCodec::UNCOMPRESSED,
            num_values_i64,
            column_total_size,
            column_total_size,
            None::<Vec<format::KeyValue>>,
            data_page_offset,
            None::<i64>,
            None::<i64>,
            None::<format::Statistics>,
            None::<Vec<format::PageEncodingStats>>,
            None::<i64>,
            None::<i32>,
            None::<format::SizeStatistics>,
            None::<format::GeospatialStatistics>,
        );

        let column_chunk = ColumnChunk::new(
            None::<String>,
            0_i64,
            col_metadata,
            None::<i64>,
            None::<i32>,
            None::<i64>,
            None::<i32>,
            None::<format::ColumnCryptoMetaData>,
            None::<Vec<u8>>,
        );

        let row_group = RowGroup::new(
            vec![column_chunk],
            column_total_size,
            num_values_i64,
            None::<Vec<format::SortingColumn>>,
            data_page_offset,
            column_total_size,
            None::<i16>,
        );

        FileMetaData::new(
            1,
            schema,
            num_values_i64,
            vec![row_group],
            None::<Vec<format::KeyValue>>,
            "rust-olap test".to_owned(),
            None::<Vec<format::ColumnOrder>>,
            None::<format::EncryptionAlgorithm>,
            None::<Vec<u8>>,
        )
    }

    /// Build a minimal valid Parquet file from scratch with CRC32 checksums
    /// in every page header.
    ///
    /// The file contains a single column of INT32 PLAIN-encoded values with
    /// no compression, no dictionary, and no repetition/definition levels.
    #[allow(deprecated)]
    fn build_parquet_with_crc(values: &[i32]) -> Vec<u8> {
        use parquet::format::{self, DataPageHeader, Encoding, PageHeader, PageType};

        let page_data: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        let page_size = i32::try_from(page_data.len()).expect("page data fits in i32");
        let crc = crc32fast::hash(&page_data);

        let page_header = PageHeader::new(
            PageType::DATA_PAGE,
            page_size,
            page_size,
            crc.cast_signed(),
            DataPageHeader::new(
                i32::try_from(values.len()).expect("value count fits in i32"),
                Encoding::PLAIN,
                Encoding::PLAIN,
                Encoding::PLAIN,
                None::<format::Statistics>,
            ),
            None::<format::IndexPageHeader>,
            None::<format::DictionaryPageHeader>,
            None::<format::DataPageHeaderV2>,
        );

        let header_bytes = serialize_thrift(&page_header);

        let magic = b"PAR1";
        let data_page_offset = i64::try_from(magic.len()).expect("offset fits in i64");
        let column_total_size =
            i64::try_from(header_bytes.len() + page_data.len()).expect("total size fits in i64");

        let footer = build_int32_footer(values.len(), data_page_offset, column_total_size);
        let footer_bytes = serialize_thrift(&footer);
        let footer_len = u32::try_from(footer_bytes.len()).expect("footer length fits in u32");

        let mut file_bytes = Vec::new();
        file_bytes.extend_from_slice(magic);
        file_bytes.extend_from_slice(&header_bytes);
        file_bytes.extend_from_slice(&page_data);
        file_bytes.extend_from_slice(&footer_bytes);
        file_bytes.extend_from_slice(&footer_len.to_le_bytes());
        file_bytes.extend_from_slice(magic);
        file_bytes
    }

    #[test]
    fn parquet_checksum_detects_corruption() {
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};

        let values: Vec<i32> = (1..=10).collect();
        let mut file_bytes = build_parquet_with_crc(&values);

        // Sanity: the uncorrupted file should read successfully.
        let reader = SerializedFileReader::new(bytes::Bytes::from(file_bytes.clone()))
            .expect("should create reader for uncorrupted file");
        assert_eq!(
            reader.metadata().file_metadata().num_rows(),
            10,
            "uncorrupted file should report 10 rows"
        );

        // Corrupt a byte in the page data section. The page data starts after
        // the PAR1 magic (4 bytes) + serialized page header. Find the page
        // header size by subtracting the known page data size (10 * 4 = 40
        // bytes) and footer from the total.
        let page_data_size = values.len() * 4;
        let magic_len = 4;

        // The page data starts at: magic + header_size. We know magic = 4 and
        // the footer is at the end. We can calculate header size by looking at
        // the data_page_offset metadata which points to the start of the page
        // header (offset 4 = right after magic). The page data follows the
        // header immediately.
        //
        // To find where the page data starts: read the footer_len (last 8 bytes
        // before final PAR1), then the footer, then subtract.
        let total_len = file_bytes.len();
        let footer_len_bytes = &file_bytes[total_len - 8..total_len - 4];
        let footer_len = u32::from_le_bytes(footer_len_bytes.try_into().expect("4 bytes")) as usize;
        let page_data_end = total_len - 8 - footer_len; // end of page data
        let page_data_start = page_data_end - page_data_size;

        assert!(
            page_data_start > magic_len,
            "page data should start after magic + header, got offset {page_data_start}"
        );

        // Flip a byte in the middle of the page data.
        let corrupt_offset = page_data_start + page_data_size / 2;
        file_bytes[corrupt_offset] ^= 0xFF;

        // Try to read the corrupted file. The CRC verification in decode_page
        // should catch the mismatch when iterating over pages.
        let corrupted_reader = SerializedFileReader::new(bytes::Bytes::from(file_bytes))
            .expect("should create reader (corruption is in page data, not footer)");

        let row_group_reader = corrupted_reader
            .get_row_group(0)
            .expect("should get row group reader");

        let mut page_reader = row_group_reader
            .get_column_page_reader(0)
            .expect("should get column page reader");

        // Reading the page should trigger CRC verification and fail.
        let page_result = page_reader.get_next_page();
        assert!(
            page_result.is_err(),
            "reading a corrupted page with CRC checksum should return an error, \
             but got: {page_result:?}"
        );

        let err_msg = format!("{}", page_result.unwrap_err());
        assert!(
            err_msg.contains("CRC") || err_msg.contains("crc") || err_msg.contains("checksum"),
            "error message should mention CRC/checksum, got: {err_msg}"
        );
    }

    #[test]
    fn parquet_checksum_valid_file_reads_successfully() {
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};

        let values: Vec<i32> = (1..=10).collect();
        let file_bytes = build_parquet_with_crc(&values);

        // Open the file and read it end-to-end.
        let reader = SerializedFileReader::new(bytes::Bytes::from(file_bytes))
            .expect("should create reader for valid CRC file");

        assert_eq!(
            reader.metadata().file_metadata().num_rows(),
            10,
            "file should report 10 rows"
        );

        // Iterate through all pages to ensure CRC verification passes.
        let row_group_reader = reader
            .get_row_group(0)
            .expect("should get row group reader");

        let mut page_reader = row_group_reader
            .get_column_page_reader(0)
            .expect("should get column page reader");

        // Read all pages — CRC verification happens automatically in
        // decode_page when the crc feature is enabled.
        let mut page_count = 0;
        while let Some(_page) = page_reader
            .get_next_page()
            .expect("reading a valid page with correct CRC should succeed")
        {
            page_count += 1;
        }
        assert!(
            page_count > 0,
            "should have read at least one page from the file"
        );

        // Also verify data correctness via the Arrow reader path.
        let file_bytes_again = build_parquet_with_crc(&values);
        let arrow_reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            bytes::Bytes::from(file_bytes_again),
        )
        .expect("should build Arrow reader")
        .build()
        .expect("should create record batch reader");

        let batches: Vec<_> = arrow_reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .expect("reading valid CRC file via Arrow should succeed");

        let total_rows: usize = batches
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum();
        assert_eq!(total_rows, 10, "Arrow reader should return all 10 rows");

        // Verify actual values are correct.
        let batch = &batches[0];
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .expect("column should be Int32Array");

        let read_values: Vec<i32> = (0..col.len()).map(|i| col.value(i)).collect();
        assert_eq!(
            read_values, values,
            "values read back should match values written"
        );
    }

    #[test]
    fn write_batches_with_sorted_column_sets_sorting_metadata() {
        use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::file::reader::SerializedFileReader;
        use std::fs::File;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, false),
        ]));

        let batch = datafusion::arrow::array::RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
            ],
        )
        .expect("failed to create test RecordBatch");

        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let parquet_path = tmp.path().join("data.parquet");

        write_batches_to_parquet(&parquet_path, &schema, &[batch], None, Some("id"), None)
            .expect("write_batches_to_parquet should succeed");

        // Read back the Parquet file metadata and verify sorting columns.
        let file = File::open(&parquet_path).expect("open parquet file");
        let reader = SerializedFileReader::new(file).expect("create parquet reader");
        let metadata = reader.metadata();

        assert!(
            metadata.num_row_groups() > 0,
            "should have at least one row group"
        );

        let row_group = metadata.row_group(0);
        let sorting_columns = row_group
            .sorting_columns()
            .expect("sorting_columns should be present in row group metadata");

        assert_eq!(
            sorting_columns.len(),
            1,
            "should have exactly one sorting column"
        );

        let sort_col = &sorting_columns[0];
        // "id" is at index 0 in the schema.
        assert_eq!(
            sort_col.column_idx, 0,
            "sorting column index should match 'id' column position"
        );
        assert!(
            !sort_col.descending,
            "sort order should be ascending (descending=false)"
        );
        assert!(
            !sort_col.nulls_first,
            "nulls should come last (nulls_first=false, ASC NULLS LAST — FLA-126)"
        );
    }

    #[test]
    fn write_batches_without_sorted_column_omits_sorting_metadata() {
        use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::file::reader::SerializedFileReader;
        use std::fs::File;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, false),
        ]));

        let batch = datafusion::arrow::array::RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
            ],
        )
        .expect("failed to create test RecordBatch");

        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let parquet_path = tmp.path().join("data.parquet");

        write_batches_to_parquet(&parquet_path, &schema, &[batch], None, None, None)
            .expect("write_batches_to_parquet should succeed");

        // Read back the Parquet file metadata and verify no sorting columns.
        let file = File::open(&parquet_path).expect("open parquet file");
        let reader = SerializedFileReader::new(file).expect("create parquet reader");
        let metadata = reader.metadata();

        let row_group = metadata.row_group(0);
        assert!(
            row_group.sorting_columns().is_none(),
            "sorting_columns should be None when no sorted column is configured"
        );
    }

    // -----------------------------------------------------------------------
    // FLA-66: Per-column Parquet encoding tests
    // -----------------------------------------------------------------------

    #[test]
    fn sorted_int64_column_gets_delta_binary_packed_encoding() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::schema::types::ColumnPath;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("value", DataType::Float64, false),
        ]));

        let props = build_writer_properties(None, None, &schema, Some("ts"), None);

        let ts_path = ColumnPath::from("ts");
        assert_eq!(
            props.encoding(&ts_path),
            Some(Encoding::DELTA_BINARY_PACKED),
            "sorted Int64 column should use DELTA_BINARY_PACKED encoding"
        );
        assert!(
            !props.dictionary_enabled(&ts_path),
            "sorted Int64 column should have dictionary disabled"
        );
    }

    #[test]
    fn sorted_timestamp_column_gets_delta_binary_packed_encoding() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use datafusion::parquet::schema::types::ColumnPath;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            Field::new("value", DataType::Float64, false),
        ]));

        let props = build_writer_properties(None, None, &schema, Some("event_time"), None);

        let col_path = ColumnPath::from("event_time");
        assert_eq!(
            props.encoding(&col_path),
            Some(Encoding::DELTA_BINARY_PACKED),
            "sorted Timestamp column should use DELTA_BINARY_PACKED encoding"
        );
        assert!(
            !props.dictionary_enabled(&col_path),
            "sorted Timestamp column should have dictionary disabled"
        );
    }

    #[test]
    fn sorted_utf8_column_gets_delta_byte_array_encoding() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::schema::types::ColumnPath;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let props = build_writer_properties(None, None, &schema, Some("name"), None);

        let name_path = ColumnPath::from("name");
        assert_eq!(
            props.encoding(&name_path),
            Some(Encoding::DELTA_BYTE_ARRAY),
            "sorted Utf8 column should use DELTA_BYTE_ARRAY encoding"
        );
        assert!(
            !props.dictionary_enabled(&name_path),
            "sorted Utf8 column should have dictionary disabled"
        );
    }

    #[test]
    fn no_dictionary_utf8_column_gets_delta_length_byte_array_encoding() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::schema::types::ColumnPath;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("url", DataType::Utf8, false),
        ]));

        let no_dict = vec!["url".to_owned()];
        let props = build_writer_properties(None, None, &schema, None, Some(&no_dict));

        let url_path = ColumnPath::from("url");
        assert_eq!(
            props.encoding(&url_path),
            Some(Encoding::DELTA_LENGTH_BYTE_ARRAY),
            "no-dictionary Utf8 column (non-sorted) should use DELTA_LENGTH_BYTE_ARRAY encoding"
        );
        assert!(
            !props.dictionary_enabled(&url_path),
            "no-dictionary column should have dictionary disabled"
        );
    }

    #[test]
    fn no_dictionary_int_column_gets_delta_binary_packed_encoding() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::schema::types::ColumnPath;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("counter", DataType::Int32, false),
        ]));

        let no_dict = vec!["counter".to_owned()];
        let props = build_writer_properties(None, None, &schema, None, Some(&no_dict));

        let counter_path = ColumnPath::from("counter");
        assert_eq!(
            props.encoding(&counter_path),
            Some(Encoding::DELTA_BINARY_PACKED),
            "no-dictionary Int32 column should use DELTA_BINARY_PACKED encoding"
        );
        assert!(
            !props.dictionary_enabled(&counter_path),
            "no-dictionary Int32 column should have dictionary disabled"
        );
    }

    #[test]
    fn sorted_utf8_column_in_no_dictionary_list_uses_delta_byte_array() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::schema::types::ColumnPath;

        // When a Utf8 column is BOTH the sorted column AND in no_dictionary_columns,
        // it should get DELTA_BYTE_ARRAY (sorted encoding wins over no-dict encoding).
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let no_dict = vec!["name".to_owned()];
        let props = build_writer_properties(None, None, &schema, Some("name"), Some(&no_dict));

        let name_path = ColumnPath::from("name");
        assert_eq!(
            props.encoding(&name_path),
            Some(Encoding::DELTA_BYTE_ARRAY),
            "sorted column in no_dictionary_columns should use DELTA_BYTE_ARRAY (sorted wins)"
        );
    }

    #[test]
    fn default_columns_keep_default_encoding() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::schema::types::ColumnPath;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("score", DataType::Float64, false),
        ]));

        // Only "ts" is sorted; "name" and "score" are untouched.
        let props = build_writer_properties(None, None, &schema, Some("ts"), None);

        // "name" should have no encoding override (None = use default).
        let name_path = ColumnPath::from("name");
        assert_eq!(
            props.encoding(&name_path),
            None,
            "non-sorted, non-no-dict column should have no encoding override"
        );

        // "score" (Float64) should have no encoding override.
        let score_path = ColumnPath::from("score");
        assert_eq!(
            props.encoding(&score_path),
            None,
            "Float64 column should have no encoding override"
        );
    }

    #[test]
    fn round_trip_with_delta_binary_packed_sorted_column() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::file::reader::SerializedFileReader;
        use std::fs::File;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let batch = datafusion::arrow::array::RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![100, 200, 300, 400, 500])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])),
            ],
        )
        .expect("failed to create test RecordBatch");

        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let parquet_path = tmp.path().join("delta_encoded.parquet");

        // Write with DELTA_BINARY_PACKED encoding on the sorted "ts" column.
        let sorting = resolve_sorting_columns(&schema, Some("ts"));
        let props = build_writer_properties(None, sorting, &schema, Some("ts"), None);
        let file = std::fs::File::create(&parquet_path).expect("create file");
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))
            .expect("create ArrowWriter");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        // Read back and verify data integrity.
        let arrow_reader =
            datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                std::fs::File::open(&parquet_path).expect("open file"),
            )
            .expect("create reader builder")
            .build()
            .expect("build reader");

        let read_batches: Vec<_> = arrow_reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .expect("read batches");

        let total_rows: usize = read_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 5, "round-trip should preserve all 5 rows");

        // Verify the "ts" values are correct.
        let ts_col = read_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("should be Int64Array");
        assert_eq!(
            ts_col.values(),
            &[100, 200, 300, 400, 500],
            "round-trip should preserve exact ts values"
        );

        // Verify the "value" column is also correct.
        let value_col = read_batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("should be Int64Array");
        assert_eq!(
            value_col.values(),
            &[10, 20, 30, 40, 50],
            "round-trip should preserve exact value column data"
        );

        // Verify Parquet metadata has sorting info.
        let file = File::open(&parquet_path).expect("open file for metadata check");
        let reader = SerializedFileReader::new(file).expect("create reader for metadata");
        let rg_meta = reader.metadata().row_group(0);
        assert!(
            rg_meta.sorting_columns().is_some(),
            "round-trip file should have sorting column metadata"
        );

        // Verify the "ts" column chunk actually uses DELTA_BINARY_PACKED encoding
        // in the written Parquet file metadata.
        let ts_col_idx = rg_meta
            .columns()
            .iter()
            .position(|c| c.column_path().string() == "ts")
            .expect("should find 'ts' column in row group metadata");
        let col_meta = rg_meta.column(ts_col_idx);
        let encodings: Vec<_> = col_meta.encodings().collect();
        assert!(
            encodings.contains(&Encoding::DELTA_BINARY_PACKED),
            "ts column chunk must use DELTA_BINARY_PACKED encoding, got: {encodings:?}",
        );
    }

    #[test]
    fn no_encoding_override_when_no_sorted_or_no_dict_columns() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::schema::types::ColumnPath;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        // No sorted column, no no_dictionary_columns.
        let props = build_writer_properties(None, None, &schema, None, None);

        let id_path = ColumnPath::from("id");
        let name_path = ColumnPath::from("name");

        assert_eq!(
            props.encoding(&id_path),
            None,
            "Int64 column should have no encoding override when no config is set"
        );
        assert_eq!(
            props.encoding(&name_path),
            None,
            "Utf8 column should have no encoding override when no config is set"
        );
    }
}
