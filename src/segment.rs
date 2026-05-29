use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::config::TableParquetOptions;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::{DEFAULT_MAX_ROW_GROUP_ROW_COUNT, WriterProperties};
use datafusion::prelude::*;

fn parquet_row_group_size() -> usize {
    std::env::var("FLAREDB_ROW_GROUP_SIZE")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_ROW_GROUP_ROW_COUNT)
}

use crate::catalog::SegmentMetadata;
use crate::ingestion::transform::{TransformConfig, apply_transforms, compute_full_schema};
use crate::inverted_index;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::builder::StarTreeBuilder;
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

/// Write a slice of `RecordBatch`es to a Parquet file with the configured
/// row group size.
fn write_batches_to_parquet(
    parquet_path: &Path,
    schema: &SchemaRef,
    batches: &[datafusion::arrow::array::RecordBatch],
) -> Result<()> {
    let file = std::fs::File::create(parquet_path)
        .with_context(|| format!("failed to create Parquet file: {}", parquet_path.display()))?;
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(parquet_row_group_size()))
        .build();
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
pub async fn write_segment(
    source_path: &Path,
    table_name: &str,
    data_dir: &Path,
    transforms: Option<&[TransformConfig]>,
    inverted_index_columns: Option<&[String]>,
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
        || inverted_index_columns.is_some_and(|c| !c.is_empty());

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

            write_batches_to_parquet(&parquet_path, &full_schema, &transformed_batches)?;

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

            write_batches_to_parquet(&parquet_path, &base_schema, &batches)?;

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

    let metadata = SegmentMetadata {
        id: segment_id,
        row_count,
        size_bytes,
        created_at: Utc::now(),
        index_config_hash: None,
        index_size_bytes: None,
        indexed_at: None,
    };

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

    if raw_batches.is_empty() {
        // Empty segment — nothing to index.
        return Ok(0);
    }

    // Apply transforms if provided, so that derived columns (e.g. event_date)
    // are available as star-tree dimensions even when the Parquet file was
    // written before transforms were configured.
    let batches = if let Some(transforms) = transforms.filter(|t| !t.is_empty()) {
        raw_batches
            .iter()
            .map(|b| apply_transforms(b, transforms))
            .collect::<Result<Vec<_>>>()
            .context("failed to apply transforms during star-tree build")?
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
    use tempfile::TempDir;

    #[tokio::test]
    async fn write_segment_from_csv() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let source = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/sample.csv");
        assert!(source.exists(), "data/sample.csv must exist for this test");

        let (schema, metadata) = write_segment(&source, "cities", data_dir, None, None)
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

        let (_schema, metadata) = write_segment(&csv_path, "cities", data_dir, None, None)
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

        let (_schema, metadata) = write_segment(&csv_path, "cities", data_dir, None, None)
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
}
