use std::path::Path;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;

use crate::catalog::SegmentMetadata;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::builder::StarTreeBuilder;
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

/// Write a new segment from a source file (CSV or Parquet) into the data directory.
///
/// Creates `{data_dir}/tables/{table_name}/{segment_id}/data.parquet` and returns
/// the inferred Arrow schema together with the segment's metadata.
pub async fn write_segment(
    source_path: &Path,
    table_name: &str,
    data_dir: &Path,
) -> Result<(SchemaRef, SegmentMetadata)> {
    // Determine source file type by extension.
    let ext = source_path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");

    // Read the source file into a DataFrame via a temporary SessionContext.
    let ctx = SessionContext::new();
    let df = match ext {
        "csv" => ctx
            .read_csv(
                source_path
                    .to_str()
                    .context("source path is not valid UTF-8")?,
                CsvReadOptions::new(),
            )
            .await
            .with_context(|| format!("failed to read CSV file: {}", source_path.display()))?,
        "parquet" => ctx
            .read_parquet(
                source_path
                    .to_str()
                    .context("source path is not valid UTF-8")?,
                ParquetReadOptions::default(),
            )
            .await
            .with_context(|| format!("failed to read Parquet file: {}", source_path.display()))?,
        _ => {
            bail!("Unsupported file type: .{ext} (use .csv or .parquet)");
        }
    };

    // Capture the Arrow schema before consuming the DataFrame.
    let schema: SchemaRef = std::sync::Arc::clone(df.schema().inner());

    // Count rows. We clone the DataFrame because `count()` consumes it.
    let row_count = df
        .clone()
        .count()
        .await
        .context("failed to count rows in source file")?;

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

    // Write data.parquet into the segment directory.
    let parquet_path = segment_dir.join("data.parquet");
    df.write_parquet(
        parquet_path
            .to_str()
            .context("segment path is not valid UTF-8")?,
        DataFrameWriteOptions::new().with_single_file_output(true),
        None,
    )
    .await
    .with_context(|| {
        format!(
            "failed to write Parquet segment: {}",
            parquet_path.display()
        )
    })?;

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
    };

    Ok((schema, metadata))
}

/// Build (or rebuild) a star-tree index for an existing segment.
///
/// Reads the segment's `data.parquet`, builds a star-tree index using the
/// provided config, and writes `startree.idx` next to the Parquet file.
///
/// `segment_dir` must point to a directory containing `data.parquet`.
pub async fn build_star_tree_for_segment(
    segment_dir: &Path,
    config: &StarTreeConfig,
) -> Result<()> {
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

    let batches = df.collect().await.with_context(|| {
        format!(
            "failed to collect batches for star-tree build: {}",
            parquet_path.display()
        )
    })?;

    if batches.is_empty() {
        // Empty segment — nothing to index.
        return Ok(());
    }

    // Build the star-tree index.
    let index = StarTreeBuilder::build(&batches, config).with_context(|| {
        format!(
            "failed to build star-tree index for segment: {}",
            segment_dir.display()
        )
    })?;

    // Write the index file.
    let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);
    index
        .write_to(&idx_path)
        .with_context(|| format!("failed to write star-tree index: {}", idx_path.display()))?;

    Ok(())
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

        let (schema, metadata) = write_segment(&source, "cities", data_dir)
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

        let (_schema, metadata) = write_segment(&csv_path, "cities", data_dir)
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

        build_star_tree_for_segment(&segment_dir, &config)
            .await
            .expect("build_star_tree_for_segment should succeed");

        // After: star-tree index exists and is non-empty.
        let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);
        assert!(idx_path.exists(), "startree.idx should exist after build");
        assert!(
            std::fs::metadata(&idx_path).unwrap().len() > 0,
            "startree.idx should be non-empty"
        );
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

        let result = build_star_tree_for_segment(&fake_dir, &config).await;
        assert!(result.is_err(), "should fail when data.parquet is missing");
    }
}
