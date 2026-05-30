use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use roaring::RoaringBitmap;

use crate::segment_query::{
    AggregationRequest, Segment, build_datafusion_agg_expr, build_empty_result_schema,
    filter_batches_by_bitmap,
};
use crate::star_tree::builder::StarTreeIndex;
use crate::star_tree::config::{AggregationFunction, StarTreeConfig};
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;
use crate::star_tree::query::{DimensionPredicate, StarTreeQuerier};

// ─── Constants ──────────────────────────────────────────────────────────

/// Filename for the validity bitmap persisted alongside `data.parquet`.
const VALID_DOCS_FILENAME: &str = "valid_docs.bitmap";

// ─── ParquetSegment ─────────────────────────────────────────────────────

/// A queryable segment backed by a Parquet file on disk, with an optional
/// star-tree pre-aggregation index and optional validity bitmap for upsert
/// support.
///
/// When the star-tree index exists and covers the query, the segment answers
/// from pre-computed aggregations. Otherwise, it falls back to scanning the
/// raw Parquet data via `DataFusion`.
///
/// The `valid_doc_ids` field tracks which rows are still live. When `None`,
/// the segment is append-only with zero overhead. When `Some`, each bit
/// corresponds to a row in the Parquet file — bit set means the row is
/// valid, bit cleared means the row was superseded by a newer record.
pub(crate) struct ParquetSegment {
    segment_dir: PathBuf,
    schema: SchemaRef,
    star_tree_config: Option<StarTreeConfig>,
    /// Validity bitmap for upsert tables. Protected by `RwLock` for
    /// concurrent reader access during queries and writer access during
    /// row invalidation from the PK manager.
    valid_doc_ids: Option<RwLock<RoaringBitmap>>,
}

impl std::fmt::Debug for ParquetSegment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetSegment")
            .field("segment_dir", &self.segment_dir)
            .field("schema", &self.schema)
            .field("star_tree_config", &self.star_tree_config)
            .field("has_validity_bitmap", &self.valid_doc_ids.is_some())
            .finish()
    }
}

impl ParquetSegment {
    /// Create a new `ParquetSegment` wrapping the given segment directory.
    ///
    /// The directory is expected to contain `data.parquet` and optionally
    /// `startree.idx`. Pass `valid_doc_ids` for upsert-enabled segments;
    /// `None` for append-only segments (zero overhead).
    #[must_use]
    pub(crate) fn new(
        segment_dir: PathBuf,
        schema: SchemaRef,
        star_tree_config: Option<StarTreeConfig>,
        valid_doc_ids: Option<RoaringBitmap>,
    ) -> Self {
        Self {
            segment_dir,
            schema,
            star_tree_config,
            valid_doc_ids: valid_doc_ids.map(RwLock::new),
        }
    }

    /// Whether the segment has any invalidated rows (bitmap exists and has
    /// cleared bits compared to the full range).
    ///
    /// Uses a fast check: if the bitmap's cardinality is less than the total
    /// row count in the Parquet file, some rows have been invalidated.
    fn has_invalidated_rows(&self) -> bool {
        let Some(ref bitmap_lock) = self.valid_doc_ids else {
            return false;
        };
        let Ok(bitmap) = bitmap_lock.read() else {
            // If the lock is poisoned, treat as having invalidated rows
            // to force the safe (scan) path.
            return true;
        };
        // The bitmap contains only the valid row IDs. If any row was
        // removed, the bitmap length (max key + 1) exceeds its cardinality.
        // An empty bitmap with no rows removed is also fine (no data).
        if bitmap.is_empty() {
            // If the bitmap lock exists (upsert enabled) but the bitmap is
            // empty, all rows were invalidated. Return true so star-tree is
            // bypassed — pre-aggregated values include the now-dead rows.
            return true;
        }
        let max_id = bitmap.max().unwrap_or(0);
        let expected_len = u64::from(max_id) + 1;
        bitmap.len() < expected_len
    }

    /// Load a validity bitmap from `valid_docs.bitmap` in the given segment
    /// directory. Returns `None` if the file does not exist (append-only
    /// segment).
    pub(crate) fn load_bitmap(segment_dir: &Path) -> Result<Option<RoaringBitmap>> {
        let bitmap_path = segment_dir.join(VALID_DOCS_FILENAME);
        if !bitmap_path.exists() {
            return Ok(None);
        }

        let file = std::fs::File::open(&bitmap_path)
            .with_context(|| format!("failed to open bitmap file: {}", bitmap_path.display()))?;
        let reader = std::io::BufReader::new(file);
        let bitmap = RoaringBitmap::deserialize_from(reader).with_context(|| {
            format!(
                "failed to deserialize bitmap from {}",
                bitmap_path.display()
            )
        })?;

        Ok(Some(bitmap))
    }

    /// Query via the star-tree pre-aggregation index.
    fn query_star_tree(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let idx_path = self.segment_dir.join(STAR_TREE_INDEX_FILENAME);
        let index = StarTreeIndex::read_from(&idx_path).with_context(|| {
            format!("failed to read star-tree index from {}", idx_path.display())
        })?;

        let querier = StarTreeQuerier::new(&index);

        let predicates: Vec<DimensionPredicate> = request
            .predicates
            .iter()
            .map(|p| DimensionPredicate {
                dimension: p.column.clone(),
                value: p.value.clone(),
            })
            .collect();

        let agg_funcs: Vec<(String, AggregationFunction)> = request
            .aggregates
            .iter()
            .map(|a| (a.column.clone(), a.function.into()))
            .collect();

        querier
            .query(&predicates, &request.group_by, &agg_funcs)
            .context("star-tree query failed")
    }

    /// Query by scanning the raw Parquet data via `DataFusion`.
    ///
    /// `DataFusion`'s `read_parquet` and `collect` are async, so we bridge to
    /// sync using `block_in_place` + `block_on`. `block_in_place` moves the
    /// blocking call off the tokio worker so `block_on` is safe even when
    /// called from inside the tokio runtime.
    fn query_via_scan(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let handle = tokio::runtime::Handle::try_current()
            .context("query_via_scan requires an active tokio runtime")?;
        tokio::task::block_in_place(|| handle.block_on(self.query_via_scan_async(request)))
    }

    /// Async implementation of the Parquet scan query.
    ///
    /// When a validity bitmap is present, the raw Parquet data is first
    /// filtered to exclude invalidated rows before aggregation.
    async fn query_via_scan_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let parquet_path = self.segment_dir.join("data.parquet");
        let parquet_str = parquet_path
            .to_str()
            .context("segment parquet path is not valid UTF-8")?;

        let ctx = SessionContext::new();

        // Read the raw Parquet data.
        let raw_batches = ctx
            .read_parquet(parquet_str, ParquetReadOptions::default())
            .await
            .with_context(|| format!("failed to read Parquet file: {}", parquet_path.display()))?
            .collect()
            .await
            .context("failed to collect raw Parquet batches")?;

        // Apply validity bitmap filtering if present.
        let filtered_batches = if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let bitmap = bitmap_lock
                .read()
                .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on query: {e}"))?;
            filter_batches_by_bitmap(&raw_batches, &bitmap)?
        } else {
            raw_batches
        };

        if filtered_batches.is_empty() {
            let schema = build_empty_result_schema(request, &self.schema)?;
            return Ok(RecordBatch::new_empty(schema));
        }

        // Register filtered data as a MemTable for DataFusion aggregation.
        let batch_schema = filtered_batches[0].schema();
        let mem_table = MemTable::try_new(batch_schema, vec![filtered_batches])
            .context("failed to create MemTable from filtered Parquet data")?;

        ctx.register_table("segment_data", std::sync::Arc::new(mem_table))
            .context("failed to register MemTable in session context")?;

        let mut df = ctx
            .table("segment_data")
            .await
            .context("failed to read MemTable as DataFrame")?;

        // Apply equality predicates as filters.
        for predicate in &request.predicates {
            df = df
                .filter(col(&predicate.column).eq(lit(&predicate.value)))
                .with_context(|| {
                    format!(
                        "failed to apply filter: {} = '{}'",
                        predicate.column, predicate.value
                    )
                })?;
        }

        // Build GROUP BY expressions.
        let group_exprs: Vec<Expr> = request.group_by.iter().map(col).collect();

        // Build aggregate expressions.
        let agg_exprs: Vec<Expr> = request
            .aggregates
            .iter()
            .map(build_datafusion_agg_expr)
            .collect();

        let df = df
            .aggregate(group_exprs, agg_exprs)
            .context("failed to run DataFrame aggregate")?;

        let batches = df
            .collect()
            .await
            .context("failed to collect aggregation results")?;

        // Concatenate all result batches into a single RecordBatch.
        if batches.is_empty() {
            // Return an empty batch with the expected schema.
            let schema = build_empty_result_schema(request, &self.schema)?;
            return Ok(RecordBatch::new_empty(schema));
        }

        if batches.len() == 1 {
            return batches
                .into_iter()
                .next()
                .context("internal error: batch count was 1 but iterator was empty");
        }

        let result_schema = batches[0].schema();
        datafusion::arrow::compute::concat_batches(&result_schema, &batches)
            .context("failed to concatenate result batches")
    }
}

// ─── Bitmap filtering ───────────────────────────────────────────────────

// ─── Coverage checking ──────────────────────────────────────────────────

/// Check whether all aggregations in the request are covered by the config.
fn all_aggs_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let configured: HashSet<(&str, AggregationFunction)> = config
        .metric_aggregations
        .iter()
        .flat_map(|ma| ma.functions.iter().map(move |f| (ma.column.as_str(), *f)))
        .collect();

    request.aggregates.iter().all(|agg| {
        let func: AggregationFunction = agg.function.into();
        configured.contains(&(agg.column.as_str(), func))
    })
}

/// Check whether all GROUP BY columns are among the star-tree dimensions.
fn all_group_by_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();
    request
        .group_by
        .iter()
        .all(|col| dims.contains(col.as_str()))
}

/// Check whether all predicate columns are among the star-tree dimensions.
fn all_predicates_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();
    request
        .predicates
        .iter()
        .all(|p| dims.contains(p.column.as_str()))
}

// ─── Segment trait implementation ───────────────────────────────────────

impl Segment for ParquetSegment {
    fn can_use_index(&self, request: &AggregationRequest) -> bool {
        // Star-tree pre-aggregations are invalid when any rows have been
        // invalidated — the pre-computed aggregates include the deleted
        // rows and cannot be corrected without a full rebuild.
        if self.has_invalidated_rows() {
            return false;
        }

        // Must have a star-tree config.
        let Some(config) = &self.star_tree_config else {
            return false;
        };

        // The index file must exist on disk.
        let idx_path = self.segment_dir.join(STAR_TREE_INDEX_FILENAME);
        if !idx_path.exists() {
            return false;
        }

        // All aggregates, group-by columns, and predicates must be covered.
        all_aggs_covered(request, config)
            && all_group_by_covered(request, config)
            && all_predicates_covered(request, config)
    }

    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        if self.can_use_index(request) {
            tracing::debug!(segment = %self.segment_dir.file_name().unwrap_or_default().to_string_lossy(), "star-tree index");
            self.query_star_tree(request)
        } else {
            tracing::debug!(segment = %self.segment_dir.file_name().unwrap_or_default().to_string_lossy(), "parquet scan");
            self.query_via_scan(request)
        }
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
impl ParquetSegment {
    /// Invalidate a row by clearing its bit in the validity bitmap.
    ///
    /// Called by the PK manager when a newer record supersedes this row.
    /// Returns an error if the segment has no validity bitmap (append-only).
    pub(crate) fn invalidate_row(&self, row_index: u32) -> Result<()> {
        let bitmap_lock = self
            .valid_doc_ids
            .as_ref()
            .context("cannot invalidate rows on an append-only segment (no validity bitmap)")?;
        bitmap_lock
            .write()
            .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on invalidate: {e}"))?
            .remove(row_index);
        Ok(())
    }

    /// Persist the validity bitmap to disk as `valid_docs.bitmap` in the
    /// segment directory.
    ///
    /// Uses atomic write: writes to a `.tmp` file first, then renames to
    /// the final path. This ensures readers never see a partial bitmap.
    pub(crate) fn save_bitmap(&self) -> Result<()> {
        let bitmap_lock = self
            .valid_doc_ids
            .as_ref()
            .context("cannot save bitmap for an append-only segment")?;

        let final_path = self.segment_dir.join(VALID_DOCS_FILENAME);
        let tmp_path = self.segment_dir.join(format!("{VALID_DOCS_FILENAME}.tmp"));

        {
            let bitmap = bitmap_lock
                .read()
                .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on save: {e}"))?;
            let file = std::fs::File::create(&tmp_path).with_context(|| {
                format!("failed to create temp bitmap file: {}", tmp_path.display())
            })?;
            let mut writer = std::io::BufWriter::new(file);
            bitmap
                .serialize_into(&mut writer)
                .with_context(|| format!("failed to serialize bitmap to {}", tmp_path.display()))?;
            // `bitmap` read lock and `writer` (file handle) are dropped here,
            // releasing the lock and flushing the file before the rename.
        }

        std::fs::rename(&tmp_path, &final_path).with_context(|| {
            format!(
                "failed to rename {} to {}",
                tmp_path.display(),
                final_path.display()
            )
        })?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, AsArray, Int64Array};
    use datafusion::arrow::datatypes::DataType;
    use tempfile::TempDir;

    use super::*;
    use crate::segment::build_star_tree_for_segment;
    use crate::segment::write_segment;
    use crate::segment_query::EqualityPredicate;
    use crate::segment_query::{AggFunction, AggregateExpr};
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    // ─── Test helpers ───────────────────────────────────────────────────

    /// Extract string values from an Arrow array that may be Utf8 or Utf8View.
    ///
    /// DataFusion v53 returns `Utf8View` (StringViewArray) for string columns
    /// when reading Parquet, while the star-tree path returns `Utf8` (StringArray).
    /// This helper normalizes both to `Vec<String>` for test comparisons.
    fn extract_string_values(array: &dyn Array) -> Vec<String> {
        match array.data_type() {
            DataType::Utf8 => {
                let arr = array.as_string::<i32>();
                (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
            }
            DataType::Utf8View => {
                let arr = array.as_string_view();
                (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
            }
            other => panic!("expected Utf8 or Utf8View string column, got {other}"),
        }
    }

    /// Extract i64 values from an Arrow array.
    fn extract_i64_values(array: &dyn Array) -> Vec<i64> {
        let arr = array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected Int64Array");
        (0..arr.len()).map(|i| arr.value(i)).collect()
    }

    fn test_star_tree_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "population".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 1,
        }
    }

    fn write_test_csv(dir: &std::path::Path) -> PathBuf {
        let csv_path = dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,4000000\n\
             Chicago,US,2700000\n\
             Berlin,DE,3700000\n\
             Munich,DE,1500000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");
        csv_path
    }

    /// Set up a segment with a Parquet file and optionally a star-tree index.
    /// Returns (segment_dir, schema).
    async fn setup_segment(
        with_star_tree: bool,
    ) -> (TempDir, PathBuf, SchemaRef, Option<StarTreeConfig>) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (schema, seg_meta) = write_segment(&csv_path, "cities", &data_dir, None, None, None)
            .await
            .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);

        let config = if with_star_tree {
            let config = test_star_tree_config();
            build_star_tree_for_segment(&segment_dir, &config, None)
                .await
                .expect("build star-tree should succeed");
            Some(config)
        } else {
            None
        };

        (tmp, segment_dir, schema, config)
    }

    // ─── can_use_index tests ────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_true_when_index_exists_and_covers_request() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            segment.can_use_index(&request),
            "should return true when index exists and covers the request"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_without_config() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(true).await;
        // Create segment without star-tree config.
        let segment = ParquetSegment::new(segment_dir, schema, None, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when no star-tree config"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_without_index_file() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        // Has config but no actual index file.
        let config = Some(test_star_tree_config());
        let segment = ParquetSegment::new(segment_dir, schema, config, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when index file does not exist"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_uncovered_agg() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Max, // Not in our config.
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when aggregate function is not covered"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_uncovered_group_by() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None);

        let request = AggregationRequest {
            group_by: vec!["population".to_owned()], // Not a dimension.
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when group-by column is not a dimension"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_uncovered_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "population".to_owned(), // Not a dimension.
                value: "8000000".to_owned(),
            }],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when predicate column is not a dimension"
        );
    }

    // ─── Star-tree query path tests ─────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_star_tree_returns_correct_group_by_country() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert!(
            segment.can_use_index(&request),
            "this query should use the star-tree index"
        );

        // Should return 3 rows (DE, JP, US).
        assert_eq!(
            result.num_rows(),
            3,
            "GROUP BY country should return 3 rows"
        );
        assert_eq!(
            result.num_columns(),
            2,
            "should have 2 columns (country, population_SUM)"
        );

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "per-country population sums should be correct via star-tree"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_star_tree_with_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 1, "should return a single row");
        let pops = extract_i64_values(result.column(0).as_ref());
        assert_eq!(
            pops[0], 14_700_000,
            "US total population should be 14,700,000"
        );
    }

    // ─── Parquet scan fallback tests ────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_returns_correct_group_by_country() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        // No star-tree config — forces scan path.
        let segment = ParquetSegment::new(segment_dir, schema, None, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "this query should NOT use the star-tree index"
        );

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            3,
            "GROUP BY country should return 3 rows via scan"
        );

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "per-country population sums should be correct via Parquet scan"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_with_predicate() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 1, "should return a single row");
        let pops = extract_i64_values(result.column(0).as_ref());
        assert_eq!(
            pops[0], 14_700_000,
            "US total population should be 14,700,000 via scan"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_count_star() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 3, "should return 3 rows");

        let countries = extract_string_values(result.column(0).as_ref());
        let counts = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(counts).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 2),
                ("JP".to_owned(), 1),
                ("US".to_owned(), 3),
            ],
            "COUNT(*) per country should match"
        );
    }

    // ─── Both paths return same values ──────────────────────────────────

    /// Extract sorted `(String, i64)` rows from a batch with a string column
    /// at index 0 and an i64 column at index 1. Handles both Utf8 and Utf8View.
    fn extract_sorted_string_i64(batch: &RecordBatch) -> Vec<(String, i64)> {
        let strings = extract_string_values(batch.column(0).as_ref());
        let values = extract_i64_values(batch.column(1).as_ref());
        let mut rows: Vec<(String, i64)> = strings.into_iter().zip(values).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_results() {
        // Set up segment WITH star-tree index.
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config, None);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            star_tree_segment.can_use_index(&request),
            "star-tree segment should use index"
        );
        assert!(
            !scan_segment.can_use_index(&request),
            "scan segment should not use index"
        );

        let star_tree_result = star_tree_segment
            .query(&request)
            .expect("star-tree query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan query should succeed");

        // Both should return the same number of rows.
        assert_eq!(
            star_tree_result.num_rows(),
            scan_result.num_rows(),
            "both paths should return the same number of rows"
        );

        // Both should return the same number of columns.
        assert_eq!(
            star_tree_result.num_columns(),
            scan_result.num_columns(),
            "both paths should return the same number of columns"
        );

        let star_tree_rows = extract_sorted_string_i64(&star_tree_result);
        let scan_rows = extract_sorted_string_i64(&scan_result);

        assert_eq!(
            star_tree_rows, scan_rows,
            "star-tree and scan paths should return identical data"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_results_with_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config, None);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None, None);

        let request = AggregationRequest {
            group_by: vec!["city".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
        };

        let star_tree_result = star_tree_segment
            .query(&request)
            .expect("star-tree query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan query should succeed");

        assert_eq!(
            star_tree_result.num_rows(),
            scan_result.num_rows(),
            "both paths should return same row count"
        );

        let star_tree_rows = extract_sorted_string_i64(&star_tree_result);
        let scan_rows = extract_sorted_string_i64(&scan_result);

        assert_eq!(
            star_tree_rows, scan_rows,
            "star-tree and scan should return identical filtered results"
        );
    }

    // ─── Total aggregation (no group-by) same results ───────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_total() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config, None);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None, None);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![
                AggregateExpr {
                    column: "population".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![],
        };

        let star_result = star_tree_segment
            .query(&request)
            .expect("star-tree total query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan total query should succeed");

        assert_eq!(star_result.num_rows(), 1, "star-tree should return 1 row");
        assert_eq!(scan_result.num_rows(), 1, "scan should return 1 row");

        // Compare population sum.
        let star_pop = extract_i64_values(star_result.column(0).as_ref());
        let scan_pop = extract_i64_values(scan_result.column(0).as_ref());

        assert_eq!(
            star_pop[0], scan_pop[0],
            "total population sum should match between star-tree and scan"
        );
        assert_eq!(
            star_pop[0], 33_900_000,
            "total population should be 33,900,000"
        );

        // Compare count.
        let star_count = extract_i64_values(star_result.column(1).as_ref());
        let scan_count = extract_i64_values(scan_result.column(1).as_ref());

        assert_eq!(
            star_count[0], scan_count[0],
            "total count should match between star-tree and scan"
        );
        assert_eq!(star_count[0], 6, "total count should be 6");
    }

    // ─── Validity bitmap tests ─────────────────────────────────────────

    #[test]
    fn bitmap_persistence_round_trip() {
        let tmp = TempDir::new().expect("create temp dir");
        let segment_dir = tmp.path().join("seg_001");
        std::fs::create_dir_all(&segment_dir).expect("create segment dir");

        // Create a bitmap with rows 0..6, then invalidate rows 1 and 4.
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(1);
        bitmap.remove(4);

        let segment = ParquetSegment::new(
            segment_dir.clone(),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some(bitmap.clone()),
        );

        segment.save_bitmap().expect("save_bitmap should succeed");

        // Verify the file exists.
        let bitmap_path = segment_dir.join(VALID_DOCS_FILENAME);
        assert!(bitmap_path.exists(), "bitmap file should exist after save");

        // Verify .tmp file was cleaned up (atomic rename).
        let tmp_path = segment_dir.join(format!("{VALID_DOCS_FILENAME}.tmp"));
        assert!(
            !tmp_path.exists(),
            "temp file should not exist after rename"
        );

        // Load bitmap back and verify it matches.
        let loaded = ParquetSegment::load_bitmap(&segment_dir)
            .expect("load_bitmap should succeed")
            .expect("bitmap file should exist");

        assert_eq!(
            loaded, bitmap,
            "loaded bitmap should match the saved bitmap"
        );
        assert!(loaded.contains(0), "row 0 should be valid");
        assert!(!loaded.contains(1), "row 1 should be invalidated");
        assert!(loaded.contains(2), "row 2 should be valid");
        assert!(loaded.contains(3), "row 3 should be valid");
        assert!(!loaded.contains(4), "row 4 should be invalidated");
        assert!(loaded.contains(5), "row 5 should be valid");
    }

    #[test]
    fn load_bitmap_returns_none_when_file_absent() {
        let tmp = TempDir::new().expect("create temp dir");
        let segment_dir = tmp.path().join("seg_002");
        std::fs::create_dir_all(&segment_dir).expect("create segment dir");

        let loaded = ParquetSegment::load_bitmap(&segment_dir).expect("load_bitmap should succeed");
        assert!(
            loaded.is_none(),
            "load_bitmap should return None when no bitmap file exists"
        );
    }

    #[test]
    fn invalidate_row_clears_bit_in_bitmap() {
        let tmp = TempDir::new().expect("create temp dir");
        let segment_dir = tmp.path().to_path_buf();

        let mut bitmap = RoaringBitmap::new();
        for i in 0..5 {
            bitmap.insert(i);
        }

        let segment = ParquetSegment::new(
            segment_dir,
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some(bitmap),
        );

        segment
            .invalidate_row(2)
            .expect("invalidate should succeed");
        segment
            .invalidate_row(4)
            .expect("invalidate should succeed");

        // Verify via has_invalidated_rows.
        assert!(
            segment.has_invalidated_rows(),
            "segment should report invalidated rows after invalidation"
        );

        // Save and reload to verify the bits are actually cleared.
        std::fs::create_dir_all(&segment.segment_dir).ok();
        segment.save_bitmap().expect("save_bitmap should succeed");
        let loaded = ParquetSegment::load_bitmap(&segment.segment_dir)
            .expect("load_bitmap should succeed")
            .expect("bitmap should exist");

        assert!(loaded.contains(0), "row 0 should remain valid");
        assert!(loaded.contains(1), "row 1 should remain valid");
        assert!(!loaded.contains(2), "row 2 should be invalidated");
        assert!(loaded.contains(3), "row 3 should remain valid");
        assert!(!loaded.contains(4), "row 4 should be invalidated");
    }

    #[test]
    fn has_invalidated_rows_returns_false_for_append_only() {
        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            None,
        );
        assert!(
            !segment.has_invalidated_rows(),
            "append-only segment should not report invalidated rows"
        );
    }

    #[test]
    fn has_invalidated_rows_returns_false_for_full_bitmap() {
        let mut bitmap = RoaringBitmap::new();
        for i in 0..10 {
            bitmap.insert(i);
        }

        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some(bitmap),
        );
        assert!(
            !segment.has_invalidated_rows(),
            "segment with all rows valid should not report invalidated rows"
        );
    }

    #[test]
    fn has_invalidated_rows_returns_true_when_row_removed() {
        let mut bitmap = RoaringBitmap::new();
        for i in 0..10 {
            bitmap.insert(i);
        }
        bitmap.remove(5);

        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some(bitmap),
        );
        assert!(
            segment.has_invalidated_rows(),
            "segment with removed row should report invalidated rows"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_when_bitmap_has_invalidated_rows() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        // Create a bitmap with all 6 rows valid, then invalidate one.
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(2); // Invalidate row 2 (Chicago).

        let segment = ParquetSegment::new(segment_dir, schema, config, Some(bitmap));

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "can_use_index should return false when bitmap has invalidated rows, \
             because star-tree pre-aggregations include the deleted rows"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_true_when_bitmap_is_full() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        // All 6 rows valid — no invalidations.
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }

        let segment = ParquetSegment::new(segment_dir, schema, config, Some(bitmap));

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            segment.can_use_index(&request),
            "can_use_index should return true when bitmap has no invalidated rows"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_filters_invalidated_rows_via_bitmap() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;

        // CSV data (6 rows):
        //   0: NYC,US,8000000
        //   1: LA,US,4000000
        //   2: Chicago,US,2700000
        //   3: Berlin,DE,3700000
        //   4: Munich,DE,1500000
        //   5: Tokyo,JP,14000000
        //
        // Invalidate rows 1 (LA) and 4 (Munich).
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(1); // LA, US, 4000000
        bitmap.remove(4); // Munich, DE, 1500000

        let segment = ParquetSegment::new(segment_dir, schema, None, Some(bitmap));

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        // DE: only Berlin (3,700,000) — Munich was invalidated
        // JP: Tokyo (14,000,000) — untouched
        // US: NYC (8,000,000) + Chicago (2,700,000) = 10,700,000 — LA was invalidated
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 3_700_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 10_700_000),
            ],
            "query results should exclude invalidated rows (LA and Munich)"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_with_bitmap_count_star_excludes_invalidated() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;

        // Invalidate rows 0 (NYC) and 5 (Tokyo).
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(0); // NYC
        bitmap.remove(5); // Tokyo

        let segment = ParquetSegment::new(segment_dir, schema, None, Some(bitmap));

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        let countries = extract_string_values(result.column(0).as_ref());
        let counts = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(counts).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        // DE: Berlin + Munich = 2 (untouched)
        // US: LA + Chicago = 2 (NYC was invalidated)
        // JP: 0 (Tokyo was invalidated, so JP group may not appear)
        assert_eq!(
            rows,
            vec![("DE".to_owned(), 2), ("US".to_owned(), 2),],
            "COUNT(*) should exclude invalidated rows and drop empty groups"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_with_no_bitmap_returns_all_rows() {
        // Verify append-only (no bitmap) path is unaffected by bitmap changes.
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;

        let segment = ParquetSegment::new(segment_dir, schema, None, None);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");
        let counts = extract_i64_values(result.column(0).as_ref());

        assert_eq!(counts[0], 6, "append-only segment should return all 6 rows");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_with_bitmap_and_invalidation_falls_back_to_scan() {
        // When bitmap has invalidated rows, even with star-tree, it should
        // fall back to scan and produce correct filtered results.
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(3); // Invalidate Berlin (DE, 3700000).

        let segment = ParquetSegment::new(segment_dir, schema, config, Some(bitmap));

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        // Should NOT use index because bitmap has invalidated rows.
        assert!(
            !segment.can_use_index(&request),
            "should fall back to scan when bitmap has invalidated rows"
        );

        let result = segment.query(&request).expect("query should succeed");

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        // DE: only Munich (1,500,000) — Berlin was invalidated
        // JP: Tokyo (14,000,000) — untouched
        // US: NYC + LA + Chicago = 14,700,000 — untouched
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 1_500_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "scan with invalidated bitmap should exclude Berlin"
        );
    }
}
