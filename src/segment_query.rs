use crate::index_filter::IndexFilter;
use std::sync::{Arc, OnceLock};

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;

use crate::segment_indexes::{ColumnStatValue, ColumnStats};
use crate::star_tree::config::AggregationFunction;

// ─── Public types ────────────────────────────────────────────────────────

/// Which aggregation function to apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggFunction {
    Sum,
    Count,
    Min,
    Max,
    Avg,
    DistinctCountHll,
}

impl From<AggFunction> for AggregationFunction {
    fn from(function: AggFunction) -> Self {
        match function {
            AggFunction::Sum => Self::Sum,
            AggFunction::Count => Self::Count,
            AggFunction::Min => Self::Min,
            AggFunction::Max => Self::Max,
            AggFunction::Avg => Self::Avg,
            AggFunction::DistinctCountHll => Self::DistinctCountHll,
        }
    }
}

impl From<AggregationFunction> for AggFunction {
    fn from(function: AggregationFunction) -> Self {
        match function {
            AggregationFunction::Sum => Self::Sum,
            AggregationFunction::Count => Self::Count,
            AggregationFunction::Min => Self::Min,
            AggregationFunction::Max => Self::Max,
            AggregationFunction::Avg => Self::Avg,
            AggregationFunction::DistinctCountHll => Self::DistinctCountHll,
        }
    }
}

/// A single aggregation expression: apply `function` to `column`.
/// For `COUNT(*)`, `column` is `"*"`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AggregateExpr {
    pub column: String,
    pub function: AggFunction,
}

/// An equality predicate: `column = value`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EqualityPredicate {
    pub column: String,
    pub value: String,
}

/// A range predicate on a dimension column with optional lower and upper bounds.
///
/// Either bound may be `None` (unbounded). The `inclusive` flags control
/// whether each bound is inclusive (`>=`/`<=`) or exclusive (`>`/`<`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RangePredicate {
    pub column: String,
    pub lower: Option<String>,
    pub lower_inclusive: bool,
    pub upper: Option<String>,
    pub upper_inclusive: bool,
}

/// An inclusion predicate: `column IN (v1, v2, ...)`.
///
/// Values are the text form of literals of the column's type (see
/// [`typed_literal`]). A value that cannot equal any value of the column
/// matches nothing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InPredicate {
    pub column: String,
    pub values: ValueList,
}

/// The values of an `IN` list.
///
/// A clone shares the list and the sorted forms built from it, so a long list
/// is sorted once per query however many segments are pruned with it.
#[derive(Debug, Clone, Default)]
pub struct ValueList(Arc<ValueListInner>);

#[derive(Debug, Default)]
struct ValueListInner {
    values: Vec<String>,
    by_text: OnceLock<Vec<u32>>,
    by_int: OnceLock<Option<Vec<(i64, u32)>>>,
    by_uint: OnceLock<Option<Vec<(u64, u32)>>>,
    by_double: OnceLock<Option<Vec<(f64, u32)>>>,
    by_float: OnceLock<Option<Vec<(f32, u32)>>>,
}

impl ValueList {
    fn sorted_numbers<T: std::str::FromStr + PartialOrd + Copy>(&self) -> Option<Vec<(T, u32)>> {
        let mut sorted = Vec::with_capacity(self.0.values.len());
        for (position, value) in (0_u32..).zip(&self.0.values) {
            let number = value.parse::<T>().ok()?;
            // A value that does not order against itself (NaN) has no place
            // in a sorted list.
            number.partial_cmp(&number)?;
            sorted.push((number, position));
        }
        sorted.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        Some(sorted)
    }

    fn between<T: PartialOrd>(&self, sorted: &[(T, u32)], min: &T, max: &T) -> Vec<&str> {
        let start = sorted.partition_point(|(value, _)| value < min);
        sorted[start..]
            .iter()
            .take_while(|(value, _)| value <= max)
            .filter_map(|(_, position)| self.0.values.get(*position as usize))
            .map(String::as_str)
            .collect()
    }

    /// The values that lie within a column's `[min, max]`. All of them when a
    /// value cannot be compared with the statistics, which then prove nothing.
    #[must_use]
    pub fn within(&self, stats: &ColumnStats) -> Vec<&str> {
        let all = || self.0.values.iter().map(String::as_str).collect();
        if stats.min.is_nan() || stats.max.is_nan() {
            return all();
        }
        match (&stats.min, &stats.max) {
            (ColumnStatValue::Int64(min), ColumnStatValue::Int64(max)) => self
                .0
                .by_int
                .get_or_init(|| self.sorted_numbers())
                .as_ref()
                .map_or_else(all, |sorted| self.between(sorted, min, max)),
            (ColumnStatValue::UInt64(min), ColumnStatValue::UInt64(max)) => self
                .0
                .by_uint
                .get_or_init(|| self.sorted_numbers())
                .as_ref()
                .map_or_else(all, |sorted| self.between(sorted, min, max)),
            (ColumnStatValue::Float32(min), ColumnStatValue::Float32(max)) => self
                .0
                .by_float
                .get_or_init(|| self.sorted_numbers())
                .as_ref()
                .map_or_else(all, |sorted| self.between(sorted, min, max)),
            (ColumnStatValue::Double(min), ColumnStatValue::Double(max)) => self
                .0
                .by_double
                .get_or_init(|| self.sorted_numbers())
                .as_ref()
                .map_or_else(all, |sorted| self.between(sorted, min, max)),
            (min, max) => {
                let (Some(min), Some(max)) = (min.as_bytes(), max.as_bytes()) else {
                    return all();
                };
                let values = &self.0.values;
                let sorted = self.0.by_text.get_or_init(|| {
                    let mut order: Vec<u32> = (0_u32..).take(values.len()).collect();
                    order.sort_by_key(|&position| values[position as usize].as_str());
                    order
                });
                let text = |position: u32| values[position as usize].as_str();
                let start = sorted.partition_point(|&position| text(position).as_bytes() < min);
                sorted[start..]
                    .iter()
                    .map(|&position| text(position))
                    .take_while(|value| value.as_bytes() <= max)
                    .collect()
            }
        }
    }
}

impl From<Vec<String>> for ValueList {
    fn from(values: Vec<String>) -> Self {
        Self(Arc::new(ValueListInner {
            values,
            ..ValueListInner::default()
        }))
    }
}

impl std::ops::Deref for ValueList {
    type Target = [String];

    fn deref(&self) -> &[String] {
        &self.0.values
    }
}

impl PartialEq for ValueList {
    fn eq(&self, other: &Self) -> bool {
        self.0.values == other.0.values
    }
}

impl Eq for ValueList {}

impl std::hash::Hash for ValueList {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.values.hash(state);
    }
}

/// An exclusion predicate: `column != value` or `column NOT IN (v1, v2, ...)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ExclusionPredicate {
    pub column: String,
    pub values: Vec<String>,
}

/// A pushed-down aggregation request.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AggregationRequest {
    pub group_by: Vec<String>,
    pub aggregates: Vec<AggregateExpr>,
    pub predicates: Vec<EqualityPredicate>,
    pub range_predicates: Vec<RangePredicate>,
    pub in_predicates: Vec<InPredicate>,
    pub exclusion_predicates: Vec<ExclusionPredicate>,
}

// ─── Metadata-only detection ────────────────────────────────────────────

/// Detect a filtered, ungrouped `COUNT(*)` request.
///
/// Returns `true` when the request is `SELECT COUNT(*)` with `=`, `IN` or range
/// predicates, no GROUP BY and no exclusion predicates. Such a count can be read
/// off the segments' indexes without scanning Parquet data.
pub fn is_filtered_count_star(request: &AggregationRequest) -> bool {
    request.group_by.is_empty()
        && (!request.predicates.is_empty()
            || !request.in_predicates.is_empty()
            || !request.range_predicates.is_empty())
        && request.exclusion_predicates.is_empty()
        && request.aggregates.len() == 1
        && request.aggregates[0].function == AggFunction::Count
        && request.aggregates[0].column == "*"
}

// ─── Segment trait ───────────────────────────────────────────────────────

/// What can be asked of one segment's indexes and metadata.
pub trait Segment: Send + Sync {
    /// Whether this segment can fully answer the request from its star-tree.
    fn can_use_index(&self, request: &AggregationRequest) -> bool;
    /// Return the segment's total live row count from metadata, if available.
    ///
    /// Used by the metadata-only `COUNT(*)` path to avoid star-tree or scan
    /// execution entirely. Returns `None` when the count is unavailable
    /// (e.g. the segment doesn't track it), which causes the caller to
    /// fall through to the normal query path.
    fn row_count(&self) -> Option<usize> {
        None
    }

    /// URL or path to the backing Parquet file, if this segment supports
    /// being included in a batched `DataFusion` scan plan.
    ///
    /// Returns `None` for in-memory segments (e.g. `MutableSegment`).
    ///
    /// The returned string is either:
    /// - A local path string (e.g. `/data/tables/foo/seg-1/data.parquet`)
    ///   for local segments, OR
    /// - An S3 URL (e.g. `s3://bucket/tables/foo/seg-1/data.parquet`)
    ///   for segments stored in object storage.
    fn parquet_path(&self) -> Option<String> {
        None
    }

    /// Size of the Parquet file in bytes, if known.
    ///
    /// For local segments this is read from the filesystem at construction.
    /// For S3 segments it is read from the catalog metadata (set at upload
    /// time). Returns `None` when the size is unavailable.
    fn parquet_size_bytes(&self) -> Option<u64> {
        None
    }

    /// Build a composable [`IndexFilter`] for the given request, if possible.
    ///
    /// Returns `Some(filter)` when the segment's indexes can produce a bitmap
    /// of matching row IDs for the request's predicates. The caller can then
    /// use `filter.count()` for `COUNT(*)` or `filter.bitmap()` for row
    /// filtering — without scanning Parquet data.
    ///
    /// The default returns `None`, meaning the segment has no index-based
    /// filter and the caller should fall through to the normal query path.
    fn build_filter(&self, _request: &AggregationRequest) -> Option<Box<dyn IndexFilter>> {
        None
    }

    /// Returns `true` when the segment's cheap indexes (stats, bloom,
    /// inverted) prove zero rows can match — WITHOUT intersecting the
    /// validity bitmap, which is O(dead-row-volume) on upsert tables.
    ///
    /// Used for the prune decision only; the full
    /// `build_filter()` (including validity bitmap) is still used for
    /// query execution.
    fn can_prune(&self, _request: &AggregationRequest) -> bool {
        false
    }
}

// ─── Shared helpers ─────────────────────────────────────────────────────

/// Filter a list of `RecordBatch`es using a validity bitmap.
///
/// Each bit in the bitmap corresponds to a global row index across all
/// batches (batch 0 rows 0..N, batch 1 rows N..N+M, etc.). Only rows
/// whose bit is set are retained. Empty batches are dropped.
///
/// # Positional precondition (FLA-105)
///
/// This filter is POSITIONAL: callers MUST pass `batches` in exactly the
/// row order the bitmap was built against (doc-id order). Batches collected
/// from a multi-partition `DataFusion` scan have NO ordering guarantee and
/// must never be fed to this function — doing so attributes validity bits
/// to the wrong rows and silently corrupts results. `ParquetSegment`
/// instead pushes its validity bitmap into the Parquet reader as a
/// `ParquetAccessPlan`, which selects rows by file position and is immune
/// to batch arrival order.
///
/// Used by `MutableSegment` (batches assembled in strict doc-id order under
/// one buffer read lock).
pub fn filter_batches_by_bitmap(
    batches: &[RecordBatch],
    bitmap: &roaring::RoaringBitmap,
) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::array::BooleanArray;
    use datafusion::arrow::compute::filter_record_batch;

    // Fast path: count total rows and check if bitmap covers all of them.
    let total_rows: u32 = batches
        .iter()
        .map(|b| u32::try_from(b.num_rows()).unwrap_or(u32::MAX))
        .sum();
    if bitmap.len() >= u64::from(total_rows) {
        return Ok(batches.to_vec());
    }

    // Per-batch filtering with fast-path for fully-valid batches.
    let mut result = Vec::with_capacity(batches.len());
    let mut global_offset: u32 = 0;
    for batch in batches {
        let num_rows =
            u32::try_from(batch.num_rows()).context("batch row count exceeds u32::MAX")?;
        let batch_valid = bitmap.range_cardinality(global_offset..(global_offset + num_rows));
        if batch_valid == u64::from(num_rows) {
            result.push(batch.clone());
        } else if batch_valid > 0 {
            let mut keep = vec![false; batch.num_rows()];
            for i in 0..num_rows {
                if bitmap.contains(global_offset + i) {
                    keep[i as usize] = true;
                }
            }
            let bool_array = BooleanArray::from(keep);
            let filtered = filter_record_batch(batch, &bool_array)
                .context("failed to filter batch by validity bitmap")?;
            if filtered.num_rows() > 0 {
                result.push(filtered);
            }
        }
        // batch_valid == 0: skip the entire batch (all rows invalid)
        global_offset += num_rows;
    }
    Ok(result)
}

// ─── Tests ───────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;

    #[test]
    fn aggregation_request_construction() {
        let request = AggregationRequest {
            group_by: vec!["country".to_owned(), "city".to_owned()],
            aggregates: vec![
                AggregateExpr {
                    column: "revenue".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![EqualityPredicate {
                column: "device".to_owned(),
                value: "mobile".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert_eq!(
            request.group_by.len(),
            2,
            "should have two group-by columns"
        );
        assert_eq!(
            request.group_by[0], "country",
            "first group-by should be country"
        );
        assert_eq!(
            request.group_by[1], "city",
            "second group-by should be city"
        );

        assert_eq!(
            request.aggregates.len(),
            2,
            "should have two aggregate expressions"
        );
        assert_eq!(
            request.aggregates[0].column, "revenue",
            "first aggregate column should be revenue"
        );
        assert_eq!(
            request.aggregates[0].function,
            AggFunction::Sum,
            "first aggregate function should be Sum"
        );
        assert_eq!(
            request.aggregates[1].column, "*",
            "second aggregate column should be wildcard"
        );
        assert_eq!(
            request.aggregates[1].function,
            AggFunction::Count,
            "second aggregate function should be Count"
        );

        assert_eq!(request.predicates.len(), 1, "should have one predicate");
        assert_eq!(
            request.predicates[0].column, "device",
            "predicate column should be device"
        );
        assert_eq!(
            request.predicates[0].value, "mobile",
            "predicate value should be mobile"
        );
    }

    #[test]
    fn agg_function_round_trip_to_star_tree_config() {
        let variants = [
            AggFunction::Sum,
            AggFunction::Count,
            AggFunction::Min,
            AggFunction::Max,
            AggFunction::DistinctCountHll,
        ];

        for original in variants {
            let config_func: AggregationFunction = original.into();
            let round_tripped: AggFunction = config_func.into();
            assert_eq!(
                original, round_tripped,
                "AggFunction::{original:?} should survive round-trip through AggregationFunction"
            );
        }
    }

    #[test]
    fn aggregation_function_round_trip_to_agg_function() {
        let variants = [
            AggregationFunction::Sum,
            AggregationFunction::Count,
            AggregationFunction::Min,
            AggregationFunction::Max,
            AggregationFunction::DistinctCountHll,
        ];

        for original in variants {
            let agg_func: AggFunction = original.into();
            let round_tripped: AggregationFunction = agg_func.into();
            assert_eq!(
                original, round_tripped,
                "AggregationFunction::{original:?} should survive round-trip through AggFunction"
            );
        }
    }

    #[test]
    fn agg_function_mapping_correctness() {
        // Verify each variant maps to the expected counterpart.
        assert_eq!(
            AggregationFunction::from(AggFunction::Sum),
            AggregationFunction::Sum
        );
        assert_eq!(
            AggregationFunction::from(AggFunction::Count),
            AggregationFunction::Count
        );
        assert_eq!(
            AggregationFunction::from(AggFunction::Min),
            AggregationFunction::Min
        );
        assert_eq!(
            AggregationFunction::from(AggFunction::Max),
            AggregationFunction::Max
        );
    }

    /// Helper: build a single-column Int64 batch with the given values.
    fn make_bitmap_test_batch(values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("val", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))])
            .expect("test batch construction should not fail")
    }

    #[test]
    fn filter_batches_by_bitmap_all_valid_is_noop() {
        let batches = vec![
            make_bitmap_test_batch(&[10, 20, 30]),
            make_bitmap_test_batch(&[40, 50, 60]),
        ];
        let mut bitmap = roaring::RoaringBitmap::new();
        for i in 0..6_u32 {
            bitmap.insert(i);
        }

        let result = filter_batches_by_bitmap(&batches, &bitmap).expect("filter should succeed");

        assert_eq!(
            result.len(),
            2,
            "all-valid bitmap should return same number of batches"
        );
        assert_eq!(result[0].num_rows(), 3, "first batch should have 3 rows");
        assert_eq!(result[1].num_rows(), 3, "second batch should have 3 rows");
    }

    #[test]
    fn filter_batches_by_bitmap_per_batch_skip() {
        let batches = vec![
            make_bitmap_test_batch(&[1, 2, 3]), // rows 0,1,2
            make_bitmap_test_batch(&[4, 5, 6]), // rows 3,4,5
            make_bitmap_test_batch(&[7, 8, 9]), // rows 6,7,8
        ];
        let mut bitmap = roaring::RoaringBitmap::new();
        // Batch 0: fully valid (0,1,2)
        bitmap.insert(0);
        bitmap.insert(1);
        bitmap.insert(2);
        // Batch 1: partially valid (3,5 but not 4)
        bitmap.insert(3);
        bitmap.insert(5);
        // Batch 2: fully invalid (none of 6,7,8)

        let result = filter_batches_by_bitmap(&batches, &bitmap).expect("filter should succeed");

        assert_eq!(
            result.len(),
            2,
            "should have 2 batches (batch 2 fully invalid, skipped)"
        );
        assert_eq!(
            result[0].num_rows(),
            3,
            "batch 0 fully valid, should have 3 rows"
        );
        assert_eq!(
            result[1].num_rows(),
            2,
            "batch 1 partially valid, should have 2 rows"
        );

        // Verify the filtered values in batch 1 are [4, 6] (rows 3 and 5).
        let vals = result[1]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("column should be Int64Array");
        assert_eq!(vals.value(0), 4, "first kept row should be 4");
        assert_eq!(vals.value(1), 6, "second kept row should be 6");
    }

    #[test]
    fn filter_batches_by_bitmap_empty_bitmap_returns_empty() {
        let batches = vec![make_bitmap_test_batch(&[1, 2, 3])];
        let bitmap = roaring::RoaringBitmap::new();

        let result = filter_batches_by_bitmap(&batches, &bitmap).expect("filter should succeed");

        assert!(
            result.is_empty(),
            "empty bitmap should produce empty result"
        );
    }
}
