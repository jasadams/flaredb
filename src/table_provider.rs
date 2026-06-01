use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ToDFSchema;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetAccessPlan;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::scalar::ScalarValue;
use roaring::RoaringBitmap;

use datafusion::parquet::bloom_filter::Sbbf;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};

use crate::inverted_index::{INVERTED_INDEX_FILENAME, InvertedIndex};

/// A `DataFusion` [`TableProvider`] backed by one or more Parquet segment files.
///
/// Each segment is an immutable Parquet file produced by the segment writer.
/// `SegmentTable` presents all segments as a single logical table, with
/// `DataFusion` handling projection pushdown, filter pushdown, and parallel
/// scanning across segments.
pub struct SegmentTable {
    schema: SchemaRef,
    segment_paths: Vec<PathBuf>,
    bloom_filter_columns: Vec<String>,
    inverted_indexes: HashMap<PathBuf, Arc<InvertedIndex>>,
}

impl fmt::Debug for SegmentTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentTable")
            .field("schema", &self.schema)
            .field("segment_count", &self.segment_paths.len())
            .field("segment_paths", &self.segment_paths)
            .field("bloom_filter_columns", &self.bloom_filter_columns)
            .field("inverted_index_count", &self.inverted_indexes.len())
            .finish()
    }
}

impl SegmentTable {
    /// Create a new `SegmentTable` from the table schema, paths to segment
    /// Parquet files, the list of columns that have bloom filters for
    /// segment-level pruning, and pre-loaded inverted indexes keyed by
    /// `data.parquet` path.
    pub const fn new(
        schema: SchemaRef,
        segment_paths: Vec<PathBuf>,
        bloom_filter_columns: Vec<String>,
        inverted_indexes: HashMap<PathBuf, Arc<InvertedIndex>>,
    ) -> Self {
        Self {
            schema,
            segment_paths,
            bloom_filter_columns,
            inverted_indexes,
        }
    }
}

#[async_trait]
impl TableProvider for SegmentTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        // Parquet's row-group and page-level statistics allow inexact pruning
        // of data that does not match filter predicates. We report `Inexact`
        // so DataFusion still applies a final filter operator above the scan,
        // but passes the predicates down to enable row-group/page skipping.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        // If there are no segments, return an empty plan with the projected schema.
        if self.segment_paths.is_empty() {
            let projected_schema = match projection {
                Some(indices) => Arc::new(self.schema.project(indices)?),
                None => Arc::clone(&self.schema),
            };
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }

        // Extract equality predicates (column = 'literal') from the filters
        // for inverted index segment pruning.
        let equality_predicates = extract_equality_predicates(filters);

        // Determine which segments survive inverted-index pruning.
        // Each surviving segment carries an optional bitmap of matching row positions.
        let surviving_segments: Vec<(PathBuf, Option<RoaringBitmap>)> =
            if equality_predicates.is_empty() {
                self.segment_paths
                    .iter()
                    .map(|p| (p.clone(), None))
                    .collect()
            } else {
                prune_segments_with_inverted_index(
                    &self.segment_paths,
                    &equality_predicates,
                    &self.inverted_indexes,
                )
            };

        // Preserve original segment ordering for deterministic query plans.
        let surviving_paths: Vec<PathBuf> =
            surviving_segments.iter().map(|(p, _)| p.clone()).collect();

        // Build a map from path to bitmap so we can look up bitmaps after
        // bloom filter pruning (which operates on paths only).
        let bitmap_map: HashMap<PathBuf, Option<RoaringBitmap>> =
            surviving_segments.into_iter().collect();

        // Apply bloom filter pruning on surviving segments.
        let surviving_paths =
            if !self.bloom_filter_columns.is_empty() && !equality_predicates.is_empty() {
                prune_segments_with_bloom_filter(
                    &surviving_paths,
                    &equality_predicates,
                    &self.bloom_filter_columns,
                )
            } else {
                surviving_paths
            };

        // All segments were pruned — no rows can match.
        if surviving_paths.is_empty() {
            let projected_schema = match projection {
                Some(indices) => Arc::new(self.schema.project(indices)?),
                None => Arc::clone(&self.schema),
            };
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }

        // Convert logical filter expressions to a single physical predicate
        // that the Parquet reader can use for row-group and page pruning.
        let predicate = if filters.is_empty() {
            None
        } else {
            let df_schema = self.schema.clone().to_dfschema_ref()?;
            let physical_exprs = filters
                .iter()
                .map(|expr| {
                    datafusion::physical_expr::create_physical_expr(
                        expr,
                        &df_schema,
                        state.execution_props(),
                    )
                })
                .collect::<datafusion::common::Result<Vec<_>>>()?;

            // Conjoin all predicates with AND.
            Some(datafusion::physical_expr::conjunction(physical_exprs))
        };

        // Build a ParquetSource with the table schema and optional predicate.
        let mut source = ParquetSource::new(Arc::clone(&self.schema));
        if let Some(pred) = predicate {
            source = source.with_predicate(pred);
        }

        // Build a FileScanConfig with one file group per segment. Each segment
        // file becomes its own partition, enabling parallel reads.
        let mut builder =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source));

        for path in &surviving_paths {
            let path_str = path.to_str().ok_or_else(|| {
                datafusion::common::DataFusionError::Execution(format!(
                    "segment path is not valid UTF-8: {}",
                    path.display()
                ))
            })?;

            let file_size = std::fs::metadata(path)
                .map_err(|e| {
                    datafusion::common::DataFusionError::Execution(format!(
                        "failed to read metadata for segment file {}: {e}",
                        path.display()
                    ))
                })?
                .len();

            let mut file = PartitionedFile::new(path_str, file_size);

            // If the inverted index produced a match bitmap for this segment,
            // use it to build a ParquetAccessPlan that skips row groups with
            // zero matching rows.
            if let Some(Some(bitmap)) = bitmap_map.get(path)
                && let Some(access_plan) = build_access_plan_from_bitmap(path, bitmap)
            {
                file = file.with_extensions(Arc::new(access_plan));
            }

            builder = builder.with_file(file);
        }

        // Apply projection pushdown.
        if let Some(indices) = projection {
            builder = builder.with_projection_indices(Some(indices.clone()))?;
        }

        // Apply limit pushdown.
        builder = builder.with_limit(limit);

        let config = builder.build();
        Ok(DataSourceExec::from_data_source(config))
    }
}

// ---------------------------------------------------------------------------
// Inverted index pre-loading
// ---------------------------------------------------------------------------

/// Load inverted indexes from disk for the given segment `data.parquet` paths.
///
/// For each path, checks whether an `inverted.idx` file exists in the parent
/// (segment) directory and deserializes it into memory. Segments without an
/// inverted index are silently skipped (they simply won't appear in the map).
///
/// This is the standalone, non-caching variant. For the cached version used by
/// `OlapSchema`, see `OlapSchema::load_inverted_indexes`.
pub fn load_inverted_indexes(segment_paths: &[PathBuf]) -> HashMap<PathBuf, Arc<InvertedIndex>> {
    let mut result = HashMap::with_capacity(segment_paths.len());
    for path in segment_paths {
        let Some(segment_dir) = path.parent() else {
            continue;
        };
        let idx_path = segment_dir.join(INVERTED_INDEX_FILENAME);
        if !idx_path.exists() {
            continue;
        }
        let idx = (|| -> anyhow::Result<InvertedIndex> {
            let mut f = std::fs::File::open(&idx_path)?;
            InvertedIndex::read_from(&mut f)
        })();
        match idx {
            Ok(idx) => {
                result.insert(path.clone(), Arc::new(idx));
            }
            Err(e) => {
                tracing::warn!(
                    "failed to load inverted index from {}: {e:#}",
                    idx_path.display()
                );
            }
        }
    }
    result
}

// ---------------------------------------------------------------------------
// Inverted index helpers
// ---------------------------------------------------------------------------

/// Extract equality predicates (`column = 'literal'`) from `DataFusion` filter
/// expressions. Only simple `col = scalar_string` patterns are recognized.
///
/// Returns a list of `(column_name, literal_value)` pairs.
fn extract_equality_predicates(filters: &[Expr]) -> Vec<(String, String)> {
    let mut predicates = Vec::new();
    for filter in filters {
        collect_equality_predicates(filter, &mut predicates);
    }
    predicates
}

/// Recursively walk an expression tree collecting `column = literal` pairs.
///
/// Handles AND conjunctions (both explicit `BinaryExpr { op: And }` and
/// `DataFusion`'s `Expr::and()` flattening), so that compound predicates like
/// `country = 'US' AND city = 'NYC'` produce two entries.
fn collect_equality_predicates(expr: &Expr, out: &mut Vec<(String, String)>) {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            collect_equality_predicates(&binary.left, out);
            collect_equality_predicates(&binary.right, out);
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            // column = literal
            if let (Expr::Column(col), Expr::Literal(scalar, _)) =
                (binary.left.as_ref(), binary.right.as_ref())
                && let Some(s) = scalar_to_string(scalar)
            {
                out.push((col.name().to_owned(), s));
            }
            // literal = column (commutative)
            if let (Expr::Literal(scalar, _), Expr::Column(col)) =
                (binary.left.as_ref(), binary.right.as_ref())
                && let Some(s) = scalar_to_string(scalar)
            {
                out.push((col.name().to_owned(), s));
            }
        }
        _ => {}
    }
}

/// Convert a `ScalarValue` to its string representation for inverted index
/// lookup. Returns `None` for null values or unsupported types.
fn scalar_to_string(scalar: &ScalarValue) -> Option<String> {
    match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::Utf8View(Some(s))
        | ScalarValue::LargeUtf8(Some(s)) => Some(s.clone()),
        ScalarValue::Int8(Some(v)) => Some(v.to_string()),
        ScalarValue::Int16(Some(v)) => Some(v.to_string()),
        ScalarValue::Int32(Some(v)) => Some(v.to_string()),
        ScalarValue::Int64(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt8(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt16(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt32(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt64(Some(v)) => Some(v.to_string()),
        ScalarValue::Float32(Some(v)) => Some(v.to_string()),
        ScalarValue::Float64(Some(v)) => Some(v.to_string()),
        _ => None,
    }
}

/// Prune segment paths using pre-loaded inverted indexes.
///
/// For each segment, looks up the inverted index from `inverted_indexes`.
/// Segments without a pre-loaded index are always included (no pruning
/// possible). Segments with zero matching rows are excluded.
///
/// Returns `(path, Option<RoaringBitmap>)` pairs where the bitmap is:
/// - `Some(bitmap)` when the inverted index produced a non-empty match bitmap
/// - `None` when no inverted index is available, the predicates don't match
///   indexed columns, or an error occurred (scan all row groups)
fn prune_segments_with_inverted_index(
    segment_paths: &[PathBuf],
    equality_predicates: &[(String, String)],
    inverted_indexes: &HashMap<PathBuf, Arc<InvertedIndex>>,
) -> Vec<(PathBuf, Option<RoaringBitmap>)> {
    let mut surviving = Vec::with_capacity(segment_paths.len());

    for path in segment_paths {
        let Some(index) = inverted_indexes.get(path) else {
            surviving.push((path.clone(), None));
            continue;
        };

        // Build predicate refs for the matching_rows call.
        let pred_refs: Vec<(&str, &str)> = equality_predicates
            .iter()
            .map(|(c, v)| (c.as_str(), v.as_str()))
            .collect();

        let segment_dir = path
            .parent()
            .map_or_else(|| path.display().to_string(), |d| d.display().to_string());

        match index.matching_rows(&pred_refs) {
            Some(bitmap) if bitmap.is_empty() => {
                // No rows match — prune this segment.
                tracing::debug!("inverted index pruned segment {segment_dir} (zero matching rows)",);
            }
            Some(bitmap) => {
                tracing::debug!(
                    "inverted index: segment {segment_dir} has {} matching rows",
                    bitmap.len()
                );
                surviving.push((path.clone(), Some(bitmap)));
            }
            None => {
                // Predicate references a column not in the index — cannot
                // prune, include the segment.
                surviving.push((path.clone(), None));
            }
        }
    }

    surviving
}

/// Build a [`ParquetAccessPlan`] from an inverted index match bitmap.
///
/// Reads the Parquet file's metadata to determine row group boundaries, then
/// checks whether any bitmap positions fall within each row group. Row groups
/// with zero matching rows are marked as skipped.
///
/// Returns `None` if the Parquet metadata cannot be read (safe fallback — the
/// segment will be scanned in full).
fn build_access_plan_from_bitmap(
    path: &std::path::Path,
    bitmap: &RoaringBitmap,
) -> Option<ParquetAccessPlan> {
    let file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) => {
            tracing::debug!(
                "access plan: failed to open {} for row group metadata — scanning all row groups: {e}",
                path.display()
            );
            return None;
        }
    };

    let reader = match SerializedFileReader::new(file) {
        Ok(r) => r,
        Err(e) => {
            tracing::debug!(
                "access plan: failed to read Parquet metadata for {} — scanning all row groups: {e}",
                path.display()
            );
            return None;
        }
    };

    let metadata = reader.metadata();
    let num_row_groups = metadata.num_row_groups();

    if num_row_groups == 0 {
        return None;
    }

    let mut access_plan = ParquetAccessPlan::new_all(num_row_groups);
    let mut skipped_count: usize = 0;
    let mut row_offset: u64 = 0;

    for rg_idx in 0..num_row_groups {
        let rg_meta = metadata.row_group(rg_idx);
        let rg_num_rows_i64 = rg_meta.num_rows();
        if rg_num_rows_i64 < 0 {
            tracing::debug!(
                "access plan: unexpected negative row count {} in {} row group {} — scanning all row groups",
                rg_num_rows_i64,
                path.display(),
                rg_idx
            );
            return None;
        }
        let rg_num_rows = rg_num_rows_i64.cast_unsigned();
        let rg_end = row_offset + rg_num_rows;

        // RoaringBitmap stores u32 values, so cap at u32::MAX.
        let start_u32 = u32::try_from(row_offset).unwrap_or(u32::MAX);
        let end_u32 = u32::try_from(rg_end).unwrap_or(u32::MAX);

        let has_match = if start_u32 < end_u32 {
            bitmap.range_cardinality(start_u32..end_u32) > 0
        } else {
            // If both are u32::MAX (overflow), we cannot safely prune —
            // conservatively assume there are matches.
            true
        };

        if !has_match {
            access_plan.skip(rg_idx);
            skipped_count += 1;
        }

        row_offset = rg_end;
    }

    if skipped_count > 0 {
        let segment_dir = path
            .parent()
            .map_or_else(|| path.display().to_string(), |d| d.display().to_string());
        tracing::debug!(
            "inverted index access plan: skipping {skipped_count}/{num_row_groups} row groups for segment {}",
            segment_dir
        );
    }

    Some(access_plan)
}

// ---------------------------------------------------------------------------
// Bloom filter helpers
// ---------------------------------------------------------------------------

/// Prune segment paths using Parquet bloom filters.
///
/// For each segment, opens the Parquet file and checks bloom filters on columns
/// that are configured for bloom filtering. If ALL row groups in a segment
/// report "definitely not present" for ANY predicate column's value, the segment
/// is pruned from the result.
///
/// Only predicates whose column name appears in `bloom_filter_columns` are
/// checked. Segments where the bloom filter cannot be read (missing file,
/// no bloom filter for the column, I/O error) are always included — bloom
/// filter pruning is strictly an optimization, never a correctness gate.
fn prune_segments_with_bloom_filter(
    segment_paths: &[PathBuf],
    equality_predicates: &[(String, String)],
    bloom_filter_columns: &[String],
) -> Vec<PathBuf> {
    let mut surviving = Vec::with_capacity(segment_paths.len());

    // Pre-filter predicates to only those whose column has bloom filters.
    let relevant_predicates: Vec<&(String, String)> = equality_predicates
        .iter()
        .filter(|(col, _)| bloom_filter_columns.contains(col))
        .collect();

    if relevant_predicates.is_empty() {
        // No predicates target bloom-filter-enabled columns — include all.
        return segment_paths.to_vec();
    }

    for path in segment_paths {
        if should_prune_segment_via_bloom(path, &relevant_predicates) {
            let segment_dir = path
                .parent()
                .map_or_else(|| path.display().to_string(), |d| d.display().to_string());
            tracing::debug!(
                "bloom filter pruned segment {} (value definitely absent)",
                segment_dir
            );
        } else {
            surviving.push(path.clone());
        }
    }

    surviving
}

/// Check whether a single segment can be pruned based on bloom filters.
///
/// Returns `true` if the segment should be pruned (i.e., at least one predicate
/// column's value is definitively absent from ALL row groups). Returns `false`
/// if the segment should be kept (value might be present, or an error occurred).
fn should_prune_segment_via_bloom(
    path: &std::path::Path,
    relevant_predicates: &[&(String, String)],
) -> bool {
    let file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) => {
            tracing::debug!(
                "bloom filter: failed to open {} — including segment: {e}",
                path.display()
            );
            return false;
        }
    };

    let reader = match SerializedFileReader::new(file) {
        Ok(r) => r,
        Err(e) => {
            tracing::debug!(
                "bloom filter: failed to read Parquet metadata for {} — including segment: {e}",
                path.display()
            );
            return false;
        }
    };

    let metadata = reader.metadata();
    let num_row_groups = metadata.num_row_groups();

    if num_row_groups == 0 {
        return false;
    }

    // Open a file handle once for bloom filter reads across all row groups.
    let bloom_file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) => {
            tracing::debug!(
                "bloom filter: failed to open {} for bloom reads: {e}",
                path.display()
            );
            return false;
        }
    };

    // For the segment to be pruned, we need at least one predicate column
    // where the value is absent from ALL row groups.
    for (col_name, value) in relevant_predicates {
        if is_value_absent_from_all_row_groups(&bloom_file, path, metadata, col_name, value) {
            return true;
        }
    }

    false
}

/// Check if a value is definitively absent from all row groups for a given column.
///
/// Returns `true` only if every row group's bloom filter reports the value as
/// absent. If any row group lacks a bloom filter for the column, or if any
/// error occurs reading a bloom filter, returns `false` (safe fallback).
fn is_value_absent_from_all_row_groups(
    file: &std::fs::File,
    path: &std::path::Path,
    metadata: &datafusion::parquet::file::metadata::ParquetMetaData,
    col_name: &str,
    value: &str,
) -> bool {
    for rg_idx in 0..metadata.num_row_groups() {
        let rg_meta = metadata.row_group(rg_idx);

        // Find the column index for the target column name.
        let col_idx = (0..rg_meta.num_columns())
            .find(|&i| rg_meta.column(i).column_descr().name() == col_name);

        let Some(col_idx) = col_idx else {
            return false;
        };

        let col_meta = rg_meta.column(col_idx);

        let sbbf = match Sbbf::read_from_column_chunk(col_meta, file) {
            Ok(Some(sbbf)) => sbbf,
            Ok(None) => {
                return false;
            }
            Err(e) => {
                tracing::debug!(
                    "bloom filter: error reading bloom filter for column '{}' in {} row group {rg_idx}: {e}",
                    col_name,
                    path.display()
                );
                return false;
            }
        };

        if sbbf.check(value.as_bytes()) {
            return false;
        }
    }

    true
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::write_segment;
    use datafusion::prelude::*;
    use tempfile::TempDir;

    /// Helper: create a small CSV file with the given rows and return its path.
    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    #[tokio::test]
    async fn scan_two_segments_returns_all_rows() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        // Create two CSV files with different data but the same schema.
        let csv1 = write_csv(
            &csv_dir,
            "batch1.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        let csv2 = write_csv(
            &csv_dir,
            "batch2.csv",
            "city,country,population\nLondon,UK,8982000\nParis,France,2161000\nBerlin,Germany,3645000\n",
        );

        // Write two segments using the segment writer.
        let (schema1, meta1) = write_segment(&csv1, "test_table", &data_dir, None, None, None)
            .await
            .expect("write_segment for batch1 should succeed");
        let (schema2, meta2) = write_segment(&csv2, "test_table", &data_dir, None, None, None)
            .await
            .expect("write_segment for batch2 should succeed");

        // Schemas from both CSV files should match.
        assert_eq!(
            schema1, schema2,
            "both segments should produce the same schema"
        );

        // Collect segment Parquet paths.
        let seg1_path = data_dir
            .join("tables")
            .join("test_table")
            .join(&meta1.id)
            .join("data.parquet");
        let seg2_path = data_dir
            .join("tables")
            .join("test_table")
            .join(&meta2.id)
            .join("data.parquet");

        // Create a SegmentTable and register it with DataFusion.
        let segment_table =
            SegmentTable::new(schema1, vec![seg1_path, seg2_path], vec![], HashMap::new());
        let ctx = SessionContext::new();
        ctx.register_table("test_table", Arc::new(segment_table))
            .expect("register_table should succeed");

        // Query: COUNT(*) should return 5 (2 + 3 rows).
        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM test_table")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        assert_eq!(results.len(), 1, "should have one result batch");
        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(
            count_col.value(0),
            5,
            "COUNT(*) should return 5 (2 + 3 rows from two segments)"
        );
    }

    #[tokio::test]
    async fn scan_with_projection_pushdown() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        let csv = write_csv(
            &csv_dir,
            "cities.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );

        let (schema, meta) = write_segment(&csv, "proj_test", &data_dir, None, None, None)
            .await
            .expect("write_segment should succeed");

        let seg_path = data_dir
            .join("tables")
            .join("proj_test")
            .join(&meta.id)
            .join("data.parquet");

        let segment_table = SegmentTable::new(schema, vec![seg_path], vec![], HashMap::new());
        let ctx = SessionContext::new();
        ctx.register_table("proj_test", Arc::new(segment_table))
            .expect("register_table should succeed");

        // Select only the "city" column — projection pushdown should apply.
        let df = ctx
            .sql("SELECT city FROM proj_test")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        // Verify only one column in the output.
        assert_eq!(
            results[0].num_columns(),
            1,
            "projected result should have exactly one column"
        );
        assert_eq!(
            results[0].schema().field(0).name(),
            "city",
            "projected column should be 'city'"
        );

        // Verify all rows are present.
        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(row_count, 2, "should return 2 rows");
    }

    #[tokio::test]
    async fn scan_with_filter_pushdown() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        let csv = write_csv(
            &csv_dir,
            "cities.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\nShanghai,China,24870000\n",
        );

        let (schema, meta) = write_segment(&csv, "filter_test", &data_dir, None, None, None)
            .await
            .expect("write_segment should succeed");

        let seg_path = data_dir
            .join("tables")
            .join("filter_test")
            .join(&meta.id)
            .join("data.parquet");

        let segment_table = SegmentTable::new(schema, vec![seg_path], vec![], HashMap::new());
        let ctx = SessionContext::new();
        ctx.register_table("filter_test", Arc::new(segment_table))
            .expect("register_table should succeed");

        // Filter: only rows where population > 12_000_000.
        let df = ctx
            .sql("SELECT city, population FROM filter_test WHERE population > 12000000")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            row_count, 2,
            "only Tokyo (13960000) and Shanghai (24870000) should match"
        );
    }

    #[tokio::test]
    async fn scan_empty_segments_returns_empty() {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));

        let segment_table = SegmentTable::new(schema, vec![], vec![], HashMap::new());
        let ctx = SessionContext::new();
        ctx.register_table("empty_table", Arc::new(segment_table))
            .expect("register_table should succeed");

        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM empty_table")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(count_col.value(0), 0, "empty table should have 0 rows");
    }

    #[tokio::test]
    async fn scan_multi_segment_with_filter_across_segments() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        // Segment 1: cities in Asia.
        let csv1 = write_csv(
            &csv_dir,
            "asia.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        // Segment 2: cities in Europe.
        let csv2 = write_csv(
            &csv_dir,
            "europe.csv",
            "city,country,population\nLondon,UK,8982000\nParis,France,2161000\n",
        );

        let (schema, meta1) = write_segment(&csv1, "multi_test", &data_dir, None, None, None)
            .await
            .expect("write_segment should succeed");
        let (_schema2, meta2) = write_segment(&csv2, "multi_test", &data_dir, None, None, None)
            .await
            .expect("write_segment should succeed");

        let seg1_path = data_dir
            .join("tables")
            .join("multi_test")
            .join(&meta1.id)
            .join("data.parquet");
        let seg2_path = data_dir
            .join("tables")
            .join("multi_test")
            .join(&meta2.id)
            .join("data.parquet");

        let segment_table =
            SegmentTable::new(schema, vec![seg1_path, seg2_path], vec![], HashMap::new());
        let ctx = SessionContext::new();
        ctx.register_table("multi_test", Arc::new(segment_table))
            .expect("register_table should succeed");

        // Filter across both segments: country = 'Japan' should match only
        // Tokyo from segment 1.
        let df = ctx
            .sql("SELECT city FROM multi_test WHERE country = 'Japan'")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(row_count, 1, "only Tokyo should match country = 'Japan'");

        // Verify the value.
        let city_col = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("city column should be StringArray");
        assert_eq!(city_col.value(0), "Tokyo");
    }
}
