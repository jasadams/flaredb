use std::any::Any;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Statistics;
use datafusion::common::ToDFSchema;
use datafusion::common::stats::Precision;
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

use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::file::metadata::ParquetMetaData;

use crate::parquet_metadata_cache::{CachedParquetFileReaderFactory, ParquetMetadataCache};
use crate::parquet_segment::ParquetSegment;
use crate::segment_query::Segment;

/// A `DataFusion` [`TableProvider`] backed by one or more Parquet segment files.
///
/// Each segment is an immutable Parquet file produced by the segment writer.
/// `SegmentTable` presents all segments as a single logical table, with
/// `DataFusion` handling projection pushdown, filter pushdown, and parallel
/// scanning across segments.
///
/// Index-based pruning (bloom filters, inverted indexes) is delegated to
/// each segment's own [`Segment`] trait methods, keeping the table provider
/// free from standalone pruning logic.
pub struct SegmentTable {
    schema: SchemaRef,
    segments: Vec<Arc<ParquetSegment>>,
    parquet_metadata_cache: Arc<ParquetMetadataCache>,
}

impl fmt::Debug for SegmentTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentTable")
            .field("schema", &self.schema)
            .field("segment_count", &self.segments.len())
            .finish_non_exhaustive()
    }
}

impl SegmentTable {
    /// Create a new `SegmentTable` from the table schema, a list of
    /// `ParquetSegment`s, and a shared Parquet metadata cache.
    pub const fn new(
        schema: SchemaRef,
        segments: Vec<Arc<ParquetSegment>>,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Self {
        Self {
            schema,
            segments,
            parquet_metadata_cache,
        }
    }
}

#[allow(clippy::too_many_lines)]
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
        let t_scan_total = std::time::Instant::now();

        tracing::debug!(
            target: "query_profile",
            segments = self.segments.len(),
            filters = filters.len(),
            ?limit,
            "SegmentTable::scan",
        );

        // If there are no segments, return an empty plan with the projected schema.
        if self.segments.is_empty() {
            let projected_schema = match projection {
                Some(indices) => Arc::new(self.schema.project(indices)?),
                None => Arc::clone(&self.schema),
            };
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }

        // Extract equality predicates (column = 'literal') from the filters
        // for index-based segment pruning via build_filter().
        let equality_predicates = extract_equality_predicates(filters);

        // Build a minimal AggregationRequest from the equality predicates so
        // we can route all index checks through build_filter(). Stats, bloom,
        // and inverted index pruning all happen inside build_filter().
        let filter_request = crate::segment_query::AggregationRequest {
            group_by: vec![],
            aggregates: vec![],
            predicates: equality_predicates
                .iter()
                .map(|(c, v)| crate::segment_query::EqualityPredicate {
                    column: c.clone(),
                    value: v.clone(),
                })
                .collect(),
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        // Prune via build_filter(): stats, bloom, and inverted index checks
        // are all handled inside each segment's build_filter() implementation.
        // Each surviving segment carries an optional bitmap of matching row
        // positions from the inverted index.
        let t_prune = std::time::Instant::now();
        let total_segments = self.segments.len();
        // (url_or_path, size_bytes, bitmap)
        let surviving: Vec<(String, u64, Option<RoaringBitmap>)> = self
            .segments
            .iter()
            .filter_map(|seg| {
                let url = seg.parquet_path()?;
                let size = seg.parquet_size_bytes().unwrap_or(0);
                // A segment that has a parquet_path() should always have a
                // non-zero size. Zero here means the catalog metadata is
                // missing size_bytes for an S3 segment, or the local fs stat
                // failed — either way it is a bug worth catching early.
                debug_assert!(
                    size > 0,
                    "parquet_size_bytes() returned None/0 for a segment that returned \
                     Some from parquet_path() — check catalog size_bytes field"
                );
                if !filter_request.predicates.is_empty()
                    && let Some(filter) = seg.build_filter(&filter_request)
                {
                    let bitmap = filter.bitmap();
                    // If the filter produces an empty bitmap, prune this segment.
                    if let Some(ref bm) = bitmap
                        && bm.is_empty()
                    {
                        return None;
                    }
                    return Some((url, size, bitmap));
                }
                Some((url, size, None))
            })
            .collect();
        let prune_us = t_prune.elapsed().as_micros();
        let after_prune = surviving.len();

        // All segments were pruned — no rows can match.
        if surviving.is_empty() {
            let projected_schema = match projection {
                Some(indices) => Arc::new(self.schema.project(indices)?),
                None => Arc::clone(&self.schema),
            };
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }

        // Compute row-count statistics from segment metadata so DataFusion
        // can optimise COUNT(*) without scanning.  When no filters are
        // applied, all segments survive pruning so we can sum directly.
        let total_rows: Option<usize> = self.segments.iter().try_fold(0usize, |acc, seg| {
            seg.row_count().and_then(|n| acc.checked_add(n))
        });

        let t_plan = std::time::Instant::now();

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

        // Detect whether any surviving segment is S3-backed.
        let has_remote_segments = surviving.iter().any(|(url, _, _)| url.starts_with("s3://"));

        // Determine the ObjectStoreUrl for the scan. When segments are a mix
        // of local and remote this is a configuration error (not expected in
        // normal operation) — remote segments are an all-or-nothing deployment
        // decision per table. Use the first segment's URL to decide.
        let object_store_url = if has_remote_segments {
            object_store_url_for_url(surviving.first().map_or("", |(url, _, _)| url.as_str()))?
        } else {
            ObjectStoreUrl::local_filesystem()
        };

        if has_remote_segments {
            // For S3-backed segments, skip the metadata cache reader factory.
            // DataFusion uses the registered S3 object store directly.
            // The metadata cache optimization can be extended to S3 in a
            // future ticket (FLA-109 or similar).
        } else {
            // Wire the metadata cache as the file reader factory so footer reads
            // are served from the in-process LRU on all queries after the first.
            // Clone the store so it is available both for the factory and for the
            // access-plan builder below — planning pre-warms the cache so that
            // execution's get_metadata call always gets a hit.
            let store = state
                .runtime_env()
                .object_store(ObjectStoreUrl::local_filesystem())?;
            let factory = CachedParquetFileReaderFactory::new(
                Arc::clone(&self.parquet_metadata_cache),
                Arc::clone(&store),
            );
            source = source.with_parquet_file_reader_factory(Arc::new(factory));
        }

        // Build a FileScanConfig with one file group per segment. Each segment
        // file becomes its own partition, enabling parallel reads.
        let mut builder = FileScanConfigBuilder::new(object_store_url.clone(), Arc::new(source));

        for (url, file_size, bitmap) in &surviving {
            // For local paths, strip the leading "/" so the object store path
            // doesn't double up the slash. For S3 URLs, strip the
            // "s3://bucket/" prefix — the object store path is relative to
            // the bucket root.
            let obj_path = url_to_object_store_path(url);
            let mut file = PartitionedFile::new(obj_path, *file_size);

            // If the inverted index produced a match bitmap for this segment,
            // and the segment is local, load metadata from the cache
            // (pre-warming it for execution) and build a ParquetAccessPlan
            // that skips row groups with zero matches.
            // For S3 segments we skip this optimization (metadata not cached).
            if let Some(bm) = bitmap
                && !has_remote_segments
            {
                let local_path = Path::new(url);
                let store = state
                    .runtime_env()
                    .object_store(ObjectStoreUrl::local_filesystem())?;
                let metadata = self
                    .parquet_metadata_cache
                    .get_or_load(&store, local_path)
                    .await
                    .map_err(|e| {
                        datafusion::common::DataFusionError::Execution(format!(
                            "load parquet metadata for {url}: {e}"
                        ))
                    })?;
                if let Some(access_plan) = build_access_plan_from_bitmap(&metadata, bm) {
                    file = file.with_extensions(Arc::new(access_plan));
                }
            }

            builder = builder.with_file(file);
        }

        // Apply projection pushdown.
        if let Some(indices) = projection {
            builder = builder.with_projection_indices(Some(indices.clone()))?;
        }

        // Apply limit pushdown.
        builder = builder.with_limit(limit);

        // Provide row-count statistics so DataFusion's AggregateStatistics
        // physical optimiser can replace COUNT(*) with a constant.
        // Exact when no filters are applied; inexact otherwise (pruning may
        // have removed rows).
        if let Some(n) = total_rows {
            let num_rows = if filters.is_empty() {
                Precision::Exact(n)
            } else {
                Precision::Inexact(n)
            };
            let col_stats = vec![
                datafusion::common::ColumnStatistics::new_unknown();
                self.schema.fields().len()
            ];
            builder = builder.with_statistics(Statistics {
                num_rows,
                total_byte_size: Precision::Absent,
                column_statistics: col_stats,
            });
        }

        let config = builder.build();
        let plan_us = t_plan.elapsed().as_micros();

        tracing::debug!(
            target: "query_profile",
            total_segments,
            after_prune,
            prune_us,
            plan_us,
            total_us = t_scan_total.elapsed().as_micros(),
            predicates = equality_predicates.len(),
            "TableProvider::scan pruning",
        );

        Ok(DataSourceExec::from_data_source(config))
    }
}

// ---------------------------------------------------------------------------
// Filter extraction helpers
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

/// Build a [`ParquetAccessPlan`] from a bitmap of global row positions
/// (inverted-index matches, or upsert validity bits).
///
/// Uses pre-loaded Parquet metadata to determine row group boundaries, then
/// checks whether any bitmap positions fall within each row group. Row groups
/// with zero matching rows are marked as skipped; partially-matching row
/// groups get a `RowSelection` so the reader emits exactly the bitmap's rows.
///
/// For well-formed metadata where every row offset fits in `u32`, the
/// returned plan selects exactly the bitmap positions, so it is safe to use
/// as a correctness filter (upsert validity), not just as a pruning
/// optimization. Callers relying on exactness must ensure the file's total
/// row count fits in `u32` — row groups past `u32::MAX` rows are
/// conservatively scanned in full.
///
/// Returns `None` when no plan can be built (zero row groups, or malformed
/// metadata reporting a negative row count).
pub(crate) fn build_access_plan_from_bitmap(
    metadata: &ParquetMetaData,
    bitmap: &RoaringBitmap,
) -> Option<ParquetAccessPlan> {
    let num_row_groups = metadata.num_row_groups();

    if num_row_groups == 0 {
        return None;
    }

    let mut access_plan = ParquetAccessPlan::new_all(num_row_groups);
    let mut skipped_count: usize = 0;
    let mut selection_count: usize = 0;
    let mut total_selected_rows: u64 = 0;
    let mut total_rg_rows: u64 = 0;
    let mut row_offset: u64 = 0;

    for rg_idx in 0..num_row_groups {
        let rg_meta = metadata.row_group(rg_idx);
        let rg_num_rows_i64 = rg_meta.num_rows();
        if rg_num_rows_i64 < 0 {
            tracing::debug!(
                "access plan: unexpected negative row count {} in row group {} — skipping access plan",
                rg_num_rows_i64,
                rg_idx
            );
            return None;
        }
        let rg_num_rows = rg_num_rows_i64.cast_unsigned();
        let rg_end = row_offset + rg_num_rows;

        // RoaringBitmap stores u32 values, so cap at u32::MAX.
        let start_u32 = u32::try_from(row_offset).unwrap_or(u32::MAX);
        let end_u32 = u32::try_from(rg_end).unwrap_or(u32::MAX);

        if start_u32 >= end_u32 {
            // Overflow — conservatively scan all rows in this row group.
            total_rg_rows += rg_num_rows;
            total_selected_rows += rg_num_rows;
            row_offset = rg_end;
            continue;
        }

        let cardinality = bitmap.range_cardinality(start_u32..end_u32);

        if cardinality == 0 {
            // No matching rows in this row group — skip entirely.
            access_plan.skip(rg_idx);
            skipped_count += 1;
            row_offset = rg_end;
            continue;
        }

        let rg_rows = end_u32 - start_u32;
        total_rg_rows += u64::from(rg_rows);

        if cardinality == u64::from(rg_rows) {
            // Bitmap covers ALL rows — leave as Scan (no selection needed).
            total_selected_rows += u64::from(rg_rows);
            row_offset = rg_end;
            continue;
        }

        // Build a RowSelection from the bitmap positions within this row group.
        let row_selection = bitmap_range_to_row_selection(bitmap, start_u32, end_u32);
        total_selected_rows += cardinality;
        selection_count += 1;

        access_plan.scan_selection(rg_idx, row_selection);

        row_offset = rg_end;
    }

    if skipped_count > 0 || selection_count > 0 {
        tracing::debug!(
            target: "query_profile",
            skipped_rgs = skipped_count,
            selection_rgs = selection_count,
            total_rgs = num_row_groups,
            selected_rows = total_selected_rows,
            total_rows = total_rg_rows,
            "inverted index access plan",
        );
    }

    Some(access_plan)
}

/// Convert a range of positions from a [`RoaringBitmap`] into a
/// [`RowSelection`] suitable for `DataFusion`'s Parquet reader.
///
/// The bitmap stores global row positions (u32). This function extracts
/// positions in `[rg_start, rg_end)`, converts them to row-group-local
/// offsets, and emits a sequence of `RowSelector::skip` / `select` runs.
/// Consecutive selected positions are merged into a single `select(N)` for
/// efficiency.
///
/// # Panics
///
/// Panics if `rg_start >= rg_end` (caller must ensure a valid range).
fn bitmap_range_to_row_selection(
    bitmap: &RoaringBitmap,
    rg_start: u32,
    rg_end: u32,
) -> RowSelection {
    debug_assert!(
        rg_start < rg_end,
        "bitmap_range_to_row_selection requires rg_start < rg_end"
    );

    let rg_rows = (rg_end - rg_start) as usize;
    let mut selectors: Vec<RowSelector> = Vec::new();
    let mut cursor: u32 = 0; // position within row group (0-based)

    // Iterate bitmap positions within this row group's range. Positions are
    // guaranteed to be in ascending order by RoaringBitmap.
    let mut run_start: Option<u32> = None;
    let mut run_len: u32 = 0;

    for global_pos in bitmap.range(rg_start..rg_end) {
        let local_pos = global_pos - rg_start;

        if let Some(rs) = run_start {
            if local_pos == rs + run_len {
                // Extend the current consecutive run.
                run_len += 1;
                continue;
            }
            // Flush the previous run: skip gap, then select run.
            if rs > cursor {
                selectors.push(RowSelector::skip((rs - cursor) as usize));
            }
            selectors.push(RowSelector::select(run_len as usize));
            cursor = rs + run_len;
        }

        // Start a new run at this position.
        run_start = Some(local_pos);
        run_len = 1;
    }

    // Flush the final run.
    if let Some(rs) = run_start {
        if rs > cursor {
            selectors.push(RowSelector::skip((rs - cursor) as usize));
        }
        selectors.push(RowSelector::select(run_len as usize));
        cursor = rs + run_len;
    }

    // Skip remaining rows after the last match.
    if (cursor as usize) < rg_rows {
        selectors.push(RowSelector::skip(rg_rows - cursor as usize));
    }

    RowSelection::from(selectors)
}

// ---------------------------------------------------------------------------
// Object store URL helpers
// ---------------------------------------------------------------------------

/// Determine the `ObjectStoreUrl` for a given segment URL or path string.
///
/// - `s3://bucket-name/…` → `ObjectStoreUrl::parse("s3://bucket-name/")`.
///   The store must be registered on the runtime env via
///   [`crate::register_s3_object_store`] before planning.
/// - Anything else → `ObjectStoreUrl::local_filesystem()`.
///
/// # Errors
///
/// Returns `DataFusionError::Execution` when an S3 URL is present but the
/// bucket component produces a malformed `ObjectStoreUrl`.
pub(crate) fn object_store_url_for_url(url: &str) -> datafusion::common::Result<ObjectStoreUrl> {
    url.strip_prefix("s3://").map_or_else(
        || Ok(ObjectStoreUrl::local_filesystem()),
        |rest| {
            let bucket = rest.split_once('/').map_or(rest, |(b, _)| b);
            ObjectStoreUrl::parse(format!("s3://{bucket}/")).map_err(|e| {
                datafusion::common::DataFusionError::Execution(format!(
                    "invalid S3 object store URL for segment '{url}': {e}"
                ))
            })
        },
    )
}

/// Convert a full URL or absolute path to the object store path component.
///
/// `DataFusion`'s `PartitionedFile` takes the path *within* the object store:
/// - For S3: strip `"s3://bucket-name/"` → `"tables/foo/seg/data.parquet"`
/// - For local: strip the leading `"/"` → `"data/tables/foo/seg/data.parquet"`
///
/// The `object_store` crate's `Path::from` normalises separators, so we just
/// do a string prefix strip.
fn url_to_object_store_path(url: &str) -> String {
    if let Some(rest) = url.strip_prefix("s3://") {
        // Strip "bucket/" prefix.
        return rest
            .split_once('/')
            .map_or(rest, |(_bucket, path)| path)
            .to_owned();
    }
    // Local path: strip leading "/" (object_store local fs expects no leading slash).
    url.trim_start_matches('/').to_owned()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::parquet_metadata_cache::ParquetMetadataCache;
    use crate::segment::write_segment;
    use datafusion::prelude::*;
    use tempfile::TempDir;

    fn no_cache() -> Arc<ParquetMetadataCache> {
        Arc::new(ParquetMetadataCache::new(0))
    }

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
        let (schema1, meta1) = write_segment(
            &csv1,
            "test_table",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment for batch1 should succeed");
        let (schema2, meta2) = write_segment(
            &csv2,
            "test_table",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment for batch2 should succeed");

        // Schemas from both CSV files should match.
        assert_eq!(
            schema1, schema2,
            "both segments should produce the same schema"
        );

        // Collect segment directories.
        let seg1_dir = data_dir.join("tables").join("test_table").join(&meta1.id);
        let seg2_dir = data_dir.join("tables").join("test_table").join(&meta2.id);

        // Create ParquetSegments and wrap in a SegmentTable.
        let seg1 = Arc::new(ParquetSegment::new(
            seg1_dir,
            Arc::clone(&schema1),
            None,
            None,
            meta1.row_count,
        ));
        let seg2 = Arc::new(ParquetSegment::new(
            seg2_dir,
            Arc::clone(&schema1),
            None,
            None,
            meta2.row_count,
        ));
        let segment_table = SegmentTable::new(schema1, vec![seg1, seg2], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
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

        let (schema, meta) = write_segment(
            &csv,
            "proj_test",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment should succeed");

        let seg_dir = data_dir.join("tables").join("proj_test").join(&meta.id);

        let seg = Arc::new(ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            meta.row_count,
        ));
        let segment_table = SegmentTable::new(schema, vec![seg], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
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

        let (schema, meta) = write_segment(
            &csv,
            "filter_test",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment should succeed");

        let seg_dir = data_dir.join("tables").join("filter_test").join(&meta.id);

        let seg = Arc::new(ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            meta.row_count,
        ));
        let segment_table = SegmentTable::new(schema, vec![seg], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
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

        let segment_table = SegmentTable::new(schema, vec![], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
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

        let (schema, meta1) = write_segment(
            &csv1,
            "multi_test",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment should succeed");
        let (_schema2, meta2) = write_segment(
            &csv2,
            "multi_test",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment should succeed");

        let seg1_dir = data_dir.join("tables").join("multi_test").join(&meta1.id);
        let seg2_dir = data_dir.join("tables").join("multi_test").join(&meta2.id);

        let seg1 = Arc::new(ParquetSegment::new(
            seg1_dir,
            Arc::clone(&schema),
            None,
            None,
            meta1.row_count,
        ));
        let seg2 = Arc::new(ParquetSegment::new(
            seg2_dir,
            Arc::clone(&schema),
            None,
            None,
            meta2.row_count,
        ));
        let segment_table = SegmentTable::new(schema, vec![seg1, seg2], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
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

    // -----------------------------------------------------------------------
    // Unit tests for bitmap_range_to_row_selection
    // -----------------------------------------------------------------------

    /// Helper: extract the (skip, select) run lengths from a `RowSelection`.
    fn selection_to_runs(selection: &RowSelection) -> Vec<(bool, usize)> {
        // RowSelection iterates as RowSelector values.
        selection.iter().map(|s| (s.skip, s.row_count)).collect()
    }

    #[test]
    fn bitmap_to_row_selection_single_position() {
        let mut bm = RoaringBitmap::new();
        bm.insert(5); // row 5 in a 10-row row group

        let sel = bitmap_range_to_row_selection(&bm, 0, 10);
        let runs = selection_to_runs(&sel);

        // skip(5), select(1), skip(4)
        assert_eq!(
            runs,
            vec![(true, 5), (false, 1), (true, 4)],
            "single position at index 5 in 10-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_consecutive_positions() {
        let mut bm = RoaringBitmap::new();
        bm.insert(2);
        bm.insert(3);
        bm.insert(4);

        let sel = bitmap_range_to_row_selection(&bm, 0, 8);
        let runs = selection_to_runs(&sel);

        // skip(2), select(3), skip(3)
        assert_eq!(
            runs,
            vec![(true, 2), (false, 3), (true, 3)],
            "consecutive positions 2-4 in 8-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_scattered_positions() {
        let mut bm = RoaringBitmap::new();
        bm.insert(0);
        bm.insert(3);
        bm.insert(7);

        let sel = bitmap_range_to_row_selection(&bm, 0, 10);
        let runs = selection_to_runs(&sel);

        // select(1), skip(2), select(1), skip(3), select(1), skip(2)
        assert_eq!(
            runs,
            vec![
                (false, 1),
                (true, 2),
                (false, 1),
                (true, 3),
                (false, 1),
                (true, 2)
            ],
            "scattered positions 0,3,7 in 10-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_first_and_last() {
        let mut bm = RoaringBitmap::new();
        bm.insert(0);
        bm.insert(9);

        let sel = bitmap_range_to_row_selection(&bm, 0, 10);
        let runs = selection_to_runs(&sel);

        // select(1), skip(8), select(1)
        assert_eq!(
            runs,
            vec![(false, 1), (true, 8), (false, 1)],
            "first and last positions in 10-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_with_offset() {
        // Simulate row group starting at global offset 1000.
        let mut bm = RoaringBitmap::new();
        bm.insert(1002);
        bm.insert(1003);
        bm.insert(1007);

        let sel = bitmap_range_to_row_selection(&bm, 1000, 1010);
        let runs = selection_to_runs(&sel);

        // skip(2), select(2), skip(3), select(1), skip(2)
        assert_eq!(
            runs,
            vec![(true, 2), (false, 2), (true, 3), (false, 1), (true, 2)],
            "positions 1002,1003,1007 with rg_start=1000 in 10-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_all_selected() {
        let mut bm = RoaringBitmap::new();
        for i in 0..5 {
            bm.insert(i);
        }

        let sel = bitmap_range_to_row_selection(&bm, 0, 5);
        let runs = selection_to_runs(&sel);

        // select(5) — all rows
        assert_eq!(
            runs,
            vec![(false, 5)],
            "all positions selected in 5-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_last_position_only() {
        let mut bm = RoaringBitmap::new();
        bm.insert(4);

        let sel = bitmap_range_to_row_selection(&bm, 0, 5);
        let runs = selection_to_runs(&sel);

        // skip(4), select(1)
        assert_eq!(
            runs,
            vec![(true, 4), (false, 1)],
            "last position only in 5-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_mixed_runs() {
        // Two consecutive runs separated by a gap.
        let mut bm = RoaringBitmap::new();
        bm.insert(1);
        bm.insert(2);
        // gap at 3
        bm.insert(4);
        bm.insert(5);
        bm.insert(6);

        let sel = bitmap_range_to_row_selection(&bm, 0, 8);
        let runs = selection_to_runs(&sel);

        // skip(1), select(2), skip(1), select(3), skip(1)
        assert_eq!(
            runs,
            vec![(true, 1), (false, 2), (true, 1), (false, 3), (true, 1)],
            "two consecutive runs with a gap"
        );
    }

    // -----------------------------------------------------------------------
    // Unit test: build_access_plan_from_bitmap produces Selection variant
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn access_plan_uses_row_selection_for_sparse_bitmap() {
        use datafusion::arrow::array::{Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::physical_plan::parquet::RowGroupAccess;
        use parquet::arrow::ArrowWriter;
        use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};

        let tmp = TempDir::new().expect("create temp dir");
        let parquet_path = tmp.path().join("test.parquet");

        // Create a small Parquet file with 10 rows in a single row group.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let ids: Vec<i64> = (0..10).collect();
        let names: Vec<String> = (0..10).map(|i| format!("name_{i}")).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .expect("create RecordBatch");

        let file = std::fs::File::create(&parquet_path).expect("create Parquet file");
        let mut writer =
            ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("create ArrowWriter");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        // Load ParquetMetaData directly — no path in build_access_plan_from_bitmap.
        let metadata = {
            let f = std::fs::File::open(&parquet_path).expect("open parquet file");
            ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Optional)
                .parse_and_finish(&f)
                .expect("load parquet metadata")
        };

        // Build a bitmap selecting rows 2, 5, 6 out of 10.
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(2);
        bitmap.insert(5);
        bitmap.insert(6);

        let access_plan = build_access_plan_from_bitmap(&metadata, &bitmap)
            .expect("should produce an access plan");

        // The file has 1 row group. With only 3 of 10 rows matching,
        // the access plan should use Selection (not Scan or Skip).
        let row_groups = access_plan.inner();
        assert_eq!(
            row_groups.len(),
            1,
            "access plan should have exactly 1 row group entry"
        );

        assert!(
            matches!(&row_groups[0], RowGroupAccess::Selection(_)),
            "expected RowGroupAccess::Selection for sparse bitmap, got {:?}",
            row_groups[0]
        );
    }
}
