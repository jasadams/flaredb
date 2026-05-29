// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! In-memory mutable segment for real-time streaming ingestion.
//!
//! Buffers `RecordBatch`es from a single Kafka partition and serves snapshot
//! reads for queries. See the streaming ingestion design doc for the full
//! concurrency model.

use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Instant;

use anyhow::{Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use roaring::RoaringBitmap;

use crate::segment_query::{
    AggregationRequest, Segment, build_datafusion_agg_expr, build_empty_result_schema,
};

/// An in-memory write buffer for a single Kafka partition's real-time data.
///
/// `MutableSegment` accumulates `RecordBatch`es from the ingestion task and
/// serves snapshot reads for queries. The concurrency model is single-writer
/// (ingestion) / multiple-reader (query threads):
///
/// - The `RwLock<Vec<RecordBatch>>` guards the batch buffer — writers take an
///   exclusive lock to append, readers take a shared lock to snapshot.
/// - `num_rows` and `latest_offset` are atomics with relaxed ordering: the row
///   count drives flush-threshold checks (exact accuracy is unnecessary) and
///   the offset is read by the checkpoint writer.
///
/// Callers share a `MutableSegment` via `Arc<MutableSegment>` — the struct
/// itself is not `Arc`-wrapped internally.
#[derive(Debug)]
pub struct MutableSegment {
    schema: SchemaRef,
    partition: i32,
    start_offset: i64,
    /// Protected by the same `RwLock` as `batches` — reset on `freeze()`.
    created_at: std::sync::Mutex<Instant>,
    batches: RwLock<Vec<RecordBatch>>,
    num_rows: AtomicUsize,
    latest_offset: AtomicI64,
    /// Validity bitmap for upsert tables. `None` for append-only tables.
    /// When present, each bit corresponds to a global row index across all
    /// batches. Bit set = row is live; bit cleared = row was superseded.
    valid_doc_ids: Option<RwLock<RoaringBitmap>>,
}

impl MutableSegment {
    /// Create a new, empty mutable segment for the given partition (append-only).
    pub fn new(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        Self {
            schema,
            partition,
            start_offset,
            created_at: std::sync::Mutex::new(Instant::now()),
            batches: RwLock::new(Vec::with_capacity(32)),
            num_rows: AtomicUsize::new(0),
            latest_offset: AtomicI64::new(start_offset),
            valid_doc_ids: None,
        }
    }

    /// Create a new, empty mutable segment with upsert support (validity bitmap enabled).
    pub fn new_with_upsert(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        Self {
            schema,
            partition,
            start_offset,
            created_at: std::sync::Mutex::new(Instant::now()),
            batches: RwLock::new(Vec::with_capacity(32)),
            num_rows: AtomicUsize::new(0),
            latest_offset: AtomicI64::new(start_offset),
            valid_doc_ids: Some(RwLock::new(RoaringBitmap::new())),
        }
    }

    /// Whether this segment has upsert support enabled (validity bitmap present).
    pub const fn is_upsert(&self) -> bool {
        self.valid_doc_ids.is_some()
    }

    /// Append a `RecordBatch` to the segment.
    ///
    /// Takes a write lock, pushes the batch, and updates the row count and
    /// latest offset atomics. The `offset` parameter is the Kafka offset of
    /// the last record in the batch.
    ///
    /// Returns the global row index of the first row in this batch (useful
    /// for the upsert PK manager to track row locations).
    pub fn append(&self, batch: RecordBatch, offset: i64) -> Result<u32> {
        let row_count = batch.num_rows();
        let start_row = self.num_rows.load(Ordering::Relaxed);
        {
            let mut guard = self
                .batches
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on append: {e}"))?;
            guard.push(batch);
        }

        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let mut bitmap = bitmap_lock
                .write()
                .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on append: {e}"))?;
            for i in 0..row_count {
                bitmap.insert(u32::try_from(start_row + i).context("row index overflow")?);
            }
        }

        self.num_rows.fetch_add(row_count, Ordering::Relaxed);
        self.latest_offset.store(offset, Ordering::Relaxed);
        u32::try_from(start_row).context("row index overflow")
    }

    /// Invalidate a row by clearing its bit in the validity bitmap.
    ///
    /// Called by the partition upsert manager when a newer record supersedes
    /// this row. No-op if the segment is append-only (no bitmap).
    pub fn invalidate_row(&self, row_index: u32) {
        if let Some(ref bitmap_lock) = self.valid_doc_ids
            && let Ok(mut bitmap) = bitmap_lock.write()
        {
            bitmap.remove(row_index);
        }
    }

    /// Mark a specific row as valid in the bitmap.
    ///
    /// Used during upsert to explicitly set a single row's bit (e.g. when
    /// appending a single record that was already added to the batch buffer).
    /// No-op if the segment is append-only (no bitmap).
    pub fn mark_row_valid(&self, row_index: u32) {
        if let Some(ref bitmap_lock) = self.valid_doc_ids
            && let Ok(mut bitmap) = bitmap_lock.write()
        {
            bitmap.insert(row_index);
        }
    }

    /// Return a snapshot of the current batches for query-time read access.
    ///
    /// For append-only segments, takes a read lock and clones the `Vec`.
    /// For upsert segments, additionally filters out invalidated rows using
    /// the validity bitmap.
    ///
    /// Because `RecordBatch` is internally `Arc`-backed, the clone is cheap
    /// — it increments reference counts without copying data.
    pub fn snapshot(&self) -> Result<Vec<RecordBatch>> {
        let batches = {
            let guard = self
                .batches
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on snapshot: {e}"))?;
            guard.clone()
        };

        let Some(ref bitmap_lock) = self.valid_doc_ids else {
            return Ok(batches);
        };

        let bitmap = bitmap_lock
            .read()
            .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on snapshot: {e}"))?;

        filter_batches_by_bitmap(&batches, &bitmap)
    }

    /// Freeze the segment: swap out the internal buffer and return the owned
    /// batches along with the latest offset, resetting the row count to zero.
    ///
    /// For upsert segments, only valid (non-superseded) rows are returned.
    /// The bitmap is also reset so the segment starts fresh for new data.
    ///
    /// The offset is read under the same write lock as the batch swap to
    /// ensure the checkpoint accurately reflects the data that was frozen.
    pub fn freeze(&self) -> Result<(Vec<RecordBatch>, i64)> {
        let (frozen, offset, bitmap_snapshot) = {
            let mut guard = self
                .batches
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on freeze: {e}"))?;
            let batches = std::mem::take(&mut *guard);
            drop(guard);
            let offset = self.latest_offset.load(Ordering::Relaxed);

            let bitmap = if let Some(ref bitmap_lock) = self.valid_doc_ids {
                let mut bm = bitmap_lock
                    .write()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on freeze: {e}"))?;
                let snapshot = bm.clone();
                bm.clear();
                drop(bm);
                Some(snapshot)
            } else {
                None
            };

            (batches, offset, bitmap)
        };

        self.num_rows.store(0, Ordering::Relaxed);
        if let Ok(mut ts) = self.created_at.lock() {
            *ts = Instant::now();
        }

        let filtered = if let Some(ref bitmap) = bitmap_snapshot {
            filter_batches_by_bitmap(&frozen, bitmap)?
        } else {
            frozen
        };

        Ok((filtered, offset))
    }

    /// Current row count across all accumulated batches (relaxed read).
    pub fn row_count(&self) -> usize {
        self.num_rows.load(Ordering::Relaxed)
    }

    /// Latest Kafka offset stored in this segment (relaxed read).
    pub fn latest_offset(&self) -> i64 {
        self.latest_offset.load(Ordering::Relaxed)
    }

    /// Arrow schema for this segment.
    pub const fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Kafka partition ID this segment is collecting from.
    pub const fn partition(&self) -> i32 {
        self.partition
    }

    /// Kafka offset of the first record in this segment.
    pub const fn start_offset(&self) -> i64 {
        self.start_offset
    }

    /// Wall-clock time this segment was created (or last frozen).
    pub fn created_at(&self) -> Instant {
        *self
            .created_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Filter a list of `RecordBatch`es using a validity bitmap.
///
/// Each bit in the bitmap corresponds to a global row index across all
/// batches (batch 0 rows 0..N, batch 1 rows N..N+M, etc.). Only rows
/// whose bit is set are retained. Empty batches are dropped.
fn filter_batches_by_bitmap(
    batches: &[RecordBatch],
    bitmap: &RoaringBitmap,
) -> Result<Vec<RecordBatch>> {
    let mut result = Vec::with_capacity(batches.len());
    let mut global_offset: u32 = 0;

    for batch in batches {
        let num_rows =
            u32::try_from(batch.num_rows()).context("batch row count exceeds u32::MAX")?;

        let mut keep = vec![false; batch.num_rows()];
        let mut any_valid = false;
        for i in 0..num_rows {
            if bitmap.contains(global_offset + i) {
                keep[i as usize] = true;
                any_valid = true;
            }
        }

        if any_valid {
            let bool_array = datafusion::arrow::array::BooleanArray::from(keep);
            let filtered = compute::filter_record_batch(batch, &bool_array)
                .context("failed to filter batch by validity bitmap")?;
            if filtered.num_rows() > 0 {
                result.push(filtered);
            }
        }

        global_offset += num_rows;
    }

    Ok(result)
}

// ─── Segment trait implementation ──────────────────────────────────────

impl Segment for MutableSegment {
    fn can_use_index(&self, _request: &AggregationRequest) -> bool {
        // Mutable segments have no star-tree index.
        false
    }

    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        tracing::debug!(rows = self.row_count(), "memory scan");
        let handle = tokio::runtime::Handle::try_current()
            .context("MutableSegment::query requires an active tokio runtime")?;
        tokio::task::block_in_place(|| handle.block_on(self.query_async(request)))
    }
}

impl MutableSegment {
    /// Async implementation of the in-memory aggregation query.
    async fn query_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let batches = self.snapshot()?;

        // If the snapshot is empty, return an empty RecordBatch with the
        // expected schema (group-by columns + aggregate columns).
        if batches.is_empty() {
            let schema = build_empty_result_schema(request, &self.schema)?;
            return Ok(RecordBatch::new_empty(schema));
        }

        // Register the snapshot as a MemTable in a temporary SessionContext.
        let mem_table = MemTable::try_new(Arc::clone(&self.schema), vec![batches])
            .context("failed to create MemTable from mutable segment snapshot")?;

        let ctx = SessionContext::new();
        ctx.register_table("mutable_data", Arc::new(mem_table))
            .context("failed to register MemTable in session context")?;

        let mut df = ctx
            .table("mutable_data")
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

        // Build GROUP BY and aggregate expressions.
        let group_exprs: Vec<Expr> = request.group_by.iter().map(col).collect();
        let agg_exprs: Vec<Expr> = request
            .aggregates
            .iter()
            .map(build_datafusion_agg_expr)
            .collect();

        let df = df
            .aggregate(group_exprs, agg_exprs)
            .context("failed to run DataFrame aggregate")?;

        let result_batches = df
            .collect()
            .await
            .context("failed to collect aggregation results")?;

        // Concatenate all result batches into a single RecordBatch.
        if result_batches.is_empty() {
            let schema = build_empty_result_schema(request, &self.schema)?;
            return Ok(RecordBatch::new_empty(schema));
        }

        if result_batches.len() == 1 {
            return result_batches
                .into_iter()
                .next()
                .context("internal error: batch count was 1 but iterator was empty");
        }

        let result_schema = result_batches[0].schema();
        datafusion::arrow::compute::concat_batches(&result_schema, &result_batches)
            .context("failed to concatenate result batches")
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]))
    }

    fn make_batch(schema: &SchemaRef, values: &[i64]) -> RecordBatch {
        let array = Int64Array::from(values.to_vec());
        RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(array)])
            .expect("failed to create test RecordBatch")
    }

    #[test]
    fn append_adds_rows_and_updates_count() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        assert_eq!(seg.row_count(), 0);

        seg.append(make_batch(&schema, &[1, 2, 3]), 10)
            .expect("append should succeed");
        assert_eq!(seg.row_count(), 3);

        seg.append(make_batch(&schema, &[4, 5]), 15)
            .expect("append should succeed");
        assert_eq!(seg.row_count(), 5);
        assert_eq!(seg.latest_offset(), 15);
    }

    #[test]
    fn snapshot_returns_current_batches_without_consuming() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(make_batch(&schema, &[10, 20]), 5)
            .expect("append should succeed");
        seg.append(make_batch(&schema, &[30]), 8)
            .expect("append should succeed");

        let snap = seg.snapshot().expect("snapshot should succeed");
        assert_eq!(snap.len(), 2);

        let total_rows: usize = snap.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3);

        assert_eq!(seg.row_count(), 3, "row count unchanged after snapshot");

        let snap2 = seg.snapshot().expect("snapshot should succeed");
        assert_eq!(snap2.len(), 2, "second snapshot still has 2 batches");
    }

    #[test]
    fn freeze_returns_data_and_resets_segment() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 100);

        seg.append(make_batch(&schema, &[1, 2, 3, 4]), 110)
            .expect("append should succeed");
        seg.append(make_batch(&schema, &[5, 6]), 115)
            .expect("append should succeed");

        assert_eq!(seg.row_count(), 6);

        let (frozen, offset) = seg.freeze().expect("freeze should succeed");
        assert_eq!(frozen.len(), 2);
        assert_eq!(offset, 115, "frozen offset should match last append");

        let frozen_rows: usize = frozen.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(frozen_rows, 6);

        assert_eq!(seg.row_count(), 0, "row count should be 0 after freeze");
        let snap = seg.snapshot().expect("snapshot should succeed");
        assert!(snap.is_empty(), "snapshot after freeze should be empty");
    }

    #[test]
    fn row_count_tracking_via_atomic() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 2, 50);

        assert_eq!(seg.row_count(), 0);
        assert_eq!(seg.partition(), 2);
        assert_eq!(seg.start_offset(), 50);
        assert_eq!(seg.latest_offset(), 50);

        seg.append(make_batch(&schema, &[1]), 51)
            .expect("append should succeed");
        assert_eq!(seg.row_count(), 1);

        seg.append(make_batch(&schema, &[2, 3]), 53)
            .expect("append should succeed");
        assert_eq!(seg.row_count(), 3);

        seg.append(make_batch(&schema, &[4, 5, 6, 7]), 57)
            .expect("append should succeed");
        assert_eq!(seg.row_count(), 7);

        let (_batches, _offset) = seg.freeze().expect("freeze should succeed");
        assert_eq!(seg.row_count(), 0);

        seg.append(make_batch(&schema, &[8, 9]), 60)
            .expect("append should succeed");
        assert_eq!(seg.row_count(), 2);
    }

    #[test]
    fn concurrent_read_write() {
        use std::thread;

        let schema = test_schema();
        let seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));

        let writer_seg = Arc::clone(&seg);
        let writer_schema = Arc::clone(&schema);
        let writer = thread::spawn(move || {
            for i in 0..100 {
                writer_seg
                    .append(make_batch(&writer_schema, &[i]), i)
                    .expect("append should succeed");
            }
        });

        let mut readers = Vec::new();
        for _ in 0..4 {
            let reader_seg = Arc::clone(&seg);
            readers.push(thread::spawn(move || {
                for _ in 0..50 {
                    let snap = reader_seg.snapshot().expect("snapshot should succeed");
                    let _total: usize = snap.iter().map(RecordBatch::num_rows).sum();
                    let _count = reader_seg.row_count();
                }
            }));
        }

        writer.join().expect("writer should complete");
        for r in readers {
            r.join().expect("reader should complete");
        }

        assert_eq!(seg.row_count(), 100);
    }

    // ─── Segment trait tests ────────────────────────────────────────────

    use datafusion::arrow::array::{Array, AsArray, StringArray};

    use crate::segment_query::{
        AggFunction, AggregateExpr, AggregationRequest, EqualityPredicate, Segment,
    };

    fn segment_test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, false),
            Field::new("country", DataType::Utf8, false),
            Field::new("population", DataType::Int64, false),
        ]))
    }

    fn make_city_batch(
        schema: &SchemaRef,
        cities: &[&str],
        countries: &[&str],
        populations: &[i64],
    ) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(StringArray::from(
                    cities.iter().copied().collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    countries.iter().copied().collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(populations.to_vec())),
            ],
        )
        .expect("failed to create test city RecordBatch")
    }

    /// Extract string values from an Arrow array (handles both Utf8 and Utf8View).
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_group_by_returns_correct_aggregation() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA", "Chicago"],
                &["US", "US", "US"],
                &[8_000_000, 4_000_000, 2_700_000],
            ),
            10,
        )
        .expect("append should succeed");
        seg.append(
            make_city_batch(
                &schema,
                &["Berlin", "Munich"],
                &["DE", "DE"],
                &[3_700_000, 1_500_000],
            ),
            20,
        )
        .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        let result = seg.query(&request).expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            2,
            "GROUP BY country should return 2 rows"
        );
        assert_eq!(
            result.num_columns(),
            2,
            "should have 2 columns (country, sum)"
        );

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![("DE".to_owned(), 5_200_000), ("US".to_owned(), 14_700_000),],
            "per-country population sums should be correct"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_with_predicate_returns_filtered_results() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA", "Berlin", "Munich"],
                &["US", "US", "DE", "DE"],
                &[8_000_000, 4_000_000, 3_700_000, 1_500_000],
            ),
            10,
        )
        .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
        };

        let result = seg.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 1, "filtered query should return 1 row");

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        assert_eq!(countries[0], "US", "filtered result should be US");
        assert_eq!(
            pops[0], 12_000_000,
            "US population sum should be 12,000,000"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_count_star_returns_correct_counts() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA", "Chicago", "Berlin", "Munich", "Tokyo"],
                &["US", "US", "US", "DE", "DE", "JP"],
                &[
                    8_000_000, 4_000_000, 2_700_000, 3_700_000, 1_500_000, 14_000_000,
                ],
            ),
            10,
        )
        .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
        };

        let result = seg.query(&request).expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            3,
            "COUNT(*) GROUP BY country should return 3 rows"
        );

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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_always_returns_false() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(make_city_batch(&schema, &["NYC"], &["US"], &[8_000_000]), 1)
            .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !seg.can_use_index(&request),
            "mutable segments should never report index availability"
        );

        // Also test with empty request.
        let empty_request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![],
            predicates: vec![],
        };

        assert!(
            !seg.can_use_index(&empty_request),
            "mutable segments should never report index availability, even for empty requests"
        );
    }
}
