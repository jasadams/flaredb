// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! In-memory mutable segment for real-time streaming ingestion.
//!
//! Buffers `RecordBatch`es from a single Kafka partition and serves snapshot
//! reads for queries. See the streaming ingestion design doc for the full
//! concurrency model.

use std::sync::RwLock;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Instant;

use anyhow::Result;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;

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
pub(crate) struct MutableSegment {
    schema: SchemaRef,
    partition: i32,
    start_offset: i64,
    /// Protected by the same `RwLock` as `batches` — reset on `freeze()`.
    created_at: std::sync::Mutex<Instant>,
    batches: RwLock<Vec<RecordBatch>>,
    num_rows: AtomicUsize,
    latest_offset: AtomicI64,
}

impl MutableSegment {
    /// Create a new, empty mutable segment for the given partition.
    pub(crate) fn new(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        Self {
            schema,
            partition,
            start_offset,
            created_at: std::sync::Mutex::new(Instant::now()),
            batches: RwLock::new(Vec::with_capacity(32)),
            num_rows: AtomicUsize::new(0),
            latest_offset: AtomicI64::new(start_offset),
        }
    }

    /// Append a `RecordBatch` to the segment.
    ///
    /// Takes a write lock, pushes the batch, and updates the row count and
    /// latest offset atomics. The `offset` parameter is the Kafka offset of
    /// the last record in the batch.
    pub(crate) fn append(&self, batch: RecordBatch, offset: i64) -> Result<()> {
        let row_count = batch.num_rows();
        {
            let mut guard = self
                .batches
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on append: {e}"))?;
            guard.push(batch);
        }
        self.num_rows.fetch_add(row_count, Ordering::Relaxed);
        self.latest_offset.store(offset, Ordering::Relaxed);
        Ok(())
    }

    /// Return a snapshot of the current batches for query-time read access.
    ///
    /// Takes a read lock and clones the `Vec`. Because `RecordBatch` is
    /// internally `Arc`-backed, this clone is cheap — it increments
    /// reference counts without copying data.
    pub(crate) fn snapshot(&self) -> Result<Vec<RecordBatch>> {
        let guard = self
            .batches
            .read()
            .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on snapshot: {e}"))?;
        Ok(guard.clone())
    }

    /// Freeze the segment: swap out the internal buffer and return the owned
    /// batches along with the latest offset, resetting the row count to zero.
    ///
    /// The offset is read under the same write lock as the batch swap to
    /// ensure the checkpoint accurately reflects the data that was frozen.
    pub(crate) fn freeze(&self) -> Result<(Vec<RecordBatch>, i64)> {
        let (frozen, offset) = {
            let mut guard = self
                .batches
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on freeze: {e}"))?;
            let batches = std::mem::take(&mut *guard);
            let offset = self.latest_offset.load(Ordering::Relaxed);
            (batches, offset)
        };
        self.num_rows.store(0, Ordering::Relaxed);
        if let Ok(mut ts) = self.created_at.lock() {
            *ts = Instant::now();
        }
        Ok((frozen, offset))
    }

    /// Current row count across all accumulated batches (relaxed read).
    pub(crate) fn row_count(&self) -> usize {
        self.num_rows.load(Ordering::Relaxed)
    }

    /// Latest Kafka offset stored in this segment (relaxed read).
    pub(crate) fn latest_offset(&self) -> i64 {
        self.latest_offset.load(Ordering::Relaxed)
    }

    /// Arrow schema for this segment.
    pub(crate) const fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Kafka partition ID this segment is collecting from.
    pub(crate) const fn partition(&self) -> i32 {
        self.partition
    }

    /// Kafka offset of the first record in this segment.
    pub(crate) const fn start_offset(&self) -> i64 {
        self.start_offset
    }

    /// Wall-clock time this segment was created (or last frozen).
    pub(crate) fn created_at(&self) -> Instant {
        *self.created_at.lock().unwrap_or_else(|e| e.into_inner())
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
}
