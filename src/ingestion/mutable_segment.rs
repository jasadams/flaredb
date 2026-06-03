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
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, BooleanBuilder, Float64Array, Float64Builder, Int64Array,
    Int64Builder, RecordBatch, StringArray, StringBuilder, StringDictionaryBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use roaring::RoaringBitmap;

use crate::segment_query::{
    AggFunction, AggregateExpr, AggregationRequest, Segment, build_datafusion_agg_expr,
    build_empty_result_schema, compute_hll_sketches_for_scan, filter_batches_by_bitmap,
    project_batches_for_hll,
};

// ─── Column builders ────────────────────────────────────────────────

const INITIAL_BUILDER_CAPACITY: usize = 4096;

fn make_builder(dt: &DataType) -> Result<Box<dyn ArrayBuilder>> {
    match dt {
        DataType::Int64 => Ok(Box::new(Int64Builder::with_capacity(
            INITIAL_BUILDER_CAPACITY,
        ))),
        DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, _) => {
            Ok(Box::new(
                datafusion::arrow::array::TimestampMillisecondBuilder::with_capacity(
                    INITIAL_BUILDER_CAPACITY,
                ),
            ))
        }
        DataType::Float64 => Ok(Box::new(Float64Builder::with_capacity(
            INITIAL_BUILDER_CAPACITY,
        ))),
        DataType::Utf8 => Ok(Box::new(StringDictionaryBuilder::<Int32Type>::new())),
        DataType::Boolean => Ok(Box::new(BooleanBuilder::with_capacity(
            INITIAL_BUILDER_CAPACITY,
        ))),
        other => bail!("unsupported column type for builder: {other}"),
    }
}

fn append_array_to_builder(builder: &mut dyn ArrayBuilder, array: &dyn Array) -> Result<()> {
    match array.data_type() {
        DataType::Int64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .context("expected Int64Array")?;
            let b = builder
                .as_any_mut()
                .downcast_mut::<Int64Builder>()
                .context("expected Int64Builder")?;
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(arr.value(i));
                }
            }
        }
        DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
                .context("expected TimestampMillisecondArray")?;
            let b = builder
                .as_any_mut()
                .downcast_mut::<datafusion::arrow::array::TimestampMillisecondBuilder>()
                .context("expected TimestampMillisecondBuilder")?;
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(arr.value(i));
                }
            }
        }
        DataType::Float64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .context("expected Float64Array")?;
            let b = builder
                .as_any_mut()
                .downcast_mut::<Float64Builder>()
                .context("expected Float64Builder")?;
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(arr.value(i));
                }
            }
        }
        DataType::Utf8 => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .context("expected StringArray")?;
            if let Some(b) = builder
                .as_any_mut()
                .downcast_mut::<StringDictionaryBuilder<Int32Type>>()
            {
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(arr.value(i));
                    }
                }
            } else {
                let b = builder
                    .as_any_mut()
                    .downcast_mut::<StringBuilder>()
                    .context("expected StringBuilder or StringDictionaryBuilder")?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(arr.value(i));
                    }
                }
            }
        }
        DataType::Boolean => {
            let arr = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::BooleanArray>()
                .context("expected BooleanArray")?;
            let b = builder
                .as_any_mut()
                .downcast_mut::<BooleanBuilder>()
                .context("expected BooleanBuilder")?;
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(arr.value(i));
                }
            }
        }
        other => bail!("unsupported column type for append: {other}"),
    }
    Ok(())
}

/// Per-column Arrow builders that accumulate rows incrementally.
struct ColumnBuilders {
    schema: SchemaRef,
    builders: Vec<Box<dyn ArrayBuilder>>,
}

/// Combined buffer: frozen `RecordBatch`es produced by `finish()` plus
/// active column builders for in-flight rows. Queries read both; the
/// frozen part is cheap (Arc clones), the in-flight part is a small
/// `finish_cloned()` of at most `BUILDER_FLUSH_THRESHOLD` rows.
#[derive(Debug)]
struct SegmentBuffer {
    frozen: Vec<RecordBatch>,
    builders: ColumnBuilders,
}

const BUILDER_FLUSH_THRESHOLD: usize = 10_000;

fn cast_to_table_schema(batch: &RecordBatch, table_schema: &SchemaRef) -> Result<RecordBatch> {
    let batch_schema = batch.schema();
    if batch_schema.fields() == table_schema.fields() {
        return Ok(batch.clone());
    }
    let columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .enumerate()
        .map(|(i, col)| {
            let target_type = table_schema.field(i).data_type();
            if col.data_type() == target_type {
                Arc::clone(col)
            } else {
                datafusion::arrow::compute::cast(col.as_ref(), target_type)
                    .unwrap_or_else(|_| Arc::clone(col))
            }
        })
        .collect();
    RecordBatch::try_new(Arc::clone(table_schema), columns)
        .context("failed to cast batch to table schema")
}

impl std::fmt::Debug for ColumnBuilders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColumnBuilders")
            .field("schema", &self.schema)
            .field("rows", &self.builders.first().map_or(0, |b| b.len()))
            .finish()
    }
}

impl ColumnBuilders {
    fn new(schema: &SchemaRef) -> Result<Self> {
        let builders = schema
            .fields()
            .iter()
            .map(|f| make_builder(f.data_type()))
            .collect::<Result<Vec<_>>>()?;

        let output_fields: Vec<Field> = schema
            .fields()
            .iter()
            .map(|f| {
                if f.data_type() == &DataType::Utf8 {
                    Field::new(
                        f.name(),
                        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                        f.is_nullable(),
                    )
                } else {
                    f.as_ref().clone()
                }
            })
            .collect();

        Ok(Self {
            schema: Arc::new(Schema::new(output_fields)),
            builders,
        })
    }

    fn append_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        for (i, builder) in self.builders.iter_mut().enumerate() {
            append_array_to_builder(builder.as_mut(), batch.column(i).as_ref())?;
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.builders.first().map_or(0, |b| b.len())
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Estimate the actual in-memory size of builder contents by calling
    /// `finish_cloned()` on each builder and summing `get_array_memory_size()`.
    ///
    /// This is more accurate than summing raw batch sizes (which can be ~40x
    /// too large for dictionary-encoded columns) but more expensive since it
    /// clones builder state. Call sparingly (e.g., only when the fast estimate
    /// suggests we might be near a byte threshold).
    fn estimate_memory_bytes(&self) -> u64 {
        self.builders
            .iter()
            .map(|b| b.finish_cloned().get_array_memory_size() as u64)
            .sum()
    }

    /// Non-destructive snapshot — builders keep their data.
    fn snapshot(&self) -> Result<RecordBatch> {
        let arrays: Vec<ArrayRef> = self.builders.iter().map(|b| b.finish_cloned()).collect();
        RecordBatch::try_new(Arc::clone(&self.schema), arrays)
            .context("failed to build RecordBatch from column builders")
    }

    /// Destructive finish — resets builders to empty.
    fn finish(&mut self) -> Result<RecordBatch> {
        let arrays: Vec<ArrayRef> = self.builders.iter_mut().map(|b| b.finish()).collect();
        RecordBatch::try_new(Arc::clone(&self.schema), arrays)
            .context("failed to finish column builders into RecordBatch")
    }
}

/// An in-memory write buffer for a single Kafka partition's real-time data.
///
/// Incoming rows are pushed onto per-column builders. Every
/// `BUILDER_FLUSH_THRESHOLD` rows the builders are `finish()`ed into a
/// frozen `RecordBatch`. Queries read the frozen batches (cheap Arc
/// clones) plus a `finish_cloned()` of at most `BUILDER_FLUSH_THRESHOLD`
/// in-flight rows.
///
/// **Lock ordering:** `buffer` before `valid_doc_ids`.
pub struct MutableSegment {
    schema: SchemaRef,
    partition: i32,
    start_offset: i64,
    created_at: std::sync::Mutex<Instant>,
    buffer: RwLock<SegmentBuffer>,
    num_rows: AtomicUsize,
    estimated_bytes: AtomicU64,
    latest_offset: AtomicI64,
    valid_doc_ids: Option<RwLock<RoaringBitmap>>,
    query_ctx: std::sync::OnceLock<SessionContext>,
}

impl std::fmt::Debug for MutableSegment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MutableSegment")
            .field("schema", &self.schema)
            .field("partition", &self.partition)
            .field("num_rows", &self.num_rows)
            .finish_non_exhaustive()
    }
}

impl MutableSegment {
    /// Create a new, empty mutable segment for the given partition (append-only).
    pub fn new(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        let builders = ColumnBuilders::new(&schema).expect("failed to create column builders");
        Self {
            schema,
            partition,
            start_offset,
            created_at: std::sync::Mutex::new(Instant::now()),
            buffer: RwLock::new(SegmentBuffer {
                frozen: Vec::with_capacity(16),
                builders,
            }),
            num_rows: AtomicUsize::new(0),
            estimated_bytes: AtomicU64::new(0),
            latest_offset: AtomicI64::new(start_offset),
            valid_doc_ids: None,
            query_ctx: std::sync::OnceLock::new(),
        }
    }

    /// Create a new, empty mutable segment with upsert support (validity bitmap enabled).
    pub fn new_with_upsert(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        let builders = ColumnBuilders::new(&schema).expect("failed to create column builders");
        Self {
            schema,
            partition,
            start_offset,
            created_at: std::sync::Mutex::new(Instant::now()),
            buffer: RwLock::new(SegmentBuffer {
                frozen: Vec::with_capacity(16),
                builders,
            }),
            num_rows: AtomicUsize::new(0),
            estimated_bytes: AtomicU64::new(0),
            latest_offset: AtomicI64::new(start_offset),
            valid_doc_ids: Some(RwLock::new(RoaringBitmap::new())),
            query_ctx: std::sync::OnceLock::new(),
        }
    }

    /// Whether this segment has upsert support enabled (validity bitmap present).
    pub const fn is_upsert(&self) -> bool {
        self.valid_doc_ids.is_some()
    }

    /// Append a `RecordBatch` to the segment.
    ///
    /// Pushes values onto column builders. When builders reach
    /// `BUILDER_FLUSH_THRESHOLD` rows, `finish()` them into a frozen
    /// `RecordBatch` and start fresh builders.
    #[allow(clippy::significant_drop_tightening)]
    pub fn append(&self, batch: RecordBatch, offset: i64) -> Result<u32> {
        let row_count = batch.num_rows();

        // Estimate byte size of the batch from Arrow column memory sizes.
        let batch_bytes: u64 = batch
            .columns()
            .iter()
            .map(|col| col.get_array_memory_size() as u64)
            .sum();

        // Lock ordering: buffer before bitmap.
        let start_row = {
            let mut guard = self
                .buffer
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on append: {e}"))?;
            let start = u32::try_from(self.num_rows.load(Ordering::Relaxed))
                .context("row index overflow")?;

            guard.builders.append_batch(&batch)?;
            self.num_rows.fetch_add(row_count, Ordering::Relaxed);
            self.estimated_bytes
                .fetch_add(batch_bytes, Ordering::Relaxed);

            if let Some(ref bitmap_lock) = self.valid_doc_ids {
                let mut bitmap = bitmap_lock
                    .write()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on append: {e}"))?;
                for i in 0..row_count {
                    bitmap.insert(start + u32::try_from(i).context("row index overflow")?);
                }
            }

            if guard.builders.len() >= BUILDER_FLUSH_THRESHOLD {
                let batch = guard.builders.finish()?;
                guard.frozen.push(batch);
            }

            start
        };

        self.latest_offset.store(offset, Ordering::Relaxed);
        Ok(start_row)
    }

    /// Invalidate a row by clearing its bit in the validity bitmap.
    ///
    /// Called by the partition upsert manager when a newer record supersedes
    /// this row. No-op if the segment is append-only (no bitmap).
    pub fn invalidate_row(&self, row_index: u32) -> Result<()> {
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let mut bitmap = bitmap_lock
                .write()
                .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on invalidate: {e}"))?;
            bitmap.remove(row_index);
        }
        Ok(())
    }

    /// Mark a specific row as valid in the bitmap.
    ///
    /// Used during upsert to explicitly set a single row's bit (e.g. when
    /// appending a single record that was already added to the batch buffer).
    /// No-op if the segment is append-only (no bitmap).
    pub fn mark_row_valid(&self, row_index: u32) -> Result<()> {
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let mut bitmap = bitmap_lock
                .write()
                .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on mark_valid: {e}"))?;
            bitmap.insert(row_index);
        }
        Ok(())
    }

    /// Read a single row by `doc_id` from the mutable segment.
    ///
    /// Returns `None` if the row has been invalidated or the `doc_id` is
    /// beyond the current data. Used by the PK index optimizer for point
    /// lookups on in-flight streaming data.
    pub fn read_row(&self, doc_id: u32) -> Result<Option<RecordBatch>> {
        // Check validity bitmap first.
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let bitmap = bitmap_lock
                .read()
                .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on read_row: {e}"))?;
            if !bitmap.contains(doc_id) {
                return Ok(None);
            }
        }

        // Snapshot the raw batches (frozen + builder).
        let raw_batches = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on read_row: {e}"))?;

            let mut result = guard.frozen.clone();
            if !guard.builders.is_empty() {
                result.push(guard.builders.snapshot()?);
            }
            result
        };

        // Walk batches to find the row at the given doc_id offset.
        let mut cumulative: u32 = 0;
        for batch in &raw_batches {
            let batch_rows =
                u32::try_from(batch.num_rows()).context("batch row count exceeds u32")?;
            if doc_id >= cumulative && doc_id < cumulative + batch_rows {
                let offset = usize::try_from(doc_id - cumulative).context("row offset overflow")?;
                let sliced = batch.slice(offset, 1);
                // Cast dict-encoded columns back to the table schema.
                let casted = cast_to_table_schema(&sliced, &self.schema)?;
                return Ok(Some(casted));
            }
            cumulative += batch_rows;
        }

        Ok(None)
    }

    /// Return a snapshot: frozen batches plus in-flight builder rows.
    /// Dictionary-encoded columns are cast back to the table schema types
    /// so downstream consumers (DataFusion SQL, table providers) get Utf8.
    pub fn snapshot(&self) -> Result<Vec<RecordBatch>> {
        self.snapshot_projected(None)
    }

    /// Projected snapshot: only cast the requested columns from dict→Utf8.
    /// When `projection` is `None`, casts all columns (same as `snapshot()`).
    pub(crate) fn snapshot_projected(
        &self,
        projection: Option<&[usize]>,
    ) -> Result<Vec<RecordBatch>> {
        let raw_batches = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on snapshot: {e}"))?;

            let mut result = guard.frozen.clone();
            if !guard.builders.is_empty() {
                result.push(guard.builders.snapshot()?);
            }
            result
        };

        if raw_batches.is_empty() {
            return Ok(raw_batches);
        }

        // Filter by validity bitmap BEFORE casting dict→Utf8 so dead rows
        // are never materialized. Arrow's filter_record_batch handles
        // Dictionary arrays natively.
        let filtered_batches = if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let bitmap = bitmap_lock
                .read()
                .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on snapshot: {e}"))?;
            filter_batches_by_bitmap(&raw_batches, &bitmap)?
        } else {
            raw_batches
        };

        if let Some(indices) = projection {
            let projected_schema = Arc::new(
                self.schema
                    .project(indices)
                    .context("failed to project schema")?,
            );
            filtered_batches
                .into_iter()
                .map(|batch| {
                    let columns: Vec<ArrayRef> = indices
                        .iter()
                        .map(|&i| {
                            let col = batch.column(i);
                            let target_type = self.schema.field(i).data_type();
                            if col.data_type() == target_type {
                                Arc::clone(col)
                            } else {
                                datafusion::arrow::compute::cast(col.as_ref(), target_type)
                                    .unwrap_or_else(|_| Arc::clone(col))
                            }
                        })
                        .collect();
                    RecordBatch::try_new(Arc::clone(&projected_schema), columns)
                        .context("failed to project batch")
                })
                .collect::<Result<Vec<_>>>()
        } else {
            filtered_batches
                .into_iter()
                .map(|b| cast_to_table_schema(&b, &self.schema))
                .collect::<Result<Vec<_>>>()
        }
    }

    /// Freeze the segment: flush any in-flight builder rows, return all
    /// frozen batches, and reset to empty.
    ///
    /// Lock ordering: buffer before bitmap.
    #[allow(clippy::significant_drop_tightening)]
    pub fn freeze(&self) -> Result<(Vec<RecordBatch>, i64)> {
        let (frozen, offset, bitmap_snapshot) = {
            let mut guard = self
                .buffer
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on freeze: {e}"))?;

            let bitmap = if let Some(ref bitmap_lock) = self.valid_doc_ids {
                let mut bm = bitmap_lock
                    .write()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on freeze: {e}"))?;
                let snapshot = bm.clone();
                bm.clear();
                Some(snapshot)
            } else {
                None
            };

            if !guard.builders.is_empty() {
                let batch = guard.builders.finish()?;
                guard.frozen.push(batch);
            }

            let batches = std::mem::take(&mut guard.frozen);
            let offset = self.latest_offset.load(Ordering::Relaxed);

            (batches, offset, bitmap)
        };

        self.num_rows.store(0, Ordering::Relaxed);
        self.estimated_bytes.store(0, Ordering::Relaxed);
        if let Ok(mut ts) = self.created_at.lock() {
            *ts = Instant::now();
        }

        // Filter by validity bitmap BEFORE casting dict→Utf8 so dead rows
        // are never materialized. Arrow's filter_record_batch handles
        // Dictionary arrays natively.
        let filtered = if let Some(ref bitmap) = bitmap_snapshot {
            filter_batches_by_bitmap(&frozen, bitmap)?
        } else {
            frozen
        };

        // Cast dictionary-encoded columns back to the table schema types
        // (e.g. Dictionary(Int32, Utf8) → Utf8) for Parquet writing. Parquet
        // handles its own dictionary encoding; the in-memory dictionary is
        // only for query performance.
        let cast_batches = filtered
            .into_iter()
            .map(|b| cast_to_table_schema(&b, &self.schema))
            .collect::<Result<Vec<_>>>()?;

        Ok((cast_batches, offset))
    }

    /// Current row count across all accumulated batches (relaxed read).
    pub fn num_rows(&self) -> usize {
        self.num_rows.load(Ordering::Relaxed)
    }

    /// Estimated byte size of data appended to this segment (relaxed read).
    ///
    /// Based on Arrow's `get_array_memory_size()` for each column in every
    /// appended batch. This is an approximation — the actual in-memory
    /// footprint may differ due to builder overhead, dictionary encoding, and
    /// frozen batch compaction — but it is sufficient for backpressure
    /// decisions.
    pub fn estimated_bytes(&self) -> u64 {
        self.estimated_bytes.load(Ordering::Relaxed)
    }

    /// Accurate measurement of the segment's in-memory footprint.
    ///
    /// Sums the memory of frozen `RecordBatch`es plus a `finish_cloned()`
    /// measurement of the active column builders. This is significantly more
    /// accurate than [`estimated_bytes`](Self::estimated_bytes) for
    /// dictionary-encoded columns (which can report ~40x too large via raw
    /// batch sizes) but more expensive due to the `finish_cloned()` call.
    ///
    /// Use this for precise byte-threshold checks; use `estimated_bytes()` as
    /// a fast pre-filter to avoid calling this on every batch.
    pub fn estimate_builder_memory(&self) -> u64 {
        let guard = self
            .buffer
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let frozen_bytes: u64 = guard
            .frozen
            .iter()
            .flat_map(|b| b.columns().iter())
            .map(|c| c.get_array_memory_size() as u64)
            .sum();

        let builder_bytes = guard.builders.estimate_memory_bytes();

        drop(guard);

        frozen_bytes + builder_bytes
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

// ─── Segment trait implementation ──────────────────────────────────────

impl Segment for MutableSegment {
    fn can_use_index(&self, _request: &AggregationRequest) -> bool {
        // Mutable segments have no star-tree index.
        false
    }

    fn row_count(&self) -> Option<usize> {
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let bitmap = bitmap_lock.read().ok()?;
            usize::try_from(bitmap.len()).ok()
        } else {
            Some(self.num_rows())
        }
    }

    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        tracing::debug!(rows = self.num_rows(), "memory scan");
        let handle = tokio::runtime::Handle::try_current()
            .context("MutableSegment::query requires an active tokio runtime")?;
        tokio::task::block_in_place(|| handle.block_on(self.query_async(request)))
    }
}

impl MutableSegment {
    /// Async implementation of the in-memory aggregation query.
    async fn query_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let t_total = Instant::now();

        let t0 = Instant::now();
        let needed = crate::parquet_segment::needed_columns(request);
        let indices: Vec<usize> = needed
            .iter()
            .filter_map(|name| self.schema.index_of(name).ok())
            .collect();
        let batches = if indices.is_empty() {
            self.snapshot()?
        } else {
            self.snapshot_projected(Some(&indices))?
        };
        let snapshot_us = t0.elapsed().as_micros();

        if batches.is_empty() {
            let schema = build_empty_result_schema(request, &self.schema)?;
            return Ok(RecordBatch::new_empty(schema));
        }

        let batch_count = batches.len();
        let row_count: usize = batches.iter().map(|b| b.num_rows()).sum();

        let has_hll = request
            .aggregates
            .iter()
            .any(|a| a.function == AggFunction::DistinctCountHll);

        let t0 = Instant::now();
        let raw_for_hll = if has_hll {
            Some(project_batches_for_hll(&batches, request)?)
        } else {
            None
        };
        let hll_clone_us = t0.elapsed().as_micros();

        let t0 = Instant::now();
        let batch_schema = batches[0].schema();
        let mem_table = MemTable::try_new(batch_schema, vec![batches])
            .context("failed to create MemTable from mutable segment snapshot")?;
        let memtable_us = t0.elapsed().as_micros();

        let t0 = Instant::now();
        let ctx = self.query_ctx.get_or_init(|| {
            SessionContext::new_with_config(
                datafusion::prelude::SessionConfig::new().with_target_partitions(1),
            )
        });
        let mut df = ctx
            .read_table(Arc::new(mem_table))
            .context("failed to create DataFrame from MemTable")?;
        let ctx_us = t0.elapsed().as_micros();
        let table_us = 0u128;

        let t0 = Instant::now();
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

        // Apply range predicates as filters.
        for rp in &request.range_predicates {
            if let Some(ref lower) = rp.lower {
                let bound_expr = if rp.lower_inclusive {
                    col(&rp.column).gt_eq(lit(lower.as_str()))
                } else {
                    col(&rp.column).gt(lit(lower.as_str()))
                };
                df = df.filter(bound_expr).with_context(|| {
                    format!("failed to apply lower bound filter on '{}'", rp.column)
                })?;
            }
            if let Some(ref upper) = rp.upper {
                let bound_expr = if rp.upper_inclusive {
                    col(&rp.column).lt_eq(lit(upper.as_str()))
                } else {
                    col(&rp.column).lt(lit(upper.as_str()))
                };
                df = df.filter(bound_expr).with_context(|| {
                    format!("failed to apply upper bound filter on '{}'", rp.column)
                })?;
            }
        }
        let filter_us = t0.elapsed().as_micros();

        let non_hll_aggs: Vec<&AggregateExpr> = request
            .aggregates
            .iter()
            .filter(|a| !has_hll || a.function != AggFunction::DistinctCountHll)
            .collect();

        let t0 = Instant::now();
        let base_batch = if non_hll_aggs.is_empty() {
            if request.group_by.is_empty() {
                RecordBatch::new_empty(Arc::new(datafusion::arrow::datatypes::Schema::empty()))
            } else {
                let group_exprs: Vec<Expr> = request.group_by.iter().map(col).collect();
                let df = df.select(group_exprs)?.distinct()?;
                let batches = df
                    .collect()
                    .await
                    .context("failed to collect distinct keys")?;
                if batches.is_empty() {
                    let fields: Vec<datafusion::arrow::datatypes::Field> = request
                        .group_by
                        .iter()
                        .map(|n| {
                            datafusion::arrow::datatypes::Field::new(
                                n,
                                datafusion::arrow::datatypes::DataType::Utf8,
                                true,
                            )
                        })
                        .collect();
                    RecordBatch::new_empty(Arc::new(datafusion::arrow::datatypes::Schema::new(
                        fields,
                    )))
                } else if batches.len() == 1 {
                    batches.into_iter().next().unwrap()
                } else {
                    let schema = batches[0].schema();
                    datafusion::arrow::compute::concat_batches(&schema, &batches)
                        .context("failed to concat group key batches")?
                }
            }
        } else {
            let group_exprs: Vec<Expr> = request.group_by.iter().map(col).collect();
            let agg_exprs: Vec<Expr> = non_hll_aggs
                .iter()
                .map(|a| build_datafusion_agg_expr(a))
                .collect();

            let df = df
                .aggregate(group_exprs, agg_exprs)
                .context("failed to run DataFrame aggregate")?;

            let result_batches = df
                .collect()
                .await
                .context("failed to collect aggregation results")?;

            if result_batches.is_empty() {
                let schema = build_empty_result_schema(request, &self.schema)?;
                RecordBatch::new_empty(schema)
            } else if result_batches.len() == 1 {
                result_batches
                    .into_iter()
                    .next()
                    .context("internal error: batch count was 1 but iterator was empty")?
            } else {
                let result_schema = result_batches[0].schema();
                datafusion::arrow::compute::concat_batches(&result_schema, &result_batches)
                    .context("failed to concatenate result batches")?
            }
        };
        let exec_us = t0.elapsed().as_micros();

        let hll_us = if has_hll {
            let t0 = Instant::now();
            let result = compute_hll_sketches_for_scan(
                &raw_for_hll.expect("raw_for_hll set when has_hll is true"),
                &base_batch,
                request,
            );
            let elapsed = t0.elapsed().as_micros();

            tracing::info!(
                rows = row_count,
                batches = batch_count,
                snapshot_us,
                hll_clone_us,
                memtable_us,
                ctx_us,
                table_us,
                filter_us,
                exec_us,
                hll_us = elapsed,
                total_us = t_total.elapsed().as_micros(),
                "mutable_segment query timing"
            );

            return result;
        } else {
            0u128
        };

        tracing::info!(
            rows = row_count,
            batches = batch_count,
            snapshot_us,
            hll_clone_us,
            memtable_us,
            ctx_us,
            table_us,
            filter_us,
            exec_us,
            hll_us,
            total_us = t_total.elapsed().as_micros(),
            "mutable_segment query timing"
        );

        Ok(base_batch)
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

        assert_eq!(seg.num_rows(), 0);

        seg.append(make_batch(&schema, &[1, 2, 3]), 10)
            .expect("append should succeed");
        assert_eq!(seg.num_rows(), 3);

        seg.append(make_batch(&schema, &[4, 5]), 15)
            .expect("append should succeed");
        assert_eq!(seg.num_rows(), 5);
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

        let total_rows: usize = snap.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3);

        assert_eq!(seg.num_rows(), 3, "row count unchanged after snapshot");

        let snap2 = seg.snapshot().expect("snapshot should succeed");
        let total_rows2: usize = snap2.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows2, 3, "second snapshot still has all rows");
    }

    #[test]
    fn freeze_returns_data_and_resets_segment() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 100);

        seg.append(make_batch(&schema, &[1, 2, 3, 4]), 110)
            .expect("append should succeed");
        seg.append(make_batch(&schema, &[5, 6]), 115)
            .expect("append should succeed");

        assert_eq!(seg.num_rows(), 6);

        let (frozen, offset) = seg.freeze().expect("freeze should succeed");
        assert_eq!(offset, 115, "frozen offset should match last append");

        let frozen_rows: usize = frozen.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(frozen_rows, 6);

        assert_eq!(seg.num_rows(), 0, "row count should be 0 after freeze");
        let snap = seg.snapshot().expect("snapshot should succeed");
        assert!(snap.is_empty(), "snapshot after freeze should be empty");
    }

    #[test]
    fn row_count_tracking_via_atomic() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 2, 50);

        assert_eq!(seg.num_rows(), 0);
        assert_eq!(seg.partition(), 2);
        assert_eq!(seg.start_offset(), 50);
        assert_eq!(seg.latest_offset(), 50);

        seg.append(make_batch(&schema, &[1]), 51)
            .expect("append should succeed");
        assert_eq!(seg.num_rows(), 1);

        seg.append(make_batch(&schema, &[2, 3]), 53)
            .expect("append should succeed");
        assert_eq!(seg.num_rows(), 3);

        seg.append(make_batch(&schema, &[4, 5, 6, 7]), 57)
            .expect("append should succeed");
        assert_eq!(seg.num_rows(), 7);

        let (_batches, _offset) = seg.freeze().expect("freeze should succeed");
        assert_eq!(seg.num_rows(), 0);

        seg.append(make_batch(&schema, &[8, 9]), 60)
            .expect("append should succeed");
        assert_eq!(seg.num_rows(), 2);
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
                    let _count = reader_seg.num_rows();
                }
            }));
        }

        writer.join().expect("writer should complete");
        for r in readers {
            r.join().expect("reader should complete");
        }

        assert_eq!(seg.num_rows(), 100);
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

    /// Extract string values from an Arrow array (handles Utf8, Utf8View, and Dictionary).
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
            DataType::Dictionary(_, _) => {
                let cast = datafusion::arrow::compute::cast(array, &DataType::Utf8)
                    .expect("failed to cast Dictionary to Utf8");
                let arr = cast.as_string::<i32>();
                (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
            }
            other => panic!("expected Utf8, Utf8View, or Dictionary string column, got {other}"),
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
            range_predicates: vec![],
            exclusion_predicates: vec![],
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
            range_predicates: vec![],
            exclusion_predicates: vec![],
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
            range_predicates: vec![],
            exclusion_predicates: vec![],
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
            range_predicates: vec![],
            exclusion_predicates: vec![],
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
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            !seg.can_use_index(&empty_request),
            "mutable segments should never report index availability, even for empty requests"
        );
    }

    // ─── Upsert bitmap tests ──────────────────────────────────────────

    #[test]
    fn new_with_upsert_enables_bitmap() {
        let schema = test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);
        assert!(seg.is_upsert(), "upsert segment should report is_upsert");

        let plain = MutableSegment::new(Arc::clone(&schema), 0, 0);
        assert!(
            !plain.is_upsert(),
            "plain segment should not report is_upsert"
        );
    }

    #[test]
    fn append_returns_correct_start_row_index() {
        let schema = test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

        let start0 = seg
            .append(make_batch(&schema, &[10, 20, 30]), 1)
            .expect("append should succeed");
        assert_eq!(start0, 0, "first batch starts at row 0");

        let start1 = seg
            .append(make_batch(&schema, &[40, 50]), 2)
            .expect("append should succeed");
        assert_eq!(start1, 3, "second batch starts at row 3");

        let start2 = seg
            .append(make_batch(&schema, &[60]), 3)
            .expect("append should succeed");
        assert_eq!(start2, 5, "third batch starts at row 5");
    }

    #[test]
    fn snapshot_filters_invalidated_rows() {
        let schema = test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

        seg.append(make_batch(&schema, &[10, 20, 30]), 1)
            .expect("append should succeed");
        seg.append(make_batch(&schema, &[40, 50]), 2)
            .expect("append should succeed");

        assert_eq!(seg.num_rows(), 5);

        // Invalidate rows 1 (value=20) and 3 (value=40).
        seg.invalidate_row(1).expect("invalidate should succeed");
        seg.invalidate_row(3).expect("invalidate should succeed");

        let snap = seg.snapshot().expect("snapshot should succeed");
        let total_rows: usize = snap.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3, "snapshot should contain only 3 valid rows");

        // Verify the values are [10, 30, 50] — the non-invalidated rows.
        let mut values: Vec<i64> = Vec::new();
        for batch in &snap {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("should be Int64Array");
            for i in 0..arr.len() {
                values.push(arr.value(i));
            }
        }
        assert_eq!(
            values,
            vec![10, 30, 50],
            "only non-invalidated values should remain"
        );
    }

    #[test]
    fn freeze_returns_only_valid_rows_and_resets_bitmap() {
        let schema = test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

        seg.append(make_batch(&schema, &[1, 2, 3, 4, 5]), 10)
            .expect("append should succeed");

        // Invalidate rows 0 and 2.
        seg.invalidate_row(0).expect("invalidate should succeed");
        seg.invalidate_row(2).expect("invalidate should succeed");

        let (frozen, offset) = seg.freeze().expect("freeze should succeed");
        assert_eq!(offset, 10);

        let total_rows: usize = frozen.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3, "freeze should return only 3 valid rows");

        let mut values: Vec<i64> = Vec::new();
        for batch in &frozen {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("should be Int64Array");
            for i in 0..arr.len() {
                values.push(arr.value(i));
            }
        }
        assert_eq!(
            values,
            vec![2, 4, 5],
            "only non-invalidated values should be frozen"
        );

        // After freeze, segment should be empty and bitmap should be reset.
        assert_eq!(seg.num_rows(), 0, "row count should be 0 after freeze");
        let snap = seg.snapshot().expect("snapshot should succeed");
        assert!(snap.is_empty(), "snapshot after freeze should be empty");
    }

    #[test]
    fn mark_row_valid_restores_invalidated_row() {
        let schema = test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

        seg.append(make_batch(&schema, &[10, 20, 30]), 1)
            .expect("append should succeed");

        seg.invalidate_row(1).expect("invalidate should succeed");

        let snap = seg.snapshot().expect("snapshot should succeed");
        let total: usize = snap.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 2, "should have 2 rows after invalidation");

        seg.mark_row_valid(1).expect("mark_valid should succeed");

        let snap = seg.snapshot().expect("snapshot should succeed");
        let total: usize = snap.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 3, "should have 3 rows after restoring");
    }

    #[test]
    fn append_only_segment_snapshot_and_freeze_unaffected() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(make_batch(&schema, &[1, 2, 3]), 5)
            .expect("append should succeed");

        let snap = seg.snapshot().expect("snapshot should succeed");
        let total: usize = snap.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 3, "append-only snapshot should return all rows");

        let (frozen, _offset) = seg.freeze().expect("freeze should succeed");
        let total: usize = frozen.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 3, "append-only freeze should return all rows");
    }

    #[test]
    fn filter_batches_by_bitmap_multi_batch() {
        let schema = test_schema();
        let b1 = make_batch(&schema, &[10, 20]);
        let b2 = make_batch(&schema, &[30, 40, 50]);
        let b3 = make_batch(&schema, &[60]);

        let mut bitmap = RoaringBitmap::new();
        // Mark rows 0 (10), 2 (30), 4 (50), 5 (60) as valid.
        bitmap.insert(0);
        bitmap.insert(2);
        bitmap.insert(4);
        bitmap.insert(5);

        let filtered =
            filter_batches_by_bitmap(&[b1, b2, b3], &bitmap).expect("filter should succeed");

        let mut values: Vec<i64> = Vec::new();
        for batch in &filtered {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("should be Int64Array");
            for i in 0..arr.len() {
                values.push(arr.value(i));
            }
        }
        assert_eq!(
            values,
            vec![10, 30, 50, 60],
            "only bitmap-valid rows should remain"
        );
    }

    #[test]
    fn snapshot_projected_returns_subset_columns() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA"],
                &["US", "US"],
                &[8_000_000, 4_000_000],
            ),
            1,
        )
        .expect("append should succeed");

        let batches = seg
            .snapshot_projected(Some(&[0, 2]))
            .expect("projected snapshot should succeed");

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_columns(), 2);
        assert_eq!(batches[0].schema().field(0).name(), "city");
        assert_eq!(batches[0].schema().field(1).name(), "population");
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[test]
    fn snapshot_projected_with_bitmap_filters_correctly() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA", "CHI"],
                &["US", "US", "US"],
                &[8_000_000, 4_000_000, 2_700_000],
            ),
            1,
        )
        .expect("append should succeed");

        seg.valid_doc_ids
            .as_ref()
            .unwrap()
            .write()
            .unwrap()
            .remove(1);

        let batches = seg
            .snapshot_projected(Some(&[0, 2]))
            .expect("projected snapshot should succeed");

        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0].num_columns(),
            2,
            "should have 2 projected columns"
        );
        assert_eq!(
            batches[0].num_rows(),
            2,
            "should have 2 rows after bitmap filter"
        );

        let pops = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("should be Int64Array");
        assert_eq!(pops.value(0), 8_000_000);
        assert_eq!(pops.value(1), 2_700_000);
    }

    #[test]
    fn snapshot_projected_none_returns_all_columns() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(make_city_batch(&schema, &["NYC"], &["US"], &[8_000_000]), 1)
            .expect("append should succeed");

        let batches = seg
            .snapshot_projected(None)
            .expect("full snapshot should succeed");

        assert_eq!(
            batches[0].num_columns(),
            3,
            "None projection returns all columns"
        );
    }
    // ─── Filter-before-cast performance test ─────────────────────────────

    /// Verify that snapshot() scales with live rows, not physical rows.
    ///
    /// FLA-39 reordered snapshot to filter dead rows by bitmap BEFORE casting
    /// dict→Utf8. This test creates a segment with 10x write amplification
    /// (10,000 physical rows, 1,000 live) and compares snapshot time against
    /// a baseline segment with only 1,000 physical rows. If the optimization
    /// works, the amplified segment should be FASTER than baseline (it
    /// casts 10x fewer rows).
    ///
    /// The assertion uses 2x as the threshold: with filter-before-cast,
    /// the amplified segment casts only 1,000 live rows vs the baseline's
    /// 10,000, so it should actually be faster. We allow up to 2x to
    /// absorb CI variance, but the real ratio should be well below 1.0.
    #[test]
    fn snapshot_scales_with_live_rows_not_physical_rows() {
        use std::time::Instant;

        // Use a schema with multiple Utf8 columns to make the dict→Utf8 cast
        // cost dominate over bitmap filtering overhead.
        let schema = segment_test_schema(); // city (Utf8), country (Utf8), population (Int64)
        let physical_rows: i32 = 10_000;
        let live_rows: i32 = 1_000;
        let batch_size: i32 = 100;

        // Helper: populate a segment with `physical_rows` rows in batches.
        let populate = |seg: &MutableSegment| {
            for chunk_start in (0..physical_rows).step_by(batch_size as usize) {
                let chunk_end = (chunk_start + batch_size).min(physical_rows);
                let cities: Vec<String> = (chunk_start..chunk_end)
                    .map(|i| format!("city_{i}"))
                    .collect();
                let countries: Vec<String> = (chunk_start..chunk_end)
                    .map(|i| format!("country_{}", i % 50))
                    .collect();
                let populations: Vec<i64> = (chunk_start..chunk_end).map(i64::from).collect();
                let city_refs: Vec<&str> = cities.iter().map(String::as_str).collect();
                let country_refs: Vec<&str> = countries.iter().map(String::as_str).collect();
                let batch = make_city_batch(&schema, &city_refs, &country_refs, &populations);
                seg.append(batch, i64::from(chunk_end - 1))
                    .expect("append should succeed");
            }
        };

        // ─── Baseline: 10,000 physical rows, ALL live ───────────────────
        // Represents the "worst case" — cast all 10,000 rows.
        let baseline_seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);
        populate(&baseline_seg);

        // ─── Amplified: 10,000 physical rows, only 1,000 live ───────────
        // Same internal layout (same frozen batches), but 9,000 rows
        // invalidated. With filter-before-cast, only 1,000 rows are cast.
        let amplified_seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);
        populate(&amplified_seg);

        let dead_count = physical_rows - live_rows;
        for i in 0..dead_count {
            amplified_seg
                .invalidate_row(u32::try_from(i).expect("row index fits u32"))
                .expect("invalidate should succeed");
        }

        // Warm up: 3 calls to stabilize caches and JIT effects.
        let warmup = 3;
        for _ in 0..warmup {
            std::hint::black_box(baseline_seg.snapshot().expect("baseline warmup"));
            std::hint::black_box(amplified_seg.snapshot().expect("amplified warmup"));
        }

        let iterations = 50;

        let baseline_start = Instant::now();
        for _ in 0..iterations {
            let snap = baseline_seg
                .snapshot()
                .expect("baseline snapshot should succeed");
            std::hint::black_box(&snap);
        }
        let baseline_elapsed = baseline_start.elapsed();

        let amplified_start = Instant::now();
        for _ in 0..iterations {
            let snap = amplified_seg
                .snapshot()
                .expect("amplified snapshot should succeed");
            std::hint::black_box(&snap);
        }
        let amplified_elapsed = amplified_start.elapsed();

        // ─── Verify correctness ──────────────────────────────────────────
        let snap = amplified_seg
            .snapshot()
            .expect("snapshot for correctness check");
        let snap_rows: usize = snap.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            snap_rows,
            usize::try_from(live_rows).expect("live_rows fits usize"),
            "amplified snapshot should contain only live rows"
        );

        // ─── Performance assertion ───────────────────────────────────────
        // Both segments have identical physical layout (10k rows, same
        // frozen batches). The only difference: the amplified segment has
        // 9,000 invalidated rows, so filter-before-cast means it casts
        // only 1,000 rows vs the baseline's 10,000.
        //
        // Expected: amplified_time < baseline_time (casting 10x fewer rows).
        // Threshold 0.95: requires amplified to be faster than baseline.
        // Without filter-before-cast, amplified would be SLOWER (same cast
        // + extra bitmap walk ≈ 1.1-1.3x). Being faster at all is only
        // possible when the optimization is active.
        let ratio = amplified_elapsed.as_nanos() as f64 / baseline_elapsed.as_nanos() as f64;

        assert!(
            ratio < 0.95,
            "Amplified snapshot (1k live / 10k physical) took {ratio:.2}x vs baseline \
             (10k live / 10k physical). baseline: {baseline_elapsed:?}, \
             amplified: {amplified_elapsed:?}. \
             Expected < 0.95x — filter-before-cast should make the amplified case \
             faster since it casts 10x fewer rows."
        );
    }

    // ─── Estimated byte-size tracking tests ─────────────────────────────

    #[test]
    fn estimated_bytes_tracks_appended_data() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        assert_eq!(
            seg.estimated_bytes(),
            0,
            "estimated_bytes should start at 0"
        );

        seg.append(make_batch(&schema, &[1, 2, 3]), 10)
            .expect("append should succeed");
        assert!(
            seg.estimated_bytes() > 0,
            "estimated_bytes should be > 0 after appending data"
        );

        let after_first = seg.estimated_bytes();
        seg.append(make_batch(&schema, &[4, 5]), 15)
            .expect("append should succeed");
        assert!(
            seg.estimated_bytes() > after_first,
            "estimated_bytes should increase after appending more data"
        );
    }

    #[test]
    fn estimated_bytes_resets_on_freeze() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(make_batch(&schema, &[1, 2, 3, 4]), 10)
            .expect("append should succeed");
        assert!(
            seg.estimated_bytes() > 0,
            "estimated_bytes should be > 0 before freeze"
        );

        let (_frozen, _offset) = seg.freeze().expect("freeze should succeed");
        assert_eq!(
            seg.estimated_bytes(),
            0,
            "estimated_bytes should be 0 after freeze"
        );
    }

    #[test]
    fn byte_size_threshold_triggers_before_row_count() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        let max_rows: usize = 100_000;
        let max_bytes: u64 = 1024;

        for i in 0..max_rows {
            let city = format!("city_with_a_long_name_to_inflate_size_{i}");
            let batch = make_city_batch(
                &schema,
                &[&city],
                &["country"],
                &[i64::try_from(i).unwrap()],
            );
            seg.append(batch, i64::try_from(i).unwrap())
                .expect("append should succeed");

            let should_flush_rows = seg.num_rows() >= max_rows;
            let should_flush_bytes = seg.estimated_bytes() >= max_bytes;

            if should_flush_rows || should_flush_bytes {
                assert!(
                    should_flush_bytes,
                    "byte-size threshold ({} bytes >= {max_bytes}) should fire before \
                     row-count threshold ({} rows < {max_rows})",
                    seg.estimated_bytes(),
                    seg.num_rows(),
                );
                assert!(
                    !should_flush_rows,
                    "row-count threshold should NOT have fired yet — \
                     byte-size should trigger first with wide rows"
                );
                return;
            }
        }
        panic!("neither threshold triggered — test setup is wrong");
    }

    // ─── Accurate builder memory estimation tests ───────────────────────

    #[test]
    fn estimate_builder_memory_returns_nonzero_after_append() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        let baseline = seg.estimate_builder_memory();
        // Empty builders may have some baseline overhead from Arrow array
        // metadata structures, so we don't assert exactly 0.

        seg.append(make_batch(&schema, &[1, 2, 3]), 10)
            .expect("append should succeed");
        assert!(
            seg.estimate_builder_memory() > baseline,
            "builder memory should increase after appending data"
        );
    }

    #[test]
    fn estimate_builder_memory_smaller_than_estimated_bytes_for_dict_columns() {
        // Dictionary-encoded string columns should be much smaller when
        // measured via finish_cloned() + get_array_memory_size() compared
        // to the raw batch-level estimated_bytes() which sums individual
        // batch column sizes (no dictionary sharing).
        let schema = segment_test_schema(); // city (Utf8→Dict), country (Utf8→Dict), pop (Int64)
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        // Append many rows with repeated string values to maximize
        // dictionary compression benefit.
        for i in 0..500 {
            let city = format!("city_{}", i % 10); // 10 unique cities
            let country = format!("country_{}", i % 5); // 5 unique countries
            let batch = make_city_batch(&schema, &[&city], &[&country], &[i64::from(i)]);
            seg.append(batch, i64::from(i))
                .expect("append should succeed");
        }

        let fast_estimate = seg.estimated_bytes();
        let accurate_estimate = seg.estimate_builder_memory();

        assert!(accurate_estimate > 0, "accurate estimate should be > 0");
        assert!(
            accurate_estimate < fast_estimate,
            "accurate builder memory ({accurate_estimate}) should be smaller than \
             raw estimated_bytes ({fast_estimate}) for dictionary-encoded columns"
        );
    }

    #[test]
    fn estimate_builder_memory_includes_frozen_and_active() {
        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        // Append enough rows to trigger a builder flush to frozen batches.
        // BUILDER_FLUSH_THRESHOLD is 10,000.
        let values: Vec<i64> = (0..10_001).collect();
        seg.append(make_batch(&schema, &values), 10_000)
            .expect("append should succeed");

        // After appending 10,001 rows, the builder should have flushed
        // at least once (10,000 rows → frozen) with 1 row in the builder.
        let memory = seg.estimate_builder_memory();
        assert!(
            memory > 0,
            "builder memory should include frozen batches + active builder"
        );
    }

    // ─── Segment::row_count() tests ──────────────────────────────────

    #[test]
    fn row_count_append_only_returns_num_rows() {
        use crate::segment_query::Segment;

        let schema = test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        assert_eq!(seg.row_count(), Some(0));

        seg.append(make_batch(&schema, &[1, 2, 3]), 10)
            .expect("append should succeed");
        assert_eq!(seg.row_count(), Some(3));
    }

    #[test]
    fn row_count_upsert_reflects_live_rows_after_invalidation() {
        use crate::segment_query::Segment;

        let schema = test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

        seg.append(make_batch(&schema, &[10, 20, 30, 40, 50]), 10)
            .expect("append should succeed");
        assert_eq!(
            seg.row_count(),
            Some(5),
            "all 5 rows valid before invalidation"
        );

        seg.invalidate_row(1).expect("invalidate should succeed");
        seg.invalidate_row(3).expect("invalidate should succeed");
        assert_eq!(
            seg.row_count(),
            Some(3),
            "only 3 live rows after invalidating rows 1 and 3"
        );
    }
}
