// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! In-memory mutable segment for real-time streaming ingestion.
//!
//! Buffers `RecordBatch`es from a single Kafka partition and serves snapshot
//! reads for queries. See the streaming ingestion design doc for the full
//! concurrency model.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::Weak;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, BooleanBuilder, Float32Array, Float64Array, Int64Array,
    RecordBatch, StringArray, StringBuilder, StringDictionaryBuilder, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use roaring::RoaringBitmap;

use crate::ingestion::forward_index::DictColumn;

/// A schema-validated input batch and the offset it was admitted at.
#[derive(Debug)]
pub(crate) struct PreparedAppend {
    batch: RecordBatch,
    offset: i64,
}

/// A frozen non-string chunk: the builders' Arrow arrays at the flush threshold.
#[derive(Debug)]
struct PrimitiveBatch {
    batch: RecordBatch,
}
impl std::ops::Deref for PrimitiveBatch {
    type Target = RecordBatch;
    fn deref(&self) -> &RecordBatch {
        &self.batch
    }
}

/// Frozen persistence input: the batches a seal writes, cheap to clone.
#[derive(Clone, Debug)]
pub struct CapturedInput(Arc<Vec<RecordBatch>>);
impl std::ops::Deref for CapturedInput {
    type Target = [RecordBatch];
    fn deref(&self) -> &[RecordBatch] {
        &self.0
    }
}
impl AsRef<[RecordBatch]> for CapturedInput {
    fn as_ref(&self) -> &[RecordBatch] {
        self
    }
}
impl<'a> IntoIterator for &'a CapturedInput {
    type Item = &'a RecordBatch;
    type IntoIter = std::slice::Iter<'a, RecordBatch>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

struct PrimitiveBuilder {
    builder: Box<dyn ArrayBuilder>,
}
impl PrimitiveBuilder {
    const fn new(builder: Box<dyn ArrayBuilder>) -> Self {
        Self { builder }
    }
    fn snapshot(&self) -> ArrayRef {
        self.builder.finish_cloned()
    }
    fn freeze(&mut self) -> ArrayRef {
        self.builder.finish()
    }
}

use crate::segment_index::{self, Predicate, Pruned, SegmentIndex, StatisticsIndex};
use crate::segment_indexes::{ColumnStatValue, ColumnStats};
use crate::segment_query::{AggregationRequest, Segment, filter_batches_by_bitmap};

// ─── Column builders ────────────────────────────────────────────────

const INITIAL_BUILDER_CAPACITY: usize = 4096;

/// String columns, held as a dictionary. `Utf8View` is what `DataFusion`
/// gives a table created from a Parquet file; it is stored exactly like
/// `Utf8` and cast back to the table's type on the way out.
const fn is_string_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::Utf8View)
}

/// The batch with every `Utf8View` column as `Utf8`, the form the dictionary
/// columns ingest. A batch without such a column is returned as is.
fn normalize_string_views(batch: RecordBatch) -> Result<RecordBatch> {
    if !batch
        .columns()
        .iter()
        .any(|column| column.data_type() == &DataType::Utf8View)
    {
        return Ok(batch);
    }
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            if column.data_type() == &DataType::Utf8View {
                datafusion::arrow::compute::cast(column.as_ref(), &DataType::Utf8)
                    .context("failed to read a Utf8View column as Utf8")
            } else {
                Ok(Arc::clone(column))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let fields = batch
        .schema()
        .fields()
        .iter()
        .map(|field| {
            if field.data_type() == &DataType::Utf8View {
                Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8))
            } else {
                Arc::clone(field)
            }
        })
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .context("failed to rebuild a batch with Utf8 string columns")
}

/// Total bytes of the present values of a string column.
/// Whether `data_type` is a fixed-width scalar the mutable segment stores:
/// Boolean, the signed and unsigned integers, Float32/64, Date32/64 and
/// Timestamp.
const fn is_scalar_column_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
    )
}

fn make_builder(dt: &DataType) -> Result<Box<dyn ArrayBuilder>> {
    match dt {
        DataType::Utf8 => Ok(Box::new(StringDictionaryBuilder::<Int32Type>::new())),
        DataType::List(field) if field.data_type() == &DataType::Utf8 => Ok(Box::new(
            datafusion::arrow::array::ListBuilder::new(StringBuilder::new())
                .with_field(field.clone()),
        )),
        // Every other supported type is a fixed-width scalar. Arrow's own
        // factory returns the typed builder, so the column keeps its declared
        // Arrow type (no widening).
        scalar if is_scalar_column_type(scalar) => Ok(datafusion::arrow::array::make_builder(
            scalar,
            INITIAL_BUILDER_CAPACITY,
        )),
        other => bail!("unsupported column type for builder: {other}"),
    }
}

/// Copy the values of a primitive array into its matching typed builder.
fn append_primitive_values<T>(builder: &mut dyn ArrayBuilder, array: &dyn Array) -> Result<()>
where
    T: datafusion::arrow::datatypes::ArrowPrimitiveType,
{
    let arr = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::PrimitiveArray<T>>()
        .with_context(|| format!("array type does not match its schema type {}", T::DATA_TYPE))?;
    let b = builder
        .as_any_mut()
        .downcast_mut::<datafusion::arrow::array::PrimitiveBuilder<T>>()
        .with_context(|| {
            format!(
                "builder type does not match its schema type {}",
                T::DATA_TYPE
            )
        })?;
    for i in 0..arr.len() {
        if arr.is_null(i) {
            b.append_null();
        } else {
            b.append_value(arr.value(i));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn append_array_to_builder(builder: &mut dyn ArrayBuilder, array: &dyn Array) -> Result<()> {
    use datafusion::arrow::datatypes::{
        Date32Type, Date64Type, Float32Type, Float64Type, Int8Type, Int16Type, Int64Type, TimeUnit,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    };
    match array.data_type() {
        DataType::List(field) if field.data_type() == &DataType::Utf8 => {
            let array = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::ListArray>()
                .context("expected List array")?;
            let builder = builder
                .as_any_mut()
                .downcast_mut::<datafusion::arrow::array::ListBuilder<StringBuilder>>()
                .context("expected Utf8 List builder")?;
            let strings = array
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .context("expected Utf8 child")?;
            for row in 0..array.len() {
                if array.is_valid(row) {
                    let start = usize::try_from(array.value_offsets()[row])?;
                    let end = usize::try_from(array.value_offsets()[row + 1])?;
                    for child in start..end {
                        builder
                            .values()
                            .append_option(strings.is_valid(child).then(|| strings.value(child)));
                    }
                }
                builder.append(array.is_valid(row));
            }
        }
        DataType::Int8 => append_primitive_values::<Int8Type>(builder, array)?,
        DataType::Int16 => append_primitive_values::<Int16Type>(builder, array)?,
        DataType::Int32 => append_primitive_values::<Int32Type>(builder, array)?,
        DataType::Int64 => append_primitive_values::<Int64Type>(builder, array)?,
        DataType::UInt8 => append_primitive_values::<UInt8Type>(builder, array)?,
        DataType::UInt16 => append_primitive_values::<UInt16Type>(builder, array)?,
        DataType::UInt32 => append_primitive_values::<UInt32Type>(builder, array)?,
        DataType::UInt64 => append_primitive_values::<UInt64Type>(builder, array)?,
        DataType::Float32 => append_primitive_values::<Float32Type>(builder, array)?,
        DataType::Float64 => append_primitive_values::<Float64Type>(builder, array)?,
        DataType::Date32 => append_primitive_values::<Date32Type>(builder, array)?,
        DataType::Date64 => append_primitive_values::<Date64Type>(builder, array)?,
        DataType::Timestamp(TimeUnit::Second, _) => {
            append_primitive_values::<TimestampSecondType>(builder, array)?;
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            append_primitive_values::<TimestampMillisecondType>(builder, array)?;
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            append_primitive_values::<TimestampMicrosecondType>(builder, array)?;
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            append_primitive_values::<TimestampNanosecondType>(builder, array)?;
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

/// Min/max of one appended array as [`ColumnStatValue`]s, for the buffer's
/// per-column statistics.
///
/// Timestamp values are normalized to epoch MILLISECONDS so they compare in
/// the same unit as predicate bounds (the optimizer normalizes all Timestamp
/// literals to millis). The min is floored and the max is ceiled so sub-
/// millisecond truncation can only WIDEN the range — pruning stays sound.
/// Returns `None` for types without stats support (e.g. Boolean) and for
/// all-null arrays; absent stats simply never prune.
fn int_min_max<T>(array: &dyn Array) -> Option<(ColumnStatValue, ColumnStatValue)>
where
    T: datafusion::arrow::datatypes::ArrowNumericType,
    T::Native: Into<i64>,
{
    let arr = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::PrimitiveArray<T>>()?;
    let min = datafusion::arrow::compute::min(arr)?;
    let max = datafusion::arrow::compute::max(arr)?;
    Some((
        ColumnStatValue::Int64(min.into()),
        ColumnStatValue::Int64(max.into()),
    ))
}

fn array_min_max(array: &dyn Array) -> Option<(ColumnStatValue, ColumnStatValue)> {
    use datafusion::arrow::compute;
    use datafusion::arrow::datatypes::TimeUnit;

    match array.data_type() {
        // Every integer type up to Int64, and Date32 (days) / Date64 (epoch
        // milliseconds), keep their raw value as an `Int64` stat: the form the
        // Parquet statistics use and the form predicate bounds are parsed in.
        DataType::Int8 => int_min_max::<datafusion::arrow::datatypes::Int8Type>(array),
        DataType::Int16 => int_min_max::<datafusion::arrow::datatypes::Int16Type>(array),
        DataType::Int32 => int_min_max::<datafusion::arrow::datatypes::Int32Type>(array),
        DataType::Int64 => int_min_max::<datafusion::arrow::datatypes::Int64Type>(array),
        DataType::UInt8 => int_min_max::<datafusion::arrow::datatypes::UInt8Type>(array),
        DataType::UInt16 => int_min_max::<datafusion::arrow::datatypes::UInt16Type>(array),
        DataType::UInt32 => int_min_max::<datafusion::arrow::datatypes::UInt32Type>(array),
        DataType::Date32 => int_min_max::<datafusion::arrow::datatypes::Date32Type>(array),
        DataType::Date64 => int_min_max::<datafusion::arrow::datatypes::Date64Type>(array),
        // Values above `i64::MAX` have no `Int64` form (see `ColumnStatValue`).
        DataType::UInt64 => {
            let arr = array.as_any().downcast_ref::<UInt64Array>()?;
            Some((
                ColumnStatValue::UInt64(compute::min(arr)?),
                ColumnStatValue::UInt64(compute::max(arr)?),
            ))
        }
        DataType::Float32 => {
            let arr = array.as_any().downcast_ref::<Float32Array>()?;
            Some((
                ColumnStatValue::Float32(compute::min(arr)?),
                ColumnStatValue::Float32(compute::max(arr)?),
            ))
        }
        DataType::Timestamp(unit, _) => {
            // Reinterpret as raw Int64 in the column's own unit, then
            // convert to millis: floor the min, ceil the max.
            let raw = compute::cast(array, &DataType::Int64).ok()?;
            let raw = raw.as_any().downcast_ref::<Int64Array>()?;
            let raw_min = compute::min(raw)?;
            let raw_max = compute::max(raw)?;
            let (min_ms, max_ms) = match unit {
                TimeUnit::Second => (raw_min.checked_mul(1_000)?, raw_max.checked_mul(1_000)?),
                TimeUnit::Millisecond => (raw_min, raw_max),
                TimeUnit::Microsecond => {
                    (raw_min.div_euclid(1_000), -((-raw_max).div_euclid(1_000)))
                }
                TimeUnit::Nanosecond => (
                    raw_min.div_euclid(1_000_000),
                    -((-raw_max).div_euclid(1_000_000)),
                ),
            };
            Some((
                ColumnStatValue::Int64(min_ms),
                ColumnStatValue::Int64(max_ms),
            ))
        }
        DataType::Float64 => {
            let arr = array.as_any().downcast_ref::<Float64Array>()?;
            Some((
                ColumnStatValue::Double(compute::min(arr)?),
                ColumnStatValue::Double(compute::max(arr)?),
            ))
        }
        DataType::Utf8 => {
            let arr = array.as_any().downcast_ref::<StringArray>()?;
            Some((
                ColumnStatValue::Bytes(compute::min_string(arr)?.as_bytes().to_vec()),
                ColumnStatValue::Bytes(compute::max_string(arr)?.as_bytes().to_vec()),
            ))
        }
        _ => None,
    }
}

#[derive(Default)]
struct MutableStats(HashMap<String, ColumnStats>);
impl MutableStats {
    fn get_mut(&mut self, column: &str) -> Option<&mut ColumnStats> {
        self.0.get_mut(column)
    }
    fn get(&self, column: &str) -> Option<&ColumnStats> {
        self.0.get(column)
    }
    fn insert(&mut self, column: &str, value: ColumnStats) {
        self.0.insert(column.to_owned(), value);
    }
    #[cfg(test)]
    fn clear(&mut self) {
        self.0.clear();
    }
    fn index<'a>(&'a self) -> StatisticsIndex<impl Fn(&str) -> Option<&'a ColumnStats>> {
        StatisticsIndex(move |column: &str| self.get(column))
    }
}
impl std::ops::Index<&str> for MutableStats {
    type Output = ColumnStats;
    fn index(&self, column: &str) -> &ColumnStats {
        self.get(column).expect("column stats")
    }
}

/// Widen the stats entry for `column` to cover a new batch's min/max.
///
/// A `NaN` bound is kept once seen: the query's filter sorts `NaN` beyond every
/// number, so a range that lost it would rule out a row that matches.
fn merge_column_stats(
    stats: &mut MutableStats,
    column: &str,
    batch_min: ColumnStatValue,
    batch_max: ColumnStatValue,
) {
    use std::cmp::Ordering;
    if let Some(entry) = stats.get_mut(column) {
        if batch_min.is_nan() || batch_min.partial_cmp(&entry.min) == Some(Ordering::Less) {
            entry.min = batch_min;
        }
        if batch_max.is_nan() || batch_max.partial_cmp(&entry.max) == Some(Ordering::Greater) {
            entry.max = batch_max;
        }
    } else {
        stats.insert(
            column,
            ColumnStats {
                min: batch_min,
                max: batch_max,
                // The mutable segment does not track null counts: `None`
                // means unknown, which is accurate. Its stats feed pruning
                // only (statistics pruning, null-agnostic) — vacuous
                // -predicate elision (FLA-106) never applies here because
                // a mutable segment has no star-tree.
                null_count: None,
                // A NaN is kept in the bounds themselves (see above).
                may_hold_nan: false,
            },
        );
    }
}

/// The dictionary columns' forward indexes, which list the rows holding a
/// value. One pass over the column answers a whole `IN` list.
struct DictionaryIndex<'a>(&'a SegmentBuffer);

impl SegmentIndex for DictionaryIndex<'_> {
    fn prune(&self, predicate: &Predicate<'_>) -> anyhow::Result<Pruned> {
        let values: &[String] = match predicate {
            Predicate::Equals(equality) => std::slice::from_ref(&equality.value),
            Predicate::In(list) => &list.values,
            Predicate::Range(_) => return Ok(Pruned::NoOpinion),
        };
        let buffer = self.0;
        let Ok(column) = buffer.output_schema.index_of(predicate.column()) else {
            return Ok(Pruned::NoOpinion);
        };
        let ColSource::Dict(dictionary) = buffer.sources[column] else {
            return Ok(Pruned::NoOpinion);
        };
        let dictionary = &buffer.dicts[dictionary];
        let ids: HashSet<i32> = values
            .iter()
            .filter_map(|value| dictionary.lookup_id(value))
            .collect();
        if ids.is_empty() {
            return Ok(Pruned::Skip);
        }
        Ok(Pruned::rows(dictionary.matching_row_ids(&ids)))
    }
}

/// Where an output column's data is sourced from during reconstruction.
enum ColSource {
    /// Non-string column: index into `ns_builders` and each frozen sub-batch.
    Primitive(usize),
    /// String column: index into `dicts`.
    Dict(usize),
}

/// Combined buffer using the forward-index model (Pinot's consuming-segment
/// design). Non-string columns use Arrow builders + frozen sub-batches
/// (memory-packed, cheap Arc-clone reads). String columns use a segment-level
/// [`DictColumn`] so dict IDs are stable across the whole segment — enabling
/// group-by on integer IDs without materializing strings. Reads assemble full
/// rows by weaving the two sources back together in `sources` order.
struct SegmentBuffer {
    /// Internal output schema: strings as Dictionary<Int32,Utf8>, others native.
    output_schema: SchemaRef,
    /// Sub-schema of the non-string columns (order matches `Primitive` indices).
    ns_schema: SchemaRef,
    /// Per output column, where its data lives.
    sources: Vec<ColSource>,
    /// Active (in-flight) non-string column builders.
    ns_builders: Vec<PrimitiveBuilder>,
    /// Frozen non-string sub-batches (parallel to `frozen_lens`).
    ns_frozen: Vec<PrimitiveBatch>,
    /// Row count of each frozen chunk (authoritative even for all-string tables).
    frozen_lens: Vec<usize>,
    /// Exact Arrow memory of the frozen non-string batches.
    frozen_bytes: usize,
    /// Incremental storage estimate of the active non-string builders (value and
    /// validity bytes) plus the list columns' offsets and child values. Frozen
    /// chunks replace it with their exact Arrow size, which includes capacity.
    active_bytes: usize,
    /// Segment-level string columns; hold ALL rows, never reset mid-segment.
    dicts: Vec<DictColumn>,
    /// Rows already frozen (doc-id offset of the active tail).
    frozen_rows: usize,
    /// Active (in-flight) rows not yet frozen.
    active_rows: usize,
    /// Rows assembled by the live-window snapshot path, before filtering.
    #[cfg(test)]
    snapshot_live_rows: AtomicUsize,
    /// Per-column min/max over every appended row, keyed by column name.
    /// Timestamp values are normalized to epoch milliseconds (matching how
    /// the optimizer normalizes predicate literals). Used by
    /// [`Segment::can_prune`] for stats pruning — the in-memory
    /// equivalent of Parquet footer statistics. Cleared on [`Self::reset`].
    stats: MutableStats,
}

const BUILDER_FLUSH_THRESHOLD: usize = 10_000;

/// Data bytes of one column as the segment stores it (no builder capacity).
fn stored_column_data_bytes(array: &dyn Array) -> usize {
    if matches!(array.data_type(), DataType::List(_)) {
        stored_list_bytes(array)
    } else {
        stored_scalar_bytes(array)
    }
}

/// Value bytes of a non-list column: its declared width plus a validity bit per
/// row. Builders don't retain more than this for the active tail (`finish_cloned`
/// returns length-sized buffers); frozen chunks charge their exact capacity.
fn stored_scalar_bytes(array: &dyn Array) -> usize {
    let rows = array.len();
    let values = match array.data_type() {
        DataType::Boolean => rows.div_ceil(8),
        data_type => {
            data_type
                .primitive_width()
                .expect("validated scalar column")
                * rows
        }
    };
    values + rows.div_ceil(8)
}

/// Bytes one list column needs: offsets and validity for the rows plus the
/// child values with their own offsets and validity. Unlike the input array's
/// `get_array_memory_size`, this is the storage the segment actually holds.
fn stored_list_bytes(array: &dyn Array) -> usize {
    let list = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::ListArray>()
        .expect("validated List column");
    let rows = list.len();
    let children = list
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("validated List(Utf8) child");
    let child_values: usize = (0..children.len())
        .filter(|row| children.is_valid(*row))
        .map(|row| children.value(row).len())
        .sum();
    // Value offsets (i32), row validity, and the child StringArray's values,
    // offsets and validity.
    4 * (rows + 1)
        + rows.div_ceil(8)
        + child_values
        + 4 * (children.len() + 1)
        + children.len().div_ceil(8)
}

pub(crate) fn cast_to_table_schema(
    batch: &RecordBatch,
    table_schema: &SchemaRef,
) -> Result<RecordBatch> {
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

impl std::fmt::Debug for SegmentBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentBuffer")
            .field("output_schema", &self.output_schema)
            .field("frozen_rows", &self.frozen_rows)
            .field("active_rows", &self.active_rows)
            .field("frozen_chunks", &self.ns_frozen.len())
            .finish_non_exhaustive()
    }
}

impl SegmentBuffer {
    /// Build an empty buffer from the table schema. String (`Utf8`) columns are
    /// routed to segment-level dictionaries; all others to Arrow builders.
    fn new(table_schema: &SchemaRef) -> Result<Self> {
        let mut sources = Vec::with_capacity(table_schema.fields().len());
        let mut output_fields = Vec::with_capacity(table_schema.fields().len());
        let mut ns_fields: Vec<Field> = Vec::new();
        let mut ns_builders: Vec<PrimitiveBuilder> = Vec::new();
        let mut dict_count = 0usize;

        for field in table_schema.fields() {
            if is_string_type(field.data_type()) {
                output_fields.push(Field::new(
                    field.name(),
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    field.is_nullable(),
                ));
                sources.push(ColSource::Dict(dict_count));
                dict_count += 1;
            } else {
                let ns_idx = ns_builders.len();
                ns_builders.push(PrimitiveBuilder::new(make_builder(field.data_type())?));
                ns_fields.push(field.as_ref().clone());
                output_fields.push(field.as_ref().clone());
                sources.push(ColSource::Primitive(ns_idx));
            }
        }

        let dicts = (0..dict_count).map(|_| DictColumn::default()).collect();

        Ok(Self {
            output_schema: Arc::new(Schema::new(output_fields)),
            ns_schema: Arc::new(Schema::new(ns_fields)),
            sources,
            ns_builders,
            ns_frozen: Vec::with_capacity(16),
            frozen_lens: Vec::with_capacity(16),
            frozen_bytes: 0,
            active_bytes: 0,
            dicts,
            frozen_rows: 0,
            active_rows: 0,
            #[cfg(test)]
            snapshot_live_rows: AtomicUsize::new(0),
            stats: MutableStats::default(),
        })
    }

    /// The segment's stored bytes: exact frozen Arrow memory, the active
    /// builders' incremental value/validity bytes, and the string dictionaries.
    fn storage_bytes(&self) -> usize {
        self.frozen_bytes
            + self.active_bytes
            + self
                .dicts
                .iter()
                .map(DictColumn::memory_bytes)
                .sum::<usize>()
    }

    const fn total_rows(&self) -> usize {
        self.frozen_rows + self.active_rows
    }

    const fn is_empty(&self) -> bool {
        self.total_rows() == 0
    }

    /// Append a full input batch, routing each column to its builder or dict.
    fn append_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        for (col_idx, source) in self.sources.iter().enumerate() {
            let array = batch.column(col_idx).as_ref();
            match *source {
                ColSource::Primitive(ns_idx) => {
                    if matches!(array.data_type(), DataType::List(_)) {
                        self.active_bytes += stored_list_bytes(array);
                    } else {
                        self.active_bytes += stored_scalar_bytes(array);
                    }
                    append_array_to_builder(self.ns_builders[ns_idx].builder.as_mut(), array)?;
                }
                ColSource::Dict(d) => {
                    let strings = array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .context("expected Utf8 column for dictionary-encoded field")?;
                    self.dicts[d].append_string_array(strings)?;
                }
            }
            if let Some((batch_min, batch_max)) = array_min_max(array) {
                merge_column_stats(
                    &mut self.stats,
                    self.output_schema.field(col_idx).name(),
                    batch_min,
                    batch_max,
                );
            }
        }
        self.active_rows += batch.num_rows();
        Ok(())
    }

    /// Freeze active rows into immutable chunks once the threshold is reached.
    /// Non-string columns are flushed from builders into a frozen `RecordBatch`;
    /// dict columns freeze their `active_keys` into `Arc<Int32Array>` chunks so
    /// subsequent reads are zero-copy `Arc::clone`s.
    fn maybe_freeze_active(&mut self) -> Result<()> {
        if self.active_rows < BUILDER_FLUSH_THRESHOLD {
            return Ok(());
        }
        if !self.ns_builders.is_empty() {
            let arrays: Vec<ArrayRef> = self
                .ns_builders
                .iter_mut()
                .map(PrimitiveBuilder::freeze)
                .collect();
            let batch = RecordBatch::try_new(Arc::clone(&self.ns_schema), arrays)
                .context("failed to freeze non-string columns")?;
            // Charge the frozen rows' data, not the builder capacity they were
            // finished from: the active estimate did not charge that capacity
            // either, so a freeze boundary must not jump the segment's size.
            self.frozen_bytes += batch
                .columns()
                .iter()
                .map(|column| stored_column_data_bytes(column.as_ref()))
                .sum::<usize>();
            self.active_bytes = 0;
            self.ns_frozen.push(PrimitiveBatch { batch });
        }
        for d in &mut self.dicts {
            d.freeze_active();
        }
        self.frozen_lens.push(self.active_rows);
        self.frozen_rows += self.active_rows;
        self.active_rows = 0;
        Ok(())
    }

    /// What reading `columns` (all when `None`) needs: their schema, and the
    /// values array of each dictionary among them, built once and shared by
    /// every batch.
    fn select(&self, columns: Option<&[usize]>) -> Result<Selection> {
        let columns = columns.map_or_else(|| (0..self.sources.len()).collect(), <[usize]>::to_vec);
        let schema = Arc::new(
            self.output_schema
                .project(&columns)
                .context("failed to project mutable segment schema")?,
        );
        let mut dict_values: Vec<Option<ArrayRef>> = vec![None; self.dicts.len()];
        for &column in &columns {
            if let ColSource::Dict(d) = self.sources[column] {
                dict_values[d] = Some(self.dicts[d].values_array());
            }
        }
        Ok(Selection {
            columns,
            schema,
            dict_values,
        })
    }

    /// The selected non-string columns of the active builders, by builder
    /// position; a snapshot copies, so the others are not taken.
    fn active_columns(&self, selection: &Selection) -> Vec<Option<ArrayRef>> {
        let mut columns = vec![None; self.ns_builders.len()];
        for &column in &selection.columns {
            if let ColSource::Primitive(ns_idx) = self.sources[column] {
                columns[ns_idx] = Some(self.ns_builders[ns_idx].snapshot());
            }
        }
        columns
    }

    /// The non-string columns of frozen chunk `index`, by builder position.
    fn frozen_columns(&self, index: usize) -> Result<Vec<Option<ArrayRef>>> {
        if self.ns_builders.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self
            .ns_frozen
            .get(index)
            .context("missing frozen primitive chunk in mutable snapshot")?
            .columns()
            .iter()
            .map(|column| Some(Arc::clone(column)))
            .collect())
    }

    /// Assemble one internal-schema batch for rows `[start, start+len)`, weaving
    /// non-string columns (`ns_cols`) with dict slices in the selected order.
    fn assemble(
        &self,
        selection: &Selection,
        ns_cols: &[Option<ArrayRef>],
        start: usize,
        len: usize,
    ) -> Result<RecordBatch> {
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(selection.columns.len());
        for &column in &selection.columns {
            match self.sources[column] {
                ColSource::Primitive(ns_idx) => cols.push(Arc::clone(
                    ns_cols[ns_idx]
                        .as_ref()
                        .context("selected column was not read")?,
                )),
                ColSource::Dict(d) => {
                    let values = selection.dict_values[d]
                        .as_ref()
                        .context("selected dictionary was not read")?;
                    cols.push(Arc::new(
                        self.dicts[d].dictionary_slice_with_values(start, len, values)?,
                    ));
                }
            }
        }
        // `COUNT(*)` reads no columns, so the row count is carried explicitly.
        let options = datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(len));
        RecordBatch::try_new_with_options(Arc::clone(&selection.schema), cols, &options)
            .context("failed to assemble mutable segment batch")
    }

    /// Reconstruct internal-schema (Dictionary for strings) batches in doc-id
    /// order. Replaces the old `frozen.clone() + builders.snapshot()`.
    ///
    /// Dictionary values are built once and shared across all batches,
    /// reducing the cost from `O(B × C)` to `O(B + C)` where B is batch
    /// count and C is cardinality.
    fn raw_batches(&self, columns: Option<&[usize]>) -> Result<Vec<RecordBatch>> {
        if self.is_empty() {
            return Ok(Vec::new());
        }
        let selection = self.select(columns)?;

        let mut out = Vec::with_capacity(self.frozen_lens.len() + 1);
        let mut offset = 0usize;
        for (i, &len) in self.frozen_lens.iter().enumerate() {
            out.push(self.assemble(&selection, &self.frozen_columns(i)?, offset, len)?);
            offset += len;
        }
        if self.active_rows > 0 {
            let ns_cols = self.active_columns(&selection);
            out.push(self.assemble(&selection, &ns_cols, offset, self.active_rows)?);
        }
        Ok(out)
    }

    /// Reconstruct only the rows `bitmap` marks valid within each frozen chunk
    /// and the active builder, so a snapshot view never assembles dead chunks
    /// or dead prefix/suffix rows.
    fn raw_live_batches(
        &self,
        bitmap: &RoaringBitmap,
        columns: Option<&[usize]>,
    ) -> Result<Vec<RecordBatch>> {
        if bitmap.is_empty() || self.is_empty() {
            return Ok(Vec::new());
        }
        let selection = self.select(columns)?;
        let mut out = Vec::with_capacity(self.frozen_lens.len() + 1);
        let mut offset = 0usize;
        for (index, &len) in self.frozen_lens.iter().enumerate() {
            let ns_cols = self.frozen_columns(index)?;
            if let Some(batch) =
                self.assemble_live_window(&selection, &ns_cols, offset, len, bitmap)?
            {
                out.push(batch);
            }
            offset += len;
        }
        if self.active_rows > 0 {
            let end =
                u32::try_from(offset + self.active_rows).context("mutable row count overflow")?;
            let start = u32::try_from(offset).context("mutable row offset overflow")?;
            if bitmap.range_cardinality(start..end) > 0 {
                let ns_cols = self.active_columns(&selection);
                if let Some(batch) = self.assemble_live_window(
                    &selection,
                    &ns_cols,
                    offset,
                    self.active_rows,
                    bitmap,
                )? {
                    out.push(batch);
                }
            }
        }
        Ok(out)
    }

    /// Assemble the smallest window covering `bitmap`'s valid rows in
    /// `[offset, offset + len)`, then drop the dead rows inside it when needed.
    fn assemble_live_window(
        &self,
        selection: &Selection,
        ns_cols: &[Option<ArrayRef>],
        offset: usize,
        len: usize,
        bitmap: &RoaringBitmap,
    ) -> Result<Option<RecordBatch>> {
        let start = u32::try_from(offset).context("mutable row offset overflow")?;
        let end = u32::try_from(offset + len).context("mutable row count overflow")?;
        let mut live = bitmap.range(start..end);
        let Some(first) = live.next() else {
            return Ok(None);
        };
        let last = live.next_back().unwrap_or(first);
        let window_len = usize::try_from(last - first).context("live window overflow")? + 1;
        #[cfg(test)]
        self.snapshot_live_rows
            .fetch_add(window_len, Ordering::Relaxed);
        let local_offset = usize::try_from(first - start).context("live window offset overflow")?;
        let columns: Vec<Option<ArrayRef>> = ns_cols
            .iter()
            .map(|column| {
                column
                    .as_ref()
                    .map(|column| column.slice(local_offset, window_len))
            })
            .collect();
        let batch = self.assemble(
            selection,
            &columns,
            usize::try_from(first).context("live doc ID overflow")?,
            window_len,
        )?;
        if bitmap.range_cardinality(first..=last) == u64::try_from(window_len)? {
            return Ok(Some(batch));
        }
        let keep: datafusion::arrow::array::BooleanArray = (first..=last)
            .map(|doc_id| Some(bitmap.contains(doc_id)))
            .collect();
        Ok(Some(
            datafusion::arrow::compute::filter_record_batch(&batch, &keep)
                .context("failed to filter mutable live window")?,
        ))
    }

    /// Assemble just the single internal-schema row at `doc_id` (point lookup).
    /// Avoids materializing the whole snapshot: frozen primitive columns are
    /// sliced (Arc-cheap) and only the one dict slice is built.
    fn row_at(&self, doc_id: usize) -> Result<Option<RecordBatch>> {
        if doc_id >= self.total_rows() {
            return Ok(None);
        }
        let selection = self.select(None)?;
        let mut offset = 0usize;
        for (i, &len) in self.frozen_lens.iter().enumerate() {
            if doc_id < offset + len {
                let local = doc_id - offset;
                let ns_cols: Vec<Option<ArrayRef>> = self
                    .frozen_columns(i)?
                    .into_iter()
                    .map(|column| column.map(|column| column.slice(local, 1)))
                    .collect();
                return self.assemble(&selection, &ns_cols, doc_id, 1).map(Some);
            }
            offset += len;
        }
        // Active (in-flight) tail.
        let local = doc_id - offset;
        let ns_cols: Vec<Option<ArrayRef>> = self
            .active_columns(&selection)
            .into_iter()
            .map(|column| column.map(|column| column.slice(local, 1)))
            .collect();
        self.assemble(&selection, &ns_cols, doc_id, 1).map(Some)
    }

    /// Reset to empty after a freeze/flush.
    #[cfg(test)]
    fn reset(&mut self) -> Result<()> {
        self.ns_frozen.clear();
        self.frozen_lens.clear();
        self.frozen_bytes = 0;
        self.active_bytes = 0;
        self.frozen_rows = 0;
        self.active_rows = 0;
        self.stats.clear();
        for d in &mut self.dicts {
            d.clear();
        }
        self.ns_builders = self
            .ns_schema
            .fields()
            .iter()
            .map(|f| make_builder(f.data_type()).map(PrimitiveBuilder::new))
            .collect::<Result<Vec<_>>>()?;
        Ok(())
    }

    /// Approximate in-memory size of buffered data (non-string frozen + active
    /// builders + segment dictionaries).
    fn estimate_memory_bytes(&self) -> u64 {
        let frozen: u64 = self
            .ns_frozen
            .iter()
            .map(|b| b.get_array_memory_size() as u64)
            .sum();
        let active: u64 = self
            .ns_builders
            .iter()
            .map(|b| b.builder.finish_cloned().get_array_memory_size() as u64)
            .sum();
        let dicts: u64 = self.dicts.iter().map(|d| d.memory_bytes() as u64).sum();
        frozen + active + dicts
    }
}

/// One table-schema column of a snapshot: its array in each batch.
type ColumnArrays = Arc<Vec<ArrayRef>>;

/// The columns built so far for one view of one generation. Every column is
/// split into the same batches, so any set of them can be put together.
///
/// The generation does not identify the view: a writer changes the rows or the
/// validity bitmap before it moves the generation on.
struct ColumnMemo {
    rows: usize,
    /// Weak, so that holding it never makes a writer copy the bitmap, while
    /// its address cannot be reused by a later one.
    validity: Option<Weak<RoaringBitmap>>,
    batch_rows: Vec<usize>,
    /// By table-schema position.
    columns: Vec<Option<ColumnArrays>>,
}

impl ColumnMemo {
    fn is_of(&self, rows: usize, validity: Option<&Arc<RoaringBitmap>>) -> bool {
        self.rows == rows && self.validity.as_ref().map(Weak::as_ptr) == validity.map(Arc::as_ptr)
    }
}

/// The columns one read of the buffer assembles.
struct Selection {
    /// Table-schema positions, in output order.
    columns: Vec<usize>,
    /// The buffer's internal schema, projected to `columns`.
    schema: SchemaRef,
    /// By dictionary ordinal; built only for the selected columns.
    dict_values: Vec<Option<ArrayRef>>,
}

/// Cached snapshots tied to a specific segment generation.
///
/// The generation is incremented on every mutation (append, invalidate,
/// mark-valid, or freeze) and is the **single invalidation authority** for
/// every variant stored here. A cached variant is valid as long as the
/// generation it was built for matches the current generation; when they
/// diverge the whole entry is stale and the next caller rebuilds.
///
/// It holds the table-schema columns served by `snapshot_projected()`
/// (FLA-97), each built when a scan first asks for it.
struct SnapshotCache {
    generation: u64,
    columns: Option<ColumnMemo>,
}

impl SnapshotCache {
    const fn new(generation: u64) -> Self {
        Self {
            generation,
            columns: None,
        }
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
/// **Lock ordering:** `buffer` before `valid_doc_ids` before `snapshot_cache`.
pub struct MutableSegment {
    schema: SchemaRef,
    partition: i32,
    start_offset: i64,
    created_at: std::sync::Mutex<Instant>,
    buffer: RwLock<SegmentBuffer>,
    num_rows: AtomicUsize,
    estimated_bytes: AtomicU64,
    latest_offset: AtomicI64,
    /// Upsert validity for the hot rows, copy-on-write: writers replace the
    /// `Arc` with an updated bitmap and never clear bits in one a reader holds.
    valid_doc_ids: Option<RwLock<Arc<RoaringBitmap>>>,
    /// The validity the last seal capture saw (upsert segments), to find the
    /// rows another partition's newer row invalidated between the capture and
    /// the publication.
    captured_validity: std::sync::Mutex<Option<Arc<RoaringBitmap>>>,
    snapshot_generation: AtomicU64,
    snapshot_cache: RwLock<Option<SnapshotCache>>,
    #[cfg(test)]
    snapshot_build_counter: AtomicU64,
    /// Rows presented to full-schema snapshot casts, excluding memoized returns.
    #[cfg(test)]
    snapshot_cast_row_counter: AtomicUsize,
}

/// A seal capture taken but not yet filtered (see
/// [`MutableSegment::begin_capture`]).
pub(crate) struct SealCapture {
    frozen: Vec<RecordBatch>,
    offset: i64,
    bitmap: Option<Arc<RoaringBitmap>>,
}

impl SealCapture {
    /// Keep only the valid rows.
    ///
    /// Filters by the validity bitmap BEFORE casting dict to Utf8 so dead rows are
    /// never materialized. Arrow's `filter_record_batch` handles Dictionary arrays
    /// natively.
    pub(crate) fn finish(self) -> Result<(CapturedInput, i64)> {
        let filtered = if let Some(ref bitmap) = self.bitmap {
            filter_batches_by_bitmap(&self.frozen, bitmap)?
        } else {
            self.frozen
        };
        Ok((CapturedInput(Arc::new(filtered)), self.offset))
    }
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
    /// Undo the tail of an unpublished append.
    ///
    /// An Arrow builder cannot drop its tail in place, so the buffer is
    /// rebuilt from the rows before `start`. This runs only on an admission
    /// failure (a lock poison or an injected test failure), never on the
    /// success path.
    pub(crate) fn rollback_append(&self, start: u32, previous_offset: i64) -> Result<()> {
        let rows = usize::try_from(start)?;
        let retained = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("rollback buffer poisoned: {e}"))?;
            anyhow::ensure!(rows <= guard.total_rows(), "rollback row beyond source");
            Self::truncate_batches(guard.raw_batches(None)?, rows)
        };
        // Freeze after each batch, so the rebuilt buffer is cut where this one
        // was: a query may already hold columns of the retained rows.
        let mut buffer = SegmentBuffer::new(&self.schema)?;
        for batch in &retained {
            let batch = cast_to_table_schema(batch, &self.schema)?;
            buffer.append_batch(&batch)?;
            buffer.maybe_freeze_active()?;
        }
        let retained_bytes = buffer.storage_bytes();
        *self
            .buffer
            .write()
            .map_err(|e| anyhow::anyhow!("rollback buffer poisoned: {e}"))? = buffer;
        if let Some(bitmap) = self.valid_doc_ids.as_ref() {
            Arc::make_mut(
                &mut *bitmap
                    .write()
                    .map_err(|e| anyhow::anyhow!("rollback bitmap poisoned: {e}"))?,
            )
            .remove_range(start..);
        }
        self.num_rows.store(rows, Ordering::Relaxed);
        self.estimated_bytes.store(
            u64::try_from(retained_bytes).context("stored segment bytes exceed u64")?,
            Ordering::Relaxed,
        );
        self.latest_offset.store(previous_offset, Ordering::Relaxed);
        self.snapshot_generation.fetch_add(1, Ordering::Release);
        Ok(())
    }

    /// Validate that every schema column can be buffered without constructing a
    /// segment. Production calls this before it reserves memory or probes a topic.
    ///
    /// # Errors
    /// A column type has no mutable-segment builder (for example `Binary`).
    pub fn validate_schema(schema: &SchemaRef) -> Result<()> {
        SegmentBuffer::new(schema)?;
        Ok(())
    }

    /// Create a new, empty mutable segment for the given partition (append-only).
    ///
    /// # Errors
    /// A column type has no mutable-segment builder.
    pub fn try_new(schema: SchemaRef, partition: i32, start_offset: i64) -> Result<Self> {
        let buffer = SegmentBuffer::new(&schema)?;
        Ok(Self::from_buffer(
            schema,
            partition,
            start_offset,
            buffer,
            false,
        ))
    }

    /// Create a new, empty mutable segment for the given partition (append-only).
    ///
    /// Test and fixture convenience; production uses [`Self::try_new`].
    pub fn new(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        Self::try_new(schema, partition, start_offset).expect("failed to create segment buffer")
    }

    fn from_buffer(
        schema: SchemaRef,
        partition: i32,
        start_offset: i64,
        buffer: SegmentBuffer,
        upsert: bool,
    ) -> Self {
        Self {
            schema,
            partition,
            start_offset,
            created_at: std::sync::Mutex::new(Instant::now()),
            buffer: RwLock::new(buffer),
            num_rows: AtomicUsize::new(0),
            estimated_bytes: AtomicU64::new(0),
            latest_offset: AtomicI64::new(start_offset),
            valid_doc_ids: upsert.then(|| RwLock::new(Arc::new(RoaringBitmap::new()))),
            captured_validity: std::sync::Mutex::new(None),
            snapshot_generation: AtomicU64::new(0),
            snapshot_cache: RwLock::new(None),
            #[cfg(test)]
            snapshot_build_counter: AtomicU64::new(0),
            #[cfg(test)]
            snapshot_cast_row_counter: AtomicUsize::new(0),
        }
    }

    /// Create a new, empty mutable segment with upsert support (validity bitmap enabled).
    ///
    /// # Errors
    /// A column type has no mutable-segment builder.
    pub fn try_new_with_upsert(
        schema: SchemaRef,
        partition: i32,
        start_offset: i64,
    ) -> Result<Self> {
        let buffer = SegmentBuffer::new(&schema)?;
        Ok(Self::from_buffer(
            schema,
            partition,
            start_offset,
            buffer,
            true,
        ))
    }

    /// Test and fixture convenience; production uses
    /// [`Self::try_new_with_upsert`].
    pub fn new_with_upsert(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        Self::try_new_with_upsert(schema, partition, start_offset)
            .expect("failed to create segment buffer")
    }

    /// Whether this segment has upsert support enabled (validity bitmap present).
    pub const fn is_upsert(&self) -> bool {
        self.valid_doc_ids.is_some()
    }

    /// A fresh, empty segment for the same partition.
    ///
    /// A seal switches the live partition source to this segment and publishes a
    /// snapshot without the old one; readers holding an older snapshot keep the
    /// old segment's `Arc` (and its rows) alive until they drop it.
    pub(crate) fn next_empty_successor(&self) -> Result<Arc<Self>> {
        Ok(self.empty_successor(
            self.latest_offset()
                .checked_add(1)
                .context("segment start offset overflow")?,
        ))
    }

    /// A fresh, empty segment for the same partition at `start_offset`.
    pub(crate) fn empty_successor(&self, start_offset: i64) -> Arc<Self> {
        Arc::new(if self.is_upsert() {
            Self::new_with_upsert(Arc::clone(&self.schema), self.partition, start_offset)
        } else {
            Self::new(Arc::clone(&self.schema), self.partition, start_offset)
        })
    }

    /// The current validity bitmap, shared rather than copied.
    ///
    /// A reader that keeps this `Arc` sees exactly the rows valid at the moment
    /// it was taken; later writer batches replace the segment's `Arc` and never
    /// mutate these bits.
    ///
    /// # Errors
    /// The validity lock is poisoned.
    pub fn validity_snapshot(&self) -> Result<Option<Arc<RoaringBitmap>>> {
        self.valid_doc_ids
            .as_ref()
            .map(|bitmap| {
                bitmap
                    .read()
                    .map(|bitmap| Arc::clone(&bitmap))
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned: {e}"))
            })
            .transpose()
    }

    /// What changed in this segment's validity since the last seal capture, as
    /// `(rows no longer valid, row count of the capture)`; `None` for a segment
    /// that is not an upsert segment or was never captured.
    ///
    /// A row another partition's newer row of the same key invalidated while the
    /// seal was committing is in the sealed file but must not be valid there.
    ///
    /// # Errors
    /// A lock is poisoned, or a row became valid after the capture (a seal
    /// capture is taken under the table's writer lock, so that cannot happen; the
    /// file would then miss a live row).
    pub fn validity_change_since_capture(&self) -> Result<Option<(RoaringBitmap, u64)>> {
        let Some(captured) = self
            .captured_validity
            .lock()
            .map_err(|e| anyhow::anyhow!("captured validity lock poisoned: {e}"))?
            .clone()
        else {
            return Ok(None);
        };
        let Some(current) = self.validity_snapshot()? else {
            return Ok(None);
        };
        anyhow::ensure!(
            (&*current - &*captured).is_empty(),
            "a row of the mutable segment became valid after the seal captured it"
        );
        Ok(Some((&*captured - &*current, captured.len())))
    }

    /// One row of the segment whether or not it is still valid (a row another
    /// partition invalidated is still in the sealed file), as a one-row batch.
    ///
    /// # Errors
    /// A lock is poisoned or the row cannot be read.
    pub fn read_row_ignoring_validity(&self, doc_id: u32) -> Result<Option<RecordBatch>> {
        let row = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on read: {e}"))?;
            guard.row_at(usize::try_from(doc_id).context("doc_id overflow")?)?
        };
        row.map(|batch| cast_to_table_schema(&batch, &self.schema))
            .transpose()
    }

    /// Append a `RecordBatch` to the segment.
    ///
    /// Pushes values onto column builders. When builders reach
    /// `BUILDER_FLUSH_THRESHOLD` rows, `finish()` them into a frozen
    /// `RecordBatch` and start fresh builders.
    #[allow(clippy::significant_drop_tightening, clippy::needless_pass_by_value)]
    pub fn append(&self, batch: RecordBatch, offset: i64) -> Result<u32> {
        let prepared = self.prepare_append(batch, offset)?;
        self.append_prepared(prepared)
    }
    pub(crate) fn prepare_append(&self, batch: RecordBatch, offset: i64) -> Result<PreparedAppend> {
        anyhow::ensure!(
            batch.schema().fields() == self.schema.fields(),
            "append schema mismatch"
        );
        let batch = normalize_string_views(batch)?;
        Ok(PreparedAppend { batch, offset })
    }
    pub(crate) fn append_prepared(&self, prepared: PreparedAppend) -> Result<u32> {
        let PreparedAppend { batch, offset } = prepared;
        let row_count = batch.num_rows();

        // Lock ordering: buffer before valid_doc_ids.
        let start_row = {
            let mut guard = self
                .buffer
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on append: {e}"))?;
            let start = u32::try_from(self.num_rows.load(Ordering::Relaxed))
                .context("row index overflow")?;

            guard.append_batch(&batch)?;
            self.num_rows.fetch_add(row_count, Ordering::Relaxed);

            if let Some(ref bitmap_lock) = self.valid_doc_ids {
                let mut bitmap_guard = bitmap_lock
                    .write()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on append: {e}"))?;
                let bitmap = Arc::make_mut(&mut bitmap_guard);
                for i in 0..row_count {
                    bitmap.insert(start + u32::try_from(i).context("row index overflow")?);
                }
                drop(bitmap_guard);
            }

            guard.maybe_freeze_active()?;
            self.estimated_bytes.store(
                u64::try_from(guard.storage_bytes()).context("stored segment bytes exceed u64")?,
                Ordering::Relaxed,
            );

            start
        };

        self.latest_offset.store(offset, Ordering::Relaxed);
        self.snapshot_generation.fetch_add(1, Ordering::Release);
        Ok(start_row)
    }

    /// Invalidate a row by clearing its bit in the validity bitmap.
    ///
    /// Called by the partition upsert manager when a newer record supersedes
    /// this row. No-op if the segment is append-only (no bitmap).
    pub fn invalidate_row(&self, row_index: u32) -> Result<()> {
        self.invalidate_rows(&[row_index])
    }

    /// Clear several hot rows' validity bits with at most one bitmap copy.
    pub(crate) fn invalidate_rows(&self, row_indices: &[u32]) -> Result<()> {
        if let Some(ref bitmap_lock) = self.valid_doc_ids
            && !row_indices.is_empty()
        {
            {
                let mut bitmap_guard = bitmap_lock.write().map_err(|e| {
                    anyhow::anyhow!("valid_doc_ids lock poisoned on invalidate: {e}")
                })?;
                let bitmap = Arc::make_mut(&mut bitmap_guard);
                for row_index in row_indices {
                    bitmap.remove(*row_index);
                }
                drop(bitmap_guard);
            }
            self.snapshot_generation.fetch_add(1, Ordering::Release);
        }
        Ok(())
    }

    /// Mark a specific row as valid in the bitmap.
    ///
    /// Used during upsert to explicitly set a single row's bit (e.g. when
    /// appending a single record that was already added to the batch buffer).
    /// No-op if the segment is append-only (no bitmap).
    pub fn mark_row_valid(&self, row_index: u32) -> Result<()> {
        self.mark_rows_valid(&[row_index])
    }

    /// Restore several hot rows' validity bits with at most one bitmap copy.
    pub(crate) fn mark_rows_valid(&self, row_indices: &[u32]) -> Result<()> {
        if let Some(ref bitmap_lock) = self.valid_doc_ids
            && !row_indices.is_empty()
        {
            {
                let mut bitmap_guard = bitmap_lock.write().map_err(|e| {
                    anyhow::anyhow!("valid_doc_ids lock poisoned on mark_valid: {e}")
                })?;
                let bitmap = Arc::make_mut(&mut bitmap_guard);
                for row_index in row_indices {
                    bitmap.insert(*row_index);
                }
                drop(bitmap_guard);
            }
            self.snapshot_generation.fetch_add(1, Ordering::Release);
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

        // Assemble just the target row (point lookup), then cast dict→Utf8.
        let row = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on read_row: {e}"))?;
            let doc = usize::try_from(doc_id).context("doc_id overflow")?;
            guard.row_at(doc)?
        };

        if let Some(batch) = row {
            return Ok(Some(cast_to_table_schema(&batch, &self.schema)?));
        }

        Ok(None)
    }

    /// Return a snapshot: frozen batches plus in-flight builder rows.
    /// Dictionary-encoded columns are cast back to the table schema types
    /// so downstream consumers (`DataFusion` SQL, table providers) get Utf8.
    pub fn snapshot(&self) -> Result<Vec<RecordBatch>> {
        self.snapshot_projected(None)
    }

    /// Projected snapshot: only cast the requested columns from dict→Utf8.
    /// When `projection` is `None`, casts all columns (same as `snapshot()`).
    ///
    /// Built columns are memoized for one generation and one view (row bound and
    /// validity bitmap): repeat callers of that view get an `Arc`-clone of the
    /// cached columns and pay only for the zero-copy column projection.
    /// `DataFusion` calls `TableProvider::scan()` 8–10× per query during
    /// planning; this eliminates ~40 ms of redundant work per query.
    pub(crate) fn snapshot_projected(
        &self,
        projection: Option<&[usize]>,
    ) -> Result<Vec<RecordBatch>> {
        let rows = self.num_rows();
        let validity = self.validity_snapshot()?;
        self.snapshot_projected_at(projection, rows, validity.as_ref())
    }

    /// Materialize the rows visible at one table snapshot.
    ///
    /// `rows` bounds the doc ids this view may read and `validity` is the
    /// validity `Arc` captured with the snapshot. The live generation is read
    /// only to decide whether the memoized snapshot cache is still exactly this
    /// view; a stale view is built from the captured bitmap, never from a later
    /// writer batch.
    pub(crate) fn snapshot_projected_at(
        &self,
        projection: Option<&[usize]>,
        rows: usize,
        validity: Option<&Arc<RoaringBitmap>>,
    ) -> Result<Vec<RecordBatch>> {
        // Read the generation BEFORE acquiring any lock.
        // If a concurrent mutation increments the generation during our build,
        // we store the stale gen_before — the next caller will see a mismatch
        // and rebuild. We never serve a snapshot newer-keyed than its content.
        let gen_before = self.snapshot_generation.load(Ordering::Acquire);
        let current_validity = self.validity_snapshot()?;
        let is_current = match (validity, current_validity.as_ref()) {
            (None, None) => true,
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            _ => false,
        };
        let at_live_edge = is_current && rows == self.num_rows.load(Ordering::Acquire);

        let width = self.schema.fields().len();
        let requested: Vec<usize> =
            projection.map_or_else(|| (0..width).collect(), <[usize]>::to_vec);
        let schema = Arc::new(
            self.schema
                .project(&requested)
                .context("failed to project schema")?,
        );

        // Fast path: take what is cached without touching the buffer.
        let mut columns: Vec<Option<ColumnArrays>> = vec![None; width];
        let mut batch_rows = None;
        if at_live_edge {
            let cache = self
                .snapshot_cache
                .read()
                .map_err(|e| anyhow::anyhow!("snapshot cache lock poisoned on read: {e}"))?;
            if let Some(ref cached) = *cache
                && cached.generation == gen_before
                && let Some(ref memo) = cached.columns
                && memo.is_of(rows, validity)
            {
                for &column in &requested {
                    columns[column].clone_from(&memo.columns[column]);
                }
                batch_rows = Some(memo.batch_rows.clone());
            }
        }

        let missing: Vec<usize> = requested
            .iter()
            .copied()
            .filter(|&column| columns[column].is_none())
            .collect();
        // With nothing cached the batches are still needed, even for no columns:
        // they say how many rows there are.
        if batch_rows.is_none() || !missing.is_empty() {
            let built = self.build_columns(&missing, rows, validity)?;
            let built_rows: Vec<usize> = built.iter().map(RecordBatch::num_rows).collect();
            // Batches are cut where the builders froze, which neither later
            // appends nor a rollback move, so columns of one view line up.
            anyhow::ensure!(
                batch_rows
                    .as_ref()
                    .is_none_or(|cached| *cached == built_rows),
                "mutable snapshot columns were cut into different batches"
            );
            for (position, &column) in missing.iter().enumerate() {
                columns[column] = Some(Arc::new(
                    built
                        .iter()
                        .map(|batch| Arc::clone(batch.column(position)))
                        .collect(),
                ));
            }
            if at_live_edge {
                // Store with the generation read BEFORE the build — a concurrent
                // mutation during build makes this entry immediately stale, and
                // the next caller will correctly miss and rebuild.
                self.with_cache_entry(gen_before, |entry| {
                    if entry
                        .columns
                        .as_ref()
                        .is_some_and(|memo| !memo.is_of(rows, validity))
                    {
                        entry.columns = None;
                    }
                    let memo = entry.columns.get_or_insert_with(|| ColumnMemo {
                        rows,
                        validity: validity.map(Arc::downgrade),
                        batch_rows: built_rows.clone(),
                        columns: vec![None; width],
                    });
                    for &column in &missing {
                        memo.columns[column].clone_from(&columns[column]);
                    }
                    Ok(())
                })?;
            }
            batch_rows = Some(built_rows);
        }

        batch_rows
            .unwrap_or_default()
            .into_iter()
            .enumerate()
            .map(|(batch, num_rows)| {
                let arrays = requested
                    .iter()
                    .map(|&column| {
                        columns[column]
                            .as_ref()
                            .map(|arrays| Arc::clone(&arrays[batch]))
                            .context("snapshot column was not built")
                    })
                    .collect::<Result<Vec<_>>>()?;
                let options = datafusion::arrow::array::RecordBatchOptions::new()
                    .with_row_count(Some(num_rows));
                RecordBatch::try_new_with_options(Arc::clone(&schema), arrays, &options)
                    .context("failed to put a snapshot batch together")
            })
            .collect()
    }

    /// Read `columns` of the rows one view sees, cast to the table schema.
    fn build_columns(
        &self,
        columns: &[usize],
        rows: usize,
        validity: Option<&Arc<RoaringBitmap>>,
    ) -> Result<Vec<RecordBatch>> {
        #[cfg(test)]
        self.snapshot_build_counter.fetch_add(1, Ordering::Relaxed);

        let filtered_batches = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on snapshot: {e}"))?;
            match validity {
                // Read only the live window of the captured generation, bounded
                // by this view's visible rows.
                Some(validity) => {
                    let bounded = Self::bounded_validity(validity, rows)?;
                    guard.raw_live_batches(bounded.as_ref(), Some(columns))?
                }
                // An append-only segment has no bitmap: take the first `rows`
                // doc ids, truncating before any filtering.
                None => Self::truncate_batches(guard.raw_batches(Some(columns))?, rows),
            }
        };
        self.cast_batches(filtered_batches, columns)
    }

    /// The captured bitmap restricted to doc ids `[0, rows)`.
    fn bounded_validity(
        validity: &RoaringBitmap,
        rows: usize,
    ) -> Result<std::borrow::Cow<'_, RoaringBitmap>> {
        let limit = u32::try_from(rows).context("visible row count overflow")?;
        if validity.max().is_none_or(|max| max < limit) {
            return Ok(std::borrow::Cow::Borrowed(validity));
        }
        let mut bounded = validity.clone();
        bounded.remove_range(limit..);
        Ok(std::borrow::Cow::Owned(bounded))
    }

    /// Keep only the first `rows` doc ids, slicing the last batch zero-copy.
    fn truncate_batches(batches: Vec<RecordBatch>, rows: usize) -> Vec<RecordBatch> {
        let mut remaining = rows;
        let mut out = Vec::with_capacity(batches.len());
        for batch in batches {
            if remaining == 0 {
                break;
            }
            let take = remaining.min(batch.num_rows());
            out.push(if take == batch.num_rows() {
                batch
            } else {
                batch.slice(0, take)
            });
            remaining -= take;
        }
        out
    }

    /// Cast assembled batches of `columns` to their table types.
    fn cast_batches(
        &self,
        batches: Vec<RecordBatch>,
        columns: &[usize],
    ) -> Result<Vec<RecordBatch>> {
        let schema = Arc::new(
            self.schema
                .project(columns)
                .context("failed to project schema")?,
        );
        batches
            .into_iter()
            .map(|batch| {
                #[cfg(test)]
                self.snapshot_cast_row_counter
                    .fetch_add(batch.num_rows(), Ordering::Relaxed);
                cast_to_table_schema(&batch, &schema)
            })
            .collect()
    }

    /// Run `store` against the cache entry for `gen_before`, creating or
    /// replacing the entry as needed.
    ///
    /// - Same generation: hand `store` the existing entry, which is for one
    ///   view of that generation; `store` replaces columns of another view.
    /// - Existing entry older than `gen_before`: replace it wholesale.
    /// - Existing entry newer than `gen_before`: leave it — our build raced
    ///   a mutation and is already stale; storing it would discard fresher
    ///   variants.
    fn with_cache_entry(
        &self,
        gen_before: u64,
        store: impl FnOnce(&mut SnapshotCache) -> Result<()>,
    ) -> Result<()> {
        let mut cache = self
            .snapshot_cache
            .write()
            .map_err(|e| anyhow::anyhow!("snapshot cache lock poisoned on write: {e}"))?;
        let entry = cache.get_or_insert_with(|| SnapshotCache::new(gen_before));
        if entry.generation < gen_before {
            entry.columns = None;
            entry.generation = gen_before;
        }
        if entry.generation == gen_before {
            store(entry)?;
        }
        drop(cache);
        Ok(())
    }

    /// Freeze the segment: capture all frozen batches, then drop them, in one
    /// step. Returns the batches and the latest offset.
    ///
    /// Test-only atomic capture+reset convenience. Production seals capture
    /// with [`freeze_capture`](Self::freeze_capture) and rotate the partition to
    /// a fresh successor; they never clear a segment a snapshot may reference.
    #[cfg(test)]
    pub fn freeze(&self) -> Result<(Vec<RecordBatch>, i64)> {
        let (captured, offset) = self.freeze_capture()?;
        self.drop_flushed()?;
        Ok((captured.to_vec(), offset))
    }

    /// Capture the rows a seal writes to Parquet.
    ///
    /// Builds the cast/bitmap-filtered batches **without mutating any state**:
    /// it does not reset the buffer, zero `num_rows`, bump `snapshot_generation`,
    /// or clear the snapshot cache. The partition later rotates to a fresh
    /// successor, so the captured segment keeps serving older snapshots.
    ///
    /// Idempotent: appends for a partition are serialized, so a re-call (for
    /// example on a flush retry) re-captures the identical batches. The
    /// captured rows stay visible to older snapshots after the partition
    /// rotates to its successor.
    ///
    /// Lock ordering: buffer before `valid_doc_ids`.
    #[allow(clippy::significant_drop_tightening)]
    pub fn freeze_capture(&self) -> Result<(CapturedInput, i64)> {
        let (encoded, offset) = self.freeze_capture_encoded()?;
        let batches = encoded
            .iter()
            .map(|batch| cast_to_table_schema(batch, &self.schema))
            .collect::<Result<Vec<_>>>()?;
        Ok((CapturedInput(Arc::new(batches)), offset))
    }

    /// Capture dictionary-encoded batches for a seal. The seal converts them to
    /// the table schema one batch at a time as it writes, so the capture and its
    /// converted copy never coexist whole.
    pub(crate) fn freeze_capture_encoded(&self) -> Result<(CapturedInput, i64)> {
        self.begin_capture()?.finish()
    }

    /// The consistent part of a seal capture: the segment's batches, validity and
    /// offset at one instant. It is cheap (the batches are shared, not copied), so
    /// an upsert seal takes it under the table's writer lock and does the
    /// filtering ([`SealCapture::finish`]) after releasing it.
    pub(crate) fn begin_capture(&self) -> Result<SealCapture> {
        let (frozen, offset, bitmap_snapshot) = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on capture: {e}"))?;

            // Snapshot the validity bitmap WITHOUT clearing it — a seal retires
            // this segment rather than mutating the rows a reader can see.
            let bitmap = if let Some(ref bitmap_lock) = self.valid_doc_ids {
                let bm = bitmap_lock
                    .read()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on capture: {e}"))?;
                Some(bm.clone())
            } else {
                None
            };

            let offset = self.latest_offset.load(Ordering::Relaxed);
            self.captured_validity
                .lock()
                .map_err(|e| anyhow::anyhow!("captured validity lock poisoned: {e}"))?
                .clone_from(&bitmap);
            let batches = guard.raw_batches(None)?;
            drop(guard);
            (batches, offset, bitmap)
        };
        Ok(SealCapture {
            frozen,
            offset,
            bitmap: bitmap_snapshot,
        })
    }

    /// Test-only reset: clear the buffer, validity bitmap and snapshot cache.
    ///
    /// Production seals never call this. They capture with [`Self::freeze_capture`]
    /// and rotate the partition to a fresh successor, so a snapshot that already
    /// captured this segment keeps its rows and no reader is affected.
    ///
    /// Lock ordering: buffer before `valid_doc_ids` before `snapshot_cache`.
    #[cfg(test)]
    #[allow(clippy::significant_drop_tightening)]
    pub fn drop_flushed(&self) -> Result<()> {
        {
            let mut guard = self
                .buffer
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on drop: {e}"))?;

            if let Some(ref bitmap_lock) = self.valid_doc_ids {
                *bitmap_lock
                    .write()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on drop: {e}"))? =
                    Arc::new(RoaringBitmap::new());
            }

            guard.reset()?;
        }

        self.num_rows.store(0, Ordering::Relaxed);
        self.estimated_bytes.store(0, Ordering::Relaxed);
        if let Ok(mut ts) = self.created_at.lock() {
            *ts = Instant::now();
        }

        // Clear cached snapshot — segment is now empty; free memory eagerly.
        let mut cache = self
            .snapshot_cache
            .write()
            .map_err(|e| anyhow::anyhow!("snapshot cache lock poisoned on drop: {e}"))?;
        if let Some(entry) = cache.as_mut() {
            entry.columns = None;
        }
        drop(cache);
        self.snapshot_generation.fetch_add(1, Ordering::Release);

        Ok(())
    }

    /// Current row count across all accumulated batches (relaxed read).
    pub fn num_rows(&self) -> usize {
        self.num_rows.load(Ordering::Relaxed)
    }

    /// Bytes this segment's storage currently holds (relaxed read).
    ///
    /// Maintained incrementally per appended row: value bytes, validity bits,
    /// string dictionary keys and new distinct values, plus exact Arrow memory
    /// for frozen chunks. It deliberately does not count the input batches'
    /// repeated string offsets and views. Used for the `max_segment_bytes`
    /// sealing limit and the fixed worst-case reservation.
    pub fn estimated_bytes(&self) -> u64 {
        self.estimated_bytes.load(Ordering::Relaxed)
    }

    /// Independent measurement of the segment's in-memory footprint.
    ///
    /// Sums the memory of frozen `RecordBatch`es plus a `finish_cloned()`
    /// measurement of the active column builders, so it includes builder
    /// capacity slack. [`estimated_bytes`](Self::estimated_bytes) is the
    /// O(1)-per-append threshold measure; this is the reference tests compare
    /// it against and costs one `finish_cloned()` per column per call.
    pub fn estimate_builder_memory(&self) -> u64 {
        let guard = self
            .buffer
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let bytes = guard.estimate_memory_bytes();

        drop(guard);

        bytes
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

    /// Number of times the full-schema snapshot was rebuilt from scratch.
    ///
    /// Only available in test builds. Used to assert that the cache is
    /// actually reducing redundant work — a cache hit increments this
    /// counter zero times.
    #[cfg(test)]
    pub fn snapshot_build_count(&self) -> u64 {
        self.snapshot_build_counter.load(Ordering::Relaxed)
    }

    /// Actual input rows at the full-schema snapshot cast boundary.
    #[cfg(test)]
    pub fn snapshot_cast_row_count(&self) -> usize {
        self.snapshot_cast_row_counter.load(Ordering::Relaxed)
    }

    /// Rows assembled by the live-window snapshot path, before filtering.
    #[cfg(test)]
    pub fn snapshot_live_row_count(&self) -> usize {
        self.buffer
            .read()
            .expect("buffer lock poisoned while reading the live-row counter")
            .snapshot_live_rows
            .load(Ordering::Relaxed)
    }
}

// ─── Segment trait implementation ──────────────────────────────────────

#[async_trait::async_trait]
impl Segment for MutableSegment {
    fn row_count(&self) -> Option<usize> {
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let bitmap = bitmap_lock.read().ok()?;
            usize::try_from(bitmap.len()).ok()
        } else {
            Some(self.num_rows())
        }
    }

    fn can_prune(&self, request: &AggregationRequest) -> bool {
        // 1. Lock the buffer; if poisoned, don't prune (safe default).
        let Ok(buffer) = self.buffer.read() else {
            return false;
        };

        // 2. Statistics, then dictionary columns: prune when no row can hold
        //    the values asked for. Does NOT intersect with the validity bitmap
        //    — intentionally less precise but avoids O(dead-rows) cost.
        buffer.is_empty()
            || matches!(
                segment_index::prune(&[&buffer.stats.index(), &DictionaryIndex(&buffer)], request),
                Ok(None)
            )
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

    /// A writer changes the rows before it moves the generation on. These put a
    /// reader in that window by moving the generation back after a write.
    fn reopen_write_window(seg: &MutableSegment) {
        seg.snapshot_generation.fetch_sub(1, Ordering::Release);
    }

    fn ids(batches: &[RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .expect("id column")
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[test]
    fn snapshot_during_an_append_does_not_reuse_another_views_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new("other", DataType::Int64, false),
        ]));
        let row = |value: i64| {
            let column = || Arc::new(Int64Array::from(vec![value])) as ArrayRef;
            RecordBatch::try_new(Arc::clone(&schema), vec![column(), column()]).expect("row")
        };
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(row(1), 0).expect("append");
        seg.snapshot_projected(Some(&[0])).expect("first view");
        seg.append(row(2), 1).expect("append");
        reopen_write_window(&seg);

        let all = seg.snapshot().expect("columns of one view line up");

        assert_eq!(ids(&all), [1, 2]);
    }

    #[test]
    fn snapshot_during_an_invalidation_does_not_reuse_another_views_columns() {
        let schema = test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);
        seg.append(make_batch(&schema, &[1, 2]), 0).expect("append");
        seg.snapshot().expect("first view");
        seg.invalidate_row(0).expect("invalidate");
        reopen_write_window(&seg);

        let live = seg.snapshot().expect("second view");

        assert_eq!(ids(&live), [2]);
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

    use datafusion::arrow::array::{Array, StringArray};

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

        seg.invalidate_row(1).unwrap();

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
    #[test]
    fn live_snapshot_preserves_physical_positions_across_dead_chunks_and_tail() {
        let schema = segment_test_schema();
        let segment = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);
        // Three frozen physical chunks and a six-row active tail. The middle
        // frozen chunk is entirely dead; surviving chunks also contain gaps.
        for (start, end) in [
            (0, 10_000),
            (10_000, 20_000),
            (20_000, 30_000),
            (30_000, 30_006),
        ] {
            let cities: Vec<String> = (start..end).map(|row| format!("city_{row}")).collect();
            let countries: Vec<String> = (start..end)
                .map(|row| format!("country_{}", row % 50))
                .collect();
            let populations: Vec<i64> = (start..end).map(i64::from).collect();
            let city_refs: Vec<&str> = cities.iter().map(String::as_str).collect();
            let country_refs: Vec<&str> = countries.iter().map(String::as_str).collect();
            segment
                .append(
                    make_city_batch(&schema, &city_refs, &country_refs, &populations),
                    i64::from(end - 1),
                )
                .expect("append physical chunk");
        }
        let live = [3_u32, 9_998, 20_002, 29_997, 30_003];
        for row in 0..30_006 {
            if !live.contains(&row) {
                segment
                    .invalidate_row(row)
                    .expect("invalidate physical row");
            }
        }
        let batches = segment.snapshot().expect("sparse live snapshot");
        let mut actual = Vec::new();
        for batch in batches {
            let cities = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let countries = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let populations = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let physical = populations.value(row);
                assert_eq!(cities.value(row), format!("city_{physical}"));
                assert_eq!(countries.value(row), format!("country_{}", physical % 50));
                actual.push(physical);
            }
        }
        assert_eq!(actual, live.map(i64::from));
        assert_eq!(segment.snapshot_cast_row_count(), live.len());
    }

    // ─── Filter-before-cast work regression ──────────────────────────────

    /// FLA-39 must cast only live snapshot rows after applying validity.
    /// FLA-142 retains the matched latency objective alongside actual cast input
    /// counts. Paired cold rebuilds alternate order without changing live rows.
    #[test]
    fn snapshot_scales_with_live_rows_not_physical_rows() {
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

        let baseline = baseline_seg.snapshot().expect("baseline snapshot");
        let amplified = amplified_seg.snapshot().expect("amplified snapshot");
        let physical_rows = usize::try_from(physical_rows).expect("physical rows fit usize");
        let live_rows = usize::try_from(live_rows).expect("live rows fit usize");
        assert_eq!(
            baseline.iter().map(RecordBatch::num_rows).sum::<usize>(),
            physical_rows
        );
        assert_eq!(
            amplified.iter().map(RecordBatch::num_rows).sum::<usize>(),
            live_rows
        );
        assert_eq!(
            baseline_seg.snapshot_cast_row_count(),
            physical_rows,
            "the baseline presents all physical rows to the cast"
        );
        assert_eq!(
            amplified_seg.snapshot_cast_row_count(),
            live_rows,
            "filtering must reduce cast input to the live rows"
        );

        let mut expected_row = i64::from(dead_count);
        for batch in &amplified {
            let cities = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let countries = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let populations = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                assert_eq!(cities.value(row), format!("city_{expected_row}"));
                assert_eq!(
                    countries.value(row),
                    format!("country_{}", expected_row % 50)
                );
                assert_eq!(populations.value(row), expected_row);
                expected_row += 1;
            }
        }
        assert_eq!(expected_row, i64::try_from(physical_rows).unwrap());
        drop(amplified_seg.snapshot().expect("cached snapshot"));
        assert_eq!(
            amplified_seg.snapshot_cast_row_count(),
            live_rows,
            "a memoized snapshot performs no additional casts"
        );

        // Fixed paired samples retain the original <0.95 latency objective.
        // Alternate order to limit systematic drift; never retry failed samples.
        let measure = |segment: &MutableSegment| {
            let start = Instant::now();
            std::hint::black_box(segment.snapshot().expect("timed snapshot"));
            start.elapsed()
        };
        let mut baseline_elapsed = std::time::Duration::ZERO;
        let mut amplified_elapsed = std::time::Duration::ZERO;
        for pair in 0..50 {
            baseline_seg
                .mark_row_valid(0)
                .expect("invalidate baseline cache");
            amplified_seg
                .invalidate_row(0)
                .expect("invalidate amplified cache");
            if pair % 2 == 0 {
                baseline_elapsed += measure(&baseline_seg);
                amplified_elapsed += measure(&amplified_seg);
            } else {
                amplified_elapsed += measure(&amplified_seg);
                baseline_elapsed += measure(&baseline_seg);
            }
        }
        assert!(
            amplified_elapsed.as_nanos() * 100 < baseline_elapsed.as_nanos() * 95,
            "FLA-142: 1k-live snapshot must take <0.95x the matched 10k-live baseline: \
             amplified={amplified_elapsed:?}, baseline={baseline_elapsed:?}"
        );
        assert_eq!(baseline_seg.snapshot_cast_row_count(), physical_rows * 51);
        assert_eq!(amplified_seg.snapshot_cast_row_count(), live_rows * 51);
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

    /// The reported bytes must be the segment's own storage, not the input
    /// batch's representation: FLA-200-shaped rows (17 columns, 5 mostly
    /// distinct strings and 10 dictionary dimensions) measured ~2,888 B/row by
    /// the old input-batch sum against ~259 B/row stored. This asserts the new
    /// measure matches the buffers' real Arrow memory.
    #[test]
    fn estimated_bytes_measures_the_buffers_not_the_input_batch() {
        use datafusion::arrow::array::TimestampMillisecondArray;
        use datafusion::arrow::datatypes::TimeUnit;

        let schema = Arc::new(Schema::new(vec![
            Field::new("event_id", DataType::Utf8, false),
            Field::new("event_type", DataType::Utf8, false),
            Field::new("tenant_id", DataType::Utf8, false),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("canonical_id", DataType::Utf8, false),
            Field::new("anonymous_id", DataType::Utf8, true),
            Field::new("session_id", DataType::Utf8, true),
            Field::new("user_id", DataType::Utf8, true),
            Field::new("page_url", DataType::Utf8, true),
            Field::new("device_type", DataType::Utf8, true),
            Field::new("browser", DataType::Utf8, true),
            Field::new("country", DataType::Utf8, true),
            Field::new("referrer", DataType::Utf8, true),
            Field::new("element_id", DataType::Utf8, true),
            Field::new("feature_name", DataType::Utf8, true),
            Field::new("os", DataType::Utf8, true),
            Field::new("properties", DataType::Utf8, true),
        ]));
        let rows = BUILDER_FLUSH_THRESHOLD;
        let mut state = 0x1234_5678_9abc_def0_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let types = [
            "page_view",
            "click",
            "feature_used",
            "form_submit",
            "scroll",
        ];
        let tenants: Vec<String> = (0..5).map(|i| format!("tenant-{i}")).collect();
        let devices = ["desktop", "mobile", "tablet"];
        let browsers = ["chrome", "safari", "firefox", "edge"];
        let countries = ["US", "GB", "DE", "FR", "IN", "BR", "JP", "CA"];
        let oses = ["macos", "windows", "linux", "ios", "android"];
        let mut event_ids = Vec::new();
        let mut event_types = Vec::new();
        let mut tenant_ids = Vec::new();
        let mut times = Vec::new();
        let mut canonical_ids = Vec::new();
        let mut anonymous_ids = Vec::new();
        let mut session_ids = Vec::new();
        let mut user_ids = Vec::new();
        let mut page_urls = Vec::new();
        let mut device_types = Vec::new();
        let mut browser_names = Vec::new();
        let mut country_names = Vec::new();
        let mut referrers = Vec::new();
        let mut element_ids = Vec::new();
        let mut feature_names = Vec::new();
        let mut oses_out = Vec::new();
        let mut properties = Vec::new();
        for index in 0..rows {
            let hash = next();
            event_ids.push(format!("evt-{index:012}-{:012x}", hash & 0xffff_ffff_ffff));
            event_types.push(types[(hash as usize) % types.len()]);
            tenant_ids.push(tenants[(hash >> 8) as usize % tenants.len()].clone());
            times.push(1_788_220_800_000_i64 + i64::try_from(index).unwrap() * 300);
            canonical_ids.push(format!("canon-{:08x}", (hash >> 16) as u32 % 50_000));
            anonymous_ids.push(format!("anon-{hash:016x}"));
            session_ids.push(
                ((hash >> 20) & 3 != 0).then(|| format!("sess-{:010x}", hash & 0xff_ffff_ffff)),
            );
            user_ids.push((hash & 7 < 3).then(|| format!("user-{:08x}", (hash >> 24) as u32)));
            page_urls.push(format!(
                "https://app.example.com/{}/{}",
                ["dashboard", "reports", "settings", "billing"][(hash >> 4) as usize % 4],
                (hash >> 12) % 500
            ));
            device_types.push(devices[(hash >> 28) as usize % devices.len()]);
            browser_names.push(browsers[(hash >> 32) as usize % browsers.len()]);
            country_names.push(countries[(hash >> 36) as usize % countries.len()]);
            referrers
                .push(((hash >> 40) & 1 != 0).then(|| {
                    format!("https://www.example.com/search?q={}", (hash >> 44) % 10_000)
                }));
            element_ids
                .push(((hash >> 48) & 3 != 0).then(|| format!("el-{}", (hash >> 50) % 2000)));
            feature_names.push(((hash >> 52) & 7 < 3).then(|| format!("feature-{}", hash % 60)));
            oses_out.push(oses[(hash >> 56) as usize % oses.len()]);
            properties.push(format!(
                "{{\"plan\":\"{}\",\"seats\":{},\"ab\":\"{}\"}}",
                ["free", "pro", "team"][(hash >> 3) as usize % 3],
                (hash >> 6) % 200,
                if hash & 1 == 0 { "a" } else { "b" }
            ));
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(event_ids)) as ArrayRef,
                Arc::new(StringArray::from(event_types)) as ArrayRef,
                Arc::new(StringArray::from(tenant_ids)) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from(times)) as ArrayRef,
                Arc::new(StringArray::from(canonical_ids)) as ArrayRef,
                Arc::new(StringArray::from(anonymous_ids)) as ArrayRef,
                Arc::new(StringArray::from(session_ids)) as ArrayRef,
                Arc::new(StringArray::from(user_ids)) as ArrayRef,
                Arc::new(StringArray::from(page_urls)) as ArrayRef,
                Arc::new(StringArray::from(device_types)) as ArrayRef,
                Arc::new(StringArray::from(browser_names)) as ArrayRef,
                Arc::new(StringArray::from(country_names)) as ArrayRef,
                Arc::new(StringArray::from(referrers)) as ArrayRef,
                Arc::new(StringArray::from(element_ids)) as ArrayRef,
                Arc::new(StringArray::from(feature_names)) as ArrayRef,
                Arc::new(StringArray::from(oses_out)) as ArrayRef,
                Arc::new(StringArray::from(properties)) as ArrayRef,
            ],
        )
        .unwrap();
        let input_bytes: u64 = batch
            .columns()
            .iter()
            .map(|column| column.get_array_memory_size() as u64)
            .sum();
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0);
        segment.append(batch, 0).unwrap();
        assert_eq!(segment.num_rows(), rows);
        let measured = segment.estimated_bytes();
        let real = segment.estimate_builder_memory();
        let per_row = measured / u64::try_from(rows).unwrap();
        assert!(
            per_row < 800,
            "FLA-200-shaped rows must store as their buffers, not the input view: {per_row} B/row (input {} B/row)",
            input_bytes / u64::try_from(rows).unwrap()
        );
        let difference = measured.abs_diff(real);
        assert!(
            difference * 100 <= real * 15,
            "estimated_bytes {} differs from the buffers' Arrow memory {} by more than 15%",
            measured,
            real
        );
    }

    #[test]
    fn estimated_bytes_measures_a_narrow_many_column_segment() {
        let columns = 20_usize;
        let fields: Vec<Field> = (0..columns)
            .map(|index| Field::new(format!("c{index}"), DataType::Int64, true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        // One below the freeze threshold: the comparison below covers the
        // active builders' `finish_cloned()` memory, not a frozen chunk.
        let rows = BUILDER_FLUSH_THRESHOLD - 1;
        let arrays: Vec<ArrayRef> = (0..columns)
            .map(|column| {
                let values: Vec<i64> = (0..rows)
                    .map(|row| i64::try_from(row * columns + column).unwrap())
                    .collect();
                Arc::new(Int64Array::from(values)) as ArrayRef
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap();
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0);
        segment.append(batch, 0).unwrap();
        let measured = segment.estimated_bytes();
        let real = segment.estimate_builder_memory();
        let difference = measured.abs_diff(real);
        assert!(
            difference * 100 <= real * 15,
            "estimated_bytes {} differs from the buffers' Arrow memory {} by more than 15%",
            measured,
            real
        );
    }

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

    // ─── stats pruning tests (FLA-91) ────────────────────────────────────
    //
    // A mutable segment must be prunable by the planner exactly like a
    // Parquet segment: range/equality predicates that provably exclude every
    // buffered row (or an empty post-flush buffer) must be pruned, so the
    // planner drops the segment and the PRUNED fast
    // path stays reachable for live tables.

    fn timeseries_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new(
                "event_time",
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("event_hour", DataType::Utf8, false),
            Field::new("duration_ms", DataType::Int64, false),
        ]))
    }

    fn make_timeseries_batch(
        schema: &SchemaRef,
        times_ms: &[i64],
        hours: &[&str],
        durations: &[i64],
    ) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(datafusion::arrow::array::TimestampMillisecondArray::from(
                    times_ms.to_vec(),
                )),
                Arc::new(StringArray::from(hours.to_vec())),
                Arc::new(Int64Array::from(durations.to_vec())),
            ],
        )
        .expect("failed to create test timeseries RecordBatch")
    }

    fn range_request(
        column: &str,
        lower: Option<&str>,
        lower_inclusive: bool,
        upper: Option<&str>,
        upper_inclusive: bool,
    ) -> AggregationRequest {
        AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "duration_ms".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![crate::segment_query::RangePredicate {
                column: column.to_owned(),
                lower: lower.map(str::to_owned),
                lower_inclusive,
                upper: upper.map(str::to_owned),
                upper_inclusive,
            }],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    // ─── can_prune() tests (FLA-95) ─────────────────────────────────────

    fn count_star_request_with_eq(column: &str, value: &str) -> AggregationRequest {
        AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: column.to_owned(),
                value: value.to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    #[test]
    fn can_prune_empty_buffer() {
        use crate::segment_query::Segment;

        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        // Empty mutable segment — no rows, so any predicate trivially
        // matches nothing and should be prunable.
        let request = count_star_request_with_eq("country", "US");
        assert!(
            seg.can_prune(&request),
            "empty mutable segment should be prunable"
        );
    }

    /// A query may hold some columns of the retained rows when a failed append
    /// is undone, so the columns it reads afterwards must be cut the same way.
    #[test]
    fn a_rollback_keeps_the_batch_boundaries() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0);
        let append = |rows: usize, offset: i64| {
            let values = Int64Array::from_iter_values((0_i64..).take(rows));
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)]).expect("batch");
            segment.append(batch, offset).expect("append");
        };
        let cuts = || -> Vec<usize> {
            let batches = segment.snapshot().expect("snapshot");
            batches.iter().map(RecordBatch::num_rows).collect()
        };
        for offset in 0..3 {
            append(BUILDER_FLUSH_THRESHOLD, offset);
        }
        append(5, 3);
        let before = cuts();

        let start = u32::try_from(segment.num_rows()).expect("rows");
        append(BUILDER_FLUSH_THRESHOLD, 4);
        segment.rollback_append(start, 3).expect("rollback");

        assert_eq!(cuts(), before);
    }

    #[test]
    fn can_prune_stats_prove_no_match() {
        use crate::segment_query::Segment;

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

        // population range is [2_700_000, 8_000_000]. Querying for
        // 99_999_999 is outside that range — stats should prune.
        let request = count_star_request_with_eq("population", "99999999");
        assert!(
            seg.can_prune(&request),
            "stats outside min/max range should prune"
        );
    }

    #[test]
    fn can_prune_dict_value_absent() {
        use crate::segment_query::Segment;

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

        // "TOKYO" is not in the city dictionary — zero rows can match,
        // so the segment should be prunable.
        let request = count_star_request_with_eq("city", "TOKYO");
        assert!(
            seg.can_prune(&request),
            "predicate value absent from dictionary should prune"
        );
    }

    #[test]
    fn can_prune_matching_rows_not_pruned() {
        use crate::segment_query::Segment;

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

        // "US" is present in the country dictionary — matching rows
        // exist, so the segment must NOT be pruned.
        let request = count_star_request_with_eq("country", "US");
        assert!(
            !seg.can_prune(&request),
            "segment with matching rows should NOT be pruned"
        );
    }

    #[test]
    fn can_prune_upsert_all_dead_not_pruned() {
        use crate::segment_query::Segment;

        let schema = segment_test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

        // Rows: 0=NYC/US, 1=LA/US, 2=Berlin/DE
        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA", "Berlin"],
                &["US", "US", "DE"],
                &[8_000_000, 4_000_000, 3_500_000],
            ),
            10,
        )
        .expect("append should succeed");

        // Invalidate both US rows — they are "dead" but still in the
        // dictionary.
        seg.invalidate_row(0).expect("invalidate should succeed");
        seg.invalidate_row(1).expect("invalidate should succeed");

        // can_prune intentionally does NOT check the validity bitmap,
        // so it should return false even though all matching rows are
        // dead. This is by design: correctness over precision.
        let request = count_star_request_with_eq("country", "US");
        assert!(
            !seg.can_prune(&request),
            "can_prune must NOT check validity bitmap — all-dead-rows \
             segment should NOT be pruned (by design)"
        );
    }

    // ─── Snapshot cache tests ─────────────────────────────────────────────

    /// Calling snapshot_projected twice with no mutations between calls must
    /// hit the cache on the second call (build counter stays at 1).
    #[test]
    fn snapshot_cache_hit_returns_same_arc() {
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
        .unwrap();

        let batches1 = seg.snapshot_projected(None).unwrap();
        let batches2 = seg.snapshot_projected(None).unwrap();

        assert_eq!(seg.snapshot_build_count(), 1, "should build only once");
        assert_eq!(batches1.len(), batches2.len());
        assert_eq!(batches1[0].num_rows(), batches2[0].num_rows());
    }

    /// An append must invalidate the cache so the next snapshot reflects the
    /// new rows and the build counter increments again.
    #[test]
    fn snapshot_cache_invalidated_by_append() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(make_city_batch(&schema, &["NYC"], &["US"], &[8_000_000]), 1)
            .unwrap();

        let b1 = seg.snapshot_projected(None).unwrap();
        assert_eq!(seg.snapshot_build_count(), 1);

        seg.append(make_city_batch(&schema, &["LA"], &["US"], &[4_000_000]), 2)
            .unwrap();

        let b2 = seg.snapshot_projected(None).unwrap();
        assert_eq!(
            seg.snapshot_build_count(),
            2,
            "append should invalidate cache"
        );
        let total_rows: usize = b2.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
        // First snapshot still reflects the state at build time (1 row).
        let b1_rows: usize = b1.iter().map(|b| b.num_rows()).sum();
        assert_eq!(b1_rows, 1);
    }

    /// A bitmap invalidation (upsert row removal) must cause the cache to be
    /// rebuilt so dead rows are excluded from the next snapshot.
    #[test]
    fn snapshot_cache_invalidated_by_bitmap_write() {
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
        .unwrap();

        let b1 = seg.snapshot_projected(None).unwrap();
        let rows1: usize = b1.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows1, 3);
        assert_eq!(seg.snapshot_build_count(), 1);

        seg.invalidate_row(1).unwrap(); // invalidate LA

        let b2 = seg.snapshot_projected(None).unwrap();
        assert_eq!(
            seg.snapshot_build_count(),
            2,
            "bitmap invalidation should invalidate cache"
        );
        let rows2: usize = b2.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows2, 2, "LA should be gone after invalidation");
    }

    /// A projected call must reuse the cached full-schema snapshot without
    /// triggering a rebuild — the build counter must stay at 1.
    #[test]
    fn snapshot_projected_reuses_full_schema_cache() {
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
        .unwrap();

        // First call with full schema — builds and caches.
        let _full = seg.snapshot_projected(None).unwrap();
        assert_eq!(seg.snapshot_build_count(), 1);

        // Second call with projection — must NOT rebuild.
        let projected = seg.snapshot_projected(Some(&[0, 2])).unwrap();
        assert_eq!(
            seg.snapshot_build_count(),
            1,
            "projected call should not rebuild"
        );
        assert_eq!(projected[0].num_columns(), 2);
        assert_eq!(projected[0].schema().field(0).name(), "city");
        assert_eq!(projected[0].schema().field(1).name(), "population");
    }

    /// A scan builds the columns it asks for and no others, keeps them, and
    /// puts later requests together from what is kept.
    #[test]
    fn a_snapshot_reads_only_the_columns_asked_for() {
        let schema = segment_test_schema();
        for upsert in [false, true] {
            let seg = if upsert {
                MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0)
            } else {
                MutableSegment::new(Arc::clone(&schema), 0, 0)
            };
            seg.append(
                make_city_batch(
                    &schema,
                    &["NYC", "LA", "CHI"],
                    &["US", "US", "US"],
                    &[8, 4, 2],
                ),
                1,
            )
            .unwrap();
            if upsert {
                seg.invalidate_row(1).unwrap();
            }
            let rows = if upsert { 2 } else { 3 };
            let names = |batches: &[RecordBatch]| -> Vec<String> {
                batches[0]
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect()
            };
            let count =
                |batches: &[RecordBatch]| batches.iter().map(RecordBatch::num_rows).sum::<usize>();

            // `COUNT(*)`: no columns, still every visible row.
            let none = seg.snapshot_projected(Some(&[])).unwrap();
            assert_eq!((none[0].num_columns(), count(&none)), (0, rows));
            let population = seg.snapshot_projected(Some(&[2])).unwrap();
            assert_eq!(names(&population), ["population"]);
            assert_eq!(count(&population), rows);
            // One kept column and one new one, in the order asked for.
            let two = seg.snapshot_projected(Some(&[2, 0])).unwrap();
            assert_eq!(names(&two), ["population", "city"]);
            assert_eq!(seg.snapshot_build_count(), 3);
            // Both are kept now.
            let again = seg.snapshot_projected(Some(&[0, 2])).unwrap();
            assert_eq!(names(&again), ["city", "population"]);
            assert!(Arc::ptr_eq(again[0].column(1), two[0].column(0)));
            assert_eq!(seg.snapshot_build_count(), 3);
            let all = seg.snapshot_projected(None).unwrap();
            assert_eq!(all[0].num_columns(), 3);
            assert_eq!(count(&all), rows);
            assert_eq!(seg.snapshot_build_count(), 4);
        }
    }

    /// Concurrent readers and a writer must not cause panics, and every
    /// snapshot returned must have the full column count (no torn reads).
    #[test]
    fn snapshot_concurrent_reads_and_writes_no_panic() {
        use std::thread;

        let schema = segment_test_schema();
        let seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));

        // Seed initial data so the first snapshot is non-empty.
        seg.append(make_city_batch(&schema, &["NYC"], &["US"], &[8_000_000]), 1)
            .unwrap();

        let reader_seg = Arc::clone(&seg);
        let reader_schema = Arc::clone(&schema);

        let reader = thread::spawn(move || {
            for _ in 0..100 {
                let batches = reader_seg
                    .snapshot_projected(None)
                    .expect("snapshot should not panic");
                for batch in &batches {
                    assert_eq!(
                        batch.num_columns(),
                        reader_schema.fields().len(),
                        "batch column count must match schema"
                    );
                }
            }
        });

        // Writer thread appends rows concurrently.
        for i in 0..20_i64 {
            seg.append(
                make_city_batch(&schema, &["CHI"], &["US"], &[i * 1_000]),
                i + 2,
            )
            .unwrap();
        }

        reader.join().expect("reader thread should not panic");
    }

    /// `freeze()` must clear the snapshot cache so the first post-freeze snapshot
    /// takes a cache miss (new generation) and returns an empty result, and the
    /// second post-freeze snapshot hits the cached empty result.
    #[test]
    fn snapshot_cache_cleared_by_freeze() {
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
        .unwrap();

        // Warm the cache.
        let b1 = seg.snapshot_projected(None).unwrap();
        assert_eq!(seg.snapshot_build_count(), 1);
        let rows1: usize = b1.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows1, 2);

        // Freeze resets the segment to empty.
        seg.freeze().unwrap();

        // Next snapshot should miss cache (new generation) and return empty.
        let b2 = seg.snapshot_projected(None).unwrap();
        assert_eq!(
            seg.snapshot_build_count(),
            2,
            "freeze invalidates cache; first post-freeze snapshot rebuilds"
        );
        let rows2: usize = b2.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows2, 0, "segment should be empty after freeze");

        // Third call should hit the empty-snapshot cache.
        let b3 = seg.snapshot_projected(None).unwrap();
        assert_eq!(
            seg.snapshot_build_count(),
            2,
            "second post-freeze snapshot hits empty cache"
        );
        let rows3: usize = b3.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows3, 0);
    }

    // ─── Pruning an empty segment ───────────────────────────────────────

    #[test]
    fn empty_mutable_segment_is_pruned() {
        // A live table always has a registered mutable segment. After the
        // final flush it is empty — a range query must not keep it alive
        // (this is what blocked the PRUNED path on the benchmark env).
        let seg = MutableSegment::new(timeseries_schema(), 0, 0);

        let request = range_request("event_time", Some("1000"), false, None, false);
        assert!(seg.can_prune(&request), "no row can match");
    }

    #[test]
    fn range_predicate_above_timestamp_max_prunes_mutable_segment() {
        let schema = timeseries_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(
            make_timeseries_batch(
                &schema,
                &[1_000, 3_000, 5_000],
                &["2026-06-11 05", "2026-06-11 05", "2026-06-11 06"],
                &[10, 20, 30],
            ),
            1,
        )
        .expect("append should succeed");

        // Lower bound strictly above max(event_time) = 5000 → no row can match.
        let request = range_request("event_time", Some("6000"), false, None, false);
        assert!(seg.can_prune(&request), "no row can match");
    }

    #[test]
    fn range_predicate_overlapping_timestamp_range_does_not_prune() {
        let schema = timeseries_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(
            make_timeseries_batch(
                &schema,
                &[1_000, 3_000, 5_000],
                &["2026-06-11 05", "2026-06-11 05", "2026-06-11 06"],
                &[10, 20, 30],
            ),
            1,
        )
        .expect("append should succeed");

        // Lower bound inside [1000, 5000] → rows may match; the segment must
        // NOT be pruned (range predicates fall through to the scan path).
        let request = range_request("event_time", Some("3000"), false, None, false);
        assert!(
            !seg.can_prune(&request),
            "overlapping range must not prune the mutable segment"
        );
    }

    #[test]
    fn range_predicate_above_dict_column_max_prunes_mutable_segment() {
        // Production shape: `event_time > X` is translated by the optimizer
        // to a range predicate on the derived Utf8 dimension (event_hour),
        // which is a dictionary column in the mutable buffer.
        let schema = timeseries_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(
            make_timeseries_batch(
                &schema,
                &[1_000, 3_000],
                &["2026-06-11 05", "2026-06-11 06"],
                &[10, 20],
            ),
            1,
        )
        .expect("append should succeed");

        let request = range_request("event_hour", Some("2026-06-11 07"), true, None, false);
        assert!(seg.can_prune(&request), "no row can match");
    }

    #[test]
    fn freeze_resets_mutable_segment_stats() {
        let schema = timeseries_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(
            make_timeseries_batch(&schema, &[1_000, 2_000], &["a", "a"], &[10, 20]),
            1,
        )
        .expect("append should succeed");
        seg.freeze().expect("freeze should succeed");

        // New data after the flush: stats must reflect ONLY the new rows.
        seg.append(make_timeseries_batch(&schema, &[10_000], &["b"], &[30]), 2)
            .expect("append should succeed");

        // Upper bound below the new min (10000) but above the OLD min
        // (1000): stale stats would fail to prune this.
        let prune_request = range_request("event_time", None, false, Some("3000"), true);
        assert!(seg.can_prune(&prune_request), "no row can match");

        // Lower bound below the new min: overlaps the new data → no prune.
        let keep_request = range_request("event_time", Some("5000"), false, None, false);
        assert!(
            !seg.can_prune(&keep_request),
            "range covering post-freeze data must not prune"
        );
    }

    #[test]
    fn equality_predicate_outside_primitive_minmax_prunes_mutable_segment() {
        let schema = timeseries_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(make_timeseries_batch(&schema, &[1_000], &["a"], &[100]), 1)
            .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: "duration_ms".to_owned(),
                value: "99999".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(seg.can_prune(&request), "no row can match");
    }

    #[test]
    fn equality_predicate_within_primitive_minmax_does_not_prune() {
        // Inside [min, max] stats cannot prune, and primitive columns have
        // no dictionary to filter on — the segment falls through to scan.
        let schema = timeseries_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(
            make_timeseries_batch(&schema, &[1_000, 2_000], &["a", "a"], &[100, 200]),
            1,
        )
        .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: "duration_ms".to_owned(),
                value: "150".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            !seg.can_prune(&request),
            "in-range equality on a primitive column cannot be bitmap-filtered"
        );
    }
}

#[cfg(test)]
mod scalar_type_tests {
    //! FLA-221: every integer, unsigned, float and date type is buffered with
    //! its declared Arrow type, including type extremes and NULLs.
    use super::*;
    use datafusion::arrow::array::{
        Date32Array, Date64Array, Int8Array, Int16Array, Int32Array, UInt8Array, UInt16Array,
        UInt32Array,
    };

    /// One column of `rows` rows cycling through `[low, high, NULL, other]`.
    fn cycle<A: From<Vec<Option<N>>>, N: Copy>(pattern: [Option<N>; 4], rows: usize) -> ArrayRef
    where
        A: Array + 'static,
    {
        Arc::new(A::from(
            (0..rows).map(|i| pattern[i % 4]).collect::<Vec<_>>(),
        ))
    }

    /// (name, array, expected (min, max) stat) for every supported scalar
    /// type, built from `rows` rows.
    fn columns(
        rows: usize,
    ) -> Vec<(
        &'static str,
        ArrayRef,
        Option<(ColumnStatValue, ColumnStatValue)>,
    )> {
        let int =
            |min: i64, max: i64| Some((ColumnStatValue::Int64(min), ColumnStatValue::Int64(max)));
        vec![
            (
                "i8",
                cycle::<Int8Array, _>([Some(i8::MIN), Some(i8::MAX), None, Some(-1)], rows),
                int(i64::from(i8::MIN), i64::from(i8::MAX)),
            ),
            (
                "i16",
                cycle::<Int16Array, _>([Some(i16::MIN), Some(i16::MAX), None, Some(-1)], rows),
                int(i64::from(i16::MIN), i64::from(i16::MAX)),
            ),
            (
                "i32",
                cycle::<Int32Array, _>([Some(i32::MIN), Some(i32::MAX), None, Some(-1)], rows),
                int(i64::from(i32::MIN), i64::from(i32::MAX)),
            ),
            (
                "i64",
                cycle::<Int64Array, _>([Some(i64::MIN), Some(i64::MAX), None, Some(-1)], rows),
                int(i64::MIN, i64::MAX),
            ),
            (
                "u8",
                cycle::<UInt8Array, _>([Some(0), Some(u8::MAX), None, Some(1)], rows),
                int(0, i64::from(u8::MAX)),
            ),
            (
                "u16",
                cycle::<UInt16Array, _>([Some(0), Some(u16::MAX), None, Some(1)], rows),
                int(0, i64::from(u16::MAX)),
            ),
            (
                "u32",
                cycle::<UInt32Array, _>([Some(0), Some(u32::MAX), None, Some(1)], rows),
                int(0, i64::from(u32::MAX)),
            ),
            (
                // Above i64::MAX: must not wrap to a negative stat.
                "u64",
                cycle::<UInt64Array, _>(
                    [Some(0), Some(u64::MAX), None, Some(i64::MAX as u64 + 1)],
                    rows,
                ),
                Some((
                    ColumnStatValue::UInt64(0),
                    ColumnStatValue::UInt64(u64::MAX),
                )),
            ),
            (
                "f32",
                cycle::<Float32Array, _>([Some(f32::MIN), Some(f32::MAX), None, Some(-0.5)], rows),
                Some((
                    ColumnStatValue::Float32(f32::MIN),
                    ColumnStatValue::Float32(f32::MAX),
                )),
            ),
            (
                "f64",
                cycle::<Float64Array, _>([Some(f64::MIN), Some(f64::MAX), None, Some(-0.5)], rows),
                Some((
                    ColumnStatValue::Double(f64::MIN),
                    ColumnStatValue::Double(f64::MAX),
                )),
            ),
            (
                // 1900-01-01 is before the epoch.
                "d32",
                cycle::<Date32Array, _>([Some(-25_567), Some(i32::MAX), None, Some(0)], rows),
                int(-25_567, i64::from(i32::MAX)),
            ),
            (
                "d64",
                cycle::<Date64Array, _>(
                    [Some(-2_208_988_800_000), Some(i64::MAX), None, Some(0)],
                    rows,
                ),
                int(-2_208_988_800_000, i64::MAX),
            ),
        ]
    }

    #[test]
    fn every_scalar_type_round_trips_with_its_declared_type() {
        let rows = 25;
        let columns = columns(rows);
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(name, array, _)| Field::new(*name, array.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            columns
                .iter()
                .map(|(_, array, _)| Arc::clone(array))
                .collect(),
        )
        .unwrap();
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0);
        segment.append(batch.clone(), 0).unwrap();
        assert_eq!(segment.num_rows(), rows);

        let snapshot = segment.snapshot().unwrap();
        let out =
            datafusion::arrow::compute::concat_batches(&snapshot[0].schema(), &snapshot).unwrap();
        for (index, (name, array, _)) in columns.iter().enumerate() {
            assert_eq!(
                out.column(index).data_type(),
                array.data_type(),
                "{name} keeps its declared Arrow type"
            );
            assert_eq!(
                out.column(index).as_ref(),
                array.as_ref(),
                "{name} values and NULLs round-trip"
            );
        }
    }

    #[test]
    fn every_scalar_type_records_min_max_stats() {
        let columns = columns(8);
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(name, array, _)| Field::new(*name, array.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            columns
                .iter()
                .map(|(_, array, _)| Arc::clone(array))
                .collect(),
        )
        .unwrap();
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0);
        segment.append(batch, 0).unwrap();
        let buffer = segment.buffer.read().unwrap();
        for (name, _, expected) in &columns {
            let stats = &buffer.stats[name];
            let (min, max) = expected.as_ref().unwrap();
            assert_eq!(&stats.min, min, "{name} min");
            assert_eq!(&stats.max, max, "{name} max");
        }
    }

    #[test]
    fn all_null_columns_have_no_stats_and_keep_their_type() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i16", DataType::Int16, true),
            Field::new("d32", DataType::Date32, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int16Array::from(vec![None, None])),
                Arc::new(Date32Array::from(vec![None, None])),
            ],
        )
        .unwrap();
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0);
        segment.append(batch.clone(), 0).unwrap();
        let snapshot = segment.snapshot().unwrap();
        assert_eq!(snapshot[0].columns()[0].as_ref(), batch.column(0).as_ref());
        assert_eq!(snapshot[0].columns()[1].as_ref(), batch.column(1).as_ref());
        assert!(segment.buffer.read().unwrap().stats.get("i16").is_none());
    }

    #[test]
    fn utf8_view_columns_are_stored_like_utf8_and_keep_their_type() {
        use datafusion::arrow::array::StringViewArray;
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8View, true),
            Field::new("n", DataType::Int16, true),
        ]));
        let strings = StringViewArray::from(vec![
            Some("a"),
            None,
            Some("a longer string than twelve bytes"),
            Some("a"),
        ]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(strings),
                Arc::new(Int16Array::from(vec![1, 2, 3, 4])),
            ],
        )
        .unwrap();
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0);
        segment.append(batch.clone(), 0).unwrap();
        let snapshot = segment.snapshot().unwrap();
        assert_eq!(snapshot[0].schema().fields(), schema.fields());
        assert_eq!(snapshot[0].column(0).as_ref(), batch.column(0).as_ref());
        assert_eq!(snapshot[0].column(1).as_ref(), batch.column(1).as_ref());
    }

    #[test]
    fn unsupported_type_is_rejected_not_dropped() {
        let schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Binary, true)]));
        assert!(SegmentBuffer::new(&schema).is_err());
    }

    #[test]
    fn snapshot_materializes_only_the_live_window_of_a_captured_validity() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let segment = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);
        let ids: Vec<i64> = (0..1000).collect();
        segment
            .append(
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))])
                    .unwrap(),
                1,
            )
            .unwrap();
        segment
            .invalidate_rows(&(0..900).collect::<Vec<u32>>())
            .unwrap();
        let validity = segment.validity_snapshot().unwrap();

        let before = segment.snapshot_live_row_count();
        let batches = segment
            .snapshot_projected_at(None, 1000, validity.as_ref())
            .unwrap();
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 100);
        assert_eq!(
            segment.snapshot_live_row_count() - before,
            100,
            "dead chunks and dead prefixes must not be assembled"
        );
        let ids: Vec<i64> = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec();
        assert_eq!(ids.first(), Some(&900));
        assert_eq!(ids.last(), Some(&999));

        // A view bounded below the live edge clips the captured bitmap to its
        // visible rows before the live window is assembled.
        let before = segment.snapshot_live_row_count();
        let bounded = segment
            .snapshot_projected_at(None, 950, validity.as_ref())
            .unwrap();
        let rows: usize = bounded.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 50);
        assert_eq!(
            segment.snapshot_live_row_count() - before,
            50,
            "a bounded view must clip the assembled window to its visible rows"
        );
    }
}
