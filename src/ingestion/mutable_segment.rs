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
use std::sync::Mutex;
use std::sync::RwLock;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, BooleanBuilder, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringArray, StringBuilder, StringDictionaryBuilder, StringViewArray,
    UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use roaring::RoaringBitmap;

use super::managed_backing::{Directory, array_tag_count, copy_array_tagged, copy_batch_tagged};
use super::managed_dictionary::PreparedDictionary;
use super::managed_list::ListSize;
use super::managed_primitive::{
    CHUNK_ROWS, PreparedPrimitive, Primitive, PrimitiveTags, is_scalar_column_type,
    scalar_value_bytes,
};
use crate::ingestion::forward_index::DictColumn;
use crate::memory_budget::{
    AllocationClass, AllocationTag, Budget, OwnedBytes, OwnedMutableBytes, Reservation,
};

/// Source and expanded-capture capacity prepared before the append is applied.
#[derive(Debug)]
pub(crate) struct PreparedAppend {
    batch: RecordBatch,
    offset: i64,
    managed: Option<PreparedManagedAppend>,
}
#[derive(Debug)]
struct PrimitiveBatch {
    batch: RecordBatch,
    source_tags: Vec<PrimitiveTags>,
    _column_credit: Option<Reservation>,
}
impl Drop for PrimitiveBatch {
    fn drop(&mut self) {
        for tags in &self.source_tags {
            for tag in tags.iter() {
                tag.retire();
            }
        }
    }
}
fn primitive_column_directory_bytes(columns: usize) -> Result<usize> {
    columns
        .checked_mul(std::mem::size_of::<ArrayRef>() + std::mem::size_of::<PrimitiveTags>())
        .context("source column directory overflow")
}
impl std::ops::Deref for PrimitiveBatch {
    type Target = RecordBatch;
    fn deref(&self) -> &RecordBatch {
        &self.batch
    }
}
/// Frozen persistence input with retained backing credit.
///
/// The original batch and column directories retain their preallocation credit
/// until their last owner drops. Arrow leaf buffers separately retain credit
/// through child and sliced views.
#[derive(Clone, Debug)]
pub struct CapturedInput(Arc<CapturedBacking>);
#[derive(Debug)]
struct CapturedBacking {
    batches: Vec<RecordBatch>,
    tags: Vec<AllocationTag>,
    _directory: Option<Reservation>,
}
impl Drop for CapturedBacking {
    fn drop(&mut self) {
        for tag in &self.tags {
            tag.retire();
        }
    }
}
impl std::ops::Deref for CapturedInput {
    type Target = [RecordBatch];
    fn deref(&self) -> &[RecordBatch] {
        &self.0.batches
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
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum CaptureFailure {
    Allocate,
    Build,
}
#[cfg(test)]
thread_local! {
    static CAPTURE_FAILURE: std::cell::Cell<Option<(CaptureFailure, usize)>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
fn capture_test_failure(kind: CaptureFailure) -> Result<()> {
    CAPTURE_FAILURE.with(|failure| {
        if let Some((target, remaining)) = failure.get() {
            if target == kind {
                if remaining == 0 {
                    failure.set(None);
                    bail!("injected capture failure");
                }
                failure.set(Some((target, remaining - 1)));
            }
        }
        Ok(())
    })
}

#[derive(Debug, Default)]
struct CaptureColumn {
    values: Option<OwnedMutableBytes>,
    nulls: Option<OwnedMutableBytes>,
    offsets: Option<OwnedMutableBytes>,
    frozen_values: Option<OwnedBytes>,
    frozen_nulls: Option<OwnedBytes>,
    frozen_offsets: Option<OwnedBytes>,
    child: Option<Box<Self>>,
    child_len: usize,
}
impl CaptureColumn {
    fn build(&mut self, datatype: DataType, rows: usize) -> Result<ArrayRef> {
        use datafusion::arrow::array::{ArrayData, make_array};
        if let Some(values) = self.values.as_mut() {
            values.set_class(AllocationClass::FrozenInput);
        }
        if let Some(nulls) = self.nulls.as_mut() {
            nulls.set_class(AllocationClass::FrozenInput);
        }
        if let Some(offsets) = self.offsets.as_mut() {
            offsets.set_class(AllocationClass::FrozenInput);
        }
        if let Some(values) = self.values.take() {
            self.frozen_values = Some(values.freeze());
        }
        if let Some(nulls) = self.nulls.take() {
            self.frozen_nulls = Some(nulls.freeze());
        }
        if let Some(offsets) = self.offsets.take() {
            self.frozen_offsets = Some(offsets.freeze());
        }
        let list_field = if let DataType::List(field) = &datatype {
            Some(field.clone())
        } else {
            None
        };
        let mut builder = ArrayData::builder(datatype).len(rows).null_bit_buffer(Some(
            self.frozen_nulls
                .as_ref()
                .context("capture null backing missing")?
                .arrow_view(),
        ));
        if let Some(offsets) = &self.frozen_offsets {
            builder = builder.add_buffer(offsets.arrow_view());
        }
        if let Some(field) = list_field {
            let child = self
                .child
                .as_mut()
                .context("capture List child missing")?
                .build(field.data_type().clone(), self.child_len)?;
            return Ok(make_array(builder.add_child_data(child.to_data()).build()?));
        }
        Ok(make_array(
            builder
                .add_buffer(
                    self.frozen_values
                        .as_ref()
                        .context("capture value backing missing")?
                        .arrow_view(),
                )
                .build()?,
        ))
    }
    fn collect_tags(&self, tags: &mut Vec<AllocationTag>) {
        for owner in [
            &self.frozen_values,
            &self.frozen_nulls,
            &self.frozen_offsets,
        ]
        .into_iter()
        .flatten()
        {
            tags.push(owner.allocation_tag());
        }
        if let Some(child) = &self.child {
            child.collect_tags(tags);
        }
    }
    fn recover(self, credit: &mut Reservation) -> Result<()> {
        if let Some(child) = self.child {
            child.recover(credit)?;
        }
        for backing in [self.values, self.nulls, self.offsets]
            .into_iter()
            .flatten()
        {
            credit.merge(&mut backing.into_reservation())?;
        }
        Ok(())
    }
}
#[derive(Debug)]
struct PendingCapture {
    columns: Vec<CaptureColumn>,
    tags: Vec<AllocationTag>,
    arrays: Vec<ArrayRef>,
    batches: Vec<RecordBatch>,
    directory: Reservation,
    remainder: Reservation,
    live_rows: usize,
}
struct CapturePlan<'a> {
    rows: usize,
    live_rows: usize,
    bitmap: Option<&'a RoaringBitmap>,
}

#[derive(Debug)]
struct PreparedPrimitiveBatch {
    columns: Vec<ArrayRef>,
    source_tags: Vec<PrimitiveTags>,
    credit: Reservation,
}
#[derive(Debug)]
struct PreparedManagedAppend {
    primitives: Vec<PreparedPrimitive>,
    dictionaries: Vec<PreparedDictionary>,
    primitive_directory: Option<Directory<PrimitiveBatch>>,
    primitive_batches: Directory<PreparedPrimitiveBatch>,
    row_directory: Option<Directory<usize>>,
    capture: Reservation,
    expanded_strings: Vec<usize>,
    expanded_lists: Vec<ListSize>,
}

enum PrimitiveBuilder {
    Arrow(Box<dyn ArrayBuilder>),
    Managed(Primitive),
}
impl PrimitiveBuilder {
    fn snapshot(&self) -> Result<ArrayRef> {
        match self {
            Self::Arrow(builder) => Ok(builder.finish_cloned()),
            Self::Managed(builder) => builder.snapshot(),
        }
    }
    fn freeze(&mut self) -> Result<ArrayRef> {
        match self {
            Self::Arrow(builder) => Ok(builder.finish()),
            Self::Managed(builder) => builder.freeze(),
        }
    }
}

use crate::segment_indexes::{ColumnStatValue, ColumnStats};
use crate::segment_query::{
    AggFunction, AggregateExpr, AggregationRequest, Segment, build_datafusion_agg_expr,
    build_empty_result_schema, compute_hll_sketches_for_scan, filter_batches_by_bitmap,
    hll_column_names,
};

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
fn expanded_string_bytes<'a>(values: impl Iterator<Item = Option<&'a str>>) -> Result<usize> {
    values.flatten().try_fold(0_usize, |sum, value| {
        sum.checked_add(value.len())
            .context("expanded bytes overflow")
    })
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
            // A predicate bound is parsed as an f64 but compared to the column
            // in f32, so it can land up to half an f32 step away from the
            // stored value. Widening the range by one step each way keeps
            // pruning sound; it can only keep more segments.
            let arr = array.as_any().downcast_ref::<Float32Array>()?;
            Some((
                ColumnStatValue::Double(f64::from(compute::min(arr)?.next_down())),
                ColumnStatValue::Double(f64::from(compute::max(arr)?.next_up())),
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

type StatsEntry = (Arc<Field>, Option<ColumnStats>);
enum MutableStats {
    Unmanaged(HashMap<String, ColumnStats>),
    Managed(Directory<StatsEntry>),
}
impl MutableStats {
    fn managed(schema: &SchemaRef, budget: &Budget) -> Result<Self> {
        let mut directory = Directory::default();
        let growth = directory.prepare_growth(budget, schema.fields().len())?;
        directory.install_growth(growth);
        for field in schema.fields() {
            directory.push((Arc::clone(field), None));
        }
        directory
            .as_mut_slice()
            .sort_by(|left, right| left.0.name().cmp(right.0.name()));
        Ok(Self::Managed(directory))
    }
    fn get_mut(&mut self, column: &str) -> Option<&mut ColumnStats> {
        match self {
            Self::Unmanaged(stats) => stats.get_mut(column),
            Self::Managed(stats) => {
                let index = stats
                    .binary_search_by(|entry| entry.0.name().as_str().cmp(column))
                    .ok()?;
                stats.as_mut_slice()[index].1.as_mut()
            }
        }
    }
    fn get(&self, column: &str) -> Option<&ColumnStats> {
        match self {
            Self::Unmanaged(stats) => stats.get(column),
            Self::Managed(stats) => {
                let index = stats
                    .binary_search_by(|entry| entry.0.name().as_str().cmp(column))
                    .ok()?;
                stats[index].1.as_ref()
            }
        }
    }
    fn insert(&mut self, column: &str, value: ColumnStats) {
        match self {
            Self::Unmanaged(stats) => {
                stats.insert(column.to_owned(), value);
            }
            Self::Managed(stats) => {
                let index = stats
                    .binary_search_by(|entry| entry.0.name().as_str().cmp(column))
                    .expect("schema stat entry");
                stats.as_mut_slice()[index].1 = Some(value);
            }
        }
    }
    #[cfg(test)]
    fn clear(&mut self) {
        match self {
            Self::Unmanaged(stats) => stats.clear(),
            Self::Managed(stats) => {
                for entry in stats.as_mut_slice() {
                    entry.1 = None;
                }
            }
        }
    }
    fn proves_no_match(&self, request: &AggregationRequest) -> bool {
        crate::segment_indexes::stats_prove_no_match_with(request, |column| self.get(column))
    }
}
impl std::ops::Index<&str> for MutableStats {
    type Output = ColumnStats;
    fn index(&self, column: &str) -> &ColumnStats {
        self.get(column).expect("column stats")
    }
}

/// Widen the stats entry for `column` to cover a new batch's min/max.
fn merge_column_stats(
    stats: &mut MutableStats,
    column: &str,
    batch_min: ColumnStatValue,
    batch_max: ColumnStatValue,
) {
    use std::cmp::Ordering;
    if let Some(entry) = stats.get_mut(column) {
        if batch_min.partial_cmp(&entry.min) == Some(Ordering::Less) {
            entry.min = batch_min;
        }
        if batch_max.partial_cmp(&entry.max) == Some(Ordering::Greater) {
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
                // only (`stats_prove_no_match`, null-agnostic) — vacuous
                // -predicate elision (FLA-106) never applies here because
                // `MutableSegment::can_use_index` is unconditionally false.
                null_count: None,
            },
        );
    }
}

/// Where an output column's data is sourced from during reconstruction.
enum ColSource {
    /// Non-string column: index into `ns_builders` and each frozen sub-batch.
    Primitive(usize),
    /// String column: index into `dicts`.
    Dict(usize),
}

/// Describes how to emit each output column in the aggregation path.
///
/// A `Vec<AggColEmit>` (the "emit plan") fully determines the shape of the
/// batches produced by [`SegmentBuffer::aggregation_batches`]: each variant
/// carries the source column index (which uniquely identifies one schema
/// column), the variant selects the output encoding, and the vec order is the
/// output column order. The emit plan therefore doubles as the cache key for
/// memoized aggregation snapshots (see [`SnapshotCache`]).
#[derive(Clone, PartialEq, Eq)]
enum AggColEmit {
    /// Non-string column at this index in `ns_frozen` / `ns_builders`.
    Primitive(usize),
    /// Dict column emitted as Int32 keys (group-by / equality-predicate columns).
    DictAsInt32(usize),
    /// Dict column emitted as Utf8 (range/exclusion predicate cols).
    DictAsUtf8(usize),
    /// Dict column emitted as `DictionaryArray<Int32, Utf8>` — preserves
    /// dictionary encoding so the HLL computation can pre-hash dictionary
    /// values and look up hashes by dict ID per row (O(1) instead of
    /// per-row string hashing).
    DictEncodedUtf8(usize),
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
    ns_frozen: Directory<PrimitiveBatch>,
    /// Row count of each frozen chunk (authoritative even for all-string tables).
    frozen_lens: Directory<usize>,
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
    /// [`MutableSegment::build_filter`] for stats pruning — the in-memory
    /// equivalent of Parquet footer statistics. Cleared on [`Self::reset`].
    stats: MutableStats,
    budget: Option<Budget>,
    capture_credit: Option<Reservation>,
    expanded_strings: Vec<usize>,
    expanded_lists: Vec<ListSize>,
    captured: Option<CapturedInput>,
    _descriptor_credit: Option<Reservation>,
    pending_capture: Option<PendingCapture>,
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

/// Resolve equality predicates in an immutable snapshot's dictionary.
fn dict_id_of(values: &ArrayRef, value: &str) -> Result<i32> {
    let array = values
        .as_any()
        .downcast_ref::<StringArray>()
        .context("expected Utf8 dictionary values")?;
    for (index, candidate) in array.iter().enumerate() {
        if candidate == Some(value) {
            return i32::try_from(index).context("dictionary ID exceeds i32");
        }
    }
    Ok(-1)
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
                ns_builders.push(PrimitiveBuilder::Arrow(make_builder(field.data_type())?));
                ns_fields.push(field.as_ref().clone());
                output_fields.push(field.as_ref().clone());
                sources.push(ColSource::Primitive(ns_idx));
            }
        }

        let dicts = (0..dict_count).map(|_| DictColumn::default()).collect();

        let primitive_count = ns_builders.len();
        Ok(Self {
            output_schema: Arc::new(Schema::new(output_fields)),
            ns_schema: Arc::new(Schema::new(ns_fields)),
            sources,
            ns_builders,
            ns_frozen: Directory::unmanaged(16),
            frozen_lens: Directory::unmanaged(16),
            dicts,
            frozen_rows: 0,
            active_rows: 0,
            #[cfg(test)]
            snapshot_live_rows: AtomicUsize::new(0),
            stats: MutableStats::Unmanaged(HashMap::new()),
            budget: None,
            capture_credit: None,
            expanded_strings: vec![0; dict_count],
            expanded_lists: vec![ListSize::default(); primitive_count],
            captured: None,
            _descriptor_credit: None,
            pending_capture: None,
        })
    }

    fn new_managed(table_schema: &SchemaRef, budget: Budget) -> Result<Self> {
        let budget = budget.with_class(AllocationClass::MutableInput);
        let strings = table_schema
            .fields()
            .iter()
            .filter(|field| is_string_type(field.data_type()))
            .count();
        let primitives = table_schema.fields().len() - strings;
        let descriptor_credit = budget.try_reserve(Self::descriptor_bytes(table_schema)?)?;
        let mut buffer = Self::new(table_schema)?;
        let mut builders = Vec::new();
        builders.try_reserve_exact(primitives)?;
        for field in buffer.ns_schema.fields() {
            builders.push(PrimitiveBuilder::Managed(Primitive::new(
                field.data_type().clone(),
                budget.clone(),
            )?));
        }
        buffer.ns_builders = builders;
        let mut dicts = Vec::new();
        dicts.try_reserve_exact(strings)?;
        for _ in 0..strings {
            dicts.push(DictColumn::managed(budget.clone()));
        }
        buffer.dicts = dicts;
        buffer.ns_frozen = Directory::default();
        buffer.frozen_lens = Directory::default();
        buffer.stats = MutableStats::managed(table_schema, &budget)?;
        buffer.budget = Some(budget);
        Ok(Self {
            _descriptor_credit: Some(descriptor_credit),
            ..buffer
        })
    }

    fn descriptor_bytes(schema: &SchemaRef) -> Result<usize> {
        let strings = schema
            .fields()
            .iter()
            .filter(|field| is_string_type(field.data_type()))
            .count();
        let primitives = schema.fields().len() - strings;
        let lists = schema
            .fields()
            .iter()
            .filter(|field| matches!(field.data_type(), DataType::List(_)))
            .count();
        schema
            .fields()
            .len()
            .checked_mul(std::mem::size_of::<ColSource>())
            .and_then(|bytes| {
                bytes.checked_add(primitives.checked_mul(
                    std::mem::size_of::<PrimitiveBuilder>() + std::mem::size_of::<ListSize>(),
                )?)
            })
            .and_then(|bytes| {
                bytes.checked_add(strings.checked_mul(
                    std::mem::size_of::<DictColumn>() + std::mem::size_of::<usize>(),
                )?)
            })
            .and_then(|bytes| {
                bytes.checked_add(
                    lists.checked_mul(std::mem::size_of::<super::managed_list::ManagedList>())?,
                )
            })
            .context("source descriptor size overflow")
    }

    fn capture_tag_count(&self) -> usize {
        self.sources
            .iter()
            .map(|source| match source {
                ColSource::Dict(_) => 3,
                ColSource::Primitive(index)
                    if matches!(self.ns_schema.field(*index).data_type(), DataType::List(_)) =>
                {
                    5
                }
                ColSource::Primitive(_) => 2,
            })
            .sum()
    }

    fn expanded_capture_bytes(
        &self,
        rows: usize,
        strings: &[usize],
        lists: &[ListSize],
    ) -> Result<usize> {
        use crate::memory_budget::mutable_backing_capacity;
        let rounded = |bytes| mutable_backing_capacity(bytes).context("capture capacity overflow");
        let mut bytes = 0_usize;
        for source in &self.sources {
            if let ColSource::Primitive(index) = *source
                && matches!(self.ns_schema.field(index).data_type(), DataType::List(_))
            {
                for size in [
                    (rows + 1)
                        .checked_mul(4)
                        .context("List capture offsets overflow")?,
                    rows.div_ceil(8),
                    (lists[index].children + 1)
                        .checked_mul(4)
                        .context("List capture offsets overflow")?,
                    lists[index].children.div_ceil(8),
                    lists[index].bytes,
                ] {
                    bytes = bytes
                        .checked_add(rounded(size)?)
                        .context("List capture overflow")?;
                }
                bytes = bytes
                    .checked_add(std::mem::size_of::<CaptureColumn>())
                    .context("List capture descriptor overflow")?;
                continue;
            }
            let values = match *source {
                ColSource::Primitive(index) => {
                    scalar_value_bytes(self.ns_schema.field(index).data_type(), rows)?
                }
                ColSource::Dict(index) => strings[index],
            };
            bytes = bytes
                .checked_add(rounded(values)?)
                .context("capture byte count overflow")?;
            bytes = bytes
                .checked_add(rounded(rows.div_ceil(8))?)
                .context("capture null count overflow")?;
            if matches!(source, ColSource::Dict(_)) {
                bytes = bytes
                    .checked_add(rounded(
                        rows.checked_add(1)
                            .and_then(|rows| rows.checked_mul(4))
                            .context("capture offsets overflow")?,
                    )?)
                    .context("capture byte count overflow")?;
            }
        }
        // One finite capture batch, its column directory, and the exact
        // preparation descriptor backing coexist until construction succeeds.
        // Unused capacity remains reserved.
        bytes
            .checked_add(std::mem::size_of::<RecordBatch>())
            .and_then(|bytes| {
                bytes.checked_add(
                    self.sources.len()
                        * (std::mem::size_of::<ArrayRef>() + std::mem::size_of::<CaptureColumn>()),
                )
            })
            .and_then(|bytes| {
                bytes.checked_add(self.capture_tag_count() * std::mem::size_of::<AllocationTag>())
            })
            .context("capture directory overflow")
    }

    fn prepare_managed_append(&self, batch: &RecordBatch) -> Result<PreparedManagedAppend> {
        let budget = self.budget.as_ref().context("managed budget required")?;
        let rows = self
            .total_rows()
            .checked_add(batch.num_rows())
            .context("row count overflow")?;
        u32::try_from(rows).context("row count exceeds u32")?;
        let mut expanded_strings = self.expanded_strings.clone();
        let mut expanded_lists = self.expanded_lists.clone();
        let mut primitives = Vec::with_capacity(self.ns_builders.len());
        let mut dictionaries = Vec::with_capacity(self.dicts.len());
        for (index, source) in self.sources.iter().enumerate() {
            let array = batch.column(index);
            match *source {
                ColSource::Primitive(index) => {
                    let PrimitiveBuilder::Managed(builder) = &self.ns_builders[index] else {
                        bail!("mixed mutable ownership")
                    };
                    if matches!(array.data_type(), DataType::List(_)) {
                        expanded_lists[index] =
                            expanded_lists[index].add(ListSize::input(array.as_ref())?)?;
                        i32::try_from(expanded_lists[index].children)
                            .context("capture List offsets exceed i32")?;
                        i32::try_from(expanded_lists[index].bytes)
                            .context("capture child offsets exceed i32")?;
                    }
                    primitives.push(builder.prepare(array.as_ref())?);
                }
                ColSource::Dict(index) => {
                    let array = array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .context("expected Utf8 managed input")?;
                    for value in array.iter().flatten() {
                        expanded_strings[index] = expanded_strings[index]
                            .checked_add(value.len())
                            .context("expanded string bytes overflow")?;
                    }
                    dictionaries.push(self.dicts[index].prepare_managed(array)?);
                }
            }
        }
        for &size in &expanded_strings {
            i32::try_from(size).context("expanded capture Utf8 offsets exceed i32")?;
        }
        let completed = (self.active_rows + batch.num_rows()) / CHUNK_ROWS;
        let primitive_directory = if self.ns_builders.is_empty() {
            None
        } else {
            self.ns_frozen.prepare_growth(budget, completed)?
        };
        let row_directory = self.frozen_lens.prepare_growth(budget, completed)?;
        let mut primitive_batches = Directory::default();
        if !self.ns_builders.is_empty() {
            let growth = primitive_batches.prepare_growth(budget, completed)?;
            primitive_batches.install_growth(growth);
            for _ in 0..completed {
                let credit = budget
                    .try_reserve(primitive_column_directory_bytes(self.ns_builders.len())?)?;
                let mut columns = Vec::new();
                columns.try_reserve_exact(self.ns_builders.len())?;
                let mut source_tags = Vec::new();
                source_tags.try_reserve_exact(self.ns_builders.len())?;
                primitive_batches.push(PreparedPrimitiveBatch {
                    columns,
                    source_tags,
                    credit,
                });
            }
        }
        let required = self.expanded_capture_bytes(rows, &expanded_strings, &expanded_lists)?;
        let previous = self.capture_credit.as_ref().map_or(0, Reservation::bytes);
        let capture = budget.try_reserve_class(
            required.saturating_sub(previous),
            AllocationClass::CaptureReservation,
        )?;
        Ok(PreparedManagedAppend {
            primitives,
            dictionaries,
            primitive_directory,
            primitive_batches,
            row_directory,
            capture,
            expanded_strings,
            expanded_lists,
        })
    }

    fn append_managed(
        &mut self,
        batch: &RecordBatch,
        mut prepared: PreparedManagedAppend,
    ) -> Result<()> {
        if let Some(credit) = self.capture_credit.as_mut() {
            credit.merge(&mut prepared.capture)?;
        } else {
            self.capture_credit = Some(prepared.capture);
        }
        self.expanded_strings
            .copy_from_slice(&prepared.expanded_strings);
        self.expanded_lists
            .copy_from_slice(&prepared.expanded_lists);
        self.ns_frozen.install_growth(prepared.primitive_directory);
        self.frozen_lens.install_growth(prepared.row_directory);
        for (index, dictionary) in self.dicts.iter_mut().enumerate() {
            dictionary.commit_managed_values(&mut prepared.dictionaries[index]);
        }
        let mut start = 0;
        while start < batch.num_rows() {
            let len = (CHUNK_ROWS - self.active_rows).min(batch.num_rows() - start);
            for (column, source) in self.sources.iter().enumerate() {
                match *source {
                    ColSource::Primitive(index) => {
                        let PrimitiveBuilder::Managed(builder) = &mut self.ns_builders[index]
                        else {
                            bail!("mixed mutable ownership")
                        };
                        builder.append_window(
                            batch.column(column).as_ref(),
                            start,
                            len,
                            &mut prepared.primitives[index],
                        );
                    }
                    ColSource::Dict(index) => self.dicts[index].append_managed_window(
                        batch
                            .column(column)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .context("expected Utf8")?,
                        start,
                        len,
                        &mut prepared.dictionaries[index],
                    ),
                }
            }
            self.active_rows += len;
            start += len;
            if self.active_rows == CHUNK_ROWS {
                if !self.ns_builders.is_empty() {
                    let mut batch = prepared.primitive_batches.pop_last();
                    for builder in &mut self.ns_builders {
                        let PrimitiveBuilder::Managed(builder) = builder else {
                            bail!("mixed mutable ownership");
                        };
                        let (array, tags) = builder.freeze_owned()?;
                        batch.columns.push(array);
                        batch.source_tags.push(tags);
                    }
                    self.ns_frozen.push(PrimitiveBatch {
                        batch: RecordBatch::try_new(Arc::clone(&self.ns_schema), batch.columns)?,
                        source_tags: batch.source_tags,
                        _column_credit: Some(batch.credit),
                    });
                }
                for dictionary in &mut self.dicts {
                    dictionary.freeze_managed()?;
                }
                self.frozen_lens.push(self.active_rows);
                self.frozen_rows += self.active_rows;
                self.active_rows = 0;
            }
        }
        for (column, array) in batch.columns().iter().enumerate() {
            let bounds = if let ColSource::Dict(index) = self.sources[column] {
                let strings = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("managed string stats type")?;
                datafusion::arrow::compute::min_string(strings)
                    .zip(datafusion::arrow::compute::max_string(strings))
                    .map(|(min, max)| {
                        (
                            ColumnStatValue::SharedBytes(self.dicts[index].managed_value_view(min)),
                            ColumnStatValue::SharedBytes(self.dicts[index].managed_value_view(max)),
                        )
                    })
            } else {
                array_min_max(array.as_ref())
            };
            if let Some((min, max)) = bounds {
                merge_column_stats(
                    &mut self.stats,
                    self.output_schema.field(column).name(),
                    min,
                    max,
                );
            }
        }
        self.captured = None;
        self.pending_capture = None;
        Ok(())
    }

    fn managed_capture(
        &mut self,
        schema: &SchemaRef,
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<CapturedInput> {
        if let Some(captured) = &self.captured {
            return Ok(captured.clone());
        }
        let rows = self.total_rows();
        let live_rows = bitmap.map_or(rows, |bitmap| {
            usize::try_from(bitmap.len()).expect("bitmap rows fit usize")
        });
        if live_rows == 0 {
            let captured = CapturedInput(Arc::new(CapturedBacking {
                batches: Vec::new(),
                tags: Vec::new(),
                _directory: None,
            }));
            self.captured = Some(captured.clone());
            return Ok(captured);
        }
        if self.pending_capture.is_none() {
            self.prepare_capture(
                schema,
                &CapturePlan {
                    rows,
                    live_rows,
                    bitmap,
                },
            )?;
        }
        let pending = self
            .pending_capture
            .as_mut()
            .context("prepared capture missing")?;
        pending.directory.set_class(AllocationClass::FrozenInput);
        while pending.arrays.len() < pending.columns.len() {
            let index = pending.arrays.len();
            #[cfg(test)]
            capture_test_failure(CaptureFailure::Build)?;
            // Keep each frozen owner in the admitted preparation directory until
            // all fallible Arrow/batch construction succeeds. A failed build is
            // retried from the same owners without another admission.
            let array = pending.columns[index]
                .build(schema.field(index).data_type().clone(), pending.live_rows)?;
            pending.arrays.push(array);
        }
        if pending.tags.is_empty() {
            for column in &pending.columns {
                column.collect_tags(&mut pending.tags);
            }
        }

        // Clone column Arcs into the preallocated final directory only after
        // validation. The temporary validation batch owns query/flush metadata.
        let options =
            datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(live_rows));
        RecordBatch::try_new_with_options(Arc::clone(schema), pending.arrays.clone(), &options)?;
        let pending = self
            .pending_capture
            .take()
            .context("prepared capture missing")?;
        let PendingCapture {
            columns,
            tags,
            arrays,
            mut batches,
            mut directory,
            remainder,
            ..
        } = pending;
        let batch = RecordBatch::try_new_with_options(Arc::clone(schema), arrays, &options)
            .expect("identical capture arrays and schema validated");
        batches.push(batch);
        let preparation_bytes = (columns.capacity()
            + columns.iter().filter(|c| c.child.is_some()).count())
            * std::mem::size_of::<CaptureColumn>();
        drop(columns);
        drop(directory.split(preparation_bytes)?);
        let captured = CapturedInput(Arc::new(CapturedBacking {
            batches,
            tags,
            _directory: Some(directory),
        }));
        self.capture_credit = Some(remainder);
        self.captured = Some(captured.clone());
        Ok(captured)
    }

    fn prepare_capture(&mut self, schema: &SchemaRef, plan: &CapturePlan<'_>) -> Result<()> {
        // Allocate bounded metadata before taking credit: allocator failure here
        // leaves the entire progress reservation in the source.
        let mut columns = Vec::new();
        columns.try_reserve_exact(self.sources.len())?;
        let mut arrays = Vec::new();
        arrays.try_reserve_exact(self.sources.len())?;
        let mut tags = Vec::new();
        tags.try_reserve_exact(self.capture_tag_count())?;
        let mut batches = Vec::new();
        batches.try_reserve_exact(1)?;
        let mut credit = self
            .capture_credit
            .take()
            .context("capture credit missing")?;
        let list_count = schema
            .fields()
            .iter()
            .filter(|field| matches!(field.data_type(), DataType::List(_)))
            .count();
        let directory_bytes = list_count * std::mem::size_of::<CaptureColumn>()
            + std::mem::size_of::<RecordBatch>()
            + self.sources.len()
                * (std::mem::size_of::<ArrayRef>() + std::mem::size_of::<CaptureColumn>())
            + self.capture_tag_count() * std::mem::size_of::<AllocationTag>();
        let mut directory = match credit.split(directory_bytes) {
            Ok(directory) => directory,
            Err(error) => {
                self.capture_credit = Some(credit);
                return Err(error.into());
            }
        };
        let prepared = (|| -> Result<()> {
            for (index, source) in self.sources.iter().enumerate() {
                columns.push(CaptureColumn::default());
                let column = columns.last_mut().expect("capture descriptor prepared");
                let datatype = schema.field(index).data_type();
                if let DataType::List(_) = datatype {
                    let ColSource::Primitive(list_index) = *source else {
                        bail!("List source is not native")
                    };
                    let size = self.expanded_lists[list_index];
                    column.nulls =
                        Some(Self::allocate_capture(&mut credit, plan.rows.div_ceil(8))?);
                    column.offsets =
                        Some(Self::allocate_capture(&mut credit, (plan.rows + 1) * 4)?);
                    column.child = Some(Box::default());
                    let child = column
                        .child
                        .as_mut()
                        .context("List child descriptor missing")?;
                    child.values = Some(Self::allocate_capture(&mut credit, size.bytes)?);
                    child.nulls = Some(Self::allocate_capture(
                        &mut credit,
                        size.children.div_ceil(8),
                    )?);
                    child.offsets = Some(Self::allocate_capture(
                        &mut credit,
                        (size.children + 1) * 4,
                    )?);
                    self.fill_capture_list(list_index, plan, column)?;
                    continue;
                }
                let value_bytes = match *source {
                    ColSource::Dict(index) => self.expanded_strings[index],
                    ColSource::Primitive(_) => scalar_value_bytes(datatype, plan.rows)?,
                };
                column.values = Some(Self::allocate_capture(&mut credit, value_bytes)?);
                column.nulls = Some(Self::allocate_capture(&mut credit, plan.rows.div_ceil(8))?);
                if matches!(source, ColSource::Dict(_)) {
                    column.offsets =
                        Some(Self::allocate_capture(&mut credit, (plan.rows + 1) * 4)?);
                }
                self.fill_capture_column(index, source, datatype, plan, column)?;
            }
            Ok(())
        })();
        if let Err(error) = prepared {
            for column in columns {
                column.recover(&mut credit)?;
            }
            credit.merge(&mut directory)?;
            self.capture_credit = Some(credit);
            return Err(error);
        }
        self.pending_capture = Some(PendingCapture {
            columns,
            tags,
            arrays,
            batches,
            directory,
            remainder: credit,
            live_rows: plan.live_rows,
        });
        Ok(())
    }

    fn allocate_capture(credit: &mut Reservation, bytes: usize) -> Result<OwnedMutableBytes> {
        let capacity = crate::memory_budget::mutable_backing_capacity(bytes)
            .context("capture backing overflow")?;
        #[cfg(test)]
        capture_test_failure(CaptureFailure::Allocate)?;
        match credit.split(capacity)?.try_into_mutable_backing() {
            Ok(backing) => Ok(backing),
            Err((mut reservation, error)) => {
                credit.merge(&mut reservation)?;
                Err(error.into())
            }
        }
    }

    fn fill_capture_list(
        &self,
        index: usize,
        plan: &CapturePlan<'_>,
        column: &mut CaptureColumn,
    ) -> Result<()> {
        use super::managed_backing::bitmap_set;
        let child = column
            .child
            .as_mut()
            .context("List capture child missing")?;
        let mut target = 0;
        let mut children = 0;
        let mut bytes = 0;
        let mut chunk = 0;
        let mut base = 0;
        for row in 0..plan.rows {
            if plan.bitmap.is_some_and(|bitmap| {
                !bitmap.contains(u32::try_from(row).expect("row count validated"))
            }) {
                continue;
            }
            while chunk < self.frozen_lens.len() && row >= base + self.frozen_lens[chunk] {
                base += self.frozen_lens[chunk];
                chunk += 1;
            }
            let mut visit = |value: Option<&str>| -> Result<()> {
                bitmap_set(
                    child.nulls.as_mut().context("child null backing missing")?,
                    children,
                    value.is_some(),
                );
                if let Some(value) = value {
                    let end = bytes + value.len();
                    child
                        .values
                        .as_mut()
                        .context("child values missing")?
                        .as_mut_slice()[bytes..end]
                        .copy_from_slice(value.as_bytes());
                    bytes = end;
                }
                children += 1;
                child
                    .offsets
                    .as_mut()
                    .context("child offsets missing")?
                    .as_mut_slice()[children * 4..(children + 1) * 4]
                    .copy_from_slice(&i32::try_from(bytes)?.to_ne_bytes());
                Ok(())
            };
            let valid = if chunk < self.frozen_lens.len() {
                let array = self.ns_frozen[chunk]
                    .column(index)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::ListArray>()
                    .context("expected frozen List")?;
                let local = row - base;
                if array.is_valid(local) {
                    let strings = array
                        .values()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .context("expected Utf8 child")?;
                    for c in usize::try_from(array.value_offsets()[local])?
                        ..usize::try_from(array.value_offsets()[local + 1])?
                    {
                        visit(strings.is_valid(c).then(|| strings.value(c)))?;
                    }
                }
                array.is_valid(local)
            } else {
                let PrimitiveBuilder::Managed(builder) = &self.ns_builders[index] else {
                    bail!("expected managed List")
                };
                builder.visit_list_row(row - self.frozen_rows, &mut visit)?
            };
            bitmap_set(
                column.nulls.as_mut().context("List null backing missing")?,
                target,
                valid,
            );
            target += 1;
            column
                .offsets
                .as_mut()
                .context("List offsets missing")?
                .as_mut_slice()[target * 4..(target + 1) * 4]
                .copy_from_slice(&i32::try_from(children)?.to_ne_bytes());
        }
        column.child_len = children;
        Ok(())
    }

    fn fill_capture_column(
        &self,
        _column: usize,
        source: &ColSource,
        datatype: &DataType,
        plan: &CapturePlan<'_>,
        column: &mut CaptureColumn,
    ) -> Result<()> {
        use super::managed_backing::bitmap_set;
        let values = column.values.as_mut().context("capture values missing")?;
        let nulls = column.nulls.as_mut().context("capture nulls missing")?;
        let mut target = 0;
        let mut string_offset = 0;
        let mut cursor = (0, 0);
        for row in 0..plan.rows {
            if plan.bitmap.is_some_and(|bitmap| {
                !bitmap.contains(u32::try_from(row).expect("row count validated"))
            }) {
                continue;
            }
            match *source {
                ColSource::Dict(index) => {
                    let value = self.dicts[index].managed_value_at(row);
                    bitmap_set(nulls, target, value.is_some());
                    if let Some(value) = value {
                        let end = string_offset + value.len();
                        values.as_mut_slice()[string_offset..end].copy_from_slice(value.as_bytes());
                        string_offset = end;
                    }
                    column
                        .offsets
                        .as_mut()
                        .context("capture offsets missing")?
                        .as_mut_slice()[(target + 1) * 4..(target + 2) * 4]
                        .copy_from_slice(
                            &i32::try_from(string_offset)
                                .context("capture Utf8 offset overflow")?
                                .to_ne_bytes(),
                        );
                }
                ColSource::Primitive(index) => self.write_capture_primitive(
                    index,
                    (row, target),
                    datatype,
                    values,
                    nulls,
                    &mut cursor,
                ),
            }
            target += 1;
        }
        Ok(())
    }

    fn write_capture_primitive(
        &self,
        index: usize,
        position: (usize, usize),
        datatype: &DataType,
        values: &mut crate::memory_budget::OwnedMutableBytes,
        nulls: &mut crate::memory_budget::OwnedMutableBytes,
        cursor: &mut (usize, usize),
    ) {
        use super::managed_backing::bitmap_set;
        let (row, target) = position;
        let (chunk, offset) = cursor;
        while *chunk < self.frozen_lens.len() && row >= *offset + self.frozen_lens[*chunk] {
            *offset += self.frozen_lens[*chunk];
            *chunk += 1;
        }
        if *chunk < self.frozen_lens.len() {
            let array = self.ns_frozen[*chunk].column(index);
            let local = row - *offset;
            let valid = array.is_valid(local);
            bitmap_set(nulls, target, valid);
            let data = array.to_data();
            if let Some(width) = datatype.primitive_width() {
                if valid {
                    let local = data.offset() + local;
                    values.as_mut_slice()[target * width..(target + 1) * width].copy_from_slice(
                        &data.buffers()[0].as_slice()[local * width..(local + 1) * width],
                    );
                }
            } else {
                let value = data.buffers()[0].as_slice()[local / 8] & (1 << (local % 8)) != 0;
                bitmap_set(values, target, valid && value);
            }
            return;
        }
        let PrimitiveBuilder::Managed(builder) = &self.ns_builders[index] else {
            unreachable!("managed source builder")
        };
        builder.write_value(row - self.frozen_rows, target, values, nulls);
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
                    let PrimitiveBuilder::Arrow(builder) = &mut self.ns_builders[ns_idx] else {
                        bail!("managed append requires preparation")
                    };
                    append_array_to_builder(builder.as_mut(), array)?;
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
        if self.budget.is_some() {
            return Ok(());
        }
        if self.active_rows < BUILDER_FLUSH_THRESHOLD {
            return Ok(());
        }
        if !self.ns_builders.is_empty() {
            let arrays: Vec<ArrayRef> = self
                .ns_builders
                .iter_mut()
                .map(PrimitiveBuilder::freeze)
                .collect::<Result<Vec<_>>>()?;
            let batch = RecordBatch::try_new(Arc::clone(&self.ns_schema), arrays)
                .context("failed to freeze non-string columns")?;
            self.ns_frozen.push(PrimitiveBatch {
                batch,
                source_tags: Vec::new(),
                _column_credit: None,
            });
        }
        for d in &mut self.dicts {
            d.freeze_active();
        }
        self.frozen_lens.push(self.active_rows);
        self.frozen_rows += self.active_rows;
        self.active_rows = 0;
        Ok(())
    }

    /// Assemble one internal-schema batch for rows `[start, start+len)`, weaving
    /// non-string columns (`ns_cols`) with dict slices in output-column order.
    ///
    /// `dict_values` contains the pre-built values array for each dict column
    /// (indexed by the dict-column ordinal in `self.dicts`). Pre-building these
    /// once avoids rebuilding the `O(cardinality)` `StringArray` per batch.
    fn assemble(
        &self,
        ns_cols: &[ArrayRef],
        start: usize,
        len: usize,
        dict_values: &[ArrayRef],
    ) -> Result<RecordBatch> {
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            match *source {
                ColSource::Primitive(ns_idx) => cols.push(Arc::clone(&ns_cols[ns_idx])),
                ColSource::Dict(d) => cols.push(Arc::new(
                    self.dicts[d].dictionary_slice_with_values(start, len, &dict_values[d])?,
                )),
            }
        }
        RecordBatch::try_new(Arc::clone(&self.output_schema), cols)
            .context("failed to assemble mutable segment batch")
    }

    /// Reconstruct internal-schema (Dictionary for strings) batches in doc-id
    /// order. Replaces the old `frozen.clone() + builders.snapshot()`.
    ///
    /// Dictionary values are built once and shared across all batches,
    /// reducing the cost from `O(B × C)` to `O(B + C)` where B is batch
    /// count and C is cardinality.
    fn raw_batches(&self) -> Result<Vec<RecordBatch>> {
        if self.is_empty() {
            return Ok(Vec::new());
        }
        // Build dictionary values once, shared across all batches.
        let dict_values: Vec<ArrayRef> = self
            .dicts
            .iter()
            .map(DictColumn::try_values_array)
            .collect::<Result<Vec<_>>>()?;

        let mut out = Vec::with_capacity(self.frozen_lens.len() + 1);
        let mut offset = 0usize;
        for (i, &len) in self.frozen_lens.iter().enumerate() {
            let empty: Vec<ArrayRef> = Vec::new();
            let ns_cols: &[ArrayRef] = if self.ns_builders.is_empty() {
                &empty
            } else {
                self.ns_frozen[i].columns()
            };
            out.push(self.assemble(ns_cols, offset, len, &dict_values)?);
            offset += len;
        }
        if self.active_rows > 0 {
            let ns_cols: Vec<ArrayRef> = self
                .ns_builders
                .iter()
                .map(PrimitiveBuilder::snapshot)
                .collect::<Result<Vec<_>>>()?;
            out.push(self.assemble(&ns_cols, offset, self.active_rows, &dict_values)?);
        }
        Ok(out)
    }

    /// Reconstruct only the rows `bitmap` marks valid within each frozen chunk
    /// and the active builder, so a snapshot view never assembles dead chunks
    /// or dead prefix/suffix rows.
    fn raw_live_batches(&self, bitmap: &RoaringBitmap) -> Result<Vec<RecordBatch>> {
        if bitmap.is_empty() || self.is_empty() {
            return Ok(Vec::new());
        }
        let dict_values: Vec<ArrayRef> = self
            .dicts
            .iter()
            .map(DictColumn::try_values_array)
            .collect::<Result<Vec<_>>>()?;
        let mut out = Vec::with_capacity(self.frozen_lens.len() + 1);
        let mut offset = 0usize;
        for (index, &len) in self.frozen_lens.iter().enumerate() {
            let ns_cols: &[ArrayRef] = if self.ns_builders.is_empty() {
                &[]
            } else {
                self.ns_frozen
                    .get(index)
                    .context("missing frozen primitive chunk in mutable snapshot")?
                    .columns()
            };
            if let Some(batch) =
                self.assemble_live_window(ns_cols, offset, len, bitmap, &dict_values)?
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
                let ns_cols: Vec<ArrayRef> = self
                    .ns_builders
                    .iter()
                    .map(PrimitiveBuilder::snapshot)
                    .collect::<Result<Vec<_>>>()?;
                if let Some(batch) = self.assemble_live_window(
                    &ns_cols,
                    offset,
                    self.active_rows,
                    bitmap,
                    &dict_values,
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
        ns_cols: &[ArrayRef],
        offset: usize,
        len: usize,
        bitmap: &RoaringBitmap,
        dict_values: &[ArrayRef],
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
        let columns: Vec<ArrayRef> = ns_cols
            .iter()
            .map(|column| column.slice(local_offset, window_len))
            .collect();
        let batch = self.assemble(
            &columns,
            usize::try_from(first).context("live doc ID overflow")?,
            window_len,
            dict_values,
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

    fn aggregation_batches(
        &self,
        emit_plan: &[AggColEmit],
        out_schema: &SchemaRef,
    ) -> Result<MutableAggregationSnapshot> {
        if self.is_empty() {
            return Ok((Vec::new(), HashMap::new()));
        }

        // Build values arrays only for DictAsUtf8 and DictEncodedUtf8 columns
        // (shared across batches). For DictAsInt32 columns, build values once
        // for the final ID→string map.
        let mut utf8_values: HashMap<usize, ArrayRef> = HashMap::new();
        let mut values_map: HashMap<String, ArrayRef> = HashMap::new();
        for (col_pos, emit) in emit_plan.iter().enumerate() {
            match *emit {
                AggColEmit::DictAsUtf8(d) | AggColEmit::DictEncodedUtf8(d) => {
                    utf8_values
                        .entry(d)
                        .or_insert(self.dicts[d].try_values_array()?);
                }
                AggColEmit::DictAsInt32(d) => {
                    let col_name = out_schema.field(col_pos).name().clone();
                    values_map
                        .entry(col_name)
                        .or_insert(self.dicts[d].try_values_array()?);
                }
                AggColEmit::Primitive(_) => {}
            }
        }

        // Snapshot active builders once (if any primitive columns are needed).
        let has_primitive = emit_plan
            .iter()
            .any(|e| matches!(e, AggColEmit::Primitive(_)));
        let active_ns_cols: Vec<ArrayRef> = if has_primitive && self.active_rows > 0 {
            self.ns_builders
                .iter()
                .map(PrimitiveBuilder::snapshot)
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };

        let chunk_count = self.frozen_lens.len() + usize::from(self.active_rows > 0);
        let mut out = Vec::with_capacity(chunk_count);
        let mut offset = 0usize;

        // Frozen chunks.
        for (i, &len) in self.frozen_lens.iter().enumerate() {
            let empty: Vec<ArrayRef> = Vec::new();
            let ns_cols: &[ArrayRef] = if self.ns_builders.is_empty() {
                &empty
            } else {
                self.ns_frozen[i].columns()
            };
            out.push(self.build_agg_batch(
                emit_plan,
                ns_cols,
                offset,
                len,
                &utf8_values,
                out_schema,
            )?);
            offset += len;
        }

        // Active (in-flight) tail.
        if self.active_rows > 0 {
            out.push(self.build_agg_batch(
                emit_plan,
                &active_ns_cols,
                offset,
                self.active_rows,
                &utf8_values,
                out_schema,
            )?);
        }

        Ok((out, values_map))
    }

    /// Build one output aggregation batch for a given row range.
    fn build_agg_batch(
        &self,
        emit_plan: &[AggColEmit],
        ns_cols: &[ArrayRef],
        start: usize,
        len: usize,
        utf8_values: &HashMap<usize, ArrayRef>,
        out_schema: &SchemaRef,
    ) -> Result<RecordBatch> {
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(emit_plan.len());
        for emit in emit_plan {
            match *emit {
                AggColEmit::Primitive(ns_idx) => {
                    cols.push(Arc::clone(&ns_cols[ns_idx]));
                }
                AggColEmit::DictAsInt32(d) => {
                    cols.push(self.dicts[d].try_keys_slice(start, len)?);
                }
                AggColEmit::DictAsUtf8(d) => {
                    let values = utf8_values
                        .get(&d)
                        .context("missing pre-built values for DictAsUtf8 column")?;
                    let dict_arr =
                        self.dicts[d].dictionary_slice_with_values(start, len, values)?;
                    cols.push(
                        datafusion::arrow::compute::cast(&dict_arr, &DataType::Utf8)
                            .context("failed to cast DictionaryArray to Utf8")?,
                    );
                }
                AggColEmit::DictEncodedUtf8(d) => {
                    let values = utf8_values
                        .get(&d)
                        .context("missing pre-built values for DictEncodedUtf8 column")?;
                    let dict_arr =
                        self.dicts[d].dictionary_slice_with_values(start, len, values)?;
                    // Keep as DictionaryArray<Int32, Utf8> — no cast.
                    cols.push(Arc::new(dict_arr));
                }
            }
        }
        // Carry an explicit row count: a COUNT(*) plan needs no columns, so `cols`
        // is empty and a zero-column RecordBatch cannot infer its length (arrow
        // errors without an explicit count). `len` is the chunk length and matches
        // every built column's length, so this is also correct (and validated) for
        // the non-empty case.
        let options = datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(len));
        RecordBatch::try_new_with_options(Arc::clone(out_schema), cols, &options)
            .context("failed to build aggregation batch")
    }

    /// Assemble just the single internal-schema row at `doc_id` (point lookup).
    /// Avoids materializing the whole snapshot: frozen primitive columns are
    /// sliced (Arc-cheap) and only the one dict slice is built.
    fn row_at(&self, doc_id: usize) -> Result<Option<RecordBatch>> {
        if doc_id >= self.total_rows() {
            return Ok(None);
        }
        let dict_values: Vec<ArrayRef> = self
            .dicts
            .iter()
            .map(DictColumn::try_values_array)
            .collect::<Result<Vec<_>>>()?;
        let mut offset = 0usize;
        for (i, &len) in self.frozen_lens.iter().enumerate() {
            if doc_id < offset + len {
                let local = doc_id - offset;
                let ns_cols: Vec<ArrayRef> = if self.ns_builders.is_empty() {
                    Vec::new()
                } else {
                    self.ns_frozen[i]
                        .columns()
                        .iter()
                        .map(|c| c.slice(local, 1))
                        .collect()
                };
                return self.assemble(&ns_cols, doc_id, 1, &dict_values).map(Some);
            }
            offset += len;
        }
        // Active (in-flight) tail.
        let local = doc_id - offset;
        let ns_cols: Vec<ArrayRef> = self
            .ns_builders
            .iter()
            .map(|b| b.snapshot().map(|array| array.slice(local, 1)))
            .collect::<Result<Vec<_>>>()?;
        self.assemble(&ns_cols, doc_id, 1, &dict_values).map(Some)
    }

    /// Reset to empty after a freeze/flush.
    #[cfg(test)]
    fn reset(&mut self) -> Result<()> {
        self.ns_frozen.clear();
        self.frozen_lens.clear();
        self.frozen_rows = 0;
        self.active_rows = 0;
        self.stats.clear();
        for d in &mut self.dicts {
            d.clear();
        }
        self.capture_credit = None;
        self.captured = None;
        self.pending_capture = None;
        self.expanded_strings.fill(0);
        self.expanded_lists.fill(ListSize::default());
        if self.budget.is_some() {
            for builder in &mut self.ns_builders {
                if let PrimitiveBuilder::Managed(builder) = builder {
                    builder.reset();
                }
            }
            return Ok(());
        }
        self.ns_builders = self
            .ns_schema
            .fields()
            .iter()
            .map(|f| make_builder(f.data_type()).map(PrimitiveBuilder::Arrow))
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
            .map(|b| match b {
                PrimitiveBuilder::Arrow(builder) => {
                    builder.finish_cloned().get_array_memory_size() as u64
                }
                PrimitiveBuilder::Managed(builder) => builder.memory_bytes() as u64,
            })
            .sum();
        let dicts: u64 = self.dicts.iter().map(|d| d.memory_bytes() as u64).sum();
        frozen + active + dicts
    }
}

/// Maximum number of aggregation-shaped snapshot variants cached per
/// generation.
///
/// The shape is the query's emit plan (which columns are read, and whether
/// each dict column is emitted as Int32 keys or Utf8). A table sees a
/// handful of distinct shapes — one per dashboard query family — not an
/// unbounded set. When the cap is reached the oldest-inserted shape is
/// evicted.
const MAX_AGG_SNAPSHOT_SHAPES: usize = 8;

/// A memoized aggregation-shaped snapshot: validity-filtered batches in the
/// emit-plan shape, plus the dict-values map for Int32-emitted columns.
struct AggSnapshot {
    batches: CapturedInput,
    values_map: Directory<(String, ArrayRef)>,
    value_tags: Directory<AllocationTag>,
}
impl Drop for AggSnapshot {
    fn drop(&mut self) {
        for tag in &self.value_tags {
            tag.retire();
        }
    }
}

/// Cached snapshots tied to a specific segment generation.
///
/// The generation is incremented on every mutation (append, invalidate,
/// mark-valid, or freeze) and is the **single invalidation authority** for
/// every variant stored here. A cached variant is valid as long as the
/// generation it was built for matches the current generation; when they
/// diverge the whole entry is stale and the next caller rebuilds.
///
/// Two variants share the one generation key:
/// - `full`: the full-schema snapshot served by `snapshot_projected()`
///   (the `TableProvider::scan` path, FLA-97).
/// - `agg`: aggregation-shaped snapshots served by `aggregation_snapshot()`
///   (the `SegmentQueryExec` fan-out path, FLA-103), keyed by emit plan.
struct SnapshotCache {
    generation: u64,
    full: Option<CapturedInput>,
    /// Insertion-ordered shape → snapshot pairs; linear scan is faster than
    /// hashing at this size (≤ `MAX_AGG_SNAPSHOT_SHAPES` entries).
    agg: Directory<(Directory<AggColEmit>, Arc<AggSnapshot>)>,
    budget: Option<Budget>,
}

#[cfg(test)]
thread_local! {
    /// Refuse the next snapshot-cache baseline reservation once.
    static REFUSE_SNAPSHOT_CACHE_RESERVATION: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Refuse the next snapshot-cache baseline reservation (test-only).
#[cfg(test)]
fn refuse_next_snapshot_cache_reservation() {
    REFUSE_SNAPSHOT_CACHE_RESERVATION.with(|refuse| refuse.set(true));
}

impl SnapshotCache {
    fn new(generation: u64) -> Self {
        Self {
            generation,
            full: None,
            agg: Directory::unmanaged(0),
            budget: None,
        }
    }

    fn new_managed(generation: u64, budget: Budget) -> Result<Self> {
        #[cfg(test)]
        if REFUSE_SNAPSHOT_CACHE_RESERVATION.with(|refuse| refuse.replace(false)) {
            anyhow::bail!("injected snapshot cache reservation refusal");
        }
        let budget = budget.with_class(AllocationClass::SnapshotCache);
        let mut cache = Self::new(generation);
        cache
            .agg
            .install_growth(cache.agg.prepare_growth(&budget, MAX_AGG_SNAPSHOT_SHAPES)?);
        cache.budget = Some(budget);
        Ok(cache)
    }

    /// Insert (or replace) the snapshot for one emit-plan shape, evicting the
    /// oldest-inserted shape when at capacity.
    fn insert_agg(&mut self, key: Vec<AggColEmit>, snapshot: Arc<AggSnapshot>) -> Result<()> {
        if let Some(slot) = self
            .agg
            .as_mut_slice()
            .iter_mut()
            .find(|(k, _)| k.as_slice() == key.as_slice())
        {
            slot.1 = snapshot;
            return Ok(());
        }
        if self.agg.len() >= MAX_AGG_SNAPSHOT_SHAPES {
            self.agg.remove(0);
        }
        let mut retained_key =
            Directory::unmanaged(if self.budget.is_none() { key.len() } else { 0 });
        if let Some(budget) = &self.budget {
            retained_key.install_growth(retained_key.prepare_growth(budget, key.len())?);
        }
        for emit in key {
            retained_key.push(emit);
        }
        self.agg.push((retained_key, snapshot));
        Ok(())
    }

    /// Look up the cached snapshot for one emit-plan shape.
    fn get_agg(&self, key: &[AggColEmit]) -> Option<Arc<AggSnapshot>> {
        self.agg
            .iter()
            .find_map(|(k, v)| (k.as_slice() == key).then(|| Arc::clone(v)))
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
    query_ctx: std::sync::OnceLock<SessionContext>,
    snapshot_generation: AtomicU64,
    snapshot_cache: RwLock<Option<SnapshotCache>>,
    /// Budget for a successor created by a seal. Its managed baseline
    /// (descriptor, stats and snapshot cache) is charged on its first append
    /// through the ordinary append reservation, so a seal never reserves
    /// memory while the sealed segment still holds its data.
    deferred_budget: Mutex<Option<Budget>>,
    /// Counts from-scratch builds of aggregation-shaped snapshots (fan-out
    /// query path). Always compiled: it is one relaxed atomic increment per
    /// segment query, and integration tests use it to assert the cache path.
    agg_snapshot_build_counter: AtomicU64,
    #[cfg(test)]
    snapshot_build_counter: AtomicU64,
    /// Rows presented to full-schema snapshot casts, excluding memoized returns.
    #[cfg(test)]
    snapshot_cast_row_counter: AtomicUsize,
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
    pub fn new_managed(
        schema: SchemaRef,
        partition: i32,
        start_offset: i64,
        budget: Budget,
        upsert: bool,
    ) -> Result<Self> {
        let cache = SnapshotCache::new_managed(0, budget.clone())?;
        let buffer = SegmentBuffer::new_managed(&schema, budget)?;
        let mut segment = Self::new(schema, partition, start_offset);
        segment.buffer = RwLock::new(buffer);
        segment.snapshot_cache = RwLock::new(Some(cache));
        if upsert {
            segment.valid_doc_ids = Some(RwLock::new(Arc::new(RoaringBitmap::new())));
        }
        Ok(segment)
    }
    pub(crate) fn required_append_peak(&self, batch: &RecordBatch) -> Result<usize> {
        let buffer = self
            .buffer
            .read()
            .map_err(|e| anyhow::anyhow!("sizing buffer poisoned: {e}"))?;
        let mut bytes = 0_usize;
        let mut expanded = vec![0; buffer.dicts.len()];
        let mut lists = vec![ListSize::default(); buffer.ns_builders.len()];
        for (column, source) in buffer.sources.iter().enumerate() {
            let required = match *source {
                ColSource::Primitive(index) => {
                    let array = batch.column(column);
                    if matches!(array.data_type(), DataType::List(_)) {
                        lists[index] = ListSize::input(array.as_ref())?;
                        super::managed_list::ManagedList::empty_required(array.as_ref())?
                    } else {
                        Primitive::empty_required(array.data_type(), batch.num_rows())?
                    }
                }
                ColSource::Dict(index) => {
                    // Sized from the input as it arrives; `Utf8View` is read
                    // in place, never cast just to be measured.
                    let (expanded_bytes, required) = if batch.column(column).data_type()
                        == &DataType::Utf8View
                    {
                        let array = batch
                            .column(column)
                            .as_any()
                            .downcast_ref::<StringViewArray>()
                            .context("expected Utf8View input")?;
                        (
                            expanded_string_bytes(array.iter())?,
                            super::managed_dictionary::ManagedDictionary::empty_required(&array)?,
                        )
                    } else {
                        let array = batch
                            .column(column)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .context("expected Utf8 input")?;
                        (
                            expanded_string_bytes(array.iter())?,
                            super::managed_dictionary::ManagedDictionary::empty_required(&array)?,
                        )
                    };
                    expanded[index] = expanded_bytes;
                    required
                }
            };
            bytes = bytes
                .checked_add(required)
                .context("append peak overflow")?;
        }
        let completed = batch.num_rows() / CHUNK_ROWS;
        if completed > 0 {
            let count = completed
                .checked_next_power_of_two()
                .context("source directory overflow")?;
            let directory = std::mem::size_of::<usize>()
                + if buffer.ns_builders.is_empty() {
                    0
                } else {
                    std::mem::size_of::<PrimitiveBatch>()
                };
            bytes = bytes
                .checked_add(
                    count
                        .checked_mul(directory)
                        .context("source directory overflow")?,
                )
                .context("append peak overflow")?;
            if !buffer.ns_builders.is_empty() {
                bytes = bytes
                    .checked_add(
                        completed
                            .checked_mul(buffer.ns_builders.len())
                            .and_then(|count| primitive_column_directory_bytes(count).ok())
                            .context("source column directory overflow")?,
                    )
                    .and_then(|bytes| {
                        bytes.checked_add(
                            count.checked_mul(std::mem::size_of::<PreparedPrimitiveBatch>())?,
                        )
                    })
                    .context("append peak overflow")?;
            }
        }
        bytes
            .checked_add(buffer.expanded_capture_bytes(batch.num_rows(), &expanded, &lists)?)
            .context("append capture peak overflow")
    }
    pub fn managed_baseline_bytes(schema: &SchemaRef) -> Result<usize> {
        let fields = schema.fields().len();
        let stats = if fields == 0 {
            0
        } else {
            fields
                .checked_next_power_of_two()
                .and_then(|count| count.checked_mul(std::mem::size_of::<StatsEntry>()))
                .context("managed stats directory overflow")?
        };
        SegmentBuffer::descriptor_bytes(schema)?
            .checked_add(stats)
            .and_then(|bytes| {
                bytes.checked_add(
                    MAX_AGG_SNAPSHOT_SHAPES
                        * std::mem::size_of::<(Directory<AggColEmit>, Arc<AggSnapshot>)>(),
                )
            })
            .context("managed baseline directory overflow")
    }

    pub fn minimum_managed_input_capture(schema: &SchemaRef) -> Result<usize> {
        let columns = schema
            .fields()
            .iter()
            .map(|field| match field.data_type() {
                DataType::Utf8 => Ok(Arc::new(StringArray::from(vec![Some("")])) as ArrayRef),
                DataType::Utf8View => Ok(Arc::new(datafusion::arrow::array::StringViewArray::from(
                    vec![Some("")],
                )) as ArrayRef),
                // A zero of the column's own type (Boolean: false).
                scalar if is_scalar_column_type(scalar) => {
                    datafusion::arrow::compute::cast(&Int64Array::from(vec![Some(0)]), scalar)
                        .map_err(Into::into)
                }
                DataType::List(field) if field.data_type() == &DataType::Utf8 => {
                    let child = Arc::new(StringArray::from(Vec::<Option<&str>>::new())) as ArrayRef;
                    let array = datafusion::arrow::array::ListArray::try_new(
                        field.clone(),
                        datafusion::arrow::buffer::OffsetBuffer::new(vec![0_i32, 0].into()),
                        child,
                        None,
                    )?;
                    Ok(Arc::new(array) as ArrayRef)
                }
                other => bail!("unsupported managed input type {other}"),
            })
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(Arc::clone(schema), columns)?;
        let segment = Self::new(Arc::clone(schema), 0, 0);
        segment.required_append_peak(&batch)
    }
    pub(crate) fn ingestion_budget(&self) -> Result<Option<Budget>> {
        self.managed_budget()
    }
    fn retain_snapshot_batches(&self, batches: Vec<RecordBatch>) -> Result<CapturedInput> {
        let Some(budget) = self.managed_budget()? else {
            return Ok(CapturedInput(Arc::new(CapturedBacking {
                batches,
                tags: Vec::new(),
                _directory: None,
            })));
        };
        let budget = budget.with_class(AllocationClass::SnapshotCache);
        let directory_bytes = batches.iter().try_fold(
            batches
                .len()
                .checked_mul(std::mem::size_of::<RecordBatch>())
                .context("snapshot directory overflow")?,
            |bytes, batch| {
                bytes
                    .checked_add(
                        batch
                            .num_columns()
                            .checked_mul(std::mem::size_of::<ArrayRef>())
                            .context("snapshot column directory overflow")?,
                    )
                    .context("snapshot directory overflow")
            },
        )?;
        let tag_count = batches.iter().try_fold(0_usize, |count, batch| {
            batch.columns().iter().try_fold(count, |count, array| {
                count
                    .checked_add(array_tag_count(array.as_ref())?)
                    .context("snapshot owner directory overflow")
            })
        })?;
        let directory_bytes = directory_bytes
            .checked_add(
                tag_count
                    .checked_mul(std::mem::size_of::<AllocationTag>())
                    .context("snapshot owner directory overflow")?,
            )
            .context("snapshot directory overflow")?;
        let directory = budget.try_reserve(directory_bytes)?;
        let mut tags = Vec::new();
        tags.try_reserve_exact(tag_count)?;
        let mut copied = Vec::new();
        copied.try_reserve_exact(batches.len())?;
        for batch in batches {
            copied.push(copy_batch_tagged(&budget, &batch, &mut |tag| {
                tags.push(tag);
            })?);
        }
        Ok(CapturedInput(Arc::new(CapturedBacking {
            batches: copied,
            tags,
            _directory: Some(directory),
        })))
    }
    fn managed_budget(&self) -> Result<Option<Budget>> {
        // Hold the deferred slot across the buffer read: a concurrent first
        // append either materializes fully before this read (the buffer is
        // managed) or waits until after it (the slot still holds the budget).
        let deferred = self
            .deferred_budget
            .lock()
            .map_err(|error| anyhow::anyhow!("deferred budget lock poisoned: {error}"))?;
        let buffer_budget = self
            .buffer
            .read()
            .map_err(|e| anyhow::anyhow!("mutable buffer poisoned: {e}"))?
            .budget
            .clone();
        Ok(buffer_budget.or_else(|| deferred.clone()))
    }
    pub(crate) fn rollback_append(&self, start: u32, previous_offset: i64) -> Result<()> {
        let rows = usize::try_from(start)?;
        let mut buffer = self
            .buffer
            .write()
            .map_err(|e| anyhow::anyhow!("rollback buffer poisoned: {e}"))?;
        anyhow::ensure!(rows <= buffer.total_rows(), "rollback row beyond source");
        if buffer.budget.is_none() {
            if let Some(bitmap) = self.valid_doc_ids.as_ref() {
                Arc::make_mut(
                    &mut *bitmap
                        .write()
                        .map_err(|e| anyhow::anyhow!("rollback bitmap poisoned: {e}"))?,
                )
                .remove_range(start..);
            } else {
                bail!("append-only rollback requires managed source");
            }
        } else {
            let mut kept = 0;
            let mut chunks = 0;
            for &len in &buffer.frozen_lens {
                if kept + len > rows {
                    break;
                }
                kept += len;
                chunks += 1;
            }
            if kept < rows && chunks < buffer.frozen_lens.len() {
                let remaining = rows - kept;
                buffer.frozen_lens.truncate(chunks + 1);
                *buffer
                    .frozen_lens
                    .last_mut()
                    .context("rollback chunk missing")? = remaining;
                if !buffer.ns_builders.is_empty() {
                    buffer.ns_frozen.truncate(chunks + 1);
                    let batch = buffer
                        .ns_frozen
                        .last_mut()
                        .context("rollback primitive chunk missing")?;
                    batch.batch = batch.slice(0, remaining);
                }
                buffer.frozen_rows = rows;
                buffer.active_rows = 0;
                for builder in &mut buffer.ns_builders {
                    if let PrimitiveBuilder::Managed(builder) = builder {
                        builder.reset();
                    }
                }
            } else {
                buffer.frozen_lens.truncate(chunks);
                buffer.ns_frozen.truncate(chunks);
                buffer.frozen_rows = kept;
                buffer.active_rows = rows - kept;
                for builder in &mut buffer.ns_builders {
                    if let PrimitiveBuilder::Managed(builder) = builder {
                        builder.truncate(rows - kept);
                    }
                }
            }
            for dictionary in &mut buffer.dicts {
                dictionary.truncate_managed(rows);
            }
            buffer.captured = None;
            buffer.pending_capture = None;
        }
        drop(buffer);
        if let Some(bitmap) = self.valid_doc_ids.as_ref() {
            Arc::make_mut(
                &mut *bitmap
                    .write()
                    .map_err(|e| anyhow::anyhow!("rollback bitmap poisoned: {e}"))?,
            )
            .remove_range(start..);
        }
        self.num_rows.store(rows, Ordering::Relaxed);
        self.latest_offset.store(previous_offset, Ordering::Relaxed);
        self.snapshot_generation.fetch_add(1, Ordering::Release);
        Ok(())
    }
    /// A query-owned aggregation segment for one snapshot's rows: at most
    /// `rows` doc ids, filtered by the captured `validity` generation.
    pub(crate) fn published_snapshot_at(
        &self,
        request: &AggregationRequest,
        rows: usize,
        validity: Option<&Arc<RoaringBitmap>>,
    ) -> Result<Arc<dyn Segment>> {
        let snapshot = self.aggregation_snapshot_at(request, rows, validity)?;
        let valid_rows =
            validity.map_or(Ok(rows), |bitmap| {
                usize::try_from(bitmap.range_cardinality(
                    0..u32::try_from(rows).context("visible row count overflow")?,
                ))
                .context("validity row count overflow")
            })?;
        // Stats and dictionary pruning use the live buffer, which is a superset
        // of this view's rows; proving no live row matches proves none of the
        // captured rows matches either.
        let pruned = valid_rows == 0 || self.can_prune(request);
        Ok(Arc::new(PublishedMutableSnapshot {
            executor: Self::new(Arc::clone(&self.schema), self.partition, self.start_offset),
            snapshot,
            rows: Some(valid_rows),
            pruned,
        }))
    }

    /// Adapt the already admitted hot capture to the existing local segment input.
    /// Projection shares Arrow buffers and never reads the live mutable storage.
    pub(crate) fn admitted_snapshot(
        schema: SchemaRef,
        batches: &[RecordBatch],
        request: &AggregationRequest,
    ) -> Result<Arc<dyn Segment>> {
        let projection = crate::parquet_segment::needed_columns(request)
            .iter()
            .map(|name| schema.index_of(name))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let rows = batches.iter().map(RecordBatch::num_rows).sum();
        let projected = batches
            .iter()
            .map(|batch| batch.project(&projection))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(Arc::new(PublishedMutableSnapshot {
            executor: Self::new(schema, 0, 0),
            snapshot: (projected, HashMap::new()),
            rows: Some(rows),
            pruned: rows == 0,
        }))
    }

    /// Create a new, empty mutable segment for the given partition (append-only).
    pub fn new(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        let buffer = SegmentBuffer::new(&schema).expect("failed to create segment buffer");
        Self {
            schema,
            partition,
            start_offset,
            created_at: std::sync::Mutex::new(Instant::now()),
            buffer: RwLock::new(buffer),
            num_rows: AtomicUsize::new(0),
            estimated_bytes: AtomicU64::new(0),
            latest_offset: AtomicI64::new(start_offset),
            valid_doc_ids: None,
            query_ctx: std::sync::OnceLock::new(),
            snapshot_generation: AtomicU64::new(0),
            snapshot_cache: RwLock::new(None),
            deferred_budget: Mutex::new(None),
            agg_snapshot_build_counter: AtomicU64::new(0),
            #[cfg(test)]
            snapshot_build_counter: AtomicU64::new(0),
            #[cfg(test)]
            snapshot_cast_row_counter: AtomicUsize::new(0),
        }
    }

    /// Create a new, empty mutable segment with upsert support (validity bitmap enabled).
    pub fn new_with_upsert(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        let buffer = SegmentBuffer::new(&schema).expect("failed to create segment buffer");
        Self {
            schema,
            partition,
            start_offset,
            created_at: std::sync::Mutex::new(Instant::now()),
            buffer: RwLock::new(buffer),
            num_rows: AtomicUsize::new(0),
            estimated_bytes: AtomicU64::new(0),
            latest_offset: AtomicI64::new(start_offset),
            valid_doc_ids: Some(RwLock::new(Arc::new(RoaringBitmap::new()))),
            query_ctx: std::sync::OnceLock::new(),
            snapshot_generation: AtomicU64::new(0),
            snapshot_cache: RwLock::new(None),
            deferred_budget: Mutex::new(None),
            agg_snapshot_build_counter: AtomicU64::new(0),
            #[cfg(test)]
            snapshot_build_counter: AtomicU64::new(0),
            #[cfg(test)]
            snapshot_cast_row_counter: AtomicUsize::new(0),
        }
    }

    /// Whether this segment has upsert support enabled (validity bitmap present).
    pub const fn is_upsert(&self) -> bool {
        self.valid_doc_ids.is_some()
    }

    /// A fresh, empty segment for the same partition.
    ///
    /// A seal switches the live partition source to this segment and publishes a
    /// snapshot without the old one; readers holding an older snapshot keep the
    /// old segment's `Arc` (and its rows) alive until they drop it. Managed
    /// segments share their budget class with the successor.
    pub(crate) fn next_empty_successor(&self) -> Result<Arc<Self>> {
        self.empty_successor(
            self.latest_offset()
                .checked_add(1)
                .context("segment start offset overflow")?,
        )
    }

    /// A fresh, empty segment for the same partition at `start_offset`.
    ///
    /// A managed successor is created with its deferred budget: its baseline is
    /// charged on the first append, not here, so a seal at a full budget still
    /// retires the sealed rows.
    ///
    /// # Errors
    /// A segment lock is poisoned.
    pub(crate) fn empty_successor(&self, start_offset: i64) -> Result<Arc<Self>> {
        let successor = match self.managed_budget()? {
            Some(budget) => Self::new_deferred_managed(
                Arc::clone(&self.schema),
                self.partition,
                start_offset,
                budget,
                self.is_upsert(),
            )?,
            None if self.is_upsert() => {
                Self::new_with_upsert(Arc::clone(&self.schema), self.partition, start_offset)
            }
            None => Self::new(Arc::clone(&self.schema), self.partition, start_offset),
        };
        Ok(Arc::new(successor))
    }

    fn new_deferred_managed(
        schema: SchemaRef,
        partition: i32,
        start_offset: i64,
        budget: Budget,
        upsert: bool,
    ) -> Result<Self> {
        let mut segment = if upsert {
            Self::new_with_upsert(schema, partition, start_offset)
        } else {
            Self::new(schema, partition, start_offset)
        };
        *segment
            .deferred_budget
            .get_mut()
            .map_err(|error| anyhow::anyhow!("deferred budget lock poisoned: {error}"))? =
            Some(budget);
        Ok(segment)
    }

    /// Charge a seal successor's managed baseline on its first append.
    ///
    /// The reservation is the normal append reservation. A refusal is ordinary
    /// append backpressure: the prepared append is dropped unchanged and the
    /// budget stays with the successor for the retry. The deferred-budget lock
    /// serializes concurrent preparations, which run before the table writer
    /// lock.
    fn materialize_deferred_managed(&self) -> Result<()> {
        let mut deferred = self
            .deferred_budget
            .lock()
            .map_err(|error| anyhow::anyhow!("deferred budget lock poisoned: {error}"))?;
        let Some(budget) = deferred.as_ref() else {
            return Ok(());
        };
        anyhow::ensure!(
            self.num_rows.load(Ordering::Relaxed) == 0,
            "deferred managed successor received rows before its baseline"
        );
        // Reserve both parts into locals before installing either: if the
        // cache reservation is refused, dropping the local buffer returns its
        // reservation and the retry starts from the same one-baseline state.
        let buffer = SegmentBuffer::new_managed(&self.schema, budget.clone())?;
        let cache = SnapshotCache::new_managed(0, budget.clone())?;
        *self
            .buffer
            .write()
            .map_err(|error| anyhow::anyhow!("mutable buffer lock poisoned: {error}"))? = buffer;
        *self
            .snapshot_cache
            .write()
            .map_err(|error| anyhow::anyhow!("snapshot cache lock poisoned: {error}"))? =
            Some(cache);
        *deferred = None;
        drop(deferred);
        Ok(())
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
        self.materialize_deferred_managed()?;
        anyhow::ensure!(
            batch.schema().fields() == self.schema.fields(),
            "append schema mismatch"
        );
        let batch = normalize_string_views(batch)?;
        let buffer = self
            .buffer
            .read()
            .map_err(|e| anyhow::anyhow!("prepare lock poisoned: {e}"))?;
        let managed = buffer
            .budget
            .as_ref()
            .map(|_| buffer.prepare_managed_append(&batch))
            .transpose()?;
        drop(buffer);
        Ok(PreparedAppend {
            batch,
            offset,
            managed,
        })
    }
    pub(crate) fn append_prepared(&self, prepared: PreparedAppend) -> Result<u32> {
        let PreparedAppend {
            batch,
            offset,
            managed,
        } = prepared;
        let row_count = batch.num_rows();

        // Estimate byte size of the batch from Arrow column memory sizes.
        let batch_bytes: u64 = batch
            .columns()
            .iter()
            .map(|col| col.get_array_memory_size() as u64)
            .sum();

        // Lock ordering: buffer before valid_doc_ids.
        let start_row = {
            let mut guard = self
                .buffer
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on append: {e}"))?;
            let start = u32::try_from(self.num_rows.load(Ordering::Relaxed))
                .context("row index overflow")?;

            if let Some(prepared) = managed {
                guard.append_managed(&batch, prepared)?;
            } else {
                guard.append_batch(&batch)?;
            }
            self.num_rows.fetch_add(row_count, Ordering::Relaxed);
            self.estimated_bytes
                .fetch_add(batch_bytes, Ordering::Relaxed);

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
    /// Snapshot results are memoized by generation counter: as long as no
    /// mutation (append, invalidate, mark-valid, freeze) has occurred since
    /// the last build, repeat callers get an `Arc`-clone of the cached
    /// full-schema batches and pay only for the zero-copy column projection.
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

        // Fast path: check cache without touching the buffer.
        if at_live_edge {
            let cache = self
                .snapshot_cache
                .read()
                .map_err(|e| anyhow::anyhow!("snapshot cache lock poisoned on read: {e}"))?;
            if let Some(ref cached) = *cache
                && cached.generation == gen_before
                && let Some(batches) = cached.full.clone()
            {
                drop(cache);
                return Self::project_from_full_schema(&batches, projection, &self.schema);
            }
        }

        // Cache miss: build the snapshot from the captured validity.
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
                    guard.raw_live_batches(bounded.as_ref())?
                }
                // An append-only segment has no bitmap: take the first `rows`
                // doc ids, truncating before any filtering.
                None => Self::truncate_batches(guard.raw_batches()?, rows),
            }
        };
        let full_batches = self.cast_full_schema(filtered_batches)?;

        if at_live_edge {
            let arc_batches = self.retain_snapshot_batches(full_batches)?;
            // Store with the generation read BEFORE the build — a concurrent
            // mutation during build makes this entry immediately stale, and the
            // next caller will correctly miss and rebuild.
            self.with_cache_entry(gen_before, |entry| {
                entry.full = Some(arc_batches.clone());
                Ok(())
            })?;
            return Self::project_from_full_schema(&arc_batches, projection, &self.schema);
        }
        Self::project_from_full_schema(&full_batches, projection, &self.schema)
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

    /// Build full-schema snapshot batches (all columns cast to table types).
    fn cast_full_schema(&self, batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
        batches
            .into_iter()
            .map(|batch| {
                #[cfg(test)]
                self.snapshot_cast_row_counter
                    .fetch_add(batch.num_rows(), Ordering::Relaxed);
                cast_to_table_schema(&batch, &self.schema)
            })
            .collect()
    }

    /// Run `store` against the cache entry for `gen_before`, creating or
    /// replacing the entry as needed.
    ///
    /// - Same generation: merge into the existing entry (full-schema and
    ///   aggregation-shaped variants coexist under one generation key).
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
            entry.full = None;
            entry.agg.clear();
            entry.generation = gen_before;
        }
        if entry.generation == gen_before {
            store(entry)?;
        }
        drop(cache);
        Ok(())
    }

    /// Project columns from a pre-built full-schema snapshot. Arrow projection
    /// is zero-copy (Arc-clones the selected column arrays).
    fn project_from_full_schema(
        batches: &[RecordBatch],
        projection: Option<&[usize]>,
        schema: &SchemaRef,
    ) -> Result<Vec<RecordBatch>> {
        if let Some(indices) = projection {
            let projected_schema = Arc::new(
                schema
                    .project(indices)
                    .context("failed to project schema")?,
            );
            batches
                .iter()
                .map(|batch| {
                    let columns: Vec<ArrayRef> = indices
                        .iter()
                        .map(|&i| Arc::clone(batch.column(i)))
                        .collect();
                    RecordBatch::try_new(Arc::clone(&projected_schema), columns)
                        .context("failed to project batch")
                })
                .collect()
        } else {
            Ok(batches.to_vec())
        }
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
        {
            let mut buffer = self
                .buffer
                .write()
                .map_err(|e| anyhow::anyhow!("capture lock poisoned: {e}"))?;
            if buffer.budget.is_some() {
                let bitmap = self
                    .valid_doc_ids
                    .as_ref()
                    .map(|bitmap| {
                        bitmap
                            .read()
                            .map_err(|e| anyhow::anyhow!("capture bitmap poisoned: {e}"))
                    })
                    .transpose()?;
                let offset = self.latest_offset.load(Ordering::Relaxed);
                let captured =
                    buffer.managed_capture(&self.schema, bitmap.as_ref().map(|guard| &***guard))?;
                drop(bitmap);
                drop(buffer);
                return Ok((captured, offset));
            }
        }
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
            let batches = guard.raw_batches()?;
            drop(guard);
            (batches, offset, bitmap)
        };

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

        Ok((
            CapturedInput(Arc::new(CapturedBacking {
                batches: cast_batches,
                tags: Vec::new(),
                _directory: None,
            })),
            offset,
        ))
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
            entry.full = None;
            entry.agg.clear();
        }
        drop(cache);
        self.snapshot_generation.fetch_add(1, Ordering::Release);

        Ok(())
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

    /// Number of times an aggregation-shaped snapshot (fan-out query path)
    /// was rebuilt from scratch. A cache hit leaves this counter unchanged.
    ///
    /// Observability instrumentation; tests use it to assert that repeat
    /// queries reuse the memoized snapshot instead of re-casting columns.
    pub fn agg_snapshot_build_count(&self) -> u64 {
        self.agg_snapshot_build_counter.load(Ordering::Relaxed)
    }
}

// ─── Segment trait implementation ──────────────────────────────────────

#[async_trait::async_trait]
impl Segment for MutableSegment {
    async fn query_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.query_async_with_context(request, None, None).await
    }

    async fn query_async_with_execution(
        &self,
        request: &AggregationRequest,
        execution: &crate::query_exec::ScanExecutionContext,
    ) -> Result<RecordBatch> {
        self.query_async_with_context(request, Some(execution), None)
            .await
    }

    async fn prepare_scan_provider(
        self: Arc<Self>,
        request: &AggregationRequest,
    ) -> Result<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        let request = request.clone();
        let provider =
            tokio::task::spawn_blocking(move || self.admitted_aggregation_provider(&request))
                .await??;
        Ok(Some(provider))
    }

    async fn query_owned_with_execution(
        self: Arc<Self>,
        request: AggregationRequest,
        execution: crate::query_exec::ScanExecutionContext,
    ) -> Result<RecordBatch> {
        let segment = Arc::clone(&self);
        let snapshot_request = request.clone();
        let snapshot =
            tokio::task::spawn_blocking(move || segment.aggregation_snapshot(&snapshot_request))
                .await??;
        self.query_async_with_context(&request, Some(&execution), Some(snapshot))
            .await
    }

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
    fn build_filter(
        &self,
        request: &AggregationRequest,
    ) -> Option<Box<dyn crate::index_filter::IndexFilter>> {
        use crate::index_filter::{AndFilter, InvertedIndexFilter, ValidDocIdsFilter};

        // 1. Stats pruning first — mirrors ParquetSegment::build_filter. An
        //    empty buffer (the post-flush state of a live table) trivially
        //    matches nothing, and per-column min/max tracked on append can
        //    prove no rows match equality/range predicates. Without this, a
        //    live table's registered mutable segment survives every range
        //    query and the PRUNED fast path is unreachable (FLA-91).
        {
            let buffer = match self.buffer.read() {
                Ok(guard) => guard,
                Err(e) => {
                    tracing::error!("buffer lock poisoned in MutableSegment::build_filter: {e}");
                    return None;
                }
            };
            if buffer.is_empty() || buffer.stats.proves_no_match(request) {
                return Some(Box::new(InvertedIndexFilter::new(RoaringBitmap::new())));
            }
        }

        // 2. Dictionary bitmap filtering — only for pure equality
        //    predicates; ranges and exclusions fall through to the scan.
        if request.predicates.is_empty() {
            return None;
        }
        if !request.range_predicates.is_empty()
            || !request.in_predicates.is_empty()
            || !request.exclusion_predicates.is_empty()
        {
            return None;
        }

        let buffer = match self.buffer.read() {
            Ok(guard) => guard,
            Err(e) => {
                tracing::error!("buffer lock poisoned in MutableSegment::build_filter: {e}");
                return None;
            }
        };

        // Build a bitmap of rows matching ALL equality predicates by scanning
        // dict-encoded forward indexes. Each predicate's matching rows are
        // intersected to produce the final bitmap.
        let mut result_bitmap: Option<RoaringBitmap> = None;

        for pred in &request.predicates {
            // Find the column index in the internal schema.
            let col_idx = buffer.output_schema.index_of(&pred.column).ok()?;

            // Only dict-encoded (string) columns can be filtered via dict IDs.
            let dict_idx = match buffer.sources[col_idx] {
                ColSource::Dict(d) => d,
                ColSource::Primitive(_) => return None,
            };

            // Look up the predicate value's dict ID.
            let dict_id = buffer.dicts[dict_idx].lookup_id(&pred.value).unwrap_or(-1);

            let pred_bitmap = if dict_id < 0 {
                // Value not in dictionary — zero rows match this predicate.
                RoaringBitmap::new()
            } else {
                // Scan the forward index for rows with this dict ID.
                buffer.dicts[dict_idx].matching_row_ids(dict_id)
            };

            // Intersect with running result.
            result_bitmap = Some(match result_bitmap {
                None => pred_bitmap,
                Some(existing) => existing & pred_bitmap,
            });
        }

        let match_bitmap = result_bitmap?;
        let inverted_filter: Box<dyn crate::index_filter::IndexFilter> =
            Box::new(InvertedIndexFilter::new(match_bitmap));

        // If upsert, intersect with validity bitmap.
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            match bitmap_lock.read() {
                Ok(valid) => {
                    let valid_filter: Box<dyn crate::index_filter::IndexFilter> =
                        Box::new(ValidDocIdsFilter::new((*valid).as_ref().clone()));
                    Some(Box::new(AndFilter::new(vec![
                        inverted_filter,
                        valid_filter,
                    ])))
                }
                Err(e) => {
                    tracing::error!(
                        "valid_doc_ids lock poisoned in MutableSegment::build_filter: {e}"
                    );
                    None
                }
            }
        } else {
            Some(inverted_filter)
        }
    }

    fn can_prune(&self, request: &AggregationRequest) -> bool {
        // 1. Lock the buffer; if poisoned, don't prune (safe default).
        let Ok(buffer) = self.buffer.read() else {
            return false;
        };

        // 2. Empty buffer or stats prove no match → prune.
        if buffer.is_empty() || buffer.stats.proves_no_match(request) {
            return true;
        }

        // 3. Dictionary bitmap filtering — only for pure equality
        //    predicates; ranges and exclusions fall through (can't prune).
        if request.predicates.is_empty()
            || !request.range_predicates.is_empty()
            || !request.in_predicates.is_empty()
            || !request.exclusion_predicates.is_empty()
        {
            return false;
        }

        // Check each equality predicate against the dictionary. If ANY
        // predicate value is absent from the dictionary, zero rows match.
        // If all values are present, intersect matching row bitmaps.
        // Does NOT intersect with the validity bitmap — intentionally
        // less precise but avoids O(dead-rows) cost.
        let mut result_bitmap: Option<RoaringBitmap> = None;

        for pred in &request.predicates {
            let Some(col_idx) = buffer.output_schema.index_of(&pred.column).ok() else {
                return false;
            };

            let dict_idx = match buffer.sources[col_idx] {
                ColSource::Dict(d) => d,
                ColSource::Primitive(_) => return false,
            };

            let dict_id = buffer.dicts[dict_idx].lookup_id(&pred.value).unwrap_or(-1);

            let pred_bitmap = if dict_id < 0 {
                // Value not in dictionary. Because predicates are
                // AND-conjuncted, one absent value makes the entire
                // conjunction empty — no row can satisfy all predicates.
                // We can prune immediately without checking the
                // remaining predicates.
                return true;
            } else {
                buffer.dicts[dict_idx].matching_row_ids(dict_id)
            };

            result_bitmap = Some(match result_bitmap {
                None => pred_bitmap,
                Some(existing) => existing & pred_bitmap,
            });
        }

        result_bitmap.is_some_and(|bm| bm.is_empty())
    }

    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        tracing::debug!(rows = self.num_rows(), "memory scan");
        let handle = tokio::runtime::Handle::try_current()
            .context("MutableSegment::query requires an active tokio runtime")?;
        tokio::task::block_in_place(|| handle.block_on(self.query_async(request)))
    }
}

/// Classifies columns by their required emit encoding for aggregation snapshots.
///
/// Built once from the request, then used to construct the emit plan from the
/// buffer's column sources. Factored out of `aggregation_snapshot` to keep that
/// function under the clippy line-count limit.
type MutableAggregationSnapshot = (Vec<RecordBatch>, HashMap<String, ArrayRef>);

struct EmitClassifier<'a> {
    /// Columns that must stay Utf8 (range/exclusion predicate columns).
    keep_utf8: HashSet<&'a str>,
    /// Columns eligible for Int32 dict-ID encoding (group-by + equality predicates).
    int32_candidates: HashSet<&'a str>,
    /// HLL metric columns: emitted as `DictionaryArray<Int32, Utf8>`.
    hll_metric_cols: HashSet<&'a str>,
}

impl<'a> EmitClassifier<'a> {
    fn from_request(request: &'a AggregationRequest) -> Self {
        let mut keep_utf8 = HashSet::new();
        for p in &request.range_predicates {
            keep_utf8.insert(p.column.as_str());
        }
        for p in &request.in_predicates {
            keep_utf8.insert(p.column.as_str());
        }
        for p in &request.exclusion_predicates {
            keep_utf8.insert(p.column.as_str());
        }
        let mut int32_candidates: HashSet<&str> =
            request.group_by.iter().map(String::as_str).collect();
        for p in &request.predicates {
            int32_candidates.insert(p.column.as_str());
        }
        let hll_metric_cols: HashSet<&str> = request
            .aggregates
            .iter()
            .filter(|a| a.function == AggFunction::DistinctCountHll)
            .map(|a| a.column.as_str())
            .collect();
        Self {
            keep_utf8,
            int32_candidates,
            hll_metric_cols,
        }
    }

    fn build_emit_plan(
        &self,
        guard: &SegmentBuffer,
        needed: &[String],
    ) -> (Vec<AggColEmit>, SchemaRef) {
        let buf_schema = &guard.output_schema;
        let mut emit_plan: Vec<AggColEmit> = Vec::with_capacity(needed.len());
        let mut out_fields: Vec<Field> = Vec::with_capacity(needed.len());
        for name in needed {
            let Ok(buf_idx) = buf_schema.index_of(name) else {
                continue;
            };
            let field = buf_schema.field(buf_idx);
            match guard.sources[buf_idx] {
                ColSource::Dict(d) => {
                    let as_int32 = self.int32_candidates.contains(name.as_str())
                        && !self.keep_utf8.contains(name.as_str());
                    if as_int32 {
                        out_fields.push(Field::new(name, DataType::Int32, field.is_nullable()));
                        emit_plan.push(AggColEmit::DictAsInt32(d));
                    } else if self.hll_metric_cols.contains(name.as_str())
                        && !self.keep_utf8.contains(name.as_str())
                    {
                        out_fields.push(Field::new(
                            name,
                            DataType::Dictionary(
                                Box::new(DataType::Int32),
                                Box::new(DataType::Utf8),
                            ),
                            field.is_nullable(),
                        ));
                        emit_plan.push(AggColEmit::DictEncodedUtf8(d));
                    } else {
                        out_fields.push(Field::new(name, DataType::Utf8, field.is_nullable()));
                        emit_plan.push(AggColEmit::DictAsUtf8(d));
                    }
                }
                ColSource::Primitive(ns_idx) => {
                    out_fields.push(Field::new(
                        name,
                        field.data_type().clone(),
                        field.is_nullable(),
                    ));
                    emit_plan.push(AggColEmit::Primitive(ns_idx));
                }
            }
        }
        (emit_plan, Arc::new(Schema::new(out_fields)))
    }
}

impl MutableSegment {
    /// Aggregation-tailored snapshot: dictionary-encoded **group-by** columns
    /// that are NOT referenced by any predicate are emitted as their raw `Int32`
    /// dict keys, so `DataFusion` groups on integers instead of materialized
    /// strings (no dict→Utf8 cast, no string hashing). Every other column is
    /// emitted in the table schema (dict columns cast to Utf8). Returns the
    /// batches plus, per Int32-emitted group-by column, the segment dictionary
    /// values used to map IDs back to strings on output.
    ///
    /// IDs are consistent across batches because the segment uses one
    /// dictionary per column (the forward-index model).
    ///
    /// Results are memoized per emit-plan shape, keyed by the same
    /// `snapshot_generation` counter as `snapshot_projected()` — one
    /// invalidation authority for every cached variant. Repeat queries with
    /// the same shape (the steady state for dashboard aggregations fanned out
    /// via `SegmentQueryExec`) get Arc-cheap clones of the cached batches
    /// instead of re-running the dict→Utf8 casts and bitmap filtering.
    /// Freeze only needed columns using the existing generation-keyed aggregation
    /// snapshot cache, restoring physical dictionary IDs to their table types.
    fn admitted_aggregation_provider(
        &self,
        request: &AggregationRequest,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        self.aggregation_provider_from_snapshot(request, self.aggregation_snapshot(request)?)
    }
    fn aggregation_provider_from_snapshot(
        &self,
        request: &AggregationRequest,
        snapshot: MutableAggregationSnapshot,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        let needed = crate::parquet_segment::needed_columns(request);
        let projection = needed
            .iter()
            .map(|name| self.schema.index_of(name))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let schema = Arc::new(self.schema.project(&projection)?);
        let (batches, values_map) = snapshot;
        let batches = batches
            .into_iter()
            .map(|batch| {
                let columns = batch
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(index, column)| {
                        let name = &needed[index];
                        if let Some(values) = values_map.get(name)
                            && let Some(ids) = column.as_any().downcast_ref::<Int32Array>()
                        {
                            let decoded =
                                datafusion::arrow::compute::take(values.as_ref(), ids, None)?;
                            return datafusion::arrow::compute::cast(
                                decoded.as_ref(),
                                schema.field(index).data_type(),
                            );
                        }
                        datafusion::arrow::compute::cast(
                            column.as_ref(),
                            schema.field(index).data_type(),
                        )
                    })
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let options = datafusion::arrow::array::RecordBatchOptions::new()
                    .with_row_count(Some(batch.num_rows()));
                RecordBatch::try_new_with_options(Arc::clone(&schema), columns, &options)
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(Arc::new(MemTable::try_new(schema, vec![batches])?))
    }

    fn aggregation_snapshot(
        &self,
        request: &AggregationRequest,
    ) -> Result<MutableAggregationSnapshot> {
        let rows = self.num_rows();
        let validity = self.validity_snapshot()?;
        self.aggregation_snapshot_at(request, rows, validity.as_ref())
    }

    /// Aggregation-shaped snapshot restricted to one table snapshot's rows.
    ///
    /// `rows` bounds the doc ids this view may read and `validity` is the
    /// validity `Arc` captured with the snapshot. Only a view at the live edge
    /// (current row count and current bitmap) may use or fill the generation
    /// cache; a stale view is built from the captured buffers and bitmap alone.
    pub(crate) fn aggregation_snapshot_at(
        &self,
        request: &AggregationRequest,
        rows: usize,
        validity: Option<&Arc<RoaringBitmap>>,
    ) -> Result<(Vec<RecordBatch>, HashMap<String, ArrayRef>)> {
        let gen_before = self.snapshot_generation.load(Ordering::Acquire);
        let current_validity = self.validity_snapshot()?;
        let is_current = match (validity, current_validity.as_ref()) {
            (None, None) => true,
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            _ => false,
        };
        let at_live_edge = is_current && rows == self.num_rows.load(Ordering::Acquire);

        // Classify columns by their required encoding.
        let classify = EmitClassifier::from_request(request);
        let needed = crate::parquet_segment::needed_columns(request);

        // Build the emit plan and output schema.
        let (emit_plan, out_schema) = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on snapshot: {e}"))?;
            classify.build_emit_plan(&guard, &needed)
        };

        // Fast path: a snapshot with this exact shape, built at this exact
        // generation, is served from the cache without touching the buffer.
        if at_live_edge {
            let cache = self
                .snapshot_cache
                .read()
                .map_err(|e| anyhow::anyhow!("snapshot cache lock poisoned on read: {e}"))?;
            if let Some(ref cached) = *cache
                && cached.generation == gen_before
                && let Some(snapshot) = cached.get_agg(&emit_plan)
            {
                drop(cache);
                return Ok((
                    snapshot.batches.to_vec(),
                    snapshot.values_map.iter().cloned().collect(),
                ));
            }
        }

        // Cache miss: build the aggregation-shaped batches.
        self.agg_snapshot_build_counter
            .fetch_add(1, Ordering::Relaxed);

        let (batches, values_map) = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on snapshot: {e}"))?;
            guard.aggregation_batches(&emit_plan, &out_schema)?
        };
        let batches = Self::truncate_batches(batches, rows);

        // Apply the captured validity; never a later generation's bitmap.
        let filtered = if let Some(validity) = validity {
            filter_batches_by_bitmap(&batches, validity)?
        } else {
            batches
        };

        if !at_live_edge {
            return Ok((filtered, values_map));
        }

        let batches = self.retain_snapshot_batches(filtered)?;
        let mut retained_values = Directory::unmanaged(values_map.len());
        let mut value_tags = Directory::default();
        if let Some(budget) = self.managed_budget()? {
            let budget = budget.with_class(AllocationClass::SnapshotCache);
            retained_values = Directory::default();
            let growth = retained_values.prepare_growth(&budget, values_map.len())?;
            retained_values.install_growth(growth);
            let count = values_map.values().try_fold(0_usize, |count, array| {
                count
                    .checked_add(array_tag_count(array.as_ref())?)
                    .context("aggregation owner directory overflow")
            })?;
            value_tags.install_growth(value_tags.prepare_growth(&budget, count)?);
            for (name, array) in values_map {
                retained_values.push((
                    name,
                    copy_array_tagged(&budget, array.as_ref(), &mut |tag| value_tags.push(tag))?,
                ));
            }
        } else {
            for value in values_map {
                retained_values.push(value);
            }
        }
        let snapshot = Arc::new(AggSnapshot {
            batches,
            values_map: retained_values,
            value_tags,
        });

        // Store under gen_before — a concurrent mutation during the build
        // makes this entry immediately stale (see `with_cache_entry`).
        self.with_cache_entry(gen_before, |entry| {
            entry.insert_agg(emit_plan, Arc::clone(&snapshot))
        })?;

        Ok((
            snapshot.batches.to_vec(),
            snapshot.values_map.iter().cloned().collect(),
        ))
    }

    /// Map `Int32` dict-ID group columns in an aggregation result back to their
    /// string values, restoring the table-schema (Utf8) group-by columns.
    fn map_group_ids_to_strings(
        &self,
        base: RecordBatch,
        request: &AggregationRequest,
        values_map: &HashMap<String, ArrayRef>,
    ) -> Result<RecordBatch> {
        if values_map.is_empty() {
            return Ok(base);
        }
        let mut fields: Vec<Arc<Field>> = base.schema().fields().to_vec();
        let mut cols: Vec<ArrayRef> = base.columns().to_vec();
        for (i, gb) in request.group_by.iter().enumerate() {
            let Some(values) = values_map.get(gb) else {
                continue;
            };
            // Already Utf8 (e.g. an empty result built from the table schema) —
            // nothing to map.
            let Some(ids) = cols[i].as_any().downcast_ref::<Int32Array>() else {
                continue;
            };
            let vals = values
                .as_any()
                .downcast_ref::<StringArray>()
                .context("expected Utf8 dictionary values")?;
            let mut builder = StringBuilder::with_capacity(ids.len(), ids.len() * 8);
            for row in 0..ids.len() {
                if ids.is_null(row) {
                    builder.append_null();
                } else {
                    builder.append_value(vals.value(usize::try_from(ids.value(row))?));
                }
            }
            let src = self.schema.field_with_name(gb)?;
            fields[i] = Arc::new(src.clone());
            cols[i] = Arc::new(builder.finish());
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
            .context("failed to map dict IDs back to strings")
    }

    async fn query_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.query_async_with_context(request, None, None).await
    }

    /// Async implementation of the in-memory aggregation query.
    #[allow(clippy::too_many_lines)]
    async fn query_async_with_context(
        &self,
        request: &AggregationRequest,
        execution: Option<&crate::query_exec::ScanExecutionContext>,
        prepared: Option<MutableAggregationSnapshot>,
    ) -> Result<RecordBatch> {
        let t_total = Instant::now();

        let has_hll = request
            .aggregates
            .iter()
            .any(|a| a.function == AggFunction::DistinctCountHll);

        let t0 = Instant::now();
        // Group-by dictionary columns are emitted as Int32 dict keys (grouped on
        // integers, not strings); HLL metric columns stay Utf8. The HLL sketch
        // computation groups in the same Int32 dict-ID space.
        let (batches, values_map) =
            prepared.map_or_else(|| self.aggregation_snapshot(request), Ok)?;
        let snapshot_us = t0.elapsed().as_micros();

        if batches.is_empty() {
            let schema = build_empty_result_schema(request, &self.schema)?;
            return Ok(RecordBatch::new_empty(schema));
        }

        let batch_count = batches.len();
        let row_count: usize = batches
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum();

        let t0 = Instant::now();
        let batch_schema = batches[0].schema();
        let mem_table = MemTable::try_new(Arc::clone(&batch_schema), vec![batches])
            .context("failed to create MemTable from mutable segment snapshot")?;
        let memtable_us = t0.elapsed().as_micros();

        let t0 = Instant::now();
        let provided_ctx = execution
            .map(|execution| crate::query_exec::local_scan_context(Some(execution), None))
            .transpose()?;
        let ctx = provided_ctx.as_ref().unwrap_or_else(|| {
            self.query_ctx.get_or_init(|| {
                SessionContext::new_with_config(
                    datafusion::prelude::SessionConfig::new().with_target_partitions(1),
                )
            })
        });
        let mut df = ctx
            .read_table(Arc::new(mem_table))
            .context("failed to create DataFrame from MemTable")?;
        let ctx_us = t0.elapsed().as_micros();
        let table_us = 0u128;

        let t0 = Instant::now();
        // Apply range predicates as filters, typed to the snapshot column's
        // type (raw timestamp bounds arrive as epoch-millisecond strings).
        // Range predicate columns are always emitted in their table-schema
        // type (never Int32 dict IDs — see `aggregation_snapshot`).
        for rp in &request.range_predicates {
            let field = batch_schema.field_with_name(&rp.column).with_context(|| {
                format!(
                    "range predicate column '{}' not in mutable segment snapshot",
                    rp.column
                )
            })?;
            for bound_expr in rp.filter_exprs(field.data_type())? {
                df = df
                    .filter(bound_expr)
                    .with_context(|| format!("failed to apply range filter on '{}'", rp.column))?;
            }
        }

        // Equality, IN and exclusion predicates. IN and exclusion columns are
        // emitted in their table-schema type (never Int32 dict IDs); a column
        // emitted as dictionary IDs filters an equality on the ID instead, and
        // a value absent from this segment's dictionary maps to -1 (no row).
        for filter in crate::segment_query::typed_set_filters(
            &batch_schema,
            request,
            &|name| col(name),
            &|predicate| {
                values_map
                    .get(&predicate.column)
                    .map(|values| {
                        dict_id_of(values, &predicate.value)
                            .map(|id| col(&predicate.column).eq(lit(id)))
                    })
                    .transpose()
            },
        )? {
            df = df
                .filter(filter)
                .context("failed to apply a predicate filter")?;
        }
        let filter_us = t0.elapsed().as_micros();

        // HLL input must come from the SAME filtered DataFrame the non-HLL
        // aggregates run on, so sketches honor the query predicates. Group-by
        // columns stay in Int32 dict-ID space here, matching the key space
        // `compute_hll_sketches_for_scan` uses for the base batch.
        let t0 = Instant::now();
        let raw_for_hll = if has_hll {
            let hll_col_names = hll_column_names(request);
            let select_exprs: Vec<Expr> = hll_col_names.iter().map(|c| col(*c)).collect();
            Some(
                df.clone()
                    .select(select_exprs)?
                    .collect()
                    .await
                    .context("failed to collect filtered data for HLL")?,
            )
        } else {
            None
        };
        let hll_clone_us = t0.elapsed().as_micros();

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

        // HLL sketches are computed in dict-ID space (group columns are Int32),
        // matching `raw_for_hll`; the result keeps the Int32 group columns.
        let t0 = Instant::now();
        let result = if has_hll {
            compute_hll_sketches_for_scan(
                &raw_for_hll.expect("raw_for_hll set when has_hll is true"),
                &base_batch,
                request,
            )?
        } else {
            base_batch
        };
        let hll_us = t0.elapsed().as_micros();

        // Restore Utf8 group-by columns from their Int32 dict IDs on the final
        // result (no-op when no group-by column was emitted as Int32).
        let result = self.map_group_ids_to_strings(result, request, &values_map)?;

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

        Ok(result)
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
            in_predicates: vec![],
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
    async fn query_count_star_returns_total_rows() {
        // COUNT(*) with no GROUP BY and no predicates produces an EMPTY emit plan
        // (no columns are needed). The aggregation batch then has zero columns,
        // which a RecordBatch can only carry with an explicit row count — without
        // it arrow errors ("must either specify a row count or at least one
        // column") and the row count is lost. Regression test for that bug.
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
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        let result = seg.query(&request).expect("COUNT(*) query should succeed");
        assert_eq!(result.num_rows(), 1, "COUNT(*) returns a single row");
        let counts = extract_i64_values(result.column(0).as_ref());
        assert_eq!(
            counts,
            vec![5],
            "COUNT(*) over 5 appended rows must be 5 (row count must survive the empty projection)"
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
            in_predicates: vec![],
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

    /// An equality predicate whose value is absent from this segment's
    /// dictionary translates to dict-ID -1, which matches no row — so the
    /// segment correctly returns an empty result (regression: the empty result
    /// comes back Utf8-typed and must not trip the Int32→string mapping).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_with_predicate_value_absent_from_dictionary_is_empty() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(
            make_city_batch(&schema, &["NYC", "Berlin"], &["US", "DE"], &[8, 3]),
            10,
        )
        .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec!["city".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![crate::segment_query::EqualityPredicate {
                column: "country".to_owned(),
                value: "ZZ".to_owned(), // never ingested
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };
        let result = seg.query(&request).expect("query should succeed");
        assert_eq!(
            result.num_rows(),
            0,
            "predicate value absent from the dictionary must match no rows"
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
            in_predicates: vec![],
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

    /// HLL group-by must run through the Int32 dict-ID path: the group column is
    /// emitted as dict keys, sketches are built in dict-ID space, and the group
    /// column is mapped back to Utf8 on output. Distinct counts must be correct.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_hll_group_by_through_dict_id_path() {
        use datafusion::arrow::array::BinaryArray;

        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("session", DataType::Utf8, false),
        ]));
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        // US: 10 distinct sessions; DE: 3 distinct; JP: 1 distinct.
        let mut countries: Vec<&str> = Vec::new();
        let mut sessions: Vec<String> = Vec::new();
        for i in 0..50 {
            countries.push("US");
            sessions.push(format!("s{}", i % 10));
        }
        for i in 0..20 {
            countries.push("DE");
            sessions.push(format!("s{}", i % 3));
        }
        for _ in 0..5 {
            countries.push("JP");
            sessions.push("s0".to_owned());
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(countries)),
                Arc::new(StringArray::from(
                    sessions.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch");
        seg.append(batch, 1).expect("append");

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "session".to_owned(),
                function: AggFunction::DistinctCountHll,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };
        let result = seg.query(&request).expect("hll query");

        // Group column must be restored to Utf8 (mapped back from Int32 IDs).
        assert_eq!(
            result.schema().field(0).data_type(),
            &DataType::Utf8,
            "group column must be Utf8 on output, not Int32 dict IDs"
        );
        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("Utf8 group column");
        let sketches = result
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("Binary HLL sketch column");

        let mut got: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
        for i in 0..result.num_rows() {
            let hll = crate::hll::HyperLogLog::deserialize(sketches.value(i))
                .expect("deserialize sketch");
            got.insert(country_col.value(i).to_owned(), hll.count());
        }

        assert!(
            (9..=11).contains(&got["US"]),
            "US ~10 distinct, got {}",
            got["US"]
        );
        assert!(
            (2..=4).contains(&got["DE"]),
            "DE ~3 distinct, got {}",
            got["DE"]
        );
        assert!(
            (1..=2).contains(&got["JP"]),
            "JP ~1 distinct, got {}",
            got["JP"]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_with_exclusion_predicate_filters_rows() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA", "Chicago", "Berlin", "Munich"],
                &["US", "US", "US", "DE", "DE"],
                &[8_000_000, 4_000_000, 2_700_000, 3_700_000, 1_500_000],
            ),
            10,
        )
        .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![crate::segment_query::ExclusionPredicate {
                column: "country".to_owned(),
                values: vec!["US".to_owned()],
            }],
            in_predicates: vec![],
        };

        let result = seg.query(&request).expect("query should succeed");
        let counts = extract_i64_values(result.column(0).as_ref());

        assert_eq!(
            counts[0], 2,
            "COUNT(*) excluding country='US' must count only the 2 DE rows"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_hll_with_predicate_filters_sketch() {
        use datafusion::arrow::array::BinaryArray;

        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("session", DataType::Utf8, false),
        ]));
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        // Sessions are disjoint per country: US has 10, DE 3, JP 1 (14 total),
        // so a sketch that ignores the predicate is visibly inflated.
        let mut countries: Vec<&str> = Vec::new();
        let mut sessions: Vec<String> = Vec::new();
        for i in 0..50 {
            countries.push("US");
            sessions.push(format!("u{}", i % 10));
        }
        for i in 0..20 {
            countries.push("DE");
            sessions.push(format!("d{}", i % 3));
        }
        for _ in 0..5 {
            countries.push("JP");
            sessions.push("j0".to_owned());
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(countries)),
                Arc::new(StringArray::from(
                    sessions.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch");
        seg.append(batch, 1).expect("append");

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "session".to_owned(),
                function: AggFunction::DistinctCountHll,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };
        let result = seg.query(&request).expect("hll query");

        let sketches = result
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("Binary HLL sketch column");
        let hll = crate::hll::HyperLogLog::deserialize(sketches.value(0)).expect("deserialize");

        assert!(
            (9..=11).contains(&hll.count()),
            "sketch must cover only country='US' rows (~10 distinct), got {} \
             (14 = whole-segment distinct count)",
            hll.count()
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
            in_predicates: vec![],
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
            in_predicates: vec![],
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

    /// Regression test: aggregation/snapshot time must scale with `total_rows`,
    /// NOT with `batches × cardinality`. Before the dict-ID snapshot fix, a
    /// high-cardinality column spread across many frozen batches caused the
    /// snapshot to rebuild the dictionary per-batch, leading to O(batches ×
    /// cardinality) cost instead of O(rows).
    ///
    /// The test creates two segments with identical total rows and cardinality:
    /// - **Wide**: 15 batches × 10K rows (≈150K distinct sessions)
    /// - **Narrow**: 1 batch × 150K rows (same 150K distinct sessions)
    ///
    /// If the optimization holds, both take roughly the same time. The
    /// regression would show the wide segment being ≫3x slower.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn aggregation_snapshot_scales_with_rows_not_batches_times_cardinality() {
        use std::time::Instant;

        let schema = Arc::new(Schema::new(vec![
            Field::new("session", DataType::Utf8, false),
            Field::new("country", DataType::Utf8, false),
        ]));

        let batch_size = 10_000;
        let num_batches = 15;
        let total_rows = batch_size * num_batches;

        // ── Wide segment: many batches, high cardinality ────────────────
        // Each batch has unique session values → ~150K distinct total.
        let wide_seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        for b in 0..num_batches {
            let sessions: Vec<String> = (0..batch_size)
                .map(|i| format!("sess_{}_{}", b, i))
                .collect();
            let countries: Vec<&str> = (0..batch_size)
                .map(|i| if i % 2 == 0 { "US" } else { "DE" })
                .collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(
                        sessions.iter().map(String::as_str).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(countries)),
                ],
            )
            .unwrap();
            wide_seg
                .append(batch, i64::try_from(b * batch_size).unwrap())
                .unwrap();
        }

        // ── Narrow segment: 1 batch, same total rows, same cardinality ──
        let narrow_seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        {
            let sessions: Vec<String> = (0..total_rows)
                .map(|i| format!("sess_{}_{}", i / batch_size, i % batch_size))
                .collect();
            let countries: Vec<&str> = (0..total_rows)
                .map(|i| if i % 2 == 0 { "US" } else { "DE" })
                .collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(
                        sessions.iter().map(String::as_str).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(countries)),
                ],
            )
            .unwrap();
            narrow_seg
                .append(batch, i64::try_from(total_rows - 1).unwrap())
                .unwrap();
        }

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "session".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        // Warm up
        for _ in 0..3 {
            std::hint::black_box(wide_seg.query(&request).unwrap());
            std::hint::black_box(narrow_seg.query(&request).unwrap());
        }

        let iterations = 10;

        let wide_start = Instant::now();
        for _ in 0..iterations {
            let r = wide_seg.query(&request).unwrap();
            std::hint::black_box(&r);
        }
        let wide_elapsed = wide_start.elapsed();

        let narrow_start = Instant::now();
        for _ in 0..iterations {
            let r = narrow_seg.query(&request).unwrap();
            std::hint::black_box(&r);
        }
        let narrow_elapsed = narrow_start.elapsed();

        // Correctness: both should return same counts
        let wide_result = wide_seg.query(&request).unwrap();
        let narrow_result = narrow_seg.query(&request).unwrap();
        assert_eq!(wide_result.num_rows(), 2, "should have 2 groups (US, DE)");
        assert_eq!(narrow_result.num_rows(), 2, "should have 2 groups (US, DE)");

        // Performance: wide segment should NOT be dramatically slower than narrow.
        // Before the fix, wide was ~15x slower (batches × cardinality).
        // After the fix, it should be within 3x (just slightly more overhead
        // from multiple frozen chunks vs one large batch).
        let ratio = wide_elapsed.as_nanos() as f64 / narrow_elapsed.as_nanos() as f64;
        assert!(
            ratio < 3.0,
            "Wide segment (15 batches × 10K cardinality) took {ratio:.2}x vs narrow \
             (1 batch, same cardinality). wide: {wide_elapsed:?}, narrow: {narrow_elapsed:?}. \
             Expected < 3.0x — snapshot should scale with rows, not batches × cardinality."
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

    // ─── build_filter() tests ───────────────────────────────────────────

    #[test]
    fn build_filter_single_predicate() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA", "NYC", "SF"],
                &["US", "US", "US", "US"],
                &[8_000_000, 4_000_000, 8_000_000, 900_000],
            ),
            10,
        )
        .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: "city".to_owned(),
                value: "NYC".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        let filter = seg
            .build_filter(&request)
            .expect("build_filter should return Some for a matching predicate");

        assert!(
            filter.can_optimize_count(),
            "InvertedIndexFilter should be able to optimize count"
        );
        assert_eq!(
            filter.count(),
            Some(2),
            "city = 'NYC' should match exactly 2 rows"
        );
    }

    #[test]
    fn build_filter_absent_value() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA", "NYC", "SF"],
                &["US", "US", "US", "US"],
                &[8_000_000, 4_000_000, 8_000_000, 900_000],
            ),
            10,
        )
        .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: "city".to_owned(),
                value: "TOKYO".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        let filter = seg
            .build_filter(&request)
            .expect("build_filter should return Some even for absent values");

        assert!(
            filter.can_optimize_count(),
            "InvertedIndexFilter should be able to optimize count"
        );
        assert_eq!(
            filter.count(),
            Some(0),
            "city = 'TOKYO' should match 0 rows (value not in dictionary)"
        );
    }

    #[test]
    fn build_filter_empty_predicates_returns_none() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA"],
                &["US", "US"],
                &[8_000_000, 4_000_000],
            ),
            10,
        )
        .expect("append should succeed");

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            seg.build_filter(&request).is_none(),
            "build_filter should return None when predicates are empty"
        );
    }

    #[test]
    fn build_filter_with_validity_bitmap() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

        // Rows: 0=NYC, 1=LA, 2=NYC, 3=SF, 4=NYC
        seg.append(
            make_city_batch(
                &schema,
                &["NYC", "LA", "NYC", "SF", "NYC"],
                &["US", "US", "US", "US", "US"],
                &[8_000_000, 4_000_000, 8_000_000, 900_000, 8_000_000],
            ),
            10,
        )
        .expect("append should succeed");

        // Invalidate row 2 (one of the NYC rows).
        seg.invalidate_row(2).expect("invalidate should succeed");

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: "city".to_owned(),
                value: "NYC".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        let filter = seg
            .build_filter(&request)
            .expect("build_filter should return Some for upsert segment with predicates");

        assert!(
            filter.can_optimize_count(),
            "AndFilter (inverted + validity) should be able to optimize count"
        );
        // 3 NYC rows (0, 2, 4) minus 1 invalidated (row 2) = 2 live matches.
        assert_eq!(
            filter.count(),
            Some(2),
            "city = 'NYC' with row 2 invalidated should match 2 live rows"
        );
    }

    // ─── stats pruning tests (FLA-91) ────────────────────────────────────
    //
    // A mutable segment must be prunable by the planner exactly like a
    // Parquet segment: range/equality predicates that provably exclude every
    // buffered row (or an empty post-flush buffer) must yield an empty
    // filter so `SegmentQueryExec` drops the segment and the PRUNED fast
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

    #[test]
    fn empty_mutable_segment_is_pruned_by_build_filter() {
        // A live table always has a registered mutable segment. After the
        // final flush it is empty — a range query must not keep it alive
        // (this is what blocked the PRUNED path on the benchmark env).
        let seg = MutableSegment::new(timeseries_schema(), 0, 0);

        let request = range_request("event_time", Some("1000"), false, None, false);
        let filter = seg
            .build_filter(&request)
            .expect("empty mutable segment must yield a filter so the planner can prune it");
        assert_eq!(
            filter.count(),
            Some(0),
            "empty mutable segment must match zero rows"
        );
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
        let filter = seg
            .build_filter(&request)
            .expect("range predicate excluding all rows must yield an empty filter");
        assert_eq!(filter.count(), Some(0));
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
            seg.build_filter(&request).is_none(),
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
        let filter = seg
            .build_filter(&request)
            .expect("string range predicate excluding all rows must yield an empty filter");
        assert_eq!(filter.count(), Some(0));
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
        let filter = seg
            .build_filter(&prune_request)
            .expect("range below post-freeze min must prune");
        assert_eq!(filter.count(), Some(0));

        // Lower bound below the new min: overlaps the new data → no prune.
        let keep_request = range_request("event_time", Some("5000"), false, None, false);
        assert!(
            seg.build_filter(&keep_request).is_none(),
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

        let filter = seg
            .build_filter(&request)
            .expect("equality outside [min, max] on a primitive column must prune");
        assert_eq!(filter.count(), Some(0));
    }

    #[test]
    fn equality_predicate_within_primitive_minmax_returns_none() {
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
            seg.build_filter(&request).is_none(),
            "in-range equality on a primitive column cannot be bitmap-filtered"
        );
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

    // ─── Aggregation snapshot cache tests (FLA-103, fan-out path) ─────────

    fn group_by_count_request(column: &str) -> AggregationRequest {
        AggregationRequest {
            group_by: vec![column.to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    /// Total row count across the batches of an aggregation snapshot.
    fn agg_rows(batches: &[RecordBatch]) -> usize {
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    /// Two consecutive fan-out-path snapshot requests with no writes between
    /// must reuse the cached batches: build counter stays at 1 and the column
    /// arrays are the SAME Arc allocations, with identical content.
    #[test]
    fn agg_snapshot_cache_hit_no_writes_between_queries() {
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

        let request = group_by_count_request("country");
        let (b1, vm1) = seg.aggregation_snapshot(&request).unwrap();
        let (b2, vm2) = seg.aggregation_snapshot(&request).unwrap();

        assert_eq!(seg.agg_snapshot_build_count(), 1, "should build only once");
        assert_eq!(b1.len(), b2.len());
        assert_eq!(agg_rows(&b1), 2);
        assert!(
            Arc::ptr_eq(b1[0].column(0), b2[0].column(0)),
            "cache hit must return the same Arc'd column arrays"
        );
        assert!(
            Arc::ptr_eq(&vm1["country"], &vm2["country"]),
            "cache hit must return the same Arc'd values map"
        );
    }

    /// An append between two fan-out snapshot requests must force a rebuild
    /// reflecting the new rows; results stay correct either way.
    #[test]
    fn agg_snapshot_cache_invalidated_by_append() {
        let schema = segment_test_schema();
        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(make_city_batch(&schema, &["NYC"], &["US"], &[8_000_000]), 1)
            .unwrap();

        let request = group_by_count_request("country");
        let (b1, _) = seg.aggregation_snapshot(&request).unwrap();
        assert_eq!(seg.agg_snapshot_build_count(), 1);
        assert_eq!(agg_rows(&b1), 1);

        seg.append(make_city_batch(&schema, &["LA"], &["US"], &[4_000_000]), 2)
            .unwrap();

        let (b2, _) = seg.aggregation_snapshot(&request).unwrap();
        assert_eq!(
            seg.agg_snapshot_build_count(),
            2,
            "append must invalidate the aggregation snapshot cache"
        );
        assert_eq!(agg_rows(&b2), 2, "rebuilt snapshot must include new row");
    }

    /// A bitmap invalidation (upsert row removal) must force a rebuild so
    /// dead rows are excluded from the next fan-out snapshot.
    #[test]
    fn agg_snapshot_cache_invalidated_by_bitmap_write() {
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

        let request = group_by_count_request("city");
        let (b1, _) = seg.aggregation_snapshot(&request).unwrap();
        assert_eq!(seg.agg_snapshot_build_count(), 1);
        assert_eq!(agg_rows(&b1), 3);

        seg.invalidate_row(1).unwrap(); // invalidate LA

        let (b2, _) = seg.aggregation_snapshot(&request).unwrap();
        assert_eq!(
            seg.agg_snapshot_build_count(),
            2,
            "bitmap invalidation must invalidate the aggregation snapshot cache"
        );
        assert_eq!(agg_rows(&b2), 2, "dead row must be excluded after rebuild");
    }

    /// Two DIFFERENT shapes (different group-by columns → different emit
    /// plans) are cached independently, and ONE generation bump invalidates
    /// both.
    #[test]
    fn agg_snapshot_two_shapes_cached_independently() {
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

        let req_country = group_by_count_request("country");
        let req_city = group_by_count_request("city");

        seg.aggregation_snapshot(&req_country).unwrap();
        seg.aggregation_snapshot(&req_city).unwrap();
        assert_eq!(
            seg.agg_snapshot_build_count(),
            2,
            "each distinct shape builds once"
        );

        seg.aggregation_snapshot(&req_country).unwrap();
        seg.aggregation_snapshot(&req_city).unwrap();
        assert_eq!(
            seg.agg_snapshot_build_count(),
            2,
            "both shapes must hit their independent cache entries"
        );

        seg.append(make_city_batch(&schema, &["CHI"], &["US"], &[2_700_000]), 2)
            .unwrap();

        let (bc, _) = seg.aggregation_snapshot(&req_country).unwrap();
        let (bt, _) = seg.aggregation_snapshot(&req_city).unwrap();
        assert_eq!(
            seg.agg_snapshot_build_count(),
            4,
            "one generation bump must invalidate BOTH cached shapes"
        );
        assert_eq!(agg_rows(&bc), 3);
        assert_eq!(agg_rows(&bt), 3);
    }

    /// The per-shape map is bounded: inserting one shape beyond the cap
    /// evicts the oldest-inserted shape, never grows unbounded.
    #[test]
    fn agg_shape_cache_evicts_oldest_at_capacity() {
        let mut cache = SnapshotCache::new(0);
        let empty_snapshot = || {
            Arc::new(AggSnapshot {
                batches: CapturedInput(Arc::new(CapturedBacking {
                    batches: Vec::new(),
                    tags: Vec::new(),
                    _directory: None,
                })),
                values_map: Directory::default(),
                value_tags: Directory::default(),
            })
        };
        for i in 0..=MAX_AGG_SNAPSHOT_SHAPES {
            cache
                .insert_agg(vec![AggColEmit::Primitive(i)], empty_snapshot())
                .unwrap();
        }
        assert_eq!(
            cache.agg.len(),
            MAX_AGG_SNAPSHOT_SHAPES,
            "shape map must stay bounded at capacity"
        );
        assert!(
            cache.get_agg(&[AggColEmit::Primitive(0)]).is_none(),
            "oldest-inserted shape must be evicted"
        );
        assert!(
            cache
                .get_agg(&[AggColEmit::Primitive(MAX_AGG_SNAPSHOT_SHAPES)])
                .is_some(),
            "newest shape must be present"
        );
    }

    /// Concurrent fan-out readers and a writer must not panic, and every
    /// snapshot must be internally consistent (RecordBatch construction
    /// enforces equal column lengths; we additionally check column count).
    #[test]
    fn agg_snapshot_concurrent_reads_and_writes_no_panic() {
        use std::thread;

        let schema = segment_test_schema();
        let seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        seg.append(make_city_batch(&schema, &["NYC"], &["US"], &[8_000_000]), 1)
            .unwrap();

        let reader_seg = Arc::clone(&seg);
        let reader = thread::spawn(move || {
            let request = group_by_count_request("country");
            for _ in 0..100 {
                let (batches, _) = reader_seg
                    .aggregation_snapshot(&request)
                    .expect("aggregation snapshot should not fail");
                for batch in &batches {
                    assert_eq!(
                        batch.num_columns(),
                        1,
                        "group-by-country snapshot must have exactly one column"
                    );
                }
            }
        });

        for i in 0..20_i64 {
            seg.append(
                make_city_batch(&schema, &["CHI"], &["US"], &[i * 1_000]),
                i + 2,
            )
            .unwrap();
        }

        reader.join().expect("reader thread should not panic");
    }
}

/// A query-owned aggregation snapshot captured at one table publication. Its
/// batches share the segment's Arrow buffers and are never rebuilt.
struct PublishedMutableSnapshot {
    executor: MutableSegment,
    snapshot: MutableAggregationSnapshot,
    rows: Option<usize>,
    pruned: bool,
}
#[async_trait::async_trait]
impl Segment for PublishedMutableSnapshot {
    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let handle = tokio::runtime::Handle::try_current()?;
        tokio::task::block_in_place(|| handle.block_on(self.query_async(request)))
    }
    async fn query_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.executor
            .query_async_with_context(request, None, Some(self.snapshot.clone()))
            .await
    }
    async fn query_async_with_execution(
        &self,
        request: &AggregationRequest,
        execution: &crate::query_exec::ScanExecutionContext,
    ) -> Result<RecordBatch> {
        self.executor
            .query_async_with_context(request, Some(execution), Some(self.snapshot.clone()))
            .await
    }
    async fn prepare_scan_provider(
        self: Arc<Self>,
        request: &AggregationRequest,
    ) -> Result<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        Ok(Some(self.executor.aggregation_provider_from_snapshot(
            request,
            self.snapshot.clone(),
        )?))
    }
    fn can_use_index(&self, _request: &AggregationRequest) -> bool {
        false
    }
    fn row_count(&self) -> Option<usize> {
        self.rows
    }
    fn can_prune(&self, _request: &AggregationRequest) -> bool {
        self.pruned
    }
}

#[cfg(test)]
mod managed_tests {
    use super::*;
    use crate::memory_budget::{Group, MemoryBudgets};
    use crate::memory_config::{
        DefaultCap, NodeEnvelope, Registration, RegistrationState, ResolveInput, RuntimeRole,
        ValueSources, resolve_profile,
    };

    fn list_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        )]))
    }
    fn list_batch(schema: &SchemaRef, rows: &[Option<Vec<Option<&str>>>]) -> RecordBatch {
        let mut builder = datafusion::arrow::array::ListBuilder::new(StringBuilder::new());
        for row in rows {
            if let Some(items) = row {
                for item in items {
                    builder.values().append_option(*item);
                }
            }
            builder.append(row.is_some());
        }
        RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())]).unwrap()
    }
    fn list_values(batches: &[RecordBatch]) -> Vec<Option<Vec<Option<String>>>> {
        let mut rows = Vec::new();
        for batch in batches {
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::ListArray>()
                .unwrap();
            for index in 0..array.len() {
                rows.push(if array.is_null(index) {
                    None
                } else {
                    Some(
                        array
                            .value(index)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap()
                            .iter()
                            .map(|value| value.map(str::to_owned))
                            .collect(),
                    )
                });
            }
        }
        rows
    }
    #[test]
    fn managed_native_list_capture_slice_nulls_and_child_owner_lifetime() {
        let budgets = budgets(4 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = list_schema();
        let rows = vec![
            Some(vec![Some("ignored")]),
            Some(vec![]),
            None,
            Some(vec![
                None,
                Some(""),
                Some("a,b"),
                Some("quote\""),
                Some("slash\\"),
                Some("☃"),
            ]),
        ];
        let batch = list_batch(&schema, &rows).slice(1, 3);
        let expected = list_values(std::slice::from_ref(&batch));
        let segment = MutableSegment::new_managed(schema, 0, 0, budget.clone(), true).unwrap();
        segment.append(batch, 17).unwrap();
        assert_eq!(segment.latest_offset(), 17);
        assert_eq!(list_values(&segment.snapshot().unwrap()), expected);
        let (capture, offset) = segment.freeze_capture().unwrap();
        assert_eq!(offset, 17);
        assert_eq!(list_values(&capture), expected);
        let list = capture[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .unwrap();
        let child = list.values().to_data().buffers()[1].clone();
        let pinned = child.len();
        assert!(pinned > 0);
        drop(capture);
        segment.drop_flushed().unwrap();
        drop(segment);
        assert!(
            used(&budget) >= pinned,
            "child alone retains its actual parent backing charge"
        );
        drop(child);
        assert_eq!(used(&budget), 0);
    }
    #[test]
    fn managed_native_list_growth_refusal_retry_rollback_and_frozen_chunks() {
        let budgets = budgets(8 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = list_schema();
        let segment =
            MutableSegment::new_managed(schema.clone(), 0, 0, budget.clone(), true).unwrap();
        segment
            .append(list_batch(&schema, &[Some(vec![Some("first")])]), 3)
            .unwrap();
        let before = used(&budget);
        let available = budget.try_snapshot().unwrap().limit - before;
        let pressure = budget.try_reserve(available).unwrap();
        let long = "x".repeat(8192);
        assert!(
            segment
                .append(list_batch(&schema, &[Some(vec![Some(&long), None])]), 4)
                .is_err()
        );
        assert_eq!(segment.latest_offset(), 3);
        assert_eq!(segment.num_rows(), 1);
        drop(pressure);
        assert_eq!(used(&budget), before);
        segment
            .append(list_batch(&schema, &[Some(vec![Some(&long), None])]), 4)
            .unwrap();
        segment.rollback_append(1, 3).unwrap();
        assert_eq!(segment.latest_offset(), 3);
        segment
            .append(list_batch(&schema, &[Some(vec![Some("short")])]), 5)
            .unwrap();
        let rows = vec![Some(vec![]); CHUNK_ROWS];
        segment.append(list_batch(&schema, &rows), 6).unwrap();
        let expected = list_values(&segment.snapshot().unwrap());
        assert_eq!(expected[0], Some(vec![Some("first".into())]));
        assert_eq!(expected[1], Some(vec![Some("short".into())]));
        assert_eq!(expected.len(), CHUNK_ROWS + 2);
        segment.invalidate_row(0).unwrap();
        let capture = segment.freeze_capture().unwrap().0;
        assert_eq!(list_values(&capture), expected[1..]);
        drop(capture);
        segment.drop_flushed().unwrap();
        drop(segment);
        assert_eq!(used(&budget), 0);
    }
    #[test]
    fn managed_native_list_capture_allocation_failure_keeps_credit_and_values() {
        for failure in [CaptureFailure::Allocate, CaptureFailure::Build] {
            let budgets = budgets(2 * 1024 * 1024);
            let budget = budgets.budget(Group::Ingestion).unwrap();
            let schema = list_schema();
            let segment =
                MutableSegment::new_managed(schema.clone(), 0, 0, budget.clone(), false).unwrap();
            segment
                .append(
                    list_batch(
                        &schema,
                        &[Some(vec![Some("value"), None]), None, Some(vec![])],
                    ),
                    9,
                )
                .unwrap();
            CAPTURE_FAILURE.with(|slot| {
                slot.set(Some((
                    failure,
                    if failure == CaptureFailure::Build {
                        0
                    } else {
                        2
                    },
                )))
            });
            let failed = segment.freeze_capture();
            assert!(failed.is_err());
            CAPTURE_FAILURE.with(|slot| slot.set(None));
            let capture = segment.freeze_capture().unwrap().0;
            assert_eq!(
                list_values(&capture),
                vec![Some(vec![Some("value".into()), None]), None, Some(vec![])]
            );
            drop(capture);
            segment.drop_flushed().unwrap();
            drop(segment);
            assert_eq!(used(&budget), 0);
        }
    }
    #[tokio::test]
    async fn managed_native_list_flush_and_reload_preserves_native_arrays() {
        let budgets = budgets(4 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = list_schema();
        let segment =
            MutableSegment::new_managed(schema.clone(), 0, 0, budget.clone(), false).unwrap();
        let batch = list_batch(
            &schema,
            &[Some(vec![Some("a,b"), None, Some("☃")]), None, Some(vec![])],
        );
        let expected = list_values(std::slice::from_ref(&batch));
        segment.append(batch, 2).unwrap();
        let capture = segment.freeze_capture().unwrap().0;
        let temp = tempfile::tempdir().unwrap();
        let (_catalog, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let metadata = crate::test_utils::seal_plain(
            &sink,
            temp.path(),
            "native_lists",
            schema,
            capture.iter().cloned().collect(),
            0,
            0,
        )
        .await;
        let location = metadata.parquet_location;
        let file = std::fs::File::open(location).unwrap();
        let batches =
            datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                file,
            )
            .unwrap()
            .build()
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(list_values(&batches), expected);
        drop(capture);
        segment.drop_flushed().unwrap();
        drop(segment);
        assert_eq!(used(&budget), 0);
    }

    fn budgets(limit: usize) -> MemoryBudgets {
        let profile = resolve_profile(&ResolveInput {
            envelope: NodeEnvelope {
                explicit: ValueSources::fixed(limit * 6),
                ..NodeEnvelope::default()
            },
            headroom: ValueSources::fixed(0),
            role: RuntimeRole::Writer,
            registrations: std::array::from_fn(|index| {
                Some(Registration {
                    group: Group::ALL[index],
                    state: RegistrationState::Managed {
                        default: Some(DefaultCap::Fixed(limit)),
                        minimum: 1,
                    },
                })
            }),
            overrides: std::array::from_fn(|_| ValueSources::default()),
        })
        .unwrap();
        MemoryBudgets::new(&profile)
    }
    fn used(budget: &Budget) -> usize {
        budget.try_snapshot().unwrap().used
    }
    fn components(budget: &Budget) -> [usize; 8] {
        let snapshot = budget.try_component_snapshot().unwrap();
        let components = snapshot.components.map(|component| component.used);
        assert_eq!(components.iter().sum::<usize>(), snapshot.group.used);
        assert_eq!(snapshot.group.used, used(budget));
        components
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]))
    }
    fn batch(
        schema: &SchemaRef,
        strings: Vec<Option<&str>>,
        values: Vec<Option<i64>>,
    ) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(StringArray::from(strings)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .unwrap()
    }
    fn count_by_city() -> AggregationRequest {
        AggregationRequest {
            group_by: vec!["city".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }
    #[test]
    fn managed_repeated_and_unique_strings_keep_integer_ids() {
        let budgets = budgets(2 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        segment
            .append(
                batch(
                    &schema,
                    vec![Some("a"), None, Some("b")],
                    vec![Some(1), None, Some(2)],
                ),
                1,
            )
            .unwrap();
        segment
            .append(
                batch(
                    &schema,
                    vec![Some("b"), Some("c"), Some("a")],
                    vec![Some(3), Some(4), Some(5)],
                ),
                2,
            )
            .unwrap();
        let (batches, values) = segment.aggregation_snapshot(&count_by_city()).unwrap();
        let keys = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(keys.values(), &[0, -1, 1, 1, 2, 0]);
        assert!(keys.is_null(1));
        assert_eq!(
            values["city"]
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(2),
            "c"
        );
        assert!(used(&budget) <= budget.limit());
        drop((batches, values));
        drop(segment);
        assert_eq!(used(&budget), 0);
    }
    #[test]
    fn managed_string_stats_preserve_range_pruning_and_owner_pins() {
        let budgets = budgets(2 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        segment
            .append(
                batch(
                    &schema,
                    vec![Some("bbb"), Some("yyy")],
                    vec![Some(1), Some(2)],
                ),
                1,
            )
            .unwrap();
        let stats = segment.buffer.read().unwrap().stats["city"].clone();
        assert_eq!(stats.min, ColumnStatValue::Bytes(b"bbb".to_vec()));
        assert_eq!(stats.max, ColumnStatValue::Bytes(b"yyy".to_vec()));
        let mut request = count_by_city();
        request
            .range_predicates
            .push(crate::segment_query::RangePredicate {
                column: "city".to_owned(),
                lower: Some("zzz".to_owned()),
                upper: None,
                lower_inclusive: true,
                upper_inclusive: false,
            });
        assert!(segment.can_prune(&request));
        segment.drop_flushed().unwrap();
        drop(segment);
        assert_eq!(
            used(&budget),
            16,
            "stats aliases retain both padded dictionary values"
        );
        drop(stats);
        assert_eq!(used(&budget), 0);
    }
    #[test]
    fn managed_failed_preparation_releases_every_destination_before_drain() {
        let budgets = budgets(2 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        segment
            .append(batch(&schema, vec![Some("a")], vec![Some(1)]), 1)
            .unwrap();
        let ballast = budget.try_reserve(budget.limit() - used(&budget)).unwrap();
        let before = used(&budget);
        assert!(
            segment
                .prepare_append(batch(&schema, vec![Some("new")], vec![Some(2)]), 2)
                .is_err()
        );
        assert_eq!(used(&budget), before);
        assert_eq!(segment.num_rows(), 1);
        drop(ballast);
        let (captured, offset) = segment.freeze_capture().unwrap();
        assert_eq!(captured[0].num_rows(), 1);
        assert_eq!(offset, 1);
        segment.drop_flushed().unwrap();
        assert!(
            used(&budget) > 0,
            "capture backing remains charged after mutable removal"
        );
        drop(captured);
        drop(segment);
        assert_eq!(used(&budget), 0);
    }
    #[test]
    fn managed_source_children_and_dictionary_aliases_move_to_retired_once() {
        let budgets = budgets(4 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        let initial = components(&budget);
        assert!(initial[AllocationClass::MutableInput as usize] > 0);
        assert!(initial[AllocationClass::SnapshotCache as usize] > 0);
        assert_eq!(initial[AllocationClass::Unclassified as usize], 0);
        segment
            .append(
                batch(
                    &schema,
                    vec![Some("same"); CHUNK_ROWS],
                    vec![Some(7); CHUNK_ROWS],
                ),
                1,
            )
            .unwrap();
        let (primitive, keys, stats) = {
            let source = segment.buffer.read().unwrap();
            let primitive = source.ns_frozen[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .clone();
            let keys = source.dicts[0]
                .try_keys_slice(0, CHUNK_ROWS)
                .unwrap()
                .values()
                .clone();
            (primitive, keys, source.stats["city"].clone())
        };
        let appended = components(&budget);
        assert!(
            appended[AllocationClass::MutableInput as usize]
                > initial[AllocationClass::MutableInput as usize]
        );
        assert!(appended[AllocationClass::CaptureReservation as usize] > 0);
        assert_eq!(appended[AllocationClass::RetiredInput as usize], 0);
        segment.drop_flushed().unwrap();
        drop(segment);
        let retired = components(&budget);
        assert_eq!(
            retired[AllocationClass::RetiredInput as usize],
            CHUNK_ROWS * 12 + 8,
            "primitive/key children and both stats aliases retain whole backing once"
        );
        assert_eq!(retired.iter().sum::<usize>(), CHUNK_ROWS * 12 + 8);
        drop(primitive);
        assert_eq!(
            components(&budget)[AllocationClass::RetiredInput as usize],
            CHUNK_ROWS * 4 + 8
        );
        drop(keys);
        assert_eq!(
            components(&budget)[AllocationClass::RetiredInput as usize],
            8
        );
        drop(stats);
        assert_eq!(components(&budget), [0; 8]);
    }

    #[test]
    fn managed_capture_credit_becomes_frozen_then_child_pin_becomes_retired() {
        let budgets = budgets(2 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        segment
            .append(
                batch(&schema, vec![Some("first"), None], vec![Some(1), None]),
                1,
            )
            .unwrap();
        let admitted = components(&budget);
        assert!(admitted[AllocationClass::CaptureReservation as usize] > 0);
        assert_eq!(admitted[AllocationClass::FrozenInput as usize], 0);
        let capture = segment.freeze_capture().unwrap().0;
        let frozen = components(&budget);
        assert_eq!(frozen[AllocationClass::CaptureReservation as usize], 0);
        assert!(frozen[AllocationClass::FrozenInput as usize] > 0);
        let child = capture[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .clone();
        segment.drop_flushed().unwrap();
        drop(segment);
        assert!(
            components(&budget)[AllocationClass::FrozenInput as usize] > 0,
            "persistence still owns the frozen batch and its directories"
        );
        drop(capture);
        let retired = components(&budget);
        assert_eq!(retired[AllocationClass::FrozenInput as usize], 0);
        assert_eq!(retired[AllocationClass::RetiredInput as usize], 16);
        assert_eq!(retired.iter().sum::<usize>(), 16);
        drop(child);
        assert_eq!(components(&budget), [0; 8]);
    }

    #[test]
    fn managed_dictionary_old_and_new_preparation_and_cache_value_pins_reconcile() {
        let budgets = budgets(4 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        segment
            .append(
                batch(
                    &schema,
                    vec![
                        Some("a"),
                        Some("b"),
                        Some("c"),
                        Some("d"),
                        Some("e"),
                        Some("f"),
                        Some("g"),
                        Some("h"),
                    ],
                    vec![Some(1); 8],
                ),
                8,
            )
            .unwrap();
        let before = components(&budget);
        let prepared = segment
            .prepare_append(batch(&schema, vec![Some("i")], vec![Some(9)]), 9)
            .unwrap();
        let coexist = components(&budget);
        assert!(
            coexist[AllocationClass::MutableInput as usize]
                > before[AllocationClass::MutableInput as usize]
        );
        assert!(
            coexist[AllocationClass::CaptureReservation as usize]
                > before[AllocationClass::CaptureReservation as usize]
        );
        assert_eq!(coexist[AllocationClass::Unclassified as usize], 0);
        drop(prepared);
        assert_eq!(
            components(&budget),
            before,
            "unpublished replacement returns every component"
        );
        let (batches, values) = segment.aggregation_snapshot(&count_by_city()).unwrap();
        let cached = components(&budget);
        assert!(
            cached[AllocationClass::SnapshotCache as usize]
                > before[AllocationClass::SnapshotCache as usize]
        );
        let value_child = values["city"].to_data().buffers()[1].clone();
        drop((batches, values));
        segment.drop_flushed().unwrap();
        drop(segment);
        let retired = components(&budget);
        assert_eq!(retired[AllocationClass::SnapshotCache as usize], 0);
        assert_eq!(retired[AllocationClass::RetiredInput as usize], 8);
        assert_eq!(retired.iter().sum::<usize>(), 8);
        drop(value_child);
        assert_eq!(components(&budget), [0; 8]);
    }

    #[test]
    fn managed_empty_source_charges_fixed_descriptor_and_cache_directories() {
        let budgets = budgets(2 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let baseline = MutableSegment::managed_baseline_bytes(&schema).unwrap();
        let segment = MutableSegment::new_managed(schema, 0, 0, budget.clone(), false).unwrap();
        assert_eq!(used(&budget), baseline);
        segment.drop_flushed().unwrap();
        assert_eq!(
            used(&budget),
            baseline,
            "reusable fixed directories retain their original credit"
        );
        drop(segment);
        assert_eq!(used(&budget), 0);
    }

    #[test]
    fn refused_snapshot_cache_reservation_does_not_charge_the_successor_twice() {
        let budgets = budgets(4 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let baseline = MutableSegment::managed_baseline_bytes(&schema).unwrap();
        let source =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        assert_eq!(used(&budget), baseline);
        let successor = source.empty_successor(1).unwrap();
        assert_eq!(used(&budget), baseline, "a seal successor reserves nothing");

        refuse_next_snapshot_cache_reservation();
        let error = successor
            .materialize_deferred_managed()
            .expect_err("the injected cache refusal must fail the first materialization");
        assert!(error.to_string().contains("injected"), "{error:#}");
        assert_eq!(
            used(&budget),
            baseline,
            "a refused materialization must return the buffer reservation"
        );

        successor
            .materialize_deferred_managed()
            .expect("the retry reserves the baseline once");
        assert_eq!(
            used(&budget),
            2 * baseline,
            "the retry must hold exactly one additional baseline"
        );
        successor
            .append(batch(&schema, vec![], vec![]), 1)
            .expect("the materialized successor accepts appends");
    }

    #[test]
    fn managed_capture_retry_preserves_credit_after_partial_allocation_and_build_failure() {
        for kind in [CaptureFailure::Allocate, CaptureFailure::Build] {
            let budgets = budgets(2 * 1024 * 1024);
            let budget = budgets.budget(Group::Ingestion).unwrap();
            let schema = schema();
            let segment =
                MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false)
                    .unwrap();
            segment
                .append(
                    batch(&schema, vec![Some("a"), Some("bb")], vec![Some(1), None]),
                    2,
                )
                .unwrap();
            let ballast = budget.try_reserve(budget.limit() - used(&budget)).unwrap();
            let before = used(&budget);
            CAPTURE_FAILURE.with(|failure| {
                failure.set(Some((
                    kind,
                    if kind == CaptureFailure::Allocate {
                        3
                    } else {
                        1
                    },
                )))
            });
            assert!(segment.freeze_capture().is_err());
            assert_eq!(
                used(&budget),
                before,
                "failure must retain all reserved progress credit"
            );
            assert_eq!(segment.num_rows(), 2);
            let (captured, offset) = segment.freeze_capture().unwrap();
            assert_eq!(offset, 2);
            assert_eq!(captured[0].num_rows(), 2);
            assert!(captured[0].column(1).is_null(1));
            assert!(used(&budget) <= before);
            segment.drop_flushed().unwrap();
            drop((captured, ballast, segment));
            assert_eq!(used(&budget), 0);
        }
    }

    #[test]
    fn managed_dictionary_replacement_failure_drops_old_plus_new_preparation() {
        let budgets = budgets(2 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        segment
            .append(
                batch(
                    &schema,
                    vec![
                        Some("a"),
                        Some("b"),
                        Some("c"),
                        Some("d"),
                        Some("e"),
                        Some("f"),
                        Some("g"),
                        Some("h"),
                    ],
                    vec![Some(1); 8],
                ),
                8,
            )
            .unwrap();
        let ballast = budget
            .try_reserve(budget.limit() - used(&budget) - 900)
            .unwrap();
        let before = used(&budget);
        assert!(
            segment
                .prepare_append(batch(&schema, vec![Some("i")], vec![Some(9)]), 9)
                .is_err()
        );
        assert_eq!(
            used(&budget),
            before,
            "unpublished directory/value replacements refund together"
        );
        assert_eq!(segment.num_rows(), 8);
        assert!(budget.try_snapshot().unwrap().peak <= budget.limit());
        drop(ballast);
        segment
            .append(batch(&schema, vec![Some("i")], vec![Some(9)]), 9)
            .unwrap();
        let (batches, values) = segment.aggregation_snapshot(&count_by_city()).unwrap();
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(8),
            8
        );
        assert_eq!(
            values["city"]
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(8),
            "i"
        );
        drop((batches, values, segment));
        assert_eq!(used(&budget), 0);
    }
    #[test]
    fn managed_expanded_capture_drains_at_exact_cap_with_invalid_rows() {
        let budgets = budgets(2 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), true).unwrap();
        let value = "x".repeat(4096);
        segment
            .append(
                batch(&schema, vec![Some(value.as_str()); 100], vec![Some(7); 100]),
                4,
            )
            .unwrap();
        segment.invalidate_row(50).unwrap();
        let ballast = budget.try_reserve(budget.limit() - used(&budget)).unwrap();
        let before = used(&budget);
        let (capture, offset) = segment.freeze_capture().unwrap();
        assert!(
            used(&budget) <= before,
            "capture consumes existing credit without admission"
        );
        assert_eq!(capture[0].num_rows(), 99);
        assert_eq!(offset, 4);
        let strings = capture[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(strings.value(98), value);
        let retry = segment.freeze_capture().unwrap().0;
        assert!(Arc::ptr_eq(capture[0].column(0), retry[0].column(0)));
        drop(retry);
        segment.drop_flushed().unwrap();
        drop(ballast);
        assert!(
            used(&budget) >= 100 * value.len(),
            "retained expanded capture pins its full capacity"
        );
        drop(capture);
        drop(segment);
        assert_eq!(used(&budget), 0);
    }
    #[test]
    fn managed_snapshot_children_and_nulls_pin_after_drop() {
        let budgets = budgets(4 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        segment
            .append(
                batch(&schema, vec![Some("first"), None], vec![Some(1), None]),
                1,
            )
            .unwrap();
        let full = segment.snapshot().unwrap();
        assert!(components(&budget)[AllocationClass::SnapshotCache as usize] > 0);
        let primitive_data = full[0].column(1).to_data();
        let child_values = primitive_data.buffers()[0].slice_with_length(0, 8);
        let child_nulls = primitive_data.nulls().unwrap().buffer().clone();
        let (agg, values) = segment.aggregation_snapshot(&count_by_city()).unwrap();
        let dictionary_values = values["city"].to_data().buffers()[1].clone();
        segment
            .append(batch(&schema, vec![Some("second")], vec![Some(2)]), 2)
            .unwrap();
        let next = segment.snapshot().unwrap();
        assert_eq!(full[0].num_rows(), 2);
        assert_eq!(next[0].num_rows(), 3);
        segment.drop_flushed().unwrap();
        drop((full, next, primitive_data, agg, values, segment));
        assert_eq!(
            used(&budget),
            32,
            "child views retain complete copied backing capacities"
        );
        drop(child_values);
        assert_eq!(used(&budget), 16);
        drop(child_nulls);
        assert_eq!(
            used(&budget),
            8,
            "dictionary child pins padded value capacity"
        );
        drop(dictionary_values);
        assert_eq!(used(&budget), 0);
    }
    #[test]
    fn managed_rollback_crossing_chunk_boundary_hides_failed_rows_and_offset() {
        let budgets = budgets(4 * 1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = schema();
        let segment =
            MutableSegment::new_managed(Arc::clone(&schema), 0, 0, budget.clone(), false).unwrap();
        segment
            .append(
                batch(
                    &schema,
                    vec![Some("failed"); CHUNK_ROWS + 1],
                    vec![Some(1); CHUNK_ROWS + 1],
                ),
                9,
            )
            .unwrap();
        segment.rollback_append(2, 0).unwrap();
        assert_eq!(segment.num_rows(), 2);
        assert_eq!(segment.latest_offset(), 0);
        segment
            .append(batch(&schema, vec![Some("replay")], vec![Some(2)]), 9)
            .unwrap();
        let snapshot = segment.snapshot().unwrap();
        assert_eq!(snapshot.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert_eq!(
            snapshot
                .last()
                .unwrap()
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "replay"
        );
        drop((snapshot, segment));
        assert_eq!(used(&budget), 0);
    }
}

#[cfg(test)]
mod scalar_type_tests {
    //! FLA-221: every integer, unsigned, float and date type is buffered with
    //! its declared Arrow type, including type extremes and NULLs, on both the
    //! unmanaged and the memory-managed storage paths.
    use super::*;
    use crate::memory_budget::{Group, MemoryBudgets};
    use crate::memory_config::{
        DefaultCap, NodeEnvelope, Registration, RegistrationState, ResolveInput, RuntimeRole,
        ValueSources, resolve_profile,
    };
    use datafusion::arrow::array::{
        Date32Array, Date64Array, Int8Array, Int16Array, UInt8Array, UInt16Array, UInt32Array,
    };

    fn budgets(limit: usize) -> MemoryBudgets {
        let profile = resolve_profile(&ResolveInput {
            envelope: NodeEnvelope {
                explicit: ValueSources::fixed(limit * 6),
                ..NodeEnvelope::default()
            },
            headroom: ValueSources::fixed(0),
            role: RuntimeRole::Writer,
            registrations: std::array::from_fn(|index| {
                Some(Registration {
                    group: Group::ALL[index],
                    state: RegistrationState::Managed {
                        default: Some(DefaultCap::Fixed(limit)),
                        minimum: 1,
                    },
                })
            }),
            overrides: std::array::from_fn(|_| ValueSources::default()),
        })
        .unwrap();
        MemoryBudgets::new(&profile)
    }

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
                None,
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

    /// A segment on the managed or unmanaged path; the returned budgets must
    /// outlive it.
    fn segment(schema: &SchemaRef, managed: bool) -> (MutableSegment, Option<MemoryBudgets>) {
        if managed {
            let budgets = budgets(8 * 1024 * 1024);
            let budget = budgets.budget(Group::Ingestion).unwrap();
            let segment =
                MutableSegment::new_managed(Arc::clone(schema), 0, 0, budget, false).unwrap();
            (segment, Some(budgets))
        } else {
            (MutableSegment::new(Arc::clone(schema), 0, 0), None)
        }
    }

    #[test]
    fn every_scalar_type_round_trips_with_its_declared_type() {
        // CHUNK_ROWS + 5 crosses a managed chunk boundary.
        let rows = CHUNK_ROWS + 5;
        for managed in [false, true] {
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
            let (segment, _budgets) = segment(&schema, managed);
            segment.append(batch.clone(), 0).unwrap();
            assert_eq!(segment.num_rows(), rows);

            let snapshot = segment.snapshot().unwrap();
            let out = datafusion::arrow::compute::concat_batches(&snapshot[0].schema(), &snapshot)
                .unwrap();
            for (index, (name, array, _)) in columns.iter().enumerate() {
                assert_eq!(
                    out.column(index).data_type(),
                    array.data_type(),
                    "{name} (managed={managed}) keeps its declared Arrow type"
                );
                assert_eq!(
                    out.column(index).as_ref(),
                    array.as_ref(),
                    "{name} (managed={managed}) values and NULLs round-trip"
                );
            }
        }
    }

    #[test]
    fn every_scalar_type_records_min_max_stats() {
        for managed in [false, true] {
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
            let (segment, _budgets) = segment(&schema, managed);
            segment.append(batch, 0).unwrap();
            let buffer = segment.buffer.read().unwrap();
            for (name, _, expected) in &columns {
                let stats = &buffer.stats[name];
                match expected {
                    Some((min, max)) => {
                        assert_eq!(&stats.min, min, "{name} min (managed={managed})");
                        assert_eq!(&stats.max, max, "{name} max (managed={managed})");
                    }
                    None => {
                        // Float32: the range covers the data and is widened by
                        // one f32 step so a predicate bound parsed as f64 can
                        // never be pruned wrongly.
                        assert!(stats.min <= ColumnStatValue::Double(f64::from(f32::MIN)));
                        assert!(stats.max >= ColumnStatValue::Double(f64::from(f32::MAX)));
                    }
                }
            }
        }
    }

    #[test]
    fn all_null_columns_have_no_stats_and_keep_their_type() {
        for managed in [false, true] {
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
            let (segment, _budgets) = segment(&schema, managed);
            segment.append(batch.clone(), 0).unwrap();
            let snapshot = segment.snapshot().unwrap();
            assert_eq!(snapshot[0].columns()[0].as_ref(), batch.column(0).as_ref());
            assert_eq!(snapshot[0].columns()[1].as_ref(), batch.column(1).as_ref());
            assert!(segment.buffer.read().unwrap().stats.get("i16").is_none());
        }
    }

    #[test]
    fn utf8_view_columns_are_stored_like_utf8_and_keep_their_type() {
        use datafusion::arrow::array::StringViewArray;
        for managed in [false, true] {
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
            let (segment, _budgets) = segment(&schema, managed);
            segment.append(batch.clone(), 0).unwrap();
            let snapshot = segment.snapshot().unwrap();
            assert_eq!(snapshot[0].schema().fields(), schema.fields());
            assert_eq!(snapshot[0].column(0).as_ref(), batch.column(0).as_ref());
            assert_eq!(snapshot[0].column(1).as_ref(), batch.column(1).as_ref());
        }
    }

    #[test]
    fn append_peak_of_a_utf8_view_batch_equals_that_of_the_same_utf8_batch() {
        use datafusion::arrow::array::StringViewArray;
        let values = vec![
            Some("a"),
            None,
            Some("a longer string than twelve bytes"),
            Some("a"),
        ];
        let view_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)]));
        let utf8_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let view = RecordBatch::try_new(
            Arc::clone(&view_schema),
            vec![Arc::new(StringViewArray::from(values.clone()))],
        )
        .unwrap();
        let utf8 = RecordBatch::try_new(
            Arc::clone(&utf8_schema),
            vec![Arc::new(StringArray::from(values))],
        )
        .unwrap();
        let (view_segment, _view_budgets) = segment(&view_schema, true);
        let (utf8_segment, _utf8_budgets) = segment(&utf8_schema, true);
        assert_eq!(
            view_segment.required_append_peak(&view).unwrap(),
            utf8_segment.required_append_peak(&utf8).unwrap()
        );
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
