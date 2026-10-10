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
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, BooleanBuilder, Float64Array, Float64Builder, Int32Array,
    Int64Array, Int64Builder, RecordBatch, StringArray, StringBuilder, StringDictionaryBuilder,
};
use datafusion::arrow::datatypes::{
    DataType, Field, Int8Type, Int16Type, Int32Type, Int64Type, Schema, SchemaRef, UInt8Type,
    UInt16Type, UInt32Type, UInt64Type,
};
use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use roaring::RoaringBitmap;

use crate::cache_memory_pool::{
    BufferRegistryPlan, SharedCacheMemoryPool, WorkerMemoryKind, WorkerMemoryReservation,
};
use crate::ingestion::forward_index::DictColumn;
use crate::segment_indexes::{ColumnStatValue, ColumnStats};
use crate::segment_query::{
    AggFunction, AggregateExpr, AggregationRequest, Segment, build_datafusion_agg_expr,
    build_empty_result_schema, compute_hll_sketches_for_scan, filter_batches_by_bitmap,
    hll_column_names,
};

/// Checked admission failures can be inspected through an anyhow error chain.
#[derive(Debug)]
pub enum MutableMemoryAdmission {
    /// The prospective allocated segment exceeds its per-segment byte limit.
    /// `empty` distinguishes an indivisible oversized append from seal-needed.
    SegmentLimit {
        limit: usize,
        required: usize,
        empty: bool,
    },
    /// Additional bytes required for this append/snapshot could not be admitted.
    WorkerCapacity {
        required: usize,
        source: datafusion::common::DataFusionError,
    },
}

impl std::fmt::Display for MutableMemoryAdmission {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SegmentLimit {
                limit,
                required,
                empty,
            } => write!(
                formatter,
                "mutable segment byte limit {limit}: {required} bytes required (empty={empty})"
            ),
            Self::WorkerCapacity { required, source } => write!(
                formatter,
                "worker admission needs {required} additional bytes: {source}"
            ),
        }
    }
}
impl std::error::Error for MutableMemoryAdmission {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::WorkerCapacity { source, .. } => Some(source),
            Self::SegmentLimit { .. } => None,
        }
    }
}

#[derive(Debug)]
struct MutableRegistryBinding {
    registry: crate::bitmap_registry::BitmapRegistry,
    table: String,
    _allocation: WorkerMemoryReservation,
}

#[derive(Debug)]
struct MutableMemory {
    pool: Arc<SharedCacheMemoryPool>,
    retained: WorkerMemoryReservation,
    validity: WorkerMemoryReservation,
    validity_vector_bytes: usize,
    future_validity: Option<Arc<WorkerMemoryReservation>>,
    future_registry: Mutex<Option<BufferRegistryPlan>>,
    registry_binding: Option<MutableRegistryBinding>,
    future_install: Option<crate::bitmap_registry::RegistryInstallPlan>,
    upsert: bool,
    capture_limit: usize,
    byte_limit: usize,
}

/// Bound for copying visible batch values into Arrow output buffers.
///
/// Uses logical payload lengths instead of slice backing capacities, without
/// allocating data or measurement arrays. Each output buffer is rounded to
/// Arrow's 64-byte allocation boundary.
pub fn materialized_batch_bytes(batch: &RecordBatch) -> Result<usize> {
    batch.columns().iter().try_fold(0usize, |total, array| {
        total
            .checked_add(materialized_array_bytes(array.as_ref(), 0, array.len())?)
            .context("materialized batch size overflow")
    })
}

/// Plan the destination buffers before a schema-alignment cast. Dictionary
/// values are counted once for every visible key when the target is decoded.
pub fn materialized_batch_bytes_as(batch: &RecordBatch, target: &Schema) -> Result<usize> {
    anyhow::ensure!(
        batch.num_columns() == target.fields().len(),
        "cast schema column count mismatch"
    );
    batch
        .columns()
        .iter()
        .zip(target.fields())
        .try_fold(0usize, |total, (array, field)| {
            total
                .checked_add(materialized_array_bytes_as(
                    array.as_ref(),
                    0,
                    array.len(),
                    field.data_type(),
                )?)
                .context("cast materialization size overflow")
        })
}

fn null_target_bytes(target: &DataType, rows: usize) -> Result<usize> {
    let nulls = rounded_buffer_bytes(rows.div_ceil(8))?;
    let values = if let Some(width) = target.primitive_width() {
        rounded_buffer_bytes(
            rows.checked_mul(width)
                .context("null target width overflow")?,
        )?
    } else {
        match target {
            DataType::Null => 0,
            DataType::Boolean => rounded_buffer_bytes(rows.div_ceil(8))?,
            DataType::FixedSizeBinary(width) => rounded_buffer_bytes(
                rows.checked_mul(usize::try_from(*width)?)
                    .context("null fixed binary layout overflow")?,
            )?,
            DataType::Utf8 | DataType::Binary => rounded_buffer_bytes(
                rows.checked_add(1)
                    .and_then(|count| count.checked_mul(4))
                    .context("null target offsets overflow")?,
            )?,
            DataType::LargeUtf8 | DataType::LargeBinary => rounded_buffer_bytes(
                rows.checked_add(1)
                    .and_then(|count| count.checked_mul(8))
                    .context("null target offsets overflow")?,
            )?,
            DataType::Utf8View | DataType::BinaryView => {
                rounded_buffer_bytes(rows.checked_mul(16).context("null view slots overflow")?)?
            }
            DataType::List(field) | DataType::Map(field, _) => rounded_buffer_bytes(
                rows.checked_add(1)
                    .and_then(|count| count.checked_mul(4))
                    .context("null list offsets overflow")?,
            )?
            .checked_add(null_target_bytes(field.data_type(), 0)?)
            .context("null list child overflow")?,
            DataType::LargeList(field) => rounded_buffer_bytes(
                rows.checked_add(1)
                    .and_then(|count| count.checked_mul(8))
                    .context("null list offsets overflow")?,
            )?
            .checked_add(null_target_bytes(field.data_type(), 0)?)
            .context("null list child overflow")?,
            DataType::ListView(field) | DataType::LargeListView(field) => rounded_buffer_bytes(
                rows.checked_mul(if matches!(target, DataType::LargeListView(_)) {
                    16
                } else {
                    8
                })
                .context("null list view slots overflow")?,
            )?
            .checked_add(null_target_bytes(field.data_type(), 0)?)
            .context("null view child overflow")?,
            DataType::FixedSizeList(field, width) => null_target_bytes(
                field.data_type(),
                rows.checked_mul(usize::try_from(*width)?)
                    .context("null fixed-list child extent overflow")?,
            )?,
            DataType::Struct(fields) => fields.iter().try_fold(0usize, |bytes, field| {
                bytes
                    .checked_add(null_target_bytes(field.data_type(), rows)?)
                    .context("null struct child overflow")
            })?,
            DataType::Dictionary(key, value) => null_target_bytes(key, rows)?
                .checked_add(null_target_bytes(value, 0)?)
                .context("null dictionary layout overflow")?,
            other => bail!("unsupported null target layout: {other}"),
        }
    };
    values
        .checked_add(nulls)
        .context("null target layout overflow")
}

fn decoded_value_bytes(array: &dyn Array, row: usize, target: &DataType) -> Result<usize> {
    if array.is_null(row) {
        return if target.is_nested() {
            null_target_bytes(target, 1)
        } else {
            Ok(0)
        };
    }
    macro_rules! dictionary {
        ($type:ty) => {{
            let dictionary = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::DictionaryArray<$type>>()
                .context("dictionary key type mismatch")?;
            let key = usize::try_from(dictionary.keys().value(row))?;
            decoded_value_bytes(dictionary.values().as_ref(), key, target)
        }};
    }
    match array.data_type() {
        DataType::Dictionary(key, _) => {
            return match key.as_ref() {
                DataType::Int8 => dictionary!(Int8Type),
                DataType::Int16 => dictionary!(Int16Type),
                DataType::Int32 => dictionary!(Int32Type),
                DataType::Int64 => dictionary!(Int64Type),
                DataType::UInt8 => dictionary!(UInt8Type),
                DataType::UInt16 => dictionary!(UInt16Type),
                DataType::UInt32 => dictionary!(UInt32Type),
                DataType::UInt64 => dictionary!(UInt64Type),
                other => bail!("unsupported dictionary key type: {other}"),
            };
        }
        DataType::Utf8 => {
            return Ok(array
                .as_any()
                .downcast_ref::<StringArray>()
                .context("string type mismatch")?
                .value(row)
                .len());
        }
        DataType::LargeUtf8 => {
            return Ok(array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::LargeStringArray>()
                .context("large string type mismatch")?
                .value(row)
                .len());
        }
        DataType::Binary => {
            return Ok(array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::BinaryArray>()
                .context("binary type mismatch")?
                .value(row)
                .len());
        }
        DataType::LargeBinary => {
            return Ok(array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::LargeBinaryArray>()
                .context("large binary type mismatch")?
                .value(row)
                .len());
        }
        DataType::Utf8View => {
            return Ok(array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringViewArray>()
                .context("string view type mismatch")?
                .value(row)
                .len());
        }
        DataType::BinaryView => {
            return Ok(array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::BinaryViewArray>()
                .context("binary view type mismatch")?
                .value(row)
                .len());
        }
        _ => {}
    }
    // Numeric/date formatting has a bounded representation. Schema alignment
    // ordinarily preserves those types; this lane also covers explicit casts.
    if array.data_type().primitive_width().is_some()
        || matches!(array.data_type(), DataType::Boolean)
    {
        return Ok(1024);
    }
    materialized_array_bytes_as(array, row, 1, target)
}

fn materialized_array_bytes_as(
    array: &dyn Array,
    start: usize,
    len: usize,
    target: &DataType,
) -> Result<usize> {
    use datafusion::arrow::array::FixedSizeListArray;
    if array.data_type() == target {
        return materialized_array_bytes(array, start, len);
    }
    // A cast may introduce nulls (including dictionary values containing nulls).
    let nulls = rounded_buffer_bytes(len.div_ceil(8))?;
    if let Some(width) = target.primitive_width() {
        return rounded_buffer_bytes(
            len.checked_mul(width)
                .context("cast primitive size overflow")?,
        )?
        .checked_add(nulls)
        .context("cast size overflow");
    }
    if matches!(
        target,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::Utf8View
            | DataType::BinaryView
    ) {
        return materialized_variable_cast_bytes(array, start, len, target, nulls);
    }
    let values = match (array.data_type(), target) {
        (
            DataType::List(_) | DataType::LargeList(_),
            DataType::List(field) | DataType::LargeList(field),
        ) => materialized_list_cast_bytes(array, start, len, target, field)?,
        (DataType::FixedSizeList(_, width), DataType::FixedSizeList(field, target_width))
            if width == target_width =>
        {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .context("fixed list cast type mismatch")?;
            let width = usize::try_from(*width)?;
            materialized_array_bytes_as(
                list.values().as_ref(),
                start
                    .checked_mul(width)
                    .context("fixed list start overflow")?,
                len.checked_mul(width)
                    .context("fixed list length overflow")?,
                field.data_type(),
            )?
        }
        (DataType::Struct(_), DataType::Struct(fields)) => {
            materialized_struct_cast_bytes(array, start, len, fields)?
        }
        (DataType::Map(_, _), DataType::Map(field, _)) => {
            let map = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::MapArray>()
                .context("map cast type mismatch")?;
            let begin = usize::try_from(map.value_offsets()[start])?;
            let end = usize::try_from(map.value_offsets()[start + len])?;
            rounded_buffer_bytes((len + 1).checked_mul(4).context("map offsets overflow")?)?
                + materialized_array_bytes_as(map.entries(), begin, end - begin, field.data_type())?
        }
        (_, DataType::FixedSizeBinary(width)) => rounded_buffer_bytes(
            len.checked_mul(usize::try_from(*width)?)
                .context("fixed binary cast size overflow")?,
        )?,
        (_, DataType::Boolean) => rounded_buffer_bytes(len.div_ceil(8))?,
        (_, DataType::Null) => 0,
        (DataType::Dictionary(_, _), _) => {
            (start..start + len).try_fold(0usize, |total, row| {
                total
                    .checked_add(decoded_value_bytes(array, row, target)?)
                    .context("dictionary cast size overflow")
            })?
        }
        _ => bail!(
            "unsupported schema-alignment layout {} to {target}",
            array.data_type()
        ),
    };
    values.checked_add(nulls).context("cast size overflow")
}

fn materialized_struct_cast_bytes(
    array: &dyn Array,
    start: usize,
    len: usize,
    fields: &datafusion::arrow::datatypes::Fields,
) -> Result<usize> {
    use datafusion::arrow::array::StructArray;
    let structure = array
        .as_any()
        .downcast_ref::<StructArray>()
        .context("struct cast type mismatch")?;
    anyhow::ensure!(
        structure.num_columns() == fields.len(),
        "struct cast field count mismatch"
    );
    structure
        .columns()
        .iter()
        .zip(fields)
        .try_fold(0usize, |total, (column, field)| {
            total
                .checked_add(materialized_array_bytes_as(
                    column.as_ref(),
                    start,
                    len,
                    field.data_type(),
                )?)
                .context("struct cast size overflow")
        })
}

fn materialized_variable_cast_bytes(
    array: &dyn Array,
    start: usize,
    len: usize,
    target: &DataType,
    nulls: usize,
) -> Result<usize> {
    let payload = (start..start + len).try_fold(0usize, |total, row| {
        total
            .checked_add(decoded_value_bytes(array, row, target)?)
            .context("decoded cast payload overflow")
    })?;
    let offsets = match target {
        DataType::Utf8View | DataType::BinaryView => len.checked_mul(16),
        DataType::LargeUtf8 | DataType::LargeBinary => (len + 1).checked_mul(8),
        _ => (len + 1).checked_mul(4),
    }
    .context("cast offsets overflow")?;
    rounded_buffer_bytes(payload)?
        .checked_add(rounded_buffer_bytes(offsets)?)
        .and_then(|v| v.checked_add(nulls))
        .context("cast size overflow")
}

fn materialized_list_cast_bytes(
    array: &dyn Array,
    start: usize,
    len: usize,
    target: &DataType,
    field: &Field,
) -> Result<usize> {
    use datafusion::arrow::array::{LargeListArray, ListArray};
    let (values, begin, end) = match array.data_type() {
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .context("list cast type mismatch")?;
            (
                list.values(),
                usize::try_from(list.value_offsets()[start])?,
                usize::try_from(list.value_offsets()[start + len])?,
            )
        }
        DataType::LargeList(_) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .context("large list cast type mismatch")?;
            (
                list.values(),
                usize::try_from(list.value_offsets()[start])?,
                usize::try_from(list.value_offsets()[start + len])?,
            )
        }
        _ => bail!("list cast type mismatch"),
    };
    Ok(rounded_buffer_bytes(
        (len + 1)
            .checked_mul(if matches!(target, DataType::LargeList(_)) {
                8
            } else {
                4
            })
            .context("list offsets overflow")?,
    )? + materialized_array_bytes_as(values.as_ref(), begin, end - begin, field.data_type())?)
}

fn rounded_buffer_bytes(bytes: usize) -> Result<usize> {
    bytes
        .checked_add(63)
        .map(|bytes| bytes / 64 * 64)
        .context("Arrow buffer capacity overflow")
}

fn materialized_dictionary_bytes(array: &dyn Array, key: &DataType, len: usize) -> Result<usize> {
    macro_rules! dictionary {
        ($type:ty) => {{
            let dictionary = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::DictionaryArray<$type>>()
                .context("dictionary key type mismatch")?;
            rounded_buffer_bytes(
                len * std::mem::size_of::<
                    <$type as datafusion::arrow::datatypes::ArrowPrimitiveType>::Native,
                >(),
            )? + materialized_array_bytes(
                dictionary.values().as_ref(),
                0,
                dictionary.values().len(),
            )?
        }};
    }
    Ok(match key {
        DataType::Int8 => dictionary!(Int8Type),
        DataType::Int16 => dictionary!(Int16Type),
        DataType::Int32 => dictionary!(Int32Type),
        DataType::Int64 => dictionary!(Int64Type),
        DataType::UInt8 => dictionary!(UInt8Type),
        DataType::UInt16 => dictionary!(UInt16Type),
        DataType::UInt32 => dictionary!(UInt32Type),
        DataType::UInt64 => dictionary!(UInt64Type),
        other => bail!("unsupported dictionary key type: {other}"),
    })
}

fn materialized_array_bytes(array: &dyn Array, start: usize, len: usize) -> Result<usize> {
    use datafusion::arrow::array::{BinaryArray, LargeBinaryArray, LargeStringArray};
    let nulls = if array.nulls().is_some() {
        rounded_buffer_bytes(len.div_ceil(8))?
    } else {
        0
    };
    if let Some(width) = array.data_type().primitive_width() {
        return Ok(rounded_buffer_bytes(
            len.checked_mul(width)
                .context("primitive materialization overflow")?,
        )? + nulls);
    }
    macro_rules! bytes {
        ($type:ty, $offset:ty) => {{
            let values = array
                .as_any()
                .downcast_ref::<$type>()
                .context("byte array type mismatch")?;
            let offsets = values.value_offsets();
            let payload = usize::try_from(offsets[start + len] - offsets[start])
                .context("byte offsets overflow")?;
            rounded_buffer_bytes((len + 1) * std::mem::size_of::<$offset>())?
                + rounded_buffer_bytes(payload)?
        }};
    }
    let values = match array.data_type() {
        DataType::Null => 0,
        DataType::Boolean => rounded_buffer_bytes(len.div_ceil(8))?,
        DataType::Utf8 => bytes!(StringArray, i32),
        DataType::LargeUtf8 => bytes!(LargeStringArray, i64),
        DataType::Binary => bytes!(BinaryArray, i32),
        DataType::LargeBinary => bytes!(LargeBinaryArray, i64),
        DataType::FixedSizeBinary(width) => rounded_buffer_bytes(
            len.checked_mul(usize::try_from(*width)?)
                .context("binary materialization overflow")?,
        )?,
        DataType::Utf8View => {
            let values = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringViewArray>()
                .context("string view type mismatch")?;
            let payload = (start..start + len)
                .filter(|&row| !values.is_null(row))
                .try_fold(0usize, |total, row| {
                    total
                        .checked_add(values.value(row).len())
                        .context("string view payload overflow")
                })?;
            rounded_buffer_bytes(len.checked_mul(16).context("view buffer overflow")?)?
                + rounded_buffer_bytes(payload)?
        }
        DataType::BinaryView => {
            let values = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::BinaryViewArray>()
                .context("binary view type mismatch")?;
            let payload = (start..start + len)
                .filter(|&row| !values.is_null(row))
                .try_fold(0usize, |total, row| {
                    total
                        .checked_add(values.value(row).len())
                        .context("binary view payload overflow")
                })?;
            rounded_buffer_bytes(len.checked_mul(16).context("view buffer overflow")?)?
                + rounded_buffer_bytes(payload)?
        }
        DataType::Dictionary(key, _) => materialized_dictionary_bytes(array, key.as_ref(), len)?,
        _ => materialized_nested_array_bytes(array, start, len)?,
    };
    Ok(values + nulls)
}

fn materialized_nested_array_bytes(array: &dyn Array, start: usize, len: usize) -> Result<usize> {
    use datafusion::arrow::array::{FixedSizeListArray, LargeListArray, ListArray, StructArray};
    Ok(match array.data_type() {
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .context("list type mismatch")?;
            let begin = usize::try_from(list.value_offsets()[start])?;
            let end = usize::try_from(list.value_offsets()[start + len])?;
            rounded_buffer_bytes((len + 1) * std::mem::size_of::<i32>())?
                + materialized_array_bytes(list.values().as_ref(), begin, end - begin)?
        }
        DataType::LargeList(_) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .context("large list type mismatch")?;
            let begin = usize::try_from(list.value_offsets()[start])?;
            let end = usize::try_from(list.value_offsets()[start + len])?;
            rounded_buffer_bytes((len + 1) * std::mem::size_of::<i64>())?
                + materialized_array_bytes(list.values().as_ref(), begin, end - begin)?
        }
        DataType::FixedSizeList(_, width) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .context("fixed list type mismatch")?;
            let width = usize::try_from(*width)?;
            materialized_array_bytes(list.values().as_ref(), start * width, len * width)?
        }
        DataType::Map(_, _) => {
            let map = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::MapArray>()
                .context("map type mismatch")?;
            let begin = usize::try_from(map.value_offsets()[start])?;
            let end = usize::try_from(map.value_offsets()[start + len])?;
            rounded_buffer_bytes((len + 1).checked_mul(4).context("map offsets overflow")?)?
                + materialized_array_bytes(map.entries(), begin, end - begin)?
        }
        DataType::Struct(_) => {
            let structure = array
                .as_any()
                .downcast_ref::<StructArray>()
                .context("struct type mismatch")?;
            structure
                .columns()
                .iter()
                .try_fold(0usize, |total, column| -> Result<usize> {
                    Ok(total + materialized_array_bytes(column.as_ref(), start, len)?)
                })?
        }
        other => bail!("unsupported materialized Arrow layout: {other}"),
    })
}

const fn stats_table_bound(capacity: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    // std's SwissTable capacity corresponds to power-of-two buckets, with
    // at most 7/8 occupied. Account tuples, one control byte per bucket,
    // a full 16-byte control group, and alignment padding explicitly.
    let buckets = (capacity + 1).next_power_of_two();
    buckets * (std::mem::size_of::<(String, ColumnStats)>() + 1)
        + 16
        + std::mem::align_of::<(String, ColumnStats)>()
}

fn stats_payload_bytes(stats: &HashMap<String, ColumnStats>) -> usize {
    stats
        .iter()
        .map(|(name, stats)| {
            let bytes = |value: &ColumnStatValue| match value {
                ColumnStatValue::Bytes(bytes) => bytes.capacity(),
                _ => 0,
            };
            name.capacity() + bytes(&stats.min) + bytes(&stats.max)
        })
        .sum()
}

fn planned_array_buffer_slots(data_type: &DataType, rows: usize) -> usize {
    let layout = datafusion::arrow::array::layout(data_type);
    let own = layout.buffers.len()
        + usize::from(layout.can_contain_null_mask)
        + if layout.variadic { rows } else { 0 };
    let children = match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => planned_array_buffer_slots(field.data_type(), rows),
        DataType::Struct(fields) => fields
            .iter()
            .map(|field| planned_array_buffer_slots(field.data_type(), rows))
            .sum(),
        DataType::Union(fields, _) => fields
            .iter()
            .map(|(_, field)| planned_array_buffer_slots(field.data_type(), rows))
            .sum(),
        DataType::Dictionary(_, value) => planned_array_buffer_slots(value, rows),
        DataType::RunEndEncoded(ends, values) => {
            planned_array_buffer_slots(ends.data_type(), rows)
                + planned_array_buffer_slots(values.data_type(), rows)
        }
        _ => 0,
    };
    own + children
}

fn validity_vector_bound(rows: usize) -> usize {
    if rows == 0 {
        return 0;
    }
    // roaring 0.11 Container: key u16 + Store enum whose largest variant
    // contains a Vec<u16>. Include discriminant and alignment padding.
    let container = std::mem::size_of::<Vec<u16>>() + 2 * std::mem::size_of::<usize>();
    rows.div_ceil(1 << 16).max(4).next_power_of_two() * container
}

fn validity_capacity_bound(rows: usize, retained_vector: usize) -> usize {
    rows.div_ceil(1 << 16) * (1 << 13) + retained_vector.max(validity_vector_bound(rows))
}

fn claim_snapshot_batches(
    batches: Vec<RecordBatch>,
    grant: &mut Option<(Arc<SharedCacheMemoryPool>, WorkerMemoryReservation)>,
) -> Result<Vec<RecordBatch>> {
    if let Some((pool, charge)) = grant {
        batches
            .into_iter()
            .map(|batch| {
                pool.claim_batch_with_reservation(batch, charge)
                    .map_err(Into::into)
            })
            .collect()
    } else {
        Ok(batches)
    }
}

fn builder_capacity_bytes(builder: &dyn ArrayBuilder) -> usize {
    use datafusion::arrow::datatypes::{
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    };
    macro_rules! primitive {
        ($type:ty) => {
            if let Some(builder) = builder
                .as_any()
                .downcast_ref::<datafusion::arrow::array::PrimitiveBuilder<$type>>()
            {
                return builder.capacity() * 8 + builder.validity_capacity();
            }
        };
    }
    primitive!(datafusion::arrow::datatypes::Int64Type);
    primitive!(datafusion::arrow::datatypes::Float64Type);
    primitive!(TimestampSecondType);
    primitive!(TimestampMillisecondType);
    primitive!(TimestampMicrosecondType);
    primitive!(TimestampNanosecondType);
    if let Some(builder) = builder.as_any().downcast_ref::<BooleanBuilder>() {
        // BooleanBuilder exposes values capacity and validity presence; both
        // bitmaps use identical growth. Validity never exceeds values capacity.
        let values = builder.capacity().div_ceil(8);
        return values
            + if builder.validity_slice().is_some() {
                values
            } else {
                0
            };
    }
    0
}

// ─── Column builders ────────────────────────────────────────────────

const INITIAL_BUILDER_CAPACITY: usize = 4096;

fn make_builder(dt: &DataType) -> Result<Box<dyn ArrayBuilder>> {
    make_builder_with_capacity(dt, INITIAL_BUILDER_CAPACITY)
}

fn make_builder_with_capacity(dt: &DataType, capacity: usize) -> Result<Box<dyn ArrayBuilder>> {
    use datafusion::arrow::array::{
        TimestampMicrosecondBuilder, TimestampMillisecondBuilder, TimestampNanosecondBuilder,
        TimestampSecondBuilder,
    };
    use datafusion::arrow::datatypes::TimeUnit;
    match dt {
        DataType::Int64 => Ok(Box::new(Int64Builder::with_capacity(capacity))),
        DataType::Timestamp(TimeUnit::Second, _) => Ok(Box::new(
            TimestampSecondBuilder::with_capacity(capacity).with_data_type(dt.clone()),
        )),
        DataType::Timestamp(TimeUnit::Millisecond, _) => Ok(Box::new(
            TimestampMillisecondBuilder::with_capacity(capacity).with_data_type(dt.clone()),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(Box::new(
            TimestampMicrosecondBuilder::with_capacity(capacity).with_data_type(dt.clone()),
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(Box::new(
            TimestampNanosecondBuilder::with_capacity(capacity).with_data_type(dt.clone()),
        )),
        DataType::Float64 => Ok(Box::new(Float64Builder::with_capacity(capacity))),
        DataType::Utf8 => Ok(Box::new(StringDictionaryBuilder::<Int32Type>::new())),
        DataType::Boolean => Ok(Box::new(BooleanBuilder::with_capacity(capacity))),
        other => bail!("unsupported column type for builder: {other}"),
    }
}

/// Copy values of a typed timestamp array into its matching builder.
fn append_timestamp_values<T>(builder: &mut dyn ArrayBuilder, array: &dyn Array) -> Result<()>
where
    T: datafusion::arrow::datatypes::ArrowTimestampType,
{
    let arr = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::PrimitiveArray<T>>()
        .context("timestamp array type does not match its schema unit")?;
    let b = builder
        .as_any_mut()
        .downcast_mut::<datafusion::arrow::array::PrimitiveBuilder<T>>()
        .context("timestamp builder type does not match its schema unit")?;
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
        DataType::Timestamp(unit, _) => {
            use datafusion::arrow::datatypes::{
                TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
                TimestampNanosecondType, TimestampSecondType,
            };
            match unit {
                TimeUnit::Second => {
                    append_timestamp_values::<TimestampSecondType>(builder, array)?;
                }
                TimeUnit::Millisecond => {
                    append_timestamp_values::<TimestampMillisecondType>(builder, array)?;
                }
                TimeUnit::Microsecond => {
                    append_timestamp_values::<TimestampMicrosecondType>(builder, array)?;
                }
                TimeUnit::Nanosecond => {
                    append_timestamp_values::<TimestampNanosecondType>(builder, array)?;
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

/// Min/max of one appended array as [`ColumnStatValue`]s, for the buffer's
/// per-column statistics.
///
/// Timestamp values are normalized to epoch MILLISECONDS so they compare in
/// the same unit as predicate bounds (the optimizer normalizes all Timestamp
/// literals to millis). The min is floored and the max is ceiled so sub-
/// millisecond truncation can only WIDEN the range — pruning stays sound.
/// Returns `None` for types without stats support (e.g. Boolean) and for
/// all-null arrays; absent stats simply never prune.
fn array_min_max(array: &dyn Array) -> Option<(ColumnStatValue, ColumnStatValue)> {
    use datafusion::arrow::compute;
    use datafusion::arrow::datatypes::TimeUnit;

    match array.data_type() {
        DataType::Int64 => {
            let arr = array.as_any().downcast_ref::<Int64Array>()?;
            Some((
                ColumnStatValue::Int64(compute::min(arr)?),
                ColumnStatValue::Int64(compute::max(arr)?),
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

/// Widen the stats entry for `column` to cover a new batch's min/max.
fn merge_column_stats(
    stats: &mut HashMap<String, ColumnStats>,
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
            column.to_owned(),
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
    memory: Option<MutableMemory>,
    frozen_capacity_bytes: usize,
    frozen_registry_slots: usize,
    frozen_registry_headers: usize,
    managed_active_capacity: usize,
    /// Internal output schema: strings as Dictionary<Int32,Utf8>, others native.
    output_schema: SchemaRef,
    /// Sub-schema of the non-string columns (order matches `Primitive` indices).
    ns_schema: SchemaRef,
    /// Per output column, where its data lives.
    sources: Vec<ColSource>,
    /// Active (in-flight) non-string column builders.
    ns_builders: Vec<Box<dyn ArrayBuilder>>,
    /// Frozen non-string sub-batches (parallel to `frozen_lens`).
    ns_frozen: Vec<RecordBatch>,
    /// Row count of each frozen chunk (authoritative even for all-string tables).
    frozen_lens: Vec<usize>,
    /// Segment-level string columns; hold ALL rows, never reset mid-segment.
    dicts: Vec<DictColumn>,
    /// Rows already frozen (doc-id offset of the active tail).
    frozen_rows: usize,
    /// Active (in-flight) rows not yet frozen.
    active_rows: usize,
    /// Per-column min/max over every appended row, keyed by column name.
    /// Timestamp values are normalized to epoch milliseconds (matching how
    /// the optimizer normalizes predicate literals). Used by
    /// [`MutableSegment::build_filter`] for stats pruning — the in-memory
    /// equivalent of Parquet footer statistics. Cleared on [`Self::reset`].
    stats: HashMap<String, ColumnStats>,
}

const BUILDER_FLUSH_THRESHOLD: usize = 10_000;
// A complete incoming batch is admitted atomically. Small Kafka messages share
// this bounded chunk; a larger batch gets its own power-of-two chunk.
const MANAGED_CHUNK_ROWS: usize = 128;

struct ValidityAppendGrants {
    validity: Option<WorkerMemoryReservation>,
    scratch: Option<WorkerMemoryReservation>,
    future: Option<WorkerMemoryReservation>,
    replace_future: bool,
}

fn reserve_validity_append(
    buffer: &SegmentBuffer,
    row_count: usize,
    enabled: bool,
) -> Result<ValidityAppendGrants> {
    let mut validity_grant = None;
    let mut validity_scratch = None;
    let mut future_validity_grant = None;
    let mut replace_future_validity = false;
    if enabled && let Some(memory) = buffer.memory.as_ref() {
        let rows = buffer
            .total_rows()
            .checked_add(row_count)
            .context("validity row count overflow")?;
        let bound = validity_capacity_bound(rows, memory.validity_vector_bytes);
        let additional = bound.saturating_sub(memory.validity.size());
        validity_grant = Some(
            memory
                .pool
                .try_reserve(WorkerMemoryKind::ResidentMetadata, additional)
                .map_err(|source| MutableMemoryAdmission::WorkerCapacity {
                    required: additional,
                    source,
                })?,
        );
        let future_bound = validity_capacity_bound(rows, validity_vector_bound(rows));
        let additional_future = match memory.future_validity.as_ref() {
            Some(quota) if Arc::strong_count(quota) == 1 => {
                future_bound.saturating_sub(quota.size())
            }
            _ => {
                replace_future_validity = true;
                future_bound
            }
        };
        future_validity_grant = Some(
            memory
                .pool
                .try_reserve(WorkerMemoryKind::ResidentMetadata, additional_future)
                .map_err(|source| MutableMemoryAdmission::WorkerCapacity {
                    required: additional_future,
                    source,
                })?,
        );
        // A 4097th single insert briefly retains the grown u16 array
        // (8192 slots) while materializing an 8192-byte bitmap.
        let conversion = if row_count != 0 {
            8192 * std::mem::size_of::<u16>()
        } else {
            0
        };
        validity_scratch = Some(
            memory
                .pool
                .try_reserve(WorkerMemoryKind::ResidentMetadata, conversion)
                .map_err(|source| MutableMemoryAdmission::WorkerCapacity {
                    required: conversion,
                    source,
                })?,
        );
    }
    Ok(ValidityAppendGrants {
        validity: validity_grant,
        scratch: validity_scratch,
        future: future_validity_grant,
        replace_future: replace_future_validity,
    })
}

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
            } else if let Some(dict) = col
                .as_any()
                .downcast_ref::<datafusion::arrow::array::DictionaryArray<Int32Type>>()
                && target_type == &DataType::Utf8
                && let Some(values) = dict.values().as_any().downcast_ref::<StringArray>()
            {
                let payload = dict
                    .keys()
                    .iter()
                    .flatten()
                    .map(|key| {
                        values
                            .value(usize::try_from(key).expect("dictionary keys are nonnegative"))
                            .len()
                    })
                    .sum();
                let mut builder = StringBuilder::with_capacity(dict.len(), payload);
                for key in dict.keys() {
                    builder.append_option(key.map(|key| {
                        values.value(usize::try_from(key).expect("dictionary keys are nonnegative"))
                    }));
                }
                Arc::new(builder.finish()) as ArrayRef
            } else {
                datafusion::arrow::compute::cast(col.as_ref(), target_type)
                    .unwrap_or_else(|_| Arc::clone(col))
            }
        })
        .collect();
    RecordBatch::try_new(Arc::clone(table_schema), columns)
        .context("failed to cast batch to table schema")
}

/// Dict ID of `value` within a dictionary's values array, or `-1` if absent.
/// A `-1` key matches no row, so an unknown equality value filters the segment
/// to empty (its rows can't contain a value this segment never interned).
fn dict_id_of(values: &ArrayRef, value: &str) -> Result<i32> {
    let arr = values
        .as_any()
        .downcast_ref::<StringArray>()
        .context("expected Utf8 dictionary values")?;
    for i in 0..arr.len() {
        if !arr.is_null(i) && arr.value(i) == value {
            return i32::try_from(i).context("dict ID exceeds i32");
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
        let mut ns_builders: Vec<Box<dyn ArrayBuilder>> = Vec::new();
        let mut dict_count = 0usize;

        for field in table_schema.fields() {
            if field.data_type() == &DataType::Utf8 {
                output_fields.push(Field::new(
                    field.name(),
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    field.is_nullable(),
                ));
                sources.push(ColSource::Dict(dict_count));
                dict_count += 1;
            } else {
                let ns_idx = ns_builders.len();
                ns_builders.push(make_builder(field.data_type())?);
                ns_fields.push(field.as_ref().clone());
                output_fields.push(field.as_ref().clone());
                sources.push(ColSource::Primitive(ns_idx));
            }
        }

        let dicts = (0..dict_count).map(|_| DictColumn::default()).collect();

        Ok(Self {
            memory: None,
            frozen_capacity_bytes: 0,
            frozen_registry_slots: 0,
            frozen_registry_headers: 0,
            managed_active_capacity: 0,
            output_schema: Arc::new(Schema::new(output_fields)),
            ns_schema: Arc::new(Schema::new(ns_fields)),
            sources,
            ns_builders,
            ns_frozen: Vec::with_capacity(16),
            frozen_lens: Vec::with_capacity(16),
            dicts,
            frozen_rows: 0,
            active_rows: 0,
            stats: HashMap::new(),
        })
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
                    append_array_to_builder(self.ns_builders[ns_idx].as_mut(), array)?;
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
                .map(datafusion::arrow::array::ArrayBuilder::finish)
                .collect();
            let batch = RecordBatch::try_new(Arc::clone(&self.ns_schema), arrays)
                .context("failed to freeze non-string columns")?;
            self.frozen_capacity_bytes += batch.get_array_memory_size();
            self.ns_frozen.push(batch);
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
        let dict_values: Vec<ArrayRef> = self.dicts.iter().map(DictColumn::values_array).collect();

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
                .map(datafusion::arrow::array::ArrayBuilder::finish_cloned)
                .collect();
            out.push(self.assemble(&ns_cols, offset, self.active_rows, &dict_values)?);
        }
        Ok(out)
    }

    /// Assemble only live physical windows; keep original doc IDs until filtering.
    /// This avoids constructing dictionary/key arrays for dead chunks and trims
    /// dead prefixes/suffixes before Arrow filtering or dictionary casts.
    fn raw_live_batches(&self, bitmap: &RoaringBitmap) -> Result<Vec<RecordBatch>> {
        if bitmap.is_empty() || self.is_empty() {
            return Ok(Vec::new());
        }
        let dict_values: Vec<ArrayRef> = self.dicts.iter().map(DictColumn::values_array).collect();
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
                    .map(datafusion::arrow::array::ArrayBuilder::finish_cloned)
                    .collect();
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

    /// Build aggregation-specific batches directly from storage, bypassing
    /// `raw_batches()`.
    ///
    /// `emit_plan` describes how each output column should be emitted:
    /// - `DictAsInt32`: reads `keys_slice` directly — O(rows), no values array.
    /// - `DictAsUtf8`: builds values once, creates `DictionaryArray`, casts to Utf8.
    /// - `Primitive`: same as `raw_batches()` (from `ns_frozen` / active builders).
    ///
    /// Returns the batches plus a `values_map` for each `DictAsInt32` column
    /// (keyed by column name from `out_schema`) — built once via
    /// `DictColumn::values_array()` for the final ID→string mapping on the
    /// (small) result.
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
                        .or_insert_with(|| self.dicts[d].values_array());
                }
                AggColEmit::DictAsInt32(d) => {
                    let col_name = out_schema.field(col_pos).name().clone();
                    values_map
                        .entry(col_name)
                        .or_insert_with(|| self.dicts[d].values_array());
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
                .map(datafusion::arrow::array::ArrayBuilder::finish_cloned)
                .collect()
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
                    cols.push(self.dicts[d].keys_slice(start, len));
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
        let dict_values: Vec<ArrayRef> = self.dicts.iter().map(DictColumn::values_array).collect();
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
            .map(|b| b.finish_cloned().slice(local, 1))
            .collect();
        self.assemble(&ns_cols, doc_id, 1, &dict_values).map(Some)
    }

    /// Reset to empty after a freeze/flush.
    fn reset(&mut self) -> Result<()> {
        self.ns_frozen.clear();
        self.frozen_capacity_bytes = 0;
        self.frozen_registry_slots = 0;
        self.frozen_registry_headers = 0;
        self.managed_active_capacity = 0;
        self.frozen_lens.clear();
        self.frozen_rows = 0;
        self.active_rows = 0;
        self.stats.clear();
        for d in &mut self.dicts {
            d.clear();
        }
        if self.memory.is_none() {
            self.ns_builders = self
                .ns_schema
                .fields()
                .iter()
                .map(|field| make_builder(field.data_type()))
                .collect::<Result<Vec<_>>>()?;
        } else {
            // finish drops the active tail and leaves zero-capacity builders.
            // No replacement payload allocation is needed during retirement.
            for builder in &mut self.ns_builders {
                drop(builder.finish());
            }
        }
        let retained = self.retained_capacity_bytes();
        if let Some(memory) = &mut self.memory {
            memory
                .future_registry
                .get_mut()
                .map_err(|error| anyhow::anyhow!("mutable registry plan poisoned: {error}"))?
                .take();
            memory.retained.try_resize(retained)?;
        }
        Ok(())
    }

    fn retained_capacity_bytes(&self) -> usize {
        self.ns_builders
            .iter()
            .map(|builder| {
                builder_capacity_bytes(builder.as_ref()) + std::mem::size_of_val(builder.as_ref())
            })
            .sum::<usize>()
            + self
                .dicts
                .iter()
                .map(DictColumn::retained_memory_bytes)
                .sum::<usize>()
            + self.ns_builders.capacity() * std::mem::size_of::<Box<dyn ArrayBuilder>>()
            + self.sources.capacity() * std::mem::size_of::<ColSource>()
            + self.dicts.capacity() * std::mem::size_of::<DictColumn>()
            + self.ns_frozen.capacity() * std::mem::size_of::<RecordBatch>()
            + self.frozen_lens.capacity() * std::mem::size_of::<usize>()
            + stats_table_bound(self.stats.capacity())
            + stats_payload_bytes(&self.stats)
    }

    fn estimate_memory_bytes(&self) -> u64 {
        let pool = self.memory.as_ref().map(|memory| memory.pool.as_ref());
        let frozen = self.frozen_capacity_bytes;
        let keys = self
            .dicts
            .iter()
            .map(|dict| dict.frozen_memory_bytes(pool))
            .sum::<usize>();
        (self.retained_capacity_bytes()
            + frozen
            + keys
            + self
                .memory
                .as_ref()
                .map_or(0, |memory| memory.validity.size())) as u64
    }

    fn snapshot_allocation_bound(&self, expand_strings: bool) -> usize {
        let header_bytes = SharedCacheMemoryPool::buffer_claim_header_bytes();
        let frozen_headers = if self.memory.is_some() {
            self.frozen_registry_headers
        } else {
            self.ns_frozen
                .iter()
                .flat_map(RecordBatch::columns)
                .map(|array| SharedCacheMemoryPool::array_claim_header_bytes(&array.to_data()))
                .sum::<usize>()
        };
        let active_headers = if self.active_rows == 0 {
            0
        } else {
            SharedCacheMemoryPool::projected_batch_claim_header_bytes(
                &self.ns_schema,
                self.active_rows,
                0,
            )
            .unwrap_or(usize::MAX)
        };
        // Each dictionary batch has key + validity and UTF8 dictionary
        // offset + payload + validity slots. Aggregation can also publish the
        // dictionary values separately, requiring their three ownership slots.
        let chunks = self.frozen_lens.len() + usize::from(self.active_rows != 0);
        let dictionary_headers = self.dicts.len() * (chunks * 5 + 3) * header_bytes;
        let dictionaries = self
            .dicts
            .iter()
            .map(DictColumn::dictionary_array_bytes)
            .sum::<usize>();
        let expanded = if expand_strings {
            self.dicts.iter().map(DictColumn::expanded_utf8_bytes).sum()
        } else {
            0
        };
        let active = self
            .primitive_copy_bytes(self.active_rows)
            .unwrap_or(usize::MAX);
        let active_keys = self.dicts.len()
            * ((self.active_rows * 4).div_ceil(64) * 64
                + self.active_rows.div_ceil(8).div_ceil(64) * 64);
        // Active snapshots copy builders/keys. An upsert filter can then own
        // a second copy while the first is still live, unlike frozen buffers
        // whose source payload is already retained by its separate lease.
        let active_copies = if self.memory.as_ref().is_some_and(|memory| memory.upsert) {
            2
        } else {
            1
        };
        // A validity filter can copy every existing primitive/key backing buffer.
        let frozen = self.frozen_capacity_bytes
            + self
                .dicts
                .iter()
                .map(|dict| dict.frozen_memory_bytes(None))
                .sum::<usize>();
        let extents = [
            frozen_headers,
            active_headers.saturating_mul(active_copies),
            dictionary_headers,
            dictionaries,
            expanded,
            active
                .checked_add(active_keys)
                .and_then(|n| n.checked_mul(active_copies))
                .unwrap_or(usize::MAX),
            if self.memory.as_ref().is_some_and(|memory| memory.upsert) {
                frozen
            } else {
                0
            },
            self.memory
                .as_ref()
                .map_or(0, |memory| memory.validity.size()),
        ];
        extents
            .into_iter()
            .try_fold(0usize, usize::checked_add)
            .unwrap_or(usize::MAX)
    }

    fn reserve_snapshot(
        &self,
        kind: WorkerMemoryKind,
        expand_strings: bool,
    ) -> Result<Option<(Arc<SharedCacheMemoryPool>, WorkerMemoryReservation)>> {
        self.memory
            .as_ref()
            .map(|memory| {
                let bytes = self.snapshot_allocation_bound(expand_strings);
                let charge = memory.pool.try_reserve(kind, bytes).map_err(|source| {
                    MutableMemoryAdmission::WorkerCapacity {
                        required: bytes,
                        source,
                    }
                })?;
                Ok((Arc::clone(&memory.pool), charge))
            })
            .transpose()
    }

    fn primitive_copy_bytes(&self, rows: usize) -> Result<usize> {
        self.ns_schema
            .fields()
            .iter()
            .try_fold(0usize, |bytes, field| {
                let values = if field.data_type() == &DataType::Boolean {
                    rows.div_ceil(8)
                } else {
                    rows.checked_mul(8).context("copy extent overflow")?
                };
                let nulls = if field.is_nullable() {
                    rounded_buffer_bytes(rows.div_ceil(8))?
                } else {
                    0
                };
                bytes
                    .checked_add(rounded_buffer_bytes(values)?)
                    .and_then(|n| n.checked_add(nulls))
                    .context("copy extent overflow")
            })
    }

    fn prospective_compact_capture_bytes(
        &self,
        batch: &RecordBatch,
        memory: &MutableMemory,
    ) -> Result<usize> {
        let replaces = batch.num_rows()
            > self
                .managed_active_capacity
                .saturating_sub(self.active_rows);
        let copies = if memory.upsert { 2 } else { 1 };
        let future_active_rows = if replaces {
            batch.num_rows()
        } else {
            self.active_rows
                .checked_add(batch.num_rows())
                .context("active row extent overflow")?
        };
        let key_bytes = |rows: usize| {
            self.dicts.len() * ((rows * 4).div_ceil(64) * 64 + rows.div_ceil(8).div_ceil(64) * 64)
        };
        let future_active =
            self.primitive_copy_bytes(future_active_rows)? + key_bytes(future_active_rows);
        let old_active = self.primitive_copy_bytes(self.active_rows)? + key_bytes(self.active_rows);
        let growth = if replaces {
            future_active
        } else {
            future_active.saturating_sub(old_active)
        };
        // finish_cloned copies visible values, not the builder's spare capacity.
        // The original source payload keeps its own independent resident grant.
        let mut prospective = self
            .snapshot_allocation_bound(false)
            .checked_add(
                growth
                    .checked_mul(copies)
                    .context("capture backing extent overflow")?,
            )
            .context("capture extent overflow")?;
        if replaces && future_active_rows != 0 {
            prospective =
                self.prospective_chunk_headers(prospective, future_active_rows, copies)?;
            if self.active_rows != 0 {
                // A new frozen prefix retains its physical allocation and owner
                // headers. Include its post-freeze filter bound explicitly;
                // the old visible-copy allowance remains conservative scratch.
                let headers = SharedCacheMemoryPool::projected_batch_claim_header_bytes(
                    &self.ns_schema,
                    self.active_rows,
                    0,
                )?;
                prospective = prospective
                    .checked_add(headers)
                    .context("capture header extent overflow")?;
                if memory.upsert {
                    let payload = self
                        .ns_builders
                        .iter()
                        .map(|builder| builder_capacity_bytes(builder.as_ref()))
                        .sum::<usize>();
                    prospective = prospective
                        .checked_add(payload)
                        .and_then(|n| n.checked_add(key_bytes(self.active_rows)))
                        .and_then(|n| {
                            n.checked_add(
                                self.dicts.len()
                                    * 5
                                    * SharedCacheMemoryPool::buffer_claim_header_bytes(),
                            )
                        })
                        .context("frozen capture extent overflow")?;
                }
            }
        }
        if memory.upsert {
            let rows = self
                .total_rows()
                .checked_add(batch.num_rows())
                .context("capture rows overflow")?;
            prospective = prospective
                .checked_add(
                    validity_capacity_bound(rows, memory.validity_vector_bytes)
                        .saturating_sub(memory.validity.size()),
                )
                .context("capture validity extent overflow")?;
        }
        Ok(prospective)
    }

    fn prospective_chunk_headers(&self, bytes: usize, rows: usize, copies: usize) -> Result<usize> {
        let headers =
            SharedCacheMemoryPool::projected_batch_claim_header_bytes(&self.ns_schema, rows, 0)?;
        bytes
            .checked_add(
                headers
                    .checked_mul(copies)
                    .context("capture header extent overflow")?,
            )
            .and_then(|n| {
                n.checked_add(
                    self.dicts.len() * 5 * SharedCacheMemoryPool::buffer_claim_header_bytes(),
                )
            })
            .context("capture header extent overflow")
    }

    fn check_capture_limit(&self, batch: &RecordBatch, memory: &MutableMemory) -> Result<()> {
        let strings = self.sources.iter().enumerate().try_fold(
            0usize,
            |bytes, (column, source)| -> Result<usize> {
                if let ColSource::Dict(index) = *source {
                    let values = batch
                        .column(column)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .context("expected Utf8 capture input")?;
                    bytes
                        .checked_add(self.dicts[index].prospective_capture_bytes(values)?)
                        .context("capture string extent overflow")
                } else {
                    Ok(bytes)
                }
            },
        )?;
        let prospective_capture = strings
            .checked_add(self.prospective_compact_capture_bytes(batch, memory)?)
            .context("capture extent overflow")?;
        if prospective_capture > memory.capture_limit {
            return Err(MutableMemoryAdmission::SegmentLimit {
                limit: memory.capture_limit,
                required: prospective_capture,
                empty: self.is_empty(),
            }
            .into());
        }
        Ok(())
    }

    fn additional_metadata_bytes(&self, batch: &RecordBatch) -> Result<usize> {
        let mut additional = if self.ns_frozen.len() == self.ns_frozen.capacity() {
            (self.ns_frozen.len() + 1) * std::mem::size_of::<RecordBatch>()
        } else {
            0
        } + if self.frozen_lens.len() == self.frozen_lens.capacity() {
            (self.frozen_lens.len() + 1) * std::mem::size_of::<usize>()
        } else {
            0
        };
        if self.stats.capacity() < self.sources.len() {
            let buckets = self
                .sources
                .len()
                .checked_mul(8)
                .context("stats capacity overflow")?
                .div_ceil(7)
                .max(4)
                .checked_next_power_of_two()
                .context("stats table size overflow")?;
            additional += stats_table_bound(buckets - 1);
        }
        for (column, source) in self.sources.iter().enumerate() {
            if !self
                .stats
                .contains_key(self.output_schema.field(column).name())
            {
                additional += self.output_schema.field(column).name().len();
            }
            if let ColSource::Dict(_) = source {
                let values = batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("expected Utf8 stats input")?;
                additional += values
                    .iter()
                    .flatten()
                    .map(str::len)
                    .max()
                    .map_or(0, |bytes| bytes * 2);
            }
        }
        Ok(additional)
    }

    fn checked_append_grant(
        &self,
        batch: &RecordBatch,
    ) -> Result<(Arc<SharedCacheMemoryPool>, WorkerMemoryReservation)> {
        let memory = self
            .memory
            .as_ref()
            .context("checked append missing memory policy")?;
        let capacity = self.managed_append_capacity(batch.num_rows())?;
        let replaces = batch.num_rows()
            > self
                .managed_active_capacity
                .saturating_sub(self.active_rows);
        let primitive_bytes = self.managed_builder_growth(batch, capacity, replaces)?;
        // Existing builders remain charged while a replacement is allocated.
        // At a chunk boundary their charge transfers into immutable leases.
        let mut additional = primitive_bytes
            + std::mem::size_of::<RecordBatch>()
            + self.ns_schema.fields().len() * std::mem::size_of::<ArrayRef>()
            + SharedCacheMemoryPool::projected_batch_claim_header_bytes(
                &self.ns_schema,
                capacity,
                0,
            )?;
        if replaces {
            // Each assignment constructs a replacement Box before dropping
            // the old builder object, independently of its payload transfer.
            additional += self
                .ns_builders
                .iter()
                .map(|builder| std::mem::size_of_val(builder.as_ref()))
                .sum::<usize>();
        }
        if replaces && self.active_rows != 0 {
            additional += self.dicts.len()
                * ((self.active_rows * 4).div_ceil(64) * 64
                    + self.active_rows.div_ceil(8).div_ceil(64) * 64
                    + 2 * SharedCacheMemoryPool::buffer_claim_header_bytes());
        }
        for (column, source) in self.sources.iter().enumerate() {
            if let ColSource::Dict(index) = *source {
                let values = batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("expected Utf8 dictionary input")?;
                additional = additional
                    .checked_add(self.dicts[index].append_allocation_bound(values)?)
                    .context("append memory size overflow")?;
            }
        }
        self.check_capture_limit(batch, memory)?;
        additional += self.additional_metadata_bytes(batch)?;
        let validity_growth = if memory.upsert {
            validity_capacity_bound(
                self.total_rows() + batch.num_rows(),
                memory.validity_vector_bytes,
            )
            .saturating_sub(memory.validity.size())
        } else {
            0
        };
        let future_validity_growth = if memory.upsert {
            let rows = self.total_rows() + batch.num_rows();
            let needed = validity_capacity_bound(rows, validity_vector_bound(rows));
            match memory.future_validity.as_ref() {
                Some(quota) if Arc::strong_count(quota) == 1 => needed.saturating_sub(quota.size()),
                _ => needed,
            }
        } else {
            0
        };
        let segment_additional = additional + validity_growth + future_validity_growth;
        let existing_future_validity = memory
            .future_validity
            .as_ref()
            .map_or(0, |quota| quota.size());
        let required = usize::try_from(self.estimate_memory_bytes())?
            .checked_add(existing_future_validity)
            .context("segment future validity size overflow")?
            .checked_add(segment_additional)
            .context("segment memory size overflow")?;
        if required > memory.byte_limit {
            return Err(MutableMemoryAdmission::SegmentLimit {
                limit: memory.byte_limit,
                required,
                empty: self.is_empty(),
            }
            .into());
        }
        let pool = Arc::clone(&memory.pool);
        let grant = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, additional)
            .map_err(|source| MutableMemoryAdmission::WorkerCapacity {
                required: additional,
                source,
            })?;
        Ok((pool, grant))
    }

    fn registry_output_slots(&self) -> usize {
        let primitives = self.frozen_registry_slots
            + self
                .ns_schema
                .fields()
                .iter()
                .map(|field| planned_array_buffer_slots(field.data_type(), self.active_rows.max(1)))
                .sum::<usize>();
        let chunks = self.frozen_lens.len() + usize::from(self.active_rows != 0);
        primitives + self.dicts.len() * (chunks * 5 + 3)
    }

    fn managed_append_capacity(&self, rows: usize) -> Result<usize> {
        if rows
            <= self
                .managed_active_capacity
                .saturating_sub(self.active_rows)
        {
            return Ok(self.managed_active_capacity);
        }
        rows.max(MANAGED_CHUNK_ROWS)
            .checked_next_power_of_two()
            .context("managed chunk capacity overflow")
    }

    fn managed_builder_growth(
        &self,
        batch: &RecordBatch,
        capacity: usize,
        replaces: bool,
    ) -> Result<usize> {
        self.sources
            .iter()
            .enumerate()
            .try_fold(0usize, |bytes, (column, source)| {
                let ColSource::Primitive(index) = *source else {
                    return Ok(bytes);
                };
                let values = if self.ns_schema.field(index).data_type() == &DataType::Boolean {
                    capacity.div_ceil(8)
                } else {
                    capacity
                        .checked_mul(8)
                        .context("builder capacity overflow")?
                };
                // Arrow creates the null bitmap lazily on the first actual null.
                // Reserve that whole allocation before copying this input, without
                // borrowing an unrelated column's existing null-buffer charge.
                let nulls = if batch.column(column).null_count() == 0 {
                    0
                } else {
                    capacity.div_ceil(8).div_ceil(64) * 64
                };
                let needed = (values.div_ceil(64) * 64)
                    .checked_add(nulls)
                    .context("builder extent overflow")?;
                let growth = if replaces {
                    needed
                } else {
                    needed.saturating_sub(builder_capacity_bytes(self.ns_builders[index].as_ref()))
                };
                bytes.checked_add(growth).context("builder extent overflow")
            })
    }

    fn freeze_managed_active(
        &mut self,
        pool: &Arc<SharedCacheMemoryPool>,
        grant: &mut WorkerMemoryReservation,
    ) -> Result<()> {
        if self.active_rows == 0 {
            return Ok(());
        }
        let payload = self
            .ns_builders
            .iter()
            .map(|builder| builder_capacity_bytes(builder.as_ref()))
            .sum();
        let memory = self
            .memory
            .as_mut()
            .context("managed freeze missing policy")?;
        grant.merge(memory.retained.split_off(payload)?)?;
        let plan = memory
            .future_registry
            .get_mut()
            .map_err(|error| anyhow::anyhow!("mutable registry plan poisoned: {error}"))?
            .as_mut()
            .context("managed freeze missing registry plan")?;
        if !self.ns_builders.is_empty() {
            let arrays = self
                .ns_builders
                .iter_mut()
                .map(ArrayBuilder::finish)
                .collect();
            let batch = RecordBatch::try_new(Arc::clone(&self.ns_schema), arrays)?;
            let claimed = pool.claim_batch_with_reservation_and_plan(batch, grant, plan)?;
            for array in claimed.columns() {
                self.frozen_capacity_bytes += pool.array_memory_size(array.as_ref())
                    + pool.array_owner_header_bytes(&array.to_data());
                self.frozen_registry_slots +=
                    SharedCacheMemoryPool::array_buffer_slot_bound(&array.to_data());
                self.frozen_registry_headers +=
                    SharedCacheMemoryPool::array_claim_header_bytes(&array.to_data());
            }
            self.ns_frozen.reserve_exact(1);
            self.ns_frozen.push(claimed);
        }
        for dict in &mut self.dicts {
            dict.freeze_active();
            dict.claim_frozen_keys_with_plan(pool, grant, plan)?;
        }
        self.frozen_lens.reserve_exact(1);
        self.frozen_lens.push(self.active_rows);
        self.frozen_rows += self.active_rows;
        self.active_rows = 0;
        self.managed_active_capacity = 0;
        Ok(())
    }

    fn prepare_append_registry(&mut self, primitive: &RecordBatch) -> Result<()> {
        let append_slots = primitive
            .columns()
            .iter()
            .map(|array| SharedCacheMemoryPool::array_buffer_slot_bound(&array.to_data()))
            .sum::<usize>()
            + self.dicts.len() * 2;
        let capture_slots = self
            .registry_output_slots()
            .checked_add(append_slots)
            .and_then(|n| n.checked_add(self.dicts.len() * 6))
            .context("capture registry extent overflow")?;
        // Capture, concat, and take are distinct output representations. Each
        // may retain both its canonical allocation and its visible wrapper key.
        let concat_slots = capture_slots;
        let take_slots = capture_slots;
        let future_slots = capture_slots
            .checked_add(concat_slots)
            .and_then(|n| n.checked_add(take_slots))
            .and_then(|n| n.checked_add(append_slots))
            .and_then(|n| n.checked_mul(2))
            .context("future registry extent overflow")?;
        let primitive_headers = self.frozen_registry_headers
            + SharedCacheMemoryPool::projected_batch_claim_header_bytes(
                &self.ns_schema,
                self.active_rows + primitive.num_rows(),
                0,
            )? * 2;
        let dictionary_node = std::mem::size_of::<StringArray>()
            + std::mem::size_of::<datafusion::arrow::array::ArrayData>()
            + DataType::Utf8.size()
            + 4 * std::mem::size_of::<datafusion::arrow::buffer::Buffer>()
            + 2 * std::mem::size_of::<usize>();
        let batch_headers = std::mem::size_of::<RecordBatch>()
            + self.sources.len().max(4) * std::mem::size_of::<ArrayRef>();
        let capture_headers = primitive_headers
            .checked_add(
                self.dicts
                    .len()
                    .checked_mul(dictionary_node)
                    .and_then(|n| n.checked_mul(self.frozen_lens.len() + 3))
                    .context("dictionary header extent overflow")?,
            )
            .and_then(|n| n.checked_add(batch_headers.checked_mul(self.frozen_lens.len() + 3)?))
            .context("capture header extent overflow")?;
        let concat_headers = capture_headers;
        let take_headers = capture_headers;
        let future_headers = future_slots
            .checked_mul(SharedCacheMemoryPool::buffer_claim_header_bytes())
            .and_then(|n| n.checked_add(capture_headers))
            .and_then(|n| n.checked_add(concat_headers))
            .and_then(|n| n.checked_add(take_headers))
            .and_then(|n| n.checked_add(SharedCacheMemoryPool::batch_claim_header_bytes(primitive)))
            .context("future ownership header extent overflow")?;
        let memory = self
            .memory
            .as_mut()
            .context("registry planning missing memory policy")?;
        let plan = memory
            .future_registry
            .get_mut()
            .map_err(|error| anyhow::anyhow!("mutable registry plan poisoned: {error}"))?;
        if plan.is_none() {
            *plan = Some(memory.pool.reserve_future_buffer_slots(0)?);
        }
        let plan = plan.as_mut().context("registry plan missing")?;
        plan.prepare_splits(3)?;
        plan.reserve_headers(future_headers)?;
        plan.try_grow(future_slots.saturating_sub(plan.remaining_slots()))?;
        Ok(())
    }

    fn append_checked(&mut self, batch: &RecordBatch) -> Result<()> {
        // The temporary primitive view remains live alongside builder growth.
        // Admit its exact wrapper capacity before allocating or cloning columns.
        let (pool, mut grant) = self.checked_append_grant(batch)?;
        let mut primitives = Vec::with_capacity(self.ns_schema.fields().len());
        for (array, source) in batch.columns().iter().zip(&self.sources) {
            if matches!(source, ColSource::Primitive(_)) {
                primitives.push(Arc::clone(array));
            }
        }
        let primitive_batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.ns_schema),
            primitives,
            &datafusion::arrow::array::RecordBatchOptions::new()
                .with_row_count(Some(batch.num_rows())),
        )?;
        self.prepare_append_registry(&primitive_batch)
            .map_err(|error| {
                if let Some(source) = error.downcast_ref::<datafusion::common::DataFusionError>()
                    && let Some(required) =
                        crate::cache_memory_pool::registry_admission_required(source)
                {
                    return anyhow::Error::from(MutableMemoryAdmission::WorkerCapacity {
                        required,
                        source: datafusion::common::DataFusionError::ResourcesExhausted(
                            source.to_string(),
                        ),
                    });
                }
                error
            })?;
        let capacity = self.managed_append_capacity(batch.num_rows())?;
        if batch.num_rows()
            > self
                .managed_active_capacity
                .saturating_sub(self.active_rows)
        {
            self.freeze_managed_active(&pool, &mut grant)?;
            for (builder, field) in self.ns_builders.iter_mut().zip(self.ns_schema.fields()) {
                *builder = make_builder_with_capacity(field.data_type(), capacity)?;
            }
            self.managed_active_capacity = capacity;
        }
        self.stats
            .reserve(self.sources.len().saturating_sub(self.stats.len()));
        self.append_batch(batch)?;
        let retained = self.retained_capacity_bytes();
        let memory = self
            .memory
            .as_mut()
            .context("checked append lost memory policy")?;
        if retained > memory.retained.size() {
            let transfer = grant.split_off(retained - memory.retained.size())?;
            // Reassigning charges without readmitting requires one owned charge
            // for retained allocations; merge is provided by the worker pool.
            memory.retained.merge(transfer)?;
        } else {
            memory.retained.shrink(memory.retained.size() - retained);
        }
        Ok(())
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
    batches: Vec<RecordBatch>,
    values_map: HashMap<String, ArrayRef>,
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
    full: Option<Arc<Vec<RecordBatch>>>,
    /// Insertion-ordered shape → snapshot pairs; linear scan is faster than
    /// hashing at this size (≤ `MAX_AGG_SNAPSHOT_SHAPES` entries).
    agg: Vec<(Vec<AggColEmit>, Arc<AggSnapshot>)>,
}

impl SnapshotCache {
    const fn new(generation: u64) -> Self {
        Self {
            generation,
            full: None,
            agg: Vec::new(),
        }
    }

    /// Insert (or replace) the snapshot for one emit-plan shape, evicting the
    /// oldest-inserted shape when at capacity.
    fn insert_agg(&mut self, key: Vec<AggColEmit>, snapshot: Arc<AggSnapshot>) {
        if let Some(slot) = self.agg.iter_mut().find(|(k, _)| *k == key) {
            slot.1 = snapshot;
            return;
        }
        if self.agg.len() >= MAX_AGG_SNAPSHOT_SHAPES {
            self.agg.remove(0);
        }
        self.agg.push((key, snapshot));
    }

    /// Look up the cached snapshot for one emit-plan shape.
    fn get_agg(&self, key: &[AggColEmit]) -> Option<Arc<AggSnapshot>> {
        self.agg
            .iter()
            .find_map(|(k, v)| (k == key).then(|| Arc::clone(v)))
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
    mutation_gate: Arc<tokio::sync::Mutex<()>>,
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
    snapshot_generation: AtomicU64,
    snapshot_cache: RwLock<Option<SnapshotCache>>,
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
    /// Create a new, empty mutable segment for the given partition (append-only).
    pub fn new(schema: SchemaRef, partition: i32, start_offset: i64) -> Self {
        let buffer = SegmentBuffer::new(&schema).expect("failed to create segment buffer");
        Self {
            mutation_gate: Arc::new(tokio::sync::Mutex::new(())),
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
            mutation_gate: Arc::new(tokio::sync::Mutex::new(())),
            schema,
            partition,
            start_offset,
            created_at: std::sync::Mutex::new(Instant::now()),
            buffer: RwLock::new(buffer),
            num_rows: AtomicUsize::new(0),
            estimated_bytes: AtomicU64::new(0),
            latest_offset: AtomicI64::new(start_offset),
            valid_doc_ids: Some(RwLock::new(RoaringBitmap::new())),
            query_ctx: std::sync::OnceLock::new(),
            snapshot_generation: AtomicU64::new(0),
            snapshot_cache: RwLock::new(None),
            agg_snapshot_build_counter: AtomicU64::new(0),
            #[cfg(test)]
            snapshot_build_counter: AtomicU64::new(0),
            #[cfg(test)]
            snapshot_cast_row_counter: AtomicUsize::new(0),
        }
    }

    /// Hold a stable producer/capture boundary without renumbering document
    /// IDs. Coordination acquires this before PK/table locks and keeps it
    /// through producer bookkeeping or the complete capture/publish/retire step.
    pub async fn mutation_guard(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.mutation_gate).lock_owned().await
    }

    /// Opt into checked worker admission and a byte limit before the first row.
    ///
    /// # Errors
    /// Rejects nonempty segments, zero limits, or unavailable initial capacity.
    pub fn with_worker_memory(
        self,
        pool: Arc<SharedCacheMemoryPool>,
        byte_limit: usize,
    ) -> Result<Self> {
        {
            let mut buffer = self.buffer.write().map_err(|error| {
                anyhow::anyhow!("mutable segment policy lock poisoned: {error}")
            })?;
            anyhow::ensure!(
                buffer.is_empty(),
                "memory policy must be configured before appending rows"
            );
            anyhow::ensure!(
                byte_limit != 0,
                "mutable segment byte limit must be positive"
            );
            buffer.ns_builders = buffer
                .ns_schema
                .fields()
                .iter()
                .map(|field| make_builder_with_capacity(field.data_type(), 0))
                .collect::<Result<Vec<_>>>()?;
            let bytes = buffer.retained_capacity_bytes();
            if bytes > byte_limit {
                return Err(MutableMemoryAdmission::SegmentLimit {
                    limit: byte_limit,
                    required: bytes,
                    empty: true,
                }
                .into());
            }
            let retained = pool
                .try_reserve(WorkerMemoryKind::IngestionBuffers, bytes)
                .map_err(|source| MutableMemoryAdmission::WorkerCapacity {
                    required: bytes,
                    source,
                })?;
            buffer.memory = Some(MutableMemory {
                validity: pool.try_reserve(WorkerMemoryKind::ResidentMetadata, 0)?,
                validity_vector_bytes: 0,
                future_validity: None,
                future_registry: Mutex::new(None),
                registry_binding: None,
                future_install: None,
                upsert: self.valid_doc_ids.is_some(),
                capture_limit: if pool.seal_headroom_bytes() == 0 {
                    usize::MAX
                } else {
                    pool.seal_headroom_bytes() / 8
                },
                pool,
                retained,
                byte_limit,
            });
        }
        Ok(self)
    }

    /// Share the immutable validity allowance admitted before accepting rows.
    /// A failed/cancelled seal leaves the mutable owner's reference in place;
    /// successful retirement drops it while the immutable bitmap keeps its own.
    /// Coordination must reuse an existing bitmap on retry of the same segment
    /// identity, and must never construct two bitmaps under one shared quota.
    ///
    /// # Errors
    /// Rejects a capture larger than the current segment or missing preadmission.
    pub fn seal_validity_reservation(
        &self,
        rows: usize,
    ) -> Result<Option<Arc<WorkerMemoryReservation>>> {
        let buffer = self
            .buffer
            .read()
            .map_err(|error| anyhow::anyhow!("mutable validity quota lock poisoned: {error}"))?;
        anyhow::ensure!(
            rows <= buffer.total_rows(),
            "seal validity rows exceed the stable captured segment"
        );
        let Some(memory) = buffer.memory.as_ref().filter(|memory| memory.upsert) else {
            return Ok(None);
        };
        if rows == 0 {
            return Ok(None);
        }
        let quota = memory
            .future_validity
            .as_ref()
            .context("immutable validity allowance was not admitted before appending rows")?;
        let required = validity_capacity_bound(rows, validity_vector_bound(rows));
        anyhow::ensure!(
            quota.size() >= required,
            "immutable validity preadmission is smaller than captured bitmap allocation"
        );
        let quota = Arc::clone(quota);
        drop(buffer);
        Ok(Some(quota))
    }

    /// Attach a resident registry before this producer accepts its first row.
    /// Coordination supplies the same configured storage registry used by seal.
    pub fn configure_validity_registry(
        &self,
        registry: crate::bitmap_registry::BitmapRegistry,
        table: &str,
    ) -> Result<()> {
        let mut buffer = self
            .buffer
            .write()
            .map_err(|error| anyhow::anyhow!("mutable registry configuration lock: {error}"))?;
        anyhow::ensure!(
            buffer.is_empty(),
            "configure validity registry before append"
        );
        let memory = buffer
            .memory
            .as_mut()
            .context("validity registry requires explicit worker memory")?;
        anyhow::ensure!(
            memory.registry_binding.is_none(),
            "validity registry already configured"
        );
        let configured = registry
            .memory_pool()?
            .context("validity registry has no worker policy")?;
        anyhow::ensure!(
            Arc::ptr_eq(&memory.pool, &configured),
            "validity registry belongs to another worker"
        );
        let bytes = table
            .len()
            .checked_add(std::mem::size_of::<MutableRegistryBinding>())
            .context("mutable registry binding extent overflow")?;
        let allocation = memory
            .pool
            .try_reserve(WorkerMemoryKind::ResidentMetadata, bytes)?;
        memory.registry_binding = Some(MutableRegistryBinding {
            registry,
            table: table.to_owned(),
            _allocation: allocation,
        });
        drop(buffer);
        Ok(())
    }

    fn admit_future_registry_install(&self, rows: usize) -> Result<()> {
        if rows == 0 {
            return Ok(());
        }
        let mut buffer = self
            .buffer
            .write()
            .map_err(|error| anyhow::anyhow!("mutable future registry lock: {error}"))?;
        let Some(memory) = &mut buffer.memory else {
            return Ok(());
        };
        if memory.future_install.is_some() {
            return Ok(());
        }
        let Some(binding) = &memory.registry_binding else {
            return Ok(());
        };
        // Actual seal naming is table__p{partition:i32}__o{offset:i64}.
        // Signed extrema need 11/20 ASCII bytes, independently of final offset.
        let key_bytes = binding
            .table
            .len()
            .checked_add("__p".len())
            .and_then(|bytes| bytes.checked_add(11))
            .and_then(|bytes| bytes.checked_add("__o".len()))
            .and_then(|bytes| bytes.checked_add(20))
            .context("future seal key extent overflow")?;
        let plan = crate::bitmap_registry::reserve_segment_install(
            &binding.registry,
            &binding.table,
            key_bytes,
        )
        .map_err(|error| {
            if let Some(required) = error
                .downcast_ref::<crate::bitmap_registry::BitmapAdmissionDenied>()
                .map(|denial| denial.required)
            {
                return MutableMemoryAdmission::WorkerCapacity {
                    required,
                    source: datafusion::common::DataFusionError::External(error.into()),
                }
                .into();
            }
            error
        })?;
        memory.future_install = Some(plan);
        drop(buffer);
        Ok(())
    }

    /// Move this captured window's future install liability into `PendingSeal`.
    /// Retry retains the token and prepared target; a suffix obtains a new token
    /// before its own first append. Empty-window probes leave the token intact.
    pub fn take_seal_registry_install_plan(
        &self,
    ) -> Result<Option<crate::bitmap_registry::RegistryInstallPlan>> {
        let mut buffer = self
            .buffer
            .write()
            .map_err(|error| anyhow::anyhow!("mutable seal install plan lock: {error}"))?;
        if buffer.is_empty() {
            return Ok(None);
        }
        Ok(buffer
            .memory
            .as_mut()
            .and_then(|memory| memory.future_install.take()))
    }

    /// Capacity introspection never clones or finishes builder data.
    pub fn allocated_bytes(&self) -> Result<usize> {
        let buffer = self
            .buffer
            .read()
            .map_err(|error| anyhow::anyhow!("mutable segment capacity lock poisoned: {error}"))?;
        usize::try_from(buffer.estimate_memory_bytes())
            .context("mutable allocation size does not fit usize")
    }

    /// Upper bound for raw dictionary reconstruction, validity filtering, and
    /// expanded Utf8 output required by the seal capture. No data is cloned.
    pub fn seal_capture_scratch_bytes(&self) -> Result<usize> {
        let buffer = self
            .buffer
            .read()
            .map_err(|error| anyhow::anyhow!("mutable segment scratch lock poisoned: {error}"))?;
        Ok(buffer.snapshot_allocation_bound(true))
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
    #[allow(clippy::significant_drop_tightening, clippy::needless_pass_by_value)]
    pub fn append(&self, batch: RecordBatch, offset: i64) -> Result<u32> {
        self.append_with_visibility(&batch, offset, true)
            .map(|(row, _)| row)
    }

    /// Append replacement candidates without publishing any row as valid.
    /// The upsert transaction activates each row after predecessor callbacks.
    /// The caller must retain the returned conversion workspace through every
    /// activation callback, including detached work after async cancellation.
    pub fn append_unpublished(
        &self,
        batch: &RecordBatch,
        offset: i64,
    ) -> Result<(u32, Option<WorkerMemoryReservation>)> {
        anyhow::ensure!(self.is_upsert(), "hidden append requires upsert validity");
        self.append_with_visibility(batch, offset, false)
    }

    fn append_with_visibility(
        &self,
        batch: &RecordBatch,
        offset: i64,
        publish: bool,
    ) -> Result<(u32, Option<WorkerMemoryReservation>)> {
        anyhow::ensure!(
            batch.schema().fields() == self.schema.fields(),
            "mutable append schema does not match segment schema"
        );
        let row_count = batch.num_rows();
        self.admit_future_registry_install(row_count)?;
        self.snapshot_cache
            .write()
            .map_err(|error| {
                anyhow::anyhow!("mutable snapshot cache lock poisoned on append: {error}")
            })?
            .take();

        // Estimate byte size of the batch from Arrow column memory sizes.
        let batch_bytes: u64 = batch
            .columns()
            .iter()
            .map(|col| col.get_array_memory_size() as u64)
            .sum();

        // Lock ordering: buffer before valid_doc_ids.
        let (start_row, activation_scratch) = {
            let mut guard = self
                .buffer
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on append: {e}"))?;
            let start = u32::try_from(self.num_rows.load(Ordering::Relaxed))
                .context("row index overflow")?;

            start
                .checked_add(u32::try_from(row_count).context("append row extent exceeds u32")?)
                .context("append doc ID extent overflow")?;
            let ValidityAppendGrants {
                validity: validity_grant,
                scratch: validity_scratch,
                future: future_validity_grant,
                replace_future: replace_future_validity,
            } = reserve_validity_append(&guard, row_count, self.valid_doc_ids.is_some())?;
            if guard.memory.is_some() {
                guard.append_checked(batch)?;
            } else {
                guard.append_batch(batch)?;
            }
            self.num_rows.fetch_add(row_count, Ordering::Relaxed);
            self.estimated_bytes
                .fetch_add(batch_bytes, Ordering::Relaxed);

            if publish && let Some(ref bitmap_lock) = self.valid_doc_ids {
                let mut bitmap = bitmap_lock
                    .write()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on append: {e}"))?;
                for i in 0..row_count {
                    bitmap.insert(start + u32::try_from(i).context("row index overflow")?);
                }
                drop(bitmap);
            }

            if guard.memory.is_none() {
                guard.maybe_freeze_active()?;
            }
            if let Some(grant) = validity_grant
                && let Some(memory) = guard.memory.as_mut()
            {
                memory.validity_vector_bytes = memory
                    .validity_vector_bytes
                    .max(validity_vector_bound(usize::try_from(start)? + row_count));
                memory.validity.merge(grant)?;
            }
            if let Some(grant) = future_validity_grant
                && let Some(memory) = guard.memory.as_mut()
            {
                if replace_future_validity {
                    memory.future_validity = Some(Arc::new(grant));
                } else {
                    let quota = memory
                        .future_validity
                        .as_mut()
                        .context("future validity quota missing after admitted append")?;
                    let unique = Arc::get_mut(quota).context(
                        "future validity quota unexpectedly shared during producer mutation",
                    )?;
                    unique.merge(grant)?;
                }
            }
            let activation_scratch = if publish {
                drop(validity_scratch);
                None
            } else {
                validity_scratch
            };
            drop(guard);

            (start, activation_scratch)
        };

        self.latest_offset.store(offset, Ordering::Relaxed);
        self.snapshot_generation.fetch_add(1, Ordering::Release);
        Ok((start_row, activation_scratch))
    }

    /// Invalidate a row by clearing its bit in the validity bitmap.
    ///
    /// Called by the partition upsert manager when a newer record supersedes
    /// this row. No-op if the segment is append-only (no bitmap).
    pub fn invalidate_row(&self, row_index: u32) -> Result<()> {
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            {
                let mut bitmap = bitmap_lock.write().map_err(|e| {
                    anyhow::anyhow!("valid_doc_ids lock poisoned on invalidate: {e}")
                })?;
                bitmap.remove(row_index);
            }
            self.snapshot_generation.fetch_add(1, Ordering::Release);
        }
        Ok(())
    }

    /// Inspect visibility without materializing Arrow data.
    pub fn is_row_valid(&self, row_index: u32) -> Result<bool> {
        self.valid_doc_ids
            .as_ref()
            .map(|bitmap| {
                bitmap
                    .read()
                    .map(|bitmap| bitmap.contains(row_index))
                    .map_err(|e| anyhow::anyhow!("validity lock poisoned: {e}"))
            })
            .transpose()
            .map(|valid| valid.is_none_or(|valid| valid))
    }

    /// Mark a specific row as valid in the bitmap.
    ///
    /// Used during upsert to explicitly set a single row's bit (e.g. when
    /// appending a single record that was already added to the batch buffer).
    /// No-op if the segment is append-only (no bitmap).
    pub fn mark_row_valid(&self, row_index: u32) -> Result<()> {
        if self
            .buffer
            .read()
            .map_err(|error| anyhow::anyhow!("mutable validity lock poisoned: {error}"))?
            .memory
            .is_some()
        {
            anyhow::ensure!(
                usize::try_from(row_index)? < self.num_rows(),
                "cannot mark a row outside checked mutable storage"
            );
        }
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            {
                let mut bitmap = bitmap_lock.write().map_err(|e| {
                    anyhow::anyhow!("valid_doc_ids lock poisoned on mark_valid: {e}")
                })?;
                bitmap.insert(row_index);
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
        let mut row_grant;
        let row = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on read_row: {e}"))?;
            row_grant = guard
                .memory
                .as_ref()
                .map(|memory| {
                    let required = guard
                        .dicts
                        .iter()
                        .map(|dict| dict.dictionary_array_bytes() + dict.point_snapshot_bytes())
                        .sum();
                    memory
                        .pool
                        .try_reserve(WorkerMemoryKind::IngestionBuffers, required)
                        .map(|charge| (Arc::clone(&memory.pool), charge))
                        .map_err(|source| {
                            anyhow::Error::from(MutableMemoryAdmission::WorkerCapacity {
                                required,
                                source,
                            })
                        })
                })
                .transpose()?;
            let doc = usize::try_from(doc_id).context("doc_id overflow")?;
            guard.row_at(doc)?
        };

        if let Some(batch) = row {
            let output = cast_to_table_schema(&batch, &self.schema)?;
            let claimed = claim_snapshot_batches(vec![output], &mut row_grant)?;
            return Ok(claimed.into_iter().next());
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
        // Read the generation BEFORE acquiring any lock.
        // If a concurrent mutation increments the generation during our build,
        // we store the stale gen_before — the next caller will see a mismatch
        // and rebuild. We never serve a snapshot newer-keyed than its content.
        let gen_before = self.snapshot_generation.load(Ordering::Acquire);

        // Fast path: check cache without touching the buffer.
        {
            let cache = self
                .snapshot_cache
                .read()
                .map_err(|e| anyhow::anyhow!("snapshot cache lock poisoned on read: {e}"))?;
            if let Some(ref cached) = *cache
                && cached.generation == gen_before
                && let Some(batches) = cached.full.as_ref().map(Arc::clone)
            {
                drop(cache);
                return Self::project_from_full_schema(&batches, projection, &self.schema);
            }
        }

        // Cache miss: build full-schema snapshot.
        #[cfg(test)]
        self.snapshot_build_counter.fetch_add(1, Ordering::Relaxed);

        let mut snapshot_grant;
        let filtered_batches = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on snapshot: {e}"))?;
            snapshot_grant = guard.reserve_snapshot(WorkerMemoryKind::IngestionBuffers, true)?;
            if let Some(ref bitmap_lock) = self.valid_doc_ids {
                // Match append/freeze lock order: buffer before validity.
                let bitmap = bitmap_lock
                    .read()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on snapshot: {e}"))?;
                guard.raw_live_batches(&bitmap)?
            } else {
                guard.raw_batches()?
            }
        };

        if filtered_batches.is_empty() {
            self.with_cache_entry(gen_before, |entry| {
                entry.full = Some(Arc::new(Vec::new()));
            })?;
            return Ok(vec![]);
        }

        // Build full-schema snapshot (all columns cast to table schema types).
        let full_batches: Vec<RecordBatch> = filtered_batches
            .into_iter()
            .map(|batch| {
                #[cfg(test)]
                self.snapshot_cast_row_counter
                    .fetch_add(batch.num_rows(), Ordering::Relaxed);
                cast_to_table_schema(&batch, &self.schema)
            })
            .collect::<Result<Vec<_>>>()?;

        let full_batches = claim_snapshot_batches(full_batches, &mut snapshot_grant)?;
        let arc_batches = Arc::new(full_batches);

        // Store with the generation read BEFORE the build — a concurrent
        // mutation during build makes this entry immediately stale, and the
        // next caller will correctly miss and rebuild.
        self.with_cache_entry(gen_before, |entry| {
            entry.full = Some(Arc::clone(&arc_batches));
        })?;

        Self::project_from_full_schema(&arc_batches, projection, &self.schema)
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
        store: impl FnOnce(&mut SnapshotCache),
    ) -> Result<()> {
        let mut cache = self
            .snapshot_cache
            .write()
            .map_err(|e| anyhow::anyhow!("snapshot cache lock poisoned on write: {e}"))?;
        let entry = cache.get_or_insert_with(|| SnapshotCache::new(gen_before));
        if entry.generation < gen_before {
            *entry = SnapshotCache::new(gen_before);
        }
        if entry.generation == gen_before {
            store(entry);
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
    /// This is the atomic capture+drop convenience used by tests and the
    /// REPL/bench paths. The production flush loop (FLA-118) instead calls
    /// [`freeze_capture`](Self::freeze_capture) and
    /// [`drop_flushed`](Self::drop_flushed) separately so the rows stay
    /// queryable until the new immutable segment is visible — see those
    /// methods for the ordering/durability invariant.
    pub fn freeze(&self) -> Result<(Vec<RecordBatch>, i64)> {
        let captured = self.freeze_capture()?;
        self.drop_flushed()?;
        Ok(captured)
    }

    /// Capture step of a two-phase flush (FLA-118).
    ///
    /// Builds the same cast/bitmap-filtered batches that the durable Parquet
    /// write needs, **without mutating any state**: it does not reset the
    /// buffer, zero `num_rows`, bump `snapshot_generation`, or clear the
    /// snapshot cache. The segment therefore keeps reporting its rows through
    /// the entire flush — readers continue to count them via
    /// [`snapshot_projected`](Self::snapshot_projected) until
    /// [`drop_flushed`](Self::drop_flushed) runs.
    ///
    /// Idempotent: ingestion is single-threaded per table, so no rows are
    /// appended between capture and drop. Re-calling (e.g. on a flush retry)
    /// re-captures the identical batches.
    ///
    /// Lock ordering: buffer before `valid_doc_ids`.
    #[allow(clippy::significant_drop_tightening)]
    pub fn freeze_capture(&self) -> Result<(Vec<RecordBatch>, i64)> {
        let mut grant = self
            .buffer
            .read()
            .map_err(|error| anyhow::anyhow!("mutable capture admission lock poisoned: {error}"))?
            .reserve_snapshot(WorkerMemoryKind::SealScratch, true)?;
        self.capture_with_grant(&mut grant)
    }

    /// Transfer the pre-admitted capture/concat/take registry liability. The
    /// remaining producer token is independent of a later appended suffix.
    /// # Errors
    /// Rejects poisoned state or missing prepaid split storage.
    pub fn take_seal_buffer_registry_plan(&self) -> Result<Option<BufferRegistryPlan>> {
        let buffer = self
            .buffer
            .read()
            .map_err(|error| anyhow::anyhow!("mutable registry capture lock: {error}"))?;
        let Some(memory) = &buffer.memory else {
            return Ok(None);
        };
        let mut future = memory
            .future_registry
            .lock()
            .map_err(|error| anyhow::anyhow!("mutable registry plan poisoned: {error}"))?;
        let Some(plan) = future.as_mut() else {
            return Ok(None);
        };
        let slots = plan.remaining_slots();
        let captured = plan.split_off_with_splits(slots, 2)?;
        drop(future);
        drop(buffer);
        Ok(Some(captured))
    }

    /// Capture with the owned registry plan that coordination retains through
    /// concat/take and publication. Allocation policy contains no scheduling.
    /// # Errors
    /// Returns allocation, admission, schema, or poisoned-state failures without retiring rows.
    pub fn freeze_capture_with_reservation_and_plan(
        &self,
        pool: &Arc<SharedCacheMemoryPool>,
        charge: &mut WorkerMemoryReservation,
        plan: &mut BufferRegistryPlan,
    ) -> Result<(Vec<RecordBatch>, i64)> {
        let owned = charge.split_off(charge.size())?;
        let mut grant = Some((Arc::clone(pool), owned));
        let captured = self.capture_with_grant_and_plan(&mut grant, Some(plan));
        if let Some((_, remaining)) = grant {
            charge.merge(remaining)?;
        }
        captured
    }

    /// Capture using an externally admitted seal budget. The output's backing
    /// leases keep their transferred bytes charged after the seal job returns.
    pub fn freeze_capture_with_reservation(
        &self,
        pool: &Arc<SharedCacheMemoryPool>,
        charge: &mut WorkerMemoryReservation,
    ) -> Result<(Vec<RecordBatch>, i64)> {
        let owned = charge.split_off(charge.size())?;
        let mut grant = Some((Arc::clone(pool), owned));
        let captured = self.capture_with_grant(&mut grant);
        if let Some((_, remaining)) = grant {
            charge.merge(remaining)?;
        }
        captured
    }

    fn capture_with_grant(
        &self,
        capture_grant: &mut Option<(Arc<SharedCacheMemoryPool>, WorkerMemoryReservation)>,
    ) -> Result<(Vec<RecordBatch>, i64)> {
        self.capture_with_grant_and_plan(capture_grant, None)
    }

    fn capture_with_grant_and_plan(
        &self,
        capture_grant: &mut Option<(Arc<SharedCacheMemoryPool>, WorkerMemoryReservation)>,
        external_plan: Option<&mut BufferRegistryPlan>,
    ) -> Result<(Vec<RecordBatch>, i64)> {
        let (frozen, offset, bitmap_snapshot) = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on capture: {e}"))?;

            // Snapshot the validity bitmap WITHOUT clearing it — the rows must
            // stay queryable until drop_flushed.
            let bitmap = if let Some(ref bitmap_lock) = self.valid_doc_ids {
                let bm = bitmap_lock
                    .read()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on capture: {e}"))?;
                Some(bm.clone())
            } else {
                None
            };

            let batches = guard.raw_batches()?;
            let offset = self.latest_offset.load(Ordering::Relaxed);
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

        if cast_batches.is_empty() {
            return Ok((cast_batches, offset));
        }
        let cast_batches =
            if let Some((pool, charge)) = capture_grant {
                if let Some(plan) = external_plan {
                    cast_batches
                        .into_iter()
                        .map(|batch| {
                            pool.claim_batch_with_reservation_and_plan(batch, charge, plan)
                                .map_err(Into::into)
                        })
                        .collect::<Result<Vec<_>>>()?
                } else {
                    let buffer = self.buffer.read().map_err(|error| {
                        anyhow::anyhow!("capture registry policy lock: {error}")
                    })?;
                    let memory = buffer
                        .memory
                        .as_ref()
                        .context("capture registry policy missing")?;
                    let mut future = memory.future_registry.lock().map_err(|error| {
                        anyhow::anyhow!("capture registry plan poisoned: {error}")
                    })?;
                    let plan = future.as_mut().context("capture registry plan missing")?;
                    let claimed = cast_batches
                        .into_iter()
                        .map(|batch| {
                            pool.claim_batch_with_reservation_and_plan(batch, charge, plan)
                                .map_err(Into::into)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    drop(future);
                    drop(buffer);
                    claimed
                }
            } else {
                cast_batches
            };
        Ok((cast_batches, offset))
    }

    /// Drop step of a two-phase flush (FLA-118).
    ///
    /// Clears the buffer, validity bitmap, and snapshot cache, zeroes the row
    /// counters, and bumps `snapshot_generation` so readers stop counting the
    /// flushed rows.
    ///
    /// **Durability invariant**: the production flush loop must only call this
    /// AFTER (1) the Parquet segment is durably written, (2) the catalog
    /// `add_segment`+`save` is committed, and (3) the immutable provider has
    /// refreshed the new segment in. Until all three hold, a reader counting
    /// `immutable + mutable` would undercount by these rows. If the flush
    /// fails before then, this is never called, so the rows remain in the
    /// mutable buffer for the retry (no data loss on retry).
    ///
    /// Lock ordering: buffer before `valid_doc_ids` before `snapshot_cache`.
    #[allow(clippy::significant_drop_tightening)]
    pub fn drop_flushed(&self) -> Result<()> {
        {
            let mut guard = self
                .buffer
                .write()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on drop: {e}"))?;

            if let Some(ref bitmap_lock) = self.valid_doc_ids {
                bitmap_lock
                    .write()
                    .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on drop: {e}"))?
                    .clear();
            }

            guard.reset()?;
            if let Some(memory) = guard.memory.as_mut() {
                memory.validity.try_resize(memory.validity_vector_bytes)?;
                memory.future_validity = None;
                memory.future_install = None;
            }
        }

        self.num_rows.store(0, Ordering::Relaxed);
        self.estimated_bytes.store(0, Ordering::Relaxed);
        if let Ok(mut ts) = self.created_at.lock() {
            *ts = Instant::now();
        }

        // Clear cached snapshot — segment is now empty; free memory eagerly.
        self.snapshot_cache
            .write()
            .map_err(|e| anyhow::anyhow!("snapshot cache lock poisoned on drop: {e}"))?
            .take();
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

    /// Capacity-based storage footprint without cloning builder data.
    /// Includes retained vector capacity and conservative bounds for opaque
    /// bitmap/table capacities; allocator retention and process RSS are separate.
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
            if buffer.is_empty()
                || crate::segment_indexes::stats_prove_no_match(&buffer.stats, request)
            {
                return Some(Box::new(InvertedIndexFilter::new(RoaringBitmap::new())));
            }
        }

        // 2. Dictionary bitmap filtering — only for pure equality
        //    predicates; ranges and exclusions fall through to the scan.
        if request.predicates.is_empty() {
            return None;
        }
        if !request.range_predicates.is_empty() || !request.exclusion_predicates.is_empty() {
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
            let values_array = buffer.dicts[dict_idx].values_array();
            let dict_id = dict_id_of(&values_array, &pred.value).ok()?;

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
                        Box::new(ValidDocIdsFilter::new(valid.clone()));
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

    fn filtered_count(&self, request: &AggregationRequest) -> Result<Option<usize>> {
        let memory = self
            .buffer
            .read()
            .map_err(|error| anyhow::anyhow!("mutable filter policy lock poisoned: {error}"))?
            .memory
            .as_ref()
            .map(|memory| Arc::clone(&memory.pool));
        // values_array materializes dictionary strings and offsets for lookup.
        // The owned dictionary/map bytes bound those copied strings and offsets.
        let additional = if memory.is_some() {
            self.allocated_bytes()?
        } else {
            0
        };
        let _charge = crate::index_filter::reserve_filter_workspace(
            memory.as_ref(),
            self.num_rows(),
            request.predicates.len(),
            additional,
        )?;
        Ok(self.build_filter(request).and_then(|filter| {
            filter
                .can_optimize_count()
                .then(|| filter.count())
                .flatten()
        }))
    }

    fn can_prune(&self, request: &AggregationRequest) -> bool {
        // 1. Lock the buffer; if poisoned, don't prune (safe default).
        let Ok(buffer) = self.buffer.read() else {
            return false;
        };

        // 2. Empty buffer or stats prove no match → prune.
        if buffer.is_empty() || crate::segment_indexes::stats_prove_no_match(&buffer.stats, request)
        {
            return true;
        }

        // 3. Dictionary bitmap filtering — only for pure equality
        //    predicates; ranges and exclusions fall through (can't prune).
        if request.predicates.is_empty()
            || !request.range_predicates.is_empty()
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

            let values_array = buffer.dicts[dict_idx].values_array();
            let Ok(dict_id) = dict_id_of(&values_array, &pred.value) else {
                return false;
            };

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

    fn has_validity_bitmap(&self) -> bool {
        self.valid_doc_ids.is_some()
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

struct AggregationProviderAdmission {
    output: Option<(Arc<SharedCacheMemoryPool>, WorkerMemoryReservation)>,
    registry: Option<BufferRegistryPlan>,
    metadata: Option<WorkerMemoryReservation>,
}

#[derive(Debug)]
struct AdmittedAggregationProvider {
    inner: MemTable,
    allocation: Option<Arc<WorkerMemoryReservation>>,
}

#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for AdmittedAggregationProvider {
    fn schema(&self) -> SchemaRef {
        datafusion::catalog::TableProvider::schema(&self.inner)
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::catalog::TableProvider::table_type(&self.inner)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>>
    {
        datafusion::catalog::TableProvider::supports_filters_pushdown(&self.inner, filters)
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let plan = datafusion::catalog::TableProvider::scan(
            &self.inner,
            state,
            projection,
            filters,
            limit,
        )
        .await?;
        let resources = self
            .allocation
            .as_ref()
            .map_or_else(Vec::new, |allocation| {
                vec![Arc::clone(allocation) as Arc<dyn std::fmt::Debug + Send + Sync>]
            });
        Ok(crate::file_lifetime::LeaseExec::wrap_with_resources(
            plan,
            Vec::new(),
            resources,
        ))
    }
}

fn aggregation_provider_metadata_bytes(
    request: &AggregationRequest,
    schema: &SchemaRef,
    batches: usize,
) -> Result<usize> {
    let mut bytes = crate::ingestion::frozen_segment::request_allocation_bytes(request)?
        .checked_add(std::mem::size_of::<AdmittedAggregationProvider>())
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<WorkerMemoryReservation>()))
        .and_then(|bytes| bytes.checked_add(4 * std::mem::size_of::<usize>()))
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Schema>()))
        .context("aggregation provider header extent overflow")?;
    // The emit classifier owns three sets of borrowed column names.
    for entries in [
        request
            .range_predicates
            .len()
            .checked_add(request.exclusion_predicates.len()),
        request.group_by.len().checked_add(request.predicates.len()),
        Some(request.aggregates.len()),
    ] {
        let extent = crate::index_memory::hash_slots(
            entries.context("aggregation classifier extent overflow")?,
            std::mem::size_of::<&str>(),
        )?;
        bytes = bytes
            .checked_add(extent)
            .context("aggregation classifier allocation overflow")?;
    }
    let fields = schema
        .fields()
        .len()
        .checked_mul(
            std::mem::size_of::<datafusion::arrow::datatypes::FieldRef>()
                + std::mem::size_of::<usize>()
                + std::mem::size_of::<AggColEmit>()
                + std::mem::size_of::<Field>(),
        )
        .context("aggregation projection extent overflow")?;
    bytes = bytes
        .checked_add(fields)
        .context("aggregation projection allocation overflow")?;
    let map_extent = crate::index_memory::hash_slots(
        schema.fields().len(),
        std::mem::size_of::<(String, ArrayRef)>(),
    )?;
    bytes = bytes
        .checked_add(map_extent)
        .context("aggregation dictionary map overflow")?;
    // Batch Vec growth and the one-partition MemTable Vec are retained owners.
    let batch_extent = batches
        .max(4)
        .checked_next_power_of_two()
        .and_then(|count| count.checked_mul(std::mem::size_of::<RecordBatch>()))
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Vec<RecordBatch>>()))
        .context("aggregation provider batches overflow")?;
    bytes = bytes
        .checked_add(batch_extent)
        .context("aggregation provider allocation overflow")?;
    let metadata = schema.metadata();
    bytes = bytes
        .checked_add(crate::index_memory::hash_slots(
            metadata.capacity(),
            std::mem::size_of::<(String, String)>(),
        )?)
        .context("aggregation schema metadata overflow")?;
    for (key, value) in metadata {
        bytes = bytes
            .checked_add(key.len())
            .and_then(|bytes| bytes.checked_add(value.len()))
            .context("aggregation schema metadata text overflow")?;
    }
    Ok(bytes)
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
    /// Capture request-specific hot storage while coordination holds publication.
    pub(crate) fn capture_aggregation_generation(
        &self,
        request: &AggregationRequest,
    ) -> Result<crate::ingestion::frozen_segment::FrozenAggregationInput> {
        let allocation = {
            let buffer = self
                .buffer
                .read()
                .map_err(|error| anyhow::anyhow!("mutable capture metadata lock: {error}"))?;
            buffer
                .memory
                .as_ref()
                .map(|memory| {
                    memory
                        .pool
                        .try_reserve(
                            WorkerMemoryKind::QueryScratch,
                            crate::ingestion::frozen_segment::request_allocation_bytes(request)?
                                .checked_add(std::mem::size_of::<
                                    crate::ingestion::frozen_segment::FrozenAggregationInput,
                                >())
                                .and_then(|bytes| {
                                    bytes.checked_add(2 * std::mem::size_of::<usize>())
                                })
                                .context("frozen aggregation input extent overflow")?,
                        )
                        .map_err(anyhow::Error::from)
                })
                .transpose()?
        };
        let row_count = self
            .row_count()
            .context("captured mutable row count unavailable")?;
        let filtered_count = self.filtered_count(request)?;
        let can_prune = self.capture_pruning(request)?;
        let provider = self.admitted_aggregation_provider(request)?;
        Ok(crate::ingestion::frozen_segment::FrozenAggregationInput {
            request: request.clone(),
            provider,
            row_count,
            filtered_count,
            can_prune,
            has_validity_bitmap: self.valid_doc_ids.is_some(),
            _allocation: allocation,
        })
    }

    fn capture_pruning(&self, request: &AggregationRequest) -> Result<bool> {
        let memory = self
            .buffer
            .read()
            .map_err(|error| anyhow::anyhow!("mutable pruning policy lock: {error}"))?
            .memory
            .as_ref()
            .map(|memory| Arc::clone(&memory.pool));
        let additional = if memory.is_some() {
            self.allocated_bytes()?
        } else {
            0
        };
        let charge = crate::index_filter::reserve_filter_workspace(
            memory.as_ref(),
            self.num_rows(),
            request.predicates.len(),
            additional,
        )?;
        let result = self.can_prune(request);
        drop(charge);
        Ok(result)
    }

    fn reserve_aggregation_provider(
        &self,
        request: &AggregationRequest,
    ) -> Result<AggregationProviderAdmission> {
        let (output_grant, registry_plan) = {
            let buffer = self
                .buffer
                .read()
                .map_err(|error| anyhow::anyhow!("mutable aggregation output lock: {error}"))?;
            let mut grant = buffer.reserve_snapshot(WorkerMemoryKind::QueryScratch, true)?;
            let registry_plan = if let Some((pool, charge)) = &mut grant {
                let chunks = buffer.frozen_lens.len() + usize::from(buffer.active_rows != 0);
                let header = SharedCacheMemoryPool::projected_batch_claim_header_bytes(
                    &self.schema,
                    buffer.frozen_rows + buffer.active_rows,
                    buffer.frozen_rows + buffer.active_rows,
                )?;
                let headers = chunks
                    .checked_mul(header)
                    .context("aggregation output header extent overflow")?;
                charge.try_grow(headers)?;
                let slots = self
                    .schema
                    .fields()
                    .iter()
                    .try_fold(0_usize, |slots, field| {
                        slots
                            .checked_add(planned_array_buffer_slots(
                                field.data_type(),
                                buffer.frozen_rows + buffer.active_rows,
                            ))
                            .context("aggregation buffer slots overflow")
                    })?
                    .checked_mul(chunks)
                    .context("aggregation buffer slots overflow")?;
                let mut plan = pool.reserve_future_buffer_slots(slots)?;
                plan.reserve_headers(headers)?;
                Some(plan)
            } else {
                None
            };
            drop(buffer);
            (grant, registry_plan)
        };
        let provider_allocation = {
            let buffer = self
                .buffer
                .read()
                .map_err(|error| anyhow::anyhow!("mutable aggregation provider lock: {error}"))?;
            buffer
                .memory
                .as_ref()
                .map(|memory| {
                    let bytes = aggregation_provider_metadata_bytes(
                        request,
                        &self.schema,
                        buffer.frozen_lens.len() + usize::from(buffer.active_rows != 0),
                    )?;
                    memory
                        .pool
                        .try_reserve(WorkerMemoryKind::QueryScratch, bytes)
                        .map_err(anyhow::Error::from)
                })
                .transpose()?
        };
        Ok(AggregationProviderAdmission {
            output: output_grant,
            registry: registry_plan,
            metadata: provider_allocation,
        })
    }

    fn admitted_aggregation_provider(
        &self,
        request: &AggregationRequest,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        // Integer dictionary IDs in the cached aggregation snapshot are cheap;
        // restoring visible UTF8 values can allocate one payload per row. Admit
        // their measured expanded bound before take/cast, independently of the
        // still-pinned cache, then move output bytes into backing-buffer leases.
        let mut admission = self.reserve_aggregation_provider(request)?;
        let needed = crate::parquet_segment::needed_columns(request);
        let projection = needed
            .iter()
            .map(|name| self.schema.index_of(name))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let schema = Arc::new(self.schema.project(&projection)?);
        let (batches, values_map) = self.aggregation_snapshot(request)?;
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
        let batches = batches
            .into_iter()
            .map(
                |batch| match (&mut admission.output, &mut admission.registry) {
                    (Some((pool, charge)), Some(plan)) => pool
                        .claim_batch_with_reservation_and_plan(batch, charge, plan)
                        .map_err(anyhow::Error::from),
                    (None, None) => Ok(batch),
                    _ => bail!("aggregation buffer plan and output admission disagree"),
                },
            )
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(AdmittedAggregationProvider {
            inner: MemTable::try_new(schema, vec![batches])?,
            allocation: admission.metadata.map(Arc::new),
        }))
    }

    fn aggregation_snapshot(
        &self,
        request: &AggregationRequest,
    ) -> Result<(Vec<RecordBatch>, HashMap<String, ArrayRef>)> {
        let gen_before = self.snapshot_generation.load(Ordering::Acquire);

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
        {
            let cache = self
                .snapshot_cache
                .read()
                .map_err(|e| anyhow::anyhow!("snapshot cache lock poisoned on read: {e}"))?;
            if let Some(ref cached) = *cache
                && cached.generation == gen_before
                && let Some(snapshot) = cached.get_agg(&emit_plan)
            {
                drop(cache);
                return Ok((snapshot.batches.clone(), snapshot.values_map.clone()));
            }
        }

        // Cache miss: build the aggregation-shaped batches.
        self.agg_snapshot_build_counter
            .fetch_add(1, Ordering::Relaxed);

        let mut snapshot_grant;
        let (batches, values_map) = {
            let guard = self
                .buffer
                .read()
                .map_err(|e| anyhow::anyhow!("mutable segment lock poisoned on snapshot: {e}"))?;
            snapshot_grant = guard.reserve_snapshot(
                WorkerMemoryKind::IngestionBuffers,
                emit_plan
                    .iter()
                    .any(|emit| matches!(emit, AggColEmit::DictAsUtf8(_))),
            )?;
            guard.aggregation_batches(&emit_plan, &out_schema)?
        };

        // Apply bitmap filtering on the returned batches (same as before).
        let filtered = if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let bitmap = bitmap_lock
                .read()
                .map_err(|e| anyhow::anyhow!("valid_doc_ids lock poisoned on snapshot: {e}"))?;
            filter_batches_by_bitmap(&batches, &bitmap)?
        } else {
            batches
        };

        let filtered = claim_snapshot_batches(filtered, &mut snapshot_grant)?;
        let values_map = values_map
            .into_iter()
            .map(|(name, values)| {
                let schema = Arc::new(Schema::new(vec![Field::new(
                    &name,
                    values.data_type().clone(),
                    true,
                )]));
                let batch = RecordBatch::try_new(schema, vec![values])?;
                let claimed = claim_snapshot_batches(vec![batch], &mut snapshot_grant)?;
                Ok((name, Arc::clone(claimed[0].column(0))))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        let snapshot = if filtered.is_empty() {
            Arc::new(AggSnapshot {
                batches: Vec::new(),
                values_map: HashMap::new(),
            })
        } else {
            Arc::new(AggSnapshot {
                batches: filtered,
                values_map,
            })
        };

        // Store under gen_before — a concurrent mutation during the build
        // makes this entry immediately stale (see `with_cache_entry`).
        self.with_cache_entry(gen_before, |entry| {
            entry.insert_agg(emit_plan, Arc::clone(&snapshot));
        })?;

        Ok((snapshot.batches.clone(), snapshot.values_map.clone()))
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
        for predicate in &request.predicates {
            // If the column was emitted as Int32 dict IDs, translate the literal
            // to its dict ID and filter on the integer; a value absent from this
            // segment's dictionary maps to -1, which matches no row.
            let filter_expr = if let Some(values) = values_map.get(&predicate.column) {
                let id = dict_id_of(values, &predicate.value)?;
                col(&predicate.column).eq(lit(id))
            } else {
                col(&predicate.column).eq(lit(&predicate.value))
            };
            df = df.filter(filter_expr).with_context(|| {
                format!(
                    "failed to apply filter: {} = '{}'",
                    predicate.column, predicate.value
                )
            })?;
        }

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

        // Apply exclusion predicates as filters. Exclusion columns are
        // emitted as Utf8 (never Int32 dict IDs), so string comparison is
        // valid here.
        for ep in &request.exclusion_predicates {
            for value in &ep.values {
                df = df
                    .filter(col(&ep.column).not_eq(lit(value.as_str())))
                    .with_context(|| {
                        format!(
                            "failed to apply exclusion filter: {} != '{}'",
                            ep.column, value
                        )
                    })?;
            }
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
    fn null_dictionary_fixed_list_cast_admits_null_child_buffers() {
        use datafusion::arrow::array::{DictionaryArray, FixedSizeListArray};
        use datafusion::arrow::datatypes::Int32Type;
        let field = Arc::new(Field::new("item", DataType::Int64, true));
        let values = FixedSizeListArray::try_new(
            Arc::clone(&field),
            4,
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            None,
        )
        .unwrap();
        let dictionary =
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![None]), Arc::new(values))
                .unwrap();
        let target = DataType::FixedSizeList(field, 4);
        assert!(
            decoded_value_bytes(&dictionary, 0, &target).unwrap()
                >= rounded_buffer_bytes(4 * std::mem::size_of::<i64>()).unwrap()
        );
    }

    #[test]
    fn cast_plan_counts_widening_and_repeated_dictionary_payload_before_cast() {
        let mut dictionary = StringDictionaryBuilder::<Int32Type>::new();
        let text = "λ".repeat(500);
        for _ in 0..40 {
            dictionary.append(&text).unwrap();
        }
        let dictionary = dictionary.finish();
        let schema = Arc::new(Schema::new(vec![
            Field::new("number", DataType::Int32, false),
            Field::new("text", dictionary.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![5; 40])),
                Arc::new(dictionary),
            ],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![
            Field::new("number", DataType::Int64, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        let bound = materialized_batch_bytes_as(&batch, &target).unwrap();
        assert!(bound > materialized_batch_bytes(&batch).unwrap());
        assert!(bound >= 40 * text.len() + 40 * 8);
        let aligned = crate::iceberg_schema::cast_batch_to_schema(&batch, &target).unwrap();
        assert!(bound >= materialized_batch_bytes(&aligned).unwrap());
        assert_eq!(
            aligned
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(39),
            text
        );
    }

    #[test]
    fn cast_plan_counts_visible_nested_list_child_widening() {
        let values = datafusion::arrow::array::ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1), Some(2), Some(3)]),
            Some(vec![Some(4), None]),
            Some(vec![Some(5), Some(6)]),
        ])
        .slice(1, 1);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "list",
            values.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();
        let target = Arc::new(Schema::new(vec![Field::new(
            "list",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        )]));
        let bound = materialized_batch_bytes_as(&batch, &target).unwrap();
        let aligned = crate::iceberg_schema::cast_batch_to_schema(&batch, &target).unwrap();
        assert!(bound >= materialized_batch_bytes(&aligned).unwrap());
        assert!(bound < 1024);
    }

    #[test]
    fn managed_filtered_count_denies_before_workspace_and_recovers() {
        let schema = segment_test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        segment
            .append(
                make_city_batch(
                    &schema,
                    &["NYC", "LA", "NYC"],
                    &["US", "US", "US"],
                    &[1, 2, 3],
                ),
                10,
            )
            .unwrap();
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
        };
        let held = pool
            .try_reserve(
                WorkerMemoryKind::IngestionBuffers,
                pool.available_bytes() - 16,
            )
            .unwrap();
        assert!(segment.filtered_count(&request).is_err());
        assert_eq!(segment.num_rows(), 3);
        assert_eq!(segment.latest_offset(), 10);
        drop(held);
        assert_eq!(segment.filtered_count(&request).unwrap(), Some(2));
        assert_eq!(pool.snapshot().query_bytes, 0);
    }

    #[test]
    fn prospective_header_denial_is_typed_and_leaves_rows_unchanged() {
        let schema = test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 7)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        let held = pool
            .try_reserve(
                WorkerMemoryKind::IngestionBuffers,
                pool.available_bytes() - 4096,
            )
            .unwrap();
        let denied = segment.append(make_batch(&schema, &[1]), 8).unwrap_err();
        assert!(matches!(denied.downcast_ref::<MutableMemoryAdmission>(),
            Some(MutableMemoryAdmission::WorkerCapacity { required, .. }) if *required > 0));
        assert_eq!(segment.num_rows(), 0);
        assert_eq!(segment.latest_offset(), 7);
        drop((held, segment));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    fn wide_managed_row(schema: &SchemaRef, row: i64) -> RecordBatch {
        let identity = format!("profile-{row:012}");
        let payload = format!("{identity}{}", "x".repeat(2048 - identity.len()));
        let arrays = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(column, field)| -> ArrayRef {
                match field.data_type() {
                    DataType::Utf8 => Arc::new(StringArray::from(vec![if column == 0 {
                        Some(identity.as_str())
                    } else if column == 1 {
                        Some(payload.as_str())
                    } else {
                        None
                    }])),
                    DataType::Timestamp(_, timezone) => Arc::new(
                        datafusion::arrow::array::TimestampMillisecondArray::from(vec![
                            if column % 2 == 0 { Some(row) } else { None },
                        ])
                        .with_timezone_opt(timezone.clone()),
                    ),
                    _ => Arc::new(Int64Array::from(vec![if column % 2 == 0 {
                        Some(row)
                    } else {
                        None
                    }])),
                }
            })
            .collect();
        RecordBatch::try_new(Arc::clone(schema), arrays).unwrap()
    }

    #[test]
    fn four_thousand_wide_single_rows_fit_compact_capture_with_pinned_owners() {
        let fields = (0..10)
            .map(|column| Field::new(format!("text{column}"), DataType::Utf8, true))
            .chain(
                (0..16).map(|column| Field::new(format!("metric{column}"), DataType::Int64, true)),
            )
            .chain((0..4).map(|column| {
                Field::new(
                    format!("time{column}"),
                    DataType::Timestamp(
                        datafusion::arrow::datatypes::TimeUnit::Millisecond,
                        (column >= 2).then(|| Arc::<str>::from("UTC")),
                    ),
                    true,
                )
            }))
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(fields));
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(512 << 20, 0, 256 << 20).unwrap());
        let segment = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 64 << 20)
            .unwrap();
        for row in 0..128 {
            segment.append(wide_managed_row(&schema, row), row).unwrap();
        }
        let pinned = segment.snapshot().unwrap();
        for row in 128..4000 {
            segment.append(wide_managed_row(&schema, row), row).unwrap();
        }
        let scratch_bytes = segment.seal_capture_scratch_bytes().unwrap();
        assert!(
            scratch_bytes <= 32 << 20,
            "capture requires {scratch_bytes} bytes"
        );
        {
            let buffer = segment.buffer.read().unwrap();
            assert_eq!(buffer.frozen_lens.len(), 31);
            assert_eq!(buffer.active_rows, 32);
            assert!(buffer.estimate_memory_bytes() <= 64 << 20);
            assert_eq!(
                buffer.frozen_registry_slots,
                buffer
                    .ns_frozen
                    .iter()
                    .flat_map(RecordBatch::columns)
                    .map(|array| SharedCacheMemoryPool::array_buffer_slot_bound(&array.to_data()))
                    .sum::<usize>()
            );
        }
        let mut plan = segment.take_seal_buffer_registry_plan().unwrap().unwrap();
        // No ordinary capacity remains: capture must use already accepted
        // registry ownership and the unchanged 32 MiB explicit seal lane.
        let held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let mut scratch = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 32 << 20)
            .unwrap();
        let (captured, offset) = segment
            .freeze_capture_with_reservation_and_plan(&pool, &mut scratch, &mut plan)
            .unwrap();
        assert_eq!(offset, 3999);
        assert_eq!(
            captured.iter().map(RecordBatch::num_rows).sum::<usize>(),
            4000
        );
        assert_eq!(pinned.iter().map(RecordBatch::num_rows).sum::<usize>(), 128);
        assert_eq!(pool.snapshot().overcommit_bytes, 0);
        assert_eq!(
            captured
                .last()
                .unwrap()
                .column(10)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(31),
            3999
        );
        segment.drop_flushed().unwrap();
        drop((segment, scratch, plan, held));
        assert!(
            pool.snapshot().total_bytes > 0,
            "pinned batches retain their grants"
        );
        assert_eq!(
            captured[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "profile-000000000000"
        );
        drop((captured, pinned));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn managed_chunk_boundary_denial_preserves_active_rows_and_reset_discards_tail() {
        let schema = test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, 1 << 20).unwrap());
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        segment
            .append(make_batch(&schema, &vec![11; MANAGED_CHUNK_ROWS]), 1)
            .unwrap();
        let held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let before = pool.snapshot().total_bytes;
        let error = segment
            .append(make_batch(&schema, &vec![22; 4000]), 2)
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<MutableMemoryAdmission>(),
            Some(MutableMemoryAdmission::WorkerCapacity { .. })
        ));
        assert_eq!(segment.num_rows(), MANAGED_CHUNK_ROWS);
        assert_eq!(segment.latest_offset(), 1);
        assert_eq!(pool.snapshot().total_bytes, before);
        {
            let buffer = segment.buffer.read().unwrap();
            assert_eq!(buffer.active_rows, MANAGED_CHUNK_ROWS);
            assert!(buffer.ns_frozen.is_empty());
        }
        drop(held);
        segment.append(make_batch(&schema, &[22]), 2).unwrap();
        assert_eq!(
            segment.buffer.read().unwrap().frozen_lens,
            vec![MANAGED_CHUNK_ROWS]
        );
        let pinned = segment.snapshot().unwrap();
        segment.drop_flushed().unwrap();
        segment.append(make_batch(&schema, &[33]), 3).unwrap();
        let fresh = segment.snapshot().unwrap();
        assert_eq!(fresh.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(
            fresh[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            33
        );
        assert_eq!(
            pinned.iter().map(RecordBatch::num_rows).sum::<usize>(),
            MANAGED_CHUNK_ROWS + 1
        );
        drop((fresh, pinned, segment));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn prospective_primitive_capture_limit_rejects_chunk_boundary_before_mutation() {
        for upsert in [false, true] {
            let schema = test_schema();
            let pool = Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, 1 << 20).unwrap());
            let source = if upsert {
                MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0)
            } else {
                MutableSegment::new(Arc::clone(&schema), 0, 0)
            };
            let source = source
                .with_worker_memory(Arc::clone(&pool), 4 << 20)
                .unwrap();
            source.append(make_batch(&schema, &[11]), 1).unwrap();
            let charged = pool.snapshot().total_bytes;
            let error = source
                .append(make_batch(&schema, &vec![22; 20_000]), 2)
                .unwrap_err();
            assert!(matches!(error.downcast_ref::<MutableMemoryAdmission>(),
                Some(MutableMemoryAdmission::SegmentLimit { limit, required, empty: false })
                    if *limit == (1 << 17) && required > limit));
            assert_eq!(source.num_rows(), 1);
            assert_eq!(source.latest_offset(), 1);
            assert_eq!(pool.snapshot().total_bytes, charged);
            {
                let buffer = source.buffer.read().unwrap();
                assert_eq!(buffer.active_rows, 1);
                assert!(buffer.ns_frozen.is_empty());
            }
            assert!(source.seal_capture_scratch_bytes().unwrap() <= 1 << 17);
            assert_eq!(
                source.snapshot().unwrap()[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                11
            );
            drop(source);
            assert_eq!(pool.snapshot().total_bytes, 0);
        }
    }

    #[test]
    fn prospective_nullable_active_copy_rounding_denial_preserves_lazy_bitmap() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )]));
        let headers =
            SharedCacheMemoryPool::projected_batch_claim_header_bytes(&schema, 64, 0).unwrap();
        // Two visible copies: finish_cloned + possible upsert filter. The null
        // buffer is 64-byte aligned, and the validity clone has its own bound.
        let capture_limit = 2 * (512 + 64 + headers) + validity_capacity_bound(64, 0);
        let pool =
            Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, capture_limit * 8).unwrap());
        let source = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        source
            .append(make_batch(&schema, &vec![11; 64]), 1)
            .unwrap();
        assert_eq!(source.seal_capture_scratch_bytes().unwrap(), capture_limit);
        let null = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef],
        )
        .unwrap();
        let charged = pool.snapshot().total_bytes;
        let error = source.append(null, 2).unwrap_err();
        assert!(matches!(error.downcast_ref::<MutableMemoryAdmission>(),
            Some(MutableMemoryAdmission::SegmentLimit { required, limit, .. }) if required > limit));
        assert_eq!(source.num_rows(), 64);
        assert_eq!(source.latest_offset(), 1);
        assert_eq!(pool.snapshot().total_bytes, charged);
        {
            let buffer = source.buffer.read().unwrap();
            let builder = buffer.ns_builders[0]
                .as_any()
                .downcast_ref::<Int64Builder>()
                .unwrap();
            assert_eq!(builder.validity_capacity(), 0);
            assert!(buffer.ns_frozen.is_empty());
        }
        drop(source);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn empty_managed_capture_needs_no_prospective_registry() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 1 << 18).unwrap());
        let segment = MutableSegment::new(test_schema(), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        assert!(segment.take_seal_buffer_registry_plan().unwrap().is_none());
        assert!(segment.freeze_capture().unwrap().0.is_empty());
        drop(segment);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[tokio::test]
    async fn aggregation_capture_expands_dictionary_and_retains_provider_after_source_drop() {
        let schema = segment_test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(16 << 20, 0, 0).unwrap());
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 8 << 20)
            .unwrap();
        let city = "x".repeat(8192);
        segment
            .append(
                make_city_batch(&schema, &[&city, &city], &["a", "a"], &[3, 4]),
                1,
            )
            .unwrap();
        let request = AggregationRequest {
            group_by: vec!["city".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: Vec::new(),
            range_predicates: Vec::new(),
            exclusion_predicates: Vec::new(),
        };
        let input = segment.capture_aggregation_generation(&request).unwrap();
        assert_eq!(input.row_count, 2);
        assert_eq!(
            input.provider.schema().field(0).data_type(),
            &DataType::Utf8
        );
        assert!(pool.snapshot().query_bytes >= 2 * city.len());
        segment
            .append(make_city_batch(&schema, &["later"], &["a"], &[9]), 2)
            .unwrap();
        assert_eq!(input.row_count, 2);
        drop(segment);
        let context = SessionContext::new();
        context
            .register_table("captured", Arc::clone(&input.provider))
            .unwrap();
        let batches = context
            .sql("SELECT city, population FROM captured")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            city
        );
        drop((batches, context, input));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn aggregation_capture_denial_precedes_expansion_and_preserves_rows() {
        let schema = segment_test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(2 << 20, 0, 0).unwrap());
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        segment
            .append(make_city_batch(&schema, &["wide"], &["a"], &[3]), 1)
            .unwrap();
        let request = AggregationRequest {
            group_by: vec!["city".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: Vec::new(),
            range_predicates: Vec::new(),
            exclusion_predicates: Vec::new(),
        };
        let held = pool
            .try_reserve(WorkerMemoryKind::ResidentMetadata, pool.available_bytes())
            .unwrap();
        let baseline = pool.snapshot().total_bytes;
        assert!(segment.capture_aggregation_generation(&request).is_err());
        assert_eq!(segment.num_rows(), 1);
        assert_eq!(segment.latest_offset(), 1);
        assert_eq!(pool.snapshot().total_bytes, baseline);
        drop((held, segment));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn failed_append_retains_one_future_install_credit_for_retry() {
        let schema = segment_test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, 0).unwrap());
        let registry =
            crate::bitmap_registry::new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        let source = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 512 << 10)
            .unwrap();
        source
            .configure_validity_registry(Arc::clone(&registry), "t")
            .unwrap();
        let wide = "x".repeat(1 << 20);
        assert!(
            source
                .append(make_city_batch(&schema, &[&wide], &["a"], &[1]), 1)
                .is_err()
        );
        assert_eq!(source.num_rows(), 0);
        assert_eq!(source.latest_offset(), 0);
        assert!(
            source
                .buffer
                .read()
                .unwrap()
                .memory
                .as_ref()
                .unwrap()
                .future_install
                .is_some()
        );
        assert!(source.take_seal_registry_install_plan().unwrap().is_none());
        source
            .append(make_city_batch(&schema, &["small"], &["a"], &[2]), 1)
            .unwrap();
        assert_eq!(source.num_rows(), 1);
        let plan = source.take_seal_registry_install_plan().unwrap().unwrap();
        drop((source, plan, registry));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn producer_prepays_registry_install_before_full_normal_seal_and_next_window() {
        let schema = test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(4 << 20, 0, 1 << 20).unwrap());
        let registry =
            crate::bitmap_registry::new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        let source = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 2 << 20)
            .unwrap();
        source
            .configure_validity_registry(Arc::clone(&registry), "events")
            .unwrap();
        source.append(make_batch(&schema, &[1, 2]), 17).unwrap();
        let mut plan = source.take_seal_registry_install_plan().unwrap().unwrap();
        let payload = crate::bitmap_journal::reserve(
            &crate::bitmap_registry::allocator(&registry).unwrap(),
            crate::bitmap_registry::bitmap_clone_bytes(&(0..2).collect()).unwrap(),
        )
        .unwrap();
        let identity = plan.prepare_identity((0..2).collect(), payload).unwrap();
        let held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        crate::bitmap_registry::install_bitmap_with_plan(
            &mut plan,
            "events__p0__o17",
            identity,
            true,
        )
        .unwrap();
        assert_eq!(
            crate::bitmap_registry::get_bitmap(&registry, "events", "events__p0__o17")
                .unwrap()
                .read()
                .unwrap()
                .len(),
            2
        );
        source.drop_flushed().unwrap();
        drop(plan);
        let suffix_held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        assert!(source.append(make_batch(&schema, &[3]), 18).is_err());
        assert_eq!(source.num_rows(), 0);
        assert_eq!(source.latest_offset(), 17);
        drop((held, suffix_held));
        source.append(make_batch(&schema, &[3]), 18).unwrap();
        assert!(source.take_seal_registry_install_plan().unwrap().is_some());
        drop((source, registry));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn captured_registry_plan_retains_retry_and_independent_suffix_ownership() {
        let schema = test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 1 << 18).unwrap());
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        segment.append(make_batch(&schema, &[1, 2, 3]), 1).unwrap();
        let mut capture = segment.take_seal_buffer_registry_plan().unwrap().unwrap();
        let slots = capture.remaining_slots();
        let headers = capture.remaining_header_bytes();
        let mut scratch = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 16384)
            .unwrap();
        let batches = segment
            .freeze_capture_with_reservation_and_plan(&pool, &mut scratch, &mut capture)
            .unwrap()
            .0;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        drop(batches);
        assert_eq!(capture.remaining_slots(), slots);
        assert_eq!(capture.remaining_header_bytes(), headers);
        let (retry, offset) = segment
            .freeze_capture_with_reservation_and_plan(&pool, &mut scratch, &mut capture)
            .unwrap();
        assert_eq!(offset, 1);
        assert_eq!(retry.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        drop(retry);
        assert_eq!(capture.remaining_slots(), slots);
        assert_eq!(capture.remaining_header_bytes(), headers);
        segment.append(make_batch(&schema, &[4]), 2).unwrap();
        let suffix = segment.take_seal_buffer_registry_plan().unwrap().unwrap();
        assert!(suffix.remaining_slots() > 0);
        assert_eq!(capture.remaining_slots(), slots);
        drop((capture, suffix, scratch, segment));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn checked_append_denies_capacity_before_rows_offsets_or_dictionary_change() {
        use datafusion::execution::memory_pool::MemoryPool;
        let schema = segment_test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 3)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        let available = pool.available_bytes();
        let held = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, available - 16)
            .unwrap();
        let baseline = pool.reserved();
        let batch = make_city_batch(&schema, &["long city"], &["country"], &[123]);
        let denied = segment.append(batch.clone(), 4).unwrap_err();
        assert!(matches!(
            denied.downcast_ref::<MutableMemoryAdmission>(),
            Some(MutableMemoryAdmission::WorkerCapacity { .. })
        ));
        assert_eq!(segment.num_rows(), 0);
        assert_eq!(segment.latest_offset(), 3);
        assert_eq!(pool.reserved(), baseline);
        drop(held);
        segment.append(batch, 4).unwrap();
        assert_eq!(segment.num_rows(), 1);
        assert_eq!(segment.snapshot().unwrap()[0].num_rows(), 1);
    }

    #[test]
    fn checked_byte_limit_distinguishes_oversize_empty_from_seal_needed() {
        let schema = test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(pool, 4096)
            .unwrap();
        let denied = segment
            .append(make_batch(&schema, &vec![1; 1000]), 1)
            .unwrap_err();
        assert!(matches!(
            denied.downcast_ref::<MutableMemoryAdmission>(),
            Some(MutableMemoryAdmission::SegmentLimit { empty: true, .. })
        ));
        segment.append(make_batch(&schema, &[1, 2, 3]), 1).unwrap();
        let denied = segment
            .append(make_batch(&schema, &vec![2; 1000]), 2)
            .unwrap_err();
        assert!(matches!(
            denied.downcast_ref::<MutableMemoryAdmission>(),
            Some(MutableMemoryAdmission::SegmentLimit { empty: false, .. })
        ));
        assert_eq!(segment.num_rows(), 3);
        assert_eq!(segment.latest_offset(), 1);
    }

    #[test]
    fn checked_snapshot_pin_outlives_retirement_and_reset_retains_capacity_charge() {
        use datafusion::execution::memory_pool::MemoryPool;
        let schema = test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        segment
            .append(make_batch(&schema, &vec![42; 100]), 1)
            .unwrap();
        let snapshot = segment.snapshot().unwrap();
        let pinned_slice = snapshot[0].slice(0, 1);
        segment.drop_flushed().unwrap();
        let retained = segment.allocated_bytes().unwrap();
        assert!(
            pool.reserved() > retained,
            "retired buffer stays charged while pinned"
        );
        drop(snapshot);
        assert_eq!(
            pinned_slice
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            42
        );
        drop(pinned_slice);
        assert_eq!(
            pool.reserved(),
            retained,
            "only reusable empty segment capacities remain"
        );
        assert!(retained > 0);
        drop(segment);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn immutable_validity_uses_preaccepted_quota_under_full_normal_lane_and_survives_retry() {
        use datafusion::execution::memory_pool::MemoryPool;
        let schema = test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let segment = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        segment.append(make_batch(&schema, &[1, 2, 3]), 1).unwrap();
        let initial = segment.seal_validity_reservation(3).unwrap().unwrap();
        let initial_bytes = initial.size();
        drop(initial);
        let held = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let total = pool.reserved();
        let attempt = segment.seal_validity_reservation(3).unwrap().unwrap();
        let bitmap: RoaringBitmap = (0..3).collect();
        assert_eq!(
            pool.reserved(),
            total,
            "immutable construction consumes prepaid allowance without new admission"
        );
        drop((bitmap, attempt));
        let retry = segment.seal_validity_reservation(3).unwrap().unwrap();
        assert_eq!(
            retry.size(),
            initial_bytes,
            "failure/cancellation retains allowance for retry"
        );
        segment.drop_flushed().unwrap();
        assert!(segment.seal_validity_reservation(0).unwrap().is_none());
        let pinned = pool.reserved();
        drop(retry);
        assert_eq!(
            pool.reserved(),
            pinned - initial_bytes,
            "immutable owner's lifetime releases transferred quota"
        );
        drop((held, segment));
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn checked_wide_dictionary_capture_limit_is_admitted_before_append() {
        let schema = segment_test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 32768).unwrap());
        let segment = MutableSegment::new(Arc::clone(&schema), 0, 0)
            .with_worker_memory(pool, 1 << 20)
            .unwrap();
        let wide = "w".repeat(5000);
        let denied = segment
            .append(make_city_batch(&schema, &[&wide], &["US"], &[1]), 1)
            .unwrap_err();
        assert!(matches!(
            denied.downcast_ref::<MutableMemoryAdmission>(),
            Some(MutableMemoryAdmission::SegmentLimit { empty: true, .. })
        ));
        assert_eq!(segment.num_rows(), 0);
    }

    #[test]
    fn materialization_bound_uses_visible_string_and_primitive_windows() {
        let schema = segment_test_schema();
        let wide = "x".repeat(100_000);
        let batch = make_city_batch(&schema, &[&wide, "a"], &["US", "UK"], &[1, 2]);
        let slice = batch.slice(1, 1);
        let bytes = materialized_batch_bytes(&slice).unwrap();
        assert!(
            bytes < 1024,
            "visible one-row copy does not inherit the wide backing allocation"
        );
        assert!(materialized_batch_bytes(&batch).unwrap() > 100_000);
    }

    #[tokio::test]
    async fn mutation_guard_serializes_capture_and_producer_boundary() {
        let segment = Arc::new(MutableSegment::new(test_schema(), 0, 0));
        let capture = segment.mutation_guard().await;
        let producer_segment = Arc::clone(&segment);
        let producer = tokio::spawn(async move { producer_segment.mutation_guard().await });
        tokio::task::yield_now().await;
        assert!(!producer.is_finished());
        drop(capture);
        let held = producer.await.unwrap();
        drop(held);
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
    fn replacement_append_stays_hidden_until_transaction_activation() {
        let schema = test_schema();
        let segment = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);
        segment.append(make_batch(&schema, &[10]), 0).unwrap();
        let (candidate, _activation_scratch) = segment
            .append_unpublished(&make_batch(&schema, &[20]), 1)
            .unwrap();
        assert!(!segment.is_row_valid(candidate).unwrap());
        let visible = segment.snapshot().unwrap();
        assert_eq!(visible.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(
            visible[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            10
        );
        segment.invalidate_row(0).unwrap();
        segment.mark_row_valid(candidate).unwrap();
        let visible = segment.snapshot().unwrap();
        assert_eq!(visible.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(
            visible[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            20
        );
    }

    #[test]
    fn hidden_activation_keeps_array_to_bitset_workspace_at_full_normal_capacity() {
        let schema = test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(2 << 20, 0, 1 << 20).unwrap());
        let segment = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        let batch = make_batch(&schema, &vec![42; 4097]);
        let (first, activation) = segment.append_unpublished(&batch, 9).unwrap();
        let activation = activation.unwrap();
        assert_eq!(activation.size(), 8192 * std::mem::size_of::<u16>());
        assert_eq!(
            segment
                .valid_doc_ids
                .as_ref()
                .unwrap()
                .read()
                .unwrap()
                .len(),
            0
        );
        let blocker = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let charged = pool.snapshot().total_bytes;
        for row in 0..4097 {
            segment.mark_row_valid(first + row).unwrap();
        }
        assert_eq!(pool.snapshot().total_bytes, charged);
        assert!(
            segment
                .valid_doc_ids
                .as_ref()
                .unwrap()
                .read()
                .unwrap()
                .statistics()
                .n_bytes_bitset_containers
                > 0
        );
        drop(activation);
        assert_eq!(pool.snapshot().total_bytes, charged - 16_384);
        drop(blocker);
        drop(segment);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn hidden_activation_workspace_denial_precedes_candidate_mutation() {
        let schema = test_schema();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(2 << 20, 0, 1 << 20).unwrap());
        let segment = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0)
            .with_worker_memory(Arc::clone(&pool), 1 << 20)
            .unwrap();
        segment.append(make_batch(&schema, &[1]), 7).unwrap();
        let blocker = pool
            .try_reserve(
                WorkerMemoryKind::IngestionBuffers,
                pool.available_bytes() - 16_383,
            )
            .unwrap();
        let charged = pool.snapshot().total_bytes;
        let error = segment
            .append_unpublished(&make_batch(&schema, &[2]), 8)
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<MutableMemoryAdmission>(),
            Some(MutableMemoryAdmission::WorkerCapacity {
                required: 16_384,
                ..
            })
        ));
        assert_eq!(segment.num_rows(), 1);
        assert_eq!(segment.latest_offset(), 7);
        assert!(segment.is_row_valid(0).unwrap());
        assert_eq!(pool.snapshot().total_bytes, charged);
        drop(blocker);
        drop(segment);
        assert_eq!(pool.snapshot().total_bytes, 0);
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
                batches: Vec::new(),
                values_map: HashMap::new(),
            })
        };
        for i in 0..=MAX_AGG_SNAPSHOT_SHAPES {
            cache.insert_agg(vec![AggColEmit::Primitive(i)], empty_snapshot());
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
