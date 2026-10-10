//! Plans bounded seal index representations from the current segment only.

use std::mem::size_of;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::SortColumn;
use datafusion::arrow::datatypes::DataType;
use roaring::RoaringBitmap;

use super::seal_resources::SealMemory;
use crate::cache_memory_pool::WorkerMemoryReservation;

fn add(bytes: &mut usize, additional: usize) -> Result<()> {
    *bytes = bytes
        .checked_add(additional)
        .context("seal index allocation plan overflow")?;
    Ok(())
}

fn slots(count: usize, width: usize) -> Result<usize> {
    count
        .checked_mul(width)
        .context("seal index allocation plan overflow")
}

fn buckets(entries: usize) -> Result<usize> {
    entries
        .checked_mul(8)
        .and_then(|n| n.checked_add(6))
        .map(|n| n / 7)
        .and_then(usize::checked_next_power_of_two)
        .map(|n| n.max(4))
        .context("seal index map capacity overflow")
}

fn bitmap_container_bytes(cardinality: usize) -> usize {
    // Roaring arrays grow geometrically up to the 4096-entry dense threshold.
    // Bitset containers use 1024 u64 words. Reserve both stores at conversion.
    let array = cardinality.max(4).next_power_of_two().min(4096) * size_of::<u16>();
    if cardinality > 4096 {
        array + 1024 * size_of::<u64>()
    } else {
        array
    }
}

fn bitmap_group_bytes(positions: &[u32]) -> Result<usize> {
    let mut bytes = 0;
    let mut containers = 0usize;
    let mut start = 0;
    while start < positions.len() {
        let key = positions[start] >> 16;
        let mut end = start + 1;
        while end < positions.len() && positions[end] >> 16 == key {
            end += 1;
        }
        add(&mut bytes, bitmap_container_bytes(end - start))?;
        containers += 1;
        start = end;
    }
    // Reserve the full replacement container vector while the previous vector
    // remains live during growth. A container's tagged storage fits 64 bytes.
    let capacity = containers
        .max(4)
        .checked_next_power_of_two()
        .context("Roaring container count overflow")?;
    add(&mut bytes, slots(capacity, 64)?)?;
    add(&mut bytes, slots(capacity, 64)?)?;
    Ok(bytes)
}

fn key_bytes(array: &dyn Array, row: usize, memory: &SealMemory) -> Result<usize> {
    match array.data_type() {
        DataType::Utf8 => return Ok(array.as_string::<i32>().value(row).len()),
        DataType::LargeUtf8 => return Ok(array.as_string::<i64>().value(row).len()),
        DataType::Utf8View => return Ok(array.as_string_view().value(row).len()),
        other => anyhow::ensure!(
            other.is_primitive() || other == &DataType::Boolean,
            "seal dimension allocation planner does not support {other}"
        ),
    }
    // Primitive display owns one fixed-size formatter, not the full array's
    // Debug representation. Count formatted bytes without allocating a String.
    let _formatter = memory.reserve(formatter_quota(array.data_type())?)?;
    let options = datafusion::arrow::util::display::FormatOptions::default();
    let formatter = datafusion::arrow::util::display::ArrayFormatter::try_new(array, &options)?;
    let mut counter = FormattedBytes(0);
    formatter.value(row).write(&mut counter)?;
    Ok(counter.0)
}

/// A declared quota for Arrow's formatter tree. Each node owns a boxed state;
/// compound nodes additionally own formatter vectors. This quota is independent
/// of the cell's formatted payload, which the counting writer measures exactly.
fn formatter_quota(data_type: &DataType) -> Result<usize> {
    let mut bytes = 1024;
    match data_type {
        DataType::Dictionary(_, values) => add(&mut bytes, formatter_quota(values)?)?,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => add(&mut bytes, formatter_quota(field.data_type())?)?,
        DataType::Struct(fields) => {
            let capacity = fields
                .len()
                .max(4)
                .checked_next_power_of_two()
                .context("formatter fields overflow")?;
            add(
                &mut bytes,
                slots(
                    capacity,
                    2 * size_of::<(&str, datafusion::arrow::util::display::ArrayFormatter<'_>)>(),
                )?,
            )?;
            for field in fields {
                add(&mut bytes, formatter_quota(field.data_type())?)?;
            }
        }
        DataType::Union(fields, _) => {
            let count = fields.iter().try_fold(0usize, |count, (id, _)| {
                Ok::<_, anyhow::Error>(
                    count.max(
                        usize::try_from(id)?
                            .checked_add(1)
                            .context("formatter union ID overflow")?,
                    ),
                )
            })?;
            add(
                &mut bytes,
                slots(
                    count,
                    size_of::<Option<(&str, datafusion::arrow::util::display::ArrayFormatter<'_>)>>(
                    ),
                )?,
            )?;
            for (_, field) in fields.iter() {
                add(&mut bytes, formatter_quota(field.data_type())?)?;
            }
        }
        DataType::RunEndEncoded(_, values) => {
            add(&mut bytes, formatter_quota(values.data_type())?)?;
        }
        _ => {}
    }
    Ok(bytes)
}

struct FormattedBytes(usize);

impl std::fmt::Write for FormattedBytes {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        self.0 = self.0.checked_add(value.len()).ok_or(std::fmt::Error)?;
        Ok(())
    }
}

/// Count actual distinct value groups and their sparse/dense bitmap shapes
/// before allocating the index. Temporary sorting only owns row positions.
pub(super) fn inverted_charge(
    batch: &RecordBatch,
    columns: &[String],
    memory: &SealMemory,
) -> Result<Option<WorkerMemoryReservation>> {
    let mut bytes = slots(
        buckets(columns.len())?,
        size_of::<(String, std::collections::HashMap<String, RoaringBitmap>)>() + 1,
    )?;
    for name in columns {
        let Ok(column) = batch.schema().index_of(name) else {
            continue;
        };
        let array = batch.column(column);
        if !crate::inverted_index::is_indexable_type(array.data_type()) {
            continue;
        }
        let _indices = memory.reserve(slots(batch.num_rows(), size_of::<u32>())?)?;
        let rows = u32::try_from(batch.num_rows()).context("inverted seal exceeds u32 rows")?;
        let mut positions: Vec<u32> = (0..rows).collect();
        let comparator =
            datafusion::arrow::compute::kernels::sort::LexicographicalComparator::try_new(&[
                SortColumn {
                    values: array.clone(),
                    options: None,
                },
            ])?;
        positions.sort_unstable_by(|left, right| {
            comparator
                .compare(*left as usize, *right as usize)
                .then_with(|| left.cmp(right))
        });
        let mut groups = 0;
        let mut start = 0;
        let mut largest_bitmap = 0;
        let mut largest_key = 0;
        while start < positions.len() {
            if array.is_null(positions[start] as usize) {
                start += 1;
                continue;
            }
            let mut end = start + 1;
            while end < positions.len()
                && comparator
                    .compare(positions[start] as usize, positions[end] as usize)
                    .is_eq()
            {
                end += 1;
            }
            let bitmap = bitmap_group_bytes(&positions[start..end])?;
            add(&mut bytes, bitmap)?;
            largest_bitmap = largest_bitmap.max(bitmap);
            let key = key_bytes(array.as_ref(), positions[start] as usize, memory)?;
            add(&mut bytes, key)?;
            largest_key = largest_key.max(key);
            groups += 1;
            start = end;
        }
        // Hash-table replacements and deterministic output reference sorting.
        let table = slots(buckets(groups)?, size_of::<(String, RoaringBitmap)>() + 1)?;
        add(&mut bytes, table)?;
        add(&mut bytes, table)?;
        add(
            &mut bytes,
            slots(groups, size_of::<(&String, &RoaringBitmap)>())?,
        )?;
        add(&mut bytes, largest_bitmap)?;
        add(&mut bytes, largest_key)?;
        add(&mut bytes, name.len())?;
        add(&mut bytes, formatter_quota(array.data_type())?)?;
    }
    memory.reserve(bytes)
}

pub(super) fn range_charge(
    rows: usize,
    slice_count: u32,
    memory: &SealMemory,
) -> Result<Option<WorkerMemoryReservation>> {
    let words = rows
        .div_ceil(64)
        .max(4)
        .checked_next_power_of_two()
        .context("range slice capacity overflow")?;
    let mut bytes = slots(words, size_of::<u64>() * usize::try_from(slice_count)?)?;
    add(
        &mut bytes,
        slots(usize::try_from(slice_count)?, size_of::<Vec<u64>>())?,
    )?;
    add(
        &mut bytes,
        slots(
            rows.max(4)
                .checked_next_power_of_two()
                .context("range row-map capacity overflow")?,
            size_of::<u32>(),
        )?,
    )?;
    // Null bitmap construction holds all, non-null and resulting containers.
    let containers = rows
        .div_ceil(65536)
        .max(4)
        .checked_next_power_of_two()
        .context("range null container capacity overflow")?;
    let bitmap = slots(containers, 1024 * size_of::<u64>() + 64)?;
    for _ in 0..3 {
        add(&mut bytes, bitmap)?;
    }
    add(&mut bytes, bitmap)?; // serialized null bitmap
    add(&mut bytes, 8 * 1024)?; // buffered file output
    memory.reserve(bytes)
}

/// One rollup level at a time: keys, row lists, output values, and Arrow
/// conversion. No reservation or allocation scales with the full 2^D cube.
pub(super) fn cube_charge(
    batch: &RecordBatch,
    config: &crate::star_tree::StarTreeConfig,
    memory: &SealMemory,
) -> Result<Option<WorkerMemoryReservation>> {
    let rows = batch.num_rows();
    let dims = config.dimensions_split_order.len();
    let metrics = config
        .metric_aggregations
        .iter()
        .try_fold(0usize, |count, metric| {
            count
                .checked_add(metric.functions.len())
                .context("cube metric count overflow")
        })?;
    let offsets = rows.checked_add(1).context("cube row count overflow")?;
    let mut bytes = 0;
    let mut strings = 0;
    let mut formatter_bytes = 0;
    for dimension in &config.dimensions_split_order {
        let array = batch.column(batch.schema().index_of(dimension)?);
        formatter_bytes = formatter_bytes.max(formatter_quota(array.data_type())?);
        for row in 0..array.len() {
            if !array.is_null(row) {
                add(&mut strings, key_bytes(array.as_ref(), row, memory)?)?;
            }
        }
    }
    add(&mut bytes, formatter_bytes)?;
    let table = slots(buckets(rows)?, size_of::<(Vec<String>, Vec<usize>)>() + 1)?;
    add(&mut bytes, table)?;
    add(&mut bytes, table)?;
    add(
        &mut bytes,
        slots(rows, size_of::<(Vec<String>, Vec<usize>)>())?,
    )?;
    add(&mut bytes, slots(rows, 4 * size_of::<usize>())?)?;
    // Group key vectors; output row strings; temporary clones for Arrow.
    for _ in 0..3 {
        add(&mut bytes, slots(rows, slots(dims, size_of::<String>())?)?)?;
        add(&mut bytes, strings)?;
    }
    add(&mut bytes, strings)?; // Arrow Utf8 payload buffers
    add(&mut bytes, slots(offsets, slots(dims, size_of::<i32>())?)?)?;
    add(
        &mut bytes,
        slots(
            rows,
            size_of::<i32>()
                .checked_add(slots(
                    metrics,
                    crate::cube_index::builder::CubeIndexBuilder::metric_value_width(),
                )?)
                .context("cube metric width overflow")?,
        )?,
    )?;
    add(&mut bytes, slots(rows, slots(metrics, size_of::<i64>())?)?)?;
    for metric in &config.metric_aggregations {
        for function in &metric.functions {
            if *function == crate::star_tree::config::AggregationFunction::DistinctCountHll {
                let registers = 1usize << crate::hll::DEFAULT_LOG2M;
                add(&mut bytes, registers)?;
                for _ in 0..3 {
                    add(&mut bytes, slots(rows, registers + 1)?)?;
                }
                add(
                    &mut bytes,
                    slots(offsets, size_of::<i32>() + size_of::<&[u8]>())?,
                )?;
            }
        }
    }
    memory.reserve(bytes)
}
