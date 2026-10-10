//! Allocation plans for star-tree construction. Counts describe the actual
//! intermediate representations, rather than an Arrow-to-index multiplier.

use std::mem::size_of;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;

use super::builder::MetricValue;
use super::config::{AggregationFunction, StarTreeConfig};

pub(super) fn add(total: &mut usize, bytes: usize) -> Result<()> {
    *total = total
        .checked_add(bytes)
        .context("star-tree allocation size overflow")?;
    Ok(())
}

pub(super) fn slots(count: usize, width: usize) -> Result<usize> {
    count
        .checked_mul(width)
        .context("star-tree allocation size overflow")
}

pub(super) fn capacity(current: usize, needed: usize) -> usize {
    if needed <= current {
        current
    } else {
        current.saturating_mul(2).max(4).max(needed)
    }
}

/// Upper bound for phase-one collections, dictionaries, encoded/concatenated
/// and reordered arrays, sort positions, output values and HLL accumulators.
/// Every input row may form its own aggregate group.
pub(super) fn initial_bytes(batches: &[RecordBatch], config: &StarTreeConfig) -> Result<usize> {
    let rows = batches.iter().try_fold(0usize, |rows, batch| {
        rows.checked_add(batch.num_rows())
            .context("star-tree row count overflow")
    })?;
    let mut bytes = 0;
    for batch in batches {
        // Concatenation and sort each produce a full set of metric arrays.
        add(&mut bytes, batch.get_array_memory_size())?;
        add(&mut bytes, batch.get_array_memory_size())?;
    }
    for dimension in &config.dimensions_split_order {
        let mut strings = 0;
        for batch in batches {
            let array = batch.column(batch.schema().index_of(dimension)?);
            for row in 0..array.len() {
                if array.is_null(row) {
                    continue;
                }
                let len = match array.data_type() {
                    DataType::Utf8 => array.as_string::<i32>().value(row).len(),
                    DataType::Utf8View => array.as_string_view().value(row).len(),
                    other => anyhow::bail!("unsupported star-tree dimension {other}"),
                };
                add(&mut strings, len)?;
            }
        }
        // Collected values and dictionary reverse-lookup values own strings.
        add(&mut bytes, strings)?;
        add(&mut bytes, strings)?;
        add(&mut bytes, slots(rows, size_of::<String>())?)?;
        let buckets = rows
            .checked_mul(8)
            .and_then(|n| n.checked_add(6))
            .map(|n| n / 7)
            .and_then(usize::checked_next_power_of_two)
            .context("star-tree dictionary bucket size overflow")?
            .max(4);
        add(&mut bytes, slots(buckets, size_of::<(String, i32)>() + 1)?)?;
        add(&mut bytes, 16)?;
        add(&mut bytes, dimension.len())?;
        // Original encoded dimensions, concat, reorder, and aggregate output.
        for _ in 0..4 {
            add(&mut bytes, slots(rows, size_of::<i32>())?)?;
            add(&mut bytes, rows.div_ceil(8).next_multiple_of(64))?;
        }
    }
    add(
        &mut bytes,
        slots(rows, size_of::<usize>() + size_of::<u32>())?,
    )?;
    for metric in &config.metric_aggregations {
        for function in &metric.functions {
            add(&mut bytes, slots(rows, size_of::<MetricValue>())?)?;
            if *function == AggregationFunction::DistinctCountHll {
                let registers = 1usize << crate::hll::DEFAULT_LOG2M;
                // Per-group serialized sketches and BinaryArray payload copy.
                add(&mut bytes, slots(rows, registers + 1)?)?;
                add(&mut bytes, slots(rows, registers + 1)?)?;
                add(
                    &mut bytes,
                    slots(
                        rows.checked_add(1)
                            .context("star-tree output row count overflow")?,
                        size_of::<i32>(),
                    )?,
                )?;
                add(&mut bytes, registers)?;
                add(&mut bytes, slots(rows, size_of::<&[u8]>())?)?;
            } else {
                add(&mut bytes, slots(rows, size_of::<i64>())?)?;
            }
        }
    }
    Ok(bytes)
}

pub(super) fn document_bytes(dimensions: usize, metrics: usize, rows: usize) -> Result<usize> {
    slots(
        rows,
        dimensions
            .checked_mul(size_of::<i32>())
            .and_then(|n| {
                metrics
                    .checked_mul(size_of::<MetricValue>())
                    .and_then(|m| n.checked_add(m))
            })
            .context("star-tree document width overflow")?,
    )
}

pub(super) fn binary_bytes(
    columns: &[Vec<MetricValue>],
    start: usize,
    end: usize,
) -> Result<usize> {
    let mut bytes = 0;
    for column in columns {
        for value in &column[start..end] {
            if let MetricValue::Binary(value) = value {
                add(&mut bytes, value.len())?;
            }
        }
    }
    Ok(bytes)
}
