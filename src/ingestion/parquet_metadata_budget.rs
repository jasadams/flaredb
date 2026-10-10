//! Charges Parquet state omitted by `ArrowWriter::memory_size`.
//!
//! Row-group/footer and page-index metadata survives every flush. This policy
//! owns its grant until the caller releases the completed data-file descriptors.
//! Bloom construction and untruncated statistics have a separate working grant.

use std::mem::size_of;
use std::sync::Mutex;

use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use datafusion::parquet::basic::Type;
use datafusion::parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;
use datafusion::parquet::file::page_index::offset_index::{OffsetIndexMetaData, PageLocation};
use datafusion::parquet::file::properties::{BloomFilterPosition, WriterProperties};
use datafusion::parquet::schema::types::{ColumnDescriptor, SchemaDescriptor};

use super::seal_resources::SealMemory;
use crate::cache_memory_pool::WorkerMemoryReservation;

#[derive(Debug, Default)]
struct MetadataState {
    groups: usize,
    payload_bytes: usize,
    reservation: Option<WorkerMemoryReservation>,
}

/// Caller-owned metadata budget shared with its encoder.
///
/// Keep this owner alive through consumption of returned Iceberg data-file stats.
#[derive(Debug)]
pub struct SealParquetMemoryBudget {
    memory: SealMemory,
    state: Mutex<MetadataState>,
}

#[derive(Debug)]
pub struct ParquetWorkingCharge {
    _reservation: Option<WorkerMemoryReservation>,
}

fn add(total: &mut usize, bytes: usize) -> Result<()> {
    *total = total
        .checked_add(bytes)
        .context("Parquet metadata size overflow")?;
    Ok(())
}

fn slots(count: usize, width: usize) -> Result<usize> {
    count
        .checked_mul(width)
        .context("Parquet metadata slot overflow")
}

fn vector_bytes(count: usize, width: usize) -> Result<usize> {
    let capacity = count
        .max(4)
        .checked_next_power_of_two()
        .context("Parquet vector capacity overflow")?;
    // Geometric replacement can hold old and new allocations concurrently.
    slots(capacity, width)?
        .checked_mul(2)
        .context("Parquet replacement overflow")
}

impl SealParquetMemoryBudget {
    pub(crate) fn new(memory: SealMemory) -> Self {
        Self {
            memory,
            state: Mutex::new(MetadataState::default()),
        }
    }

    pub(crate) fn admit_group(
        &self,
        batch: &RecordBatch,
        properties: &WriterProperties,
        schema: &SchemaDescriptor,
    ) -> Result<ParquetWorkingCharge> {
        if batch.num_rows() == 0 || self.memory.writer_capacity().is_none() {
            return Ok(ParquetWorkingCharge { _reservation: None });
        }
        // Each admitted write starts with an empty group and is flushed before
        // the next one. Row-count limits can split this write into several groups.
        let max_rows = properties.max_row_group_row_count().unwrap_or(usize::MAX);
        ensure!(
            max_rows > 0 && properties.write_batch_size() > 0,
            "invalid Parquet write shape"
        );
        let groups = batch.num_rows().div_ceil(max_rows);
        let mut plan = GroupPlan::default();
        for array in batch.columns() {
            visit_leaves(array.as_ref(), 0, properties, schema, groups, &mut plan)?;
        }
        ensure!(
            plan.column == schema.num_columns(),
            "unsupported Parquet nested leaf mapping"
        );
        let sorting = properties.sorting_columns().map_or(0, Vec::len);
        add(
            &mut plan.retained,
            slots(
                groups,
                slots(
                    sorting,
                    size_of::<datafusion::parquet::file::metadata::SortingColumn>(),
                )?,
            )?,
        )?;
        // The completed footer/data-file statistics and their serialization
        // coexist with the encoder metadata. Fund both representations.
        plan.retained = slots(plan.retained, 2)?;
        let working = self.memory.reserve(plan.working)?;
        let mut state = self
            .state
            .lock()
            .map_err(|error| anyhow::anyhow!("Parquet metadata budget poisoned: {error}"))?;
        let next_groups = state
            .groups
            .checked_add(groups)
            .context("Parquet row-group count overflow")?;
        let payload = state
            .payload_bytes
            .checked_add(plan.retained)
            .context("Parquet retained metadata overflow")?;
        // Four growable group collections: footer, Bloom handles, column index,
        // offset index. Per-column contents are charged in GroupPlan.
        let headers = vector_bytes(
            next_groups,
            size_of::<RowGroupMetaData>() + 3 * size_of::<Vec<usize>>(),
        )?;
        let bytes = payload
            .checked_add(headers)
            .context("Parquet total metadata overflow")?;
        if let Some(reservation) = &mut state.reservation {
            reservation.try_resize(bytes)?;
        } else {
            state.reservation = self.memory.reserve(bytes)?;
        }
        state.groups = next_groups;
        state.payload_bytes = payload;
        drop(state);
        Ok(ParquetWorkingCharge {
            _reservation: working,
        })
    }
}

#[derive(Debug, Default)]
struct GroupPlan {
    column: usize,
    retained: usize,
    working: usize,
}

fn visit_leaves(
    array: &dyn Array,
    parent_rows: usize,
    properties: &WriterProperties,
    schema: &SchemaDescriptor,
    groups: usize,
    plan: &mut GroupPlan,
) -> Result<()> {
    let inherited = parent_rows
        .checked_add(array.len())
        .context("Parquet nested value count overflow")?;
    match array.data_type() {
        DataType::Struct(_) => {
            for child in array.as_struct().columns() {
                visit_leaves(
                    child.as_ref(),
                    parent_rows,
                    properties,
                    schema,
                    groups,
                    plan,
                )?;
            }
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let start = usize::try_from(offsets[0])?;
            let end = usize::try_from(offsets[array.len()])?;
            visit_leaves(
                list.values().slice(start, end - start).as_ref(),
                inherited,
                properties,
                schema,
                groups,
                plan,
            )?;
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let offsets = list.value_offsets();
            let start = usize::try_from(offsets[0])?;
            let end = usize::try_from(offsets[array.len()])?;
            visit_leaves(
                list.values().slice(start, end - start).as_ref(),
                inherited,
                properties,
                schema,
                groups,
                plan,
            )?;
        }
        DataType::FixedSizeList(_, _) => {
            let list = array.as_fixed_size_list();
            visit_leaves(
                list.values().as_ref(),
                inherited,
                properties,
                schema,
                groups,
                plan,
            )?;
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            let start = usize::try_from(offsets[0])?;
            let end = usize::try_from(offsets[array.len()])?;
            let entries = map.entries().slice(start, end - start);
            visit_leaves(&entries, inherited, properties, schema, groups, plan)?;
        }
        DataType::Union(_, _) | DataType::ListView(_) | DataType::LargeListView(_) => {
            anyhow::bail!("unsupported Parquet admission shape {}", array.data_type());
        }
        _ => {
            ensure!(
                plan.column < schema.num_columns(),
                "Parquet leaf count exceeds schema"
            );
            let descriptor = schema.column(plan.column);
            plan.column += 1;
            plan_leaf(array, inherited, &descriptor, properties, groups, plan)?;
        }
    }
    Ok(())
}

fn maximum_value_bytes(array: &dyn Array, descriptor: &ColumnDescriptor) -> usize {
    match array.data_type() {
        DataType::Utf8 => array
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::len)
            .max()
            .unwrap_or(0),
        DataType::LargeUtf8 => array
            .as_string::<i64>()
            .iter()
            .flatten()
            .map(str::len)
            .max()
            .unwrap_or(0),
        DataType::Utf8View => array
            .as_string_view()
            .iter()
            .flatten()
            .map(str::len)
            .max()
            .unwrap_or(0),
        DataType::Binary => array
            .as_binary::<i32>()
            .iter()
            .flatten()
            .map(<[u8]>::len)
            .max()
            .unwrap_or(0),
        DataType::LargeBinary => array
            .as_binary::<i64>()
            .iter()
            .flatten()
            .map(<[u8]>::len)
            .max()
            .unwrap_or(0),
        DataType::BinaryView => array
            .as_binary_view()
            .iter()
            .flatten()
            .map(<[u8]>::len)
            .max()
            .unwrap_or(0),
        _ => match descriptor.physical_type() {
            Type::BOOLEAN => 1,
            Type::INT32 | Type::FLOAT => 4,
            Type::INT64 | Type::DOUBLE => 8,
            Type::INT96 => 12,
            Type::FIXED_LEN_BYTE_ARRAY => usize::try_from(descriptor.type_length()).unwrap_or(0),
            Type::BYTE_ARRAY => array.get_buffer_memory_size(),
        },
    }
}

fn plan_leaf(
    array: &dyn Array,
    values: usize,
    descriptor: &ColumnDescriptor,
    properties: &WriterProperties,
    groups: usize,
    plan: &mut GroupPlan,
) -> Result<()> {
    // The column writer tests page limits only between write_batch_size chunks.
    // Nested repetition/definition values, not just top-level rows, determine
    // the number of possible page entries. One final page per group is included.
    let pages = values
        .div_ceil(properties.write_batch_size())
        .checked_add(groups)
        .context("Parquet page count overflow")?;
    let max_value = maximum_value_bytes(array, descriptor);
    // Fixed-length binary/decimal statistics are not always truncatable.
    let variable = descriptor.physical_type() == Type::BYTE_ARRAY;
    let page_value = if variable {
        properties
            .column_index_truncate_length()
            .map_or(max_value, |limit| max_value.min(limit.saturating_add(4)))
    } else {
        max_value
    };
    let footer_value = if variable {
        properties
            .statistics_truncate_length()
            .map_or(max_value, |limit| max_value.min(limit.saturating_add(4)))
    } else {
        max_value
    };
    let histogram_width = usize::try_from(descriptor.max_def_level())?
        .checked_add(usize::try_from(descriptor.max_rep_level())?)
        .and_then(|value| value.checked_add(2))
        .context("Parquet level histogram overflow")?;
    let page_width = size_of::<PageLocation>()
        + 3 * size_of::<i64>()
        + size_of::<bool>()
        + 2 * size_of::<usize>()
        + slots(histogram_width, size_of::<i64>())?;
    add(&mut plan.retained, vector_bytes(pages, page_width)?)?;
    add(
        &mut plan.retained,
        vector_bytes(pages, slots(page_value, 2)?)?,
    )?;
    let path_bytes = descriptor
        .path()
        .parts()
        .iter()
        .try_fold(0usize, |bytes, name| {
            bytes
                .checked_add(name.len())
                .context("Parquet path size overflow")
        })?;
    let column_width = size_of::<ColumnChunkMetaData>()
        + size_of::<ColumnIndexMetaData>()
        + size_of::<OffsetIndexMetaData>()
        + size_of::<Option<datafusion::parquet::bloom_filter::Sbbf>>()
        + 2 * size_of::<Vec<usize>>();
    add(&mut plan.retained, slots(groups, column_width)?)?;
    add(
        &mut plan.retained,
        slots(
            groups,
            slots(footer_value, 2)?
                + path_bytes
                + slots(descriptor.path().parts().len(), size_of::<String>())?
                + slots(histogram_width, size_of::<i64>())?,
        )?,
    )?;
    // Min/max values are collected before truncation, with temporary copies.
    add(&mut plan.working, slots(max_value, 4)?)?;
    if let Some(bloom) = properties.bloom_filter_properties(descriptor.path()) {
        let bytes = bloom_bytes(bloom.ndv(), bloom.fpp())?;
        // Bloom folding can own both the initial and replacement bitsets.
        add(&mut plan.working, slots(bytes, 2)?)?;
        if properties.bloom_filter_position() == BloomFilterPosition::End {
            add(&mut plan.retained, slots(groups, bytes)?)?;
        }
    }
    Ok(())
}

#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn bloom_bytes(ndv: u64, fpp: f64) -> Result<usize> {
    ensure!(
        fpp.is_finite() && fpp > 0.0 && fpp < 1.0,
        "invalid Bloom probability"
    );
    // Match parquet59 Sbbf::new_with_ndv_fpp, including its physical clamp.
    let bits = -8.0 * ndv as f64 / (1.0 - fpp.powf(1.0 / 8.0)).ln();
    let bytes = (bits as usize / 8).clamp(
        datafusion::parquet::bloom_filter::BITSET_MIN_LENGTH,
        datafusion::parquet::bloom_filter::BITSET_MAX_LENGTH,
    );
    Ok(bytes.next_power_of_two())
}

impl iceberg::writer::file_writer::ParquetMemoryBudget for SealParquetMemoryBudget {
    fn admit(
        &self,
        batch: &RecordBatch,
        properties: &WriterProperties,
        schema: &SchemaDescriptor,
    ) -> iceberg::Result<Box<dyn std::fmt::Debug + Send + Sync>> {
        self.admit_group(batch, properties, schema)
            .map(|charge| Box::new(charge) as Box<dyn std::fmt::Debug + Send + Sync>)
            .map_err(|error| {
                iceberg::Error::new(
                    iceberg::ErrorKind::DataInvalid,
                    "Parquet metadata allocation cannot fit worker budget",
                )
                .with_source(error)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind};
    use crate::ingestion::seal_resources::SealLimiter;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::parquet::arrow::ArrowSchemaConverter;
    use std::sync::Arc;

    fn batch() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from_iter_values(0..1024))],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn metadata_charge_survives_flush_and_one_million_narrow_rows_fit() {
        let pool = Arc::new(SharedCacheMemoryPool::new(64 * 1024 * 1024));
        let limiter = SealLimiter::with_memory(1, Arc::clone(&pool)).unwrap();
        limiter
            .run("events", async {
                let budget = SealParquetMemoryBudget::new(SealMemory::current());
                let batch = batch();
                let schema = ArrowSchemaConverter::new()
                    .convert(batch.schema().as_ref())
                    .unwrap();
                let properties = WriterProperties::default();
                for _ in 0..1024 {
                    let working = budget.admit_group(&batch, &properties, &schema).unwrap();
                    drop(working);
                }
                assert!(pool.snapshot().seal_scratch_bytes > 0);
                assert!(
                    pool.snapshot().seal_scratch_bytes < 16 * 1024 * 1024,
                    "page plans must not assume one page per row"
                );
                drop(budget);
                assert_eq!(pool.snapshot().total_bytes, 0);
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn metadata_growth_rejects_before_mutating_then_recovers() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1024 * 1024));
        let limiter = SealLimiter::with_memory(1, Arc::clone(&pool)).unwrap();
        limiter
            .run("events", async {
                let budget = SealParquetMemoryBudget::new(SealMemory::current());
                let batch = batch();
                let schema = ArrowSchemaConverter::new()
                    .convert(batch.schema().as_ref())
                    .unwrap();
                let properties = WriterProperties::default();
                drop(budget.admit_group(&batch, &properties, &schema).unwrap());
                let before = pool.snapshot().total_bytes;
                let remaining = pool.available_bytes();
                let held = pool
                    .try_reserve(WorkerMemoryKind::SealScratch, remaining)
                    .unwrap();
                assert!(budget.admit_group(&batch, &properties, &schema).is_err());
                drop(held);
                assert_eq!(pool.snapshot().total_bytes, before);
                drop(budget.admit_group(&batch, &properties, &schema).unwrap());
                assert!(pool.snapshot().total_bytes > before);
                drop(budget);
                assert_eq!(pool.snapshot().total_bytes, 0);
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn configured_high_ndv_rejects_before_native_encoder_allocates_bloom() {
        let pool = Arc::new(SharedCacheMemoryPool::new(8 * 1024 * 1024));
        let limiter = SealLimiter::with_memory(1, Arc::clone(&pool)).unwrap();
        let batch = batch();
        let properties = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .set_bloom_filter_max_ndv(100_000_000)
            .build();
        let mut output = Vec::new();
        let result = limiter
            .run("events", async {
                super::super::parquet_seal::write_parquet(
                    &mut output,
                    &batch,
                    properties,
                    &SealMemory::current(),
                )
            })
            .await;
        assert!(result.is_err());
        assert_eq!(
            output.len(),
            4,
            "admission must fail before any encoded column data"
        );
        assert_eq!(pool.snapshot().total_bytes, 0);
    }
}
