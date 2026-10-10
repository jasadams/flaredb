//! Storage-owned charges for Parquet metadata and byte-range ownership.
//!
//! The upstream reader API returns a raw `Arc<ParquetMetaData>`, so a cache
//! wrapper cannot carry a charge through all reader clones. This process-lived
//! registry retains charges until the metadata and its shared schema expire.

use std::sync::{Arc, LazyLock, Mutex, Weak};

use anyhow::{Context, Result};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor, Type as ParquetType};

use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerCacheReclaimer};
use crate::index_memory::IndexAllocation;

/// Hash private reader-option fields through Debug without materializing a
/// potentially large schema or virtual-column string.
pub fn hash_debug(hash: &mut sha2::Sha256, value: &impl std::fmt::Debug) -> std::fmt::Result {
    use sha2::Digest as _;
    use std::fmt::Write as _;

    struct HashWriter<'a>(&'a mut sha2::Sha256);
    impl std::fmt::Write for HashWriter<'_> {
        fn write_str(&mut self, value: &str) -> std::fmt::Result {
            self.0.update(value.as_bytes());
            Ok(())
        }
    }
    write!(HashWriter(hash), "{value:?}")
}

#[derive(Debug)]
struct MetadataLease {
    metadata: Weak<ParquetMetaData>,
    schema: Weak<SchemaDescriptor>,
    columns: Vec<Weak<ColumnDescriptor>>,
    types: Vec<Weak<ParquetType>>,
    _allocation: Arc<IndexAllocation>,
}

#[derive(Debug, Default)]
struct MetadataLeaseRegistry {
    leases: Mutex<MetadataLeaseSweep>,
}

/// Individually admitted nodes avoid an unbounded, uncharged global table.
struct MetadataLeaseNode {
    lease: MetadataLease,
    next: Option<Box<Self>>,
}

#[derive(Default)]
struct MetadataLeaseList {
    head: Option<Box<MetadataLeaseNode>>,
    len: usize,
}

impl std::fmt::Debug for MetadataLeaseList {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MetadataLeaseList")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl MetadataLeaseList {
    fn push(&mut self, mut node: Box<MetadataLeaseNode>) {
        node.next = self.head.take();
        self.head = Some(node);
        self.len += 1;
    }

    fn pop(&mut self) -> Option<Box<MetadataLeaseNode>> {
        let mut node = self.head.take()?;
        self.head = node.next.take();
        self.len -= 1;
        Some(node)
    }
}

impl Drop for MetadataLeaseList {
    fn drop(&mut self) {
        // Unlink iteratively: a long registry must not recurse on the stack.
        while self.pop().is_some() {}
    }
}

#[derive(Debug, Default)]
struct MetadataLeaseSweep {
    active: MetadataLeaseList,
    pending: MetadataLeaseList,
}

static METADATA_LEASES: LazyLock<Arc<MetadataLeaseRegistry>> =
    LazyLock::new(|| Arc::new(MetadataLeaseRegistry::default()));

impl WorkerCacheReclaimer for MetadataLeaseRegistry {
    fn reclaim_one(&self) -> bool {
        let Ok(mut sweep) = self.leases.try_lock() else {
            return false;
        };
        if sweep.active.len == 0 {
            sweep.active = std::mem::take(&mut sweep.pending);
        }
        let mut reclaimed = false;
        // Rotate existing boxes without allocating a replacement node. New
        // registrations wait in pending while this bounded sweep advances.
        for _ in 0..512 {
            let Some(node) = sweep.active.pop() else {
                break;
            };
            let lease = &node.lease;
            if lease.metadata.strong_count() == 0
                && lease.schema.strong_count() == 0
                && lease
                    .columns
                    .iter()
                    .all(|column| column.strong_count() == 0)
                && lease
                    .types
                    .iter()
                    .all(|data_type| data_type.strong_count() == 0)
            {
                reclaimed = true;
                drop(node);
            } else {
                sweep.pending.push(node);
            }
        }
        // Pressure can advance beyond 512 pinned nodes to a later expired one.
        reclaimed || sweep.active.len != 0
    }
}

pub fn configure_metadata_reclamation(pool: &SharedCacheMemoryPool) {
    let registry: Arc<dyn WorkerCacheReclaimer> = Arc::clone(&METADATA_LEASES) as Arc<_>;
    pool.register_cache_reclaimer(Arc::downgrade(&registry));
}

pub fn reap_expired_metadata() {
    METADATA_LEASES.reclaim_one();
}

/// Publish only after decoding has been pre-admitted and the registry node has
/// been admitted. The charge intentionally outlives cache and worker handles.
pub fn retain_metadata(
    metadata: ParquetMetaData,
    mut allocation: IndexAllocation,
) -> Result<Arc<ParquetMetaData>> {
    if allocation.pool().is_none() {
        return Ok(Arc::new(metadata));
    }
    allocation.charge(
        std::mem::size_of::<MetadataLeaseNode>()
            .checked_add(2 * std::mem::size_of::<usize>())
            .context("Parquet metadata ownership size overflow")?,
    )?;
    let schema = metadata.file_metadata().schema_descr_ptr();
    let root_type = schema.root_schema_ptr();
    let type_count = schema_type_count(&root_type, 0)?;
    allocation.charge(crate::index_memory::slots(
        schema.num_columns(),
        std::mem::size_of::<Weak<ColumnDescriptor>>(),
    )?)?;
    allocation.charge(crate::index_memory::slots(
        type_count,
        std::mem::size_of::<Weak<ParquetType>>(),
    )?)?;
    let mut columns = Vec::with_capacity(schema.num_columns());
    columns.extend(schema.columns().iter().map(Arc::downgrade));
    let mut types = Vec::with_capacity(type_count);
    collect_schema_types(&root_type, &mut types);
    let statistic_count = binary_statistic_values(&metadata)?;
    allocation.charge(crate::index_memory::slots(
        statistic_count,
        std::mem::size_of::<StatisticBytes>() + std::mem::size_of::<usize>(),
    )?)?;
    allocation.charge(std::mem::size_of::<IndexAllocation>() + 2 * std::mem::size_of::<usize>())?;
    let replacement_headers = crate::index_memory::slots(
        metadata.num_row_groups(),
        std::mem::size_of::<parquet::file::metadata::RowGroupMetaData>(),
    )?
    .checked_add(crate::index_memory::slots(
        metadata
            .row_groups()
            .iter()
            .map(parquet::file::metadata::RowGroupMetaData::num_columns)
            .max()
            .unwrap_or(0),
        std::mem::size_of::<parquet::file::metadata::ColumnChunkMetaData>(),
    )?)
    .context("Parquet statistic replacement header overflow")?;
    let _replacement_scratch = if statistic_count == 0 {
        None
    } else {
        allocation.temporary(replacement_headers)?
    };
    let allocation = Arc::new(allocation);
    let metadata = if statistic_count == 0 {
        metadata
    } else {
        attach_statistic_owners(metadata, &allocation)?
    };
    let mut leases = METADATA_LEASES
        .leases
        .lock()
        .map_err(|error| anyhow::anyhow!("Parquet metadata lifetime registry poisoned: {error}"))?;
    let schema = Arc::downgrade(&schema);
    let metadata = Arc::new(metadata);
    leases.pending.push(Box::new(MetadataLeaseNode {
        lease: MetadataLease {
            metadata: Arc::downgrade(&metadata),
            schema,
            columns,
            types,
            _allocation: allocation,
        },
        next: None,
    }));
    drop(leases);
    Ok(metadata)
}

fn schema_type_count(data_type: &ParquetType, depth: usize) -> Result<usize> {
    anyhow::ensure!(
        depth < 64,
        "Parquet schema ownership nesting exceeds admitted bound"
    );
    if data_type.is_group() {
        data_type
            .get_fields()
            .iter()
            .try_fold(1usize, |total, child| {
                total
                    .checked_add(schema_type_count(child, depth + 1)?)
                    .context("Parquet shared schema size overflow")
            })
    } else {
        Ok(1)
    }
}

fn collect_schema_types(data_type: &Arc<ParquetType>, types: &mut Vec<Weak<ParquetType>>) {
    types.push(Arc::downgrade(data_type));
    if data_type.is_group() {
        for child in data_type.get_fields() {
            collect_schema_types(child, types);
        }
    }
}

fn binary_statistic_values(metadata: &ParquetMetaData) -> Result<usize> {
    use parquet::file::statistics::Statistics;
    metadata
        .row_groups()
        .iter()
        .flat_map(parquet::file::metadata::RowGroupMetaData::columns)
        .try_fold(0usize, |count, column| {
            let values = match column.statistics() {
                Some(Statistics::ByteArray(stats)) => {
                    usize::from(stats.min_opt().is_some()) + usize::from(stats.max_opt().is_some())
                }
                Some(Statistics::FixedLenByteArray(stats)) => {
                    usize::from(stats.min_opt().is_some()) + usize::from(stats.max_opt().is_some())
                }
                _ => 0,
            };
            count
                .checked_add(values)
                .context("Parquet statistic owner count overflow")
        })
}

struct StatisticBytes {
    original: parquet::data_type::ByteArray,
    _allocation: Arc<IndexAllocation>,
}

impl AsRef<[u8]> for StatisticBytes {
    fn as_ref(&self) -> &[u8] {
        self.original.as_ref()
    }
}

fn owned_binary_statistics<
    T: Clone + Into<parquet::data_type::ByteArray> + From<parquet::data_type::ByteArray>,
>(
    stats: &parquet::file::statistics::ValueStatistics<T>,
    deprecated: bool,
    allocation: &Arc<IndexAllocation>,
) -> parquet::file::statistics::ValueStatistics<T> {
    let wrap = |value: &T| {
        T::from(parquet::data_type::ByteArray::from(Bytes::from_owner(
            StatisticBytes {
                original: value.clone().into(),
                _allocation: Arc::clone(allocation),
            },
        )))
    };
    parquet::file::statistics::ValueStatistics::new(
        stats.min_opt().map(wrap),
        stats.max_opt().map(wrap),
        stats.distinct_count(),
        stats.null_count_opt(),
        deprecated,
    )
    .with_min_is_exact(stats.min_is_exact())
    .with_max_is_exact(stats.max_is_exact())
    .with_backwards_compatible_min_max(stats.is_min_max_backwards_compatible())
}

fn attach_statistic_owners(
    metadata: ParquetMetaData,
    allocation: &Arc<IndexAllocation>,
) -> Result<ParquetMetaData> {
    use parquet::file::statistics::Statistics;
    let mut metadata = metadata.into_builder();
    let original_groups = metadata.take_row_groups();
    let mut groups = Vec::with_capacity(original_groups.len());
    for group in original_groups {
        let mut group = group.into_builder();
        let original_columns = group.take_columns();
        let mut columns = Vec::with_capacity(original_columns.len());
        for column in original_columns {
            let replacement = match column.statistics() {
                Some(Statistics::ByteArray(stats)) => {
                    Some(Statistics::ByteArray(owned_binary_statistics(
                        stats,
                        column
                            .statistics()
                            .context("binary statistic disappeared")?
                            .is_min_max_deprecated(),
                        allocation,
                    )))
                }
                Some(Statistics::FixedLenByteArray(stats)) => {
                    Some(Statistics::FixedLenByteArray(owned_binary_statistics(
                        stats,
                        column
                            .statistics()
                            .context("binary statistic disappeared")?
                            .is_min_max_deprecated(),
                        allocation,
                    )))
                }
                _ => None,
            };
            columns.push(if let Some(statistics) = replacement {
                column.into_builder().set_statistics(statistics).build()?
            } else {
                column
            });
        }
        groups.push(group.set_column_metadata(columns).build()?);
    }
    Ok(metadata.set_row_groups(groups).build())
}

#[derive(Debug)]
pub struct AdmittedBytes {
    bytes: Bytes,
    _allocation: IndexAllocation,
}

pub async fn load_admitted_metadata<R: AsyncFileReader>(
    reader: &mut R,
    file_size: u64,
    pool: Arc<SharedCacheMemoryPool>,
    options: &ArrowReaderOptions,
) -> Result<Arc<ParquetMetaData>> {
    let tail_start = file_size
        .checked_sub(8)
        .context("Parquet file is shorter than its trailer")?;
    let trailer = reader.get_bytes(tail_start..file_size).await?;
    anyhow::ensure!(
        trailer.len() == 8 && matches!(&trailer[4..], b"PAR1" | b"PARE"),
        "invalid Parquet trailer"
    );
    let length = u64::from(u32::from_le_bytes(trailer[..4].try_into()?));
    let footer_start = tail_start
        .checked_sub(length)
        .context("Parquet footer exceeds file extent")?;
    anyhow::ensure!(footer_start >= 4, "Parquet footer overlaps file header");
    let raw = reader.get_bytes(footer_start..tail_start).await?;
    anyhow::ensure!(
        u64::try_from(raw.len())? == length,
        "Parquet footer range was truncated"
    );
    let mut allocation = IndexAllocation::new(Some(pool))?;
    let encrypted_footer = &trailer[4..] == b"PARE";
    let metadata = if encrypted_footer || options.file_decryption_properties().is_some() {
        let supplied_aad = options
            .file_decryption_properties()
            .and_then(|properties| properties.aad_prefix())
            .map_or(0, Vec::len)
            .checked_mul(2)
            .context("file decryptor AAD allocation overflow")?;
        allocation.charge(
            parquet::file::metadata::file_decryptor_allocation_width()
                .checked_add(supplied_aad)
                .context("file decryptor allocation overflow")?,
        )?;
        // AES authenticated output cannot exceed ciphertext. Both decrypted
        // footer and one decrypted column extent can overlap during parsing.
        let _crypto_scratch = allocation.temporary(
            raw.len()
                .checked_mul(2)
                .context("encrypted footer scratch overflow")?,
        )?;
        ParquetMetaDataReader::decode_metadata_with_encryption_preflight(
            &raw,
            encrypted_footer,
            options.file_decryption_properties(),
            Some(options.metadata_options()),
            &mut |part, bytes| {
                use parquet::file::metadata::MetadataDecodePart;
                let bytes = match part {
                    MetadataDecodePart::CryptoPrefix => {
                        crate::bloom_filter::parquet_file_crypto_allocation(bytes)
                            .map(|(_, bytes)| bytes)
                    }
                    MetadataDecodePart::Footer => {
                        if encrypted_footer {
                            crate::bloom_filter::parquet_footer_allocation_bytes(bytes)
                        } else {
                            crate::bloom_filter::parquet_signed_footer_allocation_bytes(bytes)
                        }
                    }
                    MetadataDecodePart::Column => {
                        crate::bloom_filter::parquet_decrypted_column_allocation_bytes(bytes)
                    }
                };
                bytes
                    .and_then(|bytes| allocation.charge(bytes))
                    .map_err(|error| parquet::errors::ParquetError::External(error.into()))
            },
        )?
    } else {
        allocation.charge(crate::bloom_filter::parquet_footer_allocation_bytes(&raw)?)?;
        ParquetMetaDataReader::decode_metadata_with_options(&raw, Some(options.metadata_options()))?
    };
    drop(raw);
    let metadata = load_admitted_page_indexes(reader, metadata, options, &mut allocation).await?;
    retain_metadata(metadata, allocation)
}

/// Clone only after reserving the full upstream representation. Shared schema
/// bytes are conservatively included; the clone can later escape independently.
pub async fn upgrade_admitted_metadata<R: AsyncFileReader>(
    reader: &mut R,
    footer: &ParquetMetaData,
    pool: Arc<SharedCacheMemoryPool>,
    options: &ArrowReaderOptions,
) -> Result<Arc<ParquetMetaData>> {
    let mut allocation = IndexAllocation::new(Some(pool))?;
    allocation.charge(footer.memory_size())?;
    let metadata = footer.clone();
    let metadata = load_admitted_page_indexes(reader, metadata, options, &mut allocation).await?;
    retain_metadata(metadata, allocation)
}

/// One charged contiguous range matches the pinned upstream metadata reader's
/// fetch policy. Every individual Thrift page index is inspected before decoding.
async fn load_admitted_page_indexes<R: AsyncFileReader>(
    reader: &mut R,
    metadata: ParquetMetaData,
    options: &ArrowReaderOptions,
    allocation: &mut IndexAllocation,
) -> Result<ParquetMetaData> {
    let columns = options.column_index_policy() != PageIndexPolicy::Skip;
    let offsets = options.offset_index_policy() != PageIndexPolicy::Skip;
    let _collection_scratch = admit_page_index_containers(&metadata, columns, offsets, allocation)?;
    let mut bounds: Option<std::ops::Range<u64>> = None;
    for group in metadata.row_groups() {
        for column in group.columns() {
            for offset in [false, true] {
                if (offset && !offsets) || (!offset && !columns) {
                    continue;
                }
                if let Some(range) = page_index_range(column, offset)? {
                    if let Some(bounds) = &mut bounds {
                        bounds.start = bounds.start.min(range.start);
                        bounds.end = bounds.end.max(range.end);
                    } else {
                        bounds = Some(range);
                    }
                }
            }
        }
    }
    let Some(bounds) = bounds else {
        // The upstream path enforces Required policy even when there are no
        // declared ranges. It must still report that error rather than skip it.
        let mut decoder = ParquetMetaDataReader::new_with_metadata(metadata)
            .with_arrow_reader_options(Some(options));
        decoder.load_page_index(reader).await?;
        return Ok(decoder.finish()?);
    };
    let raw = reader.get_bytes(bounds.clone()).await?;
    anyhow::ensure!(
        u64::try_from(raw.len())? == bounds.end - bounds.start,
        "Parquet page-index range was truncated"
    );
    // One context and plaintext index are live at a time. Admission precedes
    // key retrieval and authenticated output allocation in the upstream parser.
    let mut context_bytes = 0;
    for (group_index, group) in metadata.row_groups().iter().enumerate() {
        for (column_index, _) in group.columns().iter().enumerate() {
            context_bytes = context_bytes.max(
                parquet::encryption::decrypt::PageDecryptContext::allocation_bytes(
                    &metadata,
                    group_index,
                    column_index,
                )?,
            );
        }
    }
    let _crypto_scratch = if context_bytes == 0 {
        None
    } else {
        allocation.temporary(
            raw.len()
                .checked_add(context_bytes)
                .context("page-index crypto scratch overflow")?,
        )?
    };
    Ok(ParquetMetaDataReader::decode_page_indexes_with_preflight(
        metadata,
        &raw,
        bounds.start,
        options.column_index_policy(),
        options.offset_index_policy(),
        &mut |offset, physical_type, plaintext| {
            crate::bloom_filter::parquet_page_index_allocation_bytes(
                plaintext,
                offset,
                physical_type,
            )
            .and_then(|bytes| allocation.charge(bytes))
            .map_err(|error| parquet::errors::ParquetError::External(error.into()))
        },
    )?)
}

fn result_collection_capacity(length: usize) -> Result<usize> {
    if length == 0 {
        return Ok(0);
    }
    length
        .max(4)
        .checked_next_power_of_two()
        .context("Parquet page-index vector capacity overflow")
}

fn admit_page_index_containers(
    metadata: &ParquetMetaData,
    columns: bool,
    offsets: bool,
    allocation: &mut IndexAllocation,
) -> Result<Option<crate::cache_memory_pool::WorkerMemoryReservation>> {
    use parquet::file::page_index::column_index::ColumnIndexMetaData;
    use parquet::file::page_index::offset_index::OffsetIndexMetaData;
    let groups = metadata.num_row_groups();
    let mut scratch = 0usize;
    let mut row_scratch = 0usize;
    if columns {
        let capacity = result_collection_capacity(groups)?;
        allocation.charge(crate::index_memory::slots(
            capacity,
            std::mem::size_of::<Vec<ColumnIndexMetaData>>(),
        )?)?;
        scratch = crate::index_memory::slots(
            capacity / 2,
            std::mem::size_of::<Vec<ColumnIndexMetaData>>(),
        )?;
    }
    if offsets {
        allocation.charge(crate::index_memory::slots(
            groups,
            std::mem::size_of::<Vec<OffsetIndexMetaData>>(),
        )?)?;
    }
    for group in metadata.row_groups() {
        if columns {
            // Result collection loses its trusted exact-length hint. Include
            // Vec's minimum/geometric capacity and old storage during growth.
            let capacity = result_collection_capacity(group.num_columns())?;
            allocation.charge(crate::index_memory::slots(
                capacity,
                std::mem::size_of::<ColumnIndexMetaData>(),
            )?)?;
            row_scratch = row_scratch.max(crate::index_memory::slots(
                capacity / 2,
                std::mem::size_of::<ColumnIndexMetaData>(),
            )?);
        }
        if offsets {
            allocation.charge(crate::index_memory::slots(
                group.num_columns(),
                std::mem::size_of::<OffsetIndexMetaData>(),
            )?)?;
        }
    }
    allocation.temporary(
        scratch
            .checked_add(row_scratch)
            .context("Parquet index collection scratch overflow")?,
    )
}

fn page_index_range(
    column: &parquet::file::metadata::ColumnChunkMetaData,
    offset: bool,
) -> Result<Option<std::ops::Range<u64>>> {
    let (start, length) = if offset {
        (column.offset_index_offset(), column.offset_index_length())
    } else {
        (column.column_index_offset(), column.column_index_length())
    };
    match (start, length) {
        (None, None) => Ok(None),
        (Some(start), Some(length)) => {
            let start = u64::try_from(start).context("negative Parquet page index offset")?;
            let length = u64::try_from(length).context("negative Parquet page index length")?;
            Ok(Some(
                start
                    ..start
                        .checked_add(length)
                        .context("Parquet page index extent overflow")?,
            ))
        }
        _ => anyhow::bail!("Parquet page index offset/length are incomplete"),
    }
}

impl AsRef<[u8]> for AdmittedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl AdmittedBytes {
    pub const fn new(bytes: Bytes, allocation: IndexAllocation) -> Self {
        Self {
            bytes,
            _allocation: allocation,
        }
    }
    pub fn into_bytes(self) -> Bytes {
        Bytes::from_owner(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::file::metadata::FileMetaData;

    fn metadata() -> ParquetMetaData {
        let leaf = Arc::new(
            ParquetType::primitive_type_builder("id", parquet::basic::Type::INT64)
                .build()
                .expect("leaf schema"),
        );
        let root = Arc::new(
            ParquetType::group_type_builder("table")
                .with_fields(vec![leaf])
                .build()
                .expect("root schema"),
        );
        let schema = Arc::new(SchemaDescriptor::new(root));
        ParquetMetaData::new(
            FileMetaData::new(1, 0, None, None, schema, None),
            Vec::new(),
        )
    }

    #[test]
    fn metadata_sweep_reaches_expired_node_after_more_than_512_pinned_nodes() {
        fn node(metadata: Weak<ParquetMetaData>) -> Box<MetadataLeaseNode> {
            Box::new(MetadataLeaseNode {
                lease: MetadataLease {
                    metadata,
                    schema: Weak::new(),
                    columns: Vec::new(),
                    types: Vec::new(),
                    _allocation: Arc::new(IndexAllocation::default()),
                },
                next: None,
            })
        }
        let pinned = Arc::new(metadata());
        let registry = MetadataLeaseRegistry::default();
        {
            let mut sweep = registry.leases.lock().unwrap();
            sweep.pending.push(node(Weak::new()));
            for _ in 0..600 {
                sweep.pending.push(node(Arc::downgrade(&pinned)));
            }
        }
        assert!(
            registry.reclaim_one(),
            "pinned prefix must allow sweep progress"
        );
        assert!(registry.reclaim_one(), "expired tail must be reclaimed");
        let sweep = registry.leases.lock().unwrap();
        assert_eq!(sweep.active.len + sweep.pending.len, 600);
    }

    #[test]
    fn metadata_charge_survives_raw_reader_clones_and_detached_columns() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1024 * 1024));
        configure_metadata_reclamation(&pool);
        let metadata = metadata();
        let mut allocation = IndexAllocation::new(Some(Arc::clone(&pool))).expect("owner policy");
        allocation
            .charge(metadata.memory_size())
            .expect("predecode metadata grant");
        let metadata = retain_metadata(metadata, allocation).expect("metadata ownership");
        let reader = Arc::clone(&metadata);
        let column = reader.file_metadata().schema_descr().column(0);
        drop(metadata);
        reap_expired_metadata();
        assert!(
            pool.snapshot().total_bytes > 0,
            "raw query reader keeps its charge"
        );
        drop(reader);
        reap_expired_metadata();
        assert!(
            pool.snapshot().total_bytes > 0,
            "detached shared column keeps its charge"
        );
        let data_type = column.self_type_ptr();
        drop(column);
        reap_expired_metadata();
        assert!(
            pool.snapshot().total_bytes > 0,
            "shared leaf type keeps its charge"
        );
        drop(data_type);
        reap_expired_metadata();
        assert_eq!(
            pool.snapshot().total_bytes,
            0,
            "last shared owner releases metadata"
        );
    }

    #[test]
    fn range_charge_follows_bytes_slices_after_reader_cancellation() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1024));
        let mut allocation = IndexAllocation::new(Some(Arc::clone(&pool))).expect("range policy");
        allocation.charge(128).expect("preadmitted range");
        let bytes = AdmittedBytes {
            bytes: Bytes::from(vec![1; 128]),
            _allocation: allocation,
        }
        .into_bytes();
        let slice = bytes.slice(4..8);
        drop(bytes);
        assert_eq!(
            pool.snapshot().total_bytes,
            128,
            "a retained slice owns the full backing range"
        );
        drop(slice);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn detached_binary_statistics_and_slices_keep_worker_charge() {
        use parquet::data_type::{ByteArray, FixedLenByteArray};
        use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
        use parquet::file::statistics::{Statistics, ValueStatistics};
        for fixed in [false, true] {
            let pool = Arc::new(SharedCacheMemoryPool::new(1024 * 1024));
            configure_metadata_reclamation(&pool);
            let physical = if fixed {
                parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
            } else {
                parquet::basic::Type::BYTE_ARRAY
            };
            let leaf = Arc::new(
                ParquetType::primitive_type_builder("value", physical)
                    .with_length(4)
                    .build()
                    .expect("binary leaf"),
            );
            let root = Arc::new(
                ParquetType::group_type_builder("table")
                    .with_fields(vec![leaf])
                    .build()
                    .expect("binary schema"),
            );
            let schema = Arc::new(SchemaDescriptor::new(root));
            let statistics = if fixed {
                Statistics::FixedLenByteArray(
                    ValueStatistics::new(
                        Some(FixedLenByteArray::from(vec![1, 2, 3, 4])),
                        Some(FixedLenByteArray::from(vec![5, 6, 7, 8])),
                        Some(2),
                        Some(0),
                        false,
                    )
                    .with_min_is_exact(false),
                )
            } else {
                Statistics::ByteArray(
                    ValueStatistics::new(
                        Some(ByteArray::from(vec![1, 2, 3, 4])),
                        Some(ByteArray::from(vec![5, 6, 7, 8])),
                        Some(2),
                        Some(0),
                        false,
                    )
                    .with_min_is_exact(false),
                )
            };
            let column = ColumnChunkMetaData::builder(schema.column(0))
                .set_num_values(2)
                .set_statistics(statistics)
                .build()
                .expect("binary column metadata");
            let row_group = RowGroupMetaData::builder(Arc::clone(&schema))
                .set_num_rows(2)
                .set_column_metadata(vec![column])
                .build()
                .expect("binary row group");
            let metadata = ParquetMetaData::new(
                FileMetaData::new(1, 2, None, None, schema, None),
                vec![row_group],
            );
            let mut allocation =
                IndexAllocation::new(Some(Arc::clone(&pool))).expect("binary owner policy");
            allocation
                .charge(metadata.memory_size())
                .expect("binary predecode grant");
            let metadata = retain_metadata(metadata, allocation).expect("admitted binary metadata");
            let statistics = metadata
                .row_group(0)
                .column(0)
                .statistics()
                .expect("binary statistics")
                .clone();
            let detached = match &statistics {
                Statistics::ByteArray(stats) => {
                    assert!(!stats.min_is_exact());
                    stats.min_opt().expect("binary minimum").clone()
                }
                Statistics::FixedLenByteArray(stats) => {
                    assert!(!stats.min_is_exact());
                    ByteArray::from(stats.min_opt().expect("fixed minimum").clone())
                }
                _ => panic!("unexpected binary statistics type"),
            };
            let slice = detached.slice(1, 2);
            drop(detached);
            drop(statistics);
            drop(metadata);
            reap_expired_metadata();
            assert!(
                pool.snapshot().total_bytes > 0,
                "detached statistic slice must retain its worker grant"
            );
            assert_eq!(slice.data(), &[2, 3]);
            drop(slice);
            reap_expired_metadata();
            assert_eq!(
                pool.snapshot().total_bytes,
                0,
                "last escaped statistic owner releases charge"
            );
        }
    }
    async fn encrypted_metadata_fixture(
        plaintext_footer: bool,
    ) -> (
        Arc<dyn object_store::ObjectStore>,
        object_store::path::Path,
        u64,
        ArrowReaderOptions,
    ) {
        use datafusion::arrow::{
            array::Int64Array,
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        use object_store::{ObjectStore, ObjectStoreExt as _};
        use parquet::arrow::ArrowWriter;
        use parquet::encryption::{
            decrypt::FileDecryptionProperties, encrypt::FileEncryptionProperties,
        };
        use parquet::file::properties::WriterProperties;

        let footer_key = b"1234567890123450";
        let column_key = b"1234567890123451";
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))],
        )
        .unwrap();
        let encryption = FileEncryptionProperties::builder(footer_key.to_vec())
            .with_footer_key_metadata(b"footer".to_vec())
            .with_plaintext_footer(plaintext_footer)
            .with_column_key_and_metadata("id", column_key.to_vec(), b"column".to_vec())
            .build()
            .unwrap();
        let properties = WriterProperties::builder()
            .set_write_batch_size(1)
            .set_data_page_row_count_limit(1)
            .with_file_encryption_properties(encryption)
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("encrypted.parquet");
        store.put(&path, Bytes::from(bytes).into()).await.unwrap();
        let file_size = store.head(&path).await.unwrap().size;
        let properties = FileDecryptionProperties::builder(footer_key.to_vec())
            .with_column_key("id", column_key.to_vec())
            .build()
            .unwrap();
        let options = ArrowReaderOptions::new()
            .with_file_decryption_properties(properties)
            .with_page_index_policy(PageIndexPolicy::Required);
        (store, path, file_size, options)
    }
    #[tokio::test]
    async fn configured_encrypted_metadata_admits_footer_columns_indexes_and_releases() {
        use crate::parquet_object_reader::ObjectStoreParquetReader;
        use datafusion::execution::memory_pool::MemoryPool;
        use object_store::ObjectStoreExt as _;
        use parquet::encryption::decrypt::FileDecryptionProperties;
        let column_key = b"1234567890123451";
        for plaintext_footer in [false, true] {
            let (store, path, file_size, options) =
                encrypted_metadata_fixture(plaintext_footer).await;
            let pool = Arc::new(SharedCacheMemoryPool::with_policy(4 * 1024 * 1024, 0, 0).unwrap());
            configure_metadata_reclamation(&pool);
            let mut reader = ObjectStoreParquetReader::new(Arc::clone(&store), path.clone())
                .with_file_size(file_size)
                .with_memory(Some(pool.clone()));
            let metadata = reader.get_metadata(Some(&options)).await.unwrap();
            assert_eq!(metadata.file_metadata().num_rows(), 4);
            assert!(metadata.column_index().is_some());
            assert!(metadata.offset_index().is_some());
            assert!(pool.snapshot().metadata_bytes > 0);
            let schema_pin = metadata.file_metadata().schema_descr_ptr();
            drop(metadata);
            drop(reader);
            reap_expired_metadata();
            assert!(
                pool.reserved() > 0,
                "configured footer schema remains charged after reader drop"
            );
            drop(schema_pin);
            reap_expired_metadata();
            assert_eq!(pool.reserved(), 0);

            let mut retry_reader = ObjectStoreParquetReader::new(Arc::clone(&store), path.clone())
                .with_file_size(file_size)
                .with_memory(Some(pool.clone()));
            let blocker = pool
                .try_reserve(
                    crate::cache_memory_pool::WorkerMemoryKind::IngestionBuffers,
                    pool.available_bytes(),
                )
                .unwrap();
            assert!(retry_reader.get_metadata(Some(&options)).await.is_err());
            drop(blocker);
            reap_expired_metadata();
            assert_eq!(
                pool.reserved(),
                0,
                "denied encrypted load releases partial admission"
            );
            let wrong_key = FileDecryptionProperties::builder(b"1234567890123452".to_vec())
                .with_column_key("id", column_key.to_vec())
                .build()
                .unwrap();
            let wrong_options = options.clone().with_file_decryption_properties(wrong_key);
            assert!(
                retry_reader
                    .get_metadata(Some(&wrong_options))
                    .await
                    .is_err()
            );
            reap_expired_metadata();
            assert_eq!(
                pool.reserved(),
                0,
                "wrong key cannot reuse a prior plaintext footer"
            );
            let retried = retry_reader.get_metadata(Some(&options)).await.unwrap();
            assert_eq!(retried.file_metadata().num_rows(), 4);
            drop(retried);
            drop(retry_reader);
            reap_expired_metadata();
            assert_eq!(pool.reserved(), 0);

            if !plaintext_footer {
                let mut corrupt = store
                    .get(&path)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap()
                    .to_vec();
                let tail = corrupt.len() - 8;
                let footer_len = usize::try_from(u32::from_le_bytes(
                    corrupt[tail..tail + 4].try_into().unwrap(),
                ))
                .unwrap();
                let footer_start = tail - footer_len;
                let (crypto_prefix, _) = crate::bloom_filter::parquet_file_crypto_allocation(
                    &corrupt[footer_start..tail],
                )
                .unwrap();
                let length_start = footer_start + crypto_prefix;
                corrupt[length_start..length_start + 4].copy_from_slice(&u32::MAX.to_le_bytes());
                store.put(&path, Bytes::from(corrupt).into()).await.unwrap();
                let mut malformed = ObjectStoreParquetReader::new(Arc::clone(&store), path.clone())
                    .with_file_size(file_size)
                    .with_memory(Some(pool.clone()));
                assert!(malformed.get_metadata(Some(&options)).await.is_err());
                drop(malformed);
                reap_expired_metadata();
                assert_eq!(
                    pool.reserved(),
                    0,
                    "malformed encrypted extent releases admission without trusting its declared size"
                );
            }
        }
    }
    #[tokio::test]
    async fn managed_encrypted_indexes_preserve_key_retrieval_calls() {
        use crate::parquet_object_reader::ObjectStoreParquetReader;
        use parquet::encryption::decrypt::{FileDecryptionProperties, KeyRetriever};
        use std::sync::atomic::{AtomicUsize, Ordering};
        #[derive(Debug, Default)]
        struct CountKeys(AtomicUsize);
        impl KeyRetriever for CountKeys {
            fn retrieve_key(&self, metadata: &[u8]) -> parquet::errors::Result<Vec<u8>> {
                self.0.fetch_add(1, Ordering::Relaxed);
                match metadata {
                    b"footer" => Ok(b"1234567890123450".to_vec()),
                    b"column" => Ok(b"1234567890123451".to_vec()),
                    _ => Err(parquet::errors::ParquetError::General(
                        "unexpected key identifier".into(),
                    )),
                }
            }
        }
        for plaintext_footer in [false, true] {
            let (store, path, file_size, options) =
                encrypted_metadata_fixture(plaintext_footer).await;
            let mut counts = Vec::new();
            for managed in [false, true] {
                let retriever = Arc::new(CountKeys::default());
                let properties = FileDecryptionProperties::with_key_retriever(retriever.clone())
                    .build()
                    .unwrap();
                let options = options.clone().with_file_decryption_properties(properties);
                let pool = managed.then(|| {
                    Arc::new(SharedCacheMemoryPool::with_policy(4 * 1024 * 1024, 0, 0).unwrap())
                });
                let mut reader = ObjectStoreParquetReader::new(Arc::clone(&store), path.clone())
                    .with_file_size(file_size)
                    .with_memory(pool);
                let metadata = reader.get_metadata(Some(&options)).await.unwrap();
                assert_eq!(metadata.file_metadata().num_rows(), 4);
                assert!(metadata.column_index().is_some());
                assert!(metadata.offset_index().is_some());
                counts.push(retriever.0.load(Ordering::Relaxed));
                drop(metadata);
                drop(reader);
                reap_expired_metadata();
            }
            assert!(counts[0] > 0);
            assert_eq!(
                counts[0], counts[1],
                "admission must not call a configured key retriever twice for preflight and decode"
            );
        }
    }
}
