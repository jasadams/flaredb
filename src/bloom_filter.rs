use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result};
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use datafusion::parquet::bloom_filter::Sbbf;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use std::sync::Arc;

use crate::cache_memory_pool::SharedCacheMemoryPool;
use crate::index_cache::CacheableIndex;
use crate::index_memory::{IndexAllocation, LoadedIndex};
use crate::object_storage::{self, ObjectStorageConfig};
use crate::parquet_object_reader::ObjectStoreParquetReader;

// ---------------------------------------------------------------------------
// BloomFilterSet — cached bloom filter data for a single segment
// ---------------------------------------------------------------------------

/// Pre-loaded bloom filters for a single Parquet segment file.
///
/// Holds one `Sbbf` per (column, row-group) pair so that segment pruning can
/// be answered from memory without re-opening the Parquet file on every query.
/// Loaded lazily on first query and cached via [`IndexLruCache`].
///
/// Manual `Debug` implementation because `Sbbf` does not implement `Debug`.
pub struct BloomFilterSet {
    /// `column_name` → Vec of `Sbbf` (one per row group)
    columns: HashMap<String, Vec<Sbbf>>,
    byte_size: usize,
}

impl std::fmt::Debug for BloomFilterSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BloomFilterSet")
            .field("columns", &self.columns.keys().collect::<Vec<_>>())
            .field("byte_size", &self.byte_size)
            .finish()
    }
}

impl BloomFilterSet {
    /// Check if a value is definitely absent from ALL row groups for a column.
    ///
    /// Returns `true` only when every row group's bloom filter reports the
    /// value as absent. If the column has no bloom filters (not configured or
    /// not present in the file), returns `false` — the safe default that
    /// prevents incorrect pruning.
    #[must_use]
    pub fn is_absent(&self, column: &str, value: &[u8]) -> bool {
        let Some(sbbfs) = self.columns.get(column) else {
            return false;
        };

        if sbbfs.is_empty() {
            return false;
        }

        // Every row group must report "definitely not present" for the value.
        sbbfs.iter().all(|sbbf| !sbbf.check(value))
    }

    /// Check multiple conjunctive equality predicates against the cached bloom
    /// filters.
    ///
    /// **Precondition:** all predicates are AND-connected (i.e., a row must
    /// satisfy every predicate to match). This is the case for predicates
    /// extracted from `DataFusion`'s `AND`-connected filter tree.
    ///
    /// Returns `true` if ANY predicate's value is definitely absent from all
    /// row groups — meaning the segment can be pruned because at least one
    /// required equality condition can never be satisfied.
    #[must_use]
    pub fn should_prune(&self, predicates: &[(String, String)]) -> bool {
        predicates
            .iter()
            .any(|(col, val)| self.is_absent(col, val.as_bytes()))
    }

    /// Load bloom filters for an S3-backed segment by range-reading ONLY the
    /// bloom regions from object storage — never the whole Parquet file
    /// (FLA-128).
    ///
    /// Local segments load their bloom filters from the on-disk `data.parquet`
    /// via [`CacheableIndex::load_from_path`]. Split-storage segments have no
    /// local Parquet, so this fetches each `(row-group, column)` chunk's bloom
    /// bytes directly from object storage using the column chunk's
    /// `bloom_filter_offset`/`length` recorded in the footer.
    ///
    /// The already-cached footer `metadata` is reused (via
    /// [`ArrowReaderMetadata::try_new`]) so this never re-reads the footer. The
    /// underlying async reader issues bounded ranged `get`s for exactly the
    /// bloom header + bitset of each requested column chunk — the rest of the
    /// Parquet is never transferred.
    ///
    /// Mirrors the poisoned-column semantics of [`CacheableIndex::load_from_path`]:
    /// a column whose bloom filter is unreadable in ANY row group is dropped
    /// entirely, so `is_absent` can never claim "absent from all row groups"
    /// when some row group's filter was missing.
    pub async fn load_from_object_store(
        config: &ObjectStorageConfig,
        url: &str,
        metadata: Arc<ParquetMetaData>,
    ) -> Result<Self> {
        let requested = metadata
            .row_groups()
            .iter()
            .flat_map(parquet::file::metadata::RowGroupMetaData::columns)
            .map(|column| column.column_descr().name().to_owned())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        Self::load_columns_from_object_store(config, url, metadata, &requested).await
    }

    /// Load requested physical columns only, retaining conservative row-group
    /// coverage. The caller may request other columns independently later.
    pub(crate) async fn load_columns_from_object_store(
        config: &ObjectStorageConfig,
        url: &str,
        metadata: Arc<ParquetMetaData>,
        requested: &[String],
    ) -> Result<Self> {
        let store = object_storage::build_object_store(config)?;
        let key = object_storage::key_from_s3_url(url, &config.bucket)
            .with_context(|| format!("malformed S3 parquet_location URL: {url}"))?;
        Self::load_columns_from_store(
            store,
            object_store::path::Path::from(key),
            metadata,
            requested,
        )
        .await
    }

    /// Direct admitted range reads avoid the async builder's opaque Bloom
    /// allocations. Returned ownership follows pinned readers across eviction.
    pub(crate) async fn load_columns_admitted(
        config: &ObjectStorageConfig,
        url: &str,
        metadata: Arc<ParquetMetaData>,
        requested: &[String],
        pool: Option<Arc<SharedCacheMemoryPool>>,
    ) -> Result<LoadedIndex<Self>> {
        use object_store::ObjectStoreExt as _;

        let Some(pool) = pool else {
            return Ok(LoadedIndex::untracked(
                Self::load_columns_from_object_store(config, url, metadata, requested).await?,
            ));
        };
        let store = object_storage::build_object_store(config)?;
        let key = object_storage::key_from_s3_url(url, &config.bucket)
            .context("Bloom filter URL does not belong to the configured bucket")?;
        let path = object_store::path::Path::from(key);
        let file_len = store.head(&path).await?.size;
        let mut allocation = IndexAllocation::new(Some(pool))?;
        allocation.charge(crate::index_memory::hash_slots(
            requested.len(),
            std::mem::size_of::<(String, Vec<Sbbf>)>(),
        )?)?;
        let mut columns = HashMap::with_capacity(requested.len());
        let mut byte_size = 0usize;
        for name in requested {
            if columns.contains_key(name) {
                continue;
            }
            let count = Self::admit_remote_column(&metadata, name, &mut allocation)?;
            let mut filters = Vec::with_capacity(count);
            let mut complete = count != 0;
            for group in metadata.row_groups() {
                for column in group
                    .columns()
                    .iter()
                    .filter(|column| column.column_descr().name() == name)
                {
                    let Some(offset) = column.bloom_filter_offset() else {
                        complete = false;
                        continue;
                    };
                    let offset = u64::try_from(offset).context("negative remote Bloom offset")?;
                    let remaining = file_len
                        .checked_sub(offset)
                        .context("remote Bloom offset outside file")?;
                    let header_len = remaining.min(64);
                    let header_charge = allocation.temporary(usize::try_from(header_len)?)?;
                    let header = store.get_range(&path, offset..offset + header_len).await?;
                    let (length, prefix) = bloom_header(&header)?;
                    let total = length
                        .checked_add(prefix)
                        .context("remote Bloom extent overflow")?;
                    anyhow::ensure!(
                        u64::try_from(total)? <= remaining,
                        "truncated remote Bloom bitset"
                    );
                    if let Some(declared) = column.bloom_filter_length() {
                        anyhow::ensure!(
                            usize::try_from(declared)? == total,
                            "remote Bloom footer/header lengths disagree"
                        );
                    }
                    drop(header);
                    drop(header_charge);
                    let raw_charge = allocation.temporary(length)?;
                    allocation.charge(length)?;
                    let begin = offset
                        .checked_add(u64::try_from(prefix)?)
                        .context("remote Bloom offset overflow")?;
                    let end = begin
                        .checked_add(u64::try_from(length)?)
                        .context("remote Bloom length overflow")?;
                    let raw = store.get_range(&path, begin..end).await?;
                    anyhow::ensure!(raw.len() == length, "truncated remote Bloom range");
                    filters.push(Sbbf::new(&raw));
                    byte_size = byte_size
                        .checked_add(length)
                        .context("remote Bloom payload overflow")?;
                    drop(raw);
                    drop(raw_charge);
                }
            }
            if complete {
                columns.insert(name.clone(), filters);
            }
        }
        Ok(LoadedIndex::admitted(
            Self { columns, byte_size },
            allocation,
        ))
    }

    fn admit_remote_column(
        metadata: &ParquetMetaData,
        name: &str,
        allocation: &mut IndexAllocation,
    ) -> Result<usize> {
        let count = metadata
            .row_groups()
            .iter()
            .map(|group| {
                group
                    .columns()
                    .iter()
                    .filter(|column| column.column_descr().name() == name)
                    .count()
            })
            .sum::<usize>();
        allocation.charge(
            name.len()
                .checked_add(crate::index_memory::slots(
                    count,
                    std::mem::size_of::<Sbbf>(),
                )?)
                .context("remote Bloom representation overflow")?,
        )?;
        Ok(count)
    }

    async fn load_columns_from_store(
        store: Arc<dyn object_store::ObjectStore>,
        obj_path: object_store::path::Path,
        metadata: Arc<ParquetMetaData>,
        requested: &[String],
    ) -> Result<Self> {
        let requested = requested.iter().map(String::as_str).collect::<HashSet<_>>();
        // Reuse the cached footer so the builder issues NO footer read. The
        // reader only ever services the ranged bloom-region gets below.
        let reader = ObjectStoreParquetReader::new(store, obj_path);
        let arrow_meta = ArrowReaderMetadata::try_new(metadata, ArrowReaderOptions::new())
            .context("failed to wrap Parquet metadata for requested bloom columns")?;
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta);

        let num_row_groups = builder.metadata().num_row_groups();

        let mut columns: HashMap<String, Vec<Sbbf>> = HashMap::new();
        let mut byte_size: usize = 0;
        let mut poisoned_columns: HashSet<String> = HashSet::new();

        for rg_idx in 0..num_row_groups {
            // Column count is stable across row groups for an immutable file,
            // but re-read it per row group to stay correct against any future
            // schema-evolved file rather than assuming row group 0's count.
            let num_columns = builder.metadata().row_group(rg_idx).num_columns();
            for col_idx in 0..num_columns {
                let col_name = builder
                    .metadata()
                    .row_group(rg_idx)
                    .column(col_idx)
                    .column_descr()
                    .name()
                    .to_owned();

                if !requested.contains(col_name.as_str()) {
                    continue;
                }

                match builder
                    .get_row_group_column_bloom_filter(rg_idx, col_idx)
                    .await
                {
                    Ok(Some(sbbf)) => {
                        byte_size += sbbf.num_blocks() * 32;
                        columns.entry(col_name).or_default().push(sbbf);
                    }
                    Ok(None) => {
                        // Missing coverage in even one group cannot prove absence.
                        poisoned_columns.insert(col_name);
                    }
                    Err(e) => {
                        tracing::debug!(
                            "bloom filter: error reading remote filter for column '{col_name}' row group {rg_idx}: {e}"
                        );
                        poisoned_columns.insert(col_name);
                    }
                }
            }
        }

        for col in &poisoned_columns {
            if let Some(removed) = columns.remove(col) {
                for sbbf in &removed {
                    byte_size -= sbbf.num_blocks() * 32;
                }
            }
        }

        Ok(Self { columns, byte_size })
    }
}

// The managed decoder accepts a bounded subset of compact Thrift. This pass
// borrows the wire bytes and uses bounded stack state; it allocates no vectors,
// strings or metadata. Charges describe concrete decoded representations rather
// than a multiplier of the wire length. Unknown allocation-bearing extensions
// are rejected until their representation is accounted for.
#[derive(Clone, Copy)]
enum FooterShape {
    File,
    Schema,
    Group,
    Chunk,
    Column,
    Stats,
    KeyValue,
    Sorting,
    Encoding,
    SizeStats,
    Logical,
    LogicalFields,
    Unit,
    ColumnIndex,
    OffsetIndex,
    PageLocation,
    FileCrypto,
    EncryptionAlgorithm,
    AesAlgorithm,
    ColumnCrypto,
    ColumnKey,
}

impl FooterShape {
    const fn width(self) -> usize {
        use parquet::file::metadata::{
            ColumnChunkMetaData, FileMetaData, KeyValue, PageEncodingStats, RowGroupMetaData,
            SortingColumn,
        };
        match self {
            // Vendor exports actual private struct/enum widths, avoiding layout guesses.
            Self::FileCrypto => parquet::file::metadata::file_crypto_metadata_width(),
            Self::EncryptionAlgorithm => parquet::file::metadata::encryption_algorithm_width(),
            Self::AesAlgorithm => parquet::file::metadata::aes_algorithm_width(),
            Self::ColumnCrypto => {
                std::mem::size_of::<parquet::file::column_crypto_metadata::ColumnCryptoMetaData>()
            }
            Self::ColumnKey => std::mem::size_of::<
                parquet::file::column_crypto_metadata::EncryptionWithColumnKey,
            >(),
            Self::File => {
                std::mem::size_of::<FileMetaData>() + std::mem::size_of::<ParquetMetaData>()
            }
            // SchemaElement is private upstream. These are its nine optional
            // scalar fields, borrowed name and optional logical annotation,
            // plus the final Arc<Type> allocation (including strong/weak counts).
            Self::Schema => {
                9 * std::mem::size_of::<Option<i32>>()
                    + std::mem::size_of::<&str>()
                    + std::mem::size_of::<Option<parquet::basic::LogicalType>>()
                    + std::mem::size_of::<parquet::schema::types::Type>()
                    + 2 * std::mem::size_of::<usize>()
            }
            Self::Group => std::mem::size_of::<RowGroupMetaData>(),
            Self::Chunk | Self::Column => std::mem::size_of::<ColumnChunkMetaData>(),
            Self::Stats => {
                4 * std::mem::size_of::<Option<&[u8]>>()
                    + 2 * std::mem::size_of::<Option<i64>>()
                    + 2 * std::mem::size_of::<Option<bool>>()
                    + std::mem::size_of::<parquet::file::statistics::Statistics>()
            }
            Self::KeyValue => std::mem::size_of::<KeyValue>(),
            Self::Sorting => std::mem::size_of::<SortingColumn>(),
            Self::Encoding => std::mem::size_of::<PageEncodingStats>(),
            Self::SizeStats => {
                std::mem::size_of::<Option<i64>>() + 2 * std::mem::size_of::<Option<Vec<i64>>>()
            }
            Self::Logical | Self::LogicalFields => {
                std::mem::size_of::<parquet::basic::LogicalType>()
            }
            Self::Unit => std::mem::size_of::<parquet::basic::ColumnOrder>(),
            Self::ColumnIndex => {
                std::mem::size_of::<parquet::file::page_index::column_index::ColumnIndexMetaData>()
                    + 5 * std::mem::size_of::<Vec<i64>>()
                    + 2 * std::mem::size_of::<Vec<&[u8]>>()
            }
            Self::OffsetIndex => {
                std::mem::size_of::<parquet::file::page_index::offset_index::OffsetIndexMetaData>()
            }
            Self::PageLocation => {
                std::mem::size_of::<parquet::file::page_index::offset_index::PageLocation>()
            }
        }
    }

    fn field(self, id: i16) -> Result<FooterField> {
        use FooterField::{Binary, Bool, Byte, Integer, List, LogicalValue, Struct};
        use FooterShape::{
            Chunk, Column, Encoding, Group, KeyValue, Logical, LogicalFields, Schema, SizeStats,
            Sorting, Stats, Unit,
        };
        let field = match (self, id) {
            (Self::File, 8) | (Self::FileCrypto, 1) => Struct(Self::EncryptionAlgorithm),
            (Self::EncryptionAlgorithm, 1 | 2) => Struct(Self::AesAlgorithm),
            (Chunk, 8) => Struct(Self::ColumnCrypto),
            (Self::ColumnCrypto, 2) => Struct(Self::ColumnKey),
            (Self::ColumnIndex, 1) => List(1, None),
            (Self::ColumnKey, 1) | (Self::ColumnIndex, 2 | 3) | (Column, 3) => List(8, None),
            (Self::ColumnIndex, 5..=7) | (Self::OffsetIndex, 2) | (SizeStats, 2 | 3) => {
                List(6, None)
            }
            (Self::OffsetIndex, 1) => List(12, Some(Self::PageLocation)),
            (Self::ColumnIndex, 4)
            | (Self::PageLocation | Encoding, 1..=3)
            | (Self::File, 1 | 3)
            | (Schema, 1..=3 | 5..=9)
            | (Group, 2 | 3 | 5..=7)
            | (Chunk, 2 | 4..=7)
            | (Column, 1 | 4..=7 | 9..=11 | 14 | 15)
            | (Stats, 3 | 4)
            | (Sorting | SizeStats, 1) => Integer,
            (LogicalFields, 1 | 2) => LogicalValue,
            (Self::File, 2) => List(12, Some(Schema)),
            (Self::File, 4) => List(12, Some(Group)),
            (Self::File, 5) | (Column, 8) => List(12, Some(KeyValue)),
            (Self::File, 7) => List(12, Some(Unit)),
            (Self::File, 6 | 9)
            | (Self::FileCrypto | Self::ColumnKey, 2)
            | (Self::AesAlgorithm | KeyValue, 1 | 2)
            | (Schema, 4)
            | (Chunk, 1 | 9)
            | (Stats, 1 | 2 | 5 | 6) => Binary,
            (Schema, 10) => Struct(Logical),
            (Group, 1) => List(12, Some(Chunk)),
            (Group, 4) => List(12, Some(Sorting)),
            (Chunk, 3) => Struct(Column),
            (Column, 2) => List(5, None),
            (Column, 12) => Struct(Stats),
            (Column, 13) => List(12, Some(Encoding)),
            (Column, 16) => Struct(SizeStats),
            (Self::AesAlgorithm, 3) | (Stats, 7 | 8) | (Sorting, 2 | 3) => Bool,
            // Standard logical unions: all payloads are scalar/empty structs.
            (Logical, 1..=17) | (Unit, 1..=3) => Struct(LogicalFields),
            (Self::ColumnCrypto, 1) | (LogicalFields, 3) => Struct(Unit),
            (LogicalFields, 4) => Byte,
            _ => anyhow::bail!("managed Parquet footer has unsupported field {id}"),
        };
        Ok(field)
    }
}

#[derive(Clone, Copy)]
enum FooterField {
    Integer,
    Bool,
    Byte,
    Binary,
    LogicalValue,
    Struct(FooterShape),
    List(u8, Option<FooterShape>),
}

struct FooterCursor<'a> {
    bytes: &'a [u8],
    position: usize,
    allocation: usize,
    children: [usize; 64],
    names: [usize; 64],
    schema_depth: usize,
    leaves: usize,
    path_bytes: usize,
    path_parts: usize,
    index_values: usize,
    schema_remaining: usize,
    schema_children: usize,
    encryption_algorithm: bool,
}

impl FooterCursor<'_> {
    fn add(&mut self, bytes: usize) -> Result<()> {
        self.allocation = self
            .allocation
            .checked_add(bytes)
            .context("footer allocation overflow")?;
        Ok(())
    }

    fn byte(&mut self) -> Result<u8> {
        let byte = *self
            .bytes
            .get(self.position)
            .context("truncated compact-Thrift footer")?;
        self.position += 1;
        Ok(byte)
    }

    fn varint(&mut self) -> Result<u64> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let byte = self.byte()?;
            anyhow::ensure!(shift != 63 || byte <= 1, "compact-Thrift integer overflow");
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                return Ok(value);
            }
        }
        anyhow::bail!("compact-Thrift integer overflow")
    }

    fn integer(&mut self) -> Result<i64> {
        let value = self.varint()?;
        Ok(i64::from_le_bytes((value >> 1).to_le_bytes()) ^ -i64::from(value & 1 != 0))
    }

    fn binary(&mut self) -> Result<usize> {
        let len = usize::try_from(self.varint()?).context("footer string length overflow")?;
        self.position = self
            .position
            .checked_add(len)
            .context("footer string offset overflow")?;
        anyhow::ensure!(self.position <= self.bytes.len(), "truncated footer string");
        // Borrowed wire strings may become owned schema names, statistics or
        // key/value strings. Fund two live copies during conversion.
        self.add(crate::index_memory::slots(
            2,
            len + std::mem::size_of::<String>(),
        )?)?;
        Ok(len)
    }

    fn schema_element(&mut self, name: usize, children: usize, primitive: bool) -> Result<()> {
        anyhow::ensure!(
            children <= self.schema_remaining,
            "schema child count exceeds remaining schema elements"
        );
        anyhow::ensure!(
            !primitive || children == 0,
            "primitive schema element has children"
        );
        self.schema_children = self
            .schema_children
            .checked_add(children)
            .context("schema child count overflow")?;
        self.add(crate::index_memory::slots(
            children,
            std::mem::size_of::<Arc<parquet::schema::types::Type>>(),
        )?)?;
        while self.schema_depth > 0 && self.children[self.schema_depth - 1] == 0 {
            self.schema_depth -= 1;
        }
        if self.schema_depth > 0 {
            self.children[self.schema_depth - 1] -= 1;
        }
        if primitive {
            self.leaves += 1;
            self.path_parts = self
                .path_parts
                .checked_add(self.schema_depth)
                .context("schema path count overflow")?;
            let ancestors = self.names[1..self.schema_depth.max(1)]
                .iter()
                .try_fold(0usize, |sum, n| {
                    sum.checked_add(*n).context("schema path overflow")
                })?;
            self.path_bytes = self
                .path_bytes
                .checked_add(ancestors)
                .and_then(|n| n.checked_add(name))
                .context("schema path overflow")?;
        } else {
            anyhow::ensure!(
                self.schema_depth < self.children.len(),
                "managed Parquet schema exceeds 64 levels"
            );
            self.children[self.schema_depth] = children;
            self.names[self.schema_depth] = name;
            self.schema_depth += 1;
        }
        Ok(())
    }

    fn structure(&mut self, shape: FooterShape, depth: usize) -> Result<()> {
        anyhow::ensure!(
            depth < 64,
            "managed compact-Thrift footer exceeds 64 levels"
        );
        self.add(shape.width())?;
        let mut last = 0i16;
        let mut seen = 0u64;
        let mut name = 0;
        let mut children = 0;
        let mut primitive = false;
        loop {
            let header = self.byte()?;
            let kind = header & 15;
            if kind == 0 {
                break;
            }
            let id = if header >> 4 == 0 {
                i16::try_from(self.integer()?)?
            } else {
                last.checked_add(i16::from(header >> 4))
                    .context("footer field overflow")?
            };
            anyhow::ensure!((1..64).contains(&id), "unsupported footer field identifier");
            let bit = 1u64 << id;
            anyhow::ensure!(seen & bit == 0, "duplicate compact-Thrift footer field");
            seen |= bit;
            let value = self.value(shape.field(id)?, kind, depth)?;
            if matches!(shape, FooterShape::File) && id == 8 {
                self.encryption_algorithm = true;
            }
            if matches!(shape, FooterShape::ColumnIndex) && (id == 2 || id == 3) {
                self.index_values = self
                    .index_values
                    .checked_add(value)
                    .context("column-index count overflow")?;
            }
            if matches!(shape, FooterShape::Schema) {
                match id {
                    1 => primitive = true,
                    4 => name = value,
                    5 => children = value,
                    _ => {}
                }
            }
            last = id;
        }
        if matches!(shape, FooterShape::Schema) {
            self.schema_element(name, children, primitive)?;
        }
        Ok(())
    }

    fn value(&mut self, field: FooterField, kind: u8, depth: usize) -> Result<usize> {
        match field {
            FooterField::Integer => {
                anyhow::ensure!((4..=6).contains(&kind), "invalid footer integer type");
                let value = self.integer()?;
                Ok(usize::try_from(value).unwrap_or(0))
            }
            FooterField::Bool => {
                anyhow::ensure!(kind == 1 || kind == 2, "invalid footer boolean");
                Ok(0)
            }
            FooterField::Byte => {
                anyhow::ensure!(kind == 3, "invalid footer byte");
                self.byte()?;
                Ok(0)
            }
            FooterField::Binary => {
                anyhow::ensure!(kind == 8, "invalid footer string type");
                self.binary()
            }
            FooterField::Struct(shape) => {
                anyhow::ensure!(kind == 12, "invalid footer struct type");
                self.structure(shape, depth + 1)?;
                Ok(0)
            }
            FooterField::LogicalValue => match kind {
                1 | 2 => Ok(0),
                3 => {
                    self.byte()?;
                    Ok(0)
                }
                4..=6 => {
                    self.integer()?;
                    Ok(0)
                }
                8 => self.binary(),
                12 => {
                    self.structure(FooterShape::Unit, depth + 1)?;
                    Ok(0)
                }
                _ => anyhow::bail!("unsupported logical annotation shape"),
            },
            FooterField::List(element, shape) => self.list(kind, element, shape, depth),
        }
    }

    fn list(
        &mut self,
        kind: u8,
        element: u8,
        shape: Option<FooterShape>,
        depth: usize,
    ) -> Result<usize> {
        anyhow::ensure!(kind == 9, "unsupported footer collection type");
        let header = self.byte()?;
        // Compact Thrift permits a zero header for an empty list; upstream
        // accepts it without interpreting an element type. Boolean lists use
        // either 1 or 2 across writers; all other element types must match.
        anyhow::ensure!(
            header == 0 || header & 15 == element || (element == 1 && header & 15 == 2),
            "invalid footer list element type: expected {element}, got {} at {}",
            header & 15,
            self.position,
        );
        let count = if header >> 4 == 15 {
            usize::try_from(self.varint()?)?
        } else {
            usize::from(header >> 4)
        };
        anyhow::ensure!(
            count <= self.bytes.len() - self.position,
            "footer list exceeds remaining wire bytes"
        );
        let width = shape.map_or(
            if element == 8 {
                std::mem::size_of::<String>()
            } else {
                8
            },
            FooterShape::width,
        );
        // Fund vector capacity and its old/new growth peak separately from
        // the inline element/conversion representations charged by structure.
        self.add(crate::index_memory::slots(
            count,
            width.checked_mul(2).context("footer vector overflow")?,
        )?)?;
        if matches!(shape, Some(FooterShape::Schema)) {
            self.schema_remaining = count;
        }
        for _ in 0..count {
            if matches!(shape, Some(FooterShape::Schema)) {
                self.schema_remaining -= 1;
            }
            match shape {
                Some(shape) => self.structure(shape, depth + 1)?,
                None if element == 1 => {
                    anyhow::ensure!(
                        matches!(self.byte()?, 0..=2),
                        "invalid page-index null boolean"
                    );
                }
                None if element == 8 => {
                    self.binary()?;
                }
                None => {
                    self.integer()?;
                }
            }
        }
        if matches!(shape, Some(FooterShape::Schema)) {
            anyhow::ensure!(
                self.schema_children == count.saturating_sub(1),
                "inconsistent flattened schema child counts"
            );
        }
        Ok(count)
    }
}

/// Admission bound for the pinned Parquet 59 footer decoder. Unknown
/// extensions fail conservatively; callers must hold the resulting charge from
/// before decoding until the metadata and decoder scratch have been dropped.
/// The wire buffer itself needs its own exact-length admission.
pub(crate) fn parquet_footer_allocation_bytes(bytes: &[u8]) -> Result<usize> {
    footer_allocation_bytes(bytes, false)
}

/// Signed plaintext footers append one nonce and one GCM tag after `FileMetaData`.
pub(crate) fn parquet_signed_footer_allocation_bytes(bytes: &[u8]) -> Result<usize> {
    footer_allocation_bytes(bytes, true)
}

fn footer_allocation_bytes(bytes: &[u8], signed: bool) -> Result<usize> {
    let mut cursor = FooterCursor {
        bytes,
        position: 0,
        allocation: 0,
        children: [0; 64],
        names: [0; 64],
        schema_depth: 0,
        leaves: 0,
        path_bytes: 0,
        path_parts: 0,
        index_values: 0,
        schema_remaining: 0,
        schema_children: 0,
        encryption_algorithm: false,
    };
    cursor.structure(FooterShape::File, 0)?;
    anyhow::ensure!(
        cursor.position == bytes.len()
            || (signed && cursor.encryption_algorithm && bytes.len() - cursor.position == 28),
        "trailing compact-Thrift footer bytes"
    );
    let descriptor = std::mem::size_of::<parquet::schema::types::ColumnDescriptor>()
        + 4 * std::mem::size_of::<usize>();
    cursor.add(crate::index_memory::slots(cursor.leaves, descriptor)?)?;
    cursor.add(crate::index_memory::slots(
        cursor.path_parts,
        2 * std::mem::size_of::<String>(),
    )?)?;
    cursor.add(
        cursor
            .path_bytes
            .checked_mul(2)
            .context("schema path overflow")?,
    )?;
    // Schema conversion's temporary DFS path has initial capacity sixteen,
    // growing geometrically up to the admitted maximum depth.
    cursor.add(128 * std::mem::size_of::<String>())?;
    cursor.add(
        std::mem::size_of::<parquet::schema::types::SchemaDescriptor>()
            + 2 * std::mem::size_of::<usize>(),
    )?;
    Ok(cursor.allocation)
}

/// Allocation-free admission for the pinned Parquet page-index decoder.
/// The exact wire buffer is charged separately. Unknown fields/types reject
/// before the upstream decoder allocates page vectors or value arrays.
pub(crate) fn parquet_page_index_allocation_bytes(
    bytes: &[u8],
    offset: bool,
    physical_type: parquet::basic::Type,
) -> Result<usize> {
    let mut cursor = FooterCursor {
        bytes,
        position: 0,
        allocation: 0,
        children: [0; 64],
        names: [0; 64],
        schema_depth: 0,
        leaves: 0,
        path_bytes: 0,
        path_parts: 0,
        index_values: 0,
        schema_remaining: 0,
        schema_children: 0,
        encryption_algorithm: false,
    };
    cursor.structure(
        if offset {
            FooterShape::OffsetIndex
        } else {
            FooterShape::ColumnIndex
        },
        0,
    )?;
    anyhow::ensure!(
        cursor.position == bytes.len(),
        "trailing page-index compact-Thrift bytes"
    );
    let width = match physical_type {
        parquet::basic::Type::BOOLEAN => std::mem::size_of::<bool>(),
        parquet::basic::Type::INT32 | parquet::basic::Type::FLOAT => 4,
        parquet::basic::Type::INT64 | parquet::basic::Type::DOUBLE => 8,
        parquet::basic::Type::INT96 => std::mem::size_of::<parquet::data_type::Int96>(),
        // Byte-array values become packed min/max buffers plus offset vectors;
        // binary() already admits the byte buffers and borrowed wire values.
        parquet::basic::Type::BYTE_ARRAY | parquet::basic::Type::FIXED_LEN_BYTE_ARRAY => {
            std::mem::size_of::<usize>()
        }
    };
    cursor.add(crate::index_memory::slots(cursor.index_values, width)?)?;
    Ok(cursor.allocation)
}

fn admitted_footer(
    path: &Path,
    allocation: &IndexAllocation,
) -> Result<(
    ParquetMetaData,
    Option<crate::cache_memory_pool::WorkerMemoryReservation>,
)> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path)?;
    let file_len = file.metadata()?.len();
    anyhow::ensure!(file_len >= 12, "truncated Parquet file");
    file.seek(SeekFrom::End(-8))?;
    let mut trailer = [0u8; 8];
    file.read_exact(&mut trailer)?;
    anyhow::ensure!(
        &trailer[4..] == b"PAR1",
        "managed Bloom decoder requires an unencrypted Parquet footer"
    );
    let length = usize::try_from(u32::from_le_bytes(trailer[..4].try_into()?))?;
    let start = file_len
        .checked_sub(8)
        .and_then(|n| n.checked_sub(length as u64))
        .context("invalid Parquet footer length")?;
    anyhow::ensure!(start >= 4, "Parquet footer overlaps file header");
    let raw_charge = allocation.temporary(length)?;
    let mut raw = vec![0u8; length];
    file.seek(SeekFrom::Start(start))?;
    file.read_exact(&mut raw)?;
    let decoded_charge = allocation.temporary(parquet_footer_allocation_bytes(&raw)?)?;
    let metadata = parquet::file::metadata::ParquetMetaDataReader::decode_metadata(&raw)?;
    drop(raw);
    drop(raw_charge);
    Ok((metadata, decoded_charge))
}

fn bloom_header(bytes: &[u8]) -> Result<(usize, usize)> {
    let mut cursor = FooterCursor {
        bytes,
        position: 0,
        allocation: 0,
        children: [0; 64],
        names: [0; 64],
        schema_depth: 0,
        leaves: 0,
        path_bytes: 0,
        path_parts: 0,
        index_values: 0,
        schema_remaining: 0,
        schema_children: 0,
        encryption_algorithm: false,
    };
    let mut last = 0i16;
    let mut seen = 0u8;
    let mut length = 0usize;
    loop {
        let header = cursor.byte()?;
        if header == 0 {
            break;
        }
        let id = if header >> 4 == 0 {
            i16::try_from(cursor.integer()?)?
        } else {
            last.checked_add(i16::from(header >> 4))
                .context("Bloom header field overflow")?
        };
        anyhow::ensure!((1..=4).contains(&id), "unsupported Bloom header field");
        let bit = 1u8 << (id - 1);
        anyhow::ensure!(seen & bit == 0, "duplicate Bloom header field");
        seen |= bit;
        if id == 1 {
            anyhow::ensure!(header & 15 == 5, "invalid Bloom length type");
            length = usize::try_from(cursor.integer()?).context("invalid Bloom bitset length")?;
        } else {
            anyhow::ensure!(header & 15 == 12, "invalid Bloom algorithm union");
            anyhow::ensure!(
                cursor.byte()? == 0x1c && cursor.byte()? == 0 && cursor.byte()? == 0,
                "unsupported Bloom algorithm/hash/compression"
            );
        }
        last = id;
    }
    anyhow::ensure!(
        seen == 15 && (32..=128 * 1024 * 1024).contains(&length) && length.is_multiple_of(32),
        "invalid Bloom bitset extent"
    );
    Ok((length, cursor.position))
}

fn read_bloom_admitted(
    file: &mut std::fs::File,
    column: &parquet::file::metadata::ColumnChunkMetaData,
    allocation: &mut IndexAllocation,
) -> Result<Option<Sbbf>> {
    use std::io::{Read, Seek, SeekFrom};
    let Some(offset) = column.bloom_filter_offset() else {
        return Ok(None);
    };
    let offset = u64::try_from(offset).context("negative Bloom offset")?;
    let remaining = file
        .metadata()?
        .len()
        .checked_sub(offset)
        .context("Bloom offset outside file")?;
    let mut header = [0u8; 64];
    let available = usize::try_from(remaining.min(header.len() as u64))?;
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(&mut header[..available])?;
    let (length, header_len) = bloom_header(&header[..available])?;
    let total = length
        .checked_add(header_len)
        .context("Bloom extent overflow")?;
    anyhow::ensure!(total as u64 <= remaining, "truncated Bloom bitset");
    if let Some(declared) = column.bloom_filter_length() {
        anyhow::ensure!(
            usize::try_from(declared)? == total,
            "Bloom footer/header lengths disagree"
        );
    }
    let raw_charge = allocation.temporary(length)?;
    // Admission failures propagate: treating budget exhaustion as missing Bloom
    // coverage would mask the worker's capacity signal.
    allocation.charge(length)?;
    let mut raw = vec![0u8; length];
    file.seek(SeekFrom::Start(offset + header_len as u64))?;
    file.read_exact(&mut raw)?;
    let bloom = Sbbf::new(&raw);
    drop(raw);
    drop(raw_charge);
    Ok(Some(bloom))
}

fn load_local_bloom_admitted(
    path: &Path,
    mut allocation: IndexAllocation,
) -> Result<LoadedIndex<BloomFilterSet>> {
    let (metadata, footer_charge) = admitted_footer(path, &allocation)?;
    let descriptors = metadata.file_metadata().schema_descr().columns();
    let entry_width = std::mem::size_of::<(String, Vec<Sbbf>)>();
    allocation.charge(crate::index_memory::hash_slots(
        descriptors.len(),
        entry_width,
    )?)?;
    let mut columns = HashMap::with_capacity(descriptors.len());
    let mut file = std::fs::File::open(path)?;
    let mut byte_size = 0usize;
    for descriptor in descriptors {
        let name = descriptor.name();
        // Duplicate nested leaf names retain the raw loader's conservative
        // semantics. One combined vector is safe only if every group is read.
        if columns.contains_key(name) {
            continue;
        }
        let copies = metadata
            .row_groups()
            .iter()
            .try_fold(0usize, |count, group| {
                count
                    .checked_add(
                        group
                            .columns()
                            .iter()
                            .filter(|column| column.column_descr().name() == name)
                            .count(),
                    )
                    .context("Bloom vector capacity overflow")
            })?;
        allocation.charge(
            name.len()
                .checked_add(crate::index_memory::slots(
                    copies,
                    std::mem::size_of::<Sbbf>(),
                )?)
                .context("Bloom column size overflow")?,
        )?;
        let mut filters = Vec::with_capacity(copies);
        let mut complete = true;
        for group in metadata.row_groups() {
            for column in group
                .columns()
                .iter()
                .filter(|column| column.column_descr().name() == name)
            {
                match read_bloom_admitted(&mut file, column, &mut allocation)? {
                    Some(filter) => filters.push(filter),
                    None => complete = false,
                }
            }
        }
        if complete {
            for filter in &filters {
                byte_size = byte_size
                    .checked_add(filter.num_blocks() * 32)
                    .context("Bloom payload size overflow")?;
            }
            columns.insert(name.to_owned(), filters);
        }
    }
    drop(metadata);
    drop(footer_charge);
    Ok(LoadedIndex::admitted(
        BloomFilterSet { columns, byte_size },
        allocation,
    ))
}

impl CacheableIndex for BloomFilterSet {
    fn load_from_path(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path).with_context(|| {
            format!(
                "failed to open Parquet file for bloom filters: {}",
                path.display()
            )
        })?;

        let reader = SerializedFileReader::new(file).with_context(|| {
            format!(
                "failed to read Parquet metadata for bloom filters: {}",
                path.display()
            )
        })?;

        let metadata = reader.metadata();
        let num_row_groups = metadata.num_row_groups();

        let bloom_file = std::fs::File::open(path).with_context(|| {
            format!(
                "failed to open Parquet file for bloom reads: {}",
                path.display()
            )
        })?;

        let mut columns: HashMap<String, Vec<Sbbf>> = HashMap::new();
        let mut byte_size: usize = 0;
        // Track columns with read errors — these must be excluded entirely
        // to prevent `is_absent` from claiming "absent from all row groups"
        // when some row groups were simply unreadable.
        let mut poisoned_columns: HashSet<String> = HashSet::new();

        for rg_idx in 0..num_row_groups {
            let rg_meta = metadata.row_group(rg_idx);

            for col_idx in 0..rg_meta.num_columns() {
                let col_meta = rg_meta.column(col_idx);
                let col_name = col_meta.column_descr().name().to_owned();

                match Sbbf::read_from_column_chunk(col_meta, &bloom_file) {
                    Ok(Some(sbbf)) => {
                        byte_size += sbbf.num_blocks() * 32;
                        columns.entry(col_name).or_default().push(sbbf);
                    }
                    Ok(None) => {
                        poisoned_columns.insert(col_name);
                    }
                    Err(e) => {
                        tracing::debug!(
                            "bloom filter: error reading filter for column '{}' in {} row group {rg_idx}: {e}",
                            col_name,
                            path.display()
                        );
                        poisoned_columns.insert(col_name);
                    }
                }
            }
        }

        // Remove columns with incomplete coverage. If any row group's
        // bloom filter was unreadable, we cannot safely claim a value is
        // absent for that column — the missing row group might contain it.
        for col in &poisoned_columns {
            if let Some(removed) = columns.remove(col) {
                for sbbf in &removed {
                    byte_size -= sbbf.num_blocks() * 32;
                }
            }
        }

        Ok(Self { columns, byte_size })
    }

    fn load_admitted(
        path: &Path,
        pool: Option<Arc<SharedCacheMemoryPool>>,
    ) -> Result<LoadedIndex<Self>> {
        if pool.is_none() {
            return Ok(LoadedIndex::untracked(Self::load_from_path(path)?));
        }
        load_local_bloom_admitted(path, IndexAllocation::new(pool)?)
    }

    fn estimated_byte_size(&self) -> usize {
        self.byte_size
    }

    fn cache_name() -> &'static str {
        "bloom-filter"
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::*;
    use crate::catalog::BloomFilterColumnConfig;
    use crate::index_cache::{BloomFilterCache, CacheableIndex};
    use crate::segment::write_segment;

    #[tokio::test]
    async fn managed_bloom_charge_follows_reader_and_rejects_tight_footer_budget() {
        let (_tmp, path) = setup_segment_with_bloom().await;
        let pool = Arc::new(SharedCacheMemoryPool::new(16 * 1024 * 1024));
        let loaded = Arc::new(BloomFilterSet::load_admitted(&path, Some(pool.clone())).unwrap());
        assert!(loaded.reserved_bytes() >= loaded.estimated_byte_size());
        assert!(loaded.reserved_bytes() > 0);
        let pinned = loaded.clone();
        drop(loaded);
        assert!(pool.snapshot().metadata_bytes > 0);
        drop(pinned);
        assert_eq!(pool.snapshot().metadata_bytes, 0);
        let tight = Arc::new(SharedCacheMemoryPool::new(1));
        assert!(BloomFilterSet::load_admitted(&path, Some(tight.clone())).is_err());
        assert_eq!(tight.snapshot().metadata_bytes, 0);
    }

    #[test]
    fn page_index_accepts_upstream_boolean_wire_encodings() {
        for list_type in [1, 2] {
            for boolean in [0, 1, 2] {
                let column = [
                    0x19,
                    0x10 | list_type,
                    boolean,
                    0x19,
                    0x18,
                    4,
                    0,
                    0,
                    0,
                    0,
                    0x19,
                    0x18,
                    4,
                    1,
                    0,
                    0,
                    0,
                    0x15,
                    0,
                    0,
                ];
                assert!(
                    parquet_page_index_allocation_bytes(
                        &column,
                        false,
                        parquet::basic::Type::INT32,
                    )
                    .is_ok()
                );
            }
        }
        let invalid = [0x19, 0x11, 3, 0];
        assert!(
            parquet_page_index_allocation_bytes(&invalid, false, parquet::basic::Type::INT32,)
                .is_err()
        );
    }

    #[test]
    fn page_index_shape_funds_physical_vectors_and_rejects_oversized_counts() {
        let offset = [0x19, 0x1c, 0x16, 0, 0x15, 2, 0x16, 0, 0, 0];
        let bytes = parquet_page_index_allocation_bytes(&offset, true, parquet::basic::Type::INT64)
            .unwrap();
        assert!(
            bytes >= std::mem::size_of::<parquet::file::page_index::offset_index::PageLocation>()
        );
        let column = [
            0x19, 0x11, 2, 0x19, 0x18, 4, 0, 0, 0, 0, 0x19, 0x18, 4, 1, 0, 0, 0, 0x15, 0, 0,
        ];
        assert!(
            parquet_page_index_allocation_bytes(&column, false, parquet::basic::Type::INT32)
                .unwrap()
                > 8
        );
        assert!(
            parquet_page_index_allocation_bytes(
                &[0x19, 0xfc, 0xff, 0xff, 0xff, 0x7f],
                true,
                parquet::basic::Type::INT64
            )
            .is_err()
        );
    }

    #[test]
    fn footer_shape_rejects_oversized_lists_and_varints_without_decoding() {
        assert!(parquet_footer_allocation_bytes(&[0x29, 0xfc, 0xff, 0xff, 0xff, 0x7f]).is_err());
        assert!(
            parquet_footer_allocation_bytes(&[
                0x15, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff
            ])
            .is_err()
        );
        // One root schema element claims two children that are not present.
        assert!(parquet_footer_allocation_bytes(&[0x29, 0x1c, 0x58, 0]).is_err());
        assert!(parquet_footer_allocation_bytes(&[0x29, 0x1c, 0x55, 4, 0, 0]).is_err());
        // Standard encryption field eight is admitted; unknown file fields and
        // unknown encryption algorithm variants must still fail before decoding.
        assert!(parquet_footer_allocation_bytes(&[0x8c, 0, 0]).is_ok());
        assert!(parquet_footer_allocation_bytes(&[0xac, 0, 0]).is_err());
        assert!(parquet_footer_allocation_bytes(&[0x8c, 0x3c, 0, 0, 0]).is_err());
    }

    /// Create a CSV with bloom-filter-eligible string columns and write a
    /// segment that has bloom filters enabled. Returns (tmp_dir, parquet_path).
    async fn setup_segment_with_bloom() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = csv_dir.join("events.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,4000000\n\
             Berlin,DE,3700000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");

        let bloom_configs = vec![
            BloomFilterColumnConfig {
                column: "city".to_owned(),
                fpp: 0.01,
                ndv: None,
            },
            BloomFilterColumnConfig {
                column: "country".to_owned(),
                fpp: 0.01,
                ndv: None,
            },
        ];
        let (_schema, seg_meta) = write_segment(
            &csv_path,
            "events",
            &data_dir,
            None,
            None,
            Some(&bloom_configs),
            None,
            None,
            None,
        )
        .await
        .expect("write_segment with bloom filters should succeed");

        let segment_dir = data_dir.join("tables").join("events").join(&seg_meta.id);
        let parquet_path = segment_dir.join("data.parquet");
        assert!(parquet_path.exists(), "parquet file should exist");

        (tmp, parquet_path)
    }

    #[tokio::test]
    async fn load_bloom_filter_set_from_parquet() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        assert!(
            bfs.estimated_byte_size() > 0,
            "byte size should be non-zero"
        );
        assert!(
            !bfs.columns.is_empty(),
            "should have loaded bloom filters for at least one column"
        );
    }

    #[tokio::test]
    async fn is_absent_detects_missing_value() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // "Paris" is NOT in the data — bloom filter should report absent.
        assert!(
            bfs.is_absent("city", b"Paris"),
            "Paris should be absent from city column"
        );
    }

    #[tokio::test]
    async fn is_absent_does_not_prune_present_value() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // "NYC" IS in the data — bloom filter must not report absent.
        assert!(
            !bfs.is_absent("city", b"NYC"),
            "NYC should not be reported absent from city column"
        );
    }

    #[tokio::test]
    async fn is_absent_returns_false_for_unknown_column() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // A column that doesn't exist or has no bloom filter should return false (safe).
        assert!(
            !bfs.is_absent("nonexistent_column", b"anything"),
            "unknown column should return false (safe, don't prune)"
        );
    }

    #[tokio::test]
    async fn should_prune_with_absent_value() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        let predicates = vec![("city".to_owned(), "Paris".to_owned())];
        assert!(
            bfs.should_prune(&predicates),
            "segment should be prunable when predicate value is absent"
        );
    }

    #[tokio::test]
    async fn should_prune_returns_false_when_value_present() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        let predicates = vec![("city".to_owned(), "NYC".to_owned())];
        assert!(
            !bfs.should_prune(&predicates),
            "segment should NOT be pruned when predicate value is present"
        );
    }

    #[tokio::test]
    async fn should_prune_any_absent_is_enough() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // NYC is present, but "Paris" is absent — should prune because ANY
        // predicate being absent means the row can never satisfy all conditions.
        let predicates = vec![
            ("city".to_owned(), "NYC".to_owned()),
            ("city".to_owned(), "Paris".to_owned()),
        ];
        assert!(
            bfs.should_prune(&predicates),
            "segment should be pruned if any predicate value is absent"
        );
    }

    #[tokio::test]
    async fn bloom_filter_cache_loads_and_caches() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let cache = BloomFilterCache::new(100 * 1024 * 1024);
        assert_eq!(cache.entry_count(), 0, "cache should start empty");

        let bfs = cache
            .get_or_load(&parquet_path)
            .expect("get_or_load should succeed");

        assert_eq!(cache.entry_count(), 1, "cache should have one entry");
        assert!(
            cache.current_bytes() > 0,
            "cache should track non-zero bytes"
        );

        // Second access should be a cache hit (same Arc).
        let bfs2 = cache
            .get_or_load(&parquet_path)
            .expect("second get_or_load should succeed");
        assert!(
            Arc::ptr_eq(&bfs, &bfs2),
            "second access should return the same Arc (cache hit)"
        );
    }
    mod requested_remote_blooms {
        use super::*;
        use datafusion::arrow::array::{RecordBatch, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use futures::stream::BoxStream;
        use object_store::path::Path as ObjectPath;
        use object_store::{
            CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
            ObjectStore, ObjectStoreExt as _, PutMultipartOptions, PutOptions, PutPayload,
            PutResult,
        };
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use parquet::schema::types::ColumnPath;
        use std::ops::Range;
        use std::sync::Mutex;

        #[derive(Debug, Default)]
        struct RangeStore {
            inner: object_store::memory::InMemory,
            ranges: Mutex<Vec<Range<u64>>>,
        }
        impl std::fmt::Display for RangeStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("BloomRangeStore")
            }
        }
        #[async_trait::async_trait]
        impl ObjectStore for RangeStore {
            async fn put_opts(
                &self,
                path: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(path, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                path: &ObjectPath,
                opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(path, opts).await
            }
            async fn get_opts(
                &self,
                path: &ObjectPath,
                opts: GetOptions,
            ) -> object_store::Result<GetResult> {
                assert!(
                    !opts.head,
                    "cached-footer bloom loading must not issue HEAD"
                );
                let Some(GetRange::Bounded(range)) = &opts.range else {
                    panic!("bloom GET must have a bounded range")
                };
                self.ranges.lock().unwrap().push(range.clone());
                self.inner.get_opts(path, opts).await
            }
            fn delete_stream(
                &self,
                paths: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(paths)
            }
            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
            }
            async fn list_with_delimiter(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> object_store::Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }
            async fn copy_opts(
                &self,
                from: &ObjectPath,
                to: &ObjectPath,
                opts: CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, opts).await
            }
        }

        fn bloom_bytes() -> (bytes::Bytes, Arc<ParquetMetaData>, Arc<Schema>) {
            bloom_bytes_with_a(vec!["a", "z", "a", "z"])
        }

        fn bloom_bytes_with_a(
            values: Vec<&str>,
        ) -> (bytes::Bytes, Arc<ParquetMetaData>, Arc<Schema>) {
            let schema = Arc::new(Schema::new(
                ["A", "B", "unused"]
                    .map(|name| Field::new(name, DataType::Utf8, false))
                    .to_vec(),
            ));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(values)),
                    Arc::new(StringArray::from(vec!["a", "z", "a", "z"])),
                    Arc::new(StringArray::from(vec![
                        "unused-one",
                        "unused-two",
                        "unused-three",
                        "unused-four",
                    ])),
                ],
            )
            .unwrap();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(2))
                .set_bloom_filter_enabled(true)
                .set_column_bloom_filter_max_ndv(ColumnPath::from("A"), 4)
                .set_column_bloom_filter_max_ndv(ColumnPath::from("B"), 4)
                .set_column_bloom_filter_max_ndv(ColumnPath::from("unused"), 100_000)
                .set_column_bloom_filter_fpp(ColumnPath::from("unused"), 1e-16)
                .build();
            let mut bytes = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let bytes = bytes::Bytes::from(bytes);
            let reader = SerializedFileReader::new(bytes.clone()).unwrap();
            let metadata = Arc::new(reader.metadata().clone());
            assert_eq!(metadata.num_row_groups(), 2);
            (bytes, metadata, schema)
        }

        fn bloom_ranges(metadata: &ParquetMetaData, index: usize) -> Vec<Range<u64>> {
            metadata
                .row_groups()
                .iter()
                .map(|group| {
                    let column = group.column(index);
                    let start = u64::try_from(column.bloom_filter_offset().unwrap()).unwrap();
                    let length = u64::try_from(column.bloom_filter_length().unwrap()).unwrap();
                    start..start + length
                })
                .collect()
        }

        #[tokio::test]
        async fn requested_bloom_io_reads_only_its_column_regions() {
            let (bytes, metadata, _) = bloom_bytes();
            let unused = bloom_ranges(&metadata, 2);
            for (index, name) in [(1, "B"), (0, "A")] {
                let store = Arc::new(RangeStore::default());
                let path = ObjectPath::from("actual.parquet");
                store.put(&path, bytes.clone().into()).await.unwrap();
                let requested = bloom_ranges(&metadata, index);
                assert!(
                    unused.iter().all(
                        |range| range.end - range.start > requested[0].end - requested[0].start
                    )
                );
                let loaded = BloomFilterSet::load_columns_from_store(
                    store.clone(),
                    path,
                    Arc::clone(&metadata),
                    &[name.to_owned()],
                )
                .await
                .unwrap();
                assert!(loaded.is_absent(name, b"m"));
                assert!(!loaded.is_absent(name, b"a"));
                assert!(!loaded.is_absent(name, b"z"));
                assert_eq!(loaded.columns.len(), 1);
                let reads = store.ranges.lock().unwrap().clone();
                assert!(!reads.is_empty());
                assert!(
                    reads.iter().all(|read| requested
                        .iter()
                        .any(|allowed| allowed.start <= read.start && read.end <= allowed.end)),
                    "GETs must exclude footer, data and unused-column bloom bytes: {reads:?}"
                );
                assert!(
                    requested
                        .iter()
                        .all(|allowed| reads.iter().any(|read| read.start == allowed.start))
                );
            }
        }

        fn without_second_group_coverage(
            metadata: &ParquetMetaData,
            malformed: bool,
        ) -> Arc<ParquetMetaData> {
            let mut groups = metadata.row_groups().to_vec();
            let mut columns = groups[1].columns().to_vec();
            columns[0] = columns[0]
                .clone()
                .into_builder()
                .set_bloom_filter_offset(if malformed {
                    columns[0].bloom_filter_offset()
                } else {
                    None
                })
                .set_bloom_filter_length(malformed.then_some(1))
                .build()
                .unwrap();
            groups[1] = groups[1]
                .clone()
                .into_builder()
                .set_column_metadata(columns)
                .build()
                .unwrap();
            Arc::new(
                metadata
                    .clone()
                    .into_builder()
                    .set_row_groups(groups)
                    .build(),
            )
        }

        fn assert_local_incomplete_bloom_coverage(
            bytes: &bytes::Bytes,
            metadata: &ParquetMetaData,
        ) {
            use parquet::file::metadata::ParquetMetaDataWriter;
            use parquet::file::writer::TrackedWrite;
            use std::io::Write as _;

            let footer_length =
                u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap());
            let data_end = bytes.len() - 8 - usize::try_from(footer_length).unwrap();
            let temporary = TempDir::new().unwrap();
            let path = temporary.path().join("missing-rowgroup-bloom.parquet");
            let mut output = TrackedWrite::new(std::fs::File::create(&path).unwrap());
            output.write_all(&bytes[..data_end]).unwrap();
            ParquetMetaDataWriter::new_with_tracked(output, metadata)
                .finish()
                .unwrap();
            let rewritten = std::fs::read(&path).unwrap();
            assert_eq!(
                &rewritten[..data_end],
                &bytes[..data_end],
                "original data and bloom regions must remain unchanged"
            );
            let loaded = BloomFilterSet::load_from_path(&path).unwrap();
            assert!(
                !loaded.is_absent("A", b"m"),
                "local incomplete row-group coverage cannot prove absence"
            );
            assert!(!loaded.is_absent("A", b"a"));
            assert!(!loaded.is_absent("A", b"z"));
            assert!(
                loaded.is_absent("B", b"m"),
                "local complete B coverage remains usable"
            );
        }

        #[tokio::test]
        async fn missing_or_unreadable_row_group_bloom_cannot_prove_absence() {
            let (bytes, metadata, _) = bloom_bytes();
            for malformed in [false, true] {
                let store = Arc::new(RangeStore::default());
                let path = ObjectPath::from("actual.parquet");
                store.put(&path, bytes.clone().into()).await.unwrap();
                let incomplete = without_second_group_coverage(&metadata, malformed);
                if !malformed {
                    assert_local_incomplete_bloom_coverage(&bytes, &incomplete);
                }
                let loaded = BloomFilterSet::load_columns_from_store(
                    store,
                    path,
                    incomplete,
                    &["A".to_owned(), "B".to_owned()],
                )
                .await
                .unwrap();
                assert!(
                    !loaded.is_absent("A", b"m"),
                    "partial A coverage cannot prune absent values"
                );
                assert!(
                    !loaded.is_absent("A", b"z"),
                    "present values must never be false-pruned"
                );
                assert!(
                    loaded.is_absent("B", b"m"),
                    "independent complete column remains usable"
                );
            }
        }
        fn absent_request(column: &str) -> crate::segment_query::AggregationRequest {
            crate::segment_query::AggregationRequest {
                group_by: vec![],
                aggregates: vec![],
                predicates: vec![crate::segment_query::EqualityPredicate {
                    column: column.to_owned(),
                    value: "m".to_owned(),
                }],
                range_predicates: vec![],
                exclusion_predicates: vec![],
            }
        }

        #[tokio::test]
        async fn segment_remote_bloom_coverage_accumulates_a_then_b_then_a() {
            use crate::segment_query::Segment;
            let (bytes, _, schema) = bloom_bytes();
            let temporary = TempDir::new().unwrap();
            let config = Arc::new(ObjectStorageConfig {
                endpoint: object_storage::IN_MEMORY_ENDPOINT.to_owned(),
                bucket: format!("incremental-bloom-{}", ulid::Ulid::new()),
                access_key_id: "test".to_owned(),
                secret_access_key: "test".to_owned(),
                region: "us-east-1".to_owned(),
                allow_http: true,
            });
            let size = u64::try_from(bytes.len()).unwrap();
            object_storage::build_object_store(&config)
                .unwrap()
                .put(&ObjectPath::from("immutable.parquet"), bytes.into())
                .await
                .unwrap();
            let location = format!("s3://{}/immutable.parquet", config.bucket);
            let segment = crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
                temporary.path().to_owned(),
                schema,
                None,
                None,
                None,
                4,
                Arc::new(crate::index_cache::StarTreeIndexCache::new(0)),
                None,
                None,
                None,
                Some(location),
                size,
            )
            .with_object_store_config(config);
            assert!(!temporary.path().join("data.parquet").exists());
            let a = absent_request("A");
            let b = absent_request("B");
            segment.ensure_bloom(&a.predicates).await.unwrap();
            assert!(segment.can_prune(&a));
            assert!(!segment.can_prune(&b), "loading A must not mark B covered");
            segment.ensure_bloom(&b.predicates).await.unwrap();
            assert!(segment.can_prune(&a));
            assert!(segment.can_prune(&b));
            segment.ensure_bloom(&a.predicates).await.unwrap();
            assert!(segment.can_prune(&a));
            assert!(segment.can_prune(&b));
            let mut present = a;
            present.predicates[0].value = "z".to_owned();
            assert!(!segment.can_prune(&present));
        }
        async fn publish_bloom_version(
            directory: &Path,
            config: &Arc<ObjectStorageConfig>,
            key: &str,
            bytes: bytes::Bytes,
            schema: Arc<Schema>,
        ) -> crate::parquet_segment::ParquetSegment {
            let size = u64::try_from(bytes.len()).unwrap();
            object_storage::build_object_store(config)
                .unwrap()
                .put(&ObjectPath::from(key), bytes.into())
                .await
                .unwrap();
            crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
                directory.to_owned(),
                schema,
                None,
                None,
                None,
                4,
                Arc::new(crate::index_cache::StarTreeIndexCache::new(0)),
                None,
                None,
                None,
                Some(format!("s3://{}/{key}", config.bucket)),
                size,
            )
            .with_object_store_config(Arc::clone(config))
        }

        #[tokio::test]
        async fn late_old_remote_bloom_fill_does_not_pollute_new_immutable_handle() {
            use crate::segment_query::Segment;
            let (old_bytes, _, schema) = bloom_bytes();
            let (new_bytes, _, new_schema) = bloom_bytes_with_a(vec!["a", "m", "a", "z"]);
            assert_eq!(schema, new_schema);
            let old_directory = TempDir::new().unwrap();
            let new_directory = TempDir::new().unwrap();
            let config = Arc::new(ObjectStorageConfig {
                endpoint: object_storage::IN_MEMORY_ENDPOINT.to_owned(),
                bucket: format!("versioned-bloom-{}", ulid::Ulid::new()),
                access_key_id: "test".to_owned(),
                secret_access_key: "test".to_owned(),
                region: "us-east-1".to_owned(),
                allow_http: true,
            });
            let old = publish_bloom_version(
                old_directory.path(),
                &config,
                "old.parquet",
                old_bytes,
                Arc::clone(&schema),
            )
            .await;
            let new = publish_bloom_version(
                new_directory.path(),
                &config,
                "new.parquet",
                new_bytes,
                schema,
            )
            .await;
            let absent = absent_request("A");
            new.ensure_bloom(&absent.predicates).await.unwrap();
            assert!(
                !new.can_prune(&absent),
                "new immutable generation contains m"
            );
            old.ensure_bloom(&absent.predicates).await.unwrap();
            assert!(
                old.can_prune(&absent),
                "late old generation still proves m absent"
            );
            assert!(
                !new.can_prune(&absent),
                "late old fill must not overwrite new generation coverage"
            );
            for value in ["a", "z"] {
                let mut present = absent.clone();
                present.predicates[0].value = value.to_owned();
                assert!(!old.can_prune(&present));
                assert!(!new.can_prune(&present));
            }
        }
    }
}

/// Prefix extent and typed allocation for `FileCryptoMetaData` preceding ciphertext.
/// Caller separately admits exact ciphertext and authenticated decrypted output.
pub(crate) fn parquet_file_crypto_allocation(bytes: &[u8]) -> Result<(usize, usize)> {
    let mut cursor = FooterCursor {
        bytes,
        position: 0,
        allocation: 0,
        children: [0; 64],
        names: [0; 64],
        schema_depth: 0,
        leaves: 0,
        path_bytes: 0,
        path_parts: 0,
        index_values: 0,
        schema_remaining: 0,
        schema_children: 0,
        encryption_algorithm: false,
    };
    cursor.structure(FooterShape::FileCrypto, 0)?;
    Ok((cursor.position, cursor.allocation))
}

/// Typed shape bound for decrypted `ColumnMetaData` before its upstream parse.
/// Wire/output crypto buffers are admitted independently by the vendor callback.
pub(crate) fn parquet_decrypted_column_allocation_bytes(bytes: &[u8]) -> Result<usize> {
    let mut cursor = FooterCursor {
        bytes,
        position: 0,
        allocation: 0,
        children: [0; 64],
        names: [0; 64],
        schema_depth: 0,
        leaves: 0,
        path_bytes: 0,
        path_parts: 0,
        index_values: 0,
        schema_remaining: 0,
        schema_children: 0,
        encryption_algorithm: false,
    };
    cursor.structure(FooterShape::Column, 0)?;
    anyhow::ensure!(
        cursor.position == bytes.len(),
        "trailing decrypted column metadata bytes"
    );
    Ok(cursor.allocation)
}
