use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::array::{Array, AsArray, BinaryArray, Float64Array, Int32Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;

use super::aggregate::{AggregatedResult, sort_and_aggregate};
use super::build_memory;
use super::config::{AggregationFunction, StarTreeConfig};
use super::dictionary::DimensionDictionary;
use super::dictionary::STAR_VALUE;
use super::format::{bits_for_cardinality, unpack_bits};
use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryReservation};
use crate::hll::HyperLogLog;
use crate::index_memory::{IndexAllocation, hash_slots, slots};
use crate::ingestion::seal_resources::SealMemory;

// ─── Constants ──────────────────────────────────────────────────────────

/// Number of documents per metric chunk. Each chunk covers this many
/// sequential doc IDs and is independently LZ4-compressed on disk.
pub const DOCS_PER_CHUNK: usize = 1000;

/// Maximum bytes for the per-index chunk cache (1 MB).
const CHUNK_CACHE_MAX_BYTES: usize = 1024 * 1024;

// ─── Metric column type tags ────────────────────────────────────────────

pub const METRIC_TAG_INT64: u8 = 0;
pub const METRIC_TAG_FLOAT64: u8 = 1;
pub const METRIC_TAG_BINARY: u8 = 2;

// ─── Public types ────────────────────────────────────────────────────────

/// A single node in the star-tree.
///
/// Each node represents a split point in the tree at a given dimension level,
/// for a specific dimension value (or the star/wildcard aggregation). Nodes
/// store ranges into the aggregated record batch and references to their
/// children (by index into the `Vec<StarTreeNode>`).
///
/// The 7 × `i32` layout matches Pinot's on-disk format (28 bytes per node).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StarTreeNode {
    /// Which dimension level this node represents. `-1` for the root node.
    pub dimension_id: i32,

    /// Dictionary-encoded value at this node. [`STAR_VALUE`] (-1) means this
    /// is a star node (aggregate of all values for this dimension).
    pub dimension_value: i32,

    /// Start index (inclusive) of this node's records in the aggregated
    /// `RecordBatch`.
    pub start_doc_id: i32,

    /// End index (exclusive) of this node's records in the aggregated
    /// `RecordBatch`.
    pub end_doc_id: i32,

    /// Index of the single pre-computed aggregate row for this node's entire
    /// subtree. `-1` until Phase 3 assigns it.
    pub aggregated_doc_id: i32,

    /// Index of the first child node in `StarTreeIndex::nodes`. `-1` if this
    /// node is a leaf.
    pub first_child_id: i32,

    /// Index one-past-the-last child node (exclusive). `-1` if this node is
    /// a leaf.
    pub last_child_id: i32,
}

/// A bit-packed dimension column. Dimension dictionary IDs are packed at
/// the minimum bit width needed for the cardinality, keeping them always
/// resident in memory (small).
pub struct BitPackedColumn {
    /// Packed bit data.
    pub data: Vec<u8>,
    /// Bits per value.
    pub bit_width: u8,
    /// Dictionary cardinality (for STAR decode).
    pub cardinality: usize,
}

impl std::fmt::Debug for BitPackedColumn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BitPackedColumn")
            .field("data_len", &self.data.len())
            .field("bit_width", &self.bit_width)
            .field("cardinality", &self.cardinality)
            .finish()
    }
}

impl BitPackedColumn {
    /// Unpack a single dimension value by doc ID.
    ///
    /// Values equal to `cardinality` are decoded back to `STAR_VALUE` (−1).
    #[allow(clippy::cast_possible_wrap, clippy::cast_possible_truncation)]
    pub fn value(&self, doc_id: usize) -> i32 {
        let bit_offset = doc_id * self.bit_width as usize;
        let encoded = unpack_bits(&self.data, bit_offset, self.bit_width);
        if encoded == self.cardinality as u32 {
            STAR_VALUE
        } else {
            encoded as i32
        }
    }
}

/// Metric store: either in-memory (during build) or file-backed (after
/// deserialization). Provides a uniform interface for reading metric
/// values by column index and doc ID.
pub enum MetricStore {
    /// Used during build — holds raw column data in memory.
    InMemory(InMemoryMetrics),
    /// Used after `read_from` — lazy by-doc-ID reads from disk.
    File(FileMetricReader),
}

impl std::fmt::Debug for MetricStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InMemory(m) => f
                .debug_struct("MetricStore::InMemory")
                .field("num_columns", &m.columns.len())
                .finish(),
            Self::File(r) => f
                .debug_struct("MetricStore::File")
                .field("num_columns", &r.columns.len())
                .finish(),
        }
    }
}

impl MetricStore {
    pub(crate) fn memory_pool(&self) -> Option<Arc<SharedCacheMemoryPool>> {
        match self {
            Self::File(reader) => reader.memory.clone(),
            Self::InMemory(_) => None,
        }
    }

    /// Read an i64 metric value.
    pub fn read_i64(&self, col: usize, doc_id: usize) -> Result<i64> {
        match self {
            Self::InMemory(m) => {
                let MetricValue::Int64(v) = m.columns[col][doc_id] else {
                    bail!("type mismatch: expected Int64 at col {col} doc {doc_id}");
                };
                Ok(v)
            }
            Self::File(r) => r.read_i64(col, doc_id),
        }
    }

    /// Read an f64 metric value.
    pub fn read_f64(&self, col: usize, doc_id: usize) -> Result<f64> {
        match self {
            Self::InMemory(m) => {
                let MetricValue::Float64(v) = m.columns[col][doc_id] else {
                    bail!("type mismatch: expected Float64 at col {col} doc {doc_id}");
                };
                Ok(v)
            }
            Self::File(r) => r.read_f64(col, doc_id),
        }
    }

    /// Read a binary metric value.
    pub fn read_bytes(&self, col: usize, doc_id: usize) -> Result<Vec<u8>> {
        match self {
            Self::InMemory(m) => {
                let MetricValue::Binary(ref v) = m.columns[col][doc_id] else {
                    bail!("type mismatch: expected Binary at col {col} doc {doc_id}");
                };
                Ok(v.clone())
            }
            Self::File(r) => r.read_bytes(col, doc_id),
        }
    }

    /// Estimated in-memory byte size of the metric store.
    pub fn estimated_byte_size(&self) -> usize {
        match self {
            Self::InMemory(m) => m.estimated_byte_size(),
            Self::File(r) => r.estimated_byte_size(),
        }
    }

    /// Fetch a decompressed chunk by column and chunk index. For the
    /// `InMemory` variant, synthesizes a chunk from the in-memory data.
    pub fn get_chunk(&self, col: usize, chunk_idx: usize) -> Result<Arc<MetricChunk>> {
        match self {
            Self::File(r) => r.get_chunk(col, chunk_idx),
            Self::InMemory(m) => m.get_chunk(col, chunk_idx),
        }
    }

    pub(crate) fn reclaim_cached_chunk(&self) -> bool {
        match self {
            Self::File(reader) => reader
                .chunk_cache
                .try_lock()
                .is_ok_and(|mut cache| cache.reclaim_one()),
            Self::InMemory(_) => false,
        }
    }

    /// Return the metric type tag for a column.
    pub fn metric_tag(&self, col: usize) -> Result<u8> {
        match self {
            Self::File(r) => Ok(r.columns[col].tag),
            Self::InMemory(m) => match m.columns[col].first().context("empty metric column")? {
                MetricValue::Int64(_) => Ok(METRIC_TAG_INT64),
                MetricValue::Float64(_) => Ok(METRIC_TAG_FLOAT64),
                MetricValue::Binary(_) => Ok(METRIC_TAG_BINARY),
            },
        }
    }
}

/// In-memory metric storage used during star-tree construction.
#[derive(Debug)]
pub struct InMemoryMetrics {
    pub columns: Vec<Vec<MetricValue>>,
}

impl InMemoryMetrics {
    fn estimated_byte_size(&self) -> usize {
        self.columns
            .iter()
            .map(|col| {
                col.iter()
                    .map(|v| match v {
                        MetricValue::Int64(_) | MetricValue::Float64(_) => 8,
                        MetricValue::Binary(b) => 4 + b.len(),
                    })
                    .sum::<usize>()
            })
            .sum()
    }

    /// Synthesize a chunk from in-memory data for the given column and
    /// chunk index. The format matches what `FileMetricReader` produces:
    /// - Int64/Float64: raw LE bytes, 8 bytes per value
    /// - Binary: indexed format with offset table (matching the on-disk v4
    ///   Binary chunk format)
    #[allow(clippy::cast_possible_truncation)]
    fn get_chunk(&self, col: usize, chunk_idx: usize) -> Result<Arc<MetricChunk>> {
        let col_data = &self.columns[col];
        let start = chunk_idx * DOCS_PER_CHUNK;
        let end = (start + DOCS_PER_CHUNK).min(col_data.len());
        if start >= col_data.len() {
            bail!(
                "chunk index {chunk_idx} out of bounds for in-memory col {col} \
                 ({} docs)",
                col_data.len()
            );
        }
        let chunk_slice = &col_data[start..end];

        match chunk_slice.first().context("empty chunk slice")? {
            MetricValue::Int64(_) => {
                let mut buf = Vec::with_capacity(chunk_slice.len() * 8);
                for v in chunk_slice {
                    let MetricValue::Int64(val) = v else {
                        bail!("type mismatch in Int64 chunk");
                    };
                    buf.extend_from_slice(&val.to_le_bytes());
                }
                Ok(Arc::new(MetricChunk::untracked(buf)))
            }
            MetricValue::Float64(_) => {
                let mut buf = Vec::with_capacity(chunk_slice.len() * 8);
                for v in chunk_slice {
                    let MetricValue::Float64(val) = v else {
                        bail!("type mismatch in Float64 chunk");
                    };
                    buf.extend_from_slice(&val.to_le_bytes());
                }
                Ok(Arc::new(MetricChunk::untracked(buf)))
            }
            MetricValue::Binary(_) => {
                // Build indexed Binary chunk: offset table + values area.
                let num_docs = chunk_slice.len();
                // First pass: collect all binary values to compute offsets.
                let mut values_area = Vec::new();
                let mut offsets = Vec::with_capacity(num_docs);
                for v in chunk_slice {
                    let MetricValue::Binary(bytes) = v else {
                        bail!("type mismatch in Binary chunk");
                    };
                    offsets.push(values_area.len() as u32);
                    values_area.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                    values_area.extend_from_slice(bytes);
                }

                // Build chunk: [num_docs u32][offsets][values_area]
                let mut buf = Vec::with_capacity(4 + num_docs * 4 + values_area.len());
                buf.extend_from_slice(&(num_docs as u32).to_le_bytes());
                for &off in &offsets {
                    buf.extend_from_slice(&off.to_le_bytes());
                }
                buf.extend_from_slice(&values_area);
                Ok(Arc::new(MetricChunk::untracked(buf)))
            }
        }
    }
}

/// Shared metric bytes whose admission survives reader/cache eviction.
#[derive(Debug)]
pub struct MetricChunk {
    data: Vec<u8>,
    _allocation: IndexAllocation,
}

impl MetricChunk {
    fn untracked(data: Vec<u8>) -> Self {
        Self {
            data,
            _allocation: IndexAllocation::default(),
        }
    }
}

impl std::ops::Deref for MetricChunk {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.data
    }
}

/// File-backed lazy metric reader. Reads and decompresses individual
/// chunks on demand, caching recently used chunks in a bounded LRU cache.
#[derive(Debug)]
pub struct FileMetricReader {
    file: std::fs::File,
    pub columns: Vec<MetricColumnMeta>,
    chunk_cache: Mutex<ChunkCache>,
    memory: Option<Arc<SharedCacheMemoryPool>>,
}

impl FileMetricReader {
    /// Create a new file metric reader.
    pub fn new(file: std::fs::File, columns: Vec<MetricColumnMeta>) -> Self {
        Self::new_with_memory(file, columns, None)
    }

    /// Create a reader whose decoded chunks retain storage-owned admission.
    pub fn new_with_memory(
        file: std::fs::File,
        columns: Vec<MetricColumnMeta>,
        memory: Option<Arc<SharedCacheMemoryPool>>,
    ) -> Self {
        Self {
            file,
            columns,
            chunk_cache: Mutex::new(ChunkCache::new_with_memory(
                CHUNK_CACHE_MAX_BYTES,
                memory.clone(),
            )),
            memory,
        }
    }

    /// Read an i64 value at the given column and doc ID.
    fn read_i64(&self, col: usize, doc_id: usize) -> Result<i64> {
        let chunk_data = self.ensure_chunk(col, doc_id)?;
        let meta = &self.columns[col];
        if meta.tag != METRIC_TAG_INT64 {
            bail!(
                "type mismatch: expected Int64 (tag {METRIC_TAG_INT64}), got tag {}",
                meta.tag
            );
        }
        let offset_in_chunk = (doc_id % DOCS_PER_CHUNK) * 8;
        if offset_in_chunk + 8 > chunk_data.len() {
            bail!(
                "Int64 read out of bounds: doc {doc_id}, chunk offset {offset_in_chunk}, \
                 chunk len {}",
                chunk_data.len()
            );
        }
        let bytes: [u8; 8] = chunk_data[offset_in_chunk..offset_in_chunk + 8]
            .try_into()
            .context("Int64 slice should be 8 bytes")?;
        Ok(i64::from_le_bytes(bytes))
    }

    /// Read an f64 value at the given column and doc ID.
    fn read_f64(&self, col: usize, doc_id: usize) -> Result<f64> {
        let chunk_data = self.ensure_chunk(col, doc_id)?;
        let meta = &self.columns[col];
        if meta.tag != METRIC_TAG_FLOAT64 {
            bail!(
                "type mismatch: expected Float64 (tag {METRIC_TAG_FLOAT64}), got tag {}",
                meta.tag
            );
        }
        let offset_in_chunk = (doc_id % DOCS_PER_CHUNK) * 8;
        if offset_in_chunk + 8 > chunk_data.len() {
            bail!(
                "Float64 read out of bounds: doc {doc_id}, chunk offset {offset_in_chunk}, \
                 chunk len {}",
                chunk_data.len()
            );
        }
        let bytes: [u8; 8] = chunk_data[offset_in_chunk..offset_in_chunk + 8]
            .try_into()
            .context("Float64 slice should be 8 bytes")?;
        Ok(f64::from_le_bytes(bytes))
    }

    /// Read a binary value at the given column and doc ID.
    ///
    /// Uses the per-doc offset table for O(1) access (no linear scan).
    fn read_bytes(&self, col: usize, doc_id: usize) -> Result<Vec<u8>> {
        let chunk_data = self.ensure_chunk(col, doc_id)?;
        let meta = &self.columns[col];
        if meta.tag != METRIC_TAG_BINARY {
            bail!(
                "type mismatch: expected Binary (tag {METRIC_TAG_BINARY}), got tag {}",
                meta.tag
            );
        }
        let doc_in_chunk = doc_id % DOCS_PER_CHUNK;
        Self::read_bytes_from_chunk(&chunk_data, doc_in_chunk).map(<[u8]>::to_vec)
    }

    /// Ensure the chunk containing `doc_id` for column `col` is in the
    /// cache, reading and decompressing from disk if necessary. Returns
    /// an `Arc<MetricChunk>` — cheap to clone (refcount bump only).
    #[allow(clippy::significant_drop_tightening)]
    fn ensure_chunk(&self, col: usize, doc_id: usize) -> Result<Arc<MetricChunk>> {
        let chunk_idx = doc_id / DOCS_PER_CHUNK;
        self.ensure_chunk_by_idx(col, chunk_idx)
    }

    /// Ensure the chunk at `(col, chunk_idx)` is in the cache, reading and
    /// decompressing from disk if necessary. Returns an `Arc<MetricChunk>`.
    #[allow(clippy::significant_drop_tightening)]
    fn ensure_chunk_by_idx(&self, col: usize, chunk_idx: usize) -> Result<Arc<MetricChunk>> {
        let key = (col, chunk_idx);

        // Check cache first.
        {
            let cache = self
                .chunk_cache
                .lock()
                .map_err(|e| anyhow::anyhow!("chunk cache lock poisoned: {e}"))?;
            if let Some(data) = cache.get(&key) {
                return Ok(Arc::clone(data));
            }
        }

        // Cache miss: read from file.
        let meta = self
            .columns
            .get(col)
            .context("metric column outside directory")?;
        if chunk_idx >= meta.chunks.len() {
            bail!(
                "chunk index {chunk_idx} out of bounds for col {col} \
                 (num chunks = {})",
                meta.chunks.len()
            );
        }
        let entry = &meta.chunks[chunk_idx];
        let file_offset = meta
            .base_offset
            .checked_add(u64::from(entry.compressed_offset))
            .context("metric file offset overflow")?;
        let compressed_len = entry.compressed_len as usize;

        let mut allocation = IndexAllocation::new(self.memory.clone())?;
        let _compressed_charge = allocation.temporary(compressed_len)?;
        let decoded_len = entry.uncompressed_len as usize;
        allocation.charge(
            decoded_len
                .checked_add(std::mem::size_of::<MetricChunk>() + 2 * std::mem::size_of::<usize>())
                .context("metric chunk allocation overflow")?,
        )?;
        let mut compressed = vec![0u8; compressed_len];
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file
                .read_exact_at(&mut compressed, file_offset)
                .with_context(|| {
                    format!(
                        "failed to read chunk data at offset {file_offset}, len {compressed_len}"
                    )
                })?;
        }
        #[cfg(not(unix))]
        {
            bail!("FileMetricReader requires Unix (read_at support)");
        }

        let data = lz4_flex::decompress(&compressed, decoded_len)
            .context("failed to LZ4-decompress metric chunk")?;
        ensure!(data.len() == decoded_len, "metric decoded extent mismatch");
        let decompressed = Arc::new(MetricChunk {
            data,
            _allocation: allocation,
        });

        // Insert into cache.
        let mut cache = self
            .chunk_cache
            .lock()
            .map_err(|e| anyhow::anyhow!("chunk cache lock poisoned: {e}"))?;
        if let Some(existing) = cache.get(&key) {
            return Ok(Arc::clone(existing));
        }
        cache.insert(key, Arc::clone(&decompressed))?;

        Ok(decompressed)
    }

    fn estimated_byte_size(&self) -> usize {
        // Chunk directory metadata + cache budget + Arc overhead per entry.
        let dir_bytes: usize = self
            .columns
            .iter()
            .map(|c| c.chunks.len() * std::mem::size_of::<ChunkEntry>())
            .sum();
        // Arc<MetricChunk> has 2×usize overhead (strong + weak count) per allocation.
        dir_bytes + CHUNK_CACHE_MAX_BYTES
    }

    // ── Chunk-level batch-read methods ─────────────────────────────────

    /// Fetch a decompressed chunk by column and chunk index. Returns an
    /// `Arc<MetricChunk>` — cheap to clone (refcount bump only).
    pub fn get_chunk(&self, col: usize, chunk_idx: usize) -> Result<Arc<MetricChunk>> {
        self.ensure_chunk_by_idx(col, chunk_idx)
    }

    /// Read an i64 value directly from a decompressed chunk buffer.
    /// `doc_in_chunk` is `doc_id % DOCS_PER_CHUNK`.
    pub fn read_i64_from_chunk(chunk: &[u8], doc_in_chunk: usize) -> Result<i64> {
        let offset = doc_in_chunk * 8;
        if offset + 8 > chunk.len() {
            bail!(
                "Int64 read out of bounds: doc_in_chunk {doc_in_chunk}, \
                 chunk len {}",
                chunk.len()
            );
        }
        let bytes: [u8; 8] = chunk[offset..offset + 8]
            .try_into()
            .context("Int64 slice should be 8 bytes")?;
        Ok(i64::from_le_bytes(bytes))
    }

    /// Read an f64 value directly from a decompressed chunk buffer.
    /// `doc_in_chunk` is `doc_id % DOCS_PER_CHUNK`.
    pub fn read_f64_from_chunk(chunk: &[u8], doc_in_chunk: usize) -> Result<f64> {
        let offset = doc_in_chunk * 8;
        if offset + 8 > chunk.len() {
            bail!(
                "Float64 read out of bounds: doc_in_chunk {doc_in_chunk}, \
                 chunk len {}",
                chunk.len()
            );
        }
        let bytes: [u8; 8] = chunk[offset..offset + 8]
            .try_into()
            .context("Float64 slice should be 8 bytes")?;
        Ok(f64::from_le_bytes(bytes))
    }

    /// Read a binary value directly from a decompressed chunk buffer using
    /// the per-doc offset table (v4 indexed Binary chunk format).
    /// `doc_in_chunk` is `doc_id % DOCS_PER_CHUNK`.
    ///
    /// Binary chunk layout:
    /// ```text
    /// [u32 num_docs_in_chunk]
    /// [u32 offset_0] [u32 offset_1] ... [u32 offset_{n-1}]
    /// [values area: len-prefixed binary values]
    /// ```
    pub fn read_bytes_from_chunk(chunk: &[u8], doc_in_chunk: usize) -> Result<&[u8]> {
        if chunk.len() < 4 {
            bail!("Binary chunk too short for header");
        }
        let num_docs = u32::from_le_bytes(
            chunk[0..4]
                .try_into()
                .context("num_docs should be 4 bytes")?,
        ) as usize;

        if doc_in_chunk >= num_docs {
            bail!("doc_in_chunk {doc_in_chunk} >= num_docs_in_chunk {num_docs}");
        }

        let offsets_start = 4;
        let offsets_end = offsets_start + num_docs * 4;
        if offsets_end > chunk.len() {
            bail!("Binary chunk too short for offset table");
        }

        let values_area_start = offsets_end;

        // Read the offset for this doc.
        let off_pos = offsets_start + doc_in_chunk * 4;
        let value_offset = u32::from_le_bytes(
            chunk[off_pos..off_pos + 4]
                .try_into()
                .context("offset should be 4 bytes")?,
        ) as usize;

        let abs_offset = values_area_start + value_offset;
        if abs_offset + 4 > chunk.len() {
            bail!("Binary chunk truncated at doc {doc_in_chunk} length prefix");
        }

        let vlen = u32::from_le_bytes(
            chunk[abs_offset..abs_offset + 4]
                .try_into()
                .context("binary value length should be 4 bytes")?,
        ) as usize;

        let data_start = abs_offset + 4;
        if data_start + vlen > chunk.len() {
            bail!("Binary chunk truncated at doc {doc_in_chunk} value data");
        }

        Ok(&chunk[data_start..data_start + vlen])
    }
}

/// Metadata for a single metric column in the chunked format.
#[derive(Debug)]
pub struct MetricColumnMeta {
    /// Type tag (`METRIC_TAG_INT64`, etc.).
    pub tag: u8,
    /// File offset where chunk data starts (absolute).
    pub base_offset: u64,
    /// Chunk directory entries.
    pub chunks: Vec<ChunkEntry>,
}

/// Directory entry for a single chunk within a metric column.
#[derive(Debug)]
pub struct ChunkEntry {
    /// Byte offset from `base_offset` to the start of this chunk's
    /// compressed data.
    pub compressed_offset: u32,
    /// Size of the compressed chunk data in bytes.
    pub compressed_len: u32,
    /// Size of the uncompressed chunk data in bytes (for alloc).
    pub uncompressed_len: u32,
}

/// Bounded LRU cache for decompressed metric chunks.
///
/// Stores `Arc<MetricChunk>` so callers get a cheap refcount bump instead of
/// cloning the entire decompressed buffer on every access.
#[derive(Debug)]
struct ChunkCache {
    entries: HashMap<(usize, usize), Arc<MetricChunk>>,
    order: VecDeque<(usize, usize)>,
    current_bytes: usize,
    max_bytes: usize,
    metadata: IndexAllocation,
}

impl ChunkCache {
    fn new_with_memory(max_bytes: usize, memory: Option<Arc<SharedCacheMemoryPool>>) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            current_bytes: 0,
            max_bytes,
            metadata: IndexAllocation::deferred(memory),
        }
    }

    fn get(&self, key: &(usize, usize)) -> Option<&Arc<MetricChunk>> {
        self.entries.get(key)
    }

    fn insert(&mut self, key: (usize, usize), data: Arc<MetricChunk>) -> Result<()> {
        let data_len = data.len();

        // Evict LRU entries until there is room.
        while self.current_bytes + data_len > self.max_bytes
            && let Some(evict_key) = self.order.pop_front()
        {
            if let Some(evicted) = self.entries.remove(&evict_key) {
                self.current_bytes -= evicted.len();
            }
        }

        // Only insert if it fits (single chunk may exceed budget).
        if self.current_bytes + data_len <= self.max_bytes {
            let count = self
                .entries
                .len()
                .checked_add(1)
                .context("metric cache entry count overflow")?;
            let map = hash_slots(
                count,
                std::mem::size_of::<((usize, usize), Arc<MetricChunk>)>(),
            )?;
            let deque = slots(
                count
                    .checked_next_power_of_two()
                    .context("metric cache order overflow")?
                    .max(4),
                std::mem::size_of::<(usize, usize)>(),
            )?;
            let required = map
                .checked_add(deque)
                .context("metric cache metadata overflow")?;
            let old = self.metadata.reserved_bytes();
            let _replacement = if required > old {
                self.metadata.temporary(old)?
            } else {
                None
            };
            self.metadata.resize(required.max(old))?;
            self.entries.try_reserve(1)?;
            self.order.try_reserve(1)?;
            self.current_bytes += data_len;
            self.order.push_back(key);
            self.entries.insert(key, data);
        }
        Ok(())
    }

    fn reclaim_one(&mut self) -> bool {
        let candidate = self.order.iter().position(|key| {
            self.entries
                .get(key)
                .is_some_and(|value| Arc::strong_count(value) == 1)
        });
        let Some(index) = candidate else {
            return false;
        };
        let Some(key) = self.order.remove(index) else {
            return false;
        };
        if let Some(data) = self.entries.remove(&key) {
            self.current_bytes -= data.len();
            true
        } else {
            false
        }
    }
}

/// The complete in-memory star-tree index, ready for querying or
/// serialization.
///
/// After deserialization via `read_from`, dimension columns are always
/// resident (bit-packed, small) while metric data is read lazily from
/// disk via the `metric_store`.
pub struct StarTreeIndex {
    /// All tree nodes in order. Index 0 is always the root.
    pub nodes: Vec<StarTreeNode>,

    /// One dictionary per dimension column, in split order.
    pub dictionaries: Vec<DimensionDictionary>,

    /// The `(column_name, function)` pairs that describe each metric column,
    /// in the order they appear after the dimension columns.
    pub metric_specs: Vec<(String, AggregationFunction)>,

    /// Bit-packed dimension data, always resident in memory.
    pub dim_columns: Vec<BitPackedColumn>,

    /// Number of documents in the index.
    pub num_docs: usize,

    /// Metric data — in-memory during build, file-backed after read.
    pub metric_store: MetricStore,
}

impl std::fmt::Debug for StarTreeIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StarTreeIndex")
            .field("nodes", &self.nodes.len())
            .field("dictionaries", &self.dictionaries.len())
            .field("metric_specs", &self.metric_specs)
            .field("dim_columns", &self.dim_columns.len())
            .field("num_docs", &self.num_docs)
            .field("metric_store", &self.metric_store)
            .finish()
    }
}

impl StarTreeIndex {
    /// Estimate the in-memory byte size of this index.
    ///
    /// Used by the [`crate::index_cache::StarTreeIndexCache`] to track its
    /// byte budget. The estimate accounts for tree nodes, bit-packed
    /// dimension data, chunk directories, chunk cache budget, and
    /// dictionaries. For `MetricStore::File`, the full metric data is NOT
    /// counted (it lives on disk).
    pub fn estimated_byte_size(&self) -> usize {
        let nodes_bytes = self.nodes.len() * std::mem::size_of::<StarTreeNode>();

        let dim_bytes: usize = self.dim_columns.iter().map(|c| c.data.len()).sum();

        let metric_store_bytes = self.metric_store.estimated_byte_size();

        let dict_bytes: usize = self
            .dictionaries
            .iter()
            .map(|d| {
                // Column name string.
                d.column_name().len()
                    // Sorted values vector.
                    + d.values()
                        .iter()
                        .map(|v| v.len() + std::mem::size_of::<String>())
                        .sum::<usize>()
                    // HashMap overhead: each entry is roughly (String, i32) + bucket.
                    + d.values().len() * (std::mem::size_of::<String>() + std::mem::size_of::<i32>() + 8)
            })
            .sum();

        nodes_bytes + dim_bytes + metric_store_bytes + dict_bytes
    }
}

// ─── Builder ─────────────────────────────────────────────────────────────

/// Builds a [`StarTreeIndex`] from raw `RecordBatch`es and a
/// [`StarTreeConfig`].
///
/// Construction proceeds in three phases:
///
/// 1. **Sort and aggregate** — calls [`sort_and_aggregate`] to produce the
///    initial aggregated batch (one row per unique dimension combination).
/// 2. **Build tree structure** — recursively splits by dimension, creating
///    star nodes where multiple children exist.
/// 3. **Create aggregated docs** — bottom-up pass assigning a single
///    pre-computed aggregate row to each node.
#[derive(Debug)]
pub struct StarTreeBuilder {
    memory: SealMemory,
    reservations: Vec<WorkerMemoryReservation>,
    config: StarTreeConfig,

    /// The growing "document table": rows are appended as star nodes and
    /// aggregated docs are created. Each inner `Vec` corresponds to one
    /// column (dimensions first, then metrics).
    dim_columns: Vec<Vec<i32>>,
    metric_columns: Vec<Vec<MetricValue>>,

    /// Number of dimension columns.
    num_dimensions: usize,

    /// The tree nodes built during Phase 2 & 3.
    nodes: Vec<StarTreeNode>,

    /// Dictionaries from Phase 1.
    dictionaries: Vec<DimensionDictionary>,

    /// `(column_name, function)` pairs for each metric column.
    metric_specs: Vec<(String, AggregationFunction)>,
}

/// Dimension + metric column buffers returned by aggregation helpers.
type AggregatedColumns = (Vec<Vec<i32>>, Vec<Vec<MetricValue>>);

/// Tagged value for metric columns. After the initial `sort_and_aggregate`,
/// all integer metrics are widened to `Int64` and all float metrics to `Float64`.
#[derive(Debug, Clone)]
pub enum MetricValue {
    Int64(i64),
    Float64(f64),
    Binary(Vec<u8>),
}

impl StarTreeBuilder {
    /// Build a complete [`StarTreeIndex`] from raw data.
    ///
    /// This is the main entry point. It runs all three construction phases
    /// and returns the finished index.
    pub fn build(batches: &[RecordBatch], config: &StarTreeConfig) -> Result<StarTreeIndex> {
        Self::build_with_memory(batches, config, SealMemory::default()).map(|(index, _)| index)
    }

    pub(crate) fn build_with_memory(
        batches: &[RecordBatch],
        config: &StarTreeConfig,
        memory: SealMemory,
    ) -> Result<(StarTreeIndex, Vec<WorkerMemoryReservation>)> {
        if batches.is_empty() {
            bail!("batches must not be empty");
        }

        let (mut builder, total_rows) = Self::prepare_build(batches, config, memory)?;

        if total_rows > i32::MAX as usize {
            bail!(
                "aggregated batch has {total_rows} rows, exceeding i32::MAX ({}) — \
                 star-tree node format cannot address this many documents",
                i32::MAX
            );
        }

        // Phase 2: Build tree structure.
        // Create root node spanning all initial records.
        let root = StarTreeNode {
            dimension_id: -1,
            dimension_value: -1,
            start_doc_id: 0,
            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            end_doc_id: total_rows as i32,
            aggregated_doc_id: -1,
            first_child_id: -1,
            last_child_id: -1,
        };
        builder.admit_nodes(1)?;
        builder.nodes.push(root);

        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        let end = total_rows as i32;
        builder.build_tree(0, 0, end, 0)?;

        // Phase 3: Create aggregated docs (bottom-up).
        builder.create_aggregated_docs(0)?;

        let dim_columns = builder.pack_dimensions()?;

        let num_docs = builder.dim_columns[0].len();

        // Create in-memory metric store from the builder's metric columns.
        let metric_store = MetricStore::InMemory(InMemoryMetrics {
            columns: builder.metric_columns,
        });

        Ok((
            StarTreeIndex {
                nodes: builder.nodes,
                dictionaries: builder.dictionaries,
                metric_specs: builder.metric_specs,
                dim_columns,
                num_docs,
                metric_store,
            },
            builder.reservations,
        ))
    }

    fn prepare_build(
        batches: &[RecordBatch],
        config: &StarTreeConfig,
        memory: SealMemory,
    ) -> Result<(Self, usize)> {
        let mut phase_one = memory.reserve(build_memory::initial_bytes(batches, config)?)?;

        // Phase 1: Sort and aggregate raw records.
        let AggregatedResult {
            batch,
            dictionaries,
        } = sort_and_aggregate(batches, config)?;

        let schema = batch.schema();
        let num_dimensions = config.dimensions_split_order.len();

        // Derive metric specs from the schema (columns after dimensions).
        let metric_specs = derive_metric_specs(&schema, num_dimensions, config)?;

        let mut decompose_bytes =
            build_memory::document_bytes(num_dimensions, metric_specs.len(), batch.num_rows())?;
        for array in batch.columns() {
            if array.data_type() == &DataType::Binary {
                let array = array.as_binary::<i32>();
                for row in 0..array.len() {
                    build_memory::add(&mut decompose_bytes, array.value(row).len())?;
                }
            }
        }
        let decompose = memory.reserve(decompose_bytes)?;

        // Decompose the initial batch into column-oriented Vecs for efficient
        // row-level access and appending.
        let (dim_columns, metric_columns) = decompose_batch(&batch, num_dimensions)?;
        let total_rows = batch.num_rows();
        drop(batch);
        if let Some(reservation) = &mut phase_one {
            let bytes = dictionaries.iter().try_fold(0usize, |bytes, dictionary| {
                bytes
                    .checked_add(dictionary.allocation_bytes()?)
                    .context("dictionary byte size overflow")
            })?;
            reservation.try_resize(bytes)?;
        }

        let builder = Self {
            memory,
            reservations: phase_one.into_iter().chain(decompose).collect(),
            config: config.clone(),
            dim_columns,
            metric_columns,
            num_dimensions,
            nodes: Vec::new(),
            dictionaries,
            metric_specs,
        };
        Ok((builder, total_rows))
    }

    fn pack_dimensions(&mut self) -> Result<Vec<BitPackedColumn>> {
        // Build bit-packed dimension columns.
        let mut packed_bytes = 0;
        for (dictionary, column) in self.dictionaries.iter().zip(&self.dim_columns) {
            build_memory::add(
                &mut packed_bytes,
                build_memory::slots(
                    column.len(),
                    usize::from(bits_for_cardinality(dictionary.len())),
                )?
                .div_ceil(8),
            )?;
        }
        self.admit(packed_bytes)?;
        let dim_columns: Vec<BitPackedColumn> = (0..self.num_dimensions)
            .map(|d| {
                let cardinality = self.dictionaries[d].len();
                let bit_width = bits_for_cardinality(cardinality);
                let values = &self.dim_columns[d];

                let num_values = values.len();
                let total_bits = num_values * bit_width as usize;
                let num_bytes = total_bits.div_ceil(8);
                let mut buf = vec![0u8; num_bytes];
                #[allow(clippy::cast_possible_truncation)]
                let star_encoded = cardinality as u32;

                for (i, &val) in values.iter().enumerate() {
                    #[allow(clippy::cast_sign_loss)]
                    let encoded = if val < 0 { star_encoded } else { val as u32 };
                    let bit_offset = i * bit_width as usize;
                    super::format::pack_bits(&mut buf, bit_offset, encoded, bit_width);
                }

                BitPackedColumn {
                    data: buf,
                    bit_width,
                    cardinality,
                }
            })
            .collect();
        Ok(dim_columns)
    }

    fn admit(&mut self, bytes: usize) -> Result<()> {
        if let Some(reservation) = self.memory.reserve(bytes)? {
            self.reservations.push(reservation);
        }
        Ok(())
    }

    fn admit_nodes(&mut self, additional: usize) -> Result<()> {
        let needed = self
            .nodes
            .len()
            .checked_add(additional)
            .context("star-tree node count overflow")?;
        ensure!(
            i32::try_from(needed).is_ok(),
            "star-tree node count exceeds i32 address space"
        );
        if needed > self.nodes.capacity() {
            let capacity = build_memory::capacity(self.nodes.capacity(), needed);
            let _replacement = self.memory.reserve(build_memory::slots(
                self.nodes.capacity(),
                std::mem::size_of::<StarTreeNode>(),
            )?)?;
            self.admit(build_memory::slots(
                capacity - self.nodes.capacity(),
                std::mem::size_of::<StarTreeNode>(),
            )?)?;
            self.nodes
                .try_reserve_exact(capacity - self.nodes.len())
                .context("allocate admitted star-tree nodes")?;
        }
        Ok(())
    }

    fn admit_documents(&mut self, additional: usize, binary_bytes: usize) -> Result<()> {
        let mut bytes = binary_bytes;
        let mut replacement_bytes = 0;
        for column in &self.dim_columns {
            let needed = column
                .len()
                .checked_add(additional)
                .context("star-tree document count overflow")?;
            ensure!(
                i32::try_from(needed).is_ok(),
                "star-tree document count exceeds i32 address space"
            );
            let capacity = build_memory::capacity(column.capacity(), needed);
            if capacity > column.capacity() {
                build_memory::add(
                    &mut replacement_bytes,
                    build_memory::slots(column.capacity(), std::mem::size_of::<i32>())?,
                )?;
            }
            build_memory::add(
                &mut bytes,
                build_memory::slots(capacity - column.capacity(), std::mem::size_of::<i32>())?,
            )?;
        }
        for column in &self.metric_columns {
            let needed = column
                .len()
                .checked_add(additional)
                .context("star-tree document count overflow")?;
            let capacity = build_memory::capacity(column.capacity(), needed);
            if capacity > column.capacity() {
                build_memory::add(
                    &mut replacement_bytes,
                    build_memory::slots(column.capacity(), std::mem::size_of::<MetricValue>())?,
                )?;
            }
            build_memory::add(
                &mut bytes,
                build_memory::slots(
                    capacity - column.capacity(),
                    std::mem::size_of::<MetricValue>(),
                )?,
            )?;
        }
        let _replacement = self.memory.reserve(replacement_bytes)?;
        self.admit(bytes)?;
        for column in &mut self.dim_columns {
            let capacity = build_memory::capacity(column.capacity(), column.len() + additional);
            column
                .try_reserve_exact(capacity - column.len())
                .context("allocate admitted dimension documents")?;
        }
        for column in &mut self.metric_columns {
            let capacity = build_memory::capacity(column.capacity(), column.len() + additional);
            column
                .try_reserve_exact(capacity - column.len())
                .context("allocate admitted metric documents")?;
        }
        Ok(())
    }

    /// Phase 2: Recursively build the tree by splitting on dimensions.
    #[allow(clippy::cast_sign_loss)]
    fn build_tree(
        &mut self,
        node_idx: usize,
        start_doc: i32,
        end_doc: i32,
        dimension_level: usize,
    ) -> Result<()> {
        if dimension_level >= self.num_dimensions {
            return Ok(()); // Leaf level reached.
        }

        // Group records by the current dimension value.
        let group_rows =
            usize::try_from(end_doc - start_doc).context("invalid star-tree group range")?;
        let _groups_reservation = self.memory.reserve(build_memory::slots(
            group_rows,
            std::mem::size_of::<(i32, i32, i32)>(),
        )?)?;
        let groups = self.group_by_dimension(start_doc, end_doc, dimension_level);

        if groups.is_empty() {
            return Ok(());
        }

        // Create one child node per distinct dimension value.
        let first_child_idx = self.nodes.len();
        self.admit_nodes(groups.len() + usize::from(groups.len() > 1))?;

        for &(dim_value, group_start, group_end) in &groups {
            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            let child = StarTreeNode {
                dimension_id: dimension_level as i32,
                dimension_value: dim_value,
                start_doc_id: group_start,
                end_doc_id: group_end,
                aggregated_doc_id: -1,
                first_child_id: -1,
                last_child_id: -1,
            };
            self.nodes.push(child);
        }

        // Create star node if there are multiple children.
        if groups.len() > 1 {
            let star_range = self.create_star_node(start_doc, end_doc, dimension_level)?;

            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            let star_child = StarTreeNode {
                dimension_id: dimension_level as i32,
                dimension_value: STAR_VALUE,
                start_doc_id: star_range.0,
                end_doc_id: star_range.1,
                aggregated_doc_id: -1,
                first_child_id: -1,
                last_child_id: -1,
            };
            self.nodes.push(star_child);
        }

        let last_child_idx = self.nodes.len();

        // Update parent node's child pointers.
        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        {
            self.nodes[node_idx].first_child_id = first_child_idx as i32;
            self.nodes[node_idx].last_child_id = last_child_idx as i32;
        }

        // Recurse into children that exceed max_leaf_records.
        // We iterate by index because we need the node indices, and new nodes
        // may be appended during recursion (for grandchildren/star nodes).
        for child_idx in first_child_idx..last_child_idx {
            let child_start = self.nodes[child_idx].start_doc_id;
            let child_end = self.nodes[child_idx].end_doc_id;
            let record_count = (child_end - child_start) as usize;

            if record_count > self.config.max_leaf_records {
                self.build_tree(child_idx, child_start, child_end, dimension_level + 1)?;
            }
        }

        Ok(())
    }

    /// Group records in `[start_doc..end_doc)` by the value at the given
    /// dimension level. Returns `(dim_value, group_start, group_end)` tuples.
    ///
    /// The records are already sorted by all dimensions, so groups are
    /// contiguous.
    #[allow(clippy::cast_sign_loss, clippy::needless_range_loop)]
    fn group_by_dimension(
        &self,
        start_doc: i32,
        end_doc: i32,
        dimension_level: usize,
    ) -> Vec<(i32, i32, i32)> {
        let dim_col = &self.dim_columns[dimension_level];
        let mut groups = Vec::with_capacity(end_doc.saturating_sub(start_doc) as usize);

        let start = start_doc as usize;
        let end = end_doc as usize;

        if start >= end {
            return groups;
        }

        let mut group_start = start;
        let mut current_value = dim_col[group_start];

        for row in (start + 1)..end {
            if dim_col[row] != current_value {
                #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
                {
                    groups.push((current_value, group_start as i32, row as i32));
                }
                group_start = row;
                current_value = dim_col[row];
            }
        }

        // Push the last group.
        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        {
            groups.push((current_value, group_start as i32, end as i32));
        }

        groups
    }

    /// Create a star node by copying records `[start_doc..end_doc)`, setting
    /// the current dimension to `STAR_VALUE`, re-sorting by remaining
    /// dimensions, re-aggregating identical rows, and appending to the
    /// document table.
    ///
    /// Returns `(new_start_doc, new_end_doc)` for the appended star records.
    #[allow(clippy::cast_sign_loss)]
    fn create_star_node(
        &mut self,
        start_doc: i32,
        end_doc: i32,
        dimension_level: usize,
    ) -> Result<(i32, i32)> {
        let start = start_doc as usize;
        let end = end_doc as usize;

        // Copy the range of rows.
        let num_rows = end - start;
        let copied_bytes =
            build_memory::document_bytes(self.num_dimensions, self.metric_columns.len(), num_rows)?
                .checked_add(build_memory::binary_bytes(
                    &self.metric_columns,
                    start,
                    end,
                )?)
                .context("star node copy size overflow")?;
        // Copies, reordered columns and aggregate output coexist. Each is
        // bounded by this range, not by all previously generated documents.
        let _copies = self.memory.reserve(copied_bytes)?;
        let _reorder = self.memory.reserve(copied_bytes)?;
        let _aggregate = self.memory.reserve(copied_bytes)?;
        let maximum_sketch = self
            .metric_columns
            .iter()
            .flat_map(|column| &column[start..end])
            .filter_map(|value| match value {
                MetricValue::Binary(value) => Some(value.len()),
                _ => None,
            })
            .max()
            .unwrap_or(0);
        let _hll = self
            .memory
            .reserve(build_memory::slots(maximum_sketch, 2)?)?;
        let index_bytes = build_memory::slots(
            num_rows,
            std::mem::size_of::<usize>() + std::mem::size_of::<u32>(),
        )?;
        let dimension_sort_bytes =
            build_memory::slots(num_rows, self.num_dimensions * std::mem::size_of::<i32>())?;
        let _sort = self.memory.reserve(
            index_bytes
                .checked_add(dimension_sort_bytes)
                .context("star node sort size overflow")?,
        )?;
        let mut copied_dims: Vec<Vec<i32>> = self
            .dim_columns
            .iter()
            .map(|col| col[start..end].to_vec())
            .collect();
        let mut copied_metrics: Vec<Vec<MetricValue>> = self
            .metric_columns
            .iter()
            .map(|col| col[start..end].to_vec())
            .collect();

        // Set the current dimension to STAR_VALUE in all copied rows.
        copied_dims[dimension_level].fill(STAR_VALUE);

        // Sort by remaining dimensions (all dimensions after the current one).
        // The current dimension is now all STAR_VALUE so it won't differentiate,
        // but we sort by all dimensions for correctness.
        let sort_indices = sort_rows_by_dimensions(&copied_dims, num_rows);
        apply_sort_order_dims(&mut copied_dims, &sort_indices);
        apply_sort_order_metrics(&mut copied_metrics, &sort_indices);

        // Re-aggregate consecutive identical rows.
        let (agg_dims, agg_metrics) = aggregate_consecutive_rows(
            &copied_dims,
            &copied_metrics,
            &self.metric_specs,
            self.num_dimensions,
        )?;
        self.admit_documents(
            agg_dims[0].len(),
            build_memory::binary_bytes(&agg_metrics, 0, agg_dims[0].len())?,
        )?;

        // Append the aggregated rows to the document table.
        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        let new_start = self.dim_columns[0].len() as i32;

        for (d, agg_dim) in self.dim_columns.iter_mut().zip(&agg_dims) {
            d.extend_from_slice(agg_dim);
        }
        for (m, agg_met) in self.metric_columns.iter_mut().zip(&agg_metrics) {
            m.extend_from_slice(agg_met);
        }

        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        let new_end = self.dim_columns[0].len() as i32;

        Ok((new_start, new_end))
    }

    /// Phase 3: Create aggregated documents for each node (bottom-up).
    ///
    /// Returns the `aggregated_doc_id` assigned to the given node.
    #[allow(clippy::cast_sign_loss)]
    fn create_aggregated_docs(&mut self, node_idx: usize) -> Result<i32> {
        let first_child = self.nodes[node_idx].first_child_id;
        let last_child = self.nodes[node_idx].last_child_id;

        let is_leaf = first_child == -1;

        if is_leaf {
            // Leaf node: aggregate all records in [start_doc..end_doc).
            let start = self.nodes[node_idx].start_doc_id;
            let end = self.nodes[node_idx].end_doc_id;
            let agg_doc_id = self.create_single_aggregate(start, end)?;
            self.nodes[node_idx].aggregated_doc_id = agg_doc_id;
            return Ok(agg_doc_id);
        }

        // Internal node: first recurse into all children.
        let child_range = first_child as usize..last_child as usize;
        let _child_indices = self.memory.reserve(build_memory::slots(
            child_range.len(),
            std::mem::size_of::<usize>() + std::mem::size_of::<i32>(),
        )?)?;
        let child_indices: Vec<usize> = child_range.collect();

        for &child_idx in &child_indices {
            self.create_aggregated_docs(child_idx)?;
        }

        // Find the star child (if any).
        let star_child_idx = child_indices
            .iter()
            .copied()
            .find(|&idx| self.nodes[idx].dimension_value == STAR_VALUE);

        if let Some(star_idx) = star_child_idx {
            // Use the star child's aggregated doc as this node's aggregated doc.
            let agg_doc_id = self.nodes[star_idx].aggregated_doc_id;
            self.nodes[node_idx].aggregated_doc_id = agg_doc_id;
            Ok(agg_doc_id)
        } else {
            // No star child — aggregate all children's aggregated docs.
            let child_agg_doc_ids: Vec<i32> = child_indices
                .iter()
                .map(|&idx| self.nodes[idx].aggregated_doc_id)
                .collect();

            let agg_doc_id = self.create_aggregate_from_docs(&child_agg_doc_ids)?;
            self.nodes[node_idx].aggregated_doc_id = agg_doc_id;
            Ok(agg_doc_id)
        }
    }

    /// Aggregate all records in `[start_doc..end_doc)` into a single row
    /// and append it to the document table. Returns the new doc ID.
    #[allow(clippy::cast_sign_loss)]
    fn create_single_aggregate(&mut self, start_doc: i32, end_doc: i32) -> Result<i32> {
        let start = start_doc as usize;
        let end = end_doc as usize;

        if start >= end {
            bail!("cannot aggregate empty range [{start_doc}..{end_doc})");
        }
        let binary_bytes = self
            .metric_columns
            .iter()
            .try_fold(0usize, |bytes, column| {
                let payload = match &column[start] {
                    MetricValue::Binary(value) => value.len(),
                    _ => 0,
                };
                bytes
                    .checked_add(payload)
                    .context("star-tree aggregate payload overflow")
            })?;
        self.admit_documents(1, binary_bytes)?;
        let temporary_bytes =
            build_memory::document_bytes(self.num_dimensions, self.metric_specs.len(), 1)?;
        let _aggregate = self.memory.reserve(
            temporary_bytes
                .checked_add(binary_bytes)
                .and_then(|bytes| bytes.checked_add(binary_bytes))
                .context("star-tree aggregate scratch overflow")?,
        )?;

        // Dimension values: use STAR_VALUE for dimensions that vary, or the
        // single value if all rows agree. For the aggregated doc, we use the
        // values from the first row (they represent the most-specific dimension
        // combination at this node level).
        let mut dim_values: Vec<i32> = Vec::with_capacity(self.num_dimensions);
        for d in 0..self.num_dimensions {
            dim_values.push(self.dim_columns[d][start]);
        }

        // Aggregate metrics across the range.
        let mut metric_values: Vec<MetricValue> = Vec::with_capacity(self.metric_specs.len());

        for (m_idx, (_col_name, func)) in self.metric_specs.iter().enumerate() {
            let agg = aggregate_metric_range(&self.metric_columns[m_idx], start, end, *func)?;
            metric_values.push(agg);
        }

        // Append the single aggregated row.
        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        let new_doc_id = self.dim_columns[0].len() as i32;

        for (d, &val) in self.dim_columns.iter_mut().zip(&dim_values) {
            d.push(val);
        }
        for (m, val) in self.metric_columns.iter_mut().zip(metric_values) {
            m.push(val);
        }

        Ok(new_doc_id)
    }

    /// Aggregate specific document IDs (not a contiguous range) into a single
    /// row. Used to combine children's aggregated docs when there is no star
    /// child.
    #[allow(clippy::cast_sign_loss)]
    fn create_aggregate_from_docs(&mut self, doc_ids: &[i32]) -> Result<i32> {
        if doc_ids.is_empty() {
            bail!("cannot aggregate empty doc list");
        }

        // Dimension values from the first doc.
        let first = doc_ids[0] as usize;
        let binary_bytes = self
            .metric_columns
            .iter()
            .try_fold(0usize, |bytes, column| {
                let payload = match &column[first] {
                    MetricValue::Binary(value) => value.len(),
                    _ => 0,
                };
                bytes
                    .checked_add(payload)
                    .context("star-tree aggregate payload overflow")
            })?;
        self.admit_documents(1, binary_bytes)?;
        let temporary_bytes =
            build_memory::document_bytes(self.num_dimensions, self.metric_specs.len(), 1)?;
        let _aggregate = self.memory.reserve(
            temporary_bytes
                .checked_add(binary_bytes)
                .and_then(|bytes| bytes.checked_add(binary_bytes))
                .context("star-tree aggregate scratch overflow")?,
        )?;
        let mut dim_values: Vec<i32> = Vec::with_capacity(self.num_dimensions);
        for d in 0..self.num_dimensions {
            dim_values.push(self.dim_columns[d][first]);
        }

        // Aggregate metrics across the listed docs.
        let mut metric_values: Vec<MetricValue> = Vec::with_capacity(self.metric_specs.len());

        for (m_idx, (_col_name, func)) in self.metric_specs.iter().enumerate() {
            let agg = aggregate_metric_docs(&self.metric_columns[m_idx], doc_ids, *func)?;
            metric_values.push(agg);
        }

        // Append.
        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        let new_doc_id = self.dim_columns[0].len() as i32;

        for (d, &val) in self.dim_columns.iter_mut().zip(&dim_values) {
            d.push(val);
        }
        for (m, val) in self.metric_columns.iter_mut().zip(metric_values) {
            m.push(val);
        }

        Ok(new_doc_id)
    }
}

// ─── Helper functions ────────────────────────────────────────────────────

/// Derive `(column_name, function)` pairs from the schema's metric columns.
///
/// Metric column names follow the `{column}_{FUNCTION}` convention from
/// `sort_and_aggregate` (e.g. `revenue_SUM`, `*_COUNT`).
fn derive_metric_specs(
    schema: &SchemaRef,
    num_dimensions: usize,
    config: &StarTreeConfig,
) -> Result<Vec<(String, AggregationFunction)>> {
    let mut specs = Vec::new();

    for metric_agg in &config.metric_aggregations {
        for &func in &metric_agg.functions {
            let func_str = match func {
                AggregationFunction::Sum => "SUM",
                AggregationFunction::Count => "COUNT",
                AggregationFunction::Min => "MIN",
                AggregationFunction::Max => "MAX",
                AggregationFunction::DistinctCountHll => "DISTINCTCOUNTHLL",
            };
            let expected_name = format!("{}_{func_str}", metric_agg.column);

            // Verify this column exists in the schema.
            let found = (num_dimensions..schema.fields().len())
                .any(|i| schema.field(i).name() == &expected_name);
            if !found {
                bail!("expected metric column '{expected_name}' not found in aggregated schema");
            }

            specs.push((metric_agg.column.clone(), func));
        }
    }

    Ok(specs)
}

/// Column-oriented storage for dimensions (`Int32`) and metrics.
type ColumnStore = (Vec<Vec<i32>>, Vec<Vec<MetricValue>>);

/// Decompose a `RecordBatch` into column-oriented `Vec`s for efficient
/// row-level access and mutation.
fn decompose_batch(batch: &RecordBatch, num_dimensions: usize) -> Result<ColumnStore> {
    let num_rows = batch.num_rows();
    let num_metrics = batch.num_columns() - num_dimensions;

    let mut dim_columns: Vec<Vec<i32>> = Vec::with_capacity(num_dimensions);
    for d in 0..num_dimensions {
        let col = batch
            .column(d)
            .as_any()
            .downcast_ref::<Int32Array>()
            .with_context(|| {
                format!(
                    "dimension column {} should be Int32 after sort_and_aggregate",
                    batch.schema().field(d).name()
                )
            })?;

        let mut values = Vec::with_capacity(num_rows);
        for i in 0..num_rows {
            values.push(col.value(i));
        }
        dim_columns.push(values);
    }

    let schema = batch.schema();
    let mut metric_columns: Vec<Vec<MetricValue>> = Vec::with_capacity(num_metrics);
    for m in 0..num_metrics {
        let col_idx = num_dimensions + m;
        let field = schema.field(col_idx);
        let array = batch.column(col_idx);

        let mut values = Vec::with_capacity(num_rows);
        match field.data_type() {
            DataType::Int64 => {
                let col = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .with_context(|| format!("metric column '{}' should be Int64", field.name()))?;
                for i in 0..num_rows {
                    values.push(MetricValue::Int64(col.value(i)));
                }
            }
            DataType::Float64 => {
                let col = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .with_context(|| {
                        format!("metric column '{}' should be Float64", field.name())
                    })?;
                for i in 0..num_rows {
                    values.push(MetricValue::Float64(col.value(i)));
                }
            }
            DataType::Binary => {
                let col = array
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .with_context(|| {
                        format!("metric column '{}' should be Binary", field.name())
                    })?;
                for i in 0..num_rows {
                    values.push(MetricValue::Binary(col.value(i).to_vec()));
                }
            }
            other => {
                bail!(
                    "metric column '{}' has unexpected type {other} \
                     (expected Int64, Float64, or Binary)",
                    field.name()
                );
            }
        }
        metric_columns.push(values);
    }

    Ok((dim_columns, metric_columns))
}

/// Sort rows by all dimension columns (ascending). Returns the sort indices.
fn sort_rows_by_dimensions(dim_columns: &[Vec<i32>], num_rows: usize) -> Vec<usize> {
    let mut result: Vec<usize> = (0..num_rows).collect();
    result.sort_unstable_by(|left, right| {
        dim_columns
            .iter()
            .map(|column| column[*left].cmp(&column[*right]))
            .find(|ordering| *ordering != std::cmp::Ordering::Equal)
            .unwrap_or_else(|| left.cmp(right))
    });
    result
}

/// Apply a sort permutation to dimension columns (in-place).
fn apply_sort_order_dims(dim_columns: &mut [Vec<i32>], indices: &[usize]) {
    for col in dim_columns.iter_mut() {
        let sorted: Vec<i32> = indices.iter().map(|&i| col[i]).collect();
        *col = sorted;
    }
}

/// Apply a sort permutation to metric columns (in-place).
fn apply_sort_order_metrics(metric_columns: &mut [Vec<MetricValue>], indices: &[usize]) {
    for col in metric_columns.iter_mut() {
        let sorted: Vec<MetricValue> = indices.iter().map(|&i| col[i].clone()).collect();
        *col = sorted;
    }
}

/// Aggregate consecutive rows with identical dimension values.
///
/// Returns new `(dim_columns, metric_columns)` with merged rows.
fn aggregate_consecutive_rows(
    dim_columns: &[Vec<i32>],
    metric_columns: &[Vec<MetricValue>],
    metric_specs: &[(String, AggregationFunction)],
    num_dimensions: usize,
) -> Result<AggregatedColumns> {
    let num_rows = dim_columns[0].len();
    let num_metrics = metric_columns.len();

    let mut out_dims: Vec<Vec<i32>> = (0..num_dimensions)
        .map(|_| Vec::with_capacity(num_rows))
        .collect();
    let mut out_metrics: Vec<Vec<MetricValue>> = (0..num_metrics)
        .map(|_| Vec::with_capacity(num_rows))
        .collect();

    if num_rows == 0 {
        return Ok((out_dims, out_metrics));
    }

    let mut group_start = 0;
    while group_start < num_rows {
        // Find end of group (consecutive rows with same dimension values).
        let mut group_end = group_start + 1;
        while group_end < num_rows && dims_equal(dim_columns, group_start, group_end) {
            group_end += 1;
        }

        // Record dimension values from the first row.
        for (d, out_dim) in out_dims.iter_mut().enumerate() {
            out_dim.push(dim_columns[d][group_start]);
        }

        // Aggregate metrics across the group.
        for (m_idx, (_col_name, func)) in metric_specs.iter().enumerate() {
            let agg =
                aggregate_metric_range(&metric_columns[m_idx], group_start, group_end, *func)?;
            out_metrics[m_idx].push(agg);
        }

        group_start = group_end;
    }

    Ok((out_dims, out_metrics))
}

/// Check if two rows have identical dimension values across all columns.
fn dims_equal(dim_columns: &[Vec<i32>], row_a: usize, row_b: usize) -> bool {
    dim_columns.iter().all(|col| col[row_a] == col[row_b])
}

/// Aggregate a contiguous range of metric values `[start..end)`.
/// Accumulate metric values at given indices with the specified function.
fn accumulate_metric_values(
    values: &[MetricValue],
    indices: impl Iterator<Item = usize>,
    func: AggregationFunction,
) -> Result<MetricValue> {
    match values.first().context("empty metric values slice")? {
        MetricValue::Int64(_) => {
            let mut acc = match func {
                AggregationFunction::Sum | AggregationFunction::Count => 0i64,
                AggregationFunction::Min => i64::MAX,
                AggregationFunction::Max => i64::MIN,
                AggregationFunction::DistinctCountHll => {
                    unreachable!("HLL metrics are always Binary")
                }
            };
            for idx in indices {
                let MetricValue::Int64(v) = values[idx] else {
                    bail!("type mismatch: expected Int64 metric value at index {idx}");
                };
                match func {
                    AggregationFunction::Sum | AggregationFunction::Count => acc += v,
                    AggregationFunction::Min => {
                        if v < acc {
                            acc = v;
                        }
                    }
                    AggregationFunction::Max => {
                        if v > acc {
                            acc = v;
                        }
                    }
                    AggregationFunction::DistinctCountHll => {
                        unreachable!("HLL metrics are always Binary")
                    }
                }
            }
            Ok(MetricValue::Int64(acc))
        }
        MetricValue::Float64(_) => {
            let mut acc = match func {
                AggregationFunction::Sum | AggregationFunction::Count => 0.0f64,
                AggregationFunction::Min => f64::INFINITY,
                AggregationFunction::Max => f64::NEG_INFINITY,
                AggregationFunction::DistinctCountHll => {
                    unreachable!("HLL metrics are always Binary")
                }
            };
            for idx in indices {
                let MetricValue::Float64(v) = values[idx] else {
                    bail!("type mismatch: expected Float64 metric value at index {idx}");
                };
                match func {
                    AggregationFunction::Sum | AggregationFunction::Count => acc += v,
                    AggregationFunction::Min => {
                        if v < acc {
                            acc = v;
                        }
                    }
                    AggregationFunction::Max => {
                        if v > acc {
                            acc = v;
                        }
                    }
                    AggregationFunction::DistinctCountHll => {
                        unreachable!("HLL metrics are always Binary")
                    }
                }
            }
            Ok(MetricValue::Float64(acc))
        }
        MetricValue::Binary(_) => {
            // Binary metric values are HLL sketches — merge them.
            let mut merged: Option<HyperLogLog> = None;
            for idx in indices {
                let MetricValue::Binary(ref bytes) = values[idx] else {
                    bail!("type mismatch: expected Binary metric value at index {idx}");
                };
                let sketch = HyperLogLog::deserialize(bytes)
                    .context("failed to deserialize HLL sketch during accumulation")?;
                match &mut merged {
                    None => merged = Some(sketch),
                    Some(m) => m
                        .merge(&sketch)
                        .context("failed to merge HLL sketches during accumulation")?,
                }
            }
            let result = merged.context("no values to merge for Binary metric")?;
            Ok(MetricValue::Binary(result.serialize()))
        }
    }
}

/// Aggregate a contiguous range of metric values `[start..end)`.
fn aggregate_metric_range(
    values: &[MetricValue],
    start: usize,
    end: usize,
    func: AggregationFunction,
) -> Result<MetricValue> {
    accumulate_metric_values(values, start..end, func)
}

/// Aggregate metric values at specific document IDs (non-contiguous).
#[allow(clippy::cast_sign_loss)]
fn aggregate_metric_docs(
    values: &[MetricValue],
    doc_ids: &[i32],
    func: AggregationFunction,
) -> Result<MetricValue> {
    accumulate_metric_values(values, doc_ids.iter().map(|&id| id as usize), func)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    use crate::star_tree::dictionary::STAR_VALUE;

    fn managed_metric_fixture(
        pool: Arc<SharedCacheMemoryPool>,
        claimed_decoded: u32,
    ) -> (tempfile::NamedTempFile, FileMetricReader) {
        use std::io::Write;
        let raw = 42i64.to_le_bytes();
        let compressed = lz4_flex::compress(&raw);
        let mut file = tempfile::NamedTempFile::new().expect("metric file");
        file.write_all(&compressed)
            .expect("write compressed fixture");
        let columns = vec![MetricColumnMeta {
            tag: METRIC_TAG_INT64,
            base_offset: 0,
            chunks: vec![ChunkEntry {
                compressed_offset: 0,
                compressed_len: u32::try_from(compressed.len()).expect("fixture extent"),
                uncompressed_len: claimed_decoded,
            }],
        }];
        let reader = FileMetricReader::new_with_memory(
            file.reopen().expect("immutable metric reader"),
            columns,
            Some(pool),
        );
        (file, reader)
    }

    #[test]
    fn metric_chunk_charge_survives_reader_drop_and_idle_chunk_can_be_reclaimed() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1024 * 1024));
        let (_file, reader) = managed_metric_fixture(pool.clone(), 8);
        let chunk = reader.get_chunk(0, 0).expect("admitted metric chunk");
        let bytes = chunk._allocation.reserved_bytes();
        assert!(bytes >= chunk.len());
        assert_eq!(
            FileMetricReader::read_i64_from_chunk(&chunk, 0).expect("metric value"),
            42
        );
        assert!(!reader.chunk_cache.lock().expect("cache lock").reclaim_one());
        drop(reader);
        assert_eq!(pool.snapshot().metadata_bytes, bytes);
        assert_eq!(
            FileMetricReader::read_i64_from_chunk(&chunk, 0).expect("pinned metric value"),
            42
        );
        drop(chunk);
        assert_eq!(pool.snapshot().metadata_bytes, 0);

        let (_file, reader) = managed_metric_fixture(pool.clone(), 8);
        drop(reader.get_chunk(0, 0).expect("cache chunk"));
        let before = pool.snapshot().metadata_bytes;
        assert!(reader.chunk_cache.lock().expect("cache lock").reclaim_one());
        assert!(pool.snapshot().metadata_bytes < before);
        drop(reader);
        assert_eq!(pool.snapshot().metadata_bytes, 0);
    }

    #[test]
    fn oversized_metric_header_is_denied_before_decompression_and_releases_scratch() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1024));
        let (_file, reader) = managed_metric_fixture(pool.clone(), u32::MAX);
        let error = reader.get_chunk(0, 0).expect_err("header admission denied");
        assert!(error.chain().any(|cause| matches!(
            cause.downcast_ref::<datafusion::common::DataFusionError>(),
            Some(datafusion::common::DataFusionError::ResourcesExhausted(_))
        )));
        assert_eq!(pool.snapshot().metadata_bytes, 0);
    }

    #[tokio::test]
    async fn worker_budget_retains_index_allocations_and_releases_on_failure() {
        use crate::cache_memory_pool::SharedCacheMemoryPool;
        use crate::ingestion::seal_resources::SealLimiter;

        let batch = make_batch(
            &["US", "US", "CA", "CA"],
            &["A", "B", "C", "D"],
            &[1, 2, 3, 4],
        );
        let mut config = simple_config();
        config.max_leaf_records = 1;
        let pool = Arc::new(SharedCacheMemoryPool::new(1024 * 1024));
        let limiter = SealLimiter::with_memory(1, Arc::clone(&pool)).unwrap();
        let (index, reservations) = limiter
            .run("events", async {
                StarTreeBuilder::build_with_memory(&[batch.clone()], &config, SealMemory::current())
            })
            .await
            .unwrap();
        assert!(
            index.num_docs > batch.num_rows(),
            "fixture must exercise recursive aggregate expansion"
        );
        assert!(
            pool.snapshot().seal_scratch_bytes > 0,
            "built index allocations stay admitted until their owner releases them"
        );
        drop(index);
        drop(reservations);
        assert_eq!(pool.snapshot().total_bytes, 0);

        let denied_pool = Arc::new(SharedCacheMemoryPool::new(1));
        let denied = SealLimiter::with_memory(1, Arc::clone(&denied_pool)).unwrap();
        let result = denied
            .run("events", async {
                StarTreeBuilder::build_with_memory(&[batch], &config, SealMemory::current())
            })
            .await;
        assert!(
            result.is_err(),
            "an indivisible build must fail admission before allocating"
        );
        assert_eq!(
            denied_pool.snapshot().total_bytes,
            0,
            "error releases every grant"
        );
    }

    // ─── Test helpers ────────────────────────────────────────────────────

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("population", DataType::Int64, false),
        ]))
    }

    fn make_batch(countries: &[&str], cities: &[&str], populations: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(StringArray::from(countries.to_vec())),
                Arc::new(StringArray::from(cities.to_vec())),
                Arc::new(Int64Array::from(populations.to_vec())),
            ],
        )
        .expect("test batch should be valid")
    }

    fn simple_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        }
    }

    /// Helper: find a child node by its dimension_value.
    fn find_child<'a>(
        nodes: &'a [StarTreeNode],
        parent_idx: usize,
        dim_value: i32,
    ) -> Option<(usize, &'a StarTreeNode)> {
        let parent = &nodes[parent_idx];
        if parent.first_child_id == -1 {
            return None;
        }
        let first = parent.first_child_id as usize;
        let last = parent.last_child_id as usize;
        for idx in first..last {
            if nodes[idx].dimension_value == dim_value {
                return Some((idx, &nodes[idx]));
            }
        }
        None
    }

    /// Helper: get a metric value (Int64) from a specific row via the metric store.
    fn get_i64_metric(index: &StarTreeIndex, row: usize, col_offset: usize) -> i64 {
        index
            .metric_store
            .read_i64(col_offset, row)
            .expect("should read i64 metric")
    }

    // ─── Acceptance test: cities with country/city dimensions ─────────

    #[test]
    fn builds_tree_from_city_data() {
        // Data: 3 countries, multiple cities per country.
        //   US: NYC (8_000_000), LA (4_000_000), Chicago (2_700_000)
        //   DE: Berlin (3_700_000), Munich (1_500_000)
        //   JP: Tokyo (14_000_000)
        let batch = make_batch(
            &["US", "US", "US", "DE", "DE", "JP"],
            &["NYC", "LA", "Chicago", "Berlin", "Munich", "Tokyo"],
            &[
                8_000_000, 4_000_000, 2_700_000, 3_700_000, 1_500_000, 14_000_000,
            ],
        );

        let config = simple_config();
        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        // Root node should be node 0.
        let root = &index.nodes[0];
        assert_eq!(root.dimension_id, -1, "root dimension_id should be -1");
        assert_eq!(
            root.dimension_value, -1,
            "root dimension_value should be -1"
        );
        assert_ne!(root.first_child_id, -1, "root should have children");

        // Root should have children: one per country + star node.
        let num_children = (root.last_child_id - root.first_child_id) as usize;
        // 3 countries + 1 star = 4 children
        assert_eq!(
            num_children, 4,
            "root should have 4 children (3 countries + star), got {num_children}"
        );

        // Verify country children exist.
        let de_dict_id = index.dictionaries[0]
            .encode("DE")
            .expect("DE should be in dictionary");
        let jp_dict_id = index.dictionaries[0]
            .encode("JP")
            .expect("JP should be in dictionary");
        let us_dict_id = index.dictionaries[0]
            .encode("US")
            .expect("US should be in dictionary");

        let (_, de_node) = find_child(&index.nodes, 0, de_dict_id).expect("DE child should exist");
        let (_, jp_node) = find_child(&index.nodes, 0, jp_dict_id).expect("JP child should exist");
        let (_, us_node) = find_child(&index.nodes, 0, us_dict_id).expect("US child should exist");
        let (_, star_node) =
            find_child(&index.nodes, 0, STAR_VALUE).expect("star child should exist");

        // Verify dimension_id is 0 (country level) for all root children.
        assert_eq!(de_node.dimension_id, 0);
        assert_eq!(jp_node.dimension_id, 0);
        assert_eq!(us_node.dimension_id, 0);
        assert_eq!(star_node.dimension_id, 0);

        // Verify record counts per country:
        // DE: 2 cities (Berlin, Munich)
        assert_eq!(
            de_node.end_doc_id - de_node.start_doc_id,
            2,
            "DE should have 2 records"
        );
        // JP: 1 city (Tokyo)
        assert_eq!(
            jp_node.end_doc_id - jp_node.start_doc_id,
            1,
            "JP should have 1 record"
        );
        // US: 3 cities (Chicago, LA, NYC)
        assert_eq!(
            us_node.end_doc_id - us_node.start_doc_id,
            3,
            "US should have 3 records"
        );

        // Verify aggregated docs have correct pre-computed values.
        // Total population = 8M + 4M + 2.7M + 3.7M + 1.5M + 14M = 33,900,000
        let root_agg_id = root.aggregated_doc_id;
        assert_ne!(root_agg_id, -1, "root should have an aggregated doc");
        let root_pop = get_i64_metric(&index, root_agg_id as usize, 0);
        assert_eq!(
            root_pop, 33_900_000,
            "root aggregated population should be 33,900,000, got {root_pop}"
        );

        // DE aggregated: 3,700,000 + 1,500,000 = 5,200,000
        let de_agg_id = de_node.aggregated_doc_id;
        assert_ne!(de_agg_id, -1, "DE should have an aggregated doc");
        let de_pop = get_i64_metric(&index, de_agg_id as usize, 0);
        assert_eq!(
            de_pop, 5_200_000,
            "DE aggregated population should be 5,200,000, got {de_pop}"
        );

        // JP aggregated: 14,000,000
        let jp_agg_id = jp_node.aggregated_doc_id;
        let jp_pop = get_i64_metric(&index, jp_agg_id as usize, 0);
        assert_eq!(
            jp_pop, 14_000_000,
            "JP aggregated population should be 14,000,000"
        );

        // US aggregated: 8M + 4M + 2.7M = 14,700,000
        let us_agg_id = us_node.aggregated_doc_id;
        let us_pop = get_i64_metric(&index, us_agg_id as usize, 0);
        assert_eq!(
            us_pop, 14_700_000,
            "US aggregated population should be 14,700,000, got {us_pop}"
        );
    }

    // ─── Star node structure verification ────────────────────────────

    #[test]
    fn star_node_has_correct_aggregation() {
        let batch = make_batch(
            &["US", "US", "DE"],
            &["NYC", "LA", "Berlin"],
            &[100, 200, 300],
        );

        let config = simple_config();
        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        // Find the star node under root.
        let (_star_idx, star_node) =
            find_child(&index.nodes, 0, STAR_VALUE).expect("star child should exist");

        // Star node should aggregate all rows at this dimension level.
        // The star records should have STAR_VALUE for the country dimension.
        for row in star_node.start_doc_id..star_node.end_doc_id {
            assert_eq!(
                index.dim_columns[0].value(row as usize),
                STAR_VALUE,
                "star node records should have STAR_VALUE for country dimension"
            );
        }

        // Star node's aggregated doc should have population = 100 + 200 + 300 = 600.
        let star_agg_id = star_node.aggregated_doc_id;
        assert_ne!(star_agg_id, -1, "star node should have an aggregated doc");
        let star_pop = get_i64_metric(&index, star_agg_id as usize, 0);
        assert_eq!(
            star_pop, 600,
            "star node aggregated population should be 600, got {star_pop}"
        );
    }

    // ─── max_leaf_records controls tree depth ────────────────────────

    #[test]
    fn max_leaf_records_controls_tree_depth() {
        // With max_leaf_records=1, every node with >1 record should be split
        // further. With max_leaf_records=10000, no splitting beyond country.
        let batch = make_batch(
            &["US", "US", "DE", "DE"],
            &["NYC", "LA", "Berlin", "Munich"],
            &[100, 200, 300, 400],
        );

        // Large threshold: US child has 2 records but 2 <= 10000, so no further split.
        let config_large = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };
        let index_large =
            StarTreeBuilder::build(&[batch.clone()], &config_large).expect("build should succeed");

        // The US and DE nodes should be leaves (no further children).
        let us_dict_id = index_large.dictionaries[0]
            .encode("US")
            .expect("US in dict");
        let (_, us_node_large) =
            find_child(&index_large.nodes, 0, us_dict_id).expect("US child exists");
        assert_eq!(
            us_node_large.first_child_id, -1,
            "US should be a leaf with large max_leaf_records"
        );

        // Small threshold: US child has 2 records and 2 > 1, so it should split.
        let config_small = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };
        let index_small =
            StarTreeBuilder::build(&[batch], &config_small).expect("build should succeed");

        // The US node should have children (split into city level).
        let us_dict_id_s = index_small.dictionaries[0]
            .encode("US")
            .expect("US in dict");
        let (_us_idx, us_node_small) =
            find_child(&index_small.nodes, 0, us_dict_id_s).expect("US child exists");
        assert_ne!(
            us_node_small.first_child_id, -1,
            "US should have children with max_leaf_records=1"
        );

        // US should have city-level children: LA, NYC, + star node (since 2 cities).
        let us_first = us_node_small.first_child_id as usize;
        let us_last = us_node_small.last_child_id as usize;
        let us_num_children = us_last - us_first;
        assert_eq!(
            us_num_children, 3,
            "US should have 3 children (LA, NYC, star) with max_leaf_records=1, got {us_num_children}"
        );

        // Verify city-level children have dimension_id = 1.
        for idx in us_first..us_last {
            assert_eq!(
                index_small.nodes[idx].dimension_id, 1,
                "city-level children should have dimension_id=1"
            );
        }
    }

    // ─── Single dimension ────────────────────────────────────────────

    #[test]
    fn single_dimension_tree() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "DE", "JP"])),
                Arc::new(Int64Array::from(vec![100, 200, 300])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        // Root should have 3 country children + 1 star = 4.
        let root = &index.nodes[0];
        let num_children = (root.last_child_id - root.first_child_id) as usize;
        assert_eq!(num_children, 4, "root should have 4 children");

        // All children should be leaves (only 1 dimension, so no further splits).
        for idx in root.first_child_id as usize..root.last_child_id as usize {
            assert_eq!(
                index.nodes[idx].first_child_id, -1,
                "children of single-dimension tree should be leaves"
            );
        }

        // Root aggregated doc should have total value = 600.
        let root_agg = get_i64_metric(&index, root.aggregated_doc_id as usize, 0);
        assert_eq!(root_agg, 600, "root total should be 600");
    }

    // ─── Multiple aggregation functions ──────────────────────────────

    #[test]
    fn multiple_aggregation_functions() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("revenue", DataType::Float64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE"])),
                Arc::new(Float64Array::from(vec![100.0, 300.0, 200.0])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "revenue".to_owned(),
                    functions: vec![
                        AggregationFunction::Sum,
                        AggregationFunction::Min,
                        AggregationFunction::Max,
                        AggregationFunction::Count,
                    ],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10_000,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        // Check metric_specs.
        assert_eq!(index.metric_specs.len(), 5);
        assert_eq!(
            index.metric_specs[0],
            ("revenue".to_owned(), AggregationFunction::Sum)
        );
        assert_eq!(
            index.metric_specs[1],
            ("revenue".to_owned(), AggregationFunction::Min)
        );
        assert_eq!(
            index.metric_specs[2],
            ("revenue".to_owned(), AggregationFunction::Max)
        );
        assert_eq!(
            index.metric_specs[3],
            ("revenue".to_owned(), AggregationFunction::Count)
        );
        assert_eq!(
            index.metric_specs[4],
            ("*".to_owned(), AggregationFunction::Count)
        );

        // Root aggregated doc:
        // revenue_SUM = 100+300+200 = 600, MIN = 100, MAX = 300, COUNT = 3 (sum of counts)
        // *_COUNT = 3 (sum of counts)
        let root = &index.nodes[0];
        let agg_row = root.aggregated_doc_id as usize;

        // revenue_SUM (Float64) — metric column 0
        let rev_sum = index
            .metric_store
            .read_f64(0, agg_row)
            .expect("read revenue_SUM");
        assert!(
            (rev_sum - 600.0).abs() < f64::EPSILON,
            "root revenue_SUM should be 600.0, got {rev_sum}"
        );

        // revenue_MIN (Float64) — metric column 1
        let rev_min = index
            .metric_store
            .read_f64(1, agg_row)
            .expect("read revenue_MIN");
        assert!(
            (rev_min - 100.0).abs() < f64::EPSILON,
            "root revenue_MIN should be 100.0, got {rev_min}"
        );

        // revenue_MAX (Float64) — metric column 2
        let rev_max = index
            .metric_store
            .read_f64(2, agg_row)
            .expect("read revenue_MAX");
        assert!(
            (rev_max - 300.0).abs() < f64::EPSILON,
            "root revenue_MAX should be 300.0, got {rev_max}"
        );

        // revenue_COUNT (Int64) — metric column 3
        // After sort_and_aggregate, US has count=2, DE has count=1, so star agg = 2+1 = 3
        let rev_count = index
            .metric_store
            .read_i64(3, agg_row)
            .expect("read revenue_COUNT");
        assert_eq!(
            rev_count, 3,
            "root revenue_COUNT should be 3, got {rev_count}"
        );

        // *_COUNT (Int64) — metric column 4
        let star_count = index
            .metric_store
            .read_i64(4, agg_row)
            .expect("read *_COUNT");
        assert_eq!(star_count, 3, "root *_COUNT should be 3, got {star_count}");
    }

    // ─── Node structure invariants ───────────────────────────────────

    #[test]
    fn all_nodes_have_valid_aggregated_doc_id() {
        let batch = make_batch(
            &["US", "US", "DE", "DE", "JP"],
            &["NYC", "LA", "Berlin", "Munich", "Tokyo"],
            &[100, 200, 300, 400, 500],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        let total_docs = index.num_docs;

        for (i, node) in index.nodes.iter().enumerate() {
            assert_ne!(
                node.aggregated_doc_id, -1,
                "node {i} should have an aggregated_doc_id"
            );
            assert!(
                (node.aggregated_doc_id as usize) < total_docs,
                "node {i} aggregated_doc_id {} should be < total docs {total_docs}",
                node.aggregated_doc_id
            );
        }
    }

    #[test]
    fn root_is_always_node_zero() {
        let batch = make_batch(&["US"], &["NYC"], &[100]);
        let config = simple_config();
        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        assert_eq!(index.nodes[0].dimension_id, -1, "node 0 should be root");
        assert_eq!(
            index.nodes[0].dimension_value, -1,
            "root dimension_value should be -1"
        );
    }

    // ─── No star node when single child ──────────────────────────────

    #[test]
    fn no_star_node_when_single_child_at_level() {
        // Only one country = US. No star node needed at country level.
        let batch = make_batch(&["US", "US"], &["NYC", "LA"], &[100, 200]);

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        let root = &index.nodes[0];
        let first = root.first_child_id as usize;
        let last = root.last_child_id as usize;
        let num_children = last - first;

        // Only 1 country, so no star node: just 1 child.
        assert_eq!(
            num_children, 1,
            "single country should produce 1 child (no star), got {num_children}"
        );
        assert_ne!(
            index.nodes[first].dimension_value, STAR_VALUE,
            "the single child should not be a star node"
        );
    }

    // ─── Star node re-aggregation across cities ──────────────────────

    #[test]
    fn star_node_re_aggregates_across_dimension_values() {
        // US has NYC and LA; DE has Berlin and Munich.
        // The star node at country level should aggregate across countries,
        // keeping city grouping. So star records should have:
        //   (*, Berlin) pop=300, (*, LA) pop=200, (*, Munich) pop=400, (*, NYC) pop=100
        let batch = make_batch(
            &["US", "US", "DE", "DE"],
            &["NYC", "LA", "Berlin", "Munich"],
            &[100, 200, 300, 400],
        );

        let config = simple_config();
        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        let (_, star_node) =
            find_child(&index.nodes, 0, STAR_VALUE).expect("star child should exist");

        // Star node records should have STAR_VALUE for country dimension.
        let star_start = star_node.start_doc_id as usize;
        let star_end = star_node.end_doc_id as usize;
        let star_count = star_end - star_start;

        // 4 unique cities, so 4 star records.
        assert_eq!(
            star_count, 4,
            "star node should have 4 records (one per city), got {star_count}"
        );

        for row in star_start..star_end {
            assert_eq!(
                index.dim_columns[0].value(row),
                STAR_VALUE,
                "star record country should be STAR_VALUE"
            );
        }

        // Verify star records are sorted by city and have correct populations.
        // City dict: Berlin=0, LA=1, Munich=2, NYC=3
        let mut star_rows: Vec<(i32, i64)> = (star_start..star_end)
            .map(|r| {
                (
                    index.dim_columns[1].value(r),
                    index.metric_store.read_i64(0, r).expect("read pop"),
                )
            })
            .collect();
        star_rows.sort_by_key(|(city, _)| *city);

        // Berlin=0: pop=300 (only DE,Berlin contributes)
        assert_eq!(star_rows[0], (0, 300), "Berlin star pop should be 300");
        // LA=1: pop=200 (only US,LA contributes)
        assert_eq!(star_rows[1], (1, 200), "LA star pop should be 200");
        // Munich=2: pop=400 (only DE,Munich contributes)
        assert_eq!(star_rows[2], (2, 400), "Munich star pop should be 400");
        // NYC=3: pop=100 (only US,NYC contributes)
        assert_eq!(star_rows[3], (3, 100), "NYC star pop should be 100");
    }

    // ─── Deeply nested tree with max_leaf_records=1 ──────────────────

    #[test]
    fn deep_tree_with_small_threshold() {
        let batch = make_batch(
            &["US", "US", "DE", "DE"],
            &["NYC", "LA", "Berlin", "Munich"],
            &[1, 2, 3, 4],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        // Root aggregated population should be 1+2+3+4 = 10.
        let root = &index.nodes[0];
        let root_pop = get_i64_metric(&index, root.aggregated_doc_id as usize, 0);
        assert_eq!(root_pop, 10, "root total should be 10");

        // Verify all nodes have valid structure.
        for (i, node) in index.nodes.iter().enumerate() {
            assert_ne!(
                node.aggregated_doc_id, -1,
                "node {i} should have aggregated_doc_id"
            );

            // If internal, children should be contiguous.
            if node.first_child_id != -1 {
                assert!(
                    node.last_child_id > node.first_child_id,
                    "node {i}: last_child_id should be > first_child_id"
                );
            }
        }
    }

    // ─── Error handling ──────────────────────────────────────────────

    #[test]
    fn rejects_empty_batches() {
        let config = simple_config();
        let err = StarTreeBuilder::build(&[], &config).expect_err("should reject empty batches");
        assert!(
            err.to_string().contains("batches must not be empty"),
            "error should mention empty batches, got: {err}"
        );
    }

    // ─── Dictionaries are preserved ──────────────────────────────────

    #[test]
    fn dictionaries_are_preserved_in_index() {
        let batch = make_batch(
            &["US", "DE", "JP"],
            &["NYC", "Berlin", "Tokyo"],
            &[100, 200, 300],
        );

        let config = simple_config();
        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        assert_eq!(index.dictionaries.len(), 2);
        assert_eq!(index.dictionaries[0].column_name(), "country");
        assert_eq!(index.dictionaries[1].column_name(), "city");
        assert_eq!(index.dictionaries[0].values(), &["DE", "JP", "US"]);
        assert_eq!(index.dictionaries[1].values(), &["Berlin", "NYC", "Tokyo"]);
    }

    // ─── Records batch schema is correct ─────────────────────────────

    #[test]
    fn index_has_correct_structure() {
        let batch = make_batch(&["US", "DE"], &["NYC", "Berlin"], &[100, 200]);
        let config = simple_config();
        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        // 2 dimension columns (country, city).
        assert_eq!(index.dim_columns.len(), 2, "should have 2 dim columns");
        assert_eq!(
            index.dictionaries[0].column_name(),
            "country",
            "first dim should be country"
        );
        assert_eq!(
            index.dictionaries[1].column_name(),
            "city",
            "second dim should be city"
        );

        // 1 metric spec (population_SUM).
        assert_eq!(index.metric_specs.len(), 1, "should have 1 metric spec");
        assert_eq!(index.metric_specs[0].0, "population");
        assert_eq!(index.metric_specs[0].1, AggregationFunction::Sum);

        // num_docs should be positive.
        assert!(index.num_docs > 0, "num_docs should be positive");
    }

    // ─── Aggregated doc for star child matches parent ────────────────

    #[test]
    fn parent_aggregated_doc_matches_star_child() {
        let batch = make_batch(
            &["US", "US", "DE"],
            &["NYC", "LA", "Berlin"],
            &[100, 200, 300],
        );

        let config = simple_config();
        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");

        let root = &index.nodes[0];
        let (_, star_node) =
            find_child(&index.nodes, 0, STAR_VALUE).expect("star child should exist");

        // Per the algorithm: parent's aggregated_doc_id = star child's aggregated_doc_id
        assert_eq!(
            root.aggregated_doc_id, star_node.aggregated_doc_id,
            "root's aggregated_doc_id should equal star child's"
        );
    }
}
