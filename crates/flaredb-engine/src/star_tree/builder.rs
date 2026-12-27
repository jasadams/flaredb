use std::collections::{HashMap, VecDeque};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{ArrayRef, RecordBatchOptions};
use datafusion::arrow::compute::interleave;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::record_batch::RecordBatch;

use super::config::{AggregationFunction, StarTreeConfig};
use super::dictionary::{DimensionDictionary, STAR_VALUE, encode_dimension_ids};
use super::format::{IndexParts, unpack_bits, write_index};
use super::memory::{BuildMemory, Held};
use super::records::{BUFFER_BYTES, Extent, RecordFile, RecordLayout};
use super::state::{self, Accumulators, Metric};
use crate::index_staging::IndexStaging;

// ─── Constants ──────────────────────────────────────────────────────────

/// Number of documents per metric chunk. Each chunk covers this many
/// sequential doc IDs and is independently LZ4-compressed on disk.
pub const DOCS_PER_CHUNK: usize = 1000;

/// Maximum bytes for the per-index chunk cache (1 MB).
const CHUNK_CACHE_MAX_BYTES: usize = 1024 * 1024;

/// Rows handed to the accumulators at a time, and groups they hold before
/// their states are written.
const BLOCK_ROWS: usize = 8192;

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

/// File-backed lazy metric reader. Reads and decompresses individual
/// chunks on demand, caching recently used chunks in a bounded LRU cache.
///
/// A chunk holds one metric's state columns for [`DOCS_PER_CHUNK`] documents,
/// as an LZ4-compressed Arrow IPC stream.
#[derive(Debug)]
pub struct FileMetricReader {
    file: std::fs::File,
    pub columns: Vec<MetricColumnMeta>,
    chunk_cache: Mutex<ChunkCache>,
}

impl FileMetricReader {
    /// Create a new file metric reader.
    pub fn new(file: std::fs::File, columns: Vec<MetricColumnMeta>) -> Self {
        Self {
            file,
            columns,
            chunk_cache: Mutex::new(ChunkCache::new(CHUNK_CACHE_MAX_BYTES)),
        }
    }

    /// The state columns of metric `metric` for the documents of chunk
    /// `chunk_idx`, from the cache or the file.
    ///
    /// # Errors
    ///
    /// There is no such chunk, or it cannot be read or decoded.
    pub fn chunk(&self, metric: usize, chunk_idx: usize) -> Result<RecordBatch> {
        let key = (metric, chunk_idx);
        if let Some(batch) = self.cache()?.get(&key) {
            return Ok(batch.clone());
        }

        let meta = self
            .columns
            .get(metric)
            .with_context(|| format!("no metric column {metric}"))?;
        let entry = meta.chunks.get(chunk_idx).with_context(|| {
            format!(
                "chunk index {chunk_idx} out of bounds for metric {metric} (num chunks = {})",
                meta.chunks.len()
            )
        })?;
        let file_offset = meta.base_offset + u64::from(entry.compressed_offset);
        let compressed_len = entry.compressed_len as usize;

        let mut compressed = vec![0u8; compressed_len];
        std::os::unix::fs::FileExt::read_exact_at(&self.file, &mut compressed, file_offset)
            .with_context(|| {
                format!("failed to read chunk data at offset {file_offset}, len {compressed_len}")
            })?;
        let bytes = lz4_flex::decompress(&compressed, entry.uncompressed_len as usize)
            .context("failed to LZ4-decompress metric chunk")?;
        let batch = StreamReader::try_new(Cursor::new(bytes), None)
            .context("failed to read a metric chunk")?
            .next()
            .context("a metric chunk holds no batch")?
            .context("failed to decode a metric chunk")?;

        self.cache()?.insert(key, batch.clone());
        Ok(batch)
    }

    fn cache(&self) -> Result<std::sync::MutexGuard<'_, ChunkCache>> {
        self.chunk_cache
            .lock()
            .map_err(|e| anyhow::anyhow!("chunk cache lock poisoned: {e}"))
    }

    pub fn estimated_byte_size(&self) -> usize {
        // Chunk directory metadata + cache budget.
        let dir_bytes: usize = self
            .columns
            .iter()
            .map(|c| c.chunks.len() * std::mem::size_of::<ChunkEntry>())
            .sum();
        dir_bytes + CHUNK_CACHE_MAX_BYTES
    }
}

/// Metadata for a single metric in the chunked format.
#[derive(Debug)]
pub struct MetricColumnMeta {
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

/// Bounded LRU cache for decoded metric chunks. A batch's columns are shared,
/// so handing one out copies nothing.
#[derive(Debug)]
struct ChunkCache {
    entries: HashMap<(usize, usize), RecordBatch>,
    order: VecDeque<(usize, usize)>,
    current_bytes: usize,
    max_bytes: usize,
}

impl ChunkCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            current_bytes: 0,
            max_bytes,
        }
    }

    fn get(&self, key: &(usize, usize)) -> Option<&RecordBatch> {
        self.entries.get(key)
    }

    fn insert(&mut self, key: (usize, usize), data: RecordBatch) {
        if self.entries.contains_key(&key) {
            return;
        }
        let data_len = data.get_array_memory_size();

        // Evict LRU entries until there is room.
        while self.current_bytes + data_len > self.max_bytes
            && let Some(evict_key) = self.order.pop_front()
        {
            if let Some(evicted) = self.entries.remove(&evict_key) {
                self.current_bytes -= evicted.get_array_memory_size();
            }
        }

        // Only insert if it fits (single chunk may exceed budget).
        if self.current_bytes + data_len <= self.max_bytes {
            self.current_bytes += data_len;
            self.order.push_back(key);
            self.entries.insert(key, data);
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

    /// The state columns of every metric, side by side.
    pub state_schema: SchemaRef,

    /// Metric data, read from the index file as needed.
    pub metric_store: FileMetricReader,
}

impl std::fmt::Debug for StarTreeIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StarTreeIndex")
            .field("nodes", &self.nodes.len())
            .field("dictionaries", &self.dictionaries.len())
            .field("metric_specs", &self.metric_specs)
            .field("dim_columns", &self.dim_columns.len())
            .field("num_docs", &self.num_docs)
            .field("state_schema", &self.state_schema)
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
    /// dictionaries. The full metric data is NOT
    /// counted (it lives on disk).
    pub fn estimated_byte_size(&self) -> usize {
        let nodes_bytes = self.nodes.len() * std::mem::size_of::<StarTreeNode>();

        let dim_bytes: usize = self.dim_columns.iter().map(|c| c.data.len()).sum();

        let metric_store_bytes = self.metric_store.estimated_byte_size();

        let dict_bytes: usize = self
            .dictionaries
            .iter()
            .map(DimensionDictionary::estimated_byte_size)
            .sum();

        nodes_bytes + dim_bytes + metric_store_bytes + dict_bytes
    }
}

// ─── Sorted input ───────────────────────────────────────────────────────

/// Phase 1 of a star-tree build: the segment's rows in dimension order, ready
/// to be merged. Only dictionary IDs and a sort order are built; the metric
/// values stay where they are in the input batches.
struct SortedSegment<'a> {
    batches: &'a [RecordBatch],
    /// One dictionary per dimension column, in split order.
    dictionaries: Vec<DimensionDictionary>,
    /// The columns the metrics read, each once, and their positions in the
    /// batches.
    inputs: SchemaRef,
    input_columns: Vec<usize>,
    metrics: Vec<Metric>,
    /// `ids[row * dimensions + dimension]`.
    ids: Vec<i32>,
    /// Row numbers in dimension order.
    order: Vec<u32>,
    /// The first row number of each batch.
    batch_starts: Vec<usize>,
}

impl<'a> SortedSegment<'a> {
    /// Encode the dimensions of `batches` and sort their rows by them.
    ///
    /// `charge` is told what the dictionaries will hold, and what the IDs and
    /// the sort order take, before those are allocated.
    fn new(
        batches: &'a [RecordBatch],
        config: &StarTreeConfig,
        charge: impl FnOnce(usize) -> Result<()>,
    ) -> Result<Self> {
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let order_bytes = rows * std::mem::size_of::<u32>();
        let (dictionaries, ids) = encode_dimension_ids(
            batches,
            &config.dimensions_split_order,
            |dictionaries, id_bytes| {
                let dictionary_bytes: usize = dictionaries
                    .iter()
                    .map(DimensionDictionary::estimated_byte_size)
                    .sum();
                charge(dictionary_bytes + id_bytes + order_bytes)
            },
        )?;
        if rows == 0 {
            bail!("no rows to aggregate");
        }

        let schema = batches[0].schema();
        let mut input_columns: Vec<usize> = Vec::new();
        for metric in &config.metric_aggregations {
            if metric.column == "*" {
                continue;
            }
            let index = schema.index_of(&metric.column).with_context(|| {
                format!(
                    "metric column '{}' not found in batch schema",
                    metric.column
                )
            })?;
            if !input_columns.contains(&index) {
                input_columns.push(index);
            }
        }
        for &column in &input_columns {
            let field = schema.field(column);
            for batch in batches {
                let same = batch.num_columns() > column
                    && batch.schema().field(column).name() == field.name()
                    && batch.column(column).data_type() == field.data_type();
                if !same {
                    bail!("metric column '{}' differs between batches", field.name());
                }
            }
        }
        let inputs: SchemaRef = Arc::new(Schema::new(
            input_columns
                .iter()
                .map(|&column| {
                    let field = schema.field(column);
                    Field::new(field.name(), field.data_type().clone(), true)
                })
                .collect::<Vec<_>>(),
        ));
        let metrics = state::metrics(config, &inputs)?;

        let mut batch_starts = Vec::with_capacity(batches.len());
        let mut start = 0;
        for batch in batches {
            batch_starts.push(start);
            start += batch.num_rows();
        }

        let width = dictionaries.len();
        let rows = u32::try_from(rows).context("too many rows for a star-tree build")?;
        let mut order: Vec<u32> = (0..rows).collect();
        // IDs are assigned in value order and the NULL ID is one past the last
        // value, so this is ascending with NULLs last.
        order.sort_unstable_by(|&a, &b| {
            let key = |row: u32| &ids[row as usize * width..][..width];
            key(a).cmp(key(b)).then(a.cmp(&b))
        });

        Ok(Self {
            batches,
            dictionaries,
            inputs,
            input_columns,
            metrics,
            ids,
            order,
            batch_starts,
        })
    }

    /// The dimension IDs of row `row`.
    fn key(&self, row: u32) -> &[i32] {
        let width = self.dictionaries.len();
        &self.ids[row as usize * width..][..width]
    }

    /// Each metric's argument arrays for `rows`.
    fn arguments(&self, rows: &[u32]) -> Result<Vec<Vec<ArrayRef>>> {
        let positions: Vec<(usize, usize)> = rows
            .iter()
            .map(|&row| {
                let row = row as usize;
                let batch = self.batch_starts.partition_point(|&start| start <= row) - 1;
                (batch, row - self.batch_starts[batch])
            })
            .collect();
        let columns = self
            .input_columns
            .iter()
            .map(|&column| {
                let sources: Vec<&dyn datafusion::arrow::array::Array> = self
                    .batches
                    .iter()
                    .map(|batch| batch.column(column).as_ref())
                    .collect();
                Ok(interleave(&sources, &positions)?)
            })
            .collect::<Result<Vec<ArrayRef>>>()?;
        let block = RecordBatch::try_new_with_options(
            Arc::clone(&self.inputs),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )?;
        self.metrics
            .iter()
            .map(|metric| {
                metric
                    .expr
                    .expressions()
                    .iter()
                    .map(|argument| Ok(argument.evaluate(&block)?.into_array(block.num_rows())?))
                    .collect()
            })
            .collect()
    }
}

/// Aggregate `order`, whose rows of one group are adjacent, a block at a time.
///
/// `feed` adds a block of rows to the accumulators, each with its group's
/// number; `emit` is given the states of the groups gathered so far and the
/// first row of each.
fn aggregate_sorted(
    order: &[u32],
    same_group: impl Fn(u32, u32) -> bool,
    accumulators: &mut Accumulators,
    held: &Held,
    mut feed: impl FnMut(&mut Accumulators, &[u32], &[usize], usize) -> Result<()>,
    mut emit: impl FnMut(Vec<ArrayRef>, &[u32]) -> Result<()>,
) -> Result<()> {
    let mut rows = Vec::with_capacity(BLOCK_ROWS.min(order.len()));
    let mut groups = Vec::with_capacity(rows.capacity());
    let mut firsts = Vec::new();
    for group in order.chunk_by(|&a, &b| same_group(a, b)) {
        let index = firsts.len();
        firsts.push(group[0]);
        for &row in group {
            rows.push(row);
            groups.push(index);
            if rows.len() == BLOCK_ROWS {
                feed(accumulators, &rows, &groups, firsts.len())?;
                held.set(accumulators.size())?;
                rows.clear();
                groups.clear();
            }
        }
        if firsts.len() == BLOCK_ROWS {
            if !rows.is_empty() {
                feed(accumulators, &rows, &groups, firsts.len())?;
                rows.clear();
                groups.clear();
            }
            held.set(accumulators.size())?;
            emit(accumulators.emit()?, &firsts)?;
            firsts.clear();
        }
    }
    if !rows.is_empty() {
        feed(accumulators, &rows, &groups, firsts.len())?;
    }
    if !firsts.is_empty() {
        held.set(accumulators.size())?;
        emit(accumulators.emit()?, &firsts)?;
    }
    held.set(0)
}

// ─── Builder ─────────────────────────────────────────────────────────────

/// Builds a star-tree index from raw `RecordBatch`es and a [`StarTreeConfig`],
/// holding only the part of the tree it is working on.
///
/// Follows Apache Pinot's `OffHeapSingleTreeBuilder`: the tree's rows are
/// appended to a temporary file and never changed. Each row holds `DataFusion`'s
/// partial state of every configured aggregate, filled by its accumulators.
///
/// 1. **Sort and aggregate** — one row per unique dimension combination, in
///    dimension order.
/// 2. **Build tree structure** — each node's rows are one contiguous range of
///    the file. A node reads its own range, splits it by the next dimension
///    and, where there are several children, sorts the range's row numbers by
///    the remaining dimensions and streams the merged rows to the end of the
///    file as the star node.
/// 3. **Create aggregated docs** — bottom-up, one pre-computed row per node.
///
/// The index file is then written by reading the temporary file once.
#[derive(Debug)]
pub struct StarTreeBuilder<'a> {
    records: RecordFile,
    layout: RecordLayout,
    accumulators: Accumulators,
    max_leaf_records: usize,
    nodes: Vec<StarTreeNode>,
    /// Where each node's rows `[start_doc_id..end_doc_id)` are.
    node_rows: Vec<Extent>,
    /// Where each node's aggregated row is.
    agg_rows: Vec<Extent>,
    num_docs: i32,
    nodes_held: Held,
    accumulators_held: Held,
    memory: &'a BuildMemory,
}

impl<'a> StarTreeBuilder<'a> {
    /// Build an index and read it back, in a private temporary directory.
    ///
    /// For tests and tools: it builds in the system temporary directory and
    /// counts no memory. The server uses [`Self::build_file`] or [`Self::build_to`].
    ///
    /// # Errors
    ///
    /// As [`Self::build_to`].
    pub fn build(batches: &[RecordBatch], config: &StarTreeConfig) -> Result<StarTreeIndex> {
        let directory = tempfile::tempdir().context("create a directory to build in")?;
        let path = directory.path().join("star-tree.idx");
        StarTreeBuilder::build_to(
            batches,
            config,
            &path,
            directory.path(),
            &BuildMemory::unbounded(),
        )?;
        // The reader holds the file open, so it outlives the directory.
        StarTreeIndex::read_from(&path)
    }

    /// [`Self::build_to`] published at `path` in one step: the index is built
    /// beside it, synced and renamed into place. Returns the file's size. A
    /// failure leaves no file behind.
    ///
    /// # Errors
    ///
    /// As [`Self::build_to`], and if the file cannot be synced or renamed.
    pub fn build_file(
        batches: &[RecordBatch],
        config: &StarTreeConfig,
        path: &Path,
        scratch: &Path,
        memory: &'a BuildMemory,
    ) -> Result<u64> {
        let mut name = path.as_os_str().to_owned();
        name.push(".tmp");
        let temporary = PathBuf::from(name);
        let published =
            Self::build_to(batches, config, &temporary, scratch, memory).and_then(|()| {
                let file =
                    std::fs::File::open(&temporary).context("open the built star-tree index")?;
                file.sync_all()
                    .context("failed to fsync star-tree index temp file")?;
                let size = file
                    .metadata()
                    .context("size of the star-tree index")?
                    .len();
                std::fs::rename(&temporary, path).with_context(|| {
                    format!(
                        "failed to rename star-tree index: {} -> {}",
                        temporary.display(),
                        path.display()
                    )
                })?;
                Ok(size)
            });
        if published.is_err()
            && let Err(error) = std::fs::remove_file(&temporary)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(
                path = %temporary.display(),
                %error,
                "could not remove a failed star-tree build's file; startup removes it"
            );
        }
        published
    }

    /// Build the index of `batches` into the file `output`.
    ///
    /// Temporary files go in a private directory under `scratch`, removed when
    /// this returns. What the build holds in memory is counted in `memory`.
    ///
    /// # Errors
    ///
    /// The input cannot be indexed with `config`, a file operation fails, or
    /// `memory` refuses.
    pub fn build_to(
        batches: &[RecordBatch],
        config: &StarTreeConfig,
        output: &Path,
        scratch: &Path,
        memory: &'a BuildMemory,
    ) -> Result<()> {
        if batches.is_empty() {
            bail!("batches must not be empty");
        }
        let staging = IndexStaging::new_in(scratch)?;

        // Phase 1: sort and aggregate the raw records into the file.
        let segment_held = memory.buffer();
        let segment = SortedSegment::new(batches, config, |bytes| segment_held.set(bytes))?;
        let state_schema = state::state_schema(&segment.metrics);
        let metric_specs: Vec<(String, AggregationFunction, usize)> = segment
            .metrics
            .iter()
            .map(|metric| (metric.column.clone(), metric.function, metric.fields.len()))
            .collect();

        let records_held = memory.buffer();
        // The write buffer, and the window rows are streamed back through.
        records_held.set(3 * BUFFER_BYTES)?;
        let mut builder = StarTreeBuilder {
            records: RecordFile::create(&staging.path().join("records"))?,
            layout: RecordLayout::new(segment.dictionaries.len(), &state_schema)?,
            accumulators: Accumulators::new(&segment.metrics)?,
            max_leaf_records: config.max_leaf_records,
            nodes: Vec::new(),
            node_rows: Vec::new(),
            agg_rows: Vec::new(),
            num_docs: 0,
            nodes_held: memory.buffer(),
            accumulators_held: memory.buffer(),
            memory,
        };

        let root_rows = builder.aggregate_input(&segment)?;
        let dictionaries = segment.dictionaries;
        // Only the dictionaries are needed from here.
        segment_held.set(
            dictionaries
                .iter()
                .map(DimensionDictionary::estimated_byte_size)
                .sum(),
        )?;

        // Phase 2: build the tree.
        let root_end = builder.num_docs;
        builder.push_node(-1, -1, (0, root_end), root_rows)?;
        builder.build_tree(0, 0)?;

        // Phase 3: create aggregated docs, bottom-up.
        builder.create_aggregated_docs(0)?;

        write_index(
            output,
            staging.path(),
            &IndexParts {
                dictionaries: &dictionaries,
                metric_specs: &metric_specs,
                state_schema: &state_schema,
                nodes: &builder.nodes,
                num_docs: builder.num_docs,
                layout: &builder.layout,
            },
            &mut builder.records,
            memory,
        )
    }

    /// Append one row per unique dimension combination of the input, in order.
    /// Returns where they are.
    fn aggregate_input(&mut self, segment: &SortedSegment<'_>) -> Result<Extent> {
        let mut extent = Extent::default();
        let block = self.memory.buffer();
        let layout = &self.layout;
        let records = &mut self.records;
        let num_docs = &mut self.num_docs;
        let mut record = Vec::new();
        aggregate_sorted(
            &segment.order,
            |a, b| segment.key(a) == segment.key(b),
            &mut self.accumulators,
            &self.accumulators_held,
            |accumulators, rows, groups, total| {
                let arguments = segment.arguments(rows)?;
                block.set(
                    arguments
                        .iter()
                        .flatten()
                        .map(|array| array.get_array_memory_size())
                        .sum(),
                )?;
                accumulators.update(&arguments, groups, total)
            },
            |states, firsts| {
                layout.encode(
                    &states,
                    |group| segment.key(firsts[group]),
                    &mut record,
                    |row| {
                        extent.end = append(records, num_docs, row)?.1.end;
                        Ok(())
                    },
                )
            },
        )?;
        Ok(extent)
    }

    fn push_node(
        &mut self,
        dimension_id: i32,
        dimension_value: i32,
        (start_doc_id, end_doc_id): (i32, i32),
        rows: Extent,
    ) -> Result<()> {
        self.nodes.push(StarTreeNode {
            dimension_id,
            dimension_value,
            start_doc_id,
            end_doc_id,
            aggregated_doc_id: -1,
            first_child_id: -1,
            last_child_id: -1,
        });
        self.node_rows.push(rows);
        self.agg_rows.push(Extent::default());
        self.nodes_held.set(
            self.nodes.capacity() * std::mem::size_of::<StarTreeNode>()
                + (self.node_rows.capacity() + self.agg_rows.capacity())
                    * std::mem::size_of::<Extent>(),
        )
    }

    /// Phase 2: recursively split a node's rows by the dimension at `level`.
    fn build_tree(&mut self, node: usize, level: usize) -> Result<()> {
        if level >= self.layout.dimensions {
            return Ok(()); // Leaf level reached.
        }
        let rows = self.node_rows[node];
        if rows.len()? == 0 {
            return Ok(());
        }
        let first_child = self.nodes.len();
        self.split_node(node, level)?;
        let last_child = self.nodes.len();
        self.nodes[node].first_child_id = node_id(first_child)?;
        self.nodes[node].last_child_id = node_id(last_child)?;

        for child in first_child..last_child {
            let records = self.nodes[child].end_doc_id - self.nodes[child].start_doc_id;
            if usize::try_from(records)? > self.max_leaf_records {
                self.build_tree(child, level + 1)?;
            }
        }
        Ok(())
    }

    /// Add the children of `node`, and its star child if it has several. The
    /// node's rows are in memory only for the length of this call.
    fn split_node(&mut self, node: usize, level: usize) -> Result<()> {
        let rows = self.node_rows[node];
        let start_doc = self.nodes[node].start_doc_id;
        let count = usize::try_from(self.nodes[node].end_doc_id - start_doc)?;

        let held = self.memory.buffer();
        // The rows, where each starts, and the order they are merged in.
        held.set(
            rows.len()?
                + (count + 1) * std::mem::size_of::<usize>()
                + count * std::mem::size_of::<u32>(),
        )?;
        let block = self.records.read(rows)?;
        let mut offsets = Vec::with_capacity(count + 1);
        let mut at = 0;
        while at < block.len() {
            offsets.push(at);
            at += self
                .layout
                .row_length(&block[at..])
                .context("star-tree row range is truncated")?;
        }
        offsets.push(at);
        anyhow::ensure!(
            offsets.len() == count + 1,
            "star-tree node has {} rows, expected {count}",
            offsets.len() - 1
        );
        let row = |index: usize| &block[offsets[index]..offsets[index + 1]];

        // One child per distinct value: the rows are sorted, so groups are
        // contiguous.
        let mut group_start = 0;
        let mut groups = 0;
        while group_start < count {
            let value = RecordLayout::dimension(row(group_start), level);
            let mut group_end = group_start + 1;
            while group_end < count && RecordLayout::dimension(row(group_end), level) == value {
                group_end += 1;
            }
            self.push_node(
                node_id(level)?,
                value,
                (
                    start_doc + node_id(group_start)?,
                    start_doc + node_id(group_end)?,
                ),
                Extent {
                    start: rows.start + offsets[group_start] as u64,
                    end: rows.start + offsets[group_end] as u64,
                },
            )?;
            groups += 1;
            group_start = group_end;
        }
        if groups < 2 {
            return Ok(());
        }
        self.push_star_child(level, count, &row)
    }

    /// The star child of a node at `level`: its `count` rows with the split
    /// dimension starred, sorted by the dimensions after it (the ones before are
    /// equal throughout the node) and merged.
    fn push_star_child<'row>(
        &mut self,
        level: usize,
        count: usize,
        row: &impl Fn(usize) -> &'row [u8],
    ) -> Result<()> {
        let dimensions = self.layout.dimensions;
        let compare = |a: u32, b: u32| {
            let (a, b) = (row(a as usize), row(b as usize));
            (level + 1..dimensions)
                .map(|d| RecordLayout::dimension(a, d).cmp(&RecordLayout::dimension(b, d)))
                .find(|ordering| ordering.is_ne())
                .unwrap_or(std::cmp::Ordering::Equal)
        };
        let mut order: Vec<u32> = (0..u32::try_from(count)?).collect();
        order.sort_unstable_by(|&a, &b| compare(a, b).then(a.cmp(&b)));

        let first_doc = self.num_docs;
        let mut star_rows = Extent {
            start: self.records.end(),
            end: self.records.end(),
        };
        let layout = &self.layout;
        let records = &mut self.records;
        let num_docs = &mut self.num_docs;
        let decoded = self.memory.buffer();
        let mut record = Vec::new();
        aggregate_sorted(
            &order,
            |a, b| compare(a, b).is_eq(),
            &mut self.accumulators,
            &self.accumulators_held,
            |accumulators, rows, groups, total| {
                let states = layout.decode(
                    rows.iter()
                        .map(|&index| layout.state_bytes(row(index as usize))),
                )?;
                decoded.set(
                    states
                        .iter()
                        .map(|array| array.get_array_memory_size())
                        .sum(),
                )?;
                accumulators.merge(&states, groups, total)
            },
            |states, firsts| {
                let mut ids = Vec::with_capacity(firsts.len() * dimensions);
                for &first in firsts {
                    let first = row(first as usize);
                    ids.extend((0..dimensions).map(|d| {
                        if d == level {
                            STAR_VALUE
                        } else {
                            RecordLayout::dimension(first, d)
                        }
                    }));
                }
                layout.encode(
                    &states,
                    |group| &ids[group * dimensions..][..dimensions],
                    &mut record,
                    |bytes| {
                        star_rows.end = append(records, num_docs, bytes)?.1.end;
                        Ok(())
                    },
                )
            },
        )?;
        self.push_node(
            node_id(level)?,
            STAR_VALUE,
            (first_doc, self.num_docs),
            star_rows,
        )
    }

    /// Phase 3: give each node, bottom-up, the row holding its aggregate.
    fn create_aggregated_docs(&mut self, node: usize) -> Result<()> {
        let first_child = self.nodes[node].first_child_id;
        let mut ids = vec![0; self.layout.dimensions];
        // The encoded states of the rows being merged, and where each ends.
        let mut states = Vec::new();
        let mut ends = Vec::new();

        if first_child == -1 {
            // Leaf: aggregate its rows, keeping the first row's dimensions.
            let rows = self.node_rows[node];
            if rows.len()? == 0 {
                bail!("cannot aggregate an empty star-tree node");
            }
            let layout = &self.layout;
            let accumulators = &mut self.accumulators;
            let mut first = true;
            self.records.for_each_row(layout, rows, |row| {
                if first {
                    read_dimensions(row, &mut ids);
                    first = false;
                }
                states.extend_from_slice(layout.state_bytes(row));
                ends.push(states.len());
                if ends.len() == BLOCK_ROWS {
                    merge_one_group(layout, accumulators, &states, &ends)?;
                    states.clear();
                    ends.clear();
                }
                Ok(())
            })?;
        } else {
            let children =
                usize::try_from(first_child)?..usize::try_from(self.nodes[node].last_child_id)?;
            for child in children.clone() {
                self.create_aggregated_docs(child)?;
            }
            if let Some(star) = children
                .clone()
                .find(|&child| self.nodes[child].dimension_value == STAR_VALUE)
            {
                // The star child's row is this node's row.
                self.nodes[node].aggregated_doc_id = self.nodes[star].aggregated_doc_id;
                self.agg_rows[node] = self.agg_rows[star];
                return Ok(());
            }
            for (index, child) in children.enumerate() {
                let row = self.records.read(self.agg_rows[child])?;
                if index == 0 {
                    read_dimensions(&row, &mut ids);
                }
                states.extend_from_slice(self.layout.state_bytes(&row));
                ends.push(states.len());
            }
        }
        if !ends.is_empty() {
            merge_one_group(&self.layout, &mut self.accumulators, &states, &ends)?;
        }

        let merged = self.accumulators.emit()?;
        let mut record = Vec::new();
        let mut appended = None;
        let records = &mut self.records;
        let num_docs = &mut self.num_docs;
        self.layout.encode(
            &merged,
            |_| &ids,
            &mut record,
            |row| {
                appended = Some(append(records, num_docs, row)?);
                Ok(())
            },
        )?;
        let (doc, extent) = appended.context("a star-tree node merged into no row")?;
        self.nodes[node].aggregated_doc_id = doc;
        self.agg_rows[node] = extent;
        Ok(())
    }
}

/// Merge the states in `states`, ending at each of `ends`, into one group.
fn merge_one_group(
    layout: &RecordLayout,
    accumulators: &mut Accumulators,
    states: &[u8],
    ends: &[usize],
) -> Result<()> {
    let mut start = 0;
    let arrays = layout.decode(ends.iter().map(|&end| {
        let state = &states[start..end];
        start = end;
        state
    }))?;
    accumulators.merge(&arrays, &vec![0; ends.len()], 1)
}

fn read_dimensions(row: &[u8], ids: &mut [i32]) {
    for (dimension, id) in ids.iter_mut().enumerate() {
        *id = RecordLayout::dimension(row, dimension);
    }
}

fn node_id(index: usize) -> Result<i32> {
    i32::try_from(index).context("star-tree exceeds i32::MAX nodes or documents")
}

/// Append one row as the next document. Returns its ID and where it is.
fn append(records: &mut RecordFile, num_docs: &mut i32, row: &[u8]) -> Result<(i32, Extent)> {
    let doc = *num_docs;
    *num_docs = num_docs
        .checked_add(1)
        .context("star-tree exceeds i32::MAX documents, which its node format cannot address")?;
    Ok((doc, records.append(row)?))
}

#[cfg(test)]
impl FileMetricReader {
    /// The first state column of metric `metric` at document `doc_id`.
    pub(crate) fn state_value(
        &self,
        metric: usize,
        doc_id: usize,
    ) -> Result<datafusion::scalar::ScalarValue> {
        let batch = self.chunk(metric, doc_id / DOCS_PER_CHUNK)?;
        Ok(datafusion::scalar::ScalarValue::try_from_array(
            batch.column(0),
            doc_id % DOCS_PER_CHUNK,
        )?)
    }

    /// A `Int64` state value, `None` if NULL.
    pub(crate) fn read_i64(&self, metric: usize, doc_id: usize) -> Result<Option<i64>> {
        match self.state_value(metric, doc_id)? {
            datafusion::scalar::ScalarValue::Int64(value) => Ok(value),
            other => bail!("metric {metric} is not Int64: {other:?}"),
        }
    }

    /// A `Float64` state value, `None` if NULL.
    pub(crate) fn read_f64(&self, metric: usize, doc_id: usize) -> Result<Option<f64>> {
        match self.state_value(metric, doc_id)? {
            datafusion::scalar::ScalarValue::Float64(value) => Ok(value),
            other => bail!("metric {metric} is not Float64: {other:?}"),
        }
    }

    /// A `Binary` state value.
    pub(crate) fn read_bytes(&self, metric: usize, doc_id: usize) -> Result<Vec<u8>> {
        match self.state_value(metric, doc_id)? {
            datafusion::scalar::ScalarValue::Binary(Some(value)) => Ok(value),
            other => bail!("metric {metric} is not Binary: {other:?}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    use super::*;
    use crate::cache_memory_pool::SharedCacheMemoryPool;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    use crate::star_tree::dictionary::STAR_VALUE;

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
            .expect("metric is not NULL")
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
            .lookup("DE")
            .unwrap()
            .expect("DE should be in dictionary");
        let jp_dict_id = index.dictionaries[0]
            .lookup("JP")
            .unwrap()
            .expect("JP should be in dictionary");
        let us_dict_id = index.dictionaries[0]
            .lookup("US")
            .unwrap()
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
            .lookup("US")
            .unwrap()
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
            .lookup("US")
            .unwrap()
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
            .expect("read revenue_SUM")
            .expect("metric is not NULL");
        assert!(
            (rev_sum - 600.0).abs() < f64::EPSILON,
            "root revenue_SUM should be 600.0, got {rev_sum}"
        );

        // revenue_MIN (Float64) — metric column 1
        let rev_min = index
            .metric_store
            .read_f64(1, agg_row)
            .expect("read revenue_MIN")
            .expect("metric is not NULL");
        assert!(
            (rev_min - 100.0).abs() < f64::EPSILON,
            "root revenue_MIN should be 100.0, got {rev_min}"
        );

        // revenue_MAX (Float64) — metric column 2
        let rev_max = index
            .metric_store
            .read_f64(2, agg_row)
            .expect("read revenue_MAX")
            .expect("metric is not NULL");
        assert!(
            (rev_max - 300.0).abs() < f64::EPSILON,
            "root revenue_MAX should be 300.0, got {rev_max}"
        );

        // revenue_COUNT (Int64) — metric column 3
        // After sort_and_aggregate, US has count=2, DE has count=1, so star agg = 2+1 = 3
        let rev_count = index
            .metric_store
            .read_i64(3, agg_row)
            .expect("read revenue_COUNT")
            .expect("metric is not NULL");
        assert_eq!(
            rev_count, 3,
            "root revenue_COUNT should be 3, got {rev_count}"
        );

        // *_COUNT (Int64) — metric column 4
        let star_count = index
            .metric_store
            .read_i64(4, agg_row)
            .expect("read *_COUNT")
            .expect("metric is not NULL");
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
                    index
                        .metric_store
                        .read_i64(0, r)
                        .expect("read pop")
                        .expect("pop is not NULL"),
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
        assert_eq!(
            index.dictionaries[0].utf8_values().unwrap(),
            &["DE", "JP", "US"]
        );
        assert_eq!(
            index.dictionaries[1].utf8_values().unwrap(),
            &["Berlin", "NYC", "Tokyo"]
        );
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

    // ─── Memory is counted in the shared pool ─────────────────────────

    fn wide_batch(rows: usize) -> RecordBatch {
        let countries: Vec<String> = (0..rows).map(|i| format!("c{}", i % 7)).collect();
        let cities: Vec<String> = (0..rows).map(|i| format!("city{i}")).collect();
        let populations: Vec<i64> = (0..).take(rows).collect();
        make_batch(
            &countries.iter().map(String::as_str).collect::<Vec<_>>(),
            &cities.iter().map(String::as_str).collect::<Vec<_>>(),
            &populations,
        )
    }

    fn entries(directory: &Path) -> usize {
        std::fs::read_dir(directory)
            .expect("read directory")
            .count()
    }

    #[test]
    fn build_is_counted_in_the_pool_and_gives_it_back() {
        let shared = Arc::new(SharedCacheMemoryPool::new(1 << 30));
        let pool: Arc<dyn MemoryPool> = Arc::clone(&shared) as _;
        let directory = tempfile::tempdir().expect("tmp");
        let scratch = directory.path().join("scratch");
        let memory = BuildMemory::counted(&pool);

        StarTreeBuilder::build_to(
            &[wide_batch(5_000)],
            &simple_config(),
            &directory.path().join("st.idx"),
            &scratch,
            &memory,
        )
        .expect("build");

        // At least a dictionary ID per row and dimension.
        assert!(shared.peak_reserved_bytes() > 5_000 * 2 * 4);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(entries(&scratch), 0, "temporary files are removed");
    }

    #[test]
    fn a_build_that_cannot_be_published_leaves_no_file() {
        let directory = tempfile::tempdir().expect("tmp");
        let output = directory.path().join("st.idx");
        // A directory in the way makes the last step, the rename, fail.
        std::fs::create_dir(&output).expect("create");

        let error = StarTreeBuilder::build_file(
            &[wide_batch(100)],
            &simple_config(),
            &output,
            &directory.path().join("scratch"),
            &BuildMemory::unbounded(),
        )
        .expect_err("cannot rename over a directory");

        assert!(format!("{error:#}").contains("rename"), "{error:#}");
        assert!(!directory.path().join("st.idx.tmp").exists());
    }

    #[test]
    fn a_full_pool_refuses_a_limited_build_and_not_a_counted_one() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let directory = tempfile::tempdir().expect("tmp");
        let scratch = directory.path().join("scratch");
        let output = directory.path().join("st.idx");
        let batches = [wide_batch(5_000)];

        let error = StarTreeBuilder::build_to(
            &batches,
            &simple_config(),
            &output,
            &scratch,
            &BuildMemory::limited(&pool),
        )
        .expect_err("the pool cannot hold the build");
        assert!(
            format!("{error:#}").contains("not enough memory"),
            "{error:#}"
        );
        assert_eq!(pool.reserved(), 0);
        assert_eq!(entries(&scratch), 0, "a failed build leaves no files");

        StarTreeBuilder::build_to(
            &batches,
            &simple_config(),
            &output,
            &scratch,
            &BuildMemory::counted(&pool),
        )
        .expect("a counted build is never refused");
        let index = StarTreeIndex::read_from(&output).expect("read");
        let root = usize::try_from(index.nodes[0].aggregated_doc_id).expect("root doc");
        assert_eq!(get_i64_metric(&index, root, 0), 12_497_500);
        assert_eq!(pool.reserved(), 0);
    }
}
