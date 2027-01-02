//! Star-trees made from parts, by merging base rows.
//!
//! A tree's first rows are its base rows: one per combination of dimension
//! values, sorted by them. Merging the base rows of several trees is a merge of
//! sorted lists, after which the tree is built over the result as over any
//! other base rows. Value IDs are renumbered through merged dictionaries, and
//! since dictionaries are sorted the order is kept. As `ClickHouse` merges
//! projections rather than rebuilding them from rows.
//!
//! [`StarTreeParts`] builds a tree from rows a part at a time: each part is
//! sorted and aggregated into base rows on disk, and what stays in memory of a
//! part is where its value IDs fall in the union of the parts' values.
//! [`merge_star_trees`] does the same from finished trees, without reading any
//! rows.

use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::Rows;

use super::builder::{
    BLOCK_ROWS, BaseFile, DOCS_PER_CHUNK, StarTreeIndex, TreeShape, aggregate_part, append,
    build_from_base, merge_states,
};
use super::config::StarTreeConfig;
use super::dictionary::DimensionDictionary;
use super::records::{BUFFER_BYTES, Extent, RecordFile, RecordLayout, RowCursor};
use super::state::{self, Accumulators};
use crate::index_memory::{BuildMemory, Held};
use crate::index_staging::IndexStaging;

/// One part's base rows, closed on disk until the merge.
#[derive(Debug)]
struct Part {
    path: PathBuf,
    rows: Extent,
    num_docs: i32,
    /// For each dimension, the [`DictionaryUnion`] number of each of its IDs.
    ids: Vec<Vec<i32>>,
}

/// A star-tree being built from its rows a part at a time.
///
/// The parts may be given in any order of rows: a tree does not number rows.
#[derive(Debug)]
pub struct StarTreeParts<'a> {
    config: &'a StarTreeConfig,
    staging: IndexStaging,
    memory: &'a BuildMemory,
    parts: Vec<Part>,
    dictionaries: DictionaryUnion,
    shape: Option<TreeShape>,
}

impl<'a> StarTreeParts<'a> {
    /// A build with no part yet. Temporary files go in a private directory
    /// under `scratch`, removed when this is dropped.
    ///
    /// # Errors
    ///
    /// The directory cannot be created.
    pub fn new(
        config: &'a StarTreeConfig,
        scratch: &Path,
        memory: &'a BuildMemory,
    ) -> Result<Self> {
        Ok(Self {
            config,
            staging: IndexStaging::new_in(scratch)?,
            memory,
            parts: Vec::new(),
            dictionaries: DictionaryUnion::new(memory),
            shape: None,
        })
    }

    /// Add the rows of `batches`, which need only the columns the config reads.
    /// The caller counts the batches themselves.
    ///
    /// # Errors
    ///
    /// The rows cannot be indexed with the config, differ in type from an
    /// earlier part's, or `memory` refuses.
    pub fn add(&mut self, batches: &[RecordBatch]) -> Result<()> {
        if batches.iter().all(|batch| batch.num_rows() == 0) {
            return Ok(());
        }
        let path = self
            .staging
            .path()
            .join(format!("part-{}", self.parts.len()));
        let (part, shape) = aggregate_part(batches, self.config, &path, self.memory)?;
        match &self.shape {
            None => self.shape = Some(shape),
            Some(first) => ensure!(
                first.state_schema == shape.state_schema,
                "star-tree parts hold different metric types"
            ),
        }
        let ids = self.dictionaries.add(&part.dictionaries)?;
        // Closed, so that a build of many parts holds no file or buffer of each.
        part.records.close(part.rows)?;
        self.parts.push(Part {
            path,
            rows: part.rows,
            num_docs: part.num_docs,
            ids,
        });
        Ok(())
    }

    /// Merge the parts and write the index file at `output`.
    ///
    /// # Errors
    ///
    /// No rows were added, a file operation fails, or `memory` refuses.
    pub fn finish(self, output: &Path) -> Result<()> {
        let Self {
            config,
            staging,
            memory,
            mut parts,
            dictionaries,
            shape,
        } = self;
        let shape = shape.context("no rows to aggregate")?;
        let merged = dictionaries.finish()?;
        let base = if parts.len() == 1 {
            // A part's IDs are already the merged ones.
            let part = parts.pop().context("no rows to aggregate")?;
            BaseFile {
                records: RecordFile::reopen(&part.path)?,
                rows: part.rows,
                num_docs: part.num_docs,
                dictionaries: merged.dictionaries,
            }
        } else {
            let layout =
                RecordLayout::new(config.dimensions_split_order.len(), &shape.state_schema)?;
            let mut sources = Vec::with_capacity(parts.len());
            let mut maps = Vec::with_capacity(parts.len());
            for part in parts {
                maps.push(merged.map(&part.ids)?);
                sources.push(Box::new(FileRows::new(part, &layout)?) as Box<dyn BaseRows>);
            }
            let output = staging.path().join("merged");
            merge_base_rows(sources, maps, merged.dictionaries, &shape, &output, memory)?
        };
        build_from_base(base, &shape, config, output, staging.path(), memory)
    }

    /// [`Self::finish`] published at `path` in one step: the index is built
    /// beside it, synced and renamed into place. Returns the file's size. A
    /// failure leaves no file behind.
    ///
    /// # Errors
    ///
    /// As [`Self::finish`], and if the file cannot be synced or renamed.
    pub fn publish(self, path: &Path) -> Result<u64> {
        let mut name = path.as_os_str().to_owned();
        name.push(".tmp");
        let temporary = PathBuf::from(name);
        let published = self.finish(&temporary).and_then(|()| {
            let file = std::fs::File::open(&temporary).context("open the built star-tree index")?;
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
}

/// Build the index of the rows behind `inputs`, which were all built with
/// `config` over a table of schema `table`, into the file `output`. The rows
/// themselves are not read.
///
/// # Errors
///
/// There are no inputs, an input was built with another config or other
/// column types, a file operation fails, or `memory` refuses.
pub fn merge_star_trees(
    inputs: &[&StarTreeIndex],
    config: &StarTreeConfig,
    table: &SchemaRef,
    output: &Path,
    scratch: &Path,
    memory: &BuildMemory,
) -> Result<()> {
    ensure!(!inputs.is_empty(), "no star-trees to merge");
    let staging = IndexStaging::new_in(scratch)?;
    let shape = TreeShape::new(state::metrics(config, table)?);
    let specs: Vec<_> = shape
        .metrics
        .iter()
        .map(|metric| (metric.column.clone(), metric.function))
        .collect();
    for input in inputs {
        ensure!(
            input
                .dictionaries
                .iter()
                .map(DimensionDictionary::column_name)
                .eq(config.dimensions_split_order.iter().map(String::as_str))
                && input.metric_specs == specs
                && input
                    .state_schema
                    .fields()
                    .iter()
                    .map(|field| field.data_type())
                    .eq(shape.state_schema.fields().iter().map(|f| f.data_type())),
            "a star-tree to merge was built with another configuration"
        );
    }
    let layout = RecordLayout::new(config.dimensions_split_order.len(), &shape.state_schema)?;
    let held = memory.buffer();
    held.set(inputs.iter().map(|i| i.estimated_byte_size()).sum())?;
    let mut dictionaries = DictionaryUnion::new(memory);
    let ids = inputs
        .iter()
        .map(|input| dictionaries.add(&input.dictionaries))
        .collect::<Result<Vec<_>>>()?;
    let merged = dictionaries.finish()?;
    let maps = ids
        .iter()
        .map(|ids| merged.map(ids))
        .collect::<Result<Vec<_>>>()?;
    let sources = inputs
        .iter()
        .map(|&input| Box::new(TreeRows::new(input, &layout)) as Box<dyn BaseRows + '_>)
        .collect();
    let output_rows = staging.path().join("merged");
    let base = merge_base_rows(
        sources,
        maps,
        merged.dictionaries,
        &shape,
        &output_rows,
        memory,
    )?;
    build_from_base(base, &shape, config, output, staging.path(), memory)
}

// ─── Sources ────────────────────────────────────────────────────────────

/// One input of a merge: base rows in dimension order.
trait BaseRows {
    /// Move to the next row. `false` once there is none.
    fn advance(&mut self) -> Result<bool>;
    /// The current row's dictionary ID for `dimension`.
    fn id(&self, dimension: usize) -> i32;
    /// The current row's encoded state columns.
    fn state(&self) -> &[u8];
}

/// The base rows of a part, in its record file, which is opened for each window
/// read so that a merge of many parts holds no file of each.
struct FileRows<'a> {
    path: PathBuf,
    cursor: RowCursor,
    layout: &'a RecordLayout,
}

impl<'a> FileRows<'a> {
    fn new(part: Part, layout: &'a RecordLayout) -> Result<Self> {
        let cursor = RecordFile::reopen(&part.path)?.close(part.rows)?;
        Ok(Self {
            path: part.path,
            cursor,
            layout,
        })
    }
}

impl BaseRows for FileRows<'_> {
    fn advance(&mut self) -> Result<bool> {
        let path = &self.path;
        self.cursor.advance(self.layout, |bytes, at| {
            File::open(path)?.read_exact_at(bytes, at)
        })
    }

    fn id(&self, dimension: usize) -> i32 {
        RecordLayout::dimension(self.cursor.row(), dimension)
    }

    fn state(&self) -> &[u8] {
        self.layout.state_bytes(self.cursor.row())
    }
}

/// The base rows of a finished tree: its documents up to the root's end.
struct TreeRows<'a> {
    tree: &'a StarTreeIndex,
    layout: &'a RecordLayout,
    /// The document after the current one.
    next: usize,
    /// The encoded states of the current chunk.
    states: Option<Rows>,
}

impl<'a> TreeRows<'a> {
    const fn new(tree: &'a StarTreeIndex, layout: &'a RecordLayout) -> Self {
        Self {
            tree,
            layout,
            next: 0,
            states: None,
        }
    }

    const fn doc(&self) -> usize {
        self.next - 1
    }
}

impl BaseRows for TreeRows<'_> {
    fn advance(&mut self) -> Result<bool> {
        let end = usize::try_from(
            self.tree
                .nodes
                .first()
                .context("star-tree has no root")?
                .end_doc_id,
        )?;
        if self.next >= end {
            return Ok(false);
        }
        if self.next.is_multiple_of(DOCS_PER_CHUNK) {
            let mut columns: Vec<ArrayRef> = Vec::new();
            for metric in 0..self.tree.metric_store.columns.len() {
                let chunk = self
                    .tree
                    .metric_store
                    .chunk(metric, self.next / DOCS_PER_CHUNK)?;
                columns.extend(chunk.columns().iter().cloned());
            }
            self.states = Some(self.layout.state_rows(&columns)?);
        }
        self.next += 1;
        Ok(true)
    }

    fn id(&self, dimension: usize) -> i32 {
        self.tree.dim_columns[dimension].value(self.doc())
    }

    fn state(&self) -> &[u8] {
        self.states
            .as_ref()
            .map_or(&[], |states| states.row(self.doc() % DOCS_PER_CHUNK).data())
    }
}

// ─── Merge ──────────────────────────────────────────────────────────────

/// Stands for NULL in the [`DictionaryUnion`] numbers of a dictionary's IDs.
const NULL_NUMBER: i32 = -1;

/// The values of several dictionaries of each dimension, each held once and
/// numbered in the order first seen. What an input keeps of its dictionaries is
/// the number of each of its IDs.
#[derive(Debug)]
struct DictionaryUnion {
    dimensions: Vec<UnionDimension>,
    held: Held,
    bytes: usize,
}

#[derive(Debug)]
struct UnionDimension {
    column: String,
    data_type: DataType,
    has_null: bool,
    values: UnionValues,
}

#[derive(Debug)]
enum UnionValues {
    Utf8(HashMap<String, i32>),
    Int(HashMap<i64, i32>),
}

/// The merged dictionaries, and where each union number falls in them.
struct MergedDictionaries {
    dictionaries: Vec<DimensionDictionary>,
    /// For each dimension, the merged ID of each union number.
    ids: Vec<Vec<i32>>,
}

impl MergedDictionaries {
    /// The merged ID of each ID of an input whose union numbers are `numbers`.
    fn map(&self, numbers: &[Vec<i32>]) -> Result<Vec<Vec<i32>>> {
        numbers
            .iter()
            .zip(&self.ids)
            .zip(&self.dictionaries)
            .map(|((numbers, ids), dictionary)| {
                numbers
                    .iter()
                    .map(|&number| {
                        if number == NULL_NUMBER {
                            dictionary
                                .null_id()
                                .context("a merged dictionary lost NULL")
                        } else {
                            ids.get(usize::try_from(number)?)
                                .copied()
                                .context("a merged dictionary lost a value")
                        }
                    })
                    .collect()
            })
            .collect()
    }
}

/// What one value of a union takes besides a string's bytes: its map entry.
const ENTRY_BYTES: usize = 48;

impl DictionaryUnion {
    fn new(memory: &BuildMemory) -> Self {
        Self {
            dimensions: Vec::new(),
            held: memory.buffer(),
            bytes: 0,
        }
    }

    /// Take in one input's dictionaries. Returns the number of each of their
    /// IDs, in ID order (NULL's last).
    fn add(&mut self, dictionaries: &[DimensionDictionary]) -> Result<Vec<Vec<i32>>> {
        if self.dimensions.is_empty() {
            self.dimensions = dictionaries
                .iter()
                .map(|dictionary| UnionDimension {
                    column: dictionary.column_name().to_owned(),
                    data_type: dictionary.data_type(),
                    has_null: false,
                    values: if dictionary.utf8_values().is_some() {
                        UnionValues::Utf8(HashMap::new())
                    } else {
                        UnionValues::Int(HashMap::new())
                    },
                })
                .collect();
        }
        ensure!(
            dictionaries.len() == self.dimensions.len(),
            "inputs differ in their number of dimensions"
        );
        let mut all = Vec::with_capacity(dictionaries.len());
        for (dimension, dictionary) in self.dimensions.iter_mut().zip(dictionaries) {
            ensure!(
                dimension.data_type == dictionary.data_type(),
                "dimension '{}' differs in type between parts",
                dimension.column
            );
            let mut numbers = Vec::with_capacity(dictionary.cardinality());
            match &mut dimension.values {
                UnionValues::Utf8(values) => {
                    for value in dictionary
                        .utf8_values()
                        .context("dictionary kinds differ")?
                    {
                        let number = if let Some(&number) = values.get(value) {
                            number
                        } else {
                            let number = i32::try_from(values.len())?;
                            self.bytes += value.len() + ENTRY_BYTES;
                            values.insert(value.clone(), number);
                            number
                        };
                        numbers.push(number);
                    }
                }
                UnionValues::Int(values) => {
                    for &key in dictionary.int_keys().context("dictionary kinds differ")? {
                        let next = i32::try_from(values.len())?;
                        let number = *values.entry(key).or_insert(next);
                        if number == next {
                            self.bytes += ENTRY_BYTES;
                        }
                        numbers.push(number);
                    }
                }
            }
            if dictionary.has_null() {
                dimension.has_null = true;
                numbers.push(NULL_NUMBER);
            }
            self.bytes += numbers.len() * std::mem::size_of::<i32>();
            all.push(numbers);
        }
        self.held.set(self.bytes)?;
        Ok(all)
    }

    /// One dictionary per dimension holding every input's values.
    fn finish(self) -> Result<MergedDictionaries> {
        let mut dictionaries = Vec::with_capacity(self.dimensions.len());
        let mut ids = Vec::with_capacity(self.dimensions.len());
        for dimension in self.dimensions {
            let (dictionary, merged) = match dimension.values {
                UnionValues::Utf8(values) => {
                    let mut sorted: Vec<(String, i32)> = values.into_iter().collect();
                    sorted.sort_unstable();
                    let merged = ids_by_number(sorted.iter().map(|&(_, number)| number))?;
                    let dictionary = DimensionDictionary::from_values(
                        &dimension.column,
                        sorted.into_iter().map(|(value, _)| value),
                    )?;
                    (dictionary, merged)
                }
                UnionValues::Int(values) => {
                    let mut sorted: Vec<(i64, i32)> = values.into_iter().collect();
                    sorted.sort_unstable();
                    let merged = ids_by_number(sorted.iter().map(|&(_, number)| number))?;
                    let dictionary = DimensionDictionary::from_keys(
                        &dimension.column,
                        dimension.data_type,
                        sorted.into_iter().map(|(key, _)| key),
                    )?;
                    (dictionary, merged)
                }
            };
            dictionaries.push(dictionary.with_null(dimension.has_null));
            ids.push(merged);
        }
        Ok(MergedDictionaries { dictionaries, ids })
    }
}

/// Given the union numbers in merged ID order, the merged ID of each number.
fn ids_by_number(numbers: impl ExactSizeIterator<Item = i32>) -> Result<Vec<i32>> {
    let mut ids = vec![0; numbers.len()];
    for (id, number) in numbers.enumerate() {
        ids[usize::try_from(number)?] = i32::try_from(id)?;
    }
    Ok(ids)
}

/// The inputs of a merge, ordered by their current rows' merged IDs.
struct Heads<'a> {
    sources: Vec<Box<dyn BaseRows + 'a>>,
    maps: Vec<Vec<Vec<i32>>>,
    /// `keys[source * width..][..width]`: the current row's merged IDs.
    keys: Vec<i32>,
    width: usize,
    /// A binary heap of the inputs that still have rows.
    heap: Vec<usize>,
}

impl Heads<'_> {
    /// Move `source` to its next row and set its key. `false` at its end.
    fn advance(&mut self, source: usize) -> Result<bool> {
        if !self.sources[source].advance()? {
            return Ok(false);
        }
        for dimension in 0..self.width {
            let old = usize::try_from(self.sources[source].id(dimension))?;
            self.keys[source * self.width + dimension] = *self.maps[source][dimension]
                .get(old)
                .context("a row holds an ID outside its dictionary")?;
        }
        Ok(true)
    }

    fn key(&self, source: usize) -> &[i32] {
        &self.keys[source * self.width..][..self.width]
    }

    /// Rows of equal key come in input order.
    fn before(&self, a: usize, b: usize) -> bool {
        (self.key(a), a) < (self.key(b), b)
    }

    fn sift_down(&mut self, mut at: usize) {
        loop {
            let mut least = at;
            for child in [2 * at + 1, 2 * at + 2] {
                if child < self.heap.len() && self.before(self.heap[child], self.heap[least]) {
                    least = child;
                }
            }
            if least == at {
                return;
            }
            self.heap.swap(at, least);
            at = least;
        }
    }

    /// Move past the first input's current row.
    fn pop_row(&mut self) -> Result<()> {
        let first = self.heap[0];
        if !self.advance(first)? {
            self.heap.swap_remove(0);
        }
        self.sift_down(0);
        Ok(())
    }
}

/// Merge the base rows of `sources` into one row per combination of dimension
/// values, in a new file at `path`.
fn merge_base_rows(
    sources: Vec<Box<dyn BaseRows + '_>>,
    maps: Vec<Vec<Vec<i32>>>,
    dictionaries: Vec<DimensionDictionary>,
    shape: &TreeShape,
    path: &Path,
    memory: &BuildMemory,
) -> Result<BaseFile> {
    let width = dictionaries.len();
    let fixed = memory.buffer();
    // The dictionaries and ID maps, each input's read window and the write
    // buffer.
    fixed.set(
        dictionaries
            .iter()
            .map(DimensionDictionary::estimated_byte_size)
            .sum::<usize>()
            + maps
                .iter()
                .flatten()
                .map(|map| map.len() * std::mem::size_of::<i32>())
                .sum::<usize>()
            + (sources.len() + 1) * BUFFER_BYTES,
    )?;

    let count = sources.len();
    let mut heads = Heads {
        sources,
        maps,
        keys: vec![0; count * width],
        width,
        heap: Vec::with_capacity(count),
    };
    for source in 0..count {
        if heads.advance(source)? {
            heads.heap.push(source);
        }
    }
    for at in (0..heads.heap.len() / 2).rev() {
        heads.sift_down(at);
    }

    let mut output = Output {
        layout: RecordLayout::new(width, &shape.state_schema)?,
        accumulators: Accumulators::new(&shape.metrics)?,
        records: RecordFile::create(path)?,
        rows: Extent::default(),
        num_docs: 0,
        ids: Vec::new(),
        states: Vec::new(),
        ends: Vec::new(),
        groups: Vec::new(),
        total: 0,
        record: Vec::new(),
        held: memory.buffer(),
    };
    while let Some(&first) = heads.heap.first() {
        let key = heads.key(first);
        if output.total == 0 || output.ids[(output.total - 1) * width..] != *key {
            if output.total == BLOCK_ROWS {
                output.emit(width)?;
            }
            output.ids.extend_from_slice(key);
            output.total += 1;
        }
        output
            .states
            .extend_from_slice(heads.sources[first].state());
        output.ends.push(output.states.len());
        output.groups.push(output.total - 1);
        if output.ends.len() == BLOCK_ROWS {
            output.feed()?;
        }
        heads.pop_row()?;
    }
    output.emit(width)?;
    Ok(BaseFile {
        records: output.records,
        rows: output.rows,
        num_docs: output.num_docs,
        dictionaries,
    })
}

/// The merged rows being gathered, a block of groups at a time.
struct Output {
    layout: RecordLayout,
    accumulators: Accumulators,
    records: RecordFile,
    rows: Extent,
    num_docs: i32,
    /// The dimension IDs of each group gathered.
    ids: Vec<i32>,
    /// The encoded states not yet given to the accumulators, where each ends
    /// and its group.
    states: Vec<u8>,
    ends: Vec<usize>,
    groups: Vec<usize>,
    total: usize,
    record: Vec<u8>,
    held: Held,
}

impl Output {
    fn feed(&mut self) -> Result<()> {
        if self.ends.is_empty() {
            return Ok(());
        }
        let arrays = merge_states(
            &self.layout,
            &mut self.accumulators,
            &self.states,
            &self.ends,
            &self.groups,
            self.total,
        )?;
        self.held.set(
            self.states.capacity()
                + arrays
                    .iter()
                    .map(Array::get_array_memory_size)
                    .sum::<usize>()
                + self.accumulators.size(),
        )?;
        self.states.clear();
        self.ends.clear();
        self.groups.clear();
        Ok(())
    }

    fn emit(&mut self, width: usize) -> Result<()> {
        self.feed()?;
        if self.total == 0 {
            return Ok(());
        }
        let states = self.accumulators.emit()?;
        let (records, rows, num_docs, ids) = (
            &mut self.records,
            &mut self.rows,
            &mut self.num_docs,
            &self.ids,
        );
        self.layout.encode(
            &states,
            |group| &ids[group * width..][..width],
            &mut self.record,
            |row| {
                rows.end = append(records, num_docs, row)?.1.end;
                Ok(())
            },
        )?;
        self.ids.clear();
        self.total = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        AsArray, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Schema};

    use super::*;
    use crate::star_tree::builder::StarTreeBuilder;
    use crate::star_tree::config::{AggregationFunction as F, MetricAggregation};
    use crate::star_tree::dictionary::STAR_VALUE;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, true),
            Field::new("code", DataType::Int64, true),
            Field::new("day", DataType::Date32, false),
            Field::new("flag", DataType::Boolean, true),
            Field::new("amount", DataType::Float64, true),
            Field::new("qty", DataType::Int64, true),
            Field::new("user", DataType::Utf8, true),
        ]))
    }

    fn config() -> StarTreeConfig {
        let metric = |column: &str, functions: &[F]| MetricAggregation {
            column: column.to_owned(),
            functions: functions.to_vec(),
        };
        StarTreeConfig {
            dimensions_split_order: ["city", "code", "day", "flag"].map(str::to_owned).to_vec(),
            metric_aggregations: vec![
                metric("*", &[F::Count]),
                metric("amount", &[F::Sum, F::Min, F::Max, F::Avg]),
                metric("qty", &[F::Sum, F::Count, F::Min, F::Max]),
                metric("user", &[F::DistinctCountHll]),
            ],
            max_leaf_records: 3,
        }
    }

    /// Rows of one part: its cities, codes and days overlap the others' only
    /// partly, and only some parts have NULLs.
    fn part(part: usize, rows: usize) -> RecordBatch {
        let nulls = part > 0;
        let null = |i: usize, every: usize| nulls && i % every == 0;
        let n = |i: usize| i * 7 + part * 3;
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from_iter((0..rows).map(|i| {
                    (!null(i, 11)).then(|| format!("city{}", n(i) % (4 + part)))
                }))),
                Arc::new(Int64Array::from_iter((0..rows).map(|i| {
                    (!null(i, 13)).then(|| i64::try_from(n(i) % 5 + part).unwrap() - 2)
                }))),
                Arc::new(Date32Array::from_iter_values(
                    (0..rows).map(|i| i32::try_from(part + i % 3).unwrap()),
                )),
                Arc::new(BooleanArray::from_iter(
                    (0..rows).map(|i| (!null(i, 17)).then_some(n(i) % 2 == 0)),
                )),
                Arc::new(Float64Array::from_iter(
                    (0..rows).map(|i| (!null(i, 5)).then(|| (n(i) % 101) as f64 * 0.1)),
                )),
                Arc::new(Int64Array::from_iter((0..rows).map(|i| {
                    (!null(i, 7)).then(|| i64::try_from(n(i) % 97).unwrap() - 40)
                }))),
                Arc::new(StringArray::from_iter(
                    (0..rows).map(|i| (!null(i, 9)).then(|| format!("user{}", n(i) % 331))),
                )),
            ],
        )
        .unwrap()
    }

    /// The same documents, nodes, dictionaries and states; a float state may
    /// differ in its last digits, as the order of adding does.
    fn assert_same_tree(expected: &StarTreeIndex, found: &StarTreeIndex) {
        assert_eq!(expected.num_docs, found.num_docs, "documents");
        assert_eq!(expected.nodes, found.nodes, "nodes");
        assert_eq!(expected.metric_specs, found.metric_specs);
        assert_eq!(expected.state_schema, found.state_schema);
        for (dimension, (a, b)) in expected
            .dictionaries
            .iter()
            .zip(&found.dictionaries)
            .enumerate()
        {
            let all = 0..i32::try_from(a.cardinality()).unwrap();
            assert_eq!(a.cardinality(), b.cardinality());
            assert_eq!(
                &a.decode_array(all.clone().collect::<Vec<_>>().into_iter())
                    .unwrap(),
                &b.decode_array(all.collect::<Vec<_>>().into_iter()).unwrap()
            );
            for doc in 0..expected.num_docs {
                assert_eq!(
                    expected.dim_columns[dimension].value(doc),
                    found.dim_columns[dimension].value(doc),
                    "dimension {dimension} of document {doc}"
                );
            }
        }
        for metric in 0..expected.metric_store.columns.len() {
            for chunk in 0..expected.metric_store.columns[metric].chunks.len() {
                let a = expected.metric_store.chunk(metric, chunk).unwrap();
                let b = found.metric_store.chunk(metric, chunk).unwrap();
                for (a, b) in a.columns().iter().zip(b.columns()) {
                    if a.data_type() != &DataType::Float64 {
                        assert_eq!(a, b, "metric {metric} chunk {chunk}");
                        continue;
                    }
                    let (a, b) = (
                        a.as_primitive::<Float64Type>(),
                        b.as_primitive::<Float64Type>(),
                    );
                    assert_eq!(a.nulls(), b.nulls());
                    for (a, b) in a.iter().flatten().zip(b.iter().flatten()) {
                        assert!((a - b).abs() <= 1e-9 * a.abs().max(1.0), "{a} != {b}");
                    }
                }
            }
        }
    }

    fn all_parts() -> Vec<RecordBatch> {
        vec![part(0, 900), part(1, 700), part(2, 1100), part(3, 40)]
    }

    #[test]
    fn a_tree_built_in_parts_equals_one_built_from_all_rows() {
        let directory = tempfile::tempdir().unwrap();
        let (config, batches) = (config(), all_parts());
        let whole = StarTreeBuilder::build(&batches, &config).unwrap();
        assert!(whole.nodes.len() > 20, "the tree has depth");
        assert!(whole.nodes.iter().any(|n| n.dimension_value == STAR_VALUE));

        let memory = BuildMemory::unbounded();
        let mut parts = StarTreeParts::new(&config, directory.path(), &memory).unwrap();
        for batch in &batches {
            parts.add(std::slice::from_ref(batch)).unwrap();
        }
        let path = directory.path().join("parts.idx");
        parts.publish(&path).unwrap();

        assert_same_tree(&whole, &StarTreeIndex::read_from(&path).unwrap());
    }

    #[test]
    fn merged_trees_equal_a_tree_built_from_all_rows() {
        let directory = tempfile::tempdir().unwrap();
        let (config, batches) = (config(), all_parts());
        let whole = StarTreeBuilder::build(&batches, &config).unwrap();
        let trees: Vec<_> = batches
            .iter()
            .map(|batch| StarTreeBuilder::build(std::slice::from_ref(batch), &config).unwrap())
            .collect();

        let path = directory.path().join("merged.idx");
        merge_star_trees(
            &trees.iter().collect::<Vec<_>>(),
            &config,
            &schema(),
            &path,
            directory.path(),
            &BuildMemory::unbounded(),
        )
        .unwrap();

        assert_same_tree(&whole, &StarTreeIndex::read_from(&path).unwrap());
    }

    #[test]
    fn a_tree_built_with_another_configuration_is_not_merged() {
        let directory = tempfile::tempdir().unwrap();
        let tree = StarTreeBuilder::build(&[part(0, 50)], &config()).unwrap();
        let mut other = config();
        other.dimensions_split_order.swap(0, 1);

        let error = merge_star_trees(
            &[&tree],
            &other,
            &schema(),
            &directory.path().join("merged.idx"),
            directory.path(),
            &BuildMemory::unbounded(),
        )
        .unwrap_err();

        assert!(error.to_string().contains("another configuration"));
    }
}
