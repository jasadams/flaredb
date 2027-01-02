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
//! sorted and aggregated into base rows on disk, and no more of a part stays in
//! memory than its dictionaries. [`merge_star_trees`] does the same from
//! finished trees, without reading any rows.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::Rows;

use super::builder::{
    BLOCK_ROWS, BaseFile, DOCS_PER_CHUNK, StarTreeIndex, TreeShape, aggregate_part, append,
    build_from_base,
};
use super::config::StarTreeConfig;
use super::dictionary::DimensionDictionary;
use super::records::{BUFFER_BYTES, Extent, RecordFile, RecordLayout, RowCursor};
use super::state::{self, Accumulators};
use crate::index_memory::{BuildMemory, Held};
use crate::index_staging::IndexStaging;

/// A star-tree being built from its rows a part at a time.
///
/// The parts may be given in any order of rows: a tree does not number rows.
#[derive(Debug)]
pub struct StarTreeParts<'a> {
    config: &'a StarTreeConfig,
    staging: IndexStaging,
    memory: &'a BuildMemory,
    parts: Vec<BaseFile>,
    /// The parts' dictionaries, which stay in memory until they are merged.
    held: Held,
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
            held: memory.buffer(),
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
        let (mut part, shape) = aggregate_part(batches, self.config, &path, self.memory)?;
        match &self.shape {
            None => self.shape = Some(shape),
            Some(first) => ensure!(
                first.state_schema == shape.state_schema,
                "star-tree parts hold different metric types"
            ),
        }
        part.records.release_buffer()?;
        self.parts.push(part);
        self.held.set(
            self.parts
                .iter()
                .flat_map(|part| &part.dictionaries)
                .map(DimensionDictionary::estimated_byte_size)
                .sum(),
        )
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
            held,
            shape,
        } = self;
        let shape = shape.context("no rows to aggregate")?;
        let base = if parts.len() == 1 {
            parts.pop().context("no rows to aggregate")?
        } else {
            let layout =
                RecordLayout::new(config.dimensions_split_order.len(), &shape.state_schema)?;
            let sources = parts
                .into_iter()
                .map(|part| Ok(Box::new(FileRows::new(part, &layout)?) as Box<dyn BaseRows>))
                .collect::<Result<Vec<_>>>()?;
            merge_base_rows(sources, &shape, &staging.path().join("merged"), memory)?
        };
        drop(held);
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
    let sources = inputs
        .iter()
        .map(|&input| Box::new(TreeRows::new(input, &layout)) as Box<dyn BaseRows + '_>)
        .collect();
    let base = merge_base_rows(sources, &shape, &staging.path().join("merged"), memory)?;
    build_from_base(base, &shape, config, output, staging.path(), memory)
}

// ─── Sources ────────────────────────────────────────────────────────────

/// One input of a merge: base rows in dimension order.
trait BaseRows {
    fn dictionaries(&self) -> &[DimensionDictionary];
    /// Move to the next row. `false` once there is none.
    fn advance(&mut self) -> Result<bool>;
    /// The current row's dictionary ID for `dimension`.
    fn id(&self, dimension: usize) -> i32;
    /// The current row's encoded state columns.
    fn state(&self) -> &[u8];
}

/// The base rows of a part, in its record file.
struct FileRows<'a> {
    file: std::fs::File,
    cursor: RowCursor,
    layout: &'a RecordLayout,
    dictionaries: Vec<DimensionDictionary>,
}

impl<'a> FileRows<'a> {
    fn new(part: BaseFile, layout: &'a RecordLayout) -> Result<Self> {
        let (file, cursor) = part.records.into_rows(part.rows)?;
        Ok(Self {
            file,
            cursor,
            layout,
            dictionaries: part.dictionaries,
        })
    }
}

impl BaseRows for FileRows<'_> {
    fn dictionaries(&self) -> &[DimensionDictionary] {
        &self.dictionaries
    }

    fn advance(&mut self) -> Result<bool> {
        self.cursor.advance(self.layout, &self.file)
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
    fn dictionaries(&self) -> &[DimensionDictionary] {
        &self.tree.dictionaries
    }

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

/// The dictionary of each dimension, and for each input and dimension the new ID
/// of each of its IDs.
type MergedDictionaries = (Vec<DimensionDictionary>, Vec<Vec<Vec<i32>>>);

/// One dictionary per dimension holding every input's values, and for each
/// input and dimension the new ID of each of its IDs (NULL's last).
fn merge_dictionaries(sources: &[Box<dyn BaseRows + '_>]) -> Result<MergedDictionaries> {
    let first = sources.first().context("nothing to merge")?.dictionaries();
    let mut merged = Vec::with_capacity(first.len());
    let mut maps = vec![Vec::with_capacity(first.len()); sources.len()];
    for (dimension, kind) in first.iter().enumerate() {
        let all = || {
            sources
                .iter()
                .map(|source| &source.dictionaries()[dimension])
        };
        ensure!(
            all().all(|d| d.data_type() == kind.data_type()),
            "dimension '{}' differs in type between parts",
            kind.column_name()
        );
        let has_null = all().any(DimensionDictionary::has_null);
        let dictionary = if kind.utf8_values().is_some() {
            DimensionDictionary::from_values(
                kind.column_name(),
                all()
                    .filter_map(DimensionDictionary::utf8_values)
                    .flatten()
                    .cloned(),
            )?
        } else {
            DimensionDictionary::from_keys(
                kind.column_name(),
                kind.data_type(),
                all()
                    .filter_map(DimensionDictionary::int_keys)
                    .flatten()
                    .copied(),
            )?
        }
        .with_null(has_null);
        for (map, old) in maps.iter_mut().zip(all()) {
            let mut ids = Vec::with_capacity(old.cardinality());
            if let (Some(values), Some(new)) = (old.utf8_values(), dictionary.utf8_values()) {
                for value in values {
                    let id = new
                        .binary_search(value)
                        .ok()
                        .context("a merged dictionary lost a value")?;
                    ids.push(i32::try_from(id)?);
                }
            } else {
                let new = dictionary.int_keys().context("dictionary kinds differ")?;
                for key in old.int_keys().context("dictionary kinds differ")? {
                    let id = new
                        .binary_search(key)
                        .ok()
                        .context("a merged dictionary lost a value")?;
                    ids.push(i32::try_from(id)?);
                }
            }
            if old.has_null() {
                ids.push(
                    dictionary
                        .null_id()
                        .context("a merged dictionary lost NULL")?,
                );
            }
            map.push(ids);
        }
        merged.push(dictionary);
    }
    Ok((merged, maps))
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
    shape: &TreeShape,
    path: &Path,
    memory: &BuildMemory,
) -> Result<BaseFile> {
    let (dictionaries, maps) = merge_dictionaries(&sources)?;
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
        let mut start = 0;
        let arrays = self.layout.decode(self.ends.iter().map(|&end| {
            let state = &self.states[start..end];
            start = end;
            state
        }))?;
        self.accumulators.merge(&arrays, &self.groups, self.total)?;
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
