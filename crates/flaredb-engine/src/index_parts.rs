//! The rows an index is built from: only the columns it reads, a part at a
//! time.
//!
//! An index build never holds a whole file. Its rows come from a source (a
//! save's captured batches, a data file on disk or in object storage, an
//! Iceberg scan), are cut into parts ([`PartLimits`]),
//! and each part is indexed and dropped before the next is read. The parts'
//! indexes are then merged. What a part holds is counted in the memory pool.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, RecordBatchOptions};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use futures::StreamExt as _;

use crate::index_memory::BuildMemory;
use crate::ingestion::config::{
    DEFAULT_MAX_ROWS_PER_SEGMENT, DEFAULT_MAX_SEGMENT_BYTES, IngestionConfig,
};
use crate::ingestion::transform::{TransformConfig, apply_transforms};
use crate::object_storage::ObjectStorageConfig;
use crate::star_tree::StarTreeConfig;
use crate::table_settings::TableSettings;

/// The most rows and bytes of one part.
///
/// They are the table's limits for one save, and never more than the limits a
/// table has by default: a table with large save limits would otherwise be
/// indexed in memory in proportion to its files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartLimits {
    rows: usize,
    bytes: u64,
}

impl PartLimits {
    /// Parts of at most `rows` rows and `bytes` bytes, each no more than its
    /// default.
    #[must_use]
    pub const fn new(rows: usize, bytes: u64) -> Self {
        Self {
            rows: if rows < DEFAULT_MAX_ROWS_PER_SEGMENT {
                rows
            } else {
                DEFAULT_MAX_ROWS_PER_SEGMENT
            },
            bytes: if bytes < DEFAULT_MAX_SEGMENT_BYTES {
                bytes
            } else {
                DEFAULT_MAX_SEGMENT_BYTES
            },
        }
    }

    #[must_use]
    pub const fn rows(self) -> usize {
        self.rows
    }

    #[must_use]
    pub const fn bytes(self) -> u64 {
        self.bytes
    }

    /// The part limits of a table with `settings`.
    ///
    /// # Errors
    ///
    /// As [`Self::node_default`].
    pub fn for_table(settings: &TableSettings) -> Result<Self> {
        settings
            .ingestion
            .as_ref()
            .map_or_else(Self::node_default, |config| {
                Ok(Self::new(
                    config.max_rows_per_segment,
                    config.max_segment_bytes,
                ))
            })
    }

    /// The part limits of a table that sets no save limits of its own.
    ///
    /// # Errors
    ///
    /// A save limit environment variable is set and is not a number.
    pub fn node_default() -> Result<Self> {
        let config =
            IngestionConfig::new(String::new(), String::new(), String::new(), String::new())
                .with_table_overrides(None, None, None)?;
        Ok(Self::new(
            config.max_rows_per_segment,
            config.max_segment_bytes,
        ))
    }
}

/// One batch of the columns an index reads.
#[derive(Debug)]
pub(crate) struct Loaded {
    pub batch: RecordBatch,
    /// The bytes of `batch` that nothing else holds or counts.
    pub added: usize,
}

/// A stream of the batches of some columns.
pub(crate) type Batches<'a> = Box<dyn Iterator<Item = Result<Loaded>> + 'a>;

/// The columns an index reads, and how a batch of the data becomes them.
#[derive(Debug, Clone)]
pub(crate) struct Columns {
    names: Vec<String>,
    /// The table's schema, whose types the columns are given in. `None` keeps
    /// the types they are read in (a foreign table).
    table: Option<SchemaRef>,
    transforms: Vec<TransformConfig>,
}

impl Columns {
    pub(crate) fn new(
        names: impl IntoIterator<Item = String>,
        table: Option<&SchemaRef>,
        transforms: Option<&[TransformConfig]>,
    ) -> Self {
        let mut unique: Vec<String> = Vec::new();
        for name in names {
            if !unique.contains(&name) {
                unique.push(name);
            }
        }
        Self {
            names: unique,
            table: table.cloned(),
            transforms: transforms.unwrap_or_default().to_vec(),
        }
    }

    /// The dimensions and metric columns of a star-tree.
    pub(crate) fn star_tree_names(config: &StarTreeConfig) -> impl Iterator<Item = String> + '_ {
        config
            .dimensions_split_order
            .iter()
            .chain(
                config
                    .metric_aggregations
                    .iter()
                    .map(|metric| &metric.column)
                    .filter(|column| *column != "*"),
            )
            .cloned()
    }

    /// The columns to read from data of schema `data`: those named, and for a
    /// derived column the data does not have, the column it is derived from. A
    /// name the data lacks altogether is left for the builder to report.
    pub(crate) fn source_names(&self, data: &Schema) -> Vec<String> {
        let mut sources: Vec<String> = Vec::new();
        for name in &self.names {
            let source = if data.index_of(name).is_ok() {
                Some(name.as_str())
            } else {
                self.transforms
                    .iter()
                    .find(|transform| transform.derived_column == *name)
                    .map(TransformConfig::source_column)
                    .filter(|source| data.index_of(source).is_ok())
            };
            if let Some(source) = source
                && !sources.iter().any(|held| held == source)
            {
                sources.push(source.to_owned());
            }
        }
        sources
    }

    /// The indexed columns of `batch`, which holds at least
    /// [`Self::source_names`]: derived ones it lacks are computed, and each is
    /// given the table's type. A column shared with `batch` is not counted.
    pub(crate) fn convert(&self, batch: &RecordBatch) -> Result<Loaded> {
        let schema = batch.schema();
        let missing: Vec<TransformConfig> = self
            .transforms
            .iter()
            .filter(|transform| {
                self.names.contains(&transform.derived_column)
                    && schema.index_of(&transform.derived_column).is_err()
            })
            .cloned()
            .collect();
        let derived = if missing.is_empty() {
            batch.clone()
        } else {
            apply_transforms(batch, &missing).context("failed to apply transforms for an index")?
        };
        let derived_schema = derived.schema();
        let mut fields = Vec::with_capacity(self.names.len());
        let mut columns = Vec::with_capacity(self.names.len());
        let mut added = 0;
        for name in &self.names {
            let Ok(at) = derived_schema.index_of(name) else {
                continue;
            };
            let column = derived.column(at);
            let field = match &self.table {
                Some(table) => table
                    .field_with_name(name)
                    .with_context(|| format!("column '{name}' is not in the table"))?
                    .clone(),
                None => derived_schema.field(at).clone(),
            };
            let converted = if column.data_type() == field.data_type() {
                Arc::clone(column)
            } else {
                cast(column, field.data_type())
                    .with_context(|| format!("cast column '{name}' to {}", field.data_type()))?
            };
            // New unless it is the very column the batch came with.
            if !schema
                .index_of(name)
                .is_ok_and(|from| Arc::ptr_eq(batch.column(from), &converted))
            {
                added += converted.get_array_memory_size();
            }
            fields.push(Field::new(
                name,
                field.data_type().clone(),
                field.is_nullable() || converted.null_count() > 0,
            ));
            columns.push(converted);
        }
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .context("collect the indexed columns")?;
        Ok(Loaded { batch, added })
    }
}

/// Where the rows of one segment are.
#[derive(Debug)]
pub(crate) enum SegmentRows<'a> {
    /// The rows a save holds, in the order of the data file.
    Captured(&'a [RecordBatch]),
    /// The data file on disk.
    File(PathBuf),
    /// The data file in object storage. Read on a thread that may block on
    /// `runtime`.
    Object {
        config: ObjectStorageConfig,
        location: String,
        runtime: tokio::runtime::Handle,
    },
}

impl SegmentRows<'_> {
    /// The rows of `columns`, from the first, in the data file's order.
    pub(crate) fn open<'a>(&'a self, columns: &'a Columns) -> Result<Batches<'a>> {
        match self {
            Self::Captured(batches) => {
                Ok(Box::new(batches.iter().map(|batch| columns.convert(batch))))
            }
            Self::File(path) => open_file(path, columns),
            Self::Object {
                config,
                location,
                runtime,
            } => open_object(config, location, columns, runtime.clone()),
        }
    }
}

/// `batches`, read for one build, as the batches of `columns`.
pub(crate) fn converted<'a>(
    batches: impl Iterator<Item = Result<RecordBatch>> + 'a,
    columns: &'a Columns,
) -> Batches<'a> {
    Box::new(batches.map(|batch| {
        let mut loaded = columns.convert(&batch?)?;
        // Read for this build, so all of it is new.
        loaded.added = loaded.batch.get_array_memory_size();
        Ok(loaded)
    }))
}

fn open_file<'a>(path: &Path, columns: &'a Columns) -> Result<Batches<'a>> {
    let file = std::fs::File::open(path)
        .with_context(|| format!("failed to open Parquet file: {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("failed to create Parquet reader: {}", path.display()))?;
    let names = columns.source_names(builder.schema());
    let indices = names
        .iter()
        .map(|name| Ok(builder.schema().index_of(name)?))
        .collect::<Result<Vec<usize>>>()?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
    let shown = path.display().to_string();
    let reader = builder
        .with_projection(mask)
        .build()
        .with_context(|| format!("failed to build Parquet reader: {shown}"))?;
    Ok(converted(
        reader
            .map(move |batch| batch.with_context(|| format!("failed to read batch from: {shown}"))),
        columns,
    ))
}

pub(crate) fn open_object<'a>(
    config: &ObjectStorageConfig,
    location: &str,
    columns: &'a Columns,
    runtime: tokio::runtime::Handle,
) -> Result<Batches<'a>> {
    let mut stream = runtime.block_on(crate::object_storage::record_batch_stream(
        config,
        location,
        |schema| columns.source_names(schema),
    ))?;
    let batches = std::iter::from_fn(move || runtime.block_on(stream.next()));
    Ok(converted(batches, columns))
}

/// Call `index` with the batches of each part of `batches` in turn. A part is
/// at most `limits`; a batch that crosses a limit is cut. Each part is counted
/// in `memory` while it is held, and dropped before the next is read.
pub(crate) fn for_each_part(
    batches: Batches<'_>,
    limits: PartLimits,
    memory: &BuildMemory,
    mut index: impl FnMut(&[RecordBatch]) -> Result<()>,
) -> Result<()> {
    let held = memory.buffer();
    let mut part = Vec::new();
    let (mut rows, mut bytes, mut added) = (0_usize, 0_u64, 0_usize);
    for loaded in batches {
        let Loaded { batch, added: new } = loaded?;
        let total = batch.num_rows();
        if total == 0 {
            continue;
        }
        // What the rows themselves take: a slice shares its buffers with rows
        // that are not its own.
        let mut size = 0;
        for column in batch.columns() {
            size += column
                .to_data()
                .get_slice_memory_size()
                .context("measure a batch")?;
        }
        let row_bytes = (size / total).max(1) as u64;
        let added_per_row = new / total;
        let mut from = 0;
        while from < total {
            let room = usize::try_from(limits.bytes.saturating_sub(bytes) / row_bytes)
                .unwrap_or(usize::MAX)
                .min(limits.rows.saturating_sub(rows));
            // A part takes at least one row.
            let take = room.max(usize::from(part.is_empty())).min(total - from);
            if take > 0 {
                part.push(batch.slice(from, take));
                from += take;
                rows += take;
                bytes += take as u64 * row_bytes;
                added += take * added_per_row;
                held.set(added)?;
            }
            if from < total || rows >= limits.rows || bytes >= limits.bytes {
                index(&part)?;
                part.clear();
                (rows, bytes, added) = (0, 0, 0);
                held.set(0)?;
            }
        }
    }
    if !part.is_empty() {
        index(&part)?;
    }
    Ok(())
}
