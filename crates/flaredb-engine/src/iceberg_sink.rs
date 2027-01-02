// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Phase 3: committing sealed segments to an **owned** Iceberg catalog.
//!
//! On seal of a mutable segment, the [`IcebergSink`] appends it to an
//! Iceberg table (`fast_append`). A seal of an upsert table whose rows replace
//! committed ones commits a row delta instead: the new data file and Iceberg
//! position deletes of the replaced rows in one snapshot, so another engine sees
//! one row per key. A merge replaces committed data files with one new file, and
//! removing snapshots drops old history. The snapshot
//! summary is stamped with the Kafka offset watermark ([`OffsetWatermark`]) so
//! recovery is catalog-driven, plus the deterministic segment id (the
//! **idempotency key**) and the schema id.
//!
//! Iceberg is the record of every seal: the in-memory catalog is rebuilt from it at
//! start. The sink never
//! gates ingestion liveness — a commit failure is the caller's to retry /
//! reconcile, never a seal blocker.
//!
//! ## What this module does NOT do
//! - It does not read sealed data back for queries: the segments do that.
//! - It does not choose the files of a merge or combine their rows; position
//!   delete files accumulate.
//! - It does not unify the write with `flush.rs`'s own Parquet write yet; for now
//!   the sink writes the segment's rows as its own Iceberg data file from the
//!   captured batches (the parent doc's "a1"). The single-write "a2"
//!   optimization is a separate, regression-gated step.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use futures::StreamExt;
use iceberg::arrow::{arrow_schema_to_schema_auto_assign_ids, schema_to_arrow_schema};
use iceberg::spec::{
    DataContentType, DataFileFormat, ManifestContentType, Schema as IcebergSchema, Struct,
    TableProperties,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator, FileNameGenerator, LocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;
use tokio_util::sync::CancellationToken;

use crate::catalog::Catalog as OlapCatalog;
use crate::catalog::SortedFile;
use crate::iceberg_attach::file_io_props_from_object_store;
use crate::object_storage::ObjectStorageConfig;
use crate::table_settings::TableSettings;

/// Reserved catalog name of the owned Iceberg sink. `FlareDB`'s own tables are
/// read through their segments, so foreign-table features refuse this name.
pub const OWNED_CATALOG_NAME: &str = "flaredb-owned";

/// Snapshot-summary property carrying the Kafka offset watermark of a sealed
/// segment (`<topic>:<partition>=<offset>,…`).
pub const PROP_KAFKA_OFFSETS: &str = "flaredb.kafka.offsets";
/// Snapshot-summary property carrying the sealed segment's deterministic id.
/// The **idempotency key**: a seal is committed at most once.
pub const PROP_SEGMENT_ID: &str = "flaredb.segment_id";
/// Snapshot-summary property carrying the schema id the segment was written with.
pub const PROP_SCHEMA_ID: &str = "flaredb.schema_id";
/// Iceberg **table** property recording the table's declared Arrow schema, every
/// column and nested type, as an Arrow IPC schema message in hex.
///
/// Iceberg stores a declared type as another (millisecond timestamps as µs, `Int16`
/// as `int`) or hands it back changed (`Utf8View` as `Utf8`, a timestamp's `UTC`
/// as `+00:00`, list item names); every read reconstructs the declared schema from
/// this property, on the writer and on a reader with no local state. See
/// [`crate::iceberg_schema`].
pub const PROP_DECLARED_SCHEMA: &str = "flaredb.declared_schema";

/// One committed Iceberg data file backing a sealed segment — the inputs a read
/// reader needs to register it as a native-scan segment (single-copy step 2).
#[derive(Debug, Clone)]
pub struct CommittedDataFile {
    /// The file's identity for as long as it is live: its own name without the
    /// extension ([`data_file_id`]), which the writer gives a unique value per
    /// write. The catalog segment and its index folder are named by it.
    pub id: String,
    /// The data file's object-store URL (e.g. `s3://bucket/wh/…parquet`).
    pub url: String,
    /// Physical row count of the complete data file.
    pub record_count: u64,
    /// Data file size in bytes.
    pub size_bytes: u64,
    /// The order the file records for its rows. A commit sets it from what it
    /// wrote; a captured snapshot only after [`CommittedSnapshot::mark_sorted`].
    pub sorted: Option<Arc<SortedFile>>,
}

/// The identity of the data file at `url`: its name without the extension.
///
/// # Errors
/// The URL names no file.
pub fn data_file_id(url: &str) -> Result<String> {
    let name = url.rsplit('/').next().unwrap_or(url);
    let id = name.strip_suffix(".parquet").unwrap_or(name);
    anyhow::ensure!(
        !matches!(id, "" | "." | ".."),
        "data file '{url}' has no usable file name"
    );
    Ok(id.to_owned())
}

/// Rows of one committed data file that a commit deletes.
#[derive(Debug, Clone)]
pub struct PositionDeletes {
    /// The data file's URL, as the manifest names it.
    pub data_file: String,
    /// The physical row positions to delete.
    pub positions: roaring::RoaringBitmap,
}

/// Rows of a position delete file built and handed to the Parquet writer at once.
pub(crate) const DELETE_CHUNK_ROWS: usize = 8_192;

/// The most keys one batch delete request takes (S3's `DeleteObjects`).
const OBJECT_DELETE_BATCH: usize = 1_000;

/// One immutable Iceberg metadata generation captured for recovery.
///
/// Files, configuration and offsets are resolved from the same loaded table.
/// Data files are ordered by the sequence number of the commit that added them,
/// oldest first ([`live_data_files`]). The committed rows in that order are also
/// the durable upsert truth: shared validity pointers may describe a newer mutable
/// writer generation and must not filter it.
#[derive(Debug)]
pub struct CommittedSnapshot {
    table: Table,
    pub data_files: Vec<CommittedDataFile>,
    pub watermark: Option<OffsetWatermark>,
    pub schema: SchemaRef,
    /// The table's configuration, from the same loaded table as the files.
    pub settings: TableSettings,
}

/// Reconstructed storage state; installing it into a live provider belongs to
/// recovery, after reconciling any uncommitted segments.
#[derive(Debug)]
pub struct CommittedUpsertState {
    pub manager: crate::upsert::manager::PartitionUpsertManager,
    /// Every committed segment is present, including fully superseded segments.
    pub validity: Vec<(String, roaring::RoaringBitmap)>,
}

impl CommittedSnapshot {
    /// Read PK columns in the captured file's physical row order. No reader lock
    /// may be held while this storage I/O runs.
    ///
    /// # Errors
    /// The file is outside this generation, or its data cannot be read.
    pub async fn read_pk_batches(
        &self,
        file: &CommittedDataFile,
        pk_columns: &[String],
    ) -> Result<Vec<RecordBatch>> {
        anyhow::ensure!(
            self.data_files
                .iter()
                .any(|captured| { captured.id == file.id && captured.url == file.url }),
            "PK read is outside the captured Iceberg generation"
        );
        read_pk_columns_via_file_io(&self.table, &file.url, pk_columns).await
    }

    /// Set [`CommittedDataFile::sorted`] for the files whose footer records
    /// that their rows are in the order of `column`.
    ///
    /// # Errors
    /// A manifest or a footer cannot be read.
    pub async fn mark_sorted(&mut self, column: &str) -> Result<()> {
        use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
        let Some((column, field_id)) = sort_field(&self.table, Some(column)) else {
            return Ok(());
        };
        let mut bounds: HashMap<String, Option<iceberg::spec::Datum>> =
            live_data_entries(&self.table)
                .await?
                .into_iter()
                .map(|(entry, _)| {
                    let data_file = entry.data_file();
                    (
                        entry.file_path().to_owned(),
                        data_file.lower_bounds().get(&field_id).cloned(),
                    )
                })
                .collect();
        let table = &self.table;
        let reads: Vec<_> = self
            .data_files
            .iter()
            .map(|file| async move {
                let input = table.file_io().new_input(&file.url)?;
                let metadata = input.metadata().await?;
                let reader = iceberg::arrow::ArrowFileReader::new(metadata, input.reader().await?);
                let builder = ParquetRecordBatchStreamBuilder::new(reader)
                    .await
                    .with_context(|| format!("read the Parquet footer of '{}'", file.url))?;
                let footer = builder.metadata();
                let marked = footer.num_row_groups() > 0
                    && footer.row_groups().iter().all(|group| {
                        group
                            .sorting_columns()
                            .and_then(|sorting| sorting.first())
                            .and_then(|first| usize::try_from(first.column_idx).ok())
                            .and_then(|index| builder.schema().fields().get(index))
                            .is_some_and(|field| field.name() == column)
                    });
                anyhow::Ok(marked)
            })
            .collect();
        let marked: Vec<Result<bool>> = futures::stream::iter(reads)
            .buffered(crate::query_exec::max_concurrent_segment_scans())
            .collect()
            .await;
        for (file, marked) in self.data_files.iter_mut().zip(marked) {
            if marked? {
                file.sorted = Some(Arc::new(SortedFile {
                    column: column.to_owned(),
                    lower: bounds.remove(&file.url).flatten(),
                }));
            }
        }
        Ok(())
    }

    /// The columns whose chunk carries a Parquet bloom filter in every row group
    /// of `file`, read from the footer only.
    ///
    /// # Errors
    /// The file is outside this generation, or its footer cannot be read.
    pub async fn bloom_filter_columns(
        &self,
        file: &CommittedDataFile,
    ) -> Result<std::collections::HashSet<String>> {
        use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
        anyhow::ensure!(
            self.data_files
                .iter()
                .any(|captured| { captured.id == file.id && captured.url == file.url }),
            "footer read is outside the captured Iceberg generation"
        );
        let input = self.table.file_io().new_input(&file.url)?;
        let metadata = input.metadata().await?;
        let reader = iceberg::arrow::ArrowFileReader::new(metadata, input.reader().await?);
        let builder = ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .with_context(|| format!("read the Parquet footer of '{}'", file.url))?;
        let mut columns: Option<std::collections::HashSet<String>> = None;
        for group in builder.metadata().row_groups() {
            let with_bloom: std::collections::HashSet<String> = group
                .columns()
                .iter()
                .filter(|column| column.bloom_filter_offset().is_some())
                .map(|column| column.column_path().string())
                .collect();
            columns = Some(match columns {
                None => with_bloom,
                Some(previous) => previous.intersection(&with_bloom).cloned().collect(),
            });
        }
        Ok(columns.unwrap_or_default())
    }

    /// Rebuild winners from committed physical rows, ignoring unbound local or
    /// shared bitmap caches, into a new keyspace of `store`.
    ///
    /// Committed rows are collected as `(key hash, segment, row)` and sorted;
    /// the last row of each key is its winner. The winners load the keyspace
    /// with fjall's sorted bulk ingestion and give each segment's validity
    /// directly. The collected rows (16 bytes each) are reserved from the
    /// shared pool for the rebuild only; only one file's PK batches are read at
    /// a time.
    ///
    /// When the pool covers every committed row, the files are read once. When
    /// it does not, the reservation is halved until the pool grants it and the
    /// files are read once for each range of key hashes that fits, in
    /// ascending order: a key's rows are all in one range, so its winner is the
    /// same.
    ///
    /// # Errors
    /// A committed file cannot be read or contains invalid primary keys, the pool
    /// cannot cover even [`MIN_REBUILD_BYTES`], or fjall fails.
    pub async fn rebuild_upsert(
        &self,
        pk_columns: &[String],
        store: &Arc<crate::upsert::key_store::UpsertKeyStore>,
    ) -> Result<CommittedUpsertState> {
        use crate::upsert::key_store::StoredLocation;

        let started = std::time::Instant::now();
        let manager =
            crate::upsert::manager::PartitionUpsertManager::new(store, pk_columns.to_vec())?;
        let total_rows = usize::try_from(
            self.data_files
                .iter()
                .map(|file| file.record_count)
                .sum::<u64>(),
        )
        .context("committed row count exceeds usize")?;
        let mut bytes = total_rows.saturating_mul(std::mem::size_of::<KeyRow>());
        let working = loop {
            match store.reserve_working_memory(bytes, "the startup rebuild of the upsert key index")
            {
                Ok(working) => break working,
                Err(error) if bytes / 2 < MIN_REBUILD_BYTES => return Err(error),
                Err(_) => bytes /= 2,
            }
        };
        let mut scan = KeyScan {
            table: self.table.clone(),
            files: self.data_files.clone(),
            pk_columns: pk_columns.to_vec(),
            total_rows,
            capacity: bytes / std::mem::size_of::<KeyRow>(),
            rows: Vec::new(),
            passes: 0,
        };
        let runtime = tokio::runtime::Handle::current();
        // Reading, sorting, the bulk load and the compaction are blocking work:
        // off the async threads.
        let (manager, validity, passes) = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut manager = manager;
            scan.rows.reserve_exact(scan.capacity);
            let segment_ids: Vec<String> = scan.files.iter().map(|file| file.id.clone()).collect();
            let mut validity: Vec<roaring::RoaringBitmap> =
                vec![roaring::RoaringBitmap::new(); segment_ids.len()];
            // The first hash of the next range, until the last one is read.
            let mut next_range = Some(0_u64);
            let mut position = 0;
            manager.bulk_load(std::iter::from_fn(|| {
                while position == scan.rows.len() {
                    let first = next_range?;
                    match runtime.block_on(scan.winners_from(first)) {
                        Ok(last) => next_range = last.checked_add(1),
                        Err(error) => {
                            next_range = None;
                            return Some(Err(error));
                        }
                    }
                    position = 0;
                }
                let row = scan.rows[position];
                position += 1;
                validity[row.segment as usize].insert(row.doc_id);
                Some(Ok((
                    row.hash,
                    StoredLocation::Immutable {
                        segment_id: segment_ids[row.segment as usize].clone(),
                        doc_id: row.doc_id,
                    },
                )))
            }))?;
            let passes = scan.passes;
            drop(scan);
            drop(working);
            let validity: Vec<(String, roaring::RoaringBitmap)> =
                segment_ids.into_iter().zip(validity).collect();
            Ok((manager, validity, passes))
        })
        .await
        .context("the upsert key index rebuild task failed")??;
        tracing::info!(
            keys = manager.len(),
            rows = total_rows,
            segments = self.data_files.len(),
            passes,
            seconds = started.elapsed().as_secs_f64(),
            "rebuilt an upsert key index from Iceberg"
        );
        // Every committed segment is present; absence of a winner means every
        // physical row was superseded, not all-valid.
        Ok(CommittedUpsertState { manager, validity })
    }
}

/// The smallest reservation a rebuild reads the files with, when the pool cannot
/// cover every committed row.
const MIN_REBUILD_BYTES: usize = 1 << 20;

/// One committed row, ordered by key then commit order.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct KeyRow {
    hash: u64,
    segment: u32,
    doc_id: u32,
}

/// The committed key columns of an upsert table, read a range of hashes at a
/// time.
struct KeyScan {
    table: Table,
    /// In commit order.
    files: Vec<CommittedDataFile>,
    pk_columns: Vec<String>,
    total_rows: usize,
    /// The most rows held, as reserved from the pool.
    capacity: usize,
    rows: Vec<KeyRow>,
    passes: usize,
}

impl KeyScan {
    /// Read the files and leave in `rows`, in ascending hash order, the winning
    /// row of each key whose hash is from `first` to the returned hash. The
    /// range ends at `u64::MAX` unless its keys do not fit.
    async fn winners_from(&mut self, first: u64) -> Result<u64> {
        let mut last = u64::MAX;
        let mut read = 0_usize;
        self.rows.clear();
        self.passes += 1;
        for (segment, file) in self.files.iter().enumerate() {
            let segment = u32::try_from(segment).context("more than u32::MAX committed files")?;
            let batches =
                read_pk_columns_via_file_io(&self.table, &file.url, &self.pk_columns).await?;
            let mut doc_id = 0_u32;
            for batch in &batches {
                for row in 0..batch.num_rows() {
                    read += 1;
                    anyhow::ensure!(
                        read <= self.total_rows,
                        "committed file '{}' holds more rows than the table's files record",
                        file.url
                    );
                    let hash =
                        crate::upsert::manager::hash_primary_key(&self.pk_columns, batch, row)?;
                    if (first..=last).contains(&hash) {
                        if self.rows.len() == self.capacity {
                            keep_winners(&mut self.rows);
                            // Too many keys for one range: give the upper half
                            // to a later one.
                            let half = self.rows.len() / 2;
                            if half > self.capacity / 4 {
                                last = self.rows[half].hash - 1;
                                self.rows.truncate(half);
                            }
                        }
                        if hash <= last {
                            self.rows.push(KeyRow {
                                hash,
                                segment,
                                doc_id,
                            });
                        }
                    }
                    doc_id = doc_id
                        .checked_add(1)
                        .context("committed segment row count exceeds u32::MAX")?;
                }
            }
        }
        keep_winners(&mut self.rows);
        Ok(last)
    }
}

/// Sort `rows` and keep the last row of each key, in place.
fn keep_winners(rows: &mut Vec<KeyRow>) {
    rows.sort_unstable();
    let mut winners = 0;
    for index in 0..rows.len() {
        if rows
            .get(index + 1)
            .is_none_or(|next| next.hash != rows[index].hash)
        {
            rows[winners] = rows[index];
            winners += 1;
        }
    }
    rows.truncate(winners);
}

/// A table's Parquet write-tuning config (single-copy sealed storage, step 1).
///
/// Threaded into the sink so the single Iceberg-committed copy of a sealed
/// segment carries the SAME optimizations the local flush write applied
/// (per-column bloom filters + sorted/no-dict delta encodings). Borrowed +
/// `Copy` so callers pass it cheaply from the config they already hold;
/// `default()` (all `None`) yields only the standard row-group sizing — the
/// genuine "no special tuning" case, not a degraded fallback.
#[derive(Debug, Default, Clone, Copy)]
pub struct SegmentWriteConfig<'a> {
    /// Per-column bloom filter configs (column, FPP, optional NDV).
    pub bloom_filter_columns: Option<&'a [crate::catalog::BloomFilterColumnConfig]>,
    /// The table's sorted column (delta-encoded, dictionary disabled).
    pub sorted_column: Option<&'a str>,
    /// High-cardinality columns written without a dictionary (delta-encoded).
    pub no_dictionary_columns: Option<&'a [String]>,
}

/// Where a merged file ends a row group, whichever comes first.
#[derive(Debug, Clone, Copy)]
pub struct RowGroupLimit {
    pub rows: usize,
    pub bytes: usize,
}

/// A merge that certainly did not commit; its file has been removed.
#[derive(Debug)]
pub struct MergeRefused(pub String);

impl std::fmt::Display for MergeRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MergeRefused {}

/// Rolling target of a seal's data file: never roll. A sealed segment is exactly
/// one data file (the catalog records one `parquet_location` per segment), and
/// Iceberg's default target, 512 MiB, would split a larger segment into several.
const SEGMENT_FILE_TARGET_SIZE: usize = usize::MAX;

/// What [`IcebergSink::commit_segment_internal`] did.
enum CommitOutcome {
    /// This call committed the segment.
    New(CommittedSegmentInfo),
    /// The segment id was already committed; the file that commit wrote.
    Existing(CommittedDataFile),
}

impl CommitOutcome {
    fn into_new(self) -> Option<CommittedSegmentInfo> {
        match self {
            Self::New(info) => Some(info),
            Self::Existing(_) => None,
        }
    }
}

/// The result of committing one sealed segment to Iceberg.
///
/// Carries the snapshot id plus the data file(s) written. Single-copy step 4
/// stores a data file's `url` as the segment's `parquet_location`, so the commit
/// is the segment's ONE write and every read path follows that URL back to
/// Iceberg.
#[derive(Debug, Clone)]
pub struct CommittedSegmentInfo {
    /// The snapshot id the commit produced.
    pub snapshot_id: i64,
    /// The data file(s) the commit wrote (one for a bounded sealed segment).
    pub data_files: Vec<CommittedDataFile>,
}

/// A request to commit one sealed segment as an Iceberg snapshot.
///
/// Bundles the data, its identity, the offset watermark, and the write tuning so
/// the commit entry point stays one cohesive argument instead of a long
/// positional list.
#[derive(Debug)]
pub struct SegmentCommit<'a> {
    /// The owned table name (namespaced under the sink's namespace).
    pub table: &'a str,
    /// The committed schema (the post-capture batch schema).
    pub arrow_schema: &'a ArrowSchema,
    /// The segment's rows.
    pub batches: &'a [RecordBatch],
    /// The deterministic segment id (idempotency key).
    pub segment_id: &'a str,
    /// The Kafka offset watermark stamped into the snapshot summary; empty for a
    /// segment with no source offsets (`.load`).
    pub watermark: &'a OffsetWatermark,
    /// The schema id stamped into the snapshot summary.
    pub schema_id: i32,
    /// Parquet write tuning for the committed copy.
    pub write_config: SegmentWriteConfig<'a>,
}

/// The highest Kafka offset, per partition, included in a sealed segment.
///
/// Stamped into the snapshot summary so recovery is catalog-driven rather than
/// file-driven.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetWatermark {
    pub topic: String,
    /// `(partition, last_offset)` pairs, sorted by partition for a deterministic
    /// encoding.
    pub offsets: Vec<(i32, i64)>,
}

impl OffsetWatermark {
    /// Construct a watermark, sorting the offsets by partition.
    #[must_use]
    pub fn new(topic: impl Into<String>, mut offsets: Vec<(i32, i64)>) -> Self {
        offsets.sort_unstable_by_key(|(p, _)| *p);
        Self {
            topic: topic.into(),
            offsets,
        }
    }

    /// The last committed offset of `partition`, if the watermark has one.
    #[must_use]
    pub fn offset(&self, partition: i32) -> Option<i64> {
        self.offsets
            .iter()
            .find(|(candidate, _)| *candidate == partition)
            .map(|(_, offset)| *offset)
    }

    /// Encode as `<topic>:<partition>=<offset>,<partition>=<offset>`.
    ///
    /// Kafka topic names never contain `:` `=` or `,`, so the delimiters are
    /// unambiguous.
    #[must_use]
    pub fn encode(&self) -> String {
        let pairs = self
            .offsets
            .iter()
            .map(|(p, o)| format!("{p}={o}"))
            .collect::<Vec<_>>()
            .join(",");
        format!("{}:{pairs}", self.topic)
    }

    /// Parse the encoding produced by [`OffsetWatermark::encode`].
    ///
    /// # Errors
    /// Malformed input (missing `:`, a non-numeric partition/offset, or an empty
    /// pair) is rejected — there is no lenient fallback.
    pub fn decode(s: &str) -> Result<Self> {
        let (topic, rest) = s
            .split_once(':')
            .with_context(|| format!("watermark missing ':' separator: {s:?}"))?;
        let mut offsets = Vec::new();
        if !rest.is_empty() {
            for pair in rest.split(',') {
                let (p, o) = pair
                    .split_once('=')
                    .with_context(|| format!("watermark pair missing '=': {pair:?}"))?;
                let partition: i32 = p
                    .parse()
                    .with_context(|| format!("watermark partition not an i32: {p:?}"))?;
                let offset: i64 = o
                    .parse()
                    .with_context(|| format!("watermark offset not an i64: {o:?}"))?;
                offsets.push((partition, offset));
            }
        }
        Ok(Self::new(topic.to_owned(), offsets))
    }
}

/// Connection + placement config for the owned-table Iceberg sink.
#[derive(Debug, Clone)]
pub struct IcebergSinkConfig {
    /// Catalog name used when loading the REST catalog.
    pub catalog_name: String,
    /// Iceberg REST catalog URI.
    pub uri: String,
    /// Warehouse location (e.g. `s3://bucket/wh`).
    pub warehouse: String,
    /// Namespace under which owned tables are created.
    pub namespace: String,
    /// Object store backing the warehouse's data files.
    pub object_store: ObjectStorageConfig,
}

/// Commits sealed segments to an owned Iceberg catalog, one snapshot per seal.
///
/// One sink instance per process; tables are created lazily on first seal.
/// Holds a single writable `Arc<dyn Catalog>` (the same handle shape the
/// foreign attach path uses, but used here for writes).
pub struct IcebergSink {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
    maintenance: Arc<tokio::sync::Mutex<()>>,
    closed_generations: std::sync::Mutex<HashMap<String, std::collections::HashSet<String>>>,
}

impl std::fmt::Debug for IcebergSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSink")
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

impl IcebergSink {
    /// Connect to the owned Iceberg REST catalog.
    ///
    /// # Errors
    /// Connection / credential failures are surfaced explicitly (no degraded mode).
    pub async fn connect(config: &IcebergSinkConfig) -> Result<Self> {
        let mut props = file_io_props_from_object_store(&config.object_store);
        props.insert(REST_CATALOG_PROP_URI.to_owned(), config.uri.clone());
        props.insert(
            REST_CATALOG_PROP_WAREHOUSE.to_owned(),
            config.warehouse.clone(),
        );

        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }))
            .load(config.catalog_name.clone(), props)
            .await
            .with_context(|| {
                format!(
                    "failed to connect owned Iceberg sink catalog at uri='{}' (warehouse='{}')",
                    config.uri, config.warehouse
                )
            })?;

        Ok(Self {
            catalog: Arc::new(catalog),
            namespace: NamespaceIdent::new(config.namespace.clone()),
            maintenance: Arc::new(tokio::sync::Mutex::new(())),
            closed_generations: std::sync::Mutex::new(HashMap::new()),
        })
    }

    /// Construct over an already-connected catalog handle (used by tests and by
    /// callers that share one connection).
    #[must_use]
    pub fn with_catalog(catalog: Arc<dyn Catalog>, namespace: &str) -> Self {
        Self {
            catalog,
            namespace: NamespaceIdent::new(namespace.to_owned()),
            maintenance: Arc::new(tokio::sync::Mutex::new(())),
            closed_generations: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Open a sink over a [`crate::iceberg_file_catalog::FileCatalog`] kept in
    /// `catalog_dir` (pointers and lock), with table data and metadata under
    /// `warehouse` read and written through `file_io`. Creates the namespace if it
    /// is missing and uses the same `file_io` to reopen recorded metadata.
    ///
    /// # Errors
    /// The catalog directory is locked by another `FlareDB` process, or the catalog
    /// cannot be opened or the namespace cannot be created.
    pub async fn open_file_catalog(
        catalog_dir: &std::path::Path,
        warehouse: &str,
        file_io: iceberg::io::FileIO,
        namespace: &str,
    ) -> Result<Self> {
        let catalog =
            crate::iceberg_file_catalog::FileCatalog::open(catalog_dir, warehouse, file_io)?;
        let namespace_ident = NamespaceIdent::new(namespace.to_owned());
        if !catalog
            .namespace_exists(&namespace_ident)
            .await
            .context("check file catalog namespace")?
        {
            catalog
                .create_namespace(&namespace_ident, HashMap::new())
                .await
                .with_context(|| format!("create file catalog namespace '{namespace}'"))?;
        }
        Ok(Self::with_catalog(Arc::new(catalog), namespace))
    }

    /// Open the writer's default sink: a file catalog under
    /// `<data_dir>/iceberg_catalog` with its warehouse at `warehouse`, or at
    /// `<data_dir>/warehouse` when none is given.
    ///
    /// An absolute (or relative, made absolute) local path stores table data and
    /// metadata files on local disk. An `s3://bucket/prefix` URL stores them in
    /// the object store `object_store` names, through the same adapter the scan
    /// uses, while the catalog's pointers and lock stay on local disk.
    ///
    /// # Errors
    /// An `s3://` warehouse without object-store configuration, or in another
    /// bucket than the configured one; the warehouse directory cannot be
    /// created; or [`Self::open_file_catalog`] fails.
    pub async fn open_writer_warehouse(
        data_dir: &std::path::Path,
        warehouse: Option<&str>,
        namespace: &str,
        object_store: Option<&crate::object_storage::ObjectStorageConfig>,
    ) -> Result<Self> {
        let (location, file_io) = match warehouse {
            Some(url) if url.starts_with("s3://") => {
                let config = object_store.with_context(|| {
                    format!(
                        "the Iceberg warehouse '{url}' is in S3 but no S3 object store is \
                         configured: set --s3-endpoint, --s3-bucket and the S3 credentials"
                    )
                })?;
                let prefix = format!("s3://{}/", config.bucket);
                anyhow::ensure!(
                    url.starts_with(&prefix),
                    "the Iceberg warehouse '{url}' is not in the configured S3 bucket '{}' \
                     (expected '{prefix}<prefix>')",
                    config.bucket
                );
                let file_io = iceberg::io::FileIOBuilder::new(Arc::new(
                    crate::iceberg_object_store::ObjectStoreStorageFactory::new(config.clone()),
                ))
                .build();
                (url.trim_end_matches('/').to_owned(), file_io)
            }
            local => {
                let path =
                    local.map_or_else(|| data_dir.join("warehouse"), std::path::PathBuf::from);
                let path = std::path::absolute(&path)
                    .with_context(|| format!("resolve warehouse '{}'", path.display()))?;
                std::fs::create_dir_all(&path)
                    .with_context(|| format!("create warehouse '{}'", path.display()))?;
                let location = path
                    .to_str()
                    .with_context(|| format!("warehouse '{}' is not UTF-8", path.display()))?
                    .to_owned();
                let file_io =
                    iceberg::io::FileIOBuilder::new(Arc::new(iceberg::io::LocalFsStorageFactory))
                        .build();
                (location, file_io)
            }
        };
        Self::open_file_catalog(
            &data_dir.join("iceberg_catalog"),
            &location,
            file_io,
            namespace,
        )
        .await
    }

    /// Called under shared maintenance before native DROP publication.
    pub fn fence_table_generation(&self, table: &str, native_uuid: &str) -> Result<()> {
        self.closed_generations
            .lock()
            .map_err(|error| anyhow::anyhow!("generation fence poisoned: {error}"))?
            .entry(table.to_owned())
            .or_default()
            .insert(native_uuid.to_owned());
        Ok(())
    }
    /// Reopen a generation whose DROP was refused before anything was removed.
    pub fn reopen_table_generation(&self, table: &str, native_uuid: &str) -> Result<()> {
        let mut closed = self
            .closed_generations
            .lock()
            .map_err(|error| anyhow::anyhow!("generation fence poisoned: {error}"))?;
        if let Some(generations) = closed.get_mut(table) {
            generations.remove(native_uuid);
            if generations.is_empty() {
                closed.remove(table);
            }
        }
        drop(closed);
        Ok(())
    }
    pub fn maintenance_gate(&self) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&self.maintenance)
    }

    /// DROP publication; caller owns the complete storage transaction gate.
    pub(crate) async fn drop_owned_table_under_maintenance(&self, table: &str) -> Result<()> {
        self.catalog
            .drop_table(&self.table_ident(table))
            .await
            .context("publish owned DROP")
    }

    fn table_ident(&self, table: &str) -> TableIdent {
        TableIdent::new(self.namespace.clone(), table.to_owned())
    }

    /// The owned Iceberg table `table`, which must exist: a table is created when it
    /// is registered, never by a commit.
    async fn load_required_table(&self, table: &str) -> Result<Table> {
        self.load_committed_table(table)
            .await?
            .with_context(|| format!("owned Iceberg table '{table}' does not exist"))
    }

    /// Create the owned Iceberg table `table` with `schema` (the table's full
    /// runtime schema) and every configured setting as a table property, in one
    /// `create_table` call.
    ///
    /// This is the durable half of table creation; [`Self::create_table`] also
    /// registers the table in the in-memory catalog.
    ///
    /// # Errors
    /// The table already exists in Iceberg, its generation was dropped, or the
    /// catalog refuses the creation.
    pub async fn create_iceberg_table(
        &self,
        table: &str,
        schema: &ArrowSchema,
        settings: &TableSettings,
        native_uuid: &str,
    ) -> Result<Table> {
        let _maintenance = self.maintenance.lock().await;
        self.create_iceberg_table_unlocked(table, schema, settings, Some(native_uuid))
            .await
    }

    async fn create_iceberg_table_unlocked(
        &self,
        table: &str,
        arrow_schema: &ArrowSchema,
        settings: &TableSettings,
        native_uuid: Option<&str>,
    ) -> Result<Table> {
        if let (Some(native_uuid), Some(closed)) = (
            native_uuid,
            self.closed_generations
                .lock()
                .map_err(|error| anyhow::anyhow!("generation fence poisoned: {error}"))?
                .get(table),
        ) {
            anyhow::ensure!(
                !closed.contains(native_uuid),
                "sealed table generation has been dropped; reopen ingestion for the new table UUID"
            );
        }
        if !self
            .catalog
            .namespace_exists(&self.namespace)
            .await
            .context("namespace_exists failed")?
        {
            // Ignore an AlreadyExists race with another creator.
            let _ = self
                .catalog
                .create_namespace(&self.namespace, HashMap::new())
                .await;
        }
        let ident = self.table_ident(table);
        anyhow::ensure!(
            !self
                .catalog
                .table_exists(&ident)
                .await
                .context("table_exists failed")?,
            "table '{table}' already exists in Iceberg"
        );

        // Iceberg has no millisecond/second timestamp and stores some scalar types
        // as another: write the nearest type it has and record the declared schema,
        // so every read reconstructs it exactly.
        let normalized = crate::iceberg_schema::normalize_scalar_types_for_iceberg(
            &crate::iceberg_schema::normalize_arrow_schema_for_iceberg(arrow_schema),
        );
        let schema = arrow_schema_to_schema_auto_assign_ids(&normalized)
            .with_context(|| format!("failed to convert schema for owned table '{table}'"))?;
        let mut table_props = HashMap::new();
        table_props.insert(
            TableProperties::PROPERTY_METADATA_DELETE_AFTER_COMMIT_ENABLED.to_owned(),
            "true".to_owned(),
        );
        table_props.insert(
            PROP_DECLARED_SCHEMA.to_owned(),
            crate::iceberg_schema::encode_declared_schema(arrow_schema)?,
        );
        table_props.extend(settings.to_properties()?);
        let creation = TableCreation::builder()
            .name(table.to_owned())
            .schema(schema)
            .properties(table_props)
            .build();
        self.catalog
            .create_table(&self.namespace, creation)
            .await
            .with_context(|| format!("failed to create owned Iceberg table '{table}'"))
    }

    /// Create table `name`: its Iceberg table at once, with `base_schema` plus the
    /// columns its transforms derive and every setting as a table property, then
    /// the table in the in-memory `catalog`.
    ///
    /// Nothing is created if a setting is invalid or the name is taken in the
    /// catalog or in Iceberg. A name Iceberg already holds is refused, not
    /// adopted: its committed state is rebuilt only by startup recovery.
    ///
    /// # Errors
    /// The settings are invalid, the name is taken, or the Iceberg creation fails.
    pub async fn create_table(
        &self,
        catalog: &RwLock<OlapCatalog>,
        name: &str,
        base_schema: &ArrowSchema,
        settings: TableSettings,
    ) -> Result<()> {
        let _maintenance = self.maintenance.lock().await;
        let full_schema = crate::catalog::runtime_schema(name, base_schema, &settings)?;
        let known = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
            .get_table(name)
            .is_some();
        anyhow::ensure!(!known, "table '{name}' already exists");
        // The table's identity is its Iceberg UUID, the same after every restart.
        let created = self
            .create_iceberg_table_unlocked(name, &full_schema, &settings, None)
            .await?;
        let table_uuid = created.metadata().uuid().to_string();
        catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
            .create_table_with_uuid(name, base_schema, settings, &table_uuid)
            .with_context(|| {
                format!("table '{name}' was created in Iceberg but not registered in memory")
            })
    }

    /// The settings of `table` with `change` applied, if the result is valid and
    /// keeps the table's columns.
    fn planned_settings(
        catalog: &RwLock<OlapCatalog>,
        table: &str,
        change: impl FnOnce(&mut TableSettings),
    ) -> Result<TableSettings> {
        let catalog = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        let table_metadata = catalog
            .get_table(table)
            .with_context(|| format!("table '{table}' not found"))?;
        let mut settings = table_metadata.settings().clone();
        change(&mut settings);
        let schema = catalog.validate_settings(table, &settings)?;
        anyhow::ensure!(
            schema.fields() == table_metadata.schema().fields(),
            "the change would alter the columns of table '{table}'; \
             changing a table's columns is not supported"
        );
        drop(catalog);
        Ok(settings)
    }

    /// Change a table's settings: validate the result, commit it as one
    /// `update_table_properties` transaction on the table's Iceberg properties, and
    /// only then apply it to the in-memory `catalog`. A rejected change commits
    /// nothing; a change that alters no property commits nothing.
    ///
    /// # Errors
    /// The table is unknown, the changed settings are invalid, or the commit fails.
    pub async fn update_table_config(
        &self,
        catalog: &RwLock<OlapCatalog>,
        table: &str,
        change: impl FnOnce(&mut TableSettings),
    ) -> Result<()> {
        let _maintenance = self.maintenance.lock().await;
        let settings = Self::planned_settings(catalog, table, change)?;
        let tbl = self.load_required_table(table).await?;
        let properties = tbl.metadata().properties();
        let mut update = None;
        for (name, json) in settings.encode()? {
            let current = properties.get(name);
            if current == json.as_ref() {
                continue;
            }
            let action = update
                .take()
                .unwrap_or_else(|| Transaction::new(&tbl).update_table_properties());
            update = Some(match json {
                Some(json) => action.set(name.to_owned(), json),
                None => action.remove(name.to_owned()),
            });
        }
        if let Some(action) = update {
            let tx = Transaction::new(&tbl);
            action
                .apply(tx)
                .context("build update-properties action")?
                .commit(self.catalog.as_ref())
                .await
                .with_context(|| format!("commit configuration properties of '{table}'"))?;
        }
        catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
            .apply_config(table, |current| *current = settings)
            .with_context(|| {
                format!("configuration of '{table}' was committed to Iceberg but not applied")
            })
    }

    /// Record that the stream is consumed up to `position` when there are no
    /// rows to commit with it: every row read was replaced by rows that are
    /// already saved. The position is a table property, merged with the ones the
    /// seal commits record.
    ///
    /// # Errors
    /// The table is not the generation `table_uuid` names, or the commit fails.
    pub async fn commit_position(
        &self,
        table: &str,
        table_uuid: &str,
        position: OffsetWatermark,
    ) -> Result<()> {
        let _maintenance = self.maintenance.lock().await;
        let tbl = self.load_required_table(table).await?;
        anyhow::ensure!(
            tbl.metadata().uuid().to_string() == table_uuid,
            "table '{table}' was dropped and created again"
        );
        let mut recorded = None;
        if let Some(encoded) = tbl.metadata().properties().get(PROP_KAFKA_OFFSETS) {
            merge_ancestry_watermark(&mut recorded, OffsetWatermark::decode(encoded)?)?;
        }
        merge_ancestry_watermark(&mut recorded, position)?;
        let recorded = recorded.context("a stream position names no partition")?;
        let tx = Transaction::new(&tbl);
        let action = tx
            .update_table_properties()
            .set(PROP_KAFKA_OFFSETS.to_owned(), recorded.encode());
        action
            .apply(tx)
            .context("build update-properties action")?
            .commit(self.catalog.as_ref())
            .await
            .with_context(|| format!("commit the stream position of '{table}'"))?;
        Ok(())
    }

    async fn load_committed_table(&self, table: &str) -> Result<Option<Table>> {
        if !self.catalog.namespace_exists(&self.namespace).await? {
            return Ok(None);
        }
        let ident = self.table_ident(table);
        if !self.catalog.table_exists(&ident).await? {
            return Ok(None);
        }
        Ok(Some(self.catalog.load_table(&ident).await?))
    }

    /// A table's declared schema and its settings, as its Iceberg table holds them.
    ///
    /// # Errors
    /// The table does not exist, its metadata cannot be decoded, or the reader
    /// policy it advertises is not the one this server started with (a policy
    /// cannot be hot edited; roll it out in coordination).
    pub async fn table_definition(&self, table: &str) -> Result<(SchemaRef, TableSettings)> {
        let (schema, settings, _) = self.table_definition_with_uuid(table).await?;
        Ok((schema, settings))
    }

    /// [`Self::table_definition`] and the table's identity: its Iceberg UUID.
    ///
    /// # Errors
    /// As [`Self::table_definition`].
    pub async fn table_definition_with_uuid(
        &self,
        table: &str,
    ) -> Result<(SchemaRef, TableSettings, String)> {
        let loaded = self.load_required_table(table).await?;

        // The Iceberg field ids are Iceberg's bookkeeping, not part of the
        // table's runtime schema.
        let declared = declared_arrow_schema(&loaded)?;
        let fields: Vec<_> = declared
            .fields()
            .iter()
            .map(|field| Arc::new(field.as_ref().clone().with_metadata(HashMap::new())))
            .collect();
        Ok((
            Arc::new(ArrowSchema::new(fields)),
            TableSettings::from_properties(table, loaded.metadata().properties())?,
            loaded.metadata().uuid().to_string(),
        ))
    }

    /// The offsets `table`'s history and its `flaredb.kafka.offsets` property
    /// record, merged per partition: where ingestion resumes (one past each
    /// partition's offset). A `.load` commit and a merge carry none. `None` when
    /// the table is absent or has no source offsets.
    ///
    /// # Errors
    /// Catalog failures or a history `FlareDB` cannot read.
    pub async fn committed_watermark(&self, table: &str) -> Result<Option<OffsetWatermark>> {
        let Some(captured) = self.load_committed_table(table).await? else {
            return Ok(None);
        };
        committed_ancestry(&captured)
    }

    /// Capture the complete committed generation without mixing separate catalog
    /// loads for files, configuration or recovery offsets.
    ///
    /// # Errors
    /// Catalog failures, malformed owned metadata, an unreadable history, or file
    /// planning failures. Only a genuinely absent table returns `None`.
    pub async fn capture_committed_snapshot(
        &self,
        table: &str,
    ) -> Result<Option<CommittedSnapshot>> {
        let Some(captured) = self.load_committed_table(table).await? else {
            return Ok(None);
        };
        let watermark = committed_ancestry(&captured)?;
        let data_files = Self::committed_data_files_from(&captured, table).await?;
        let settings = TableSettings::from_properties(table, captured.metadata().properties())?;
        Ok(Some(CommittedSnapshot {
            schema: declared_arrow_schema(&captured)?,
            table: captured,
            data_files,
            watermark,
            settings,
        }))
    }

    /// Commit a sealed segment: write its rows as an Iceberg data file and append
    /// a snapshot stamped with the watermark, segment id, and schema id.
    ///
    /// **Idempotent on `segment_id`**: if a snapshot already carries this segment
    /// id, returns `Ok(None)` without committing. Otherwise returns
    /// `Ok(Some(snapshot_id))`.
    ///
    /// # Errors
    /// Table creation, data-file write, or commit failures (incl. OCC conflicts —
    /// the caller may retry).
    pub async fn commit_segment(
        &self,
        commit: SegmentCommit<'_>,
    ) -> Result<Option<CommittedSegmentInfo>> {
        Ok(self
            .commit_segment_internal(commit, &[], None)
            .await?
            .into_new())
    }

    /// Commit a sealed segment and return its one data file: the file this call
    /// wrote, or, when the segment id was already committed (a re-seal after a
    /// crash), the file that commit wrote, with no second commit.
    ///
    /// `deletes` are rows of earlier data files that the segment's rows replace.
    /// They are committed as Iceberg position deletes in the same snapshot as
    /// the data file (a row delta); without any the commit is a plain append.
    ///
    /// # Errors
    /// As [`Self::commit_segment`], or the segment is not exactly one data file.
    pub async fn commit_segment_file(
        &self,
        commit: SegmentCommit<'_>,
        deletes: &[PositionDeletes],
        native_uuid: Option<&str>,
    ) -> Result<CommittedDataFile> {
        let segment_id = commit.segment_id.to_owned();
        let files = match self
            .commit_segment_internal(commit, deletes, native_uuid)
            .await?
        {
            CommitOutcome::New(info) => info.data_files,
            CommitOutcome::Existing(file) => vec![file],
        };
        let [file] = <[CommittedDataFile; 1]>::try_from(files).map_err(|files| {
            anyhow::anyhow!(
                "segment '{segment_id}' must be exactly one data file, got {}",
                files.len()
            )
        })?;
        Ok(file)
    }

    /// Refuse a commit for a table generation that a DROP has closed.
    fn ensure_generation_open(&self, table: &str, native_uuid: Option<&str>) -> Result<()> {
        if let Some(closed) = self
            .closed_generations
            .lock()
            .map_err(|error| anyhow::anyhow!("generation fence poisoned: {error}"))?
            .get(table)
        {
            anyhow::ensure!(
                native_uuid.is_some_and(|uuid| !closed.contains(uuid)),
                "sealed table generation has been dropped; reopen ingestion for the new table UUID"
            );
        }
        Ok(())
    }

    /// Write `batches`, rows of `table` in the order they are to be stored, as one
    /// data file of the table that no snapshot holds yet: the input of
    /// [`Self::commit_merge`]. The rows are taken one batch at a time, and a row
    /// group ends at `row_group`.
    ///
    /// # Errors
    /// The table does not exist, a batch cannot be read or written, or the rows
    /// make other than one file.
    pub async fn write_data_file(
        &self,
        table: &str,
        batches: impl futures::Stream<Item = Result<RecordBatch>> + Unpin,
        write_config: SegmentWriteConfig<'_>,
        row_group: RowGroupLimit,
    ) -> Result<iceberg::spec::DataFile> {
        let tbl = self.load_required_table(table).await?;
        let schema = declared_arrow_schema(&tbl)?;
        let props = build_segment_writer_properties(schema.as_ref(), write_config)
            .into_builder()
            .set_max_row_group_row_count(Some(row_group.rows))
            .set_max_row_group_bytes(Some(row_group.bytes))
            .build();
        let files = write_batches_as_data_files(&tbl, batches, props, SEGMENT_FILE_TARGET_SIZE)
            .await
            .with_context(|| format!("failed to write Iceberg data file for '{table}'"))?;
        let [file] = <[iceberg::spec::DataFile; 1]>::try_from(files).map_err(|files| {
            anyhow::anyhow!(
                "the rows of '{table}' made {} data files, not one",
                files.len()
            )
        })?;
        Ok(file)
    }

    /// The Arrow schema the rows of `table`'s data files are stored as.
    ///
    /// # Errors
    /// The table does not exist.
    pub async fn data_file_schema(&self, table: &str) -> Result<SchemaRef> {
        let tbl = self.load_required_table(table).await?;
        let schema: ArrowSchema = tbl.metadata().current_schema().as_ref().try_into()?;
        Ok(Arc::new(schema))
    }

    /// `file`, written with its rows in the order of `column`, as a segment
    /// records it.
    ///
    /// # Errors
    /// The table does not exist or the file has no usable name.
    pub async fn sorted_data_file(
        &self,
        table: &str,
        file: &iceberg::spec::DataFile,
        column: Option<&str>,
    ) -> Result<CommittedDataFile> {
        let tbl = self.load_required_table(table).await?;
        committed_file(file, sort_field(&tbl, column))
    }

    /// Delete the data file at `url`, which no commit holds.
    ///
    /// # Errors
    /// The table does not exist.
    pub async fn remove_data_file(&self, table: &str, url: &str) -> Result<()> {
        let tbl = self.load_required_table(table).await?;
        remove_files(&tbl, table, &[url.to_owned()]).await;
        Ok(())
    }

    /// Commit a merge: one snapshot that removes the data files at `replaced` and
    /// adds `merged` ([`Self::write_data_file`]), which holds their rows. The
    /// snapshot carries `segment_id` and no stream position, and `merged` takes
    /// the largest data sequence number of the files it replaces, so it keeps
    /// their place in the commit order. Saves may commit meanwhile.
    ///
    /// A call may be repeated after an error that is not [`MergeRefused`]: when
    /// `merged` is live the commit is done. A caller repeats only before
    /// anything else can merge `merged` again, which is why that is the whole
    /// test: one merge runs at a time, and it ends its retries before the next.
    /// A repeat after `merged` was itself replaced is not supported.
    ///
    /// # Errors
    /// [`MergeRefused`] when no commit holds `merged`, which is then removed: a
    /// replaced file is not live, a row of the table is deleted, or the catalog
    /// refused the commit. After any other error the outcome is unknown and
    /// `merged` is left.
    pub async fn commit_merge(
        &self,
        table: &str,
        replaced: &[String],
        merged: iceberg::spec::DataFile,
        segment_id: &str,
        native_uuid: Option<&str>,
    ) -> Result<CommittedDataFile> {
        let _maintenance = self.maintenance.lock().await;
        let file = committed_file(&merged, None)?;
        let tbl = self.load_required_table(table).await?;
        let entries = live_data_entries(&tbl).await?;
        if entries
            .iter()
            .any(|(entry, _)| entry.file_path() == file.url)
        {
            return Ok(file);
        }
        let mut wanted: HashSet<&str> = replaced.iter().map(String::as_str).collect();
        let mut sequence_number = None;
        let old_files: Vec<_> = entries
            .into_iter()
            .filter(|(entry, _)| wanted.remove(entry.file_path()))
            .map(|(entry, sequence)| {
                sequence_number = sequence_number.max(Some(sequence));
                entry.data_file().clone()
            })
            .collect();
        let refusal = if let Err(error) = self.ensure_generation_open(table, native_uuid) {
            Some(format!("{error:#}"))
        } else if !wanted.is_empty() {
            Some(format!(
                "a merge of '{table}' replaces files that are not live: {wanted:?}"
            ))
        } else if holds_deletes(&tbl).await? {
            // The rewrite action refuses this too, but only at the commit, with
            // an error that does not say whether anything was sent.
            Some(format!(
                "a merge of '{table}' is not possible: rows of the table are deleted"
            ))
        } else {
            None
        };
        if let Some(refusal) = refusal {
            remove_files(&tbl, table, std::slice::from_ref(&file.url)).await;
            return Err(MergeRefused(refusal).into());
        }
        let sequence_number = sequence_number.context("a merge replaces no files")?;
        let properties = HashMap::from([(PROP_SEGMENT_ID.to_owned(), segment_id.to_owned())]);
        let tx = Transaction::new(&tbl);
        let mut action = tx
            .rewrite_files()
            .add_file(merged)
            .set_data_sequence_number(sequence_number)
            .set_snapshot_properties(properties);
        for old in old_files {
            action = action.delete_file(old);
        }
        let applied = match action.apply(tx) {
            Ok(applied) => applied,
            Err(error) => {
                remove_files(&tbl, table, std::slice::from_ref(&file.url)).await;
                return Err(MergeRefused(format!("build rewrite-files action: {error}")).into());
            }
        };
        if let Err(error) = applied.commit(self.catalog.as_ref()).await {
            let message = format!("failed to commit the merge of '{table}': {error}");
            if is_refusal(&error) {
                remove_files(&tbl, table, std::slice::from_ref(&file.url)).await;
                return Err(MergeRefused(message).into());
            }
            return Err(anyhow::Error::new(error).context(message));
        }
        Ok(file)
    }

    /// Remove the snapshots `snapshot_ids`, the oldest of the table's history,
    /// from `table`'s metadata, never the current one, writing every stream
    /// position the table holds to its `flaredb.kafka.offsets` property in the
    /// same commit, also when there is none: a history cut short without the
    /// property is refused at startup. The commit also has the catalog delete
    /// old metadata versions as they leave its log. Files are not deleted.
    ///
    /// # Errors
    /// A snapshot is the current one, the named snapshots are not the oldest of
    /// the history (it is no longer what they were chosen from), the history
    /// cannot be read, or the commit fails.
    pub async fn remove_snapshots(&self, table: &str, snapshot_ids: &[i64]) -> Result<()> {
        // Held from reading the positions to the commit: every writer of the
        // property holds it, so a commit retried on a newer table cannot write an
        // older position over a newer one.
        let _maintenance = self.maintenance.lock().await;
        let tbl = self.load_required_table(table).await?;
        ensure_oldest(&tbl, snapshot_ids)?;
        let position =
            committed_ancestry(&tbl)?.unwrap_or_else(|| OffsetWatermark::new(table, Vec::new()));
        let tx = Transaction::new(&tbl);
        let applied = tx
            .update_table_properties()
            .set(PROP_KAFKA_OFFSETS.to_owned(), position.encode())
            // Also here, for a table created without it.
            .set(
                TableProperties::PROPERTY_METADATA_DELETE_AFTER_COMMIT_ENABLED.to_owned(),
                "true".to_owned(),
            )
            .apply(tx)
            .context("build update-properties action")?;
        // Only the named snapshots: no age or count rule of Iceberg's own.
        let applied = applied
            .expire_snapshots()
            .expire_snapshot_ids(snapshot_ids.iter().copied())
            .expire_older_than_ms(0)
            .apply(applied)
            .context("build expire-snapshots action")?;
        applied
            .commit(self.catalog.as_ref())
            .await
            .with_context(|| format!("remove snapshots of '{table}'"))?;
        Ok(())
    }

    /// Delete `files` of `table`, which no snapshot uses, as many at a time as
    /// the store takes. A file that cannot be deleted is logged and left; the
    /// others are still deleted. `cancel` stops between batches.
    pub(crate) async fn delete_files(
        &self,
        table: &Table,
        files: &[String],
        cancel: &CancellationToken,
    ) {
        // An object store deletes many keys in one request; a local disk has no
        // such call, and each file is then a batch of its own.
        let batch = if files.first().is_some_and(|url| url.starts_with("s3://")) {
            OBJECT_DELETE_BATCH
        } else {
            1
        };
        for chunk in files.chunks(batch) {
            if cancel.is_cancelled() {
                return;
            }
            let paths = futures::stream::iter(chunk.to_vec()).boxed();
            if let Err(error) = table.file_io().delete_stream(paths).await {
                // An object store names each failed key as it is tried; of a
                // larger batch only its size and first file are repeated here.
                tracing::warn!(
                    table = %table.identifier().name(),
                    first_file = chunk.first(),
                    files = chunk.len(),
                    "failed to delete files no snapshot uses: {error}"
                );
            }
        }
    }

    async fn commit_segment_internal(
        &self,
        commit: SegmentCommit<'_>,
        deletes: &[PositionDeletes],
        native_uuid: Option<&str>,
    ) -> Result<CommitOutcome> {
        let _maintenance = self.maintenance.lock().await;
        self.ensure_generation_open(commit.table, native_uuid)?;
        let SegmentCommit {
            table,
            arrow_schema,
            batches,
            segment_id,
            watermark,
            schema_id,
            write_config,
        } = commit;
        let tbl = self.load_required_table(table).await?;

        let order = sort_field(&tbl, write_config.sorted_column);
        if let Some(file) = committed_segment_file(&tbl, segment_id).await? {
            // Already committed (re-seal / retry after a crash): no second commit;
            // report the file that commit wrote.
            return Ok(CommitOutcome::Existing(committed_file(&file, order)?));
        }

        let props = build_segment_writer_properties(arrow_schema, write_config);
        let rows = futures::stream::iter(batches.iter().cloned().map(Ok));
        let data_files = write_batches_as_data_files(&tbl, rows, props, SEGMENT_FILE_TARGET_SIZE)
            .await
            .with_context(|| format!("failed to write Iceberg data file for '{table}'"))?;

        // Capture each data file's URL/size/rows BEFORE `add_data_files` consumes
        // the `Vec<DataFile>` — single-copy step 4 stores the URL as the segment's
        // `parquet_location`.
        let committed_files: Vec<CommittedDataFile> = data_files
            .iter()
            .map(|file| committed_file(file, order))
            .collect::<Result<_>>()?;

        // Every file this attempt writes, removed if nothing can have committed it.
        let mut written: Vec<String> = committed_files
            .iter()
            .map(|file| file.url.clone())
            .collect();

        let mut props = HashMap::new();
        props.insert(PROP_KAFKA_OFFSETS.to_owned(), watermark.encode());
        props.insert(PROP_SEGMENT_ID.to_owned(), segment_id.to_owned());
        props.insert(PROP_SCHEMA_ID.to_owned(), schema_id.to_string());

        let applied = match seal_transaction(&tbl, data_files, deletes, props, &mut written).await {
            Ok(applied) => applied,
            Err(error) => {
                // Nothing has gone to the catalog.
                remove_files(&tbl, table, &written).await;
                return Err(error.context(format!(
                    "failed to prepare the Iceberg commit for '{table}'"
                )));
            }
        };
        // The commit returns the table as it committed it, so nothing that can
        // fail over the network follows a successful commit: the rows are saved
        // and the caller has to publish them.
        let committed = match applied.commit(self.catalog.as_ref()).await {
            Ok(committed) => committed,
            Err(error) => {
                remove_refused_files(&tbl, table, &error, &written).await;
                return Err(error)
                    .with_context(|| format!("failed to commit Iceberg snapshot for '{table}'"));
            }
        };

        let snapshot_id = committed
            .metadata()
            .current_snapshot_id()
            .context("owned table has no snapshot after its commit")?;
        Ok(CommitOutcome::New(CommittedSegmentInfo {
            snapshot_id,
            data_files: committed_files,
        }))
    }

    /// The owned table's current snapshot id, if the table exists and is
    /// non-empty. Phase 5d: the cold-scan segment is bound to this snapshot — it
    /// references all committed data files cumulatively, so scanning it serves
    /// exactly the committed set.
    #[must_use]
    pub async fn current_snapshot_id(&self, table: &str) -> Option<i64> {
        let tbl = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .ok()?;
        tbl.metadata().current_snapshot_id()
    }

    /// Read-only owned catalog. All metadata mutations belong to gated sink APIs.
    #[must_use]
    pub fn catalog(&self) -> Arc<dyn Catalog> {
        Arc::new(crate::owned_catalog_read::ReadOnlyOwnedCatalog::new(
            Arc::clone(&self.catalog),
        ))
    }

    /// The owned namespace under which tables are created.
    #[must_use]
    pub const fn namespace(&self) -> &NamespaceIdent {
        &self.namespace
    }

    /// The set of segment ids already committed to Iceberg for `table` (from the
    /// `flaredb.segment_id` stamped in each snapshot summary).
    ///
    /// Empty if the table does not exist yet.
    pub async fn committed_segment_ids(&self, table: &str) -> HashSet<String> {
        let Ok(tbl) = self.catalog.load_table(&self.table_ident(table)).await else {
            return HashSet::new();
        };
        tbl.metadata()
            .snapshots()
            .filter_map(|s| {
                s.summary()
                    .additional_properties
                    .get(PROP_SEGMENT_ID)
                    .cloned()
            })
            .collect()
    }

    /// The current Kafka offset watermark for `table` (the `flaredb.kafka.offsets`
    /// of its latest snapshot), if present. `None` for an unknown table or a snapshot with no
    /// watermark.
    pub async fn current_watermark(&self, table: &str) -> Option<OffsetWatermark> {
        let tbl = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .ok()?;
        let snapshot = tbl.metadata().current_snapshot()?;
        let encoded = snapshot
            .summary()
            .additional_properties
            .get(PROP_KAFKA_OFFSETS)?;
        OffsetWatermark::decode(encoded).ok()
    }

    /// The committed data files of `table`'s current snapshot — one per sealed
    /// segment, each a Parquet file at an object-store URL. A reader with no local config
    /// registers these as native-scan segments to serve `SELECT *` over committed
    /// data straight from Iceberg (single-copy step 2). Empty for an unknown or
    /// never-committed table.
    ///
    /// # Errors
    /// Scan-plan failures.
    pub async fn committed_data_files(&self, table: &str) -> Result<Vec<CommittedDataFile>> {
        if !self.catalog.table_exists(&self.table_ident(table)).await? {
            return Ok(Vec::new());
        }
        let tbl = self.load_owned_table(table).await?;
        Self::committed_data_files_from(&tbl, table).await
    }

    pub async fn load_owned_table(&self, table: &str) -> Result<Table> {
        self.catalog
            .load_table(&self.table_ident(table))
            .await
            .with_context(|| format!("load authoritative owned table '{table}'"))
    }

    pub async fn committed_data_files_from(
        tbl: &Table,
        table: &str,
    ) -> Result<Vec<CommittedDataFile>> {
        if tbl.metadata().current_snapshot_id().is_none() {
            return Ok(Vec::new());
        }
        live_data_files(tbl)
            .await
            .with_context(|| format!("read the committed data files of '{table}'"))
    }

    /// The table's Arrow schema, derived from its current Iceberg schema — what a
    /// reader registers the table with (no local state needed).
    pub async fn table_arrow_schema(&self, table: &str) -> Option<SchemaRef> {
        let tbl = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .ok()?;
        declared_arrow_schema(&tbl).ok()
    }

    /// List the owned tables in the sink's namespace (table discovery).
    ///
    /// # Errors
    /// Catalog listing failure.
    pub async fn list_owned_tables(&self) -> Result<Vec<String>> {
        // A warehouse nobody has written to has no namespace yet, and no tables.
        if !self.catalog.namespace_exists(&self.namespace).await? {
            return Ok(Vec::new());
        }
        let idents = self
            .catalog
            .list_tables(&self.namespace)
            .await
            .context("list owned Iceberg tables")?;
        Ok(idents.into_iter().map(|t| t.name).collect())
    }
}

/// The current snapshot and each one it came from, newest first, as far as the
/// table still holds them.
pub(crate) fn snapshot_chain(table: &Table) -> Vec<iceberg::spec::SnapshotRef> {
    let metadata = table.metadata_ref();
    metadata
        .current_snapshot_id()
        .map(|id| iceberg::util::snapshot::ancestors_of(&metadata, id).collect())
        .unwrap_or_default()
}

/// Refuse `snapshot_ids` unless they are the oldest snapshots of the current
/// one's history: removing them then leaves one unbroken chain.
fn ensure_oldest(table: &Table, snapshot_ids: &[i64]) -> Result<()> {
    let wanted: HashSet<i64> = snapshot_ids.iter().copied().collect();
    anyhow::ensure!(
        table
            .metadata()
            .current_snapshot_id()
            .is_none_or(|current| !wanted.contains(&current)),
        "the current snapshot cannot be removed"
    );
    let chain: Vec<i64> = snapshot_chain(table)
        .iter()
        .map(|snapshot| snapshot.snapshot_id())
        .collect();
    anyhow::ensure!(
        wanted.iter().all(|id| chain.contains(id)),
        "a snapshot to remove is not in the history"
    );
    anyhow::ensure!(
        chain[chain.len() - wanted.len()..]
            .iter()
            .all(|id| wanted.contains(id)),
        "the snapshots to remove are not the oldest of the history"
    );
    Ok(())
}

/// Check the history of this captured snapshot's ancestry, excluding detached
/// snapshots, and merge the offsets it records with the ones the table property
/// holds, per partition, the higher of the two.
///
/// Each remaining snapshot is a seal (an append, or a row delta recorded as an
/// overwrite), which carries a segment id and a position, or a merge (a
/// replace), which carries a segment id and no position. Older snapshots may
/// have been removed: the walk ends at the first parent the table no longer
/// holds. Removing them writes the position property first
/// ([`IcebergSink::remove_snapshots`]), so a history cut short without it was cut
/// by another tool, and a position may be lost: that is refused. A tool that cuts
/// it after the property was written cannot be told apart.
fn committed_ancestry(table: &Table) -> Result<Option<OffsetWatermark>> {
    let mut visited = HashSet::new();
    let mut segment_ids = HashSet::new();
    let mut watermark: Option<OffsetWatermark> = None;
    let recorded = table.metadata().properties().get(PROP_KAFKA_OFFSETS);
    let mut next = table.metadata().current_snapshot_id();
    while let Some(id) = next {
        anyhow::ensure!(visited.insert(id), "cycle in owned snapshot ancestry");
        let Some(snapshot) = table.metadata().snapshot_by_id(id) else {
            anyhow::ensure!(
                visited.len() > 1,
                "the current snapshot {id} is not in the table metadata"
            );
            anyhow::ensure!(
                recorded.is_some(),
                "owned snapshot history is cut short and the table has no {PROP_KAFKA_OFFSETS} \
                 property: another tool removed snapshots, so a stream position may be lost"
            );
            break;
        };
        let properties = &snapshot.summary().additional_properties;
        let operation = &snapshot.summary().operation;
        anyhow::ensure!(
            !matches!(operation, iceberg::spec::Operation::Delete),
            "owned recovery cannot read a delete snapshot ({id})"
        );
        let segment_id = properties
            .get(PROP_SEGMENT_ID)
            .context("owned snapshot is missing its segment identity")?;
        anyhow::ensure!(
            segment_ids.insert(segment_id),
            "duplicate segment identity in owned snapshot ancestry"
        );
        let encoded = properties.get(PROP_KAFKA_OFFSETS);
        if matches!(operation, iceberg::spec::Operation::Replace) {
            anyhow::ensure!(
                encoded.is_none(),
                "owned merge snapshot {id} carries a Kafka watermark"
            );
        } else {
            let encoded = encoded.context("owned snapshot is missing its Kafka watermark")?;
            merge_ancestry_watermark(&mut watermark, OffsetWatermark::decode(encoded)?)?;
        }
        next = snapshot.parent_snapshot_id();
    }
    if let Some(encoded) = recorded {
        merge_ancestry_watermark(&mut watermark, OffsetWatermark::decode(encoded)?)?;
    }
    Ok(watermark)
}

fn merge_ancestry_watermark(
    merged: &mut Option<OffsetWatermark>,
    incoming: OffsetWatermark,
) -> Result<()> {
    // A segment with no source offsets (`.load`) says nothing about any topic.
    if incoming.offsets.is_empty() {
        return Ok(());
    }
    let Some(current) = merged else {
        *merged = Some(incoming);
        return Ok(());
    };
    anyhow::ensure!(
        current.topic == incoming.topic,
        "owned snapshot ancestry contains different Kafka topics"
    );
    for (partition, offset) in incoming.offsets {
        if let Some((_, prior)) = current.offsets.iter_mut().find(|(p, _)| *p == partition) {
            *prior = (*prior).max(offset);
        } else {
            current.offsets.push((partition, offset));
        }
    }
    current
        .offsets
        .sort_unstable_by_key(|(partition, _)| *partition);
    Ok(())
}

/// Every live data file of `table`'s current snapshot, ordered by the data
/// sequence number of the commit that added it.
///
/// A file is identified by its own name ([`data_file_id`]), which holds for as
/// long as it is live, whatever snapshots are removed. A seal adds one data file
/// per commit, so the sequence numbers give the commit order of the seals, which
/// the upsert rebuild needs. A merged file carries the newest sequence number of
/// all, not the age of its rows: nothing may read age from this order once files
/// are merged, and merging an upsert table would need the sequence number of its
/// inputs kept.
///
/// Cost: one manifest-list read plus one read per manifest, each once through the
/// table's object cache and shared with the subsequent scan planning.
async fn live_data_files(table: &Table) -> Result<Vec<CommittedDataFile>> {
    let mut ordered = Vec::new();
    for (manifest_file_entry, sequence_number) in live_data_entries(table).await? {
        let url = manifest_file_entry.file_path().to_owned();
        ordered.push((
            sequence_number,
            CommittedDataFile {
                id: data_file_id(&url)?,
                record_count: manifest_file_entry.record_count(),
                size_bytes: manifest_file_entry.file_size_in_bytes(),
                url,
                sorted: None,
            },
        ));
    }
    ordered.sort_by_key(|(sequence_number, _)| *sequence_number);
    let mut ids = HashSet::with_capacity(ordered.len());
    for (_, file) in &ordered {
        anyhow::ensure!(
            ids.insert(file.id.as_str()),
            "two live data files are named '{}'",
            file.id
        );
    }
    Ok(ordered.into_iter().map(|(_, file)| file).collect())
}

/// Whether `table`'s current snapshot has any delete file.
async fn holds_deletes(table: &Table) -> Result<bool> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(false);
    };
    let manifests = table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .context("load the current snapshot's manifest list")?;
    Ok(manifests
        .entries()
        .iter()
        .any(|manifest| manifest.content == ManifestContentType::Deletes))
}

/// The live data file entries of `table`'s current snapshot, each with its data
/// sequence number. Delete manifests hold no data files.
async fn live_data_entries(table: &Table) -> Result<Vec<(iceberg::spec::ManifestEntryRef, i64)>> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(Vec::new());
    };
    // Read the manifest list and manifests through the table's own object cache:
    // the same parsed documents the subsequent `TableScan` planning reads.
    let manifests = table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .context("load the current snapshot's manifest list")?;
    // Manifest reads are I/O-bound; read them concurrently under the same bound
    // as segment scans.
    let reads: Vec<_> = manifests
        .entries()
        .iter()
        .filter(|manifest_file| manifest_file.content == ManifestContentType::Data)
        .map(|manifest_file| async move {
            table
                .manifest_reader()
                .read(manifest_file)
                .await
                .with_context(|| format!("load manifest '{}'", manifest_file.manifest_path))
        })
        .collect();
    let read = futures::stream::iter(reads)
        .buffered(crate::query_exec::max_concurrent_segment_scans())
        .collect::<Vec<_>>()
        .await;
    let mut entries = Vec::new();
    for manifest in read {
        for entry in manifest?.entries() {
            if !entry.is_alive() {
                continue;
            }
            let sequence_number = entry.sequence_number().with_context(|| {
                format!("data file '{}' has no sequence number", entry.file_path())
            })?;
            entries.push((entry.clone(), sequence_number));
        }
    }
    Ok(entries)
}

fn declared_arrow_schema(table: &Table) -> Result<SchemaRef> {
    let arrow: ArrowSchema = table.metadata().current_schema().as_ref().try_into()?;
    let declared = crate::iceberg_schema::declared_schema(&arrow, table.metadata().properties())
        .with_context(|| format!("owned table '{}'", table.identifier().name()))?;
    Ok(Arc::new(declared))
}

/// Read a committed Iceberg data file's primary-key columns (in physical row
/// order) via the table's `FileIO`. Backend-agnostic: works for the live S3
/// object store AND a local-FS / in-memory test catalog (unlike the S3-only
/// `record_batch_stream`). Row positions are preserved through the projection, so
/// the doc-ids derived from the rebuilt PK index align with the validity bitmap
/// applied on the full scan.
pub(crate) async fn read_pk_columns_via_file_io(
    table: &Table,
    url: &str,
    pk_cols: &[String],
) -> Result<Vec<RecordBatch>> {
    read_pk_columns_bounded(table, url, pk_cols).await
}

/// The schema of `file` with each column's type the table declares for it, so
/// a read returns the declared Arrow type, not the type the data file stores.
fn declared_projection(file: &ArrowSchema, declared: &ArrowSchema) -> Result<SchemaRef> {
    let fields = file
        .fields()
        .iter()
        .map(|f| {
            let field = declared
                .field_with_name(f.name())
                .with_context(|| format!("column '{}' is not in the table schema", f.name()))?;
            Ok(Arc::new(field.clone().with_nullable(f.is_nullable())))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(ArrowSchema::new(fields)))
}

pub(crate) async fn read_pk_columns_bounded(
    table: &Table,
    url: &str,
    pk_cols: &[String],
) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    stream_pk_columns_bounded(table, url, pk_cols, |batch| {
        batches.push(batch);
        Ok(())
    })
    .await?;
    Ok(batches)
}

pub(crate) async fn stream_pk_columns_bounded(
    table: &Table,
    url: &str,
    pk_cols: &[String],
    mut consume: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<()> {
    use parquet::arrow::ProjectionMask;
    use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
    let input = table.file_io().new_input(url)?;
    let metadata = input.metadata().await?;
    let reader = input.reader().await?;
    let reader = iceberg::arrow::ArrowFileReader::new(metadata, reader);
    let reader: Box<dyn parquet::arrow::async_reader::AsyncFileReader> = Box::new(reader);
    let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
    let arrow_schema = builder.schema();
    let indices = pk_cols
        .iter()
        .map(|c| {
            arrow_schema
                .index_of(c)
                .with_context(|| format!("PK column '{c}' not in data file '{url}'"))
        })
        .collect::<Result<Vec<usize>>>()?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
    let declared = declared_arrow_schema(table)?;
    let mut reader = builder
        .with_projection(mask)
        .build()
        .with_context(|| format!("build parquet reader for '{url}'"))?;
    // The projection's declared schema, computed once for every batch.
    let target = declared_projection(reader.schema(), &declared)?;
    while let Some(batch) = reader.next().await {
        let batch = batch.with_context(|| format!("read PK batch from '{url}'"))?;
        consume(crate::iceberg_schema::cast_batch_to_schema(
            &batch, &target,
        )?)?;
    }
    Ok(())
}

/// `column` and its field id in `table`, when it is a column of the table:
/// the order a file of it records when written for a sorted column.
fn sort_field<'a>(table: &Table, column: Option<&'a str>) -> Option<(&'a str, i32)> {
    let column = column?;
    let field = table.metadata().current_schema().field_by_name(column)?;
    Some((column, field.id))
}

/// A data file just written or added, as a segment records it; `order` is the
/// column its rows are in the order of ([`sort_field`]).
fn committed_file(
    data_file: &iceberg::spec::DataFile,
    order: Option<(&str, i32)>,
) -> Result<CommittedDataFile> {
    Ok(CommittedDataFile {
        id: data_file_id(data_file.file_path())?,
        url: data_file.file_path().to_owned(),
        record_count: data_file.record_count(),
        size_bytes: data_file.file_size_in_bytes(),
        sorted: order.map(|(column, id)| {
            Arc::new(SortedFile {
                column: column.to_owned(),
                lower: data_file.lower_bounds().get(&id).cloned(),
            })
        }),
    })
}

/// The data file of the commit that recorded `segment_id`, if the table still
/// holds that snapshot: what a retried save or merge returns.
async fn committed_segment_file(
    table: &Table,
    segment_id: &str,
) -> Result<Option<iceberg::spec::DataFile>> {
    let Some(snapshot_id) = snapshot_id_for_segment(table, segment_id) else {
        return Ok(None);
    };
    let mut files = files_added_by_snapshot(table, snapshot_id).await?;
    anyhow::ensure!(
        files.len() == 1,
        "segment '{segment_id}' is committed as {} data files, not one",
        files.len()
    );
    Ok(Some(files.remove(0)))
}

/// The data files one snapshot added, read from that snapshot's own manifests
/// (not every file of the table).
async fn files_added_by_snapshot(
    table: &Table,
    snapshot_id: i64,
) -> Result<Vec<iceberg::spec::DataFile>> {
    let snapshot = table
        .metadata()
        .snapshot_by_id(snapshot_id)
        .with_context(|| format!("snapshot {snapshot_id} is absent from the table metadata"))?
        .clone();
    let manifests = table.manifest_list_reader(&snapshot).load().await?;
    let mut files = Vec::new();
    for manifest_file in manifests.entries().iter().filter(|manifest| {
        manifest.content == ManifestContentType::Data
            && manifest.added_snapshot_id == snapshot_id
            && manifest.has_added_files()
    }) {
        let manifest = table.manifest_reader().read(manifest_file).await?;
        for entry in manifest.entries() {
            if entry.status() == iceberg::spec::ManifestStatus::Added {
                files.push(entry.data_file().clone());
            }
        }
    }
    Ok(files)
}

/// Whether the catalog certainly applied nothing of a commit that failed with
/// `error`: `CatalogCommitConflicts`
/// (the REST catalog's 409, a `FileCatalog` requirement conflict) and
/// `TableNotFound` (the REST 404, a missing `FileCatalog` pointer). Every other
/// kind may arrive AFTER the pointer swap — a REST `update_table` that already
/// returned 200 can still fail while building the returned `Table`
/// (`PreconditionFailed` from encryption metadata, `DataInvalid` from table
/// properties) — so deleting then would remove a committed file. `ErrorKind` is
/// non-exhaustive, so anything not named here is not a refusal.
fn is_refusal(error: &iceberg::Error) -> bool {
    matches!(
        error.kind(),
        iceberg::ErrorKind::CatalogCommitConflicts | iceberg::ErrorKind::TableNotFound
    )
}

/// Delete `written`, the files of an attempt the catalog refused with `error`,
/// and only those of a refused one ([`is_refusal`]).
async fn remove_refused_files(
    table: &Table,
    name: &str,
    error: &iceberg::Error,
    written: &[String],
) {
    if is_refusal(error) {
        remove_files(table, name, written).await;
    }
}

/// Delete `written`, the files of an abandoned commit attempt, best effort: a
/// failure is logged and the caller still returns its own error. A file that
/// was never created is not an error.
async fn remove_files(table: &Table, name: &str, written: &[String]) {
    for url in written {
        if let Err(delete) = table.file_io().delete(url).await {
            tracing::warn!(
                table = %name,
                file = %url,
                error = %delete,
                "failed to delete a file of an abandoned commit",
            );
        }
    }
}

/// Write the position delete files of `deletes` and stage them with
/// `data_files`: an append, or a row delta when rows are deleted. Every file
/// this may create is added to `written` before it is created.
async fn seal_transaction(
    table: &Table,
    data_files: Vec<iceberg::spec::DataFile>,
    deletes: &[PositionDeletes],
    props: HashMap<String, String>,
    written: &mut Vec<String>,
) -> Result<Transaction> {
    let delete_files = write_position_delete_files(table, deletes, written)
        .await
        .context("failed to write position delete files")?;
    let tx = Transaction::new(table);
    if delete_files.is_empty() {
        tx.fast_append()
            .add_data_files(data_files)
            .set_snapshot_properties(props)
            .apply(tx)
            .context("failed to build fast-append action")
    } else {
        tx.row_delta()
            .add_data_files(data_files)
            .add_delete_files(delete_files)
            .set_snapshot_properties(props)
            .apply(tx)
            .context("failed to build row-delta action")
    }
}

/// One Iceberg position delete file per data file, written concurrently under
/// the per-segment I/O bound. A file per data file lets the commit check that
/// each referenced file is still live, and readers open only the deletes of the
/// files they read.
async fn write_position_delete_files(
    table: &Table,
    deletes: &[PositionDeletes],
    written: &mut Vec<String>,
) -> Result<Vec<iceberg::spec::DataFile>> {
    if deletes.is_empty() {
        return Ok(Vec::new());
    }
    let schema = Arc::new(
        IcebergSchema::builder()
            .with_fields(vec![
                iceberg::metadata_columns::delete_file_path_field().clone(),
                iceberg::metadata_columns::delete_file_pos_field().clone(),
            ])
            .build()
            .context("position delete schema")?,
    );
    let arrow_schema: Arc<ArrowSchema> =
        Arc::new(schema_to_arrow_schema(&schema).context("position delete arrow schema")?);
    let location_generator =
        DefaultLocationGenerator::new(table.metadata()).context("location generator")?;
    let name_generator = DefaultFileNameGenerator::new(
        uuid::Uuid::now_v7().to_string(),
        Some("deletes".to_owned()),
        DataFileFormat::Parquet,
    );
    let writer_builder = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema);
    let names: Vec<String> = deletes
        .iter()
        .map(|_| name_generator.generate_file_name())
        .collect();
    // Collected first: a borrowing closure inside the stream makes the caller's
    // future not `Send`.
    let writes: Vec<_> = deletes
        .iter()
        .zip(names)
        .map(|(delete, name)| {
            let location = location_generator.generate_location(None, &name);
            written.push(location.clone());
            write_position_delete_file(table, &writer_builder, &arrow_schema, delete, location)
        })
        .collect();
    // Every write finishes before an error is returned, so the caller's cleanup
    // cannot race one.
    futures::stream::iter(writes)
        .buffer_unordered(crate::query_exec::max_concurrent_segment_scans())
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect()
}

/// Write `delete`'s positions, in ascending order as the spec requires, to
/// `location` one chunk at a time.
async fn write_position_delete_file(
    table: &Table,
    writer_builder: &ParquetWriterBuilder,
    arrow_schema: &Arc<ArrowSchema>,
    delete: &PositionDeletes,
    location: String,
) -> Result<iceberg::spec::DataFile> {
    let output = table.file_io().new_output(location)?;
    let mut writer = writer_builder.build(output).await?;
    let mut positions = delete.positions.iter().map(i64::from);
    loop {
        let chunk = Int64Array::from_iter_values(positions.by_ref().take(DELETE_CHUNK_ROWS));
        if chunk.is_empty() {
            break;
        }
        let paths = StringArray::from_iter_values(std::iter::repeat_n(
            delete.data_file.as_str(),
            chunk.len(),
        ));
        let batch = RecordBatch::try_new(
            Arc::clone(arrow_schema),
            vec![Arc::new(paths), Arc::new(chunk)],
        )
        .context("position delete batch")?;
        writer.write(&batch).await?;
    }
    let mut files = writer.close().await?;
    anyhow::ensure!(
        files.len() == 1,
        "a position delete file of '{}' was written as {} files",
        delete.data_file,
        files.len()
    );
    files
        .remove(0)
        .content(DataContentType::PositionDeletes)
        .partition(Struct::empty())
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .referenced_data_file(Some(delete.data_file.clone()))
        .build()
        .context("build the position delete file entry")
}

/// Find the snapshot whose summary carries `flaredb.segment_id == segment_id`.
fn snapshot_id_for_segment(table: &Table, segment_id: &str) -> Option<i64> {
    table.metadata().snapshots().find_map(|snap| {
        (snap.summary().additional_properties.get(PROP_SEGMENT_ID) == Some(&segment_id.to_owned()))
            .then(|| snap.snapshot_id())
    })
}

/// Build the `WriterProperties` for a sealed segment from the table's write
/// config, reusing the SAME `build_writer_properties` the local flush write uses
/// (segment.rs) so the single Iceberg copy is byte-for-byte tuned identically.
fn build_segment_writer_properties(
    arrow_schema: &ArrowSchema,
    write_config: SegmentWriteConfig<'_>,
) -> WriterProperties {
    let schema: SchemaRef = Arc::new(arrow_schema.clone());
    let sorting = crate::segment::resolve_sorting_columns(&schema, write_config.sorted_column);
    crate::segment::build_writer_properties(
        write_config.bloom_filter_columns,
        sorting,
        &schema,
        write_config.sorted_column,
        write_config.no_dictionary_columns,
    )
}

/// Write `batches` as Iceberg data file(s) under the table's
/// warehouse location via iceberg-rust's `DataFileWriter` (which derives the
/// `DataFile` descriptor + column stats for us).
///
/// `props` shapes the written Parquet (per-column bloom filters, sorted/no-dict
/// encodings, row-group sizing). Single-copy sealed storage: the one Iceberg
/// copy carries the SAME optimizations the local flush write used to apply.
///
/// Files are named the way Iceberg's own writers name them: a fresh `UUIDv7`
/// prefix (the version iceberg-rust's `DataFusion` writer uses,
/// `physical_plan/write.rs`) under `DefaultFileNameGenerator`, which renders
/// `{prefix}-{count:05}[-{suffix}].{format}`. Every write therefore gets unique
/// names, so a path never comes to hold different contents — what the footer
/// cache (and Phase 4's file metadata cache) relies on. The segment id lives
/// only in the commit's snapshot summary (`flaredb.segment_id`), never in the
/// file name.
async fn write_batches_as_data_files(
    table: &Table,
    mut batches: impl futures::Stream<Item = Result<RecordBatch>> + Unpin,
    props: WriterProperties,
    target_file_size: usize,
) -> Result<Vec<iceberg::spec::DataFile>> {
    let location_generator =
        DefaultLocationGenerator::new(table.metadata()).context("location generator")?;
    let file_name_generator = DefaultFileNameGenerator::new(
        uuid::Uuid::now_v7().to_string(),
        None,
        DataFileFormat::Parquet,
    );
    let parquet_writer_builder =
        ParquetWriterBuilder::new(props, table.metadata().current_schema().clone());
    let rolling = RollingFileWriterBuilder::new(
        parquet_writer_builder,
        target_file_size,
        table.file_io().clone(),
        location_generator,
        file_name_generator,
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .context("build data writer")?;

    // Re-wrap each batch with the table's arrow schema so field-id metadata and
    // nullability match what the writer expects, casting any column whose type
    // differs — specifically millisecond/second timestamps the table stores as µs
    // (ms→µs is a lossless ×1000 widening). Non-timestamp columns are reused
    // zero-copy.
    let table_arrow: Arc<ArrowSchema> = Arc::new(
        table
            .metadata()
            .current_schema()
            .as_ref()
            .try_into()
            .context("derive arrow schema from table")?,
    );
    let written = async {
        while let Some(batch) = batches.next().await {
            // One cast handles both the dictionary-encoded capture columns and
            // the Iceberg timestamp/narrowing bridge.
            let aligned = crate::iceberg_schema::cast_batch_to_schema(&batch?, &table_arrow)
                .context("align batch to table schema")?;
            writer.write(aligned).await.context("write batch")?;
        }
        anyhow::Ok(())
    }
    .await;
    let closed = writer.close().await.context("close data writer");
    let Err(error) = written else {
        return closed;
    };
    // No commit will hold what was written of the file.
    if let Ok(files) = closed {
        let urls: Vec<String> = files.iter().map(|f| f.file_path().to_owned()).collect();
        remove_files(table, table.identifier().name(), &urls).await;
    }
    Err(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn recovery_sink() -> (tempfile::TempDir, IcebergSink, SchemaRef) {
        use datafusion::arrow::datatypes::{DataType, Field};
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};

        let directory = tempfile::tempdir().expect("warehouse");
        let catalog = MemoryCatalogBuilder::default()
            .load(
                "owned",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    directory
                        .path()
                        .to_str()
                        .expect("warehouse path")
                        .to_owned(),
                )]),
            )
            .await
            .expect("memory catalog");
        let sink = IcebergSink::with_catalog(Arc::new(catalog), "recovery");
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        (directory, sink, schema)
    }

    fn recovery_upsert_config() -> crate::upsert::UpsertConfig {
        crate::upsert::UpsertConfig {
            mode: crate::upsert::UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
        }
    }

    /// The `events` table as a writer creates it, with `config` as its upsert rule.
    async fn create_upsert_events(
        sink: &IcebergSink,
        schema: &SchemaRef,
        config: &crate::upsert::UpsertConfig,
    ) {
        sink.create_iceberg_table(
            "events",
            schema,
            &TableSettings {
                upsert: Some(config.clone()),
                ..TableSettings::default()
            },
            "native-uuid",
        )
        .await
        .expect("create the events table");
    }

    async fn commit_recovery_rows(
        sink: &IcebergSink,
        schema: &SchemaRef,
        partition: i32,
        offset: i64,
        keys: Vec<i64>,
    ) {
        use datafusion::arrow::array::Int64Array;

        let batch =
            RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(Int64Array::from(keys))])
                .expect("PK batch");
        sink.commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: schema,
            batches: &[batch],
            segment_id: &format!("events__p{partition}__o{offset}"),
            watermark: &OffsetWatermark::new("source", vec![(partition, offset)]),
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("commit physical PK rows");
    }

    /// The row delta refuses a position delete whose data file is not live, and
    /// a data file the table already holds.
    #[tokio::test]
    async fn a_row_delta_checks_its_files_against_the_table() {
        use iceberg::spec::{DataFileBuilder, DataFileFormat};

        let (_directory, sink, schema) = recovery_sink().await;
        create_upsert_events(&sink, &schema, &recovery_upsert_config()).await;
        commit_recovery_rows(&sink, &schema, 0, 1, vec![1]).await;
        let table = sink
            .catalog
            .load_table(&sink.table_ident("events"))
            .await
            .expect("table");
        let live = table
            .scan()
            .build()
            .expect("scan")
            .plan_files()
            .await
            .expect("plan")
            .next()
            .await
            .expect("a data file")
            .expect("data file task")
            .data_file_path()
            .to_owned();
        let file = |content, path: &str| {
            let mut builder = DataFileBuilder::default();
            builder
                .content(content)
                .file_path(path.to_owned())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(1)
                .record_count(1)
                .partition(Struct::empty())
                .partition_spec_id(table.metadata().default_partition_spec_id());
            builder
        };
        let refusal = async |action: iceberg::transaction::RowDeltaAction| {
            let tx = Transaction::new(&table);
            let tx = action.apply(tx).expect("apply");
            format!(
                "{}",
                tx.commit(sink.catalog.as_ref()).await.expect_err("refused")
            )
        };

        let delete = file(DataContentType::PositionDeletes, "file:///deletes.parquet")
            .referenced_data_file(Some("file:///gone.parquet".to_owned()))
            .build()
            .expect("delete file");
        let message = refusal(
            Transaction::new(&table)
                .row_delta()
                .add_delete_files([delete]),
        )
        .await;
        assert!(message.contains("is not live"), "{message}");

        let again = file(DataContentType::Data, &live)
            .build()
            .expect("data file");
        let message = refusal(Transaction::new(&table).row_delta().add_data_files([again])).await;
        assert!(message.contains("already referenced"), "{message}");
    }

    #[tokio::test]
    async fn creation_cannot_recreate_a_dropped_native_generation() {
        let (_directory, sink, schema) = recovery_sink().await;
        let settings = TableSettings {
            upsert: Some(recovery_upsert_config()),
            ..TableSettings::default()
        };
        sink.fence_table_generation("events", "old-native-uuid")
            .unwrap();
        let error = sink
            .create_iceberg_table("events", &schema, &settings, "old-native-uuid")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("generation has been dropped"));
        assert!(
            !sink
                .catalog()
                .namespace_exists(sink.namespace())
                .await
                .unwrap()
        );
        sink.create_iceberg_table("events", &schema, &settings, "new-native-uuid")
            .await
            .unwrap();
        let table = sink.load_owned_table("events").await.unwrap();
        assert!(
            table
                .metadata()
                .properties()
                .contains_key(crate::table_settings::PROP_UPSERT_CONFIG)
        );
    }

    #[tokio::test]
    async fn upsert_configuration_is_durable_before_first_data_publication() {
        let (_directory, sink, schema) = recovery_sink().await;
        let config = recovery_upsert_config();
        create_upsert_events(&sink, &schema, &config).await;
        let empty = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(empty.settings.upsert, Some(config.clone()));
        assert!(empty.data_files.is_empty());
        assert!(empty.watermark.is_none());
        commit_recovery_rows(&sink, &schema, 0, 10, vec![1]).await;
        let committed = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(committed.settings.upsert, Some(config));
        assert_eq!(committed.data_files.len(), 1);
    }

    /// The `events` table of a writer, with no settings.
    async fn create_events_table(sink: &IcebergSink, schema: &SchemaRef) {
        sink.create_iceberg_table("events", schema, &TableSettings::default(), "native-uuid")
            .await
            .expect("create the events table");
    }

    fn file_name(url: &str) -> String {
        std::path::Path::new(url)
            .file_name()
            .and_then(std::ffi::OsStr::to_str)
            .expect("data file has a name")
            .to_owned()
    }

    /// Append one Iceberg snapshot from a raw `fast_append`, so a test can stamp
    /// whatever summary properties it wants. The seal always stamps
    /// `flaredb.segment_id`; this stands in for metadata the sink must refuse.
    async fn append_raw_snapshot(
        sink: &IcebergSink,
        schema: &SchemaRef,
        properties: std::collections::HashMap<String, String>,
    ) {
        use datafusion::arrow::array::Int64Array;

        let table = sink.load_owned_table("events").await.expect("load events");
        let batch = RecordBatch::try_new(
            Arc::clone(schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .expect("raw batch");
        let props = build_segment_writer_properties(schema.as_ref(), SegmentWriteConfig::default());
        let files = write_batches_as_data_files(
            &table,
            futures::stream::iter([Ok(batch)]),
            props,
            SEGMENT_FILE_TARGET_SIZE,
        )
        .await
        .expect("write a raw data file");
        let tx = Transaction::new(&table);
        let applied = tx
            .fast_append()
            .add_data_files(files)
            .set_snapshot_properties(properties)
            .apply(tx)
            .expect("build the raw fast-append action");
        applied
            .commit(sink.catalog.as_ref())
            .await
            .expect("commit the raw snapshot");
    }

    /// The metadata versions of `events` on disk.
    fn metadata_versions(directory: &std::path::Path) -> usize {
        let mut pending = vec![directory.to_path_buf()];
        let mut versions = 0;
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                } else if path.to_str().unwrap().ends_with(".metadata.json") {
                    versions += 1;
                }
            }
        }
        versions
    }

    /// Commit a property change, and wait for the versions that left the log to
    /// be deleted.
    async fn set_property(sink: &IcebergSink, name: &str, value: Option<&str>) {
        let table = sink.load_owned_table("events").await.unwrap();
        let tx = Transaction::new(&table);
        let action = tx.update_table_properties();
        let action = match value {
            Some(value) => action.set(name.to_owned(), value.to_owned()),
            None => action.remove(name.to_owned()),
        };
        action
            .apply(tx)
            .unwrap()
            .commit(sink.catalog.as_ref())
            .await
            .unwrap();
    }

    async fn settles_at(directory: &std::path::Path, versions: usize) {
        for _ in 0..500 {
            if metadata_versions(directory) == versions {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(metadata_versions(directory), versions);
    }

    /// The log keeps Iceberg's 100 previous versions, and what leaves it is
    /// deleted, also for a table created without the property.
    #[tokio::test]
    async fn old_metadata_versions_are_deleted_as_they_leave_the_log() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (directory, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        create_events_table(&sink, &schema).await;
        for number in 0..110 {
            set_property(&sink, "test.number", Some(&number.to_string())).await;
        }
        settles_at(directory.path(), 101).await;

        // A table from before the property: versions pile up unnoticed.
        set_property(
            &sink,
            TableProperties::PROPERTY_METADATA_DELETE_AFTER_COMMIT_ENABLED,
            None,
        )
        .await;
        set_property(&sink, "test.number", Some("again")).await;
        settles_at(directory.path(), 103).await;
        // The removal's commit turns it on, and drops one version itself.
        sink.remove_snapshots("events", &[]).await.unwrap();
        settles_at(directory.path(), 103).await;
        set_property(&sink, "test.number", Some("once more")).await;
        settles_at(directory.path(), 103).await;
    }

    #[tokio::test]
    async fn only_the_oldest_snapshots_can_be_removed() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (_directory, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        create_events_table(&sink, &schema).await;
        let mut ids = Vec::new();
        for offset in 0..3 {
            append_raw_snapshot(
                &sink,
                &schema,
                std::collections::HashMap::from([
                    (
                        PROP_KAFKA_OFFSETS.to_owned(),
                        OffsetWatermark::new("events", vec![(0, offset)]).encode(),
                    ),
                    (PROP_SEGMENT_ID.to_owned(), format!("save-{offset}")),
                ]),
            )
            .await;
            ids.push(sink.current_snapshot_id("events").await.unwrap());
        }

        for refused in [vec![ids[1]], vec![ids[2], ids[1], ids[0]], vec![ids[0], 7]] {
            sink.remove_snapshots("events", &refused)
                .await
                .expect_err("not the oldest snapshots");
        }
        sink.remove_snapshots("events", &ids[..2]).await.unwrap();
        let table = sink.load_owned_table("events").await.unwrap();
        assert_eq!(table.metadata().snapshots().len(), 1);
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_deleted_does_not_stop_the_others() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (directory, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        create_events_table(&sink, &schema).await;
        let table = sink.load_owned_table("events").await.unwrap();
        let paths: Vec<std::path::PathBuf> = ["a", "b", "c"]
            .map(|name| directory.path().join(name))
            .to_vec();
        std::fs::write(&paths[0], "x").unwrap();
        // Removing a file fails on a directory.
        std::fs::create_dir(&paths[1]).unwrap();
        std::fs::write(&paths[2], "x").unwrap();
        let urls: Vec<String> = paths
            .iter()
            .map(|path| path.to_str().unwrap().to_owned())
            .collect();

        sink.delete_files(&table, &urls, &CancellationToken::new())
            .await;

        assert_eq!(
            paths.iter().map(|p| p.exists()).collect::<Vec<_>>(),
            [false, true, false]
        );
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        std::fs::write(&paths[0], "x").unwrap();
        sink.delete_files(&table, &urls, &cancelled).await;
        assert!(paths[0].exists(), "a cancelled removal deletes no more");
    }

    /// A snapshot without `flaredb.segment_id` is another tool's commit; the
    /// history is refused.
    #[tokio::test]
    async fn a_snapshot_without_a_segment_id_is_an_error() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (_directory, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        create_events_table(&sink, &schema).await;
        append_raw_snapshot(
            &sink,
            &schema,
            std::collections::HashMap::from([(
                PROP_KAFKA_OFFSETS.to_owned(),
                OffsetWatermark::new("events", vec![(0, 1)]).encode(),
            )]),
        )
        .await;
        let error = sink
            .capture_committed_snapshot("events")
            .await
            .expect_err("a commit without a segment id must be refused");
        assert!(
            format!("{error:#}").contains("missing its segment identity"),
            "{error:#}"
        );
    }

    /// One segment id stamped into two commits is a save committed twice; the
    /// history is refused.
    #[tokio::test]
    async fn a_segment_id_claimed_by_two_commits_is_an_error() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (_directory, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        create_events_table(&sink, &schema).await;
        for offset in [1, 2] {
            append_raw_snapshot(
                &sink,
                &schema,
                std::collections::HashMap::from([
                    (
                        PROP_KAFKA_OFFSETS.to_owned(),
                        OffsetWatermark::new("events", vec![(0, offset)]).encode(),
                    ),
                    (PROP_SEGMENT_ID.to_owned(), "events__p0__o1".to_owned()),
                ]),
            )
            .await;
        }
        let error = sink
            .capture_committed_snapshot("events")
            .await
            .expect_err("two commits claiming one segment id must be refused");
        assert!(
            format!("{error:#}").contains("duplicate segment identity"),
            "{error:#}"
        );
    }

    /// Snapshots another tool removed, with no position written, may have held a
    /// stream position: refused. Removed by the sink, the history reads, the
    /// current snapshot stays, and a table without any position carries an empty
    /// one that a later position joins.
    #[tokio::test]
    async fn a_history_cut_short_needs_the_position_property() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (_directory, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        create_events_table(&sink, &schema).await;
        for (segment_id, id) in [("events-load-a", 1), ("events-load-b", 2)] {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![id]))],
            )
            .expect("batch");
            sink.commit_segment(SegmentCommit {
                table: "events",
                arrow_schema: &schema,
                batches: std::slice::from_ref(&batch),
                segment_id,
                watermark: &OffsetWatermark::new("events", Vec::new()),
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .expect("commit")
            .expect("snapshot");
        }
        let table = sink.load_owned_table("events").await.expect("load events");
        let current = table.metadata().current_snapshot_id().expect("current");
        let first = table
            .metadata()
            .current_snapshot()
            .and_then(|snapshot| snapshot.parent_snapshot_id())
            .expect("parent");

        let error = sink
            .remove_snapshots("events", &[current])
            .await
            .expect_err("the current snapshot is never removed");
        assert!(
            format!("{error:#}").contains("the current snapshot cannot be removed"),
            "{error:#}"
        );

        let tx = Transaction::new(&table);
        let applied = tx
            .expire_snapshots()
            .expire_snapshot_ids([first])
            .apply(tx)
            .expect("build the expire action");
        applied
            .commit(sink.catalog.as_ref())
            .await
            .expect("another tool removes the first snapshot");
        let error = sink
            .capture_committed_snapshot("events")
            .await
            .expect_err("a history cut short without the property is refused");
        assert!(format!("{error:#}").contains("cut short"), "{error:#}");

        // The property the sink writes when it removes snapshots makes the same
        // history readable.
        sink.remove_snapshots("events", &[])
            .await
            .expect_err("the history cannot be read, so no position is written");
        let table = sink.load_owned_table("events").await.expect("load events");
        let tx = Transaction::new(&table);
        let applied = tx
            .update_table_properties()
            .set(
                PROP_KAFKA_OFFSETS.to_owned(),
                OffsetWatermark::new("events", Vec::new()).encode(),
            )
            .apply(tx)
            .expect("build the property action");
        applied
            .commit(sink.catalog.as_ref())
            .await
            .expect("write an empty position");
        let view = sink
            .capture_committed_snapshot("events")
            .await
            .expect("readable")
            .expect("table");
        assert_eq!(view.data_files.len(), 2);
        assert_eq!(view.watermark, None);
        let uuid = table.metadata().uuid().to_string();
        sink.commit_position("events", &uuid, OffsetWatermark::new("topic", vec![(0, 7)]))
            .await
            .expect("a position joins the empty property");
        assert_eq!(
            sink.committed_watermark("events").await.expect("watermark"),
            Some(OffsetWatermark::new("topic", vec![(0, 7)]))
        );
    }

    /// FLA-252: manifest reads go through the table's `ObjectCache`, so a data
    /// file -> seal mapping and the `TableScan` that follows it read every
    /// manifest once, not once each. Proven by deleting the manifest list and
    /// manifests after the first walk: only the cache can serve the second.
    #[tokio::test]
    async fn manifest_reads_share_the_table_object_cache() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (directory, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().expect("script data dir");
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        create_events_table(&sink, &schema).await;
        let rows = |ids: &[i64]| {
            vec![
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(ids.to_vec()))],
                )
                .expect("sealed batch"),
            ]
        };
        for (offset, ids) in [(10, [1]), (20, [2])] {
            crate::test_utils::seal_plain(
                &sink,
                data.path(),
                "events",
                Arc::clone(&schema),
                rows(&ids),
                0,
                offset,
            )
            .await;
        }
        let table = sink.load_owned_table("events").await.expect("load events");
        let first = live_data_files(&table).await.expect("first manifest walk");
        assert_eq!(first.len(), 2, "one data file per seal");
        let metadata_dir = directory
            .path()
            .join("warehouse")
            .join("flaredb")
            .join("events")
            .join("metadata");
        let mut removed = 0;
        for entry in std::fs::read_dir(&metadata_dir).expect("metadata directory") {
            let path = entry.expect("metadata entry").path();
            if path
                .extension()
                .is_some_and(|extension| extension == "avro")
            {
                std::fs::remove_file(&path).expect("remove metadata file");
                removed += 1;
            }
        }
        assert!(
            removed >= 2,
            "the manifest list and manifests were written: {removed}"
        );
        let second = live_data_files(&table)
            .await
            .expect("the second walk is served by the table's object cache");
        assert_eq!(
            second
                .iter()
                .map(|file| file.url.as_str())
                .collect::<Vec<_>>(),
            first
                .iter()
                .map(|file| file.url.as_str())
                .collect::<Vec<_>>()
        );
    }

    /// A seal writes its data file before it commits. When the catalog refuses
    /// with `CatalogCommitConflicts` (REST 409, nothing applied), that file is
    /// unreferenced and must be deleted.
    #[tokio::test]
    async fn a_catalog_commit_conflict_leaves_no_data_file_behind() {
        let (_directory, files) =
            commit_with_fault(iceberg::ErrorKind::CatalogCommitConflicts).await;
        assert_eq!(
            files, 0,
            "a refused commit must not leave the attempt's data file in the warehouse"
        );
    }

    /// `TableNotFound` (REST 404) is the other allow-listed definite refusal:
    /// nothing applied, so the file is deleted.
    #[tokio::test]
    async fn a_missing_table_commit_failure_leaves_no_data_file_behind() {
        let (_directory, files) = commit_with_fault(iceberg::ErrorKind::TableNotFound).await;
        assert_eq!(
            files, 0,
            "a missing table must not leave the attempt's data file in the warehouse"
        );
    }

    /// A kind outside the allow-list can arrive after the REST server already
    /// swapped the pointer (it is raised building the returned `Table`), so the
    /// file must stay: it may be committed.
    #[tokio::test]
    async fn a_non_allow_listed_commit_failure_keeps_the_data_file() {
        let (_directory, files) = commit_with_fault(iceberg::ErrorKind::PreconditionFailed).await;
        assert_eq!(
            files, 1,
            "a kind that may follow a durable commit must keep the attempt's data file"
        );
    }

    /// When the commit outcome is uncertain (iceberg-rust's `Unexpected`
    /// catch-all, which can surface after the metadata pointer moved), the file
    /// stays: a retry's idempotency check may find it committed.
    #[tokio::test]
    async fn an_uncertain_commit_failure_keeps_the_data_file() {
        let (_directory, files) = commit_with_fault(iceberg::ErrorKind::Unexpected).await;
        assert_eq!(
            files, 1,
            "an uncertain commit must keep the attempt's data file"
        );
    }

    /// A file catalog with the `flaredb` namespace, for a test to wrap in a
    /// faulted one.
    async fn fault_free_file_catalog() -> (tempfile::TempDir, Arc<dyn Catalog>) {
        file_catalog_over(Arc::new(iceberg::io::LocalFsStorageFactory)).await
    }

    /// [`fault_free_file_catalog`] writing through `storage`.
    async fn file_catalog_over(
        storage: Arc<dyn iceberg::io::StorageFactory>,
    ) -> (tempfile::TempDir, Arc<dyn Catalog>) {
        let directory = tempfile::tempdir().expect("catalog directory");
        let warehouse = directory.path().join("warehouse");
        std::fs::create_dir_all(&warehouse).expect("create warehouse");
        let file_io = iceberg::io::FileIOBuilder::new(storage).build();
        let file_catalog = Arc::new(
            crate::iceberg_file_catalog::FileCatalog::open(
                &directory.path().join("catalog"),
                warehouse.to_str().expect("utf8 warehouse"),
                file_io,
            )
            .expect("open the file catalog"),
        );
        let catalog: Arc<dyn Catalog> = file_catalog;
        let namespace = NamespaceIdent::new("flaredb".to_owned());
        if !catalog
            .namespace_exists(&namespace)
            .await
            .expect("namespace check")
        {
            catalog
                .create_namespace(&namespace, HashMap::new())
                .await
                .expect("create the namespace");
        }
        (directory, catalog)
    }

    /// Commit one segment into a file catalog whose next `update_table` fails
    /// with `kind`, and return the number of `.parquet` files it left in the
    /// warehouse.
    async fn commit_with_fault(kind: iceberg::ErrorKind) -> (tempfile::TempDir, usize) {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (directory, catalog) = fault_free_file_catalog().await;
        let warehouse = directory.path().join("warehouse");
        let fault = crate::test_utils::CommitFaultCatalog::new(Arc::clone(&catalog));
        let sink = IcebergSink::with_catalog(Arc::clone(&fault) as Arc<dyn Catalog>, "flaredb");
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        sink.create_iceberg_table("events", &schema, &TableSettings::default(), "native-uuid")
            .await
            .expect("create the events table");
        fault.fail_next_update(kind);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .expect("batch");
        let error = sink
            .commit_segment(SegmentCommit {
                table: "events",
                arrow_schema: schema.as_ref(),
                batches: &[batch],
                segment_id: "events__p0__o10",
                watermark: &OffsetWatermark::new("events", vec![(0, 10)]),
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .expect_err("the faulted catalog must refuse the commit");
        assert!(
            format!("{error:#}").contains("commit refused for a seal orphan-cleanup test"),
            "the fault is the commit failure under test: {error:#}"
        );
        let data_dir = warehouse.join("flaredb").join("events").join("data");
        let files = if data_dir.is_dir() {
            std::fs::read_dir(&data_dir)
                .expect("data directory")
                .filter(|entry| {
                    entry.as_ref().is_ok_and(|entry| {
                        entry.path().extension().is_some_and(|ext| ext == "parquet")
                    })
                })
                .count()
        } else {
            0
        };
        (directory, files)
    }

    /// A refused row delta removes its position delete files with its data
    /// file: only the first, committed segment's data file is left.
    #[tokio::test]
    async fn a_refused_row_delta_leaves_no_data_or_delete_file_behind() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (directory, catalog) = fault_free_file_catalog().await;
        let fault = crate::test_utils::CommitFaultCatalog::new(Arc::clone(&catalog));
        let sink = IcebergSink::with_catalog(Arc::clone(&fault) as Arc<dyn Catalog>, "flaredb");
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        sink.create_iceberg_table("events", &schema, &TableSettings::default(), "native-uuid")
            .await
            .expect("create the events table");
        let batches = [RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .expect("batch")];
        let watermark = OffsetWatermark::new("events", vec![(0, 10)]);
        let commit = |segment_id| SegmentCommit {
            table: "events",
            arrow_schema: schema.as_ref(),
            batches: &batches,
            segment_id,
            watermark: &watermark,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        };
        let first = sink
            .commit_segment_file(commit("events__p0__o1"), &[], None)
            .await
            .expect("first segment");
        let data_dir = directory
            .path()
            .join("warehouse")
            .join("flaredb")
            .join("events")
            .join("data");
        let files = || {
            std::fs::read_dir(&data_dir)
                .expect("data directory")
                .count()
        };
        assert_eq!(files(), 1);
        let deletes = [PositionDeletes {
            data_file: first.url.clone(),
            positions: std::iter::once(0).collect(),
        }];

        fault.fail_next_update(iceberg::ErrorKind::CatalogCommitConflicts);
        sink.commit_segment_file(commit("events__p0__o3"), &deletes, None)
            .await
            .expect_err("the faulted catalog must refuse the commit");
        assert_eq!(files(), 1, "the refused data and delete files are removed");

        sink.commit_segment_file(commit("events__p0__o3"), &deletes, None)
            .await
            .expect("the retry commits");
        assert_eq!(files(), 3, "a data file and a delete file joined the first");
    }

    /// A merge of a table with deleted rows is refused and removes its file.
    #[tokio::test]
    async fn a_merge_over_deleted_rows_is_refused_and_removes_its_file() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (directory, catalog) = fault_free_file_catalog().await;
        let sink = IcebergSink::with_catalog(catalog, "flaredb");
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        sink.create_iceberg_table("events", &schema, &TableSettings::default(), "native-uuid")
            .await
            .expect("create the events table");
        let batches = [RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .expect("batch")];
        let watermark = OffsetWatermark::new("events", vec![(0, 10)]);
        let commit = |segment_id| SegmentCommit {
            table: "events",
            arrow_schema: schema.as_ref(),
            batches: &batches,
            segment_id,
            watermark: &watermark,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        };
        let first = sink
            .commit_segment_file(commit("events__p0__o1"), &[], None)
            .await
            .expect("first segment");
        let deletes = [PositionDeletes {
            data_file: first.url.clone(),
            positions: std::iter::once(0).collect(),
        }];
        sink.commit_segment_file(commit("events__p0__o3"), &deletes, None)
            .await
            .expect("a row delta");
        let data_dir = directory
            .path()
            .join("warehouse")
            .join("flaredb")
            .join("events")
            .join("data");
        let files = || {
            std::fs::read_dir(&data_dir)
                .expect("data directory")
                .count()
        };
        let before = files();
        let merged = sink
            .write_data_file(
                "events",
                futures::stream::iter([Ok(batches[0].clone())]),
                SegmentWriteConfig::default(),
                RowGroupLimit {
                    rows: usize::MAX,
                    bytes: usize::MAX,
                },
            )
            .await
            .expect("merged file");
        assert_eq!(files(), before + 1);

        let error = sink
            .commit_merge("events", &[first.url], merged, "events__merge", None)
            .await
            .expect_err("rows of the table are deleted");
        assert!(
            error.to_string().contains("rows of the table are deleted"),
            "{error:#}"
        );
        assert_eq!(files(), before, "the merged file is removed");
    }

    /// A seal whose delete file cannot be written leaves no new file, its data
    /// file and finished delete files included, and its retry commits.
    #[tokio::test]
    async fn a_failed_delete_file_write_leaves_no_new_file_and_the_retry_commits() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let fault = crate::test_utils::DeleteWriteFault::default();
        let (directory, catalog) = file_catalog_over(Arc::new(fault.clone())).await;
        let sink = IcebergSink::with_catalog(catalog, "flaredb");
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        sink.create_iceberg_table("events", &schema, &TableSettings::default(), "native-uuid")
            .await
            .expect("create the events table");
        let batches = [RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .expect("batch")];
        let watermark = OffsetWatermark::new("events", vec![(0, 10)]);
        let commit = |segment_id| SegmentCommit {
            table: "events",
            arrow_schema: schema.as_ref(),
            batches: &batches,
            segment_id,
            watermark: &watermark,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        };
        let mut deletes = Vec::new();
        for segment_id in ["events__p0__o1", "events__p0__o2"] {
            let file = sink
                .commit_segment_file(commit(segment_id), &[], None)
                .await
                .expect("a committed segment");
            deletes.push(PositionDeletes {
                data_file: file.url,
                positions: std::iter::once(0).collect(),
            });
        }
        let data_dir = directory
            .path()
            .join("warehouse")
            .join("flaredb")
            .join("events")
            .join("data");
        let files = || {
            std::fs::read_dir(&data_dir)
                .expect("data directory")
                .count()
        };
        assert_eq!(files(), 2);

        fault.arm();
        let error = sink
            .commit_segment_file(commit("events__p0__o3"), &deletes, None)
            .await
            .expect_err("the second delete file cannot be written");
        assert!(
            format!("{error:#}").contains("injected delete file failure"),
            "{error:#}"
        );
        assert_eq!(files(), 2, "the data and delete files written are removed");

        sink.commit_segment_file(commit("events__p0__o3"), &deletes, None)
            .await
            .expect("the retry commits");
        assert_eq!(files(), 5, "a data file and two delete files");
    }

    /// FLA-263: once the commit has succeeded the seal does not fail, even with
    /// a catalog that can no longer be read.
    #[tokio::test]
    async fn a_seal_succeeds_when_the_catalog_cannot_be_read_after_its_commit() {
        let (directory, inner) = fault_free_file_catalog().await;
        let fault = crate::test_utils::CommitFaultCatalog::new(inner);
        let sink = IcebergSink::with_catalog(Arc::clone(&fault) as Arc<dyn Catalog>, "flaredb");
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));
        create_events_table(&sink, &schema).await;
        fault.fail_loads_after_next_update();
        let data = directory.path().join("data");

        let sealed = crate::test_utils::seal_plain(
            &sink,
            &data,
            "events",
            Arc::clone(&schema),
            vec![
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                        1, 2,
                    ]))],
                )
                .expect("batch"),
            ],
            0,
            10,
        )
        .await;

        fault.restore_loads();
        let files = sink
            .committed_data_files("events")
            .await
            .expect("committed files");
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].url, sealed.parquet_location);
        assert_eq!(files[0].record_count, 2);
    }

    /// FLA-252: dropping a table, recreating it under the same name and sealing
    /// the same source offsets must write a NEW data file. Before this ticket the
    /// segment id (`events__p0__o10`) was the file-name prefix, so the second
    /// table's seal overwrote the same path with different contents — exactly
    /// what the footer cache trusts never happens. The identity now lives only in
    /// the commit summary.
    #[tokio::test]
    async fn a_recreated_table_does_not_reuse_a_data_file_path() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

        let (_directory, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().expect("script data dir");
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        let rows = |ids: &[i64]| {
            vec![
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(ids.to_vec()))],
                )
                .expect("sealed batch"),
            ]
        };

        create_events_table(&sink, &schema).await;
        let first = crate::test_utils::seal_plain(
            &sink,
            data.path(),
            "events",
            Arc::clone(&schema),
            rows(&[1, 2, 3]),
            0,
            10,
        )
        .await;
        sink.catalog
            .drop_table(&sink.table_ident("events"))
            .await
            .expect("drop the events table");
        create_events_table(&sink, &schema).await;
        let second = crate::test_utils::seal_plain(
            &sink,
            data.path(),
            "events",
            Arc::clone(&schema),
            rows(&[7, 8]),
            0,
            10,
        )
        .await;

        assert!(
            sink.committed_segment_ids("events")
                .await
                .contains("events__p0__o10"),
            "the same source offsets give the same segment id in the recreated table"
        );
        assert_ne!(second.id, first.id);
        assert_ne!(
            second.parquet_location, first.parquet_location,
            "a later write must not reuse a data-file path"
        );
        for meta in [&first, &second] {
            assert_eq!(
                file_name(&meta.parquet_location),
                format!("{}.parquet", meta.id),
                "a segment is named by its data file"
            );
        }
    }

    #[tokio::test]
    async fn a_commit_never_creates_its_table() {
        let (_directory, sink, schema) = recovery_sink().await;
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let error = sink
            .commit_segment(SegmentCommit {
                table: "events",
                arrow_schema: &schema,
                batches: &[batch],
                segment_id: "events__p0__o1",
                watermark: &OffsetWatermark::new("source", vec![(0, 1)]),
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("does not exist"), "{error:#}");
        assert!(sink.list_owned_tables().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn invalid_upsert_configuration_cannot_create_the_table() {
        let (directory, sink, schema) = recovery_sink().await;
        let mut config = recovery_upsert_config();
        config.primary_key_columns = vec!["missing".to_owned()];
        let catalog = RwLock::new(OlapCatalog::new(directory.path()));
        assert!(
            sink.create_table(
                &catalog,
                "events",
                &schema,
                TableSettings {
                    upsert: Some(config),
                    ..TableSettings::default()
                }
            )
            .await
            .is_err()
        );
        assert!(catalog.read().unwrap().get_table("events").is_none());
        assert!(sink.list_owned_tables().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn captured_recovery_preserves_generation_and_all_partition_offsets() {
        let (_directory, sink, schema) = recovery_sink().await;
        let config = recovery_upsert_config();
        let store = crate::upsert::key_store::UpsertKeyStore::open_temporary(
            crate::upsert::key_store::MIN_BUDGET_BYTES,
        )
        .unwrap();
        create_upsert_events(&sink, &schema, &config).await;
        commit_recovery_rows(&sink, &schema, 0, 10, vec![1]).await;
        commit_recovery_rows(&sink, &schema, 1, 7, vec![2]).await;
        let captured = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();
        // Interleave publication after capturing metadata, before PK I/O. Recovery
        // must still reconstruct the old generation.
        commit_recovery_rows(&sink, &schema, 0, 20, vec![1]).await;
        let before = captured
            .rebuild_upsert(&config.primary_key_columns, &store)
            .await
            .unwrap();
        assert_eq!(captured.data_files.len(), 2);
        assert_eq!(
            captured.watermark,
            Some(OffsetWatermark::new("source", vec![(0, 10), (1, 7)]))
        );
        assert_eq!(before.manager.len(), 2);
        assert!(before.validity.iter().all(|(_, bitmap)| bitmap.len() == 1));

        let current = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            current.watermark,
            Some(OffsetWatermark::new("source", vec![(0, 20), (1, 7)]))
        );
        let after = current
            .rebuild_upsert(&config.primary_key_columns, &store)
            .await
            .unwrap();
        assert_eq!(after.manager.len(), 2);
        assert_eq!(after.validity.len(), 3);
        assert_eq!(after.validity[0].0, current.data_files[0].id);
        assert!(
            after.validity[0].1.is_empty(),
            "fully superseded segment requires explicit empty validity"
        );
        assert_eq!(after.validity[1].0, current.data_files[1].id);
        assert_eq!(after.validity[1].1.len(), 1);
        assert_eq!(after.validity[2].0, current.data_files[2].id);
        assert_eq!(after.validity[2].1.len(), 1);

        assert!(
            captured
                .read_pk_batches(&current.data_files[2], &config.primary_key_columns)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn committed_validity_uses_physical_positions_and_read_failure_is_fatal() {
        let (_directory, sink, schema) = recovery_sink().await;
        let config = recovery_upsert_config();
        let store = crate::upsert::key_store::UpsertKeyStore::open_temporary(
            crate::upsert::key_store::MIN_BUDGET_BYTES,
        )
        .unwrap();
        create_upsert_events(&sink, &schema, &config).await;
        commit_recovery_rows(&sink, &schema, 0, 10, vec![20, 10]).await;
        commit_recovery_rows(&sink, &schema, 0, 20, vec![20]).await;
        let captured = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();
        let recovered = captured
            .rebuild_upsert(&config.primary_key_columns, &store)
            .await
            .unwrap();
        assert_eq!(captured.data_files[0].record_count, 2);
        assert_eq!(recovered.validity[0].1.iter().collect::<Vec<_>>(), vec![1]);
        assert_eq!(recovered.validity[1].1.iter().collect::<Vec<_>>(), vec![0]);
        captured
            .table
            .file_io()
            .delete(&captured.data_files[1].url)
            .await
            .unwrap();
        assert!(
            captured
                .rebuild_upsert(&config.primary_key_columns, &store)
                .await
                .is_err(),
            "missing committed data must fail recovery, never become all-valid"
        );
    }

    /// FLA-273: a rebuild that cannot hold every committed row reads the files
    /// once per range of key hashes, and gives the same winners.
    #[tokio::test]
    async fn a_rebuild_over_the_pool_reads_in_ranges_and_finds_the_same_winners() {
        use crate::upsert::key_store::{MIN_BUDGET_BYTES, UpsertKeyStore};
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

        let (directory, sink, schema) = recovery_sink().await;
        let config = recovery_upsert_config();
        create_upsert_events(&sink, &schema, &config).await;
        // 450,000 keys in 600,000 rows: the middle third is in both commits,
        // and the second commit's row of each is the winner.
        commit_recovery_rows(&sink, &schema, 0, 10, (0..300_000).collect()).await;
        commit_recovery_rows(&sink, &schema, 0, 20, (150_000..450_000).collect()).await;
        let captured = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();

        let whole = captured
            .rebuild_upsert(
                &config.primary_key_columns,
                &UpsertKeyStore::open_temporary(MIN_BUDGET_BYTES).unwrap(),
            )
            .await
            .unwrap();
        // 600,000 rows of 16 bytes do not fit in 8 MiB; half of them do, which
        // is fewer than the keys.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 << 20));
        let store = UpsertKeyStore::open(
            &directory.path().join("upsert-keys"),
            MIN_BUDGET_BYTES,
            &pool,
        )
        .unwrap();
        assert!(
            store
                .reserve_working_memory(600_000 * 16, "all rows")
                .is_err()
        );
        let ranged = captured
            .rebuild_upsert(&config.primary_key_columns, &store)
            .await
            .unwrap();

        assert_eq!(ranged.validity, whole.validity);
        // The second commit keeps all its rows; the first loses the shared ones.
        assert_eq!(ranged.validity[0].1.len(), 150_000);
        assert!(ranged.validity[0].1.contains(149_999));
        assert!(!ranged.validity[0].1.contains(150_000));
        assert_eq!(ranged.validity[1].1.len(), 300_000);
        assert_eq!(ranged.manager.len(), 450_000);
        assert_eq!(whole.manager.len(), 450_000);
    }

    #[test]
    fn watermark_round_trips_single_partition() {
        let w = OffsetWatermark::new("events", vec![(0, 12_345)]);
        assert_eq!(w.encode(), "events:0=12345");
        assert_eq!(OffsetWatermark::decode(&w.encode()).unwrap(), w);
    }

    #[test]
    fn watermark_round_trips_multi_partition_sorted() {
        // Out-of-order input is sorted by partition for a deterministic encoding.
        let w = OffsetWatermark::new("t", vec![(2, 30), (0, 10), (1, 20)]);
        assert_eq!(w.encode(), "t:0=10,1=20,2=30");
        assert_eq!(OffsetWatermark::decode("t:0=10,1=20,2=30").unwrap(), w);
    }

    #[test]
    fn watermark_topic_with_dots_and_dashes() {
        let w = OffsetWatermark::new("orders.v2-raw", vec![(3, 99)]);
        assert_eq!(OffsetWatermark::decode(&w.encode()).unwrap(), w);
    }

    #[test]
    fn watermark_rejects_malformed() {
        assert!(OffsetWatermark::decode("no-colon").is_err());
        assert!(OffsetWatermark::decode("t:0").is_err()); // missing '='
        assert!(OffsetWatermark::decode("t:x=1").is_err()); // partition not int
        assert!(OffsetWatermark::decode("t:0=y").is_err()); // offset not int
    }

    #[test]
    fn watermark_empty_offsets_ok() {
        let w = OffsetWatermark::new("t", vec![]);
        assert_eq!(w.encode(), "t:");
        assert_eq!(OffsetWatermark::decode("t:").unwrap(), w);
    }

    /// `committed_segment_ids` + `current_watermark` read back what
    /// `commit_segment` stamped (container-free, over a `MemoryCatalog`).
    #[tokio::test]
    async fn reads_committed_ids_and_watermark_from_memory_catalog() {
        use std::collections::HashMap;

        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::arrow::record_batch::RecordBatch;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog, CatalogBuilder};

        let tmp = tempfile::tempdir().expect("tmp");
        let warehouse = tmp.path().to_str().expect("utf8").to_owned();
        let memcat: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "owned",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), warehouse)]),
                )
                .await
                .expect("memory catalog"),
        );
        let sink = IcebergSink::with_catalog(Arc::clone(&memcat), "flaredb");

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ]));
        create_events_table(&sink, &schema).await;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["US"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10])) as ArrayRef,
            ],
        )
        .expect("batch");

        // Commit two segments at increasing offsets.
        for (id, off) in [("events__p0__o10", 10), ("events__p0__o20", 20)] {
            let w = OffsetWatermark::new("events", vec![(0, off)]);
            sink.commit_segment(SegmentCommit {
                table: "events",
                arrow_schema: &schema,
                batches: std::slice::from_ref(&batch),
                segment_id: id,
                watermark: &w,
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .expect("commit")
            .expect("snapshot");
        }

        let committed = sink.committed_segment_ids("events").await;
        assert_eq!(committed.len(), 2);
        assert!(committed.contains("events__p0__o10"));
        assert!(committed.contains("events__p0__o20"));

        // The current watermark reflects the latest snapshot (offset 20).
        let wm = sink.current_watermark("events").await.expect("watermark");
        assert_eq!(wm, OffsetWatermark::new("events", vec![(0, 20)]));

        // An unknown table yields an empty set / no watermark.
        assert!(sink.committed_segment_ids("nope").await.is_empty());
        assert!(sink.current_watermark("nope").await.is_none());
    }

    /// Iceberg timestamp precision: a table with a `Timestamp(Millisecond)` column
    /// must commit (iceberg-rust accepts only µs/ns), the Iceberg copy must store
    /// µs, the original ms precision must be recorded in the `flaredb.declared_schema`
    /// table property, `table_arrow_schema` must reconstruct the declared **ms**
    /// schema, and the stored instant must be the ms value scaled losslessly to µs.
    /// Pre-fix this FAILS at the commit (the exact real-world bug).
    #[tokio::test]
    async fn ms_timestamp_column_commits_as_us_and_restores_to_ms() {
        use std::collections::HashMap;

        use datafusion::arrow::array::{ArrayRef, StringArray, TimestampMillisecondArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
        use datafusion::arrow::record_batch::RecordBatch;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog, CatalogBuilder};

        let tmp = tempfile::tempdir().expect("tmp");
        let warehouse = tmp.path().to_str().expect("utf8").to_owned();
        let memcat: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "owned",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), warehouse)]),
                )
                .await
                .expect("memory catalog"),
        );
        let sink = IcebergSink::with_catalog(Arc::clone(&memcat), "flaredb");

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        create_events_table(&sink, &schema).await;
        let ms_value = 1_700_000_000_123_i64;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["US"])) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from(vec![ms_value])) as ArrayRef,
            ],
        )
        .expect("batch");

        let w = OffsetWatermark::new("events", vec![(0, 10)]);
        sink.commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &schema,
            batches: std::slice::from_ref(&batch),
            segment_id: "events__p0__o10",
            watermark: &w,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("commit must succeed for a ms-timestamp table")
        .expect("snapshot");

        // The Iceberg table schema stores µs (Iceberg has no ms timestamp).
        let ident = TableIdent::new(
            NamespaceIdent::new("flaredb".to_owned()),
            "events".to_owned(),
        );
        let tbl = memcat.load_table(&ident).await.expect("load table");
        let iceberg_arrow: ArrowSchema = tbl
            .metadata()
            .current_schema()
            .as_ref()
            .try_into()
            .expect("arrow schema");
        assert_eq!(
            iceberg_arrow
                .field_with_name("event_time")
                .unwrap()
                .data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None),
            "the Iceberg copy must store µs",
        );

        // The declared schema, with its ms precision, is recorded as a table property.
        assert!(
            tbl.metadata()
                .properties()
                .contains_key(PROP_DECLARED_SCHEMA),
            "the declared schema is recorded"
        );

        // `table_arrow_schema` reconstructs the declared ms schema.
        let declared = sink.table_arrow_schema("events").await.expect("schema");
        assert_eq!(
            declared.field_with_name("event_time").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None),
            "table_arrow_schema must restore ms",
        );

        // The stored instant is the ms value scaled to µs (lossless ×1000).
        use datafusion::arrow::array::TimestampMicrosecondArray;
        use futures::StreamExt as _;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let mut tasks = tbl
            .scan()
            .build()
            .expect("scan")
            .plan_files()
            .await
            .expect("plan files");
        let mut path = None;
        while let Some(t) = tasks.next().await {
            path = Some(t.expect("task").data_file_path().to_owned());
        }
        let bytes = tbl
            .file_io()
            .new_input(&path.expect("one data file"))
            .expect("input")
            .read()
            .await
            .expect("read");
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader builder")
            .build()
            .expect("reader");
        let read_batch = reader.next().expect("a batch").expect("batch ok");
        let col = read_batch
            .column(read_batch.schema().index_of("event_time").unwrap())
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("event_time stored as µs in Iceberg");
        assert_eq!(
            col.value(0),
            ms_value * 1000,
            "the ms instant must be stored as µs (×1000, lossless)",
        );
    }

    /// Commit one `events` segment to a fresh memory catalog at `warehouse` and
    /// return the sink (its catalog + `FileIO` stay alive to read the data file
    /// back). Helper for `sealed_iceberg_copy_carries_bloom_filter_from_write_config`.
    async fn commit_one_for_bloom_test(
        warehouse: &str,
        write_config: SegmentWriteConfig<'_>,
    ) -> IcebergSink {
        use std::collections::HashMap;

        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::arrow::record_batch::RecordBatch;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog, CatalogBuilder};

        let memcat: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "owned",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), warehouse.to_owned())]),
                )
                .await
                .expect("memory catalog"),
        );
        let sink = IcebergSink::with_catalog(memcat, "flaredb");
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ]));
        create_events_table(&sink, &schema).await;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["US", "DE", "JP"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
            ],
        )
        .expect("batch");
        let w = OffsetWatermark::new("events", vec![(0, 10)]);
        sink.commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &schema,
            batches: std::slice::from_ref(&batch),
            segment_id: "events__p0__o10",
            watermark: &w,
            schema_id: 0,
            write_config,
        })
        .await
        .expect("commit")
        .expect("snapshot");
        sink
    }

    /// Whether the sole committed `events` data file's `column` chunk carries a
    /// bloom filter. Reads through the table's `FileIO` (scheme-agnostic) using the
    /// data-file path from the scan plan, then inspects the Parquet footer.
    async fn committed_column_has_bloom(sink: &IcebergSink, column: &str) -> bool {
        use futures::StreamExt;
        use parquet::file::reader::{FileReader, SerializedFileReader};

        let ident = TableIdent::new(
            NamespaceIdent::new("flaredb".to_owned()),
            "events".to_owned(),
        );
        let tbl = sink.catalog().load_table(&ident).await.expect("load table");
        let mut tasks = tbl
            .scan()
            .build()
            .expect("scan")
            .plan_files()
            .await
            .expect("plan files");
        let mut paths = Vec::new();
        while let Some(task) = tasks.next().await {
            paths.push(task.expect("scan task").data_file_path().to_owned());
        }
        assert_eq!(paths.len(), 1, "expected exactly one committed data file");
        let bytes = tbl
            .file_io()
            .new_input(&paths[0])
            .expect("input file")
            .read()
            .await
            .expect("read data file");
        let reader = SerializedFileReader::new(bytes).expect("parquet reader");
        let rg = reader.metadata().row_group(0);
        let col = rg
            .columns()
            .iter()
            .find(|c| c.column_path().string() == column)
            .expect("column present in row group");
        col.bloom_filter_offset().is_some()
    }

    /// Single-copy sealed storage, step 1: the Iceberg-written copy of a sealed
    /// segment carries the Parquet optimizations from the table's write config —
    /// here a per-column bloom filter. With a bloom config on `country`, the
    /// committed data file's `country` column chunk has a bloom-filter offset;
    /// with the default (no) config it does NOT. The two-way assertion proves the
    /// `WriterProperties` are actually threaded through `commit_segment`, not that
    /// the writer emits blooms on its own (the test would pass with the old
    /// default-props writer if it only asserted presence after a no-op change).
    #[tokio::test]
    async fn sealed_iceberg_copy_carries_bloom_filter_from_write_config() {
        use crate::catalog::BloomFilterColumnConfig;

        // With a bloom config on `country`, the committed copy carries the bloom.
        let tmp_bloom = tempfile::tempdir().expect("tmp");
        let bloom_cols = [BloomFilterColumnConfig {
            column: "country".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];
        let bloom_sink = commit_one_for_bloom_test(
            tmp_bloom.path().to_str().expect("utf8"),
            SegmentWriteConfig {
                bloom_filter_columns: Some(&bloom_cols),
                sorted_column: None,
                no_dictionary_columns: None,
            },
        )
        .await;
        assert!(
            committed_column_has_bloom(&bloom_sink, "country").await,
            "the Iceberg copy must carry the bloom filter from the write config",
        );

        // Control: with the default (no) config, no bloom is written — proving the
        // bloom above came from the threaded WriterProperties, not the writer.
        let tmp_default = tempfile::tempdir().expect("tmp");
        let default_sink = commit_one_for_bloom_test(
            tmp_default.path().to_str().expect("utf8"),
            SegmentWriteConfig::default(),
        )
        .await;
        assert!(
            !committed_column_has_bloom(&default_sink, "country").await,
            "the default write config must not emit a bloom filter",
        );
    }

    /// Single-copy step 2: `committed_data_files` returns one data file per
    /// committed segment, each a `.parquet` URL with the segment's row count — the
    /// inputs a reader registers as native-scan segments.
    #[tokio::test]
    async fn committed_data_files_lists_one_per_segment() {
        use std::collections::HashMap;

        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::arrow::record_batch::RecordBatch;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog, CatalogBuilder};

        let tmp = tempfile::tempdir().expect("tmp");
        let warehouse = tmp.path().to_str().expect("utf8").to_owned();
        let memcat: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "owned",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), warehouse)]),
                )
                .await
                .expect("memory catalog"),
        );
        let sink = IcebergSink::with_catalog(memcat, "flaredb");
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ]));
        create_events_table(&sink, &schema).await;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["US", "DE", "JP"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            ],
        )
        .expect("batch");
        for (id, off) in [("events__p0__o10", 10), ("events__p0__o20", 20)] {
            let w = OffsetWatermark::new("events", vec![(0, off)]);
            sink.commit_segment(SegmentCommit {
                table: "events",
                arrow_schema: &schema,
                batches: std::slice::from_ref(&batch),
                segment_id: id,
                watermark: &w,
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .expect("commit")
            .expect("snapshot");
        }

        let files = sink.committed_data_files("events").await.expect("files");
        assert_eq!(files.len(), 2, "one data file per committed segment");
        for f in &files {
            assert_eq!(f.record_count, 3, "each segment has 3 rows");
            assert!(
                f.url.ends_with(".parquet"),
                "url should be a parquet file: {}",
                f.url
            );
            assert!(f.size_bytes > 0, "data file should be non-empty");
        }
        for f in &files {
            assert_eq!(
                f.id,
                data_file_id(&f.url).expect("named file"),
                "a file is identified by its own name"
            );
        }
        let mut ids: Vec<String> = sink
            .committed_segment_ids("events")
            .await
            .into_iter()
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec!["events__p0__o10", "events__p0__o20"]);
        assert!(
            sink.committed_data_files("nope")
                .await
                .expect("none")
                .is_empty(),
            "unknown table yields no data files"
        );
    }

    /// Phase 5d spike (Decision D1): two writers sharing one catalog append
    /// concurrently to the SAME table from the same base snapshot. Both segments
    /// must land with **no manual retry on our side** — proving iceberg-rust's
    /// `Transaction::commit` handles OCC internally (it refreshes + re-applies the
    /// `fast_append` on the latest snapshot and retries a retryable
    /// `CatalogCommitConflicts` with backoff, up to `commit_num_retries`=4). This
    /// is why `commit_segment` needs no OCC retry loop of its own; a conflict only
    /// surfaces if those internal retries are exhausted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_appends_from_same_base_both_land() {
        use std::collections::HashMap;

        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::arrow::record_batch::RecordBatch;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog, CatalogBuilder};

        let tmp = tempfile::tempdir().expect("tmp");
        let warehouse = tmp.path().to_str().expect("utf8").to_owned();
        // ONE shared in-process catalog — two writers point at it.
        let memcat: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "owned",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), warehouse)]),
                )
                .await
                .expect("memory catalog"),
        );
        let sink_a = IcebergSink::with_catalog(Arc::clone(&memcat), "flaredb");
        let sink_b = IcebergSink::with_catalog(Arc::clone(&memcat), "flaredb");

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ]));
        create_events_table(&sink_a, &schema).await;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["US"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10])) as ArrayRef,
            ],
        )
        .expect("batch");

        // Establish a common base snapshot (table created + one segment) so the
        // two concurrent commits below genuinely race from the same starting point.
        sink_a
            .commit_segment(SegmentCommit {
                table: "events",
                arrow_schema: &schema,
                batches: std::slice::from_ref(&batch),
                segment_id: "events__p0__o0",
                watermark: &OffsetWatermark::new("events", vec![(0, 0)]),
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .expect("base commit")
            .expect("base snapshot");

        // Two writers append DIFFERENT segments concurrently. Neither does any
        // retry — iceberg-rust must reconcile the second onto the first internally.
        let wm_a = OffsetWatermark::new("events", vec![(1, 0)]);
        let wm_b = OffsetWatermark::new("events", vec![(2, 0)]);
        let fa = sink_a.commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &schema,
            batches: std::slice::from_ref(&batch),
            segment_id: "events__p1__o0",
            watermark: &wm_a,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        });
        let fb = sink_b.commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &schema,
            batches: std::slice::from_ref(&batch),
            segment_id: "events__p2__o0",
            watermark: &wm_b,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        });
        let (ra, rb) = tokio::join!(fa, fb);
        ra.expect("writer A commit (no manual retry)")
            .expect("snapshot A");
        rb.expect("writer B commit (no manual retry)")
            .expect("snapshot B");

        // Both concurrent appends landed — neither clobbered the other.
        let committed = sink_a.committed_segment_ids("events").await;
        assert_eq!(
            committed.len(),
            3,
            "base + both concurrent appends must all be present (got {committed:?})"
        );
        assert!(committed.contains("events__p1__o0"));
        assert!(committed.contains("events__p2__o0"));
    }

    /// The writer rolls to a new file once a target size is passed; a seal must
    /// never roll, or one segment would be several data files.
    #[tokio::test]
    async fn a_seal_never_rolls_its_data_file_however_large_the_segment() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field};
        let (_dir, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        let table = sink
            .create_iceberg_table("events", &schema, &TableSettings::default(), "native-uuid")
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = (0..4)
            .map(|chunk| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from_iter_values(
                        (0..50_000).map(|i| i64::from(chunk) * 50_000 + i),
                    ))],
                )
                .unwrap()
            })
            .collect();
        let props = || build_segment_writer_properties(&schema, SegmentWriteConfig::default());

        // A tiny target does roll: the premise of the test.
        let rows = || futures::stream::iter(batches.clone().into_iter().map(Ok));
        let rolled = write_batches_as_data_files(&table, rows(), props(), 1)
            .await
            .unwrap();
        assert!(
            rolled.len() > 1,
            "a target of one byte must split the segment"
        );

        // The target a seal uses never does, so the segment stays one file.
        let sealed = write_batches_as_data_files(&table, rows(), props(), SEGMENT_FILE_TARGET_SIZE)
            .await
            .unwrap();
        assert_eq!(sealed.len(), 1);
        assert_eq!(sealed[0].record_count(), 200_000);
    }
}
