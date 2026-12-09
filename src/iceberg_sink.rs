// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Phase 3: committing sealed segments to an **owned** Iceberg catalog.
//!
//! On seal of a mutable segment, the [`IcebergSink`] appends it to an
//! Iceberg table as an append-only snapshot (`fast_append` — the only snapshot
//! producer at the pinned iceberg-rust rev, and a natural fit since sealed
//! segments never mutate). The snapshot summary is stamped with the Kafka offset
//! watermark ([`OffsetWatermark`]) so the hot/cold boundary becomes
//! catalog-driven, plus the deterministic segment id (the **idempotency key**)
//! and the schema id.
//!
//! This is **additive** (Phase 3): the local `catalog.json` remains the source of
//! truth for reads; Iceberg is a parallel, interoperable record. The sink never
//! gates ingestion liveness — a commit failure is the caller's to retry /
//! reconcile, never a seal blocker.
//!
//! ## What this module does NOT do
//! - It does not read sealed data back for queries (Phase 4 hybrid read).
//! - It does not commit deletes/updates (`fast_append` is append-only).
//! - It does not unify the write with `flush.rs`'s own Parquet write yet; for now
//!   the sink writes the segment's rows as its own Iceberg data file from the
//!   captured batches (the parent doc's "a1" — a transient duplication removed
//!   when the read path unifies onto Iceberg in Phase 4). The single-write "a2"
//!   optimization is a separate, regression-gated step.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use futures::StreamExt;
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::spec::DataFileFormat;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;

use crate::iceberg_attach::file_io_props_from_object_store;
use crate::object_storage::ObjectStorageConfig;
use crate::star_tree::config::StarTreeConfig;
use crate::upsert::UpsertConfig;

/// Reserved catalog name under which the owned Iceberg sink is registered for
/// reads (Phase 4).
///
/// The sink's catalog is registered on the read-side `IcebergStarTreeRegistry`
/// under this name so the foreign `IcebergSegmentSource` serves owned cold reads
/// with no new source code. Provenance collapse: "owned" is just a catalog that
/// happens to be ours.
pub const OWNED_CATALOG_NAME: &str = "flaredb-owned";

/// Snapshot-summary property carrying the Kafka offset watermark of a sealed
/// segment (`<topic>:<partition>=<offset>,…`). Drives Phase 4's hot/cold boundary.
pub const PROP_KAFKA_OFFSETS: &str = "flaredb.kafka.offsets";
/// Snapshot-summary property carrying the sealed segment's deterministic id.
/// The **idempotency key**: a seal is committed at most once.
pub const PROP_SEGMENT_ID: &str = "flaredb.segment_id";
/// Snapshot-summary property carrying the schema id the segment was written with.
pub const PROP_SCHEMA_ID: &str = "flaredb.schema_id";
/// Iceberg **table** property carrying the table's star-tree config (JSON), so a
/// stateless read replica (Phase 5a) can learn it without a local `catalog.json`.
pub const PROP_STAR_TREE_CONFIG: &str = "flaredb.config.star_tree";
/// Iceberg **table** property carrying the table's upsert config (JSON).
///
/// A read replica reads this to tell upsert from append-only: append-only
/// committed data is served on the native (`SELECT *`) scan path directly from
/// Iceberg data files, whereas upsert needs the positional validity bitmap
/// (single-copy step 2 serves append-only only; upsert native-scan validity
/// lands with step 4).
pub const PROP_UPSERT_CONFIG: &str = "flaredb.config.upsert";

/// Iceberg **table** property recording original timestamp precision.
///
/// Records the `FlareDB`-declared `TimeUnit` of any timestamp column whose
/// precision Iceberg cannot store natively (millisecond or second — Iceberg has
/// only µs/ns). Format: comma-separated `col=unit` (e.g.
/// `event_time=ms,start_time=ms`). The Iceberg copy stores such columns as µs;
/// every read path reconstructs the declared precision from this property and
/// casts µs→declared so queries/`SELECT *` stay ms-visible (Pinot parity) on the
/// writer AND a stateless replica (which has no local config). µs/ns columns are
/// omitted (they pass through unchanged). See
/// `docs/archive/plans/2026-06-25-iceberg-timestamp-precision-design.md`.
pub const PROP_TS_UNITS: &str = "flaredb.ts_units";

/// One committed Iceberg data file backing a sealed segment — the inputs a read
/// replica needs to register it as a native-scan segment (single-copy step 2).
#[derive(Debug, Clone)]
pub struct CommittedDataFile {
    /// The sealed segment id this data file belongs to (the file is named
    /// `{segment_id}-{count}.parquet`). The replica registers its native-scan
    /// catalog segment under THIS id so the aggregation path's `local_tail`
    /// classifier excludes it (it is committed) — otherwise it would be served
    /// twice (star-tree cold ∪ native local-tail).
    pub segment_id: String,
    /// The data file's object-store URL (e.g. `s3://bucket/wh/…parquet`).
    pub url: String,
    /// Physical row count of the complete data file.
    pub record_count: u64,
    /// Data file size in bytes.
    pub size_bytes: u64,
}

/// One immutable Iceberg metadata generation captured for recovery or hydration.
///
/// Files, configuration and offsets are resolved from the same loaded table.
/// Data files are ordered by their append ancestry, oldest first. This owned
/// append-only history is also the durable upsert truth: shared validity pointers
/// may describe a newer mutable writer generation and must not filter it.
#[derive(Debug)]
pub struct CommittedSnapshot {
    table: Table,
    pub snapshot_id: Option<i64>,
    pub data_files: Vec<CommittedDataFile>,
    pub watermark: Option<OffsetWatermark>,
    pub schema: SchemaRef,
    pub upsert_config: Option<UpsertConfig>,
    pub star_tree_config: Option<StarTreeConfig>,
}

/// Reconstructed storage state; installing it into a live provider belongs to
/// recovery, after reconciling any local-tail segments.
#[derive(Debug)]
pub struct CommittedUpsertState {
    pub manager: crate::upsert::manager::PartitionUpsertManager,
    /// Every committed segment is present, including fully superseded segments.
    pub validity: Vec<(String, roaring::RoaringBitmap)>,
}

impl CommittedSnapshot {
    /// Read PK columns in the captured file's physical row order. No publication
    /// fence may be held while this storage I/O runs.
    ///
    /// # Errors
    /// The file is outside this generation, or its data cannot be read.
    pub async fn read_pk_batches(
        &self,
        file: &CommittedDataFile,
        pk_columns: &[String],
    ) -> Result<Vec<RecordBatch>> {
        anyhow::ensure!(
            self.data_files.iter().any(|captured| {
                captured.segment_id == file.segment_id && captured.url == file.url
            }),
            "PK read is outside the captured Iceberg generation"
        );
        read_pk_columns_via_file_io(&self.table, &file.url, pk_columns).await
    }

    /// Rebuild winners from committed physical rows, ignoring unbound local or
    /// shared bitmap caches. Only one file's PK batches are retained at a time;
    /// the existing PK index and bitmap representation remain storage-owned.
    ///
    /// # Errors
    /// A committed file cannot be read or contains invalid primary keys.
    pub async fn rebuild_upsert(&self, pk_columns: &[String]) -> Result<CommittedUpsertState> {
        let mut manager = crate::upsert::manager::PartitionUpsertManager::new(pk_columns.to_vec());
        for file in &self.data_files {
            let batches = read_pk_columns_via_file_io(&self.table, &file.url, pk_columns).await?;
            manager.index_segment_batches(&file.segment_id, &batches, None)?;
        }
        let mut winners = manager.valid_doc_ids_by_segment();
        let validity = self
            .data_files
            .iter()
            .map(|file| {
                // Absence means every physical row was superseded, not all-valid.
                let bitmap = winners.remove(&file.segment_id).unwrap_or_default();
                (file.segment_id.clone(), bitmap)
            })
            .collect();
        Ok(CommittedUpsertState { manager, validity })
    }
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
    /// The Kafka offset watermark stamped into the snapshot summary.
    pub watermark: &'a OffsetWatermark,
    /// The schema id stamped into the snapshot summary.
    pub schema_id: i32,
    /// Parquet write tuning for the committed copy.
    pub write_config: SegmentWriteConfig<'a>,
}

/// The highest Kafka offset, per partition, included in a sealed segment.
///
/// Stamped into the snapshot summary so recovery and the Phase-4 hot/cold
/// boundary are catalog-driven rather than file-driven.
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

/// Commits sealed segments to an owned Iceberg catalog as append-only snapshots.
///
/// One sink instance per process; tables are created lazily on first seal.
/// Holds a single writable `Arc<dyn Catalog>` (the same handle shape the
/// foreign attach path uses, but used here for writes).
pub struct IcebergSink {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
    reader_policy: crate::read_lifetime::ReaderPolicy,
    maintenance: Arc<tokio::sync::Mutex<()>>,
    metadata_file_io: std::sync::Mutex<Option<iceberg::io::FileIO>>,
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
            metadata_file_io: std::sync::Mutex::new(Some(
                iceberg::io::FileIOBuilder::new(Arc::new(OpenDalStorageFactory::S3 {
                    customized_credential_load: None,
                }))
                .with_props(file_io_props_from_object_store(&config.object_store))
                .build(),
            )),
            closed_generations: std::sync::Mutex::new(HashMap::new()),
            reader_policy: crate::read_lifetime::ReaderPolicy::production_defaults(
                "reader-v1-30000-3600000".to_owned(),
            )?,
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
            metadata_file_io: std::sync::Mutex::new(None),
            closed_generations: std::sync::Mutex::new(HashMap::new()),
            reader_policy: crate::read_lifetime::ReaderPolicy {
                version: 1,
                policy_id: "reader-v1-30000-3600000".to_owned(),
                max_query_ms: 30_000,
                retirement_hold_ms: 3_600_000,
            },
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
        let catalog = crate::iceberg_file_catalog::FileCatalog::open(
            catalog_dir,
            warehouse,
            file_io.clone(),
        )?;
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
        let sink = Self::with_catalog(Arc::new(catalog), namespace);
        *sink
            .metadata_file_io
            .lock()
            .map_err(|error| anyhow::anyhow!("owned metadata IO poisoned: {error}"))? =
            Some(file_io);
        Ok(sink)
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
    pub fn maintenance_gate(&self) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&self.maintenance)
    }

    pub fn with_reader_policy(
        mut self,
        policy: crate::read_lifetime::ReaderPolicy,
    ) -> Result<Self> {
        policy.validate()?;
        self.reader_policy = policy;
        Ok(self)
    }

    /// Publish only gate-eligible snapshot removals. The caller holds maintenance
    /// through this commit, fresh reachability checks and physical collection.
    pub(crate) async fn expire_owned_snapshot_ids(
        &self,
        table: &Table,
        ids: &[i64],
    ) -> Result<Table> {
        use iceberg::transaction::ApplyTransactionAction as _;
        let advertised =
            crate::read_lifetime::ReaderPolicy::from_properties(table.metadata().properties())?;
        anyhow::ensure!(
            advertised == self.reader_policy,
            "snapshot expiration reader policy mismatch"
        );
        let transaction = iceberg::transaction::Transaction::new(table);
        let transaction = transaction
            .expire_snapshots()
            .expire_exact_snapshot_ids(ids.iter().copied())
            .apply(transaction)?;
        transaction
            .commit(self.catalog.as_ref())
            .await
            .context("publish gate-eligible snapshot expiration")
    }

    /// Publish a branch/tag reference under the same owner gate as expiration.
    pub async fn set_owned_snapshot_reference(
        &self,
        table: &str,
        name: String,
        reference: iceberg::spec::SnapshotReference,
    ) -> Result<Table> {
        let _maintenance = self.maintenance.lock().await;
        let loaded = self.load_owned_table(table).await?;
        anyhow::ensure!(
            crate::read_lifetime::ReaderPolicy::from_properties(loaded.metadata().properties())?
                == self.reader_policy,
            "owned reference reader policy mismatch"
        );
        let commit = iceberg::TableCommit::set_snapshot_reference(&loaded, name, reference)?;
        self.catalog
            .update_table(commit)
            .await
            .context("publish owned snapshot reference")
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

    /// Ensure the namespace and table exist; load and return the table.
    ///
    /// Idempotent — concurrent creators (or a re-seal) converge on the existing
    /// table. The table is created from `arrow_schema` with auto-assigned field
    /// ids.
    async fn ensure_table(&self, table: &str, arrow_schema: &ArrowSchema) -> Result<Table> {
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
        if self
            .catalog
            .table_exists(&ident)
            .await
            .context("table_exists failed")?
        {
            return self
                .catalog
                .load_table(&ident)
                .await
                .with_context(|| format!("failed to load owned Iceberg table '{table}'"));
        }

        // Iceberg has no millisecond/second timestamp; normalize those columns to
        // µs for the Iceberg copy and record their original units in a table
        // property so every read reconstructs the declared (ms) precision.
        let (normalized, ts_overrides) =
            crate::iceberg_schema::normalize_arrow_schema_for_iceberg(arrow_schema);
        let schema = arrow_schema_to_schema_auto_assign_ids(&normalized)
            .with_context(|| format!("failed to convert schema for owned table '{table}'"))?;
        let mut table_props = self.reader_policy.to_properties();
        if !ts_overrides.is_empty() {
            table_props.insert(
                PROP_TS_UNITS.to_owned(),
                crate::iceberg_schema::encode_ts_units(&ts_overrides),
            );
        }
        let creation = TableCreation::builder()
            .name(table.to_owned())
            .schema(schema)
            .properties(table_props)
            .build();
        match self.catalog.create_table(&self.namespace, creation).await {
            Ok(t) => Ok(t),
            // Lost a create race — load the table the winner created.
            Err(_) => self
                .catalog
                .load_table(&ident)
                .await
                .with_context(|| format!("failed to load owned Iceberg table '{table}'")),
        }
    }

    /// Establish required upsert metadata before the first data publication.
    /// Callers must propagate failure and must not commit upsert data until this
    /// succeeds; replicas select their validity reconstruction from this property.
    ///
    /// # Errors
    /// Table creation or durable property publication fails.
    pub async fn prepare_upsert_table(
        &self,
        table: &str,
        schema: &ArrowSchema,
        config: &UpsertConfig,
    ) -> Result<()> {
        self.prepare_upsert_table_generation(table, schema, config, None)
            .await
    }

    /// Prepare only the still-open native generation, under the writer gate.
    pub(crate) async fn prepare_upsert_table_with_generation(
        &self,
        table: &str,
        schema: &ArrowSchema,
        config: &UpsertConfig,
        native_uuid: &str,
    ) -> Result<()> {
        self.prepare_upsert_table_generation(table, schema, config, Some(native_uuid))
            .await
    }

    async fn prepare_upsert_table_generation(
        &self,
        table: &str,
        schema: &ArrowSchema,
        config: &UpsertConfig,
        native_uuid: Option<&str>,
    ) -> Result<()> {
        config.validate(&Arc::new(schema.clone()))?;
        let _maintenance = self.maintenance.lock().await;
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
        self.ensure_table(table, schema).await?;
        self.set_table_upsert_config_unlocked(table, config).await
    }

    /// Capture the complete committed generation without mixing separate catalog
    /// loads for files, configuration or recovery offsets.
    ///
    /// # Errors
    /// Catalog failures, malformed owned metadata, incomplete ancestry, or file
    /// planning failures. Only a genuinely absent table returns `None`.
    pub async fn capture_committed_snapshot(
        &self,
        table: &str,
    ) -> Result<Option<CommittedSnapshot>> {
        if !self.catalog.namespace_exists(&self.namespace).await? {
            return Ok(None);
        }
        let ident = self.table_ident(table);
        if !self.catalog.table_exists(&ident).await? {
            return Ok(None);
        }
        let captured = self.catalog.load_table(&ident).await?;
        let (segment_ids, watermark) = committed_ancestry(&captured)?;
        let data_files = committed_files_in_table(&captured, &segment_ids).await?;
        let properties = captured.metadata().properties();
        let upsert_config = properties
            .get(PROP_UPSERT_CONFIG)
            .map(|json| serde_json::from_str(json).context("decode committed upsert config"))
            .transpose()?;
        let star_tree_config = properties
            .get(PROP_STAR_TREE_CONFIG)
            .map(|json| serde_json::from_str(json).context("decode committed star-tree config"))
            .transpose()?;
        Ok(Some(CommittedSnapshot {
            snapshot_id: captured.metadata().current_snapshot_id(),
            schema: declared_arrow_schema(&captured)?,
            table: captured,
            data_files,
            watermark,
            upsert_config,
            star_tree_config,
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
        self.commit_segment_internal(commit, None).await
    }
    pub async fn commit_segment_with_generation(
        &self,
        commit: SegmentCommit<'_>,
        native_uuid: &str,
    ) -> Result<Option<CommittedSegmentInfo>> {
        self.commit_segment_internal(commit, Some(native_uuid))
            .await
    }
    async fn commit_segment_internal(
        &self,
        commit: SegmentCommit<'_>,
        native_uuid: Option<&str>,
    ) -> Result<Option<CommittedSegmentInfo>> {
        let _maintenance = self.maintenance.lock().await;
        if let Some(closed) = self
            .closed_generations
            .lock()
            .map_err(|error| anyhow::anyhow!("generation fence poisoned: {error}"))?
            .get(commit.table)
        {
            anyhow::ensure!(
                native_uuid.is_some_and(|uuid| !closed.contains(uuid)),
                "sealed table generation has been dropped; reopen ingestion for the new table UUID"
            );
        }
        let SegmentCommit {
            table,
            arrow_schema,
            batches,
            segment_id,
            watermark,
            schema_id,
            write_config,
        } = commit;
        let tbl = self.ensure_table(table, arrow_schema).await?;

        if snapshot_id_for_segment(&tbl, segment_id).is_some() {
            // Already committed (re-seal / retry after a crash) — skip.
            return Ok(None);
        }

        let props = build_segment_writer_properties(arrow_schema, write_config);
        let data_files = write_batches_as_data_files(&tbl, batches, segment_id, props)
            .await
            .with_context(|| format!("failed to write Iceberg data file for '{table}'"))?;

        // Capture each data file's URL/size/rows BEFORE `add_data_files` consumes
        // the `Vec<DataFile>` — single-copy step 4 stores the URL as the segment's
        // `parquet_location`.
        let committed_files: Vec<CommittedDataFile> = data_files
            .iter()
            .map(|df| CommittedDataFile {
                segment_id: segment_id.to_owned(),
                url: df.file_path().to_owned(),
                record_count: df.record_count(),
                size_bytes: df.file_size_in_bytes(),
            })
            .collect();

        let mut props = HashMap::new();
        props.insert(PROP_KAFKA_OFFSETS.to_owned(), watermark.encode());
        props.insert(PROP_SEGMENT_ID.to_owned(), segment_id.to_owned());
        props.insert(PROP_SCHEMA_ID.to_owned(), schema_id.to_string());

        let tx = Transaction::new(&tbl);
        let applied = tx
            .fast_append()
            .add_data_files(data_files)
            .set_snapshot_properties(props)
            .apply(tx.clone())
            .context("failed to build fast-append action")?;
        applied
            .commit(self.catalog.as_ref())
            .await
            .with_context(|| format!("failed to commit Iceberg snapshot for '{table}'"))?;

        // Reload to surface the committed snapshot id.
        let reloaded = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .context("failed to reload owned table after commit")?;
        Ok(reloaded
            .metadata()
            .current_snapshot_id()
            .map(|snapshot_id| CommittedSegmentInfo {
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
    /// The Phase-4 hybrid classifier uses this to decide which local sealed
    /// segments are redundant (read from Iceberg) vs the local-tail (not yet
    /// committed). Empty if the table does not exist yet. Membership is
    /// per-segment-id, so it is robust to non-contiguous commits (a committed
    /// segment above an uncommitted hole does not mask the hole).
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
    /// of its latest snapshot), if present. The Phase-4 hot/cold boundary and an
    /// observability handle. `None` for an unknown table or a snapshot with no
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

    /// Persist a table's star-tree config to its Iceberg **table** properties so a
    /// stateless read replica can learn it (Phase 5a). Idempotent: a no-op when
    /// the stored value already matches (avoids a property-commit per seal).
    ///
    /// # Errors
    /// Table load / property-commit failures.
    pub async fn set_table_star_tree_config(
        &self,
        table: &str,
        config: &StarTreeConfig,
    ) -> Result<()> {
        let _maintenance = self.maintenance.lock().await;
        let json = serde_json::to_string(config).context("serialize star-tree config")?;
        let tbl = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .with_context(|| format!("load owned table '{table}' for config sync"))?;
        if tbl.metadata().properties().get(PROP_STAR_TREE_CONFIG) == Some(&json) {
            return Ok(()); // unchanged — no extra commit.
        }
        let tx = Transaction::new(&tbl);
        let applied = tx
            .update_table_properties()
            .set(PROP_STAR_TREE_CONFIG.to_owned(), json)
            .apply(tx.clone())
            .context("build update-properties action")?;
        applied
            .commit(self.catalog.as_ref())
            .await
            .with_context(|| format!("commit star-tree config property for '{table}'"))?;
        Ok(())
    }

    /// Read a table's star-tree config from its Iceberg table properties.
    /// `None` for an unknown table or a table with no config property.
    pub async fn get_table_star_tree_config(&self, table: &str) -> Option<StarTreeConfig> {
        let tbl = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .ok()?;
        let json = tbl.metadata().properties().get(PROP_STAR_TREE_CONFIG)?;
        serde_json::from_str(json).ok()
    }

    /// Publish a table's upsert config to its Iceberg table properties (so a read
    /// replica can tell upsert from append-only). Idempotent: no commit when the
    /// stored value already matches. Mirrors [`set_table_star_tree_config`].
    ///
    /// # Errors
    /// Table load / property-commit failures.
    pub async fn set_table_upsert_config(&self, table: &str, config: &UpsertConfig) -> Result<()> {
        let _maintenance = self.maintenance.lock().await;
        self.set_table_upsert_config_unlocked(table, config).await
    }

    async fn set_table_upsert_config_unlocked(
        &self,
        table: &str,
        config: &UpsertConfig,
    ) -> Result<()> {
        let json = serde_json::to_string(config).context("serialize upsert config")?;
        let tbl = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .with_context(|| format!("load owned table '{table}' for upsert config sync"))?;
        if tbl.metadata().properties().get(PROP_UPSERT_CONFIG) == Some(&json) {
            return Ok(()); // unchanged — no extra commit.
        }
        let tx = Transaction::new(&tbl);
        let applied = tx
            .update_table_properties()
            .set(PROP_UPSERT_CONFIG.to_owned(), json)
            .apply(tx.clone())
            .context("build update-properties action")?;
        applied
            .commit(self.catalog.as_ref())
            .await
            .with_context(|| format!("commit upsert config property for '{table}'"))?;
        Ok(())
    }

    /// Read a table's upsert config from its Iceberg table properties.
    /// `None` for an unknown table or an append-only table (no config property).
    pub async fn get_table_upsert_config(&self, table: &str) -> Option<UpsertConfig> {
        let tbl = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .ok()?;
        let json = tbl.metadata().properties().get(PROP_UPSERT_CONFIG)?;
        serde_json::from_str(json).ok()
    }

    /// The committed data files of `table`'s current snapshot — one per sealed
    /// segment, each a Parquet file at an object-store URL. A read replica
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
        let loaded = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .with_context(|| format!("load authoritative owned table '{table}'"))?;
        *self
            .metadata_file_io
            .lock()
            .map_err(|error| anyhow::anyhow!("owned metadata IO poisoned: {error}"))? =
            Some(loaded.file_io().clone());
        Ok(loaded)
    }

    /// Reopen an immutable recorded authority after current was removed. Storage
    /// credentials stay on the live sink, never in durable retirement records.
    pub async fn load_owned_metadata(&self, name: &str, metadata_location: &str) -> Result<Table> {
        let file_io = self
            .metadata_file_io
            .lock()
            .map_err(|error| anyhow::anyhow!("owned metadata IO poisoned: {error}"))?
            .clone()
            .context("owned immutable recovery requires configured metadata FileIO")?;
        Ok(iceberg::table::StaticTable::from_metadata_file(
            metadata_location,
            self.table_ident(name),
            file_io,
        )
        .await?
        .into_table())
    }

    pub async fn committed_data_files_from(
        tbl: &Table,
        table: &str,
    ) -> Result<Vec<CommittedDataFile>> {
        if tbl.metadata().current_snapshot_id().is_none() {
            return Ok(Vec::new());
        }
        // Authoritative segment ids from the snapshot summaries; the data file is
        // named `{segment_id}-{count}.parquet`, so we map file → segment id by the
        // (unique, `-`-anchored) prefix match against this set.
        let committed: Vec<String> = tbl
            .metadata()
            .snapshots()
            .filter_map(|s| {
                s.summary()
                    .additional_properties
                    .get(PROP_SEGMENT_ID)
                    .cloned()
            })
            .collect();
        let mut tasks = tbl
            .scan()
            .build()
            .with_context(|| format!("build scan for '{table}'"))?
            .plan_files()
            .await
            .with_context(|| format!("plan files for '{table}'"))?;
        let mut files = Vec::new();
        while let Some(task) = tasks.next().await {
            let task = task.with_context(|| format!("scan task for '{table}'"))?;
            let url = task.data_file_path().to_owned();
            let basename = url.rsplit('/').next().unwrap_or(&url);
            // The segment id is the committed id that prefixes the file name up to
            // the `-{count}` the writer appends (ids contain no `-`, so the match
            // is unambiguous).
            let Some(segment_id) = committed.iter().find(|id| {
                basename
                    .strip_prefix(id.as_str())
                    .is_some_and(|rest| rest.starts_with('-'))
            }) else {
                tracing::warn!(
                    table = %table,
                    file = %url,
                    "committed data file does not match any sealed segment id; skipping \
                     (native-scan would risk double-count)",
                );
                continue;
            };
            files.push(CommittedDataFile {
                segment_id: segment_id.clone(),
                url,
                record_count: task.record_count().unwrap_or(0),
                size_bytes: task.length(),
            });
        }
        Ok(files)
    }

    /// The table's Arrow schema, derived from its current Iceberg schema — what a
    /// replica registers the table with (no local `catalog.json` needed).
    pub async fn table_arrow_schema(&self, table: &str) -> Option<SchemaRef> {
        let tbl = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .ok()?;
        declared_arrow_schema(&tbl).ok()
    }

    /// List the owned tables in the sink's namespace (replica table discovery).
    ///
    /// # Errors
    /// Catalog listing failure.
    pub async fn list_owned_tables(&self) -> Result<Vec<String>> {
        let idents = self
            .catalog
            .list_tables(&self.namespace)
            .await
            .context("list owned Iceberg tables")?;
        Ok(idents.into_iter().map(|t| t.name).collect())
    }

    /// Build an in-memory catalog for a stateless READ replica purely from the
    /// shared Iceberg catalog — **no local `catalog.json`** (Phase 5a).
    ///
    /// Each owned table is registered with its Iceberg schema + star-tree config
    /// property and one native-scan catalog segment per committed Iceberg data
    /// file (`parquet_location` = the data-file URL) so `SELECT *` reads committed
    /// data straight from Iceberg. For UPSERT tables, validity is reconstructed
    /// from physical PK rows in the same captured committed generation. Shared
    /// bitmap pointers may include later uncommitted invalidations and are not
    /// authoritative for this replica generation.
    ///
    /// # Errors
    /// Catalog init, table listing/creation, or shared-validity load failures.
    async fn capture_replica_snapshot(&self, name: &str) -> Result<CommittedSnapshot> {
        // Queries need only the captured current graph. Replay requires the
        // stronger complete-append-ancestry proof in capture_committed_snapshot.
        let table = self.load_owned_table(name).await?;
        let properties = table.metadata().properties();
        let schema = declared_arrow_schema(&table)?;
        let upsert_config = properties
            .get(PROP_UPSERT_CONFIG)
            .map(|json| serde_json::from_str(json).context("decode replica upsert config"))
            .transpose()?;
        let star_tree_config = properties
            .get(PROP_STAR_TREE_CONFIG)
            .map(|json| serde_json::from_str(json).context("decode replica star-tree config"))
            .transpose()?;
        let mut data_files = Self::committed_data_files_from(&table, name).await?;
        data_files.sort_by_key(|file| segment_offset(&file.segment_id));
        Ok(CommittedSnapshot {
            snapshot_id: table.metadata().current_snapshot_id(),
            table,
            data_files,
            watermark: None,
            schema,
            upsert_config,
            star_tree_config,
        })
    }

    pub async fn hydrate_replica_catalog(
        &self,
        registry: &crate::iceberg_startree::IcebergStarTreeRegistry,
        bitmap_registry: &crate::bitmap_registry::BitmapRegistry,
        data_dir: &std::path::Path,
    ) -> Result<crate::catalog::Catalog> {
        let mut catalog =
            crate::catalog::Catalog::load(data_dir).context("init replica catalog")?;
        let namespace = self.namespace.to_url_string();
        for table in self.list_owned_tables().await? {
            let snapshot = self.capture_replica_snapshot(&table).await?;
            catalog
                .create_table(&table, Arc::clone(&snapshot.schema))
                .with_context(|| format!("replica: create table '{table}'"))?;
            let policy = crate::read_lifetime::ReaderPolicy::from_properties(
                snapshot.table.metadata().properties(),
            )?;
            catalog.set_table_storage_identity(
                &table,
                snapshot.table.metadata().uuid().to_string(),
                policy,
            )?;
            if let Some(cfg) = &snapshot.star_tree_config {
                catalog
                    .set_star_tree_config(&table, cfg.clone())
                    .with_context(|| format!("replica: set star-tree config for '{table}'"))?;
                registry
                    .discover_ready_artifact_from(
                        OWNED_CATALOG_NAME,
                        &namespace,
                        &table,
                        cfg.clone(),
                        &snapshot.table,
                    )
                    .await
                    .with_context(|| format!("replica: discover star-tree for '{table}'"))?;
            }
            if let Some(config) = &snapshot.upsert_config {
                catalog.set_upsert_config(&table, config.clone())?;
                let recovered = snapshot.rebuild_upsert(&config.primary_key_columns).await?;
                for (segment_id, bitmap) in recovered.validity {
                    crate::bitmap_registry::register_bitmap(
                        bitmap_registry,
                        &table,
                        &segment_id,
                        bitmap,
                    )?;
                }
            }
            let committed = snapshot.data_files;
            // Single-copy step 2/4.4b: register one native-scan segment per
            // committed Iceberg data file (append-only AND upsert).
            for df in committed {
                catalog
                    .add_segment(
                        &table,
                        crate::catalog::SegmentMetadata {
                            id: df.segment_id,
                            row_count: usize::try_from(df.record_count).unwrap_or(usize::MAX),
                            size_bytes: df.size_bytes,
                            created_at: chrono::Utc::now(),
                            index_config_hash: None,
                            index_size_bytes: None,
                            indexed_at: None,
                            invalid_row_count: None,
                            inverted_index_hash: None,
                            bloom_filter_hash: None,
                            range_index_hash: None,
                            parquet_location: Some(df.url),
                        },
                    )
                    .with_context(|| format!("replica: register Iceberg segment for '{table}'"))?;
            }
        }
        Ok(catalog)
    }
}

/// Resolve offsets and append identities from this captured snapshot's ancestry,
/// excluding detached snapshots. Owned upsert reconstruction requires complete
/// append history; unsupported deletion/expiration must fail before offsets move.
fn committed_ancestry(table: &Table) -> Result<(Vec<String>, Option<OffsetWatermark>)> {
    let mut ids = Vec::new();
    let mut visited = HashSet::new();
    let mut segment_ids = HashSet::new();
    let mut watermark: Option<OffsetWatermark> = None;
    let mut next = table.metadata().current_snapshot_id();
    while let Some(id) = next {
        anyhow::ensure!(visited.insert(id), "cycle in owned snapshot ancestry");
        let snapshot = table
            .metadata()
            .snapshot_by_id(id)
            .with_context(|| format!("owned snapshot ancestry is missing snapshot {id}"))?;
        anyhow::ensure!(
            snapshot.summary().operation == iceberg::spec::Operation::Append,
            "owned recovery requires append-only snapshot history"
        );
        let properties = &snapshot.summary().additional_properties;
        let segment_id = properties
            .get(PROP_SEGMENT_ID)
            .context("owned snapshot is missing its segment identity")?;
        anyhow::ensure!(
            segment_ids.insert(segment_id.clone()),
            "duplicate segment identity in owned snapshot ancestry"
        );
        ids.push(segment_id.clone());
        let encoded = properties
            .get(PROP_KAFKA_OFFSETS)
            .context("owned snapshot is missing its Kafka watermark")?;
        merge_ancestry_watermark(&mut watermark, OffsetWatermark::decode(encoded)?)?;
        next = snapshot.parent_snapshot_id();
    }
    ids.reverse();
    Ok((ids, watermark))
}

fn merge_ancestry_watermark(
    merged: &mut Option<OffsetWatermark>,
    incoming: OffsetWatermark,
) -> Result<()> {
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

async fn committed_files_in_table(
    table: &Table,
    segment_ids: &[String],
) -> Result<Vec<CommittedDataFile>> {
    let Some(snapshot_id) = table.metadata().current_snapshot_id() else {
        return Ok(Vec::new());
    };
    let positions: HashMap<&str, usize> = segment_ids
        .iter()
        .enumerate()
        .map(|(position, id)| (id.as_str(), position))
        .collect();
    let mut files = vec![None; segment_ids.len()];
    let mut tasks = table
        .scan()
        .snapshot_id(snapshot_id)
        .build()?
        .plan_files()
        .await?;
    while let Some(task) = tasks.next().await {
        let task = task.context("plan committed owned data file")?;
        anyhow::ensure!(
            task.deletes().is_empty(),
            "owned recovery cannot ignore Iceberg deletes"
        );
        let url = task.data_file_path();
        let basename = url
            .rsplit('/')
            .next()
            .context("data file has no basename")?;
        let (segment_id, _) = basename
            .strip_suffix(".parquet")
            .and_then(|name| name.rsplit_once('-'))
            .context("owned data file has no segment identity")?;
        let position = *positions
            .get(segment_id)
            .context("owned data file is outside the captured append ancestry")?;
        anyhow::ensure!(
            files[position].is_none(),
            "owned segment must have exactly one physical data file"
        );
        files[position] = Some(CommittedDataFile {
            segment_id: segment_id.to_owned(),
            url: url.to_owned(),
            record_count: task
                .record_count()
                .context("owned file has no physical row count")?,
            size_bytes: task.file_size_in_bytes(),
        });
    }
    files
        .into_iter()
        .map(|file| file.context("owned append ancestry references a missing data file"))
        .collect()
}

fn declared_arrow_schema(table: &Table) -> Result<SchemaRef> {
    let arrow: ArrowSchema = table.metadata().current_schema().as_ref().try_into()?;
    let declared = table
        .metadata()
        .properties()
        .get(PROP_TS_UNITS)
        .map_or_else(
            || arrow.clone(),
            |units| crate::iceberg_schema::denormalize_arrow_schema(&arrow, units),
        );
    Ok(Arc::new(declared))
}

/// Read a committed Iceberg data file's primary-key columns (in physical row
/// order) via the table's `FileIO`. Backend-agnostic: works for the live S3
/// object store AND a local-FS / in-memory test catalog (unlike the S3-only
/// `read_record_batches`). Row positions are preserved through the projection, so
/// the doc-ids derived from the rebuilt PK index align with the validity bitmap
/// applied on the full scan.
pub(crate) async fn read_pk_columns_via_file_io(
    table: &Table,
    url: &str,
    pk_cols: &[String],
) -> Result<Vec<RecordBatch>> {
    read_pk_columns_bounded(table, url, pk_cols, None).await
}

pub(crate) async fn read_pk_columns_bounded(
    table: &Table,
    url: &str,
    pk_cols: &[String],
    lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    stream_pk_columns_bounded(table, url, pk_cols, lifetime, |batch| {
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
    lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
    mut consume: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<()> {
    use parquet::arrow::ProjectionMask;
    use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
    let input = table.file_io().new_input(url)?;
    let metadata = if let Some(token) = &lifetime {
        token.run(input.metadata()).await??
    } else {
        input.metadata().await?
    };
    let reader = if let Some(token) = &lifetime {
        token.run(input.reader()).await??
    } else {
        input.reader().await?
    };
    let reader = iceberg::arrow::ArrowFileReader::new(metadata, reader);
    let reader: Box<dyn parquet::arrow::async_reader::AsyncFileReader> =
        if let Some(token) = &lifetime {
            Box::new(crate::deadline_storage::DeadlineParquetReader::new(
                Box::new(reader),
                Arc::clone(token),
            ))
        } else {
            Box::new(reader)
        };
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
    let mut reader = builder
        .with_projection(mask)
        .build()
        .with_context(|| format!("build parquet reader for '{url}'"))?;
    while let Some(batch) = reader.next().await {
        if let Some(token) = &lifetime {
            token.check()?;
        }
        consume(batch.with_context(|| format!("read PK batch from '{url}'"))?)?;
    }
    if let Some(token) = &lifetime {
        token.check()?;
    }
    Ok(())
}

/// Parse the Kafka offset encoded in a deterministic segment id
/// (`{table}__p{part}__o{offset}`), for ordering segments oldest-first. Returns
/// `u64::MAX` for an unparseable id so it sorts last (a malformed id never
/// silently wins last-writer-wins over a well-formed older segment).
pub(crate) fn segment_offset(segment_id: &str) -> u64 {
    segment_id
        .rsplit_once("__o")
        .and_then(|(_, off)| off.parse::<u64>().ok())
        .unwrap_or(u64::MAX)
}

/// Phase-4 hybrid classifier: return a table's **local-tail** sealed segments.
///
/// The local-tail = sealed segments NOT yet committed to Iceberg, which must
/// still be read from the local catalog; the committed ones are read from
/// Iceberg instead. Membership is per-segment-id (not an offset cut), so a
/// committed segment above an uncommitted hole never masks the hole: the hole
/// stays in the tail and is served locally → no gap.
#[must_use]
pub fn local_tail_segments<'a, S: std::hash::BuildHasher>(
    sealed: &'a [crate::catalog::SegmentMetadata],
    committed: &HashSet<String, S>,
) -> Vec<&'a crate::catalog::SegmentMetadata> {
    sealed
        .iter()
        .filter(|s| !committed.contains(&s.id))
        .collect()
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

/// Write `batches` as one (or more) Iceberg data file(s) under the table's
/// warehouse location via iceberg-rust's `DataFileWriter` (which derives the
/// `DataFile` descriptor + column stats for us).
///
/// `props` shapes the written Parquet (per-column bloom filters, sorted/no-dict
/// encodings, row-group sizing). Single-copy sealed storage: the one Iceberg
/// copy carries the SAME optimizations the local flush write used to apply.
async fn write_batches_as_data_files(
    table: &Table,
    batches: &[RecordBatch],
    file_prefix: &str,
    props: WriterProperties,
) -> Result<Vec<iceberg::spec::DataFile>> {
    let location_generator =
        DefaultLocationGenerator::new(table.metadata()).context("location generator")?;
    // The file name prefix is the (unique) segment id so a second seal of the
    // same table never collides on the data-file path. (`DefaultFileNameGenerator`
    // names files `<prefix>-<counter>.parquet`, and each commit resets the
    // counter — so a fixed prefix would re-emit the same path.)
    let file_name_generator =
        DefaultFileNameGenerator::new(file_prefix.to_owned(), None, DataFileFormat::Parquet);
    let parquet_writer_builder =
        ParquetWriterBuilder::new(props, table.metadata().current_schema().clone());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_writer_builder,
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
    for batch in batches {
        let aligned = crate::iceberg_schema::cast_batch_to_schema(batch, &table_arrow)
            .context("align batch to table schema")?;
        writer.write(aligned).await.context("write batch")?;
    }
    writer.close().await.context("close data writer")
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

    fn recovery_upsert_config() -> UpsertConfig {
        UpsertConfig {
            mode: crate::upsert::UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        }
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

    #[tokio::test]
    async fn upsert_preparation_cannot_recreate_a_dropped_native_generation() {
        let (_directory, sink, schema) = recovery_sink().await;
        let config = recovery_upsert_config();
        sink.fence_table_generation("events", "old-native-uuid")
            .unwrap();
        let error = sink
            .prepare_upsert_table_with_generation("events", &schema, &config, "old-native-uuid")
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
        sink.prepare_upsert_table_with_generation("events", &schema, &config, "new-native-uuid")
            .await
            .unwrap();
        let table = sink.load_owned_table("events").await.unwrap();
        assert!(
            table
                .metadata()
                .properties()
                .contains_key(PROP_UPSERT_CONFIG)
        );
    }

    #[tokio::test]
    async fn upsert_configuration_is_durable_before_first_data_publication() {
        let (_directory, sink, schema) = recovery_sink().await;
        let config = recovery_upsert_config();
        sink.prepare_upsert_table("events", &schema, &config)
            .await
            .expect("prepare required upsert property");
        let empty = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(empty.upsert_config, Some(config.clone()));
        assert!(empty.snapshot_id.is_none());
        assert!(empty.data_files.is_empty());
        assert!(empty.watermark.is_none());
        commit_recovery_rows(&sink, &schema, 0, 10, vec![1]).await;
        let committed = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(committed.upsert_config, Some(config));
        assert!(committed.snapshot_id.is_some());
    }

    #[tokio::test]
    async fn invalid_upsert_configuration_cannot_prepare_data_publication() {
        let (_directory, sink, schema) = recovery_sink().await;
        let mut config = recovery_upsert_config();
        config.primary_key_columns = vec!["missing".to_owned()];
        assert!(
            sink.prepare_upsert_table("events", &schema, &config)
                .await
                .is_err()
        );
        assert!(
            sink.capture_committed_snapshot("events")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn captured_recovery_preserves_generation_and_all_partition_offsets() {
        let (_directory, sink, schema) = recovery_sink().await;
        let config = recovery_upsert_config();
        sink.prepare_upsert_table("events", &schema, &config)
            .await
            .unwrap();
        commit_recovery_rows(&sink, &schema, 0, 10, vec![1]).await;
        commit_recovery_rows(&sink, &schema, 1, 7, vec![2]).await;
        let captured = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();
        // Interleave publication after capturing metadata, before PK I/O. Both
        // recovery and replica hydration must still reconstruct the old generation.
        commit_recovery_rows(&sink, &schema, 0, 20, vec![1]).await;
        let before = captured
            .rebuild_upsert(&config.primary_key_columns)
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
        assert_ne!(captured.snapshot_id, current.snapshot_id);
        assert_eq!(
            current.watermark,
            Some(OffsetWatermark::new("source", vec![(0, 20), (1, 7)]))
        );
        let after = current
            .rebuild_upsert(&config.primary_key_columns)
            .await
            .unwrap();
        assert_eq!(after.manager.len(), 2);
        assert_eq!(after.validity.len(), 3);
        assert_eq!(after.validity[0].0, "events__p0__o10");
        assert!(
            after.validity[0].1.is_empty(),
            "fully superseded segment requires explicit empty validity"
        );
        assert_eq!(after.validity[1].0, "events__p1__o7");
        assert_eq!(after.validity[1].1.len(), 1);
        assert_eq!(after.validity[2].0, "events__p0__o20");
        assert_eq!(after.validity[2].1.len(), 1);

        let replica_dir = tempfile::tempdir().unwrap();
        let registry = crate::iceberg_startree::IcebergStarTreeRegistry::new();
        let bitmaps = crate::bitmap_registry::new_bitmap_registry();
        let replica = sink
            .hydrate_replica_catalog(&registry, &bitmaps, replica_dir.path())
            .await
            .unwrap();
        assert_eq!(replica.get_table("events").unwrap().segments().len(), 3);
        let old_validity =
            crate::bitmap_registry::get_bitmap(&bitmaps, "events", "events__p0__o10")
                .expect("replica registers fully superseded segment validity");
        assert!(old_validity.read().unwrap().is_empty());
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
        sink.prepare_upsert_table("events", &schema, &config)
            .await
            .unwrap();
        commit_recovery_rows(&sink, &schema, 0, 10, vec![20, 10]).await;
        commit_recovery_rows(&sink, &schema, 0, 20, vec![20]).await;
        let captured = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .unwrap();
        let recovered = captured
            .rebuild_upsert(&config.primary_key_columns)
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
                .rebuild_upsert(&config.primary_key_columns)
                .await
                .is_err(),
            "missing committed data must fail recovery, never become all-valid"
        );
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

    fn seg(id: &str) -> crate::catalog::SegmentMetadata {
        use chrono::{TimeZone as _, Utc};
        crate::catalog::SegmentMetadata {
            id: id.to_owned(),
            row_count: 100,
            size_bytes: 1000,
            created_at: Utc.with_ymd_and_hms(2026, 6, 22, 0, 0, 0).unwrap(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        }
    }

    #[test]
    fn local_tail_excludes_committed_segments() {
        let sealed = vec![
            seg("events__p0__o100"),
            seg("events__p0__o200"),
            seg("events__p0__o300"),
        ];
        let committed: HashSet<String> =
            ["events__p0__o100".to_owned(), "events__p0__o300".to_owned()]
                .into_iter()
                .collect();
        let tail = local_tail_segments(&sealed, &committed);
        // Only o200 is uncommitted → it is the local-tail (served locally). The
        // committed o100/o300 are read from Iceberg, not double-counted.
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].id, "events__p0__o200");
    }

    #[test]
    fn local_tail_keeps_hole_below_a_committed_segment() {
        // o200 is an uncommitted HOLE below the committed o300. A naive
        // watermark cut ("<= 300 is in Iceberg") would wrongly drop it; the
        // per-segment-id classifier keeps it in the tail → no gap.
        let sealed = vec![seg("t__p0__o100"), seg("t__p0__o200"), seg("t__p0__o300")];
        let committed: HashSet<String> = ["t__p0__o100".to_owned(), "t__p0__o300".to_owned()]
            .into_iter()
            .collect();
        let tail = local_tail_segments(&sealed, &committed);
        assert_eq!(tail.len(), 1);
        assert_eq!(
            tail[0].id, "t__p0__o200",
            "the hole must remain in the tail"
        );
    }

    #[test]
    fn local_tail_all_committed_is_empty() {
        let sealed = vec![seg("t__p0__o1"), seg("t__p0__o2")];
        let committed: HashSet<String> = ["t__p0__o1".to_owned(), "t__p0__o2".to_owned()]
            .into_iter()
            .collect();
        assert!(local_tail_segments(&sealed, &committed).is_empty());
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
    /// µs, the original ms precision must be recorded in the `flaredb.ts_units`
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

        // The original ms precision is recorded as a table property.
        let units = tbl
            .metadata()
            .properties()
            .get(PROP_TS_UNITS)
            .expect("ts_units property present");
        assert!(
            units.contains("event_time=ms"),
            "ts_units must record event_time=ms, got: {units}",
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
    /// inputs a replica registers as native-scan segments.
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
        let mut ids: Vec<&str> = files.iter().map(|f| f.segment_id.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(
            ids,
            vec!["events__p0__o10", "events__p0__o20"],
            "each data file maps to its authoritative committed segment id"
        );
        assert!(
            sink.committed_data_files("nope")
                .await
                .expect("none")
                .is_empty(),
            "unknown table yields no data files"
        );
    }

    /// Single-copy step 2: replica hydration registers one native-scan segment per
    /// Iceberg data file for APPEND-ONLY tables (so `SELECT *` reads committed data
    /// from Iceberg), but for UPSERT tables records the config and leaves segments
    /// empty (positional validity is deferred to the step-4 single-write flip).
    #[tokio::test]
    async fn replica_hydration_registers_iceberg_segments_append_only_and_upsert() {
        use std::collections::HashMap;

        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::arrow::record_batch::RecordBatch;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog, CatalogBuilder};

        use crate::iceberg_startree::IcebergStarTreeRegistry;
        use crate::upsert::{UpsertConfig, UpsertMode};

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
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
            ],
        )
        .expect("batch");
        for table in ["appendonly", "upserted"] {
            sink.commit_segment(SegmentCommit {
                table,
                arrow_schema: &schema,
                batches: std::slice::from_ref(&batch),
                segment_id: &format!("{table}__p0__o1"),
                watermark: &OffsetWatermark::new(table, vec![(0, 1)]),
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .expect("commit")
            .expect("snapshot");
        }
        sink.set_table_upsert_config(
            "upserted",
            &UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["id".to_owned()],
                comparison_column: None,
                max_entries: None,
            },
        )
        .await
        .expect("publish upsert config");

        let data_dir = tempfile::tempdir().expect("data dir");
        let registry = IcebergStarTreeRegistry::new();
        let bitmap_registry = crate::bitmap_registry::new_bitmap_registry();
        let catalog = sink
            .hydrate_replica_catalog(&registry, &bitmap_registry, data_dir.path())
            .await
            .expect("hydrate");

        let ao = catalog.get_table("appendonly").expect("appendonly table");
        assert_eq!(
            ao.segments().len(),
            1,
            "append-only registers one segment per Iceberg data file"
        );
        assert!(
            ao.segments()[0].parquet_location.is_some(),
            "the segment points at the Iceberg data-file URL"
        );
        assert!(ao.upsert_config().is_none());

        // Step 4.4b: upsert tables ALSO register native-scan segments (over the
        // Iceberg data-file URL) — no longer left empty.
        let up = catalog.get_table("upserted").expect("upserted table");
        assert_eq!(
            up.segments().len(),
            1,
            "upsert now registers one segment per Iceberg data file (4.4b)"
        );
        assert!(up.segments()[0].parquet_location.is_some());
        assert!(
            up.upsert_config().is_some(),
            "the replica learns the upsert config from Iceberg properties"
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
}
