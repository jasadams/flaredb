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
    /// Row count of the data file (from the scan task; 0 if unreported).
    pub record_count: u64,
    /// Data file size in bytes.
    pub size_bytes: u64,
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
        })
    }

    /// Construct over an already-connected catalog handle (used by tests and by
    /// callers that share one connection).
    #[must_use]
    pub fn with_catalog(catalog: Arc<dyn Catalog>, namespace: &str) -> Self {
        Self {
            catalog,
            namespace: NamespaceIdent::new(namespace.to_owned()),
        }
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

        let schema = arrow_schema_to_schema_auto_assign_ids(arrow_schema)
            .with_context(|| format!("failed to convert schema for owned table '{table}'"))?;
        let creation = TableCreation::builder()
            .name(table.to_owned())
            .schema(schema)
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

    /// The snapshot id that committed `segment_id`, if any (idempotency lookup).
    #[must_use]
    pub async fn committed_snapshot_for(&self, table: &str, segment_id: &str) -> Option<i64> {
        let tbl = self
            .catalog
            .load_table(&self.table_ident(table))
            .await
            .ok()?;
        snapshot_id_for_segment(&tbl, segment_id)
    }

    /// The shared writable catalog handle. Phase 4 registers this on the read-side
    /// `IcebergStarTreeRegistry` (under a reserved owned-catalog name) so the
    /// existing `IcebergSegmentSource` can serve owned cold reads.
    #[must_use]
    pub fn catalog(&self) -> Arc<dyn Catalog> {
        Arc::clone(&self.catalog)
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
        let Ok(tbl) = self.catalog.load_table(&self.table_ident(table)).await else {
            return Ok(Vec::new());
        };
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
                record_count: task.record_count.unwrap_or(0),
                size_bytes: task.length,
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
        let arrow: ArrowSchema = tbl.metadata().current_schema().as_ref().try_into().ok()?;
        Some(Arc::new(arrow))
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
    /// property and an **empty** segment list: committed cold data is served from
    /// the owned Iceberg star-tree (Phase 4a), not from local segments, so the
    /// replica needs no local segment metadata. Append-only / star-tree tables
    /// only (the 5a scope — no hot tier, no uncommitted local-tail).
    ///
    /// # Errors
    /// Catalog init, table listing, or table creation failures.
    pub async fn hydrate_replica_catalog(
        &self,
        registry: &crate::iceberg_startree::IcebergStarTreeRegistry,
        data_dir: &std::path::Path,
    ) -> Result<crate::catalog::Catalog> {
        let mut catalog =
            crate::catalog::Catalog::load(data_dir).context("init replica catalog")?;
        let namespace = self.namespace.to_url_string();
        for table in self.list_owned_tables().await? {
            let Some(schema) = self.table_arrow_schema(&table).await else {
                continue; // unreadable schema — skip.
            };
            catalog
                .create_table(&table, schema)
                .with_context(|| format!("replica: create table '{table}'"))?;
            if let Some(cfg) = self.get_table_star_tree_config(&table).await {
                catalog
                    .set_star_tree_config(&table, cfg.clone())
                    .with_context(|| format!("replica: set star-tree config for '{table}'"))?;
                // Rebuild the registry's readiness from the shared index store so
                // the planner serves committed cold data from the owned star-tree.
                registry
                    .discover_ready_artifact(OWNED_CATALOG_NAME, &namespace, &table, cfg)
                    .await
                    .with_context(|| format!("replica: discover star-tree for '{table}'"))?;
            }

            // Single-copy step 2: serve committed sealed data on the native
            // (`SELECT *`) scan path straight from Iceberg. APPEND-ONLY tables
            // register one catalog segment per Iceberg data file
            // (`parquet_location` = the data-file URL), so the existing
            // `SegmentTable` path reads committed data from Iceberg with no further
            // wiring. UPSERT tables need the positional validity bitmap aligned to
            // a single copy (step 4) — so record the upsert config (for step 4)
            // but leave segments empty (native `SELECT *` returns nothing for now,
            // matching today's replica behavior; aggregation still serves via the
            // star-tree).
            if let Some(upsert_cfg) = self.get_table_upsert_config(&table).await {
                catalog
                    .set_upsert_config(&table, upsert_cfg)
                    .with_context(|| format!("replica: set upsert config for '{table}'"))?;
            } else {
                for df in self.committed_data_files(&table).await? {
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
                        .with_context(|| {
                            format!("replica: register Iceberg segment for '{table}'")
                        })?;
                }
            }
        }
        Ok(catalog)
    }

    /// Reconcile a set of locally-sealed segments that may be missing from
    /// Iceberg (build the set with [`collect_reconcile_candidates`]).
    ///
    /// Handles the dual-write crash window: a segment can be committed to the
    /// local `catalog.json` (and thus durable + queryable) but absent from
    /// Iceberg — because the best-effort commit failed transiently, or the
    /// process died between the local save and the Iceberg commit. For each
    /// candidate not already present in the sink, this re-reads the segment's
    /// Parquet from object storage and commits it (so the Iceberg data file gets
    /// proper field-id metadata — the same path the seal-time commit takes).
    /// Idempotent on the segment id; per-segment errors are logged, not fatal.
    /// Returns the number of segments re-committed.
    ///
    /// Takes an owned candidate list (not a `&Catalog`) so the caller never holds
    /// the catalog lock across the awaits here.
    pub async fn reconcile_candidates(
        &self,
        candidates: Vec<ReconcileCandidate>,
        object_store: &ObjectStorageConfig,
    ) -> usize {
        let mut recommitted = 0usize;
        for c in candidates {
            if self
                .committed_snapshot_for(&c.table, &c.segment_id)
                .await
                .is_some()
            {
                continue; // already in Iceberg.
            }
            match self.reconcile_one(&c, object_store).await {
                Ok(true) => {
                    recommitted += 1;
                    tracing::info!(
                        table = %c.table,
                        segment = %c.segment_id,
                        "reconciled locally-sealed segment into Iceberg",
                    );
                }
                Ok(false) => {} // raced / empty — fine.
                Err(e) => tracing::warn!(
                    table = %c.table,
                    segment = %c.segment_id,
                    error = %format!("{e:#}"),
                    "reconcile commit failed; will retry on the next startup",
                ),
            }
        }
        recommitted
    }

    /// Re-read one candidate's Parquet and commit it. Returns whether a snapshot
    /// was appended (`false` if it was already present / empty).
    async fn reconcile_one(
        &self,
        c: &ReconcileCandidate,
        base_store: &ObjectStorageConfig,
    ) -> Result<bool> {
        let store = object_store_for_url(base_store, &c.url)?;
        let (schema, batches) = crate::object_storage::read_record_batches(&store, &c.url, None)
            .await
            .with_context(|| {
                format!(
                    "failed to re-read Parquet for reconcile of '{}'",
                    c.segment_id
                )
            })?;
        if batches.is_empty() {
            return Ok(false);
        }
        let watermark = OffsetWatermark::new(c.topic.clone(), vec![(c.partition, c.offset)]);
        let snapshot = self
            .commit_segment(SegmentCommit {
                table: &c.table,
                arrow_schema: schema.as_ref(),
                batches: &batches,
                segment_id: &c.segment_id,
                watermark: &watermark,
                schema_id: 0,
                // Reconciliation re-reads an already-written Parquet into memory
                // (the on-disk encodings don't survive the round-trip) and has no
                // table config to hand; the default re-applies standard row-group
                // sizing. (This whole path is removed in the single-copy flip.)
                write_config: SegmentWriteConfig::default(),
            })
            .await?;
        Ok(snapshot.is_some())
    }
}

/// A locally-sealed segment that is a candidate for reconciliation into the
/// Iceberg sink. Built synchronously from the local catalog so the async
/// reconcile never holds the catalog lock.
#[derive(Debug, Clone)]
pub struct ReconcileCandidate {
    pub table: String,
    pub topic: String,
    pub segment_id: String,
    pub url: String,
    pub partition: i32,
    pub offset: i64,
}

/// Synchronously collect the sealed segments eligible for reconciliation.
///
/// Eligible = those with an object-store `parquet_location` and a deterministic
/// segment id. Call this while holding the catalog read lock briefly; then drop
/// the lock and pass the result to [`IcebergSink::reconcile_candidates`].
#[must_use]
pub fn collect_reconcile_candidates(
    catalog: &crate::catalog::Catalog,
    data_dir: &std::path::Path,
) -> Vec<ReconcileCandidate> {
    let mut out = Vec::new();
    for table_name in catalog.list_tables() {
        let Some(table) = catalog.get_table(table_name) else {
            continue;
        };
        // The watermark topic for reconciled segments comes from the table's
        // offset checkpoint; fall back to the table name if it is unreadable.
        let topic =
            read_offsets_topic(data_dir, table_name).unwrap_or_else(|| table_name.to_owned());
        for seg in table.segments() {
            let Some(url) = seg.parquet_location.as_deref() else {
                continue; // local-only segment — not eligible for the sink.
            };
            let Some((partition, offset)) = parse_segment_offset(&seg.id) else {
                tracing::warn!(
                    table = %table_name,
                    segment = %seg.id,
                    "skipping reconcile: segment id is not the deterministic \
                     '<table>__p<part>__o<offset>' form",
                );
                continue;
            };
            out.push(ReconcileCandidate {
                table: table_name.to_owned(),
                topic: topic.clone(),
                segment_id: seg.id.clone(),
                url: url.to_owned(),
                partition,
                offset,
            });
        }
    }
    out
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

/// Parse `(partition, offset)` from a deterministic segment id of the form
/// `<table>__p<partition>__o<offset>`. Returns `None` for legacy (e.g. ULID) ids.
fn parse_segment_offset(segment_id: &str) -> Option<(i32, i64)> {
    let (left, offset_str) = segment_id.rsplit_once("__o")?;
    let (_, partition_str) = left.rsplit_once("__p")?;
    let partition = partition_str.parse().ok()?;
    let offset = offset_str.parse().ok()?;
    Some((partition, offset))
}

/// Read the Kafka topic recorded in a table's offset checkpoint
/// (`{data_dir}/tables/{table}/offsets.json`), if present.
fn read_offsets_topic(data_dir: &std::path::Path, table: &str) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct TopicOnly {
        topic: String,
    }
    let path = data_dir.join("tables").join(table).join("offsets.json");
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice::<TopicOnly>(&bytes)
        .ok()
        .map(|t| t.topic)
}

/// Derive an [`ObjectStorageConfig`] targeting the bucket of an `s3://bucket/key`
/// URL, reusing the base creds/endpoint (the segment may live in a bucket that
/// differs from the sink's index bucket).
fn object_store_for_url(base: &ObjectStorageConfig, url: &str) -> Result<ObjectStorageConfig> {
    let rest = url
        .strip_prefix("s3://")
        .with_context(|| format!("segment parquet_location is not an s3:// URL: {url}"))?;
    let (bucket, _key) = rest
        .split_once('/')
        .with_context(|| format!("segment parquet_location has no key: {url}"))?;
    Ok(ObjectStorageConfig {
        bucket: bucket.to_owned(),
        ..base.clone()
    })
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
    // nullability match what the writer expects (the columns/types are identical;
    // only the schema object differs).
    let table_arrow: Arc<ArrowSchema> = Arc::new(
        table
            .metadata()
            .current_schema()
            .as_ref()
            .try_into()
            .context("derive arrow schema from table")?,
    );
    for batch in batches {
        let aligned = RecordBatch::try_new(table_arrow.clone(), batch.columns().to_vec())
            .context("align batch to table schema")?;
        writer.write(aligned).await.context("write batch")?;
    }
    writer.close().await.context("close data writer")
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn parse_segment_offset_deterministic_and_legacy() {
        assert_eq!(parse_segment_offset("events__p0__o4242"), Some((0, 4242)));
        assert_eq!(parse_segment_offset("a_b__p3__o100"), Some((3, 100)));
        // Legacy / non-deterministic ids → None (skipped by reconcile).
        assert_eq!(parse_segment_offset("01JABCDEF0123456789"), None);
        assert_eq!(parse_segment_offset("events__p0"), None);
        assert_eq!(parse_segment_offset("events__pX__oY"), None);
    }

    #[test]
    fn object_store_for_url_targets_segment_bucket() {
        let base = ObjectStorageConfig {
            endpoint: "memory://".to_owned(),
            bucket: "index".to_owned(),
            access_key_id: "k".to_owned(),
            secret_access_key: "s".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        let cfg = object_store_for_url(&base, "s3://warehouse/tables/t/seg/data.parquet")
            .expect("derive");
        assert_eq!(cfg.bucket, "warehouse");
        assert_eq!(cfg.endpoint, "memory://");
    }

    /// Reconciliation (container-free): a locally-sealed segment missing from
    /// Iceberg is re-read from object storage and committed, idempotently.
    ///
    /// Writes a real segment Parquet to the in-process in-memory object store,
    /// then drives `reconcile_candidates` against an in-process `MemoryCatalog`.
    #[tokio::test]
    async fn reconcile_candidates_commits_missing_segment() {
        use std::collections::HashMap;

        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::arrow::record_batch::RecordBatch;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog, CatalogBuilder};

        use crate::object_storage::IN_MEMORY_ENDPOINT;

        // In-memory object store (shared per bucket within the process).
        let store = ObjectStorageConfig {
            endpoint: IN_MEMORY_ENDPOINT.to_owned(),
            bucket: "warehouse".to_owned(),
            access_key_id: "k".to_owned(),
            secret_access_key: "s".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };

        // Write a real segment Parquet to the in-memory store via the flush path.
        let data_dir = tempfile::tempdir().expect("tmp");
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["US", "DE", "US"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
            ],
        )
        .expect("batch");
        let meta = crate::ingestion::flush::flush_batches(
            vec![batch],
            "events",
            data_dir.path(),
            schema,
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            100,
            Some(&store),
        )
        .await
        .expect("flush")
        .expect("segment metadata");
        let url = meta
            .parquet_location
            .expect("segment uploaded to object store");
        assert_eq!(meta.id, "events__p0__o100");

        // Sink over an in-process Iceberg catalog (in-memory FileIO).
        let warehouse = data_dir
            .path()
            .join("wh")
            .to_str()
            .expect("utf8")
            .to_owned();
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

        // The segment is NOT yet in Iceberg.
        assert!(
            sink.committed_snapshot_for("events", &meta.id)
                .await
                .is_none(),
            "precondition: segment must be missing from Iceberg"
        );

        let candidate = ReconcileCandidate {
            table: "events".to_owned(),
            topic: "events-topic".to_owned(),
            segment_id: meta.id.clone(),
            url,
            partition: 0,
            offset: 100,
        };

        // Reconcile re-commits the missing segment.
        let n = sink
            .reconcile_candidates(vec![candidate.clone()], &store)
            .await;
        assert_eq!(n, 1, "the missing segment must be reconciled");
        assert!(
            sink.committed_snapshot_for("events", &meta.id)
                .await
                .is_some(),
            "segment must now be present in Iceberg"
        );

        // Idempotent: a second reconcile re-commits nothing.
        let n2 = sink.reconcile_candidates(vec![candidate], &store).await;
        assert_eq!(
            n2, 0,
            "an already-reconciled segment must not be re-committed"
        );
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
    async fn replica_hydration_registers_iceberg_segments_append_only_only() {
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
        let catalog = sink
            .hydrate_replica_catalog(&registry, data_dir.path())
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

        let up = catalog.get_table("upserted").expect("upserted table");
        assert!(
            up.segments().is_empty(),
            "upsert sealed native-scan is deferred to the step-4 single-write flip"
        );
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
