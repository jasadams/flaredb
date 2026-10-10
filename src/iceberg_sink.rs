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

/// Snapshot-bound immutable validity manifest; protocol version travels with it.
pub const PROP_VALIDITY_MANIFEST: &str = "flaredb.validity.manifest";
/// Protocol version of the snapshot-bound row validity manifest.
pub const PROP_VALIDITY_PROTOCOL: &str = "flaredb.validity.protocol";

/// Snapshot-summary Kafka watermark (`<topic>:<partition>=<offset>,…`).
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
/// `docs/plans/2026-06-25-iceberg-timestamp-precision-design.md`.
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
    /// Row count of the data file (from the scan task; 0 if unreported).
    pub record_count: u64,
    /// Data file size in bytes.
    pub size_bytes: u64,
}

/// Exact append-only file membership from one pinned Iceberg snapshot.
#[derive(Debug)]
pub(crate) struct OwnedSnapshotSelection {
    pub(crate) snapshot_id: i64,
    pub(crate) files: Vec<CommittedDataFile>,
    _allocation: crate::index_memory::IndexAllocation,
}

#[derive(Debug)]
struct OwnedSelectionCache {
    pool: Option<std::sync::Weak<crate::cache_memory_pool::SharedCacheMemoryPool>>,
    nodes: std::sync::Mutex<Option<Box<SelectionNode>>>,
    _allocation: crate::index_memory::IndexAllocation,
}

#[derive(Debug)]
struct SelectionNode {
    table: String,
    slot: Arc<SelectionSlot>,
    next: Option<Box<Self>>,
    _allocation: crate::index_memory::IndexAllocation,
}

#[derive(Debug)]
struct SelectionSlot {
    value: tokio::sync::Mutex<Option<CachedSelection>>,
    _allocation: crate::index_memory::IndexAllocation,
}

#[derive(Debug)]
struct CachedSelection {
    snapshot_id: i64,
    selection: Option<Arc<OwnedSnapshotSelection>>,
}

impl OwnedSelectionCache {
    fn matches_pool(
        &self,
        pool: Option<&Arc<crate::cache_memory_pool::SharedCacheMemoryPool>>,
    ) -> bool {
        match (&self.pool, pool) {
            (None, None) => true,
            (Some(owner), Some(candidate)) => owner
                .upgrade()
                .is_some_and(|owner| Arc::ptr_eq(&owner, candidate)),
            _ => false,
        }
    }

    fn slot(&self, table: &str) -> Result<Arc<SelectionSlot>> {
        if let Some(slot) = self.find_slot(table)? {
            return Ok(slot);
        }
        let pool = self
            .pool
            .as_ref()
            .map(|pool| pool.upgrade().context("configured selection pool expired"))
            .transpose()?;
        let mut slot_memory = crate::index_memory::IndexAllocation::new(pool.clone())?;
        slot_memory
            .charge(std::mem::size_of::<SelectionSlot>() + 2 * std::mem::size_of::<usize>())?;
        let slot = Arc::new(SelectionSlot {
            value: tokio::sync::Mutex::new(None),
            _allocation: slot_memory,
        });
        let mut node_memory = crate::index_memory::IndexAllocation::new(pool)?;
        node_memory.charge(
            std::mem::size_of::<SelectionNode>()
                .checked_add(table.len())
                .context("selection cache key extent overflow")?,
        )?;
        let mut candidate = Box::new(SelectionNode {
            table: table.to_owned(),
            slot: Arc::clone(&slot),
            next: None,
            _allocation: node_memory,
        });
        let mut nodes = self
            .nodes
            .lock()
            .map_err(|error| anyhow::anyhow!("selection cache poisoned: {error}"))?;
        let mut cursor = nodes.as_deref();
        while let Some(node) = cursor {
            if node.table == table {
                return Ok(Arc::clone(&node.slot));
            }
            cursor = node.next.as_deref();
        }
        candidate.next = nodes.take();
        *nodes = Some(candidate);
        drop(nodes);
        Ok(slot)
    }

    fn find_slot(&self, table: &str) -> Result<Option<Arc<SelectionSlot>>> {
        let nodes = self
            .nodes
            .lock()
            .map_err(|error| anyhow::anyhow!("selection cache poisoned: {error}"))?;
        let mut cursor = nodes.as_deref();
        let selected = loop {
            let Some(node) = cursor else {
                break None;
            };
            if node.table == table {
                break Some(Arc::clone(&node.slot));
            }
            cursor = node.next.as_deref();
        };
        drop(nodes);
        Ok(selected)
    }
}

impl crate::cache_memory_pool::WorkerCacheReclaimer for OwnedSelectionCache {
    fn reclaim_one(&self) -> bool {
        let (released, removed) = {
            let Ok(mut nodes) = self.nodes.try_lock() else {
                return false;
            };
            let mut cursor = &mut *nodes;
            loop {
                let Some(node) = cursor.as_ref() else {
                    return false;
                };
                let mut released = None;
                let empty = node.slot.value.try_lock().is_ok_and(|mut value| {
                    if value
                        .as_ref()
                        .and_then(|cached| cached.selection.as_ref())
                        .is_some_and(|selection| Arc::strong_count(selection) == 1)
                    {
                        released = value.take();
                    }
                    value.is_none()
                        || value
                            .as_ref()
                            .is_some_and(|cached| cached.selection.is_none())
                });
                if empty && Arc::strong_count(&node.slot) == 1 {
                    let Some(mut removed) = cursor.take() else {
                        return false;
                    };
                    *cursor = removed.next.take();
                    break (released, Some(removed));
                }
                if released.is_some() {
                    break (released, None);
                }
                let Some(node) = cursor.as_mut() else {
                    return false;
                };
                cursor = &mut node.next;
            }
        };
        let reclaimed = released.is_some() || removed.is_some();
        drop((released, removed));
        reclaimed
    }
}

impl Drop for OwnedSelectionCache {
    fn drop(&mut self) {
        if let Ok(nodes) = self.nodes.get_mut() {
            let mut cursor = nodes.take();
            while let Some(mut node) = cursor {
                cursor = node.next.take();
            }
        }
    }
}

/// One exact pinned owned-table recovery generation selected by coordination.
#[derive(Debug, Default)]
pub struct StartupSnapshot {
    pub files: Vec<CommittedDataFile>,
    pub validity: HashMap<String, roaring::RoaringBitmap>,
    pub watermark: Option<OffsetWatermark>,
    // Decoded masks retain their admission while recovery borrows this snapshot.
    _validity_memory: Vec<crate::bitmap_journal::Grant>,
    _validity_memory_slots: crate::bitmap_journal::Grant,
    _validity_index_memory: crate::bitmap_journal::Grant,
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
    committed_ids: std::sync::Mutex<HashMap<String, HashSet<String>>>,
    selection_cache: std::sync::Mutex<Option<Arc<OwnedSelectionCache>>>,
    #[cfg(test)]
    selection_builds: std::sync::atomic::AtomicUsize,
    pending_validity_seals: std::sync::Mutex<
        crate::bitmap_journal::ChargedMap<crate::bitmap_journal::ChargedKey, PendingValiditySeal>,
    >,
}

#[derive(Debug)]
struct PendingValiditySeal {
    segment_id: crate::bitmap_journal::ChargedKey,
    captured: Option<Arc<Vec<crate::bitmap_registry::ValiditySnapshot>>>,
    attempted: bool,
    confirmed: bool,
}

impl std::fmt::Debug for IcebergSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSink")
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

impl IcebergSink {
    /// Rebuild one committed file without collecting physical rows or searching
    /// the historical manifest. The caller owns segment selection and PK locking.
    pub async fn projected_record_batches(
        &self,
        table_name: &str,
        url: &str,
        columns: &[String],
    ) -> Result<crate::object_storage::ProjectedBatchStream> {
        let table = self
            .catalog
            .load_table(&self.table_ident(table_name))
            .await?;
        projected_batches_via_file_io(&table, url, columns).await
    }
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
            committed_ids: std::sync::Mutex::new(HashMap::new()),
            selection_cache: std::sync::Mutex::new(None),
            #[cfg(test)]
            selection_builds: std::sync::atomic::AtomicUsize::new(0),
            pending_validity_seals: std::sync::Mutex::new(
                crate::bitmap_journal::ChargedMap::default(),
            ),
        })
    }

    /// Construct over an already-connected catalog handle (used by tests and by
    /// callers that share one connection).
    #[must_use]
    pub fn with_catalog(catalog: Arc<dyn Catalog>, namespace: &str) -> Self {
        Self {
            catalog,
            namespace: NamespaceIdent::new(namespace.to_owned()),
            committed_ids: std::sync::Mutex::new(HashMap::new()),
            selection_cache: std::sync::Mutex::new(None),
            #[cfg(test)]
            selection_builds: std::sync::atomic::AtomicUsize::new(0),
            pending_validity_seals: std::sync::Mutex::new(
                crate::bitmap_journal::ChargedMap::default(),
            ),
        }
    }

    /// Fail closed while a prior snapshot-validity seal has not acknowledged
    /// its committed baseline. The original deterministic seal may retry.
    /// Callers must check before capturing validity, under their publication gate.
    pub fn preflight_validity_seal(&self, table: &str, segment_id: &str) -> Result<()> {
        let pending = self
            .pending_validity_seals
            .lock()
            .map_err(|e| anyhow::anyhow!("Iceberg validity fence poisoned: {e}"))?;
        if let Some(prior) = pending.get(table) {
            anyhow::ensure!(
                prior.segment_id.as_str() == segment_id,
                "table '{table}' has unresolved validity seal '{}'; retry it before '{segment_id}'",
                prior.segment_id.as_str()
            );
        }
        let retrying = pending
            .get(table)
            .is_some_and(|seal| seal.attempted && !seal.confirmed);
        drop(pending);
        if retrying {
            // Cancellation may bypass the error handler. Recover its outcome
            // from durable history before retrying the same seal.
            self.committed_ids
                .lock()
                .map_err(|e| anyhow::anyhow!("Iceberg commit cache poisoned: {e}"))?
                .remove(table);
        }
        Ok(())
    }

    fn begin_validity_commit(&self, table: &str, segment_id: &str) -> Result<()> {
        let mut pending = self
            .pending_validity_seals
            .lock()
            .map_err(|e| anyhow::anyhow!("Iceberg validity fence poisoned: {e}"))?;
        if let Some(prior) = pending.get(table) {
            anyhow::ensure!(
                prior.segment_id.as_str() == segment_id,
                "table '{table}' has unresolved validity seal '{}'",
                prior.segment_id.as_str()
            );
        } else {
            pending.admit_insert(&None)?;
            pending.insert(
                crate::bitmap_journal::ChargedKey::new(table, &None)?,
                PendingValiditySeal {
                    segment_id: crate::bitmap_journal::ChargedKey::new(segment_id, &None)?,
                    captured: None,
                    attempted: false,
                    confirmed: false,
                },
            );
        }
        pending
            .get_mut(table)
            .context("validity seal disappeared")?
            .attempted = true;
        drop(pending);
        Ok(())
    }

    fn confirm_validity_commit(&self, table: &str) -> Result<()> {
        let mut pending = self
            .pending_validity_seals
            .lock()
            .map_err(|e| anyhow::anyhow!("Iceberg validity fence poisoned: {e}"))?;
        if let Some(seal) = pending.get_mut(table) {
            seal.confirmed = true;
        }
        drop(pending);
        Ok(())
    }

    /// Retain the charged captured generation until compatibility publication
    /// finishes. The fence prevents a later seal from making this mask stale.
    pub(crate) fn retain_validity_capture(
        &self,
        table: &str,
        segment_id: &str,
        captured: Arc<Vec<crate::bitmap_registry::ValiditySnapshot>>,
        policy: &crate::bitmap_journal::Allocator,
    ) -> Result<()> {
        let mut pending = self
            .pending_validity_seals
            .lock()
            .map_err(|e| anyhow::anyhow!("Iceberg validity fence poisoned: {e}"))?;
        if let Some(prior) = pending.get_mut(table) {
            anyhow::ensure!(
                prior.segment_id.as_str() == segment_id,
                "another validity seal is pending"
            );
            prior.captured = Some(captured);
        } else {
            pending.admit_insert(policy)?;
            pending.insert(
                crate::bitmap_journal::ChargedKey::new(table, policy)?,
                PendingValiditySeal {
                    segment_id: crate::bitmap_journal::ChargedKey::new(segment_id, policy)?,
                    captured: Some(captured),
                    attempted: false,
                    confirmed: false,
                },
            );
        }
        drop(pending);
        Ok(())
    }

    pub(crate) fn retained_validity_capture(
        &self,
        table: &str,
        segment_id: &str,
    ) -> Result<Option<Arc<Vec<crate::bitmap_registry::ValiditySnapshot>>>> {
        self.preflight_validity_seal(table, segment_id)?;
        let pending = self
            .pending_validity_seals
            .lock()
            .map_err(|e| anyhow::anyhow!("Iceberg validity fence poisoned: {e}"))?;
        let captured = pending.get(table).and_then(|seal| seal.captured.clone());
        drop(pending);
        Ok(captured)
    }

    /// Release after committed-baseline acknowledgement and compatibility
    /// publication. Compatibility cannot roll back the authoritative baseline.
    pub fn acknowledge_validity_seal(&self, table: &str, segment_id: &str) -> Result<()> {
        let mut pending = self
            .pending_validity_seals
            .lock()
            .map_err(|e| anyhow::anyhow!("Iceberg validity fence poisoned: {e}"))?;
        if let Some(prior) = pending.get(table) {
            anyhow::ensure!(
                prior.segment_id.as_str() == segment_id,
                "cannot acknowledge '{segment_id}' while '{}' owns the validity fence",
                prior.segment_id.as_str()
            );
            pending.remove(table);
        }
        if pending.is_empty() {
            *pending = crate::bitmap_journal::ChargedMap::default();
        }
        drop(pending);
        Ok(())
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
        let mut table_props = HashMap::new();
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

    /// Explicit startup migration of the durable segment-ID history into the
    /// direct single-writer idempotency index. No data/validity bytes are read.
    pub async fn warm_committed_segment_cache(&self, table: &str) -> Result<()> {
        let tbl = match self.catalog.load_table(&self.table_ident(table)).await {
            Ok(table) => table,
            Err(error) if error.kind() == iceberg::ErrorKind::TableNotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let ids = committed_ids_in(&tbl);
        self.committed_ids
            .lock()
            .map_err(|e| anyhow::anyhow!("Iceberg commit cache poisoned: {e}"))?
            .insert(table.to_owned(), ids);
        Ok(())
    }

    fn segment_already_committed(
        &self,
        table: &str,
        pinned: &Table,
        segment: &str,
    ) -> Result<bool> {
        let mut cache = self
            .committed_ids
            .lock()
            .map_err(|e| anyhow::anyhow!("Iceberg commit cache poisoned: {e}"))?;
        // New/test sinks lazily initialize. Production recovery warms legacy
        // tables before starting ingestion tasks; normal seals inspect one key.
        let ids = cache
            .entry(table.to_owned())
            .or_insert_with(|| committed_ids_in(pinned));
        let committed = ids.contains(segment)
            || pinned
                .metadata()
                .current_snapshot()
                .is_some_and(|snapshot| {
                    snapshot
                        .summary()
                        .additional_properties
                        .get(PROP_SEGMENT_ID)
                        .is_some_and(|id| id == segment)
                });
        drop(cache);
        Ok(committed)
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
        self.commit_segment_with_validity(commit, None).await
    }

    /// Append data, Kafka watermark and immutable validity generation together.
    /// Staging/manifest failure leaves the prior snapshot authoritative.
    pub async fn commit_segment_with_validity(
        &self,
        commit: SegmentCommit<'_>,
        validity: Option<&crate::shared_validity::StagedValidityDelta>,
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
        self.preflight_validity_seal(table, segment_id)?;
        let tbl = self.ensure_table(table, arrow_schema).await?;

        if self.segment_already_committed(table, &tbl, segment_id)? {
            // Already committed (re-seal / retry after a crash) — skip.
            self.confirm_validity_commit(table)?;
            return Ok(None);
        }

        let props = build_segment_writer_properties(arrow_schema, write_config);
        let ChargedDataFiles {
            files: data_files,
            _memory: _footer_memory,
        } = write_batches_as_data_files(&tbl, batches, segment_id, props)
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
        if let Some(validity) = validity {
            anyhow::ensure!(
                committed_files.len() == 1,
                "snapshot validity requires exactly one new data object"
            );
            let parent = snapshot_validity_manifest(&tbl)?.map(str::to_owned);
            let legacy_base = if parent.is_none() {
                tbl.metadata().current_snapshot_id()
            } else {
                None
            };
            let manifest = validity
                .write_manifest(parent, legacy_base, segment_id, &committed_files[0].url)
                .await?;
            props.insert(PROP_VALIDITY_MANIFEST.to_owned(), manifest);
            props.insert(PROP_VALIDITY_PROTOCOL.to_owned(), "1".to_owned());
        }

        let tx = Transaction::new(&tbl);
        let applied = tx
            .fast_append()
            .add_data_files(data_files)
            .set_snapshot_properties(props)
            .apply(tx.clone())
            .context("failed to build fast-append action")?;
        // Arm before the remote await: a cancelled future or a lost response
        // can follow a successful append. Keep the fence through baseline ack.
        if validity.is_some() {
            self.begin_validity_commit(table, segment_id)?;
        }
        if let Err(error) = applied.commit(self.catalog.as_ref()).await {
            // A lost remote response may follow a successful append. Rebuild
            // from fresh durable metadata before any subsequent retry, even if
            // another append moves the current snapshot past this segment.
            self.committed_ids
                .lock()
                .map_err(|e| anyhow::anyhow!("Iceberg commit cache poisoned: {e}"))?
                .remove(table);
            return Err(error)
                .with_context(|| format!("failed to commit Iceberg snapshot for '{table}'"));
        }

        self.committed_ids
            .lock()
            .map_err(|e| anyhow::anyhow!("Iceberg commit cache poisoned: {e}"))?
            .entry(table.to_owned())
            .or_default()
            .insert(segment_id.to_owned());
        self.confirm_validity_commit(table)?;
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

    /// Resolve validity references selected by the current pinned Iceberg
    /// snapshot. Startup may inspect the manifest chain; seals never do.
    pub async fn snapshot_validity_entries(
        &self,
        table: &str,
        config: &crate::object_storage::ObjectStorageConfig,
    ) -> Result<HashMap<String, crate::shared_validity::SnapshotValidityEntry>> {
        let tbl = self.catalog.load_table(&self.table_ident(table)).await?;
        let Some(manifest) = snapshot_validity_manifest(&tbl)? else {
            return Ok(HashMap::new());
        };
        crate::shared_validity::resolve_snapshot_validity(config, manifest).await
    }

    /// Startup migration against one exact pinned snapshot. Batch reads are
    /// streamed; normal seals never invoke this history reconstruction. Required
    /// immutable references fail closed rather than falling back to ahead local
    /// sidecars. Legacy/no-reference rows use the same PK reconstruction as replicas.
    pub async fn startup_snapshot(
        &self,
        table: &str,
        config: Option<&crate::object_storage::ObjectStorageConfig>,
        pk_cols: &[String],
        allocator: crate::bitmap_journal::Allocator,
    ) -> Result<StartupSnapshot> {
        let pinned = match self.catalog.load_table(&self.table_ident(table)).await {
            Ok(table) => table,
            Err(error) if error.kind() == iceberg::ErrorKind::TableNotFound => {
                return Ok(StartupSnapshot::default());
            }
            Err(error) => return Err(error.into()),
        };
        let committed = Self::committed_data_files_in(&pinned, table).await?;
        let entries = if let Some(manifest) = snapshot_validity_manifest(&pinned)? {
            crate::shared_validity::resolve_snapshot_validity_with_allocator(
                config.context("snapshot validity requires configured shared storage")?,
                manifest,
                allocator.clone(),
            )
            .await?
        } else {
            crate::shared_validity::SnapshotValidityReferences::default()
        };
        let validity_slots = crate::bitmap_journal::reserve(
            &allocator,
            committed
                .len()
                .checked_mul(std::mem::size_of::<crate::bitmap_journal::Grant>())
                .context("startup validity owner extent overflow")?,
        )?;
        let mut validity_memory = Vec::with_capacity(committed.len());
        let validity_index_memory =
            crate::bitmap_journal::reserve(&allocator, startup_validity_index_bytes(&committed)?)?;
        let needs_legacy = committed.iter().any(|file| {
            entries
                .get(&file.segment_id)
                .is_none_or(|entry| entry.data_file.as_deref() != Some(file.url.as_str()))
        });
        let mut bitmaps = if needs_legacy && !pk_cols.is_empty() {
            rebuild_snapshot_pk_validity(&pinned, &committed, pk_cols).await?
        } else {
            HashMap::with_capacity(committed.len())
        };
        for file in &committed {
            if let Some(entry) = entries
                .get(&file.segment_id)
                .filter(|entry| entry.data_file.as_deref() == Some(file.url.as_str()))
            {
                let decoded = crate::shared_validity::fetch_snapshot_entry_with_extent(
                    config.context("snapshot validity requires configured shared storage")?,
                    entry,
                    usize::try_from(file.record_count)
                        .context("startup row count exceeds usize")?,
                    allocator.clone(),
                )
                .await?;
                let (bitmap, charge) = decoded.into_parts();
                validity_memory.push(charge);
                bitmaps.insert(file.segment_id.clone(), bitmap);
            }
        }
        let watermark = pinned
            .metadata()
            .current_snapshot()
            .and_then(|snapshot| {
                snapshot
                    .summary()
                    .additional_properties
                    .get(PROP_KAFKA_OFFSETS)
            })
            .map(|encoded| OffsetWatermark::decode(encoded))
            .transpose()
            .context("invalid pinned owned-table offset watermark")?;
        Ok(StartupSnapshot {
            files: committed,
            validity: bitmaps,
            watermark,
            _validity_memory: validity_memory,
            _validity_memory_slots: validity_slots,
            _validity_index_memory: validity_index_memory,
        })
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
    fn owned_selection_cache(
        &self,
        pool: Option<Arc<crate::cache_memory_pool::SharedCacheMemoryPool>>,
    ) -> Result<Arc<OwnedSelectionCache>> {
        let existing = self
            .selection_cache
            .lock()
            .map_err(|error| anyhow::anyhow!("selection cache poisoned: {error}"))?
            .clone();
        if let Some(cache) = existing {
            anyhow::ensure!(
                cache.matches_pool(pool.as_ref()),
                "owned selection cache worker pool cannot change"
            );
            return Ok(cache);
        }
        let mut allocation = crate::index_memory::IndexAllocation::new(pool.clone())?;
        allocation.charge(
            std::mem::size_of::<OwnedSelectionCache>() + 2 * std::mem::size_of::<usize>(),
        )?;
        let candidate = Arc::new(OwnedSelectionCache {
            pool: pool.as_ref().map(Arc::downgrade),
            nodes: std::sync::Mutex::new(None),
            _allocation: allocation,
        });
        let cache = {
            let mut current = self
                .selection_cache
                .lock()
                .map_err(|error| anyhow::anyhow!("selection cache poisoned: {error}"))?;
            if let Some(cache) = current.as_ref() {
                anyhow::ensure!(
                    cache.matches_pool(pool.as_ref()),
                    "owned selection cache worker pool cannot change"
                );
                Arc::clone(cache)
            } else {
                *current = Some(Arc::clone(&candidate));
                candidate
            }
        };
        if let Some(pool) = pool {
            let reclaimer: Arc<dyn crate::cache_memory_pool::WorkerCacheReclaimer> = cache.clone();
            pool.register_cache_reclaimer(Arc::downgrade(&reclaimer));
        }
        Ok(cache)
    }

    pub(crate) async fn append_only_selection_at(
        &self,
        table: &str,
        snapshot_id: i64,
        pool: Option<Arc<crate::cache_memory_pool::SharedCacheMemoryPool>>,
    ) -> Result<Option<Arc<OwnedSnapshotSelection>>> {
        let cache = self.owned_selection_cache(pool.clone())?;
        let slot = cache.slot(table)?;
        let mut current = slot.value.lock().await;
        if let Some(selection) = current
            .as_ref()
            .filter(|selection| selection.snapshot_id == snapshot_id)
        {
            return Ok(selection.selection.clone());
        }
        drop(current.take());
        let selected = self
            .load_append_only_selection(table, snapshot_id, pool)
            .await?;
        *current = Some(CachedSelection {
            snapshot_id,
            selection: selected.clone(),
        });
        drop(current);
        Ok(selected)
    }

    #[cfg(test)]
    pub(crate) fn selection_build_count(&self) -> usize {
        self.selection_builds
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) async fn select_append_only_snapshot(
        &self,
        table: &str,
        pool: Option<Arc<crate::cache_memory_pool::SharedCacheMemoryPool>>,
    ) -> Result<Option<Arc<OwnedSnapshotSelection>>> {
        let Some(snapshot_id) = self.current_snapshot_id(table).await else {
            return Ok(None);
        };
        self.append_only_selection_at(table, snapshot_id, pool)
            .await
    }

    async fn load_append_only_selection(
        &self,
        table: &str,
        snapshot_id: i64,
        pool: Option<Arc<crate::cache_memory_pool::SharedCacheMemoryPool>>,
    ) -> Result<Option<Arc<OwnedSnapshotSelection>>> {
        #[cfg(test)]
        self.selection_builds
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let pinned = self.catalog.load_table(&self.table_ident(table)).await?;
        let selected = pinned
            .metadata()
            .snapshot_by_id(snapshot_id)
            .context("selected owned snapshot no longer exists")?;
        let properties = &selected.summary().additional_properties;
        if pinned
            .metadata()
            .properties()
            .contains_key(PROP_UPSERT_CONFIG)
            || properties.contains_key(PROP_VALIDITY_MANIFEST)
            || properties.contains_key(PROP_VALIDITY_PROTOCOL)
        {
            return Ok(None);
        }
        let count = pinned
            .metadata()
            .snapshots()
            .filter(|snapshot| {
                snapshot
                    .summary()
                    .additional_properties
                    .contains_key(PROP_SEGMENT_ID)
            })
            .count();
        let id_bytes = count
            .checked_mul(std::mem::size_of::<&str>())
            .context("snapshot ID index extent overflow")?;
        let _id_memory = pool
            .as_ref()
            .map(|pool| {
                pool.try_reserve(
                    crate::cache_memory_pool::WorkerMemoryKind::QueryScratch,
                    id_bytes,
                )
            })
            .transpose()?;
        let mut ids = Vec::with_capacity(count);
        for snapshot in pinned.metadata().snapshots() {
            if let Some(id) = snapshot
                .summary()
                .additional_properties
                .get(PROP_SEGMENT_ID)
            {
                ids.push(id.as_str());
            }
        }
        ids.sort_unstable();
        ids.dedup();
        let mut allocation = crate::index_memory::IndexAllocation::new(pool)?;
        allocation.charge(
            std::mem::size_of::<OwnedSnapshotSelection>() + 2 * std::mem::size_of::<usize>(),
        )?;
        let mut tasks = pinned
            .scan()
            .snapshot_id(snapshot_id)
            .build()?
            .plan_files()
            .await?;
        let mut files = Vec::new();
        while let Some(task) = tasks.next().await {
            let task = task?;
            if !task.deletes().is_empty() {
                return Ok(None);
            }
            let url = task.data_file_path();
            let basename = url.rsplit('/').next().unwrap_or(url);
            let (candidate, _) = basename
                .rsplit_once('-')
                .context("owned data file has no segment suffix")?;
            let id = ids
                .binary_search(&candidate)
                .map(|index| ids[index])
                .map_err(|_| {
                    anyhow::anyhow!("owned snapshot contains an unidentified data file")
                })?;
            append_selection_file(&mut files, &mut allocation, id, &task)?;
        }
        files.sort_unstable_by(|left, right| left.segment_id.cmp(&right.segment_id));
        if files
            .windows(2)
            .any(|pair| pair[0].segment_id == pair[1].segment_id)
        {
            return Ok(None);
        }
        Ok(Some(Arc::new(OwnedSnapshotSelection {
            snapshot_id,
            files,
            _allocation: allocation,
        })))
    }

    pub async fn committed_data_files(&self, table: &str) -> Result<Vec<CommittedDataFile>> {
        let Ok(tbl) = self.catalog.load_table(&self.table_ident(table)).await else {
            return Ok(Vec::new());
        };
        Self::committed_data_files_in(&tbl, table).await
    }

    async fn committed_data_files_in(tbl: &Table, table: &str) -> Result<Vec<CommittedDataFile>> {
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
        let arrow: ArrowSchema = tbl.metadata().current_schema().as_ref().try_into().ok()?;
        // Restore FlareDB's declared timestamp precision (Iceberg stores µs; the
        // original ms/second units are recorded in the ts_units property) so the
        // replica registers tables — and serves queries — in the declared schema.
        let declared = tbl.metadata().properties().get(PROP_TS_UNITS).map_or_else(
            || arrow.clone(),
            |units| crate::iceberg_schema::denormalize_arrow_schema(&arrow, units),
        );
        Some(Arc::new(declared))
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
    /// data straight from Iceberg. For UPSERT tables, each segment's validity
    /// bitmap is loaded from the shared index store (5c.2) into `bitmap_registry`
    /// so both the native-scan and aggregation paths exclude dead rows (the bitmap
    /// is positionally aligned to the single Iceberg copy, step 4.1c).
    ///
    /// # Errors
    /// Catalog init, table listing/creation, or shared-validity load failures.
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
            let pinned = self
                .catalog
                .load_table(&self.table_ident(&table))
                .await
                .with_context(|| format!("replica: pin Iceberg table '{table}'"))?;
            let upsert_config =
                register_pinned_replica_table(&mut catalog, registry, &namespace, &table, &pinned)
                    .await?;
            let committed = Self::committed_data_files_in(&pinned, &table).await?;
            let shared = registry.shared_index_store();
            let snapshot_entries = if let Some(manifest) = snapshot_validity_manifest(&pinned)? {
                let (config, _) = shared
                    .as_ref()
                    .context("snapshot-bound validity requires shared index storage")?;
                crate::shared_validity::resolve_snapshot_validity_with_allocator(
                    config,
                    manifest,
                    crate::bitmap_registry::allocator(bitmap_registry)?,
                )
                .await?
            } else {
                crate::shared_validity::SnapshotValidityReferences::default()
            };

            // Snapshot-selected masks are authoritative. Exact typed disk PK
            // reconstruction supplies only legacy files without selected masks.
            if let Some(config) = &upsert_config {
                let needs_legacy = committed.iter().any(|file| {
                    snapshot_entries
                        .get(&file.segment_id)
                        .is_none_or(|entry| entry.data_file.as_deref() != Some(file.url.as_str()))
                });
                let mut by_segment = if needs_legacy {
                    rebuild_snapshot_pk_validity(&pinned, &committed, &config.primary_key_columns)
                        .await?
                } else {
                    HashMap::new()
                };
                for df in &committed {
                    let (bitmap, charge) = if let Some(entry) = snapshot_entries
                        .get(&df.segment_id)
                        .filter(|entry| entry.data_file.as_deref() == Some(df.url.as_str()))
                    {
                        let (config, _) = shared
                            .as_ref()
                            .context("snapshot-bound validity requires shared index storage")?;
                        crate::shared_validity::fetch_snapshot_entry_with_extent(
                            config,
                            entry,
                            usize::try_from(df.record_count)
                                .context("replica row count exceeds usize")?,
                            crate::bitmap_registry::allocator(bitmap_registry)?,
                        )
                        .await?
                        .into_parts()
                    } else {
                        (by_segment.remove(&df.segment_id).unwrap_or_default(), None)
                    };
                    register_replica_bitmap(
                        bitmap_registry,
                        &table,
                        &df.segment_id,
                        bitmap,
                        charge,
                    )
                    .with_context(|| {
                        format!("replica: register validity for '{}'", df.segment_id)
                    })?;
                }
            }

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

fn register_replica_bitmap(
    registry: &crate::bitmap_registry::BitmapRegistry,
    table: &str,
    segment: &str,
    bitmap: roaring::RoaringBitmap,
    charge: crate::bitmap_journal::Grant,
) -> Result<()> {
    match charge {
        Some(charge) => crate::bitmap_registry::register_bitmap_with_charge(
            registry, table, segment, bitmap, charge, false,
        ),
        None => crate::bitmap_registry::register_durable_bitmap(registry, table, segment, bitmap),
    }
}

// Covers the startup mask map and its separately allocated segment-name keys.
fn startup_validity_index_bytes(files: &[CommittedDataFile]) -> Result<usize> {
    if files.is_empty() {
        return Ok(0);
    }
    let buckets = files
        .len()
        .checked_mul(8)
        .and_then(|n| n.checked_add(6))
        .map(|n| n / 7)
        .and_then(usize::checked_next_power_of_two)
        .context("startup validity index capacity overflow")?
        .max(4);
    let width = std::mem::size_of::<(String, roaring::RoaringBitmap)>() + 1;
    let table = buckets
        .checked_mul(width)
        .and_then(|n| n.checked_add(16))
        .context("startup validity index allocation overflow")?;
    files.iter().try_fold(table, |bytes, file| {
        bytes
            .checked_add(file.segment_id.len())
            .context("startup validity key allocation overflow")
    })
}

async fn register_pinned_replica_table(
    catalog: &mut crate::catalog::Catalog,
    registry: &crate::iceberg_startree::IcebergStarTreeRegistry,
    namespace: &str,
    table: &str,
    pinned: &Table,
) -> Result<Option<UpsertConfig>> {
    let arrow: ArrowSchema = pinned
        .metadata()
        .current_schema()
        .as_ref()
        .try_into()
        .with_context(|| format!("replica: decode pinned schema for '{table}'"))?;
    let schema = Arc::new(
        pinned
            .metadata()
            .properties()
            .get(PROP_TS_UNITS)
            .map_or_else(
                || arrow.clone(),
                |units| crate::iceberg_schema::denormalize_arrow_schema(&arrow, units),
            ),
    );
    catalog
        .create_table(table, schema)
        .with_context(|| format!("replica: create table '{table}'"))?;
    if let Some(cfg) = pinned
        .metadata()
        .properties()
        .get(PROP_STAR_TREE_CONFIG)
        .map(|encoded| serde_json::from_str::<StarTreeConfig>(encoded))
        .transpose()
        .context("invalid pinned star-tree configuration")?
    {
        catalog
            .set_star_tree_config(table, cfg.clone())
            .with_context(|| format!("replica: set star-tree config for '{table}'"))?;
        // Rebuild the registry's readiness from the shared index store so
        // the planner serves committed cold data from the owned star-tree.
        registry
            .discover_ready_artifact(OWNED_CATALOG_NAME, namespace, table, cfg)
            .await
            .with_context(|| format!("replica: discover star-tree for '{table}'"))?;
    }

    let upsert_config = pinned
        .metadata()
        .properties()
        .get(PROP_UPSERT_CONFIG)
        .map(|encoded| serde_json::from_str::<UpsertConfig>(encoded))
        .transpose()
        .context("invalid pinned upsert configuration")?;
    if let Some(config) = &upsert_config {
        catalog
            .set_upsert_config(table, config.clone())
            .with_context(|| format!("replica: set upsert config for '{table}'"))?;
    }
    Ok(upsert_config)
}

async fn rebuild_snapshot_pk_validity(
    pinned: &Table,
    committed: &[CommittedDataFile],
    pk_cols: &[String],
) -> Result<HashMap<String, roaring::RoaringBitmap>> {
    let mut ordered: Vec<&CommittedDataFile> = committed.iter().collect();
    // Offsets from separate Kafka partitions are incomparable. The pinned
    // Iceberg append sequence is the durable order of owned data generations.
    let mut sequences = HashMap::new();
    for snapshot in pinned.metadata().snapshots() {
        if let Some(segment) = snapshot
            .summary()
            .additional_properties
            .get(PROP_SEGMENT_ID)
        {
            sequences
                .entry(segment.as_str())
                .and_modify(|sequence: &mut i64| {
                    *sequence = (*sequence).max(snapshot.sequence_number());
                })
                .or_insert_with(|| snapshot.sequence_number());
        }
    }
    ordered.sort_by_key(|df| sequences.get(df.segment_id.as_str()).copied().unwrap_or(0));
    let comparison = pinned
        .metadata()
        .properties()
        .get(PROP_UPSERT_CONFIG)
        .map(|encoded| serde_json::from_str::<UpsertConfig>(encoded))
        .transpose()
        .context("invalid pinned Iceberg upsert configuration")?
        .map(|config| -> Result<Option<String>> {
            anyhow::ensure!(
                config.primary_key_columns == pk_cols,
                "pinned primary-key configuration differs from reconstruction request"
            );
            Ok(config.comparison_column)
        })
        .transpose()?
        .flatten();
    let columns = pk_cols.to_vec();
    let store_config = crate::upsert::store::StoreConfig::from_env()?;
    let manager = tokio::task::spawn_blocking(move || {
        crate::upsert::manager::PartitionUpsertManager::new_with_options(
            columns,
            comparison,
            store_config,
            None,
        )
    })
    .await
    .context("snapshot primary-key store initialization failed")??;
    let columns = manager.projected_columns();
    let manager = Arc::new(std::sync::Mutex::new(manager));
    for df in ordered {
        let stream = projected_batches_via_file_io(pinned, &df.url, &columns).await?;
        crate::upsert::manager::PartitionUpsertManager::index_stream(
            Arc::clone(&manager),
            df.segment_id.clone(),
            stream,
        )
        .await
        .with_context(|| format!("snapshot: stream PK rows for '{}'", df.segment_id))?;
    }
    let mut masks = HashMap::with_capacity(committed.len());
    for df in committed {
        let manager = Arc::clone(&manager);
        let segment_id = df.segment_id.clone();
        let bitmap = tokio::task::spawn_blocking(move || {
            manager
                .lock()
                .map_err(|error| anyhow::anyhow!("snapshot primary-key mask lock: {error}"))?
                .segment_valid_doc_ids(&segment_id)
        })
        .await
        .context("snapshot validity reconstruction task failed")??;
        masks.insert(df.segment_id.clone(), bitmap);
    }
    Ok(masks)
}

/// Select the manifest stamped into this exact pinned snapshot.
/// Owned table-property changes retain the current data snapshot. Unsupported
/// protocol versions fail loudly rather than reading independent pointers.
fn append_selection_file(
    files: &mut Vec<CommittedDataFile>,
    allocation: &mut crate::index_memory::IndexAllocation,
    id: &str,
    task: &iceberg::scan::FileScanTask,
) -> Result<()> {
    let url = task.data_file_path();
    let old_capacity = files.capacity();
    let new_capacity = if files.len() == old_capacity {
        old_capacity
            .checked_mul(2)
            .context("snapshot file capacity overflow")?
            .max(4)
    } else {
        old_capacity
    };
    let slots = if new_capacity == old_capacity {
        0
    } else {
        new_capacity
            .checked_mul(std::mem::size_of::<CommittedDataFile>())
            .context("snapshot file descriptor capacity overflow")?
    };
    allocation.charge(
        slots
            .checked_add(id.len())
            .and_then(|n| n.checked_add(url.len()))
            .context("snapshot file identity extent overflow")?,
    )?;
    if new_capacity != old_capacity {
        files.try_reserve_exact(new_capacity - files.len())?;
        allocation.resize(
            allocation
                .reserved_bytes()
                .saturating_sub(old_capacity * std::mem::size_of::<CommittedDataFile>()),
        )?;
    }
    files.push(CommittedDataFile {
        segment_id: id.to_owned(),
        url: url.to_owned(),
        record_count: task
            .record_count()
            .context("owned snapshot file has no exact row count")?,
        size_bytes: task.length(),
    });
    Ok(())
}

fn snapshot_validity_manifest(table: &Table) -> Result<Option<&str>> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(None);
    };
    let properties = &snapshot.summary().additional_properties;
    let Some(manifest) = properties.get(PROP_VALIDITY_MANIFEST) else {
        anyhow::ensure!(
            !properties.contains_key(PROP_VALIDITY_PROTOCOL),
            "snapshot validity protocol marker is missing its required manifest"
        );
        return Ok(None);
    };
    anyhow::ensure!(
        properties.get(PROP_VALIDITY_PROTOCOL).map(String::as_str) == Some("1"),
        "unsupported snapshot validity protocol"
    );
    Ok(Some(manifest.as_str()))
}

fn committed_ids_in(table: &Table) -> HashSet<String> {
    table
        .metadata()
        .snapshots()
        .filter_map(|snapshot| {
            snapshot
                .summary()
                .additional_properties
                .get(PROP_SEGMENT_ID)
                .cloned()
        })
        .collect()
}

/// Read a committed Iceberg data file's primary-key columns (in physical row
/// order) via the table's `FileIO`. Backend-agnostic: works for the live S3
/// object store AND a local-FS / in-memory test catalog (unlike the S3-only
/// `read_record_batches`). Row positions are preserved through the projection, so
/// the doc-ids derived from the rebuilt PK index align with the validity bitmap
/// applied on the full scan.
async fn projected_batches_via_file_io(
    table: &Table,
    url: &str,
    columns: &[String],
) -> Result<crate::object_storage::ProjectedBatchStream> {
    use parquet::arrow::{ParquetRecordBatchStreamBuilder, ProjectionMask};
    let reader = crate::parquet_object_reader::IcebergParquetReader::open(table, url).await?;
    let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
    let indices = columns
        .iter()
        .map(|column| builder.schema().index_of(column))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
    let stream = builder
        .with_projection(mask)
        .with_batch_size(1024)
        .build()?;
    Ok(Box::pin(stream.map(|batch| batch.map_err(Into::into))))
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
struct ChargedDataFiles {
    files: Vec<iceberg::spec::DataFile>,
    _memory: Arc<crate::ingestion::parquet_metadata_budget::SealParquetMemoryBudget>,
}

async fn write_batches_as_data_files(
    table: &Table,
    batches: &[RecordBatch],
    file_prefix: &str,
    props: WriterProperties,
) -> Result<ChargedDataFiles> {
    let memory = crate::ingestion::seal_resources::SealMemory::current();
    let writer_capacity = memory.writer_capacity();
    let _writer_reservation = writer_capacity
        .map(|bytes| memory.reserve(bytes))
        .transpose()?;
    let location_generator =
        DefaultLocationGenerator::new(table.metadata()).context("location generator")?;
    // The file name prefix is the (unique) segment id so a second seal of the
    // same table never collides on the data-file path. (`DefaultFileNameGenerator`
    // names files `<prefix>-<counter>.parquet`, and each commit resets the
    // counter — so a fixed prefix would re-emit the same path.)
    let file_name_generator =
        DefaultFileNameGenerator::new(file_prefix.to_owned(), None, DataFileFormat::Parquet);
    let footer_memory = Arc::new(
        crate::ingestion::parquet_metadata_budget::SealParquetMemoryBudget::new(memory.clone()),
    );
    let mut parquet_writer_builder =
        ParquetWriterBuilder::new(props, table.metadata().current_schema().clone())
            .with_memory_budget(footer_memory.clone());
    if let Some(capacity) = writer_capacity {
        parquet_writer_builder = parquet_writer_builder.with_memory_limit(capacity);
    }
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
        let mut offset = 0;
        while offset < batch.num_rows() {
            let mut rows = (batch.num_rows() - offset).min(1024);
            if let Some(capacity) = writer_capacity {
                let input_quota = capacity / 4;
                while rows > 1
                    && crate::ingestion::mutable_segment::materialized_batch_bytes_as(
                        &batch.slice(offset, rows),
                        &table_arrow,
                    )? > input_quota
                {
                    rows /= 2;
                }
                anyhow::ensure!(
                    crate::ingestion::mutable_segment::materialized_batch_bytes_as(
                        &batch.slice(offset, rows),
                        &table_arrow,
                    )? <= input_quota,
                    "Iceberg seal record at row {offset} cannot fit encoding input quota {input_quota}"
                );
            }
            let slice = batch.slice(offset, rows);
            let mut cast_reservation = memory.reserve(
                crate::ingestion::mutable_segment::materialized_batch_bytes_as(
                    &slice,
                    &table_arrow,
                )?,
            )?;
            let aligned = crate::iceberg_schema::cast_batch_to_schema(&slice, &table_arrow)
                .context("align batch to table schema")?;
            let aligned = memory.claim_batch(aligned, &mut cast_reservation)?;
            writer.write(aligned).await.context("write bounded batch")?;
            offset += rows;
        }
    }
    let files = writer.close().await.context("close data writer")?;
    Ok(ChargedDataFiles {
        files,
        _memory: footer_memory,
    })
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

    async fn selection_cache_fixture() -> (tempfile::TempDir, Arc<IcebergSink>, i64) {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use iceberg::CatalogBuilder;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        let directory = tempfile::tempdir().unwrap();
        let catalog = MemoryCatalogBuilder::default()
            .load(
                "selection",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    directory.path().to_string_lossy().into_owned(),
                )]),
            )
            .await
            .unwrap();
        let sink = Arc::new(IcebergSink::with_catalog(Arc::new(catalog), "ns"));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10]))],
        )
        .unwrap();
        let committed = sink
            .commit_segment(SegmentCommit {
                table: "events",
                arrow_schema: &schema,
                batches: &[batch],
                segment_id: "events-with-dashes",
                watermark: &OffsetWatermark::new("events", vec![(0, 1)]),
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .unwrap()
            .unwrap();
        (directory, sink, committed.snapshot_id)
    }

    #[tokio::test]
    async fn selection_cache_admission_identity_and_pinned_reclamation() {
        use crate::cache_memory_pool::{
            SharedCacheMemoryPool, WorkerCacheReclaimer, WorkerMemoryKind,
        };
        let (_directory, sink, id) = selection_cache_fixture().await;
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(4 * 1024 * 1024, 0, 0).unwrap());
        let selected = sink
            .append_only_selection_at("events", id, Some(Arc::clone(&pool)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(selected.files[0].segment_id, "events-with-dashes");
        assert!(selected.files[0].url.contains("events-with-dashes-"));
        assert_eq!(selected.files[0].record_count, 1);
        let cache = sink.owned_selection_cache(Some(Arc::clone(&pool))).unwrap();
        let baseline = pool.snapshot().total_bytes;
        let full = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let same = sink
            .append_only_selection_at("events", id, Some(Arc::clone(&pool)))
            .await
            .unwrap()
            .unwrap();
        assert!(
            Arc::ptr_eq(&selected, &same),
            "warm hit does not re-admit file identities"
        );
        assert_eq!(sink.selection_build_count(), 1);
        assert!(
            !cache.reclaim_one(),
            "a query pin retains all selection ownership"
        );
        assert!(
            sink.append_only_selection_at("events", id, None)
                .await
                .is_err()
        );
        let other = Arc::new(SharedCacheMemoryPool::with_policy(4 * 1024 * 1024, 0, 0).unwrap());
        assert!(
            sink.append_only_selection_at("events", id, Some(other))
                .await
                .is_err()
        );
        drop(full);
        let weak = Arc::downgrade(&selected);
        drop((selected, same));
        assert!(cache.reclaim_one());
        assert!(weak.upgrade().is_none());
        assert!(
            cache.nodes.lock().unwrap().is_none(),
            "unpinned empty slot metadata is reclaimed too"
        );
        assert!(pool.snapshot().total_bytes < baseline);
        drop((cache, sink));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[tokio::test]
    async fn selection_cache_cancellation_preserves_slot_identity_and_serializes_misses() {
        use crate::cache_memory_pool::WorkerCacheReclaimer;
        let (_directory, sink, id) = selection_cache_fixture().await;
        let cache = sink.owned_selection_cache(None).unwrap();
        let slot = cache.slot("events").unwrap();
        let held = slot.value.lock().await;
        let pending_sink = Arc::clone(&sink);
        let pending = tokio::spawn(async move {
            pending_sink
                .append_only_selection_at("events", id, None)
                .await
        });
        tokio::task::yield_now().await;
        assert!(!pending.is_finished());
        assert!(
            !cache.reclaim_one(),
            "a live slot holder cannot be unlinked during a canceled wait"
        );
        assert!(Arc::ptr_eq(&slot, &cache.slot("events").unwrap()));
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        drop(held);
        drop(slot);
        let (first, second) = tokio::join!(
            sink.append_only_selection_at("events", id, None),
            sink.append_only_selection_at("events", id, None)
        );
        let (first, second) = (first.unwrap().unwrap(), second.unwrap().unwrap());
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(
            sink.selection_build_count(),
            1,
            "concurrent miss plans one immutable file set"
        );
    }

    #[tokio::test]
    async fn selection_cache_retains_negative_snapshot_result() {
        let (_directory, sink, id) = selection_cache_fixture().await;
        sink.set_table_upsert_config(
            "events",
            &crate::upsert::UpsertConfig {
                mode: crate::upsert::UpsertMode::Full,
                primary_key_columns: vec!["value".to_owned()],
                comparison_column: None,
                max_entries: None,
            },
        )
        .await
        .unwrap();
        assert!(
            sink.append_only_selection_at("events", id, None)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            sink.append_only_selection_at("events", id, None)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            sink.selection_build_count(),
            1,
            "rejected same-ID selection does not reload metadata every query"
        );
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

    #[tokio::test]
    async fn unresolved_validity_commit_fences_other_seals_until_baseline_ack() {
        use iceberg::CatalogBuilder;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        let catalog = MemoryCatalogBuilder::default()
            .load(
                "fence",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    "memory:///fence".to_owned(),
                )]),
            )
            .await
            .unwrap();
        let sink = IcebergSink::with_catalog(Arc::new(catalog), "ns");
        sink.begin_validity_commit("events", "A").unwrap();
        sink.committed_ids
            .lock()
            .unwrap()
            .insert("events".to_owned(), HashSet::new());
        assert!(sink.preflight_validity_seal("events", "B").is_err());
        assert!(sink.acknowledge_validity_seal("events", "B").is_err());
        sink.preflight_validity_seal("events", "A").unwrap();
        assert!(!sink.committed_ids.lock().unwrap().contains_key("events"));
        sink.acknowledge_validity_seal("events", "A").unwrap();
        sink.preflight_validity_seal("events", "B").unwrap();
        sink.preflight_validity_seal("other", "B").unwrap();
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
