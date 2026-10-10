//! Upsert coordination over storage-owned authoritative primary-key locations.
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use anyhow::{Context, Result, ensure};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use futures::StreamExt;
use roaring::RoaringBitmap;

use super::identity::{ComparisonValue, PrimaryKey};
use super::store::{
    Arrival, PkMemoryBudget, PrepareOutcome, PrimaryKeyStore, RowAddress, SegmentHandle,
    SegmentIdentity, StoreConfig, StoredRecord,
};
use crate::ingestion::mutable_segment::MutableSegment;

#[derive(Debug, Clone)]
pub enum SegmentRef {
    Mutable(Arc<MutableSegment>),
    Immutable { segment_id: String },
}
#[derive(Debug, Clone)]
pub struct RecordLocation {
    pub segment_ref: SegmentRef,
    pub doc_id: u32,
}
#[derive(Debug, Clone, Copy)]
pub struct SourcePosition {
    pub partition: i32,
    pub offset: i64,
    pub row: u32,
}

#[derive(Debug)]
struct MutableOwner {
    handle: SegmentHandle,
    segment: Weak<MutableSegment>,
}
#[derive(Debug, Clone, Copy)]
struct SegmentRemap {
    source: SegmentHandle,
    target: SegmentHandle,
}

/// One manager shared by a table's Kafka partitions.
///
/// Only active mutable segment references remain resident. Historical key and
/// segment identity state belongs to the disk store.
#[derive(Debug)]
pub struct PartitionUpsertManager {
    primary_key_columns: Vec<String>,
    comparison_column: Option<String>,
    store: PrimaryKeyStore,
    mutable_owners: Vec<(usize, MutableOwner)>,
    remaps: Vec<SegmentRemap>,
    rebuilding: bool,
    #[cfg(test)]
    indexed_rows_visited: usize,
    _coordination_memory: Option<Box<dyn std::fmt::Debug + Send + Sync>>,
    // Declared after the database so standalone temporary files outlive it.
    temporary: Option<tempfile::TempDir>,
}
impl PartitionUpsertManager {
    /// Standalone/derived-index construction uses a disposable disk database.
    pub fn new(primary_key_columns: Vec<String>) -> Result<Self> {
        Self::new_with_options(primary_key_columns, None, StoreConfig::default(), None)
    }
    pub fn new_with_options(
        primary_key_columns: Vec<String>,
        comparison_column: Option<String>,
        config: StoreConfig,
        memory: Option<&Arc<dyn PkMemoryBudget>>,
    ) -> Result<Self> {
        let temporary =
            tempfile::tempdir().context("create temporary primary-key database directory")?;
        let mut manager = Self::open(
            primary_key_columns,
            comparison_column,
            &temporary.path().join("primary-keys.redb"),
            config,
            memory,
        )?;
        manager.temporary = Some(temporary);
        Ok(manager)
    }
    pub fn open(
        primary_key_columns: Vec<String>,
        comparison_column: Option<String>,
        path: &Path,
        config: StoreConfig,
        memory: Option<&Arc<dyn PkMemoryBudget>>,
    ) -> Result<Self> {
        ensure!(
            !primary_key_columns.is_empty(),
            "primary key requires at least one column"
        );
        ensure!(
            config.max_mutable_segments > 0,
            "primary-key mutable segment quota must be positive"
        );
        let coordination_bytes = config
            .max_mutable_segments
            .checked_mul(
                std::mem::size_of::<(usize, MutableOwner)>() + std::mem::size_of::<SegmentRemap>(),
            )
            .context("primary-key coordination quota overflow")?;
        let charge = memory
            .map(|budget| budget.reserve(coordination_bytes))
            .transpose()?;
        let store = PrimaryKeyStore::open(path, config, memory)?;
        let rebuilding = store.is_rebuilding()?;
        Ok(Self {
            primary_key_columns,
            comparison_column,
            store,
            mutable_owners: Vec::with_capacity(config.max_mutable_segments),
            remaps: Vec::with_capacity(config.max_mutable_segments),
            rebuilding,
            #[cfg(test)]
            indexed_rows_visited: 0,
            _coordination_memory: charge,
            temporary: None,
        })
    }
    /// Physical rows examined by projected immutable indexing. Metadata-only
    /// disk remapping does not visit rows; the diagnostic saturates on overflow.
    #[cfg(test)]
    pub(crate) const fn indexed_rows_visited(&self) -> usize {
        self.indexed_rows_visited
    }
    pub fn primary_key_columns(&self) -> &[String] {
        &self.primary_key_columns
    }
    pub fn matches_configuration(
        &self,
        columns: &[String],
        comparison: Option<&str>,
        config: StoreConfig,
    ) -> bool {
        self.primary_key_columns.as_slice() == columns
            && self.comparison_column.as_deref() == comparison
            && self.store.config() == config
    }
    pub fn projected_columns(&self) -> Vec<String> {
        let mut columns = self.primary_key_columns.clone();
        if let Some(comparison) = &self.comparison_column
            && !columns.contains(comparison)
        {
            columns.push(comparison.clone());
        }
        columns
    }
    pub fn key(&self, batch: &RecordBatch, row: usize) -> Result<PrimaryKey> {
        ensure!(
            PrimaryKey::allocation_bound(batch, &self.primary_key_columns, row)?
                <= self.store.config().max_key_bytes,
            "primary-key identity exceeds configured maximum bytes"
        );
        PrimaryKey::from_batch(batch, &self.primary_key_columns, row)
    }
    pub fn validate_batch(&self, batch: &RecordBatch) -> Result<()> {
        for row in 0..batch.num_rows() {
            self.key(batch, row)?;
            if let Some(column) = &self.comparison_column {
                ComparisonValue::from_batch(batch, column, row)?;
            }
        }
        Ok(())
    }
    /// Return an incoming key's captured predecessor without mutating either
    /// producer. Coordination must hold its table mutation gate while checking
    /// this dependency and admitting the append, and wait outside that gate.
    pub fn capture_dependency(&self, batch: &RecordBatch) -> Result<Option<Arc<MutableSegment>>> {
        ensure!(
            !self.rebuilding,
            "primary-key recovery rebuild is incomplete"
        );
        for row in 0..batch.num_rows() {
            let Some(record) = self.store.lookup(&self.key(batch, row)?)? else {
                continue;
            };
            let Some(remap) = self
                .remaps
                .iter()
                .find(|remap| remap.source == record.segment || remap.target == record.segment)
            else {
                continue;
            };
            let owner = self
                .mutable_owners
                .iter()
                .map(|(_, owner)| owner)
                .find(|owner| owner.handle == remap.source)
                .context("captured primary-key predecessor has no mutable owner")?;
            return Ok(Some(owner.segment.upgrade().context(
                "captured primary-key predecessor was retired before seal completion",
            )?));
        }
        Ok(None)
    }
    pub fn is_sealing(&self, source: &Arc<MutableSegment>) -> bool {
        self.mutable_owners.iter().any(|(pointer, owner)| {
            *pointer == Arc::as_ptr(source).addr()
                && self.remaps.iter().any(|remap| remap.source == owner.handle)
        })
    }
    /// Visit prospective cold invalidations without changing rows or intents.
    ///
    /// Coordination holds the table mutation gate, groups these exact doc IDs
    /// by bitmap and incoming owner, and reserves aggregate storage capacity
    /// before appending a candidate or preparing its pending intent. Repeated
    /// keys can visit the same doc more than once; the caller may deduplicate.
    pub fn visit_immutable_predecessors(
        &self,
        batch: &RecordBatch,
        mut visitor: impl FnMut(&RecordLocation) -> Result<()>,
    ) -> Result<()> {
        ensure!(
            !self.rebuilding,
            "primary-key recovery rebuild is incomplete"
        );
        ensure!(
            !self.has_unresolved_updates()?,
            "primary-key invalidation is incomplete"
        );
        self.validate_batch(batch)?;
        ensure!(
            self.capture_dependency(batch)?.is_none(),
            "incoming primary-key predecessor has an incomplete seal capture"
        );
        for row in 0..batch.num_rows() {
            let key = self.key(batch, row)?;
            let Some(before) = self.store.lookup(&key)? else {
                continue;
            };
            if let Some(column) = &self.comparison_column
                && let Some(previous) = before.comparison
                && ComparisonValue::from_batch(batch, column, row)?
                    .compare(previous)?
                    .is_lt()
            {
                continue;
            }
            let identity = self.store.segment_identity(before.segment)?;
            let ancestor = if identity.mutable {
                before.immutable_predecessor
            } else {
                Some(RowAddress {
                    segment: before.segment,
                    doc_id: before.doc_id,
                })
            };
            if let Some(ancestor) = ancestor {
                visitor(&self.immutable_location(ancestor)?)?;
            }
        }
        Ok(())
    }
    /// Release an entirely rejected/replayed producer window without advancing
    /// source coverage. It must own no latest rows and have no active capture.
    pub fn discard_unowned_window(&mut self, source: &Arc<MutableSegment>) -> Result<()> {
        ensure!(
            !self.is_sealing(source),
            "cannot discard an active seal capture"
        );
        let pointer = Arc::as_ptr(source).addr();
        if let Some(owner) = self
            .mutable_owners
            .iter()
            .find(|(found, _)| *found == pointer)
            .map(|(_, owner)| owner)
        {
            ensure!(
                self.store.segment_rows(owner.handle, None)?.is_empty(),
                "producer still owns latest primary-key rows"
            );
        }
        source.drop_flushed()?;
        self.mutable_owners.retain(|(found, _)| *found != pointer);
        Ok(())
    }
    /// Validate and register the producer before allocating any appended rows.
    /// An unfinished seal prevents this producer from mutating its captured rows.
    pub fn prepare_append(
        &mut self,
        segment: &Arc<MutableSegment>,
        partition: i32,
        batch: &RecordBatch,
    ) -> Result<()> {
        ensure!(
            !self.rebuilding,
            "primary-key recovery rebuild is incomplete"
        );
        self.validate_batch(batch)?;
        ensure!(
            self.capture_dependency(batch)?.is_none(),
            "incoming primary-key predecessor has an incomplete seal capture"
        );
        ensure!(
            !self.store.has_pending()?,
            "primary-key invalidation is incomplete"
        );
        ensure!(
            !self.store.has_rewrite()?,
            "primary-key segment rewrite is incomplete"
        );
        let handle = self.mutable_handle(segment, partition)?;
        if let Some(remap) = self.remaps.iter().find(|remap| remap.source == handle) {
            ensure!(
                segment.num_rows() == 0,
                "mutable segment seal finalization is incomplete"
            );
            let target = self.store.segment_identity(remap.target)?.name;
            self.complete_seal(segment, &target)?;
            self.mutable_handle(segment, partition)?;
        }
        Ok(())
    }
    pub fn lookup(&self, key: &PrimaryKey) -> Result<Option<RecordLocation>> {
        ensure!(
            !self.rebuilding,
            "primary-key recovery rebuild is incomplete"
        );
        let Some(record) = self.store.lookup(key)? else {
            return Ok(None);
        };
        let location = self.location(record)?;
        if let SegmentRef::Mutable(segment) = &location.segment_ref
            && !segment.is_row_valid(location.doc_id)?
            && let Some(before) = self.store.pending(key)?
        {
            return before.map(|before| self.location(before)).transpose();
        }
        Ok(Some(location))
    }
    fn location(&self, record: StoredRecord) -> Result<RecordLocation> {
        let identity = self.store.segment_identity(record.segment)?;
        let segment_ref = if identity.mutable {
            let owner = self.mutable_owners.iter().map(|(_, owner)| owner).find(|owner| owner.handle == record.segment).context("uncheckpointed mutable PK location has no live owner; recovery must rebuild first")?;
            SegmentRef::Mutable(
                owner
                    .segment
                    .upgrade()
                    .context("mutable primary-key segment was retired before remapping")?,
            )
        } else {
            SegmentRef::Immutable {
                segment_id: identity.name,
            }
        };
        Ok(RecordLocation {
            segment_ref,
            doc_id: record.doc_id,
        })
    }
    fn mutable_handle(
        &mut self,
        segment: &Arc<MutableSegment>,
        partition: i32,
    ) -> Result<SegmentHandle> {
        let pointer = Arc::as_ptr(segment).addr();
        if let Some(owner) = self
            .mutable_owners
            .iter()
            .find(|(found, _)| *found == pointer)
            .map(|(_, owner)| owner)
        {
            return Ok(owner.handle);
        }
        ensure!(
            self.mutable_owners.len() < self.mutable_owners.capacity(),
            "primary-key mutable segment quota exhausted"
        );
        let identity = SegmentIdentity {
            name: format!("mutable-p{partition}-{}", ulid::Ulid::new()),
            mutable: true,
            owner_partition: Some(partition),
        };
        let handle = self.store.segment_handle(&identity)?;
        ensure!(
            self.mutable_owners.len() < self.mutable_owners.capacity(),
            "primary-key mutable segment quota exhausted"
        );
        self.mutable_owners.push((
            pointer,
            MutableOwner {
                handle,
                segment: Arc::downgrade(segment),
            },
        ));
        Ok(handle)
    }
    fn immutable_location(&self, address: RowAddress) -> Result<RecordLocation> {
        let identity = self.store.segment_identity(address.segment)?;
        ensure!(
            !identity.mutable,
            "immutable predecessor points to mutable storage"
        );
        Ok(RecordLocation {
            segment_ref: SegmentRef::Immutable {
                segment_id: identity.name,
            },
            doc_id: address.doc_id,
        })
    }
    fn invalidate_predecessor(
        &self,
        before: StoredRecord,
        after: StoredRecord,
        invalidate: &mut impl FnMut(&RecordLocation) -> Result<()>,
    ) -> Result<()> {
        let previous = self.location(before)?;
        if matches!(previous.segment_ref, SegmentRef::Mutable(_))
            && let Some(ancestor) = after.immutable_predecessor
        {
            // The callback transfers just this doc's pending ownership even if
            // its live bit was already withdrawn by another mutable producer.
            invalidate(&self.immutable_location(ancestor)?)?;
        }
        // Ancestor journal growth may fail admission. Preserve the preceding
        // mutable row until that fallible step completes, then withdraw it.
        invalidate(&previous)?;
        Ok(())
    }
    /// A failure preserves the pending old-row invalidation. Retry completes
    /// that intent before another version of this key may be prepared.
    pub fn apply_row(
        &mut self,
        batch: &RecordBatch,
        row: usize,
        segment: &Arc<MutableSegment>,
        doc_id: u32,
        source: SourcePosition,
        mut invalidate: impl FnMut(&RecordLocation) -> Result<()>,
    ) -> Result<()> {
        ensure!(
            !self.rebuilding,
            "primary-key recovery rebuild is incomplete"
        );
        let key = self.key(batch, row)?;
        let handle = self.mutable_handle(segment, source.partition)?;
        if self
            .store
            .lookup(&key)?
            .is_none_or(|current| current.segment != handle || current.doc_id != doc_id)
        {
            segment.invalidate_row(doc_id)?;
        }
        if let Some(before) = self.store.pending(&key)? {
            if let Some(before) = before {
                let after = self
                    .store
                    .lookup(&key)?
                    .context("pending primary-key intent has no latest row")?;
                self.invalidate_predecessor(before, after, &mut invalidate)?;
            }
            if let Some(after) = self.store.lookup(&key)?
                && let SegmentRef::Mutable(segment) = self.location(after)?.segment_ref
            {
                segment.mark_row_valid(after.doc_id)?;
            }
            self.store.complete(&key)?;
        }
        let comparison = self
            .comparison_column
            .as_ref()
            .map(|column| ComparisonValue::from_batch(batch, column, row))
            .transpose()?;
        let candidate = StoredRecord {
            segment: handle,
            doc_id,
            comparison,
            immutable_predecessor: None,
            arrival: Arrival {
                partition: source.partition,
                offset: source.offset,
                row: source.row,
                sequence: 0,
            },
        };
        match self.store.prepare(&key, candidate)? {
            PrepareOutcome::Accepted { before, after } => {
                if let Some(before) = before {
                    self.invalidate_predecessor(before, after, &mut invalidate)?;
                }
                segment.mark_row_valid(doc_id)?;
                self.store.complete(&key)?;
            }
            PrepareOutcome::Stale => invalidate(&RecordLocation {
                segment_ref: SegmentRef::Mutable(Arc::clone(segment)),
                doc_id,
            })?,
            PrepareOutcome::Replay => {
                // Retry of the same physical row is a no-op. A duplicate append
                // from the same Kafka position must not replace its first row.
                if self.store.lookup(&key)?.is_some_and(|existing| {
                    existing.segment == candidate.segment && existing.doc_id == doc_id
                }) {
                    segment.mark_row_valid(doc_id)?;
                } else {
                    invalidate(&RecordLocation {
                        segment_ref: SegmentRef::Mutable(Arc::clone(segment)),
                        doc_id,
                    })?;
                }
            }
        }
        Ok(())
    }
    pub fn len(&self) -> Result<usize> {
        self.store.len()
    }
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
    pub fn cache_stats(&self) -> Result<super::store::CacheStats> {
        self.store.cache_stats()
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "metrics represent byte counts above 2^53 approximately"
    )]
    pub fn publish_metrics(&self, table: &str) -> Result<()> {
        let stats = self.cache_stats()?;
        metrics::gauge!("flaredb_pk_cache_bytes", "table" => table.to_owned())
            .set(stats.bytes as f64);
        metrics::gauge!("flaredb_pk_cache_limit_bytes", "table" => table.to_owned())
            .set(stats.limit as f64);
        metrics::gauge!("flaredb_pk_cache_entries", "table" => table.to_owned())
            .set(stats.entries as f64);
        metrics::gauge!("flaredb_pk_redb_page_payload_bytes", "table" => table.to_owned())
            .set(stats.page_payload_bytes as f64);
        metrics::gauge!("flaredb_pk_redb_page_payload_target_bytes", "table" => table.to_owned())
            .set(stats.page_payload_target as f64);
        metrics::gauge!("flaredb_pk_cache_hits", "table" => table.to_owned())
            .set(stats.hits as f64);
        metrics::gauge!("flaredb_pk_cache_misses", "table" => table.to_owned())
            .set(stats.misses as f64);
        metrics::gauge!("flaredb_pk_cache_evictions", "table" => table.to_owned())
            .set(stats.evictions as f64);
        Ok(())
    }
    /// Compatibility cap now trims only cached copies; cold keys remain exact.
    pub fn evict_if_over_cap(&mut self, max_entries: usize, table_name: &str) -> Result<usize> {
        let evicted = self.store.trim_cache_entries(max_entries)?;
        metrics::counter!("flaredb_pk_index_evictions_total", "table" => table_name.to_owned())
            .increment(u64::try_from(evicted)?);
        Ok(evicted)
    }
    pub fn commit_coverage(&self, partition: i32, offset: i64) -> Result<()> {
        ensure!(
            !self.rebuilding,
            "cannot checkpoint an incomplete recovery rebuild"
        );
        ensure!(
            !self.store.has_pending()?,
            "cannot checkpoint pending row invalidation"
        );
        ensure!(
            !self.store.has_rewrite()?,
            "cannot checkpoint incomplete primary-key rewrite"
        );
        self.store.commit_coverage(partition, offset)
    }
    pub fn flush(&self) -> Result<()> {
        self.store.flush()
    }
    /// A table-wide fence survives any failed predecessor callback. Capture
    /// preflight must reject publication until the same event completes.
    pub fn has_unresolved_updates(&self) -> Result<bool> {
        self.store.has_pending()
    }
    pub fn covered_offset(&self, partition: i32) -> Result<Option<i64>> {
        self.store.covered_offset(partition)
    }
    /// Mutable locations are never reused after restart. Kafka supplies the
    /// uncheckpointed rows after the immutable ground-truth rebuild completes.
    pub fn begin_rebuild(&mut self) -> Result<()> {
        self.rebuilding = true;
        self.store.set_rebuilding(true)?;
        self.store.clear_for_rebuild()?;
        self.mutable_owners.clear();
        self.remaps.clear();
        Ok(())
    }
    /// Acknowledge only after the complete selected physical set has been
    /// indexed and its regenerated validity handles have been installed.
    pub fn finish_rebuild(&mut self) -> Result<()> {
        ensure!(self.rebuilding, "primary-key rebuild was not started");
        self.store.set_rebuilding(false)?;
        self.rebuilding = false;
        Ok(())
    }
    fn immutable_handle(&self, segment_id: &str) -> Result<SegmentHandle> {
        self.store.segment_handle(&SegmentIdentity {
            name: segment_id.to_owned(),
            mutable: false,
            owner_partition: segment_partition(segment_id),
        })
    }
    /// Start remapping only the producer segment captured by this seal.
    /// Streaming committed rows subsequently update this segment's key subset.
    pub fn begin_seal(&mut self, source: &Arc<MutableSegment>, segment_id: &str) -> Result<()> {
        ensure!(
            !self.rebuilding,
            "primary-key recovery rebuild is incomplete"
        );
        ensure!(
            !self.store.has_pending()?,
            "primary-key invalidation is incomplete"
        );
        self.remap_segment(source, segment_id)?;
        let owner = self
            .mutable_owners
            .iter()
            .find(|(pointer, _)| *pointer == Arc::as_ptr(source).addr())
            .map(|(_, owner)| owner)
            .context("sealed mutable segment has no primary-key owner")?;
        self.store
            .begin_seal(owner.handle, self.immutable_handle(segment_id)?)
    }
    pub fn remap_segment(&mut self, source: &Arc<MutableSegment>, segment_id: &str) -> Result<()> {
        let owner = self
            .mutable_owners
            .iter()
            .find(|(pointer, _)| *pointer == Arc::as_ptr(source).addr())
            .map(|(_, owner)| owner)
            .context("sealed mutable segment has no primary-key owner")?;
        ensure!(
            !self.store.has_pending_for_segment(owner.handle)?,
            "cannot seal a segment with pending row invalidation"
        );
        let source = owner.handle;
        let target = self.immutable_handle(segment_id)?;
        if let Some(previous) = self.remaps.iter().find(|remap| remap.source == source) {
            ensure!(
                previous.target == target,
                "mutable segment already has a different seal target"
            );
        }
        if !self.remaps.iter().any(|remap| remap.source == source) {
            ensure!(
                self.remaps.len() < self.remaps.capacity(),
                "primary-key seal quota exhausted"
            );
            self.remaps.push(SegmentRemap { source, target });
        }
        Ok(())
    }
    pub fn finish_remap(&self, segment_id: &str) -> Result<()> {
        let target = self.immutable_handle(segment_id)?;
        if let Some(remap) = self.remaps.iter().find(|remap| remap.target == target) {
            ensure!(
                self.store.segment_rows(remap.source, None)?.is_empty(),
                "sealed primary-key rows were not fully remapped"
            );
        }
        Ok(())
    }
    /// Acknowledge only after captured rows have left the mutable snapshot.
    /// Until then remap state deliberately survives publication/cancellation errors.
    pub fn complete_seal(&mut self, source: &Arc<MutableSegment>, segment_id: &str) -> Result<()> {
        ensure!(
            source.num_rows() == 0,
            "captured mutable rows have not been retired"
        );
        let pointer = Arc::as_ptr(source).addr();
        let owner = self
            .mutable_owners
            .iter()
            .find(|(found, _)| *found == pointer)
            .map(|(_, owner)| owner)
            .context("sealed mutable segment has no primary-key owner")?;
        let remap = self
            .remaps
            .iter()
            .find(|remap| remap.source == owner.handle)
            .context("mutable segment has no pending seal")?;
        ensure!(
            remap.target == self.immutable_handle(segment_id)?,
            "seal acknowledgement has a different target"
        );
        self.finish_remap(segment_id)?;
        let source_handle = owner.handle;
        self.remaps.retain(|remap| remap.source != source_handle);
        self.mutable_owners.retain(|(found, _)| *found != pointer);
        Ok(())
    }
    /// Cancel a capture only when coordination has proved no data or catalog
    /// publication occurred. Once rows have been remapped, completion must be
    /// retried instead. The durable source ledger remains available for retry.
    pub fn abort_seal_before_publication(&mut self, source: &Arc<MutableSegment>) -> Result<()> {
        let owner = self
            .mutable_owners
            .iter()
            .find(|(pointer, _)| *pointer == Arc::as_ptr(source).addr())
            .map(|(_, owner)| owner)
            .context("captured mutable segment has no primary-key owner")?;
        let remap = self
            .remaps
            .iter()
            .find(|remap| remap.source == owner.handle)
            .context("mutable segment has no pending seal")?;
        ensure!(
            self.store.segment_rows(remap.target, None)?.is_empty(),
            "cannot abort a seal after primary-key rows have been remapped"
        );
        let handle = owner.handle;
        self.remaps.retain(|remap| remap.source != handle);
        Ok(())
    }
    pub fn ensure_segment_ready(&self, segment_id: &str) -> Result<()> {
        ensure!(
            !self.rebuilding,
            "primary-key recovery rebuild is incomplete"
        );
        self.store
            .ensure_durable_successors(self.immutable_handle(segment_id)?)?;
        ensure!(
            !self
                .store
                .has_pending_for_segment(self.immutable_handle(segment_id)?)?,
            "segment has pending upsert invalidation"
        );
        Ok(())
    }
    pub fn begin_segment_rewrite(&self, segment_id: &str) -> Result<()> {
        self.ensure_segment_ready(segment_id)?;
        self.store.begin_rewrite(self.immutable_handle(segment_id)?)
    }
    pub fn cancel_segment_rewrite(&self, segment_id: &str) -> Result<()> {
        self.store
            .cancel_rewrite(self.immutable_handle(segment_id)?)
    }
    pub fn rebuild_segment_index(&mut self, segment_id: &str, segment_dir: &Path) -> Result<()> {
        // Existing entries preserve comparison and arrival metadata while
        // rewritten rows receive their new physical doc IDs.
        self.rebuild_from_segments(&[(segment_id.to_owned(), segment_dir.to_path_buf())])?;
        self.finish_remap(segment_id)?;
        self.store
            .finish_rewrite(self.immutable_handle(segment_id)?)
    }
    pub fn rebuild_segment_index_from_batches(
        &mut self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<()> {
        self.index_segment_batches(segment_id, batches, bitmap)?;
        self.finish_remap(segment_id)
    }
    /// Projected Parquet rebuild emits one batch at a time into bounded store
    /// transactions, rather than collecting a segment or table in RAM.
    pub fn rebuild_from_segments(&mut self, segment_dirs: &[(String, PathBuf)]) -> Result<()> {
        for (segment_id, segment_dir) in segment_dirs {
            let path = segment_dir.join("data.parquet");
            // Validity sidecars can include an uncheckpointed producer update.
            // Rebuild from committed physical rows; regenerate masks afterward.
            let file = std::fs::File::open(&path)
                .with_context(|| format!("open primary-key rebuild source {}", path.display()))?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
            let columns = self
                .projected_columns()
                .iter()
                .map(|column| builder.schema().index_of(column).map_err(Into::into))
                .collect::<Result<Vec<_>>>()?;
            let projection = datafusion::parquet::arrow::ProjectionMask::roots(
                builder.parquet_schema(),
                columns,
            );
            let reader = builder
                .with_projection(projection)
                .with_batch_size(1024)
                .build()?;
            let mut next = 0;
            for batch in reader {
                next = self.index_segment_batches_at(segment_id, &[batch?], None, next)?;
            }
        }
        Ok(())
    }
    pub fn index_segment_batches(
        &mut self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<()> {
        self.index_segment_batches_at(segment_id, batches, bitmap, 0)?;
        Ok(())
    }
    /// Coordination drives a storage-provided batch stream. Disk-index work
    /// runs off the async worker, and each batch remains owned until it finishes.
    pub async fn index_stream(
        manager: Arc<std::sync::Mutex<Self>>,
        segment_id: String,
        mut batches: impl futures::Stream<Item = Result<RecordBatch>> + Unpin + Send,
    ) -> Result<()> {
        let mut next = 0;
        while let Some(batch) = batches.next().await {
            let batch = batch?;
            let manager = Arc::clone(&manager);
            let segment = segment_id.clone();
            next = tokio::task::spawn_blocking(move || {
                manager
                    .lock()
                    .map_err(|error| anyhow::anyhow!("primary-key stream index lock: {error}"))?
                    .index_segment_batches_at(&segment, &[batch], None, next)
            })
            .await
            .context("primary-key stream indexing task failed")??;
        }
        tokio::task::spawn_blocking(move || {
            manager
                .lock()
                .map_err(|error| anyhow::anyhow!("primary-key stream finish lock: {error}"))?
                .finish_remap(&segment_id)
        })
        .await
        .context("primary-key stream finalization task failed")?
    }
    /// Return the next physical doc ID so projected batches may be streamed.
    pub fn index_segment_batches_at(
        &mut self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
        first_row: u32,
    ) -> Result<u32> {
        let target = self.immutable_handle(segment_id)?;
        let mut next = first_row;
        let mut pending = Vec::with_capacity(self.store.rebuild_capacity());
        let mut pending_bytes = 0;
        for batch in batches {
            for row in 0..batch.num_rows() {
                #[cfg(test)]
                {
                    self.indexed_rows_visited = self.indexed_rows_visited.saturating_add(1);
                }
                let doc_id = next
                    .checked_add(u32::try_from(row)?)
                    .context("primary-key rebuild doc ID overflow")?;
                if bitmap.is_some_and(|bitmap| !bitmap.contains(doc_id)) {
                    continue;
                }
                let key = self.key(batch, row)?;
                let Some(record) =
                    self.rebuild_record((segment_id, target), &key, batch, row, doc_id)?
                else {
                    continue;
                };
                let needed =
                    key.as_bytes().len() + 2 * std::mem::size_of::<(PrimaryKey, StoredRecord)>();
                ensure!(
                    needed <= self.store.config().rebuild_batch_bytes,
                    "indivisible rebuild key exceeds byte budget"
                );
                if pending_bytes + needed > self.store.config().rebuild_batch_bytes {
                    self.store.put_rebuilt(&pending)?;
                    pending.clear();
                    pending_bytes = 0;
                }
                pending.push((key, record));
                pending_bytes += needed;
            }
            next = next
                .checked_add(u32::try_from(batch.num_rows())?)
                .context("primary-key rebuild row count overflow")?;
        }
        if !pending.is_empty() {
            self.store.put_rebuilt(&pending)?;
        }
        Ok(next)
    }
    fn rebuild_record(
        &self,
        target_segment: (&str, SegmentHandle),
        key: &PrimaryKey,
        batch: &RecordBatch,
        row: usize,
        doc_id: u32,
    ) -> Result<Option<StoredRecord>> {
        let (segment_id, target) = target_segment;
        let existing = self.store.lookup(key)?;
        if let Some(remap) = self.remaps.iter().find(|remap| remap.target == target)
            && existing.is_none_or(|old| old.segment != remap.source && old.segment != target)
        {
            return Ok(None);
        }
        let comparison = self
            .comparison_column
            .as_ref()
            .map(|column| ComparisonValue::from_batch(batch, column, row))
            .transpose()?;
        let previous_order = self.store.sealed_ordering(target, key)?;
        let arrival = existing
            .filter(|old| {
                old.segment == target
                    || self
                        .remaps
                        .iter()
                        .find(|remap| remap.source == old.segment)
                        .is_some_and(|r| r.target == target)
            })
            .or(previous_order)
            .map_or_else(
                || Arrival {
                    partition: segment_partition(segment_id).unwrap_or(-1),
                    offset: segment_offset(segment_id),
                    row: doc_id,
                    sequence: 0,
                },
                |old| old.arrival,
            );
        Ok(Some(StoredRecord {
            segment: target,
            doc_id,
            comparison,
            arrival,
            immutable_predecessor: None,
        }))
    }
    pub fn prepare_retirement(&self, segment_id: &str) -> Result<()> {
        self.ensure_segment_ready(segment_id)?;
        self.store
            .prepare_retirement(self.immutable_handle(segment_id)?)
    }
    pub fn reconcile_retirements(&self, active: impl Fn(&str) -> bool) -> Result<()> {
        let mut previous = None;
        while let Some(handle) = self.store.next_retirement(previous)? {
            let identity = self.store.segment_identity(handle)?;
            if active(&identity.name) {
                self.store.cancel_retirement(handle)?;
            } else {
                self.store.remove_segment(handle)?;
            }
            previous = Some(handle);
        }
        self.store.flush()
    }
    pub fn remove_segment(&mut self, segment_id: &str) -> Result<()> {
        self.store
            .remove_segment(self.immutable_handle(segment_id)?)
    }
    pub fn segment_valid_doc_ids(&self, segment_id: &str) -> Result<RoaringBitmap> {
        let handle = self.immutable_handle(segment_id)?;
        let mut bitmap = RoaringBitmap::new();
        let mut cursor = None;
        loop {
            let rows = self.store.segment_rows(handle, cursor.as_ref())?;
            if rows.is_empty() {
                break;
            }
            for (_, record) in &rows {
                bitmap.insert(record.doc_id);
            }
            cursor = rows.last().map(|(key, _)| key.clone());
        }
        Ok(bitmap)
    }
}

fn segment_partition(segment: &str) -> Option<i32> {
    segment
        .rsplit_once("__p")?
        .1
        .split_once("__o")?
        .0
        .parse()
        .ok()
}
fn segment_offset(segment: &str) -> i64 {
    segment
        .rsplit_once("__o")
        .and_then(|(_, offset)| offset.parse().ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::ScalarValue;

    fn batch(ids: &[i64], versions: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("version", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from(versions.to_vec())),
            ],
        )
        .expect("batch")
    }
    fn key(id: i64) -> PrimaryKey {
        PrimaryKey::from_scalars(&[ScalarValue::Int64(Some(id))]).expect("key")
    }
    #[tokio::test]
    async fn projected_stream_preserves_physical_positions_and_comparison_winners() {
        let manager = Arc::new(std::sync::Mutex::new(
            PartitionUpsertManager::new_with_options(
                vec!["id".into()],
                Some("version".into()),
                StoreConfig::default(),
                None,
            )
            .expect("manager"),
        ));
        PartitionUpsertManager::index_stream(
            Arc::clone(&manager),
            "t__p0__o1".into(),
            futures::stream::iter(vec![Ok(batch(&[1, 2], &[10, 20])), Ok(batch(&[1], &[5]))]),
        )
        .await
        .expect("stream rebuild");
        let manager = manager.lock().expect("manager lock");
        assert_eq!(
            manager
                .lookup(&key(1))
                .expect("lookup")
                .expect("row")
                .doc_id,
            0
        );
        assert_eq!(
            manager
                .lookup(&key(2))
                .expect("lookup")
                .expect("row")
                .doc_id,
            1
        );
        assert_eq!(
            manager.segment_valid_doc_ids("t__p0__o1").expect("mask"),
            RoaringBitmap::from_iter([0, 1]),
        );
    }
    #[tokio::test]
    async fn failed_stream_keeps_capture_fence_for_retry() {
        let rows = batch(&[1, 2], &[1, 2]);
        let source = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 0, 0));
        let mut manager = PartitionUpsertManager::new(vec!["id".into()]).expect("manager");
        append(&mut manager, &source, &rows, 1);
        manager.begin_seal(&source, "t__p0__o1").expect("capture");
        let manager = Arc::new(std::sync::Mutex::new(manager));
        let error = PartitionUpsertManager::index_stream(
            Arc::clone(&manager),
            "t__p0__o1".into(),
            futures::stream::iter(vec![
                Ok(rows.slice(0, 1)),
                Err(anyhow::anyhow!("read failure")),
            ]),
        )
        .await
        .expect_err("failed stream");
        assert!(error.to_string().contains("read failure"));
        {
            let manager = manager.lock().expect("manager lock");
            assert!(manager.is_sealing(&source));
            assert!(
                manager
                    .capture_dependency(&rows)
                    .expect("dependency")
                    .is_some()
            );
            assert!(manager.finish_remap("t__p0__o1").is_err());
        }
        PartitionUpsertManager::index_stream(
            Arc::clone(&manager),
            "t__p0__o1".into(),
            futures::stream::iter(vec![Ok(rows)]),
        )
        .await
        .expect("retry stream");
        let manager = manager.lock().expect("manager lock");
        assert!(manager.is_sealing(&source));
        assert_eq!(
            manager
                .lookup(&key(2))
                .expect("lookup")
                .expect("row")
                .doc_id,
            1
        );
    }
    fn append(
        manager: &mut PartitionUpsertManager,
        segment: &Arc<MutableSegment>,
        batch: &RecordBatch,
        offset: i64,
    ) {
        manager
            .prepare_append(segment, segment.partition(), batch)
            .expect("preappend validation");
        let first = segment.append(batch.clone(), offset).expect("append");
        for row in 0..batch.num_rows() {
            manager
                .apply_row(
                    batch,
                    row,
                    segment,
                    first + u32::try_from(row).expect("row"),
                    SourcePosition {
                        partition: segment.partition(),
                        offset,
                        row: u32::try_from(row).expect("row"),
                    },
                    |location| match &location.segment_ref {
                        SegmentRef::Mutable(segment) => segment.invalidate_row(location.doc_id),
                        SegmentRef::Immutable { .. } => Ok(()),
                    },
                )
                .expect("upsert");
        }
    }
    #[test]
    fn capture_dependency_blocks_only_keys_owned_by_the_captured_source() {
        let rows = batch(&[1], &[1]);
        let source = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 0, 0));
        let mut manager = PartitionUpsertManager::new(vec!["id".into()]).expect("manager");
        append(&mut manager, &source, &rows, 1);
        assert!(manager.capture_dependency(&rows).expect("check").is_none());
        manager
            .begin_seal(&source, "t__p0__o1")
            .expect("capture marker");
        assert!(manager.is_sealing(&source));
        let dependency = manager
            .capture_dependency(&rows)
            .expect("check")
            .expect("wait");
        assert!(Arc::ptr_eq(&dependency, &source));
        assert!(
            manager
                .capture_dependency(&batch(&[2], &[1]))
                .expect("unrelated")
                .is_none()
        );
        manager
            .abort_seal_before_publication(&source)
            .expect("cancel before publish");
        assert!(!manager.is_sealing(&source));
        assert!(
            manager
                .capture_dependency(&rows)
                .expect("retry check")
                .is_none()
        );
        manager
            .begin_seal(&source, "t__p0__o1")
            .expect("retry capture");
        manager
            .rebuild_segment_index_from_batches("t__p0__o1", &[rows], None)
            .expect("remap");
        assert!(
            manager
                .capture_dependency(&batch(&[1], &[2]))
                .expect("mapped target fence")
                .is_some()
        );
        assert!(manager.abort_seal_before_publication(&source).is_err());
    }
    #[test]
    fn mutable_replacement_chain_reissues_only_its_immutable_ancestor() {
        let rows = batch(&[1, 2], &[1, 1]);
        let mut manager = PartitionUpsertManager::new(vec!["id".into()]).expect("manager");
        manager
            .rebuild_segment_index_from_batches("cold__p0__o0", &[rows.clone()], None)
            .expect("cold rows");
        let first = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 0, 0));
        let other = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 1, 0));
        append(&mut manager, &first, &rows, 1);
        let update = batch(&[1], &[2]);
        for (segment, offset) in [(&other, 2), (&first, 3)] {
            manager
                .prepare_append(segment, segment.partition(), &update)
                .expect("admit");
            let doc = segment.append(update.clone(), offset).expect("append");
            let mut ancestors = Vec::new();
            manager
                .apply_row(
                    &update,
                    0,
                    segment,
                    doc,
                    SourcePosition {
                        partition: segment.partition(),
                        offset,
                        row: 0,
                    },
                    |previous| {
                        match &previous.segment_ref {
                            SegmentRef::Mutable(source) => {
                                source.invalidate_row(previous.doc_id)?
                            }
                            SegmentRef::Immutable { segment_id } => {
                                ancestors.push((segment_id.clone(), previous.doc_id))
                            }
                        }
                        Ok(())
                    },
                )
                .expect("replace");
            assert_eq!(ancestors, vec![("cold__p0__o0".into(), 0)]);
        }
        assert!(
            first
                .is_row_valid(1)
                .expect("unrelated first-owner key remains live")
        );
        assert!(
            !other
                .is_row_valid(0)
                .expect("intermediate version withdrawn")
        );
    }
    #[test]
    fn failed_ancestor_admission_keeps_mutable_predecessor_visible_until_retry() {
        let rows = batch(&[1], &[1]);
        let mut manager = PartitionUpsertManager::new(vec!["id".into()]).expect("manager");
        manager
            .rebuild_segment_index_from_batches("cold__p0__o0", &[rows.clone()], None)
            .expect("cold row");
        let first = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 0, 0));
        let other = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 1, 0));
        append(&mut manager, &first, &rows, 1);
        let update = batch(&[1], &[2]);
        manager
            .prepare_append(&other, 1, &update)
            .expect("admit row");
        let doc = other.append(update.clone(), 2).expect("append");
        let position = SourcePosition {
            partition: 1,
            offset: 2,
            row: 0,
        };
        let mut mutable_withdrawals = 0;
        let result = manager.apply_row(&update, 0, &other, doc, position, |old| {
            match &old.segment_ref {
                SegmentRef::Immutable { .. } => {
                    anyhow::bail!("injected ancestor admission failure")
                }
                SegmentRef::Mutable(segment) => {
                    mutable_withdrawals += 1;
                    segment.invalidate_row(old.doc_id)
                }
            }
        });
        assert!(result.is_err());
        assert_eq!(mutable_withdrawals, 0);
        assert!(first.is_row_valid(0).expect("old visible"));
        assert!(!other.is_row_valid(doc).expect("new hidden"));
        assert!(
            matches!(manager.lookup(&key(1)).expect("pending lookup").expect("old version").segment_ref, SegmentRef::Mutable(found) if Arc::ptr_eq(&found, &first))
        );
        manager
            .apply_row(&update, 0, &other, doc, position, |old| {
                match &old.segment_ref {
                    SegmentRef::Mutable(segment) => segment.invalidate_row(old.doc_id),
                    SegmentRef::Immutable { .. } => Ok(()),
                }
            })
            .expect("retry transfer and activation");
        assert!(!first.is_row_valid(0).expect("old withdrawn"));
        assert!(other.is_row_valid(doc).expect("new visible"));
    }
    #[test]
    fn invalidation_preflight_visits_exact_cold_ancestors_without_preparing_intents() {
        let cold = batch(&[1, 2], &[1, 1]);
        let mut manager = PartitionUpsertManager::new_with_options(
            vec!["id".into()],
            Some("version".into()),
            StoreConfig::default(),
            None,
        )
        .expect("manager");
        manager
            .rebuild_segment_index_from_batches("cold__p0__o0", &[cold.clone()], None)
            .expect("cold index");
        let source = Arc::new(MutableSegment::new_with_upsert(cold.schema(), 0, 0));
        append(&mut manager, &source, &batch(&[1], &[2]), 1);
        let incoming = batch(&[1, 2, 1, 3, 2], &[3, 3, 3, 3, 0]);
        let mut docs = Vec::new();
        manager
            .visit_immutable_predecessors(&incoming, |location| {
                let SegmentRef::Immutable { segment_id } = &location.segment_ref else {
                    anyhow::bail!("preflight must expose only cold addresses");
                };
                docs.push((segment_id.clone(), location.doc_id));
                Ok(())
            })
            .expect("allocation-only preflight");
        assert_eq!(
            docs,
            vec![
                ("cold__p0__o0".into(), 0),
                ("cold__p0__o0".into(), 1),
                ("cold__p0__o0".into(), 0)
            ]
        );
        assert!(
            !manager
                .has_unresolved_updates()
                .expect("no pending mutation")
        );
        assert!(
            source
                .is_row_valid(0)
                .expect("mutable predecessor untouched")
        );
        assert_eq!(source.num_rows(), 1);
        let error = manager
            .visit_immutable_predecessors(&incoming, |_| {
                anyhow::bail!("injected preflight capacity denial")
            })
            .expect_err("preappend denial");
        assert!(error.to_string().contains("capacity denial"));
        assert!(
            !manager
                .has_unresolved_updates()
                .expect("denial prepares no intent")
        );
        assert!(
            source
                .is_row_valid(0)
                .expect("denial leaves predecessor visible")
        );
        assert_eq!(manager.len().expect("unchanged keys"), 2);
    }
    #[test]
    fn transferred_ancestor_then_failed_mutable_callback_fences_both_owner_seals() {
        let rows = batch(&[1], &[1]);
        let mut manager = PartitionUpsertManager::new(vec!["id".into()]).expect("manager");
        manager
            .rebuild_segment_index_from_batches("cold__p0__o0", &[rows.clone()], None)
            .expect("cold row");
        let first = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 0, 0));
        let other = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 1, 0));
        append(&mut manager, &first, &rows, 1);
        let update = batch(&[1], &[2]);
        manager
            .prepare_append(&other, 1, &update)
            .expect("preappend");
        let doc = other.append(update.clone(), 2).expect("append");
        let position = SourcePosition {
            partition: 1,
            offset: 2,
            row: 0,
        };
        let mut ancestor_owner = 0;
        let error = manager
            .apply_row(&update, 0, &other, doc, position, |old| {
                match &old.segment_ref {
                    SegmentRef::Immutable { .. } => {
                        ancestor_owner = 1;
                        Ok(())
                    }
                    SegmentRef::Mutable(_) => anyhow::bail!("injected mutable withdrawal failure"),
                }
            })
            .expect_err("later callback failure");
        assert!(error.to_string().contains("mutable withdrawal failure"));
        assert_eq!(ancestor_owner, 1, "cold ownership already transferred");
        assert!(first.is_row_valid(0).expect("old remains visible"));
        assert!(!other.is_row_valid(doc).expect("candidate remains hidden"));
        assert!(manager.has_unresolved_updates().expect("pending intent"));
        assert!(manager.begin_seal(&first, "t__p0__o1").is_err());
        assert!(manager.begin_seal(&other, "t__p1__o2").is_err());
        assert!(!manager.is_sealing(&first));
        assert!(!manager.is_sealing(&other));
        assert!(
            manager
                .prepare_append(&first, 0, &batch(&[2], &[3]))
                .is_err()
        );
        assert!(manager.commit_coverage(0, 1).is_err());
        manager
            .apply_row(&update, 0, &other, doc, position, |old| {
                match &old.segment_ref {
                    SegmentRef::Immutable { .. } => {
                        ancestor_owner = 1;
                        Ok(())
                    }
                    SegmentRef::Mutable(segment) => segment.invalidate_row(old.doc_id),
                }
            })
            .expect("same-event retry");
        assert!(!manager.has_unresolved_updates().expect("resolved intent"));
        assert!(!first.is_row_valid(0).expect("old withdrawn"));
        assert!(other.is_row_valid(doc).expect("candidate activated"));
        manager
            .begin_seal(&other, "t__p1__o2")
            .expect("publication now admitted");
    }
    #[test]
    fn failed_rebuild_fence_survives_reopen_and_retry_uses_same_manager() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("pk.redb");
        let mut manager = PartitionUpsertManager::open(
            vec!["id".into()],
            None,
            &path,
            StoreConfig::default(),
            None,
        )
        .expect("manager");
        manager.begin_rebuild().expect("durable failure fence");
        drop(manager);
        let mut manager = PartitionUpsertManager::open(
            vec!["id".into()],
            None,
            &path,
            StoreConfig::default(),
            None,
        )
        .expect("reopen");
        let rows = batch(&[1], &[1]);
        let source = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 0, 0));
        assert!(manager.prepare_append(&source, 0, &rows).is_err());
        assert!(manager.ensure_segment_ready("cold__p0__o0").is_err());
        assert!(manager.commit_coverage(0, 1).is_err());
        manager.begin_rebuild().expect("retry reset");
        manager
            .rebuild_segment_index_from_batches("cold__p0__o0", &[rows.clone()], None)
            .expect("complete physical rebuild");
        manager
            .finish_rebuild()
            .expect("validity handles installed by caller");
        manager
            .prepare_append(&source, 0, &rows)
            .expect("admission reopened");
        assert!(manager.matches_configuration(&["id".into()], None, StoreConfig::default()));
        assert!(!manager.matches_configuration(&["version".into()], None, StoreConfig::default()));
    }
    #[test]
    fn failed_invalidation_preserves_old_visibility_and_retry_activates_once() {
        let initial = batch(&[1], &[1]);
        let segment = Arc::new(MutableSegment::new_with_upsert(initial.schema(), 0, 0));
        let mut manager = PartitionUpsertManager::new(vec!["id".into()]).expect("manager");
        append(&mut manager, &segment, &initial, 1);
        let update = batch(&[1], &[2]);
        manager
            .prepare_append(&segment, 0, &update)
            .expect("preappend");
        let doc_id = segment.append(update.clone(), 2).expect("append");
        let source = SourcePosition {
            partition: 0,
            offset: 2,
            row: 0,
        };
        assert!(
            manager
                .apply_row(&update, 0, &segment, doc_id, source, |_| anyhow::bail!(
                    "injected validity failure"
                ))
                .is_err()
        );
        assert!(segment.is_row_valid(0).expect("old visible"));
        assert!(!segment.is_row_valid(doc_id).expect("staged row hidden"));
        assert_eq!(
            manager
                .lookup(&key(1))
                .expect("visible lookup")
                .expect("old row")
                .doc_id,
            0
        );
        manager
            .apply_row(
                &update,
                0,
                &segment,
                doc_id,
                source,
                |location| match &location.segment_ref {
                    SegmentRef::Mutable(segment) => segment.invalidate_row(location.doc_id),
                    SegmentRef::Immutable { .. } => Ok(()),
                },
            )
            .expect("retry completes intent");
        assert!(!segment.is_row_valid(0).expect("old withdrawn"));
        assert!(segment.is_row_valid(doc_id).expect("new active"));
        assert_eq!(
            manager
                .lookup(&key(1))
                .expect("latest")
                .expect("new row")
                .doc_id,
            doc_id
        );
        append(&mut manager, &segment, &update, 2);
        assert!(!segment.is_row_valid(2).expect("Kafka replay append hidden"));
    }
    #[test]
    fn exact_partition_remap_preserves_other_producer_and_sorted_doc_ids() {
        let rows = batch(&[2, 1], &[1, 1]);
        let first = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 0, 0));
        let other_rows = batch(&[3], &[1]);
        let other = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 1, 0));
        let mut manager = PartitionUpsertManager::new(vec!["id".into()]).expect("manager");
        append(&mut manager, &first, &rows, 10);
        append(&mut manager, &other, &other_rows, 100);
        manager
            .begin_seal(&first, "t__p0__o10")
            .expect("prewrite durable ledger");
        assert!(manager.prepare_append(&first, 0, &rows).is_err());
        let sorted = batch(&[1, 2], &[1, 1]);
        manager
            .rebuild_segment_index_from_batches("t__p0__o10", &[sorted], None)
            .expect("post-sort remap");
        assert_eq!(
            manager
                .lookup(&key(1))
                .expect("lookup")
                .expect("row")
                .doc_id,
            0
        );
        assert_eq!(
            manager
                .lookup(&key(2))
                .expect("lookup")
                .expect("row")
                .doc_id,
            1
        );
        assert!(
            matches!(manager.lookup(&key(3)).expect("lookup").expect("row").segment_ref, SegmentRef::Mutable(ref found) if Arc::ptr_eq(found, &other))
        );
        assert!(
            manager.complete_seal(&first, "t__p0__o10").is_err(),
            "publication acknowledgement cannot retire captured rows early"
        );
        first.drop_flushed().expect("published capture retirement");
        manager
            .complete_seal(&first, "t__p0__o10")
            .expect("acknowledge publication");
        append(&mut manager, &first, &batch(&[4], &[1]), 11);
        assert_eq!(
            manager
                .lookup(&key(4))
                .expect("lookup")
                .expect("new window")
                .doc_id,
            0
        );
    }
    #[test]
    fn comparison_order_and_equal_value_arrival_ties_are_applied() {
        let directory = tempfile::tempdir().expect("directory");
        let mut manager = PartitionUpsertManager::open(
            vec!["id".into()],
            Some("version".into()),
            &directory.path().join("pk.redb"),
            StoreConfig::default(),
            None,
        )
        .expect("manager");
        let rows = batch(&[1], &[10]);
        let segment = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 0, 0));
        append(&mut manager, &segment, &rows, 1);
        append(&mut manager, &segment, &batch(&[1], &[9]), 2);
        assert_eq!(
            manager
                .lookup(&key(1))
                .expect("lookup")
                .expect("row")
                .doc_id,
            0
        );
        assert!(!segment.is_row_valid(1).expect("stale hidden"));
        append(&mut manager, &segment, &rows, 3);
        assert_eq!(
            manager
                .lookup(&key(1))
                .expect("lookup")
                .expect("tie winner")
                .doc_id,
            2
        );
        assert!(!segment.is_row_valid(0).expect("tie predecessor withdrawn"));
    }
    #[test]
    fn worker_denial_happens_before_creating_database_and_grants_release() {
        use crate::cache_memory_pool::SharedCacheMemoryPool;
        use datafusion::execution::memory_pool::MemoryPool;
        let directory = tempfile::tempdir().expect("directory");
        let pool = Arc::new(SharedCacheMemoryPool::new(1));
        let budget: Arc<dyn PkMemoryBudget> = Arc::new(
            super::super::store::SharedPkMemoryBudget::new(Arc::clone(&pool)),
        );
        let path = directory.path().join("denied").join("pk.redb");
        assert!(
            PartitionUpsertManager::open(
                vec!["id".into()],
                None,
                &path,
                StoreConfig::default(),
                Some(&budget)
            )
            .is_err()
        );
        assert!(!path.exists());
        assert_eq!(pool.reserved(), 0);
        let pool = Arc::new(SharedCacheMemoryPool::new(64 * 1024 * 1024));
        let budget: Arc<dyn PkMemoryBudget> = Arc::new(
            super::super::store::SharedPkMemoryBudget::new(Arc::clone(&pool)),
        );
        let manager = PartitionUpsertManager::open(
            vec!["id".into()],
            None,
            &path,
            StoreConfig::default(),
            Some(&budget),
        )
        .expect("admitted manager");
        assert!(pool.reserved() > StoreConfig::default().page_cache_bytes);
        drop(manager);
        assert_eq!(pool.reserved(), 0);
    }
    #[test]
    fn active_producer_quota_rejects_before_append() {
        let directory = tempfile::tempdir().expect("directory");
        let config = StoreConfig {
            max_mutable_segments: 1,
            ..StoreConfig::default()
        };
        let mut manager = PartitionUpsertManager::open(
            vec!["id".into()],
            None,
            &directory.path().join("pk.redb"),
            config,
            None,
        )
        .expect("manager");
        let rows = batch(&[1], &[1]);
        let first = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 0, 0));
        let second = Arc::new(MutableSegment::new_with_upsert(rows.schema(), 1, 0));
        manager
            .prepare_append(&first, 0, &rows)
            .expect("first producer");
        assert!(manager.prepare_append(&second, 1, &rows).is_err());
        assert_eq!(second.num_rows(), 0);
        assert_eq!(manager.len().expect("cardinality"), 0);
    }
}
