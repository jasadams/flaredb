//! Publishing a sealed segment: the step after `seal_segment` has committed the
//! rows to Iceberg and before the partition rotates to a fresh successor.
//!
//! The ingestion task and the concurrent ingest/query contract test both run
//! [`SealedPublication::publish`], so the order the readers see is one piece of
//! code. It makes the segment's catalog membership and its validity generation
//! visible, moves the key index from the mutable segment to the sealed one, and
//! then publishes one [`crate::table_snapshot::TableSnapshot`] in which the new
//! segment is present and the rows it took from the mutable buffer are gone.
//! The captured mutable segment is never mutated: older snapshots keep its
//! `Arc` and its rows.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use roaring::RoaringBitmap;

use super::flush::key_batch;
use super::live_table::LiveTable;
use super::mutable_segment::MutableSegment;
use crate::bitmap_registry::BitmapRegistry;
use crate::catalog::{Catalog, SegmentMetadata};
use crate::iceberg_sink::{DELETE_CHUNK_ROWS, IcebergSink, PositionDeletes};
use crate::upsert::key_store::{CommittedRow, StoredLocation};
use crate::upsert::manager::{PartitionUpsertManager, hash_primary_key};

/// Build the all-valid initial validity bitmap for a new segment before publication,
/// while the caller holds the upsert manager. A segment already in the catalog (a
/// replay) keeps the live registry bitmap, so this returns `None` for it.
fn prepare_initial_validity(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    native_uuid: &str,
    segment_id: &str,
    flushed_row_count: usize,
) -> Result<Option<roaring::RoaringBitmap>> {
    let catalog = catalog.read().map_err(|error| {
        anyhow::anyhow!("catalog lock poisoned before bitmap preparation: {error}")
    })?;
    let table = catalog
        .get_table(table_name)
        .context("ingestion table closed before bitmap preparation")?;
    anyhow::ensure!(
        table.table_uuid() == native_uuid,
        "ingestion table generation closed before bitmap preparation"
    );
    if table
        .segments()
        .iter()
        .any(|segment| segment.id == segment_id)
    {
        return Ok(None);
    }
    drop(catalog);
    let mut bitmap = roaring::RoaringBitmap::new();
    let flushed_u32 = u32::try_from(flushed_row_count)
        .context("segment row count exceeds u32::MAX for validity bitmap")?;
    bitmap.insert_range(0..flushed_u32);
    Ok(Some(bitmap))
}

/// Keys looked up per hold of the key index lock, so admissions go on while a
/// seal or a load collects what it replaces.
pub(crate) const LOOKUP_CHUNK: usize = 1_000;

/// Add to `positions` (by segment) the committed row that `selector` takes from
/// each key's index entry.
///
/// The selector decides which rows the caller's commit deletes, and the two
/// callers differ: a seal takes only the row remembered by an unsaved entry
/// ([`remembered_row`]), because a saved entry may name a newer row than the one
/// it is committing; a load takes the committed row of any entry
/// ([`StoredLocation::committed_row`]), because it replaces them all. Mixing
/// them up deletes live rows.
///
/// # Errors
/// A poisoned lock, or a failed key index read.
pub(crate) fn collect_committed_rows(
    manager: &Mutex<PartitionUpsertManager>,
    hashes: &[u64],
    selector: fn(StoredLocation) -> Option<CommittedRow>,
    positions: &mut HashMap<String, RoaringBitmap>,
) -> Result<()> {
    for chunk in hashes.chunks(LOOKUP_CHUNK) {
        let manager = manager
            .lock()
            .map_err(|error| anyhow::anyhow!("upsert manager poisoned before a commit: {error}"))?;
        for &hash in chunk {
            if let Some(row) = manager.lookup_stored(hash)?.and_then(selector) {
                positions
                    .entry(row.segment_id)
                    .or_default()
                    .insert(row.doc_id);
            }
        }
    }
    Ok(())
}

/// The committed row an unsaved entry remembers replacing: a seal's selector.
fn remembered_row(location: StoredLocation) -> Option<CommittedRow> {
    match location {
        StoredLocation::Mutable { replaced, .. } => replaced,
        StoredLocation::Immutable { .. } => None,
    }
}

/// The committed rows that the rows of a seal or a load replace, as its commit
/// deletes them.
#[derive(Debug, Default)]
pub struct ReplacedRows {
    /// One entry per data file that loses rows.
    pub deletes: Vec<PositionDeletes>,
    /// The pool's charge for the positions and for writing their files, held
    /// until the commit is done with them.
    _memory: Option<MemoryReservation>,
}

impl ReplacedRows {
    /// Name the data file of every segment that loses the rows at `positions`,
    /// and charge the pool.
    ///
    /// # Errors
    /// The table is closed, or a segment of `positions` is not in it.
    pub(crate) fn locate(
        catalog: &RwLock<Catalog>,
        table_name: &str,
        positions: HashMap<String, RoaringBitmap>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Self> {
        if positions.is_empty() {
            return Ok(Self::default());
        }
        let deletes = {
            let catalog = catalog.read().map_err(|error| {
                anyhow::anyhow!("catalog lock poisoned before a commit: {error}")
            })?;
            let table = catalog
                .get_table(table_name)
                .context("table closed before a commit")?;
            let files: HashMap<&str, &str> = table
                .segments()
                .iter()
                .map(|segment| (segment.id.as_str(), segment.parquet_location.as_str()))
                .collect();
            let deletes = positions
                .into_iter()
                .map(|(segment_id, positions)| {
                    let data_file = files.get(segment_id.as_str()).with_context(|| {
                        format!(
                            "segment '{segment_id}' holds replaced rows but is not in the table"
                        )
                    })?;
                    Ok(PositionDeletes {
                        data_file: (*data_file).to_owned(),
                        positions,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            drop(catalog);
            deletes
        };
        let memory = MemoryConsumer::new("upsert-deletes").register(pool);
        memory.grow(delete_memory(&deletes));
        Ok(Self {
            deletes,
            _memory: Some(memory),
        })
    }
}

/// What publishing one sealed segment works on.
pub struct SealedPublication<'a> {
    pub provider: &'a LiveTable,
    pub catalog: &'a Arc<RwLock<Catalog>>,
    pub bitmaps: &'a BitmapRegistry,
    /// The key index; `None` for an append-only table.
    pub manager: Option<&'a Mutex<PartitionUpsertManager>>,
    /// The mutable segment the sealed rows came from.
    pub segment: &'a Arc<MutableSegment>,
    pub table_name: &'a str,
    /// The table's generation, so a publication cannot land in a dropped and
    /// re-created table.
    pub table_uuid: &'a str,
}

impl std::fmt::Debug for SealedPublication<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedPublication")
            .field("table_name", &self.table_name)
            .field("upsert", &self.manager.is_some())
            .finish_non_exhaustive()
    }
}

impl SealedPublication<'_> {
    /// The committed rows that `captured`, the rows about to be sealed,
    /// replace: what each captured key's index entry remembers. Call it before
    /// the seal's commit, off the async runtime; the result stays right however
    /// often the seal is retried, because a newer row of a key carries the same
    /// remembered row forward. Empty for an append-only table, and for a segment
    /// whose rows never replaced a committed one.
    ///
    /// # Errors
    /// A key cannot be hashed or read, or a remembered segment is not in the
    /// table.
    pub fn replaced_rows(
        &self,
        captured: &[RecordBatch],
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<ReplacedRows> {
        let Some(manager) = self.manager else {
            return Ok(ReplacedRows::default());
        };
        let columns = {
            let manager = manager.lock().map_err(|error| {
                anyhow::anyhow!("upsert manager poisoned before a seal: {error}")
            })?;
            if !manager.remembers_replaced(self.segment) {
                return Ok(ReplacedRows::default());
            }
            manager.primary_key_columns().to_vec()
        };
        let mut positions: HashMap<String, RoaringBitmap> = HashMap::new();
        let mut hashes = Vec::with_capacity(LOOKUP_CHUNK);
        for batch in captured {
            let batch = key_batch(batch, self.segment.schema(), &columns)?;
            for start in (0..batch.num_rows()).step_by(LOOKUP_CHUNK) {
                hashes.clear();
                for row in start..batch.num_rows().min(start + LOOKUP_CHUNK) {
                    hashes.push(hash_primary_key(&columns, &batch, row)?);
                }
                collect_committed_rows(manager, &hashes, remembered_row, &mut positions)?;
            }
        }
        ReplacedRows::locate(self.catalog, self.table_name, positions, pool)
    }

    /// Take the keys of the rows that stopped being valid since the capture out
    /// of the staged set. Returns their positions in the sealed file.
    ///
    /// The cost is the rows invalidated during the seal, not the segment's size.
    fn drop_rows_lost_since_capture(
        &self,
        mgr: &PartitionUpsertManager,
        staged: &mut crate::upsert::manager::StagedSegment,
        flushed_row_count: usize,
    ) -> Result<Option<roaring::RoaringBitmap>> {
        let Some((lost, captured_rows)) = self.segment.validity_change_since_capture()? else {
            return Ok(None);
        };
        anyhow::ensure!(
            usize::try_from(captured_rows).is_ok_and(|rows| rows == flushed_row_count),
            "the committed segment has {flushed_row_count} rows but the capture of the mutable \
             segment had {captured_rows}: the committed file is from an earlier capture"
        );
        if lost.is_empty() {
            return Ok(None);
        }
        let mut hashes = Vec::new();
        for doc_id in &lost {
            let batch = self
                .segment
                .read_row_ignoring_validity(doc_id)?
                .context("a row invalidated since the capture is missing from the segment")?;
            hashes.push(mgr.hash_primary_key(&batch, 0)?);
        }
        let positions = staged.exclude_keys(&hashes);
        anyhow::ensure!(
            positions.len() == lost.len(),
            "{} rows of the mutable segment were invalidated since its capture but only {} of \
             their keys are in the committed file",
            lost.len(),
            positions.len()
        );
        Ok(Some(positions))
    }

    /// Read the sealed segment's key columns back from the committed Iceberg
    /// generation, for an upsert table (`None` for an append-only one). Storage
    /// I/O: call it before [`Self::publish`]; no publication lock is held.
    ///
    /// # Errors
    /// The table's upsert configuration or its committed segment is missing, or
    /// the data cannot be read.
    pub async fn read_sealed_keys(
        &self,
        sink: &IcebergSink,
        meta: &SegmentMetadata,
    ) -> Result<Option<Vec<RecordBatch>>> {
        if self.manager.is_none() {
            return Ok(None);
        }
        let columns = self
            .catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
            .get_table(self.table_name)
            .and_then(|table| table.upsert_config())
            .context("upsert configuration disappeared during seal")?
            .primary_key_columns
            .clone();
        let view = sink
            .capture_committed_snapshot(self.table_name)
            .await?
            .context("committed table missing during PK publication")?;
        let file = view
            .data_files
            .iter()
            .find(|file| file.id == meta.id)
            .context("sealed segment missing from committed generation")?;
        Ok(Some(view.read_pk_batches(file, &columns).await?))
    }

    /// Switch the live partition to an empty successor when every row of the
    /// segment was replaced, so there is nothing to seal. No key's entry names
    /// one of its rows: what invalidated a row moved its key's entry. Readers of
    /// an older snapshot keep the segment.
    ///
    /// # Errors
    /// A poisoned lock, or a closed table.
    pub(crate) fn retire_replaced(&self) -> Result<Arc<MutableSegment>> {
        let successor =
            self.provider
                .publish_sealed(self.catalog, self.table_name, self.segment)?;
        if let Some(manager) = self.manager {
            manager
                .lock()
                .map_err(|error| {
                    anyhow::anyhow!("upsert manager poisoned retiring a segment: {error}")
                })?
                .forget_mutable(self.segment);
        }
        Ok(successor)
    }

    /// Make the sealed segment visible to the catalog, the key index and the
    /// readers' snapshot, and switch the live partition to an empty successor.
    /// `key_batches` is [`Self::read_sealed_keys`]' result.
    ///
    /// # Returns
    /// The empty successor segment the ingestion task continues with.
    ///
    /// # Errors
    /// A poisoned lock, a closed table generation, a conflicting replay, a
    /// failed key-index staging, or a failed catalog/validity publication.
    pub fn publish(
        &self,
        meta: SegmentMetadata,
        key_batches: Option<&[RecordBatch]>,
    ) -> Result<Arc<MutableSegment>> {
        let writer = self.provider.publication_writer()?;
        // Created at seal time with its resume offset and created_at; its
        // managed baseline is charged on the first append, never here.
        let successor = self.segment.next_empty_successor()?;
        let new_segment_id = meta.id.clone();
        let flushed_row_count = meta.row_count;
        // Admission sees flush membership, validity and hot removal as one
        // manager-serialized publication.
        let mut publication_manager = self
            .manager
            .map(|manager| {
                manager.lock().map_err(|error| {
                    anyhow::anyhow!("upsert manager poisoned during flush publication: {error}")
                })
            })
            .transpose()?;

        // Everything that can fail before catalog membership happens here: the
        // successor, the initial bitmap and the key-index staging. Membership is
        // the last fallible catalog step; the rotation note after the staging
        // block describes what happens if the provider's snapshot rebuild fails
        // afterwards.
        let mut initial_bitmap = if publication_manager.is_some() {
            prepare_initial_validity(
                self.catalog,
                self.table_name,
                self.table_uuid,
                &new_segment_id,
                flushed_row_count,
            )?
        } else {
            None
        };
        // Stage the key-index entries without changing the live index. Every
        // fallible index step happens here, before catalog membership.
        let mut born_invalid: Option<roaring::RoaringBitmap> = None;
        let staged_index = if let Some(ref mgr) = publication_manager {
            // Manager precedes catalog, matching admission.
            let mut staged = mgr
                .stage_segment_index(
                    &new_segment_id,
                    key_batches.context("prepared PK storage input missing")?,
                    None,
                )
                .context("failed to prepare sealed PK index")?;
            // Rows another partition's newer row of the same key invalidated while
            // the seal was committing are in the file but are born invalid, and
            // their keys stay with the newer row.
            born_invalid =
                self.drop_rows_lost_since_capture(mgr, &mut staged, flushed_row_count)?;
            if let (Some(born_invalid), Some(initial)) =
                (born_invalid.as_ref(), initial_bitmap.as_mut())
            {
                *initial -= born_invalid;
            }
            Some(staged)
        } else {
            None
        };
        #[cfg(test)]
        test_failure::inject(1)?;

        // Membership is the last fallible catalog step. If it fails, the
        // catalog, the key index and the rotation are exactly as they were, so
        // a later writer cannot publish this segment sealed while its rows are
        // still hot. The rotation that follows moves the live list to the
        // successor before the provider rebuilds its snapshot from the
        // catalog. That rebuild can still fail (a table dropped between
        // membership and the read, or a poisoned lock): the seal reports the
        // error and the partition stops, and because rotation already
        // happened, a later publication rebuilds this table as the sealed
        // segment plus the empty successor - never as sealed plus hot rows.
        // A segment already in the catalog (a replayed publication) keeps its live
        // bitmap, so the rows born invalid are cleared in it as an invalidation.
        let replayed_invalid: Vec<(String, roaring::RoaringBitmap)> =
            match (initial_bitmap.is_none(), born_invalid) {
                (true, Some(born_invalid)) if !born_invalid.is_empty() => {
                    vec![(new_segment_id, born_invalid)]
                }
                _ => Vec::new(),
            };
        crate::bitmap_registry::publish_segment(
            self.catalog,
            self.bitmaps,
            self.table_name,
            self.table_uuid,
            meta,
            initial_bitmap,
            replayed_invalid,
        )?;

        // Membership and validity are visible together. Apply the staged key
        // index and forget the sealed mutable segment. A
        // key-index write that fails here reports the seal as failed and the
        // partition stops, as for a failed snapshot rebuild below.
        if let (Some(ref mut mgr), Some(staged)) = (publication_manager.as_mut(), staged_index) {
            mgr.apply_staged_segment_index(&staged)?;
            // Every row the source held was admitted through the index and is in
            // the sealed file, so the staged entries replaced all of the source's.
            mgr.forget_mutable(self.segment);
        }
        drop(publication_manager);

        // One snapshot: the committed segment is present and the old mutable
        // segment is no longer in the live list; readers of the previous
        // snapshot still own its rows.
        self.provider.publish_sealed_locked(
            self.catalog,
            self.table_name,
            self.segment,
            successor.clone(),
        )?;
        drop(writer);

        Ok(successor)
    }
}

/// What the positions take, and what writing their files takes: each file's
/// position column until it is encoded, and one chunk of rows (the file's path
/// repeated) for every file written at once.
fn delete_memory(deletes: &[PositionDeletes]) -> usize {
    let held: usize = deletes
        .iter()
        .map(|delete| {
            delete.data_file.len()
                + delete.positions.serialized_size()
                + usize::try_from(delete.positions.len())
                    .unwrap_or(usize::MAX)
                    .saturating_mul(size_of::<i64>())
        })
        .sum();
    let mut chunks: Vec<usize> = deletes
        .iter()
        .map(|delete| {
            usize::try_from(delete.positions.len())
                .unwrap_or(usize::MAX)
                .min(DELETE_CHUNK_ROWS)
                * (delete.data_file.len() + size_of::<i64>())
        })
        .collect();
    chunks.sort_unstable_by(|a, b| b.cmp(a));
    let written_at_once: usize = chunks
        .iter()
        .take(crate::query_exec::max_concurrent_segment_scans())
        .sum();
    held.saturating_add(written_at_once)
}

#[cfg(test)]
pub(crate) mod test_failure {
    use std::cell::Cell;

    thread_local! {
        static STAGE: Cell<u8> = const { Cell::new(0) };
    }

    /// Make the next publication fail at `stage` (1 = after the key index is
    /// staged, before catalog membership).
    pub(crate) fn arm(stage: u8) {
        STAGE.with(|state| state.set(stage));
    }

    pub(crate) fn inject(stage: u8) -> anyhow::Result<()> {
        STAGE.with(|state| {
            if state.get() == stage {
                state.set(0);
                anyhow::bail!("injected publication failure at stage {stage}");
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_failed_publication_leaves_membership_index_and_rotation_in_step() -> Result<()> {
        use crate::ingestion::live_table::LiveTable;

        let root = tempfile::tempdir()?;
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));
        let mut catalog = Catalog::new(root.path());
        catalog.create_table_with_settings(
            "events",
            schema.as_ref(),
            crate::table_settings::TableSettings {
                upsert: Some(crate::upsert::UpsertConfig {
                    mode: crate::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["id".to_owned()],
                    comparison_column: None,
                }),
                ..Default::default()
            },
        )?;
        let catalog = Arc::new(std::sync::RwLock::new(catalog));
        let bitmaps = crate::bitmap_registry::new_bitmap_registry();
        let source = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                1,
            ]))],
        )?;
        source.append(batch.clone(), 1)?;
        let provider = LiveTable::new(
            Arc::clone(&schema),
            Vec::new(),
            Arc::new(std::sync::RwLock::new(vec![Arc::clone(&source)])),
        )?
        .with_bitmap_registry(Arc::clone(&bitmaps));
        provider.refresh_from_catalog(&catalog, "events")?;
        let table_uuid = catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .table_uuid()
            .to_owned();
        let manager = std::sync::Mutex::new(
            crate::upsert::manager::PartitionUpsertManager::new_in_temporary_store(vec![
                "id".to_owned(),
            ])?,
        );
        // The live row was admitted through the key index before the seal.
        {
            let hash = manager.lock().unwrap().hash_primary_key(&batch, 0)?;
            manager.lock().unwrap().add_record(
                hash,
                crate::upsert::manager::SegmentRef::Mutable(Arc::clone(&source)),
                0,
            )?;
        }
        let (_warehouse, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let meta = crate::test_utils::seal_plain(
            &sink,
            root.path(),
            "events",
            Arc::clone(&schema),
            vec![batch],
            0,
            1,
        )
        .await;
        let sealed_id = meta.id.clone();
        let publication = SealedPublication {
            provider: &provider,
            catalog: &catalog,
            bitmaps: &bitmaps,
            manager: Some(&manager),
            segment: &source,
            table_name: "events",
            table_uuid: &table_uuid,
        };
        let keys = publication
            .read_sealed_keys(&sink, &meta)
            .await?
            .context("sealed keys")?;

        test_failure::arm(1);
        let error = publication
            .publish(meta.clone(), Some(&keys))
            .expect_err("the injected publication failure must fail the seal");
        assert!(
            error.to_string().contains("injected publication failure"),
            "{error:#}"
        );
        // Membership is untouched, so a different writer publishing now still
        // sees only the hot row - no sealed+hot double count.
        assert!(
            catalog
                .read()
                .unwrap()
                .get_table("events")
                .unwrap()
                .segments()
                .is_empty()
        );
        {
            let _writer = provider.publication_writer()?;
            provider.publish_from_catalog_locked(&catalog, "events")?;
        }
        let snapshot = provider.snapshot()?;
        assert!(snapshot.sealed_metadata().is_empty());
        assert_eq!(
            snapshot
                .materialize_mutable(None)?
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
        // The key index was staged, not applied: it still points at the live
        // row, so admitting the same key finds and invalidates that row.
        {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                    1,
                ]))],
            )?;
            let admission = crate::upsert::manager::Admission::new(
                &provider,
                &source,
                Some(&manager),
                &bitmaps,
                "events",
            );
            admission.append(&batch, 2)?;
        }
        let snapshot = provider.snapshot()?;
        assert!(snapshot.sealed_metadata().is_empty());
        assert_eq!(
            snapshot
                .materialize_mutable(None)?
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            1,
            "the key admitted after the failure must supersede the hot row"
        );

        // The retry publishes the segment and rotates the hot tier exactly once.
        let successor = publication.publish(meta, Some(&keys))?;
        assert_eq!(successor.num_rows(), 0);
        let snapshot = provider.snapshot()?;
        assert_eq!(snapshot.sealed_metadata().len(), 1);
        assert_eq!(snapshot.sealed_metadata()[0].id, sealed_id);
        assert!(snapshot.materialize_mutable(None)?.is_empty());
        Ok(())
    }

    #[test]
    fn initial_validity_replay_preserves_live_registry_invalidations() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut catalog = Catalog::new(root.path());
        catalog.create_table(
            "events",
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
        )?;
        let uuid = catalog.get_table("events").unwrap().table_uuid().to_owned();
        let catalog = Arc::new(std::sync::RwLock::new(catalog));
        let initial = prepare_initial_validity(&catalog, "events", &uuid, "segment", 10)?
            .expect("fresh segment prepares validity");
        let metadata = crate::catalog::SegmentMetadata {
            sorted: None,
            id: "segment".into(),
            row_count: 10,
            size_bytes: 1,
            parquet_location: root
                .path()
                .join("segment.parquet")
                .to_string_lossy()
                .into_owned(),
            indexes: Default::default(),
        };
        let registry = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::publish_segment(
            &catalog,
            &registry,
            "events",
            &uuid,
            metadata.clone(),
            Some(initial),
            std::iter::empty(),
        )?;
        let live = crate::bitmap_registry::get_bitmap(&registry, "events", "segment").unwrap();
        let mut invalidations = std::collections::HashMap::new();
        invalidations.insert("segment".to_owned(), roaring::RoaringBitmap::from_iter([0]));
        crate::bitmap_registry::invalidate_rows(&registry, "events", &invalidations)?;
        assert!(prepare_initial_validity(&catalog, "events", &uuid, "segment", 10)?.is_none());
        crate::bitmap_registry::publish_segment(
            &catalog,
            &registry,
            "events",
            &uuid,
            metadata,
            None,
            std::iter::empty(),
        )?;
        assert_eq!(live.len(), 10, "the held generation is unchanged");
        assert_eq!(
            crate::bitmap_registry::get_bitmap(&registry, "events", "segment")
                .unwrap()
                .len(),
            9
        );
        assert!(
            prepare_initial_validity(&catalog, "events", "different-generation", "segment", 10)
                .is_err()
        );
        Ok(())
    }
}
