//! Publishing a sealed segment: the step after `seal_segment` has committed the
//! rows to Iceberg and before the flushed mutable rows are dropped.
//!
//! The ingestion task and the concurrent ingest/query contract test both run
//! [`SealedPublication::publish`], so the order the readers see is one piece of
//! code. It makes the segment's catalog membership and its validity generation
//! visible, moves the key index from the mutable segment to the sealed one, and
//! then publishes one [`crate::table_snapshot::TableSnapshot`] in which the new
//! segment is present and the rows it took from the mutable buffer are gone.

use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;

use super::mutable_segment::MutableSegment;
use super::mutable_table_provider::MutableTableProvider;
use crate::bitmap_registry::BitmapRegistry;
use crate::catalog::{Catalog, SegmentMetadata};
use crate::iceberg_sink::IcebergSink;
use crate::upsert::manager::PartitionUpsertManager;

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

/// What publishing one sealed segment works on.
pub struct SealedPublication<'a> {
    pub provider: &'a MutableTableProvider,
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
    /// Read the sealed segment's key columns back from the committed Iceberg
    /// generation, for an upsert table (`None` for an append-only one). Storage
    /// I/O: call it before [`Self::publish`], with no fence held.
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
            .find(|file| file.segment_id == meta.id)
            .context("sealed segment missing from committed generation")?;
        Ok(Some(view.read_pk_batches(file, &columns).await?))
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
    /// failed key-index rebuild, or a refused successor baseline.
    pub fn publish(
        &self,
        meta: SegmentMetadata,
        key_batches: Option<&[RecordBatch]>,
    ) -> Result<Arc<MutableSegment>> {
        let writer = self.provider.publication_writer()?;
        // Build the successor before anything durable changes: if its managed
        // baseline is refused, the seal fails with the rows still live and the
        // catalog untouched.
        let successor = self.segment.empty_successor(
            self.segment
                .latest_offset()
                .checked_add(1)
                .context("segment start offset overflow")?,
        )?;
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

        // Prepare initial validity before exposing catalog membership.
        // Readers must acquire one coherent membership/live-mask
        // generation; bitmap publication uses the catalog -> registry order.
        let initial_bitmap = if publication_manager.is_some() {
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
        crate::bitmap_registry::publish_segment(
            self.catalog,
            self.bitmaps,
            self.table_name,
            self.table_uuid,
            meta,
            initial_bitmap,
            std::iter::empty(),
        )?;

        // Initial membership and live validity are now visible together. Keep
        // the manager guard through PK remapping and mutable-row removal.
        if let Some(ref mut mgr) = publication_manager {
            // Manager precedes catalog, matching admission.
            let pk_max_entries = {
                let cat = self
                    .catalog
                    .read()
                    .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
                let uc = cat
                    .get_table(self.table_name)
                    .and_then(|t| t.upsert_config());
                let resolved = uc.and_then(|uc| uc.max_entries);
                drop(cat);
                resolved
            };

            mgr.remap_source_to_immutable(self.segment, &new_segment_id);

            mgr.rebuild_segment_index_from_batches(
                &new_segment_id,
                key_batches.context("prepared PK storage input missing")?,
                None,
            )
            .context("failed to publish sealed PK index")?;

            // Evict PK index entries for the oldest segments if the index
            // exceeds the configured cap.
            mgr.enforce_max_entries(pk_max_entries, self.table_name);
        }

        // Keep the manager through publication.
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

#[cfg(test)]
mod tests {
    use super::*;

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
