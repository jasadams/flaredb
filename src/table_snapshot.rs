//! One immutable, cheaply cloned view of a table.
//!
//! A query takes one [`TableSnapshot`] at planning and builds its whole plan
//! from it: the sealed segments, the hot mutable segments with the row count
//! visible in each, and the validity generation for both. Writers build the
//! next snapshot and swap it in one step, so a reader never combines a sealed
//! segment with a bitmap from a different publication.
//!
//! The snapshot holds no lock while a reader uses it. The provider's snapshot
//! lock is held only long enough to clone or replace the `Arc`; a separate
//! materialization gate keeps a seal from dropping flushed mutable rows while a
//! reader that took the previous snapshot is still copying them out.

use std::sync::{Arc, Condvar, Mutex, RwLock};

use datafusion::arrow::record_batch::RecordBatch;
use roaring::RoaringBitmap;

use crate::bitmap_registry::TableValidity;
use crate::catalog::SegmentMetadata;
use crate::ingestion::mutable_segment::MutableSegment;
use crate::parquet_segment::ParquetSegment;
use crate::segment_query::AggregationRequest;

/// One mutable segment as a snapshot saw it.
///
/// `visible_rows` is the row count at capture; appends after the capture are
/// invisible to this view even though they land in the same live segment. The
/// bitmap is the copy-on-write validity generation captured with the rows.
#[derive(Clone)]
pub struct MutableSegmentView {
    segment: Arc<MutableSegment>,
    visible_rows: usize,
    validity: Option<Arc<RoaringBitmap>>,
}

impl MutableSegmentView {
    #[must_use]
    pub const fn new(
        segment: Arc<MutableSegment>,
        visible_rows: usize,
        validity: Option<Arc<RoaringBitmap>>,
    ) -> Self {
        Self {
            segment,
            visible_rows,
            validity,
        }
    }

    #[must_use]
    pub const fn segment(&self) -> &Arc<MutableSegment> {
        &self.segment
    }

    #[must_use]
    pub const fn visible_rows(&self) -> usize {
        self.visible_rows
    }

    #[must_use]
    pub const fn validity(&self) -> Option<&Arc<RoaringBitmap>> {
        self.validity.as_ref()
    }

    /// Materialize this view's rows in the table schema, projected.
    ///
    /// # Errors
    /// A poisoned segment lock or an Arrow build failure.
    pub fn materialize(&self, projection: Option<&[usize]>) -> anyhow::Result<Vec<RecordBatch>> {
        self.segment
            .snapshot_projected_at(projection, self.visible_rows, self.validity.as_ref())
    }

    /// Materialize this view in the aggregation shape the segment query needs.
    ///
    /// # Errors
    /// A poisoned segment lock or an Arrow build failure.
    pub fn materialize_aggregation(
        &self,
        request: &AggregationRequest,
    ) -> anyhow::Result<(
        Vec<RecordBatch>,
        std::collections::HashMap<String, datafusion::arrow::array::ArrayRef>,
    )> {
        self.segment
            .aggregation_snapshot_at(request, self.visible_rows, self.validity.as_ref())
    }
}

impl std::fmt::Debug for MutableSegmentView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MutableSegmentView")
            .field("partition", &self.segment.partition())
            .field("visible_rows", &self.visible_rows)
            .field("upsert", &self.segment.is_upsert())
            .finish_non_exhaustive()
    }
}

/// An immutable view of one table at one publication point.
///
/// Cheap to clone: every list is shared through an `Arc` and the validity
/// bitmaps are the copy-on-write `Arc`s from [`crate::bitmap_registry`].
#[derive(Clone)]
pub struct TableSnapshot {
    table_uuid: Option<String>,
    sealed_metadata: Arc<[SegmentMetadata]>,
    /// Sealed segments without a bound validity generation; readers bind
    /// [`Self::validity`] when they build a scan.
    sealed: Arc<[Arc<ParquetSegment>]>,
    mutable: Arc<[MutableSegmentView]>,
    validity: Option<Arc<TableValidity>>,
    reader_policy: Option<crate::read_lifetime::ReaderPolicy>,
}

impl std::fmt::Debug for TableSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableSnapshot")
            .field("table_uuid", &self.table_uuid)
            .field("sealed_segments", &self.sealed.len())
            .field("mutable_segments", &self.mutable.len())
            .field("validity_segments", &self.validity.is_some())
            .finish_non_exhaustive()
    }
}

impl TableSnapshot {
    #[must_use]
    pub(crate) const fn new(
        table_uuid: Option<String>,
        sealed_metadata: Arc<[SegmentMetadata]>,
        sealed: Arc<[Arc<ParquetSegment>]>,
        mutable: Arc<[MutableSegmentView]>,
        validity: Option<Arc<TableValidity>>,
        reader_policy: Option<crate::read_lifetime::ReaderPolicy>,
    ) -> Self {
        Self {
            table_uuid,
            sealed_metadata,
            sealed,
            mutable,
            validity,
            reader_policy,
        }
    }

    #[must_use]
    pub fn table_uuid(&self) -> Option<&str> {
        self.table_uuid.as_deref()
    }

    #[must_use]
    pub fn sealed_metadata(&self) -> &[SegmentMetadata] {
        &self.sealed_metadata
    }

    #[must_use]
    pub fn sealed_segments(&self) -> &[Arc<ParquetSegment>] {
        &self.sealed
    }

    #[must_use]
    pub fn mutable(&self) -> &[MutableSegmentView] {
        &self.mutable
    }

    #[must_use]
    pub fn validity(&self) -> Option<&TableValidity> {
        self.validity.as_deref()
    }

    /// The sealed segments bound to this snapshot's validity generation.
    ///
    /// # Errors
    /// A poisoned validity registry is not read here; segment clones cannot
    /// fail. Returns `Ok` for callers that prefer uniform error handling.
    pub fn sealed_table(
        &self,
        schema: datafusion::arrow::datatypes::SchemaRef,
        cache: Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
    ) -> crate::table_provider::SegmentTable {
        let segments = self
            .sealed
            .iter()
            .map(|segment| {
                let mut bound = segment.publication_snapshot();
                if let Some(validity) = &self.validity {
                    bound = bound.with_validity(
                        segment
                            .catalog_segment_id()
                            .and_then(|id| validity.segment(id)),
                    );
                }
                Arc::new(bound)
            })
            .collect();
        let table = crate::table_provider::SegmentTable::new(schema, segments, cache);
        if let Some(policy) = &self.reader_policy {
            table.with_reader_policy(policy.clone())
        } else {
            table
        }
    }

    /// Every mutable view's rows in the table schema, projected.
    ///
    /// # Errors
    /// A poisoned segment lock or an Arrow build failure.
    pub fn materialize_mutable(
        &self,
        projection: Option<&[usize]>,
    ) -> anyhow::Result<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        for view in self.mutable.iter() {
            batches.extend(view.materialize(projection)?);
        }
        Ok(batches)
    }

    /// Whether a validity bitmap exists for every sealed segment that needs one.
    #[cfg(test)]
    #[must_use]
    pub fn validity_flags(&self) -> Vec<bool> {
        self.sealed_metadata
            .iter()
            .map(|segment| {
                self.validity
                    .as_ref()
                    .is_some_and(|validity| validity.segment(&segment.id).is_some())
            })
            .collect()
    }
}

/// The next snapshot after a mutable or validity publication.
///
/// The sealed generation is unchanged, so its shared `Arc`s carry over.
#[must_use]
pub(crate) fn next_mutable_snapshot(
    current: &TableSnapshot,
    mutable: Arc<[MutableSegmentView]>,
    validity: Option<Arc<TableValidity>>,
) -> TableSnapshot {
    TableSnapshot::new(
        current.table_uuid.clone(),
        Arc::clone(&current.sealed_metadata),
        Arc::clone(&current.sealed),
        mutable,
        validity,
        current.reader_policy.clone(),
    )
}

/// Serially opens and closes a reader observation of a snapshot.
///
/// Readers hold a read permit while they copy a snapshot's mutable rows, and a
/// seal holds the write permit while it retires the rows it sealed. Unlike the
/// publication fence this replaces, it never fails or asks for a retry: it only
/// keeps already-captured rows alive until every reader that took them is done.
#[derive(Debug, Default)]
pub struct MaterializationGate {
    state: Mutex<GateState>,
    drained: Condvar,
}

#[derive(Debug, Default)]
struct GateState {
    readers: usize,
    writing: bool,
}

/// One reader holding the gate open. Dropping it lets a waiting seal proceed.
#[derive(Debug)]
pub struct MaterializationPermit {
    gate: Arc<MaterializationGate>,
}

impl Drop for MaterializationPermit {
    fn drop(&mut self) {
        let mut state = self
            .gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.readers = state.readers.saturating_sub(1);
        drop(state);
        self.gate.drained.notify_all();
    }
}

/// One seal waiting for every reader to finish copying its rows.
#[derive(Debug)]
pub struct SealPermit<'a> {
    gate: &'a MaterializationGate,
    state: Option<std::sync::MutexGuard<'a, GateState>>,
}

impl Drop for SealPermit<'_> {
    fn drop(&mut self) {
        if let Some(mut state) = self.state.take() {
            state.writing = false;
            drop(state);
            self.gate.drained.notify_all();
        }
    }
}

impl MaterializationGate {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Take a read permit. Blocks only while a seal retires flushed rows.
    #[must_use]
    pub fn read(self: &Arc<Self>) -> MaterializationPermit {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while state.writing {
            state = self
                .drained
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        state.readers += 1;
        drop(state);
        MaterializationPermit {
            gate: Arc::clone(self),
        }
    }

    /// Wait for every current reader, then keep new readers out until the guard
    /// drops.
    #[must_use]
    pub fn seal(&self) -> SealPermit<'_> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.writing = true;
        while state.readers > 0 {
            state = self
                .drained
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        SealPermit {
            gate: self,
            state: Some(state),
        }
    }
}

/// A cheap handle a reader holds on a table's snapshot cell and its gate.
///
/// Taking the cell lock is only long enough to clone one `Arc`; the read permit
/// then keeps a seal from retiring the rows this reader copies.
#[derive(Clone, Debug)]
pub struct TableSnapshotReader {
    cell: Arc<RwLock<Arc<TableSnapshot>>>,
    gate: Arc<MaterializationGate>,
}

impl TableSnapshotReader {
    #[must_use]
    pub(crate) const fn new(
        cell: Arc<RwLock<Arc<TableSnapshot>>>,
        gate: Arc<MaterializationGate>,
    ) -> Self {
        Self { cell, gate }
    }

    /// The snapshot as it is now, without taking the materialization permit.
    ///
    /// # Errors
    /// The snapshot lock is poisoned.
    pub fn snapshot(&self) -> anyhow::Result<Arc<TableSnapshot>> {
        self.cell
            .read()
            .map(|snapshot| Arc::clone(&snapshot))
            .map_err(|error| anyhow::anyhow!("table snapshot lock poisoned: {error}"))
    }

    /// Run `read` against the current snapshot while holding a read permit.
    ///
    /// # Errors
    /// The snapshot lock is poisoned, or `read` fails.
    pub fn read<T>(
        &self,
        read: impl FnOnce(&TableSnapshot) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let _permit = self.gate.read();
        let snapshot = self.snapshot()?;
        read(&snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    fn schema() -> datafusion::arrow::datatypes::SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn batch(ids: &[i64]) -> RecordBatch {
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()
    }

    #[test]
    fn a_view_keeps_the_rows_and_validity_it_was_captured_with() {
        let segment = Arc::new(MutableSegment::new_with_upsert(schema(), 0, 0));
        segment.append(batch(&[10, 20]), 1).unwrap();
        let validity = segment.validity_snapshot().unwrap();
        let view = MutableSegmentView::new(Arc::clone(&segment), 2, validity);
        let snapshot = TableSnapshot::new(
            Some("uuid".to_owned()),
            Arc::from(Vec::new()),
            Arc::from(Vec::new()),
            Arc::from(vec![view]),
            None,
            None,
        );

        // A later writer batch appends a row and invalidates the first one. The
        // snapshot must not see either change.
        segment.append(batch(&[30]), 2).unwrap();
        segment.invalidate_row(0).unwrap();

        let visible = snapshot.materialize_mutable(None).unwrap();
        let ids: Vec<i64> = visible
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, vec![10, 20]);

        // A fresh capture sees the new row and the invalidation together.
        let rows = segment.num_rows();
        let fresh = MutableSegmentView::new(
            Arc::clone(&segment),
            rows,
            segment.validity_snapshot().unwrap(),
        );
        let fresh_ids: Vec<i64> = fresh
            .materialize(None)
            .unwrap()
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(fresh_ids, vec![20, 30]);
    }

    #[test]
    fn a_seal_waits_for_an_in_flight_reader_before_it_can_retire_rows() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let gate = MaterializationGate::new();
        let permit = gate.read();
        let sealed = Arc::new(AtomicBool::new(false));
        let seal_gate = Arc::clone(&gate);
        let seal_flag = Arc::clone(&sealed);
        let writer = std::thread::spawn(move || {
            let _seal = seal_gate.seal();
            seal_flag.store(true, Ordering::Release);
        });
        for _ in 0..10_000 {
            if sealed.load(Ordering::Acquire) {
                break;
            }
            std::thread::yield_now();
        }
        assert!(
            !sealed.load(Ordering::Acquire),
            "a seal must not retire rows while a reader holds the gate"
        );
        drop(permit);
        writer.join().unwrap();
        assert!(sealed.load(Ordering::Acquire));
        // A reader that starts after the seal is released proceeds.
        drop(gate.read());
    }
}
