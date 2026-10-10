//! Coordination state retained independently of an awaited seal attempt.
use super::mutation_coordination::CaptureFence;
use super::seal_resources::SealWorkState;
use crate::cache_memory_pool::BufferRegistryPlan;
use crate::catalog::SegmentMetadata;
use datafusion::arrow::record_batch::RecordBatch;
use std::sync::Arc;

pub type RetainedRegistryPlan = Arc<std::sync::Mutex<BufferRegistryPlan>>;

/// Independently completed durable handoff steps retained across retries.
#[derive(Debug, Clone, Copy)]
pub enum SealStep {
    PkPrepared,
    RegistryTaken,
    SnapshotValidity,
    SharedPublication,
    ProviderPublication,
    Coverage,
    Checkpoint,
    PkCompleted,
}

#[derive(Debug, Default)]
pub struct SealProgress(u8);

impl SealProgress {
    pub const fn contains(&self, step: SealStep) -> bool {
        self.0 & (1 << step as u8) != 0
    }

    pub const fn complete(&mut self, step: SealStep) {
        self.0 |= 1 << step as u8;
    }
}

#[derive(Debug)]
pub struct PendingSeal {
    pub progress: SealProgress,
    pub offset: i64,
    pub had_rows: bool,
    pub fence: Option<CaptureFence>,
    pub registry: Option<RetainedRegistryPlan>,
    pub install: Option<crate::bitmap_registry::RegistryInstallPlan>,
    pub captured: Option<Vec<RecordBatch>>,
    pub config: Option<super::task::FlushIndexConfig>,
    pub metadata: Option<SegmentMetadata>,
    pub snapshot_validity: Option<(
        Arc<Vec<crate::bitmap_registry::ValiditySnapshot>>,
        crate::shared_validity::StagedValidityDelta,
    )>,
    pub target: Option<Arc<crate::bitmap_journal::JournalBitmap>>,
    pub adapter_validity: Option<Vec<crate::bitmap_registry::ValiditySnapshot>>,
    pub work: Arc<SealWorkState>,
}
impl PendingSeal {
    pub fn new(
        offset: i64,
        had_rows: bool,
        fence: CaptureFence,
        registry: Option<BufferRegistryPlan>,
    ) -> Self {
        Self {
            progress: SealProgress::default(),
            offset,
            had_rows,
            fence: Some(fence),
            registry: registry.map(|plan| Arc::new(std::sync::Mutex::new(plan))),
            install: None,
            captured: None,
            config: None,
            metadata: None,
            snapshot_validity: None,
            target: None,
            adapter_validity: None,
            work: Arc::new(SealWorkState::default()),
        }
    }
}
