//! Local operators of the star-tree path: the source of stored partial states,
//! and the stand-in for the scan of the segments no index covers.
//!
//! [`StarTreeStateExec`] yields rows shaped like the output of `DataFusion`'s
//! partial aggregate, so the plan's own final aggregate finishes them together
//! with what the scan produces. It aggregates nothing.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatchOptions};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{Session, TableProvider as _};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::tree_node::{Transformed, TreeNode as _};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, PlanProperties};
use datafusion::physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties as _, Partitioning,
    SendableRecordBatchStream, execute_stream,
};
use datafusion::prelude::SessionContext;
use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _};
use tokio::sync::mpsc::Sender;

use super::builder::StarTreeIndex;
use super::serve::{metric_positions, select_star_tree};
use crate::parquet_segment::ParquetSegment;
use crate::query_exec::{QueryStats, QueryStatsSlot};
use crate::segment_query::AggregationRequest;
use crate::table_provider::{FlareTable, ScanPredicate, filter_pushdown};
use crate::table_snapshot::TableSnapshot;

/// One index whose documents answer part of the query.
#[derive(Clone)]
pub(crate) enum StateSource {
    /// One of the table's own segments, with the request its statistics
    /// leave of the query's. Its index is loaded when it is read.
    Segment(Arc<ParquetSegment>, Arc<AggregationRequest>),
    /// An index already loaded (a foreign snapshot's).
    Loaded(Arc<StarTreeIndex>, Arc<AggregationRequest>),
}

/// The partial aggregate over one segment's rows, for a segment whose index
/// file went away after the statement was planned around it.
pub(crate) struct SegmentScan {
    /// The partial aggregate the planner built, over a [`PendingScanExec`].
    pub(crate) partial: Arc<dyn ExecutionPlan>,
    pub(crate) snapshot: Arc<TableSnapshot>,
}

impl SegmentScan {
    /// Plan `partial` over the captured rows of `segments`. `scan_predicate`
    /// says whether the plan will be optimized afterwards.
    pub(crate) async fn plan(
        &self,
        session: &dyn Session,
        segments: Vec<Arc<ParquetSegment>>,
        mutable: bool,
        scan_predicate: ScanPredicate,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let snapshot = Arc::clone(&self.snapshot);
        let provider = if mutable {
            FlareTable::part_of(snapshot, segments)
        } else {
            FlareTable::sealed_part_of(&snapshot, segments)
        }
        .with_complete_column_scans()
        .with_scan_predicate(scan_predicate);
        let pending = pending_scan(&self.partial)?;
        let scan = provider
            .scan(
                session,
                pending.projection.as_deref(),
                &pending.filters,
                pending.limit,
            )
            .await?;
        Ok(Arc::clone(&self.partial)
            .transform_up(|plan| {
                Ok(if plan.downcast_ref::<PendingScanExec>().is_some() {
                    Transformed::yes(Arc::clone(&scan))
                } else {
                    Transformed::no(plan)
                })
            })?
            .data)
    }

    /// The partial states of `segment`, scanned from its rows.
    async fn stream(
        &self,
        segment: Arc<ParquetSegment>,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let session = SessionContext::new_with_config_rt(
            context.session_config().clone(),
            context.runtime_env(),
        )
        .state();
        // Executed as built: no optimizer runs over it.
        let plan = self
            .plan(&session, vec![segment], false, ScanPredicate::SetByScan)
            .await?;
        execute_stream(plan, context)
    }

    /// Hand the partial states of `segment` to `send`, until it refuses a batch
    /// or `closed` resolves. Runs on a blocking thread.
    fn read(
        &self,
        segment: &Arc<ParquetSegment>,
        context: &Arc<TaskContext>,
        send: &mut dyn FnMut(RecordBatch) -> bool,
        closed: &dyn Fn() -> BoxFuture<'static, ()>,
    ) -> Result<bool> {
        let runtime = tokio::runtime::Handle::current();
        let mut batches =
            runtime.block_on(self.stream(Arc::clone(segment), Arc::clone(context)))?;
        loop {
            let next = runtime.block_on(async {
                tokio::select! {
                    batch = batches.try_next() => batch.map(Some),
                    () = closed() => Ok(None),
                }
            })?;
            match next {
                // The stream this feeds was dropped.
                None => return Ok(false),
                Some(None) => return Ok(true),
                Some(Some(batch)) => {
                    if !send(batch) {
                        return Ok(false);
                    }
                }
            }
        }
    }
}

/// The scan `plan` is waiting for.
pub(crate) fn pending_scan(plan: &Arc<dyn ExecutionPlan>) -> DFResult<&PendingScanExec> {
    let mut node = plan;
    loop {
        if let Some(pending) = node.downcast_ref::<PendingScanExec>() {
            return Ok(pending);
        }
        let children = node.children();
        let [child] = children.as_slice() else {
            return Err(DataFusionError::Internal(format!(
                "no scan to plan under {}",
                node.name()
            )));
        };
        node = child;
    }
}

/// What the whole answer was made of, for the query's statistics.
#[derive(Debug, Clone)]
pub(crate) struct Coverage {
    pub table: String,
    /// Segments that hold rows of the answer.
    pub segments: usize,
    /// Those answered from an index.
    pub indexed: usize,
    /// Whether every index used was an inverted or range index's row count.
    pub counts_only: bool,
}

impl Coverage {
    const fn label(&self) -> &'static str {
        if self.segments == 0 {
            "PRUNED"
        } else if self.indexed == 0 {
            "FULL_SCAN"
        } else if self.indexed < self.segments {
            "PARTIAL"
        } else if self.counts_only {
            "INDEX_COUNT"
        } else {
            "STAR_TREE"
        }
    }
}

/// What a [`StarTreeStateExec`] reads.
pub(crate) struct Stored {
    pub(crate) sources: Vec<StateSource>,
    /// The rows counted from inverted or range indexes: one state of a
    /// filtered `COUNT(*)`.
    pub(crate) count: Option<i64>,
    /// How to scan a segment whose index is gone by the time it is read.
    /// `None` for a foreign snapshot, whose index is already loaded.
    pub(crate) scan: Option<Arc<SegmentScan>>,
}

/// How far the latest execution of a [`StarTreeStatsExec`] has got.
#[derive(Debug, Default)]
struct Progress {
    partitions_left: AtomicUsize,
    rows: AtomicUsize,
    started: Mutex<Option<Instant>>,
}

impl Progress {
    /// Returns whether this partition is the first of an execution.
    fn start(&self, partitions: usize) -> DFResult<bool> {
        let mut started = self
            .started
            .lock()
            .map_err(|e| DataFusionError::Internal(format!("statistics poisoned: {e}")))?;
        let first = self.partitions_left.load(Ordering::Acquire) == 0;
        if first {
            *started = Some(Instant::now());
            self.rows.store(0, Ordering::Release);
            self.partitions_left.store(partitions, Ordering::Release);
        }
        drop(started);
        Ok(first)
    }

    /// Returns whether the partition that ended was the last one.
    fn finish(&self) -> bool {
        self.partitions_left.fetch_sub(1, Ordering::AcqRel) == 1
    }

    fn elapsed(&self) -> Duration {
        self.started
            .lock()
            .ok()
            .and_then(|started| *started)
            .map(|started| started.elapsed())
            .unwrap_or_default()
    }
}

/// The stored partial states of the segments an index covers, spread over the
/// session's target partitions.
pub struct StarTreeStateExec {
    sources: Arc<[StateSource]>,
    count: Option<i64>,
    scan: Option<Arc<SegmentScan>>,
    group_count: usize,
    coverage: Coverage,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    /// Segments whose index was gone when they were read, so were scanned.
    fallbacks: Arc<AtomicUsize>,
}

impl fmt::Debug for StarTreeStateExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StarTreeStateExec")
            .field("coverage", &self.coverage)
            .finish_non_exhaustive()
    }
}

impl StarTreeStateExec {
    /// `schema` is the partial aggregate's: `group_count` group columns, then
    /// the state columns.
    pub(crate) fn new(
        stored: Stored,
        group_count: usize,
        coverage: Coverage,
        schema: SchemaRef,
        target_partitions: usize,
    ) -> Self {
        let Stored {
            sources,
            count,
            scan,
        } = stored;
        let partitions = sources.len().clamp(1, target_partitions.max(1));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            sources: sources.into(),
            count,
            scan,
            group_count,
            coverage,
            schema,
            properties,
            fallbacks: Arc::default(),
        }
    }

    pub(crate) const fn coverage(&self) -> &Coverage {
        &self.coverage
    }

    fn partitions(&self) -> usize {
        self.properties.partitioning.partition_count()
    }
}

/// The work of one partition of a [`StarTreeStateExec`].
struct PartitionReader {
    partition: usize,
    partitions: usize,
    sources: Arc<[StateSource]>,
    count: Option<i64>,
    scan: Option<Arc<SegmentScan>>,
    group_count: usize,
    schema: SchemaRef,
    context: Arc<TaskContext>,
    fallbacks: Arc<AtomicUsize>,
}

impl PartitionReader {
    /// Hand this partition's state batches to `send`, until it refuses one or
    /// the stream `sender` feeds is dropped. Returns whether all were handed
    /// over. Runs on a blocking thread.
    fn read(
        &self,
        send: &mut dyn FnMut(RecordBatch) -> bool,
        sender: &Sender<DFResult<RecordBatch>>,
    ) -> DFResult<bool> {
        if let Some(count) = self.count {
            let column: ArrayRef = Arc::new(Int64Array::from(vec![count]));
            if !send(RecordBatch::try_new(
                Arc::clone(&self.schema),
                vec![column],
            )?) {
                return Ok(false);
            }
        }
        for source in self
            .sources
            .iter()
            .skip(self.partition)
            .step_by(self.partitions)
        {
            if sender.is_closed() {
                return Ok(false);
            }
            let more = self.read_source(source, send, sender).map_err(|error| {
                DataFusionError::Execution(format!("segment query failed: {error:#}"))
            })?;
            if !more {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn read_source(
        &self,
        source: &StateSource,
        send: &mut dyn FnMut(RecordBatch) -> bool,
        sender: &Sender<DFResult<RecordBatch>>,
    ) -> Result<bool> {
        let batch_rows = self.context.session_config().batch_size();
        let read = |index: &StarTreeIndex,
                    request: &AggregationRequest,
                    send: &mut dyn FnMut(RecordBatch) -> bool| {
            read_states(
                index,
                request,
                self.group_count,
                &self.schema,
                batch_rows,
                send,
            )
        };
        match source {
            StateSource::Loaded(index, request) => read(index, request, send),
            StateSource::Segment(segment, request) => {
                if let Some(index) = segment.star_tree_index()? {
                    return read(&index, request, send);
                }
                let scan = self.scan.as_ref().context("star-tree is not available")?;
                self.fallbacks.fetch_add(1, Ordering::AcqRel);
                tracing::debug!(
                    segment = segment.catalog_segment_id().unwrap_or_default(),
                    "star-tree no longer available; scanning the segment"
                );
                let closed = || {
                    let sender = sender.clone();
                    async move { sender.closed().await }.boxed()
                };
                scan.read(segment, &self.context, send, &closed)
            }
        }
    }
}

/// The state batch of `source`'s documents, one batch at a time, until `send`
/// refuses one.
fn read_states(
    index: &StarTreeIndex,
    request: &AggregationRequest,
    group_count: usize,
    schema: &SchemaRef,
    batch_rows: usize,
    send: &mut dyn FnMut(RecordBatch) -> bool,
) -> Result<bool> {
    let metrics = metric_positions(index, request)?;
    let mut selection = select_star_tree(index, request)?;
    while let Some(rows) = selection.next_rows(index, &metrics, batch_rows)? {
        let columns: Vec<ArrayRef> = rows.groups.into_iter().chain(rows.states).collect();
        anyhow::ensure!(
            columns.len() == schema.fields().len() && group_count <= columns.len(),
            "star-tree state has {} columns, the aggregate expects {}",
            columns.len(),
            schema.fields().len()
        );
        // A dictionary keeps every string as Utf8 and the column may be a view;
        // state columns already have the aggregate's types.
        let columns = columns
            .into_iter()
            .zip(schema.fields())
            .map(|(column, field)| {
                if column.data_type() == field.data_type() {
                    Ok(column)
                } else {
                    cast(&column, field.data_type()).context("convert a star-tree column")
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows.rows)),
        )?;
        if !send(batch) {
            return Ok(false);
        }
    }
    Ok(true)
}

impl DisplayAs for StarTreeStateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "StarTreeStateExec: table={}, segments={}, indexed={}",
            self.coverage.table, self.coverage.segments, self.coverage.indexed
        )
    }
}

impl ExecutionPlan for StarTreeStateExec {
    fn name(&self) -> &'static str {
        "StarTreeStateExec"
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let reader = PartitionReader {
            partition,
            partitions: self.partitions(),
            sources: Arc::clone(&self.sources),
            count: (partition == 0).then_some(self.count).flatten(),
            scan: self.scan.clone(),
            group_count: self.group_count,
            schema: Arc::clone(&self.schema),
            context: Arc::clone(&context),
            fallbacks: Arc::clone(&self.fallbacks),
        };
        let reservation = MemoryConsumer::new(format!("StarTreeStateExec[{partition}]"))
            .register(context.memory_pool());

        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&self.schema), 1);
        let sender = builder.tx();
        builder.spawn_blocking(move || {
            // A batch is charged while it waits to be taken. A refused send
            // means the stream was dropped: stop reading.
            let mut send = |batch: RecordBatch| {
                if let Err(error) = reservation.try_resize(batch.get_array_memory_size()) {
                    let _ = sender.blocking_send(Err(error));
                    return false;
                }
                sender.blocking_send(Ok(batch)).is_ok()
            };
            reader.read(&mut send, &sender)?;
            Ok(())
        });
        Ok(builder.build())
    }
}

// ─── Query statistics ────────────────────────────────────────────────────

/// Passes the partial aggregates' rows on to the final one, stored and scanned
/// alike, and reports what the query read once every partition is done.
pub struct StarTreeStatsExec {
    input: Arc<dyn ExecutionPlan>,
    report: Arc<Report>,
}

/// What a [`StarTreeStatsExec`] reports.
struct Report {
    coverage: Coverage,
    fallbacks: Arc<AtomicUsize>,
    query_stats: Option<QueryStatsSlot>,
    progress: Progress,
}

impl Report {
    fn coverage(&self) -> Coverage {
        let mut coverage = self.coverage.clone();
        coverage.indexed = coverage
            .indexed
            .saturating_sub(self.fallbacks.load(Ordering::Acquire));
        coverage
    }

    /// Make the statistics current. This is done as execution goes, not only at
    /// its end: after a limit, the streams under a repartition are dropped by
    /// other tasks, which may be after the result has been returned.
    fn publish(&self) -> DFResult<()> {
        let Some(slot) = QueryStatsSlot::current().or_else(|| self.query_stats.clone()) else {
            return Ok(());
        };
        let coverage = self.coverage();
        slot.publish(QueryStats {
            elapsed_ms: u64::try_from(self.progress.elapsed().as_millis()).unwrap_or(u64::MAX),
            path: coverage.label().to_owned(),
            segments_total: coverage.segments,
            segments_indexed: coverage.indexed,
            rows_scanned: self.progress.rows.load(Ordering::Acquire),
        })
    }

    fn log(&self) {
        let coverage = self.coverage();
        tracing::info!(
            "{path} | {table:<16} | {elapsed:>5.0?} | segments {indexed}/{total} indexed | partial rows {rows}",
            path = coverage.label(),
            table = coverage.table,
            elapsed = self.progress.elapsed(),
            indexed = coverage.indexed,
            total = coverage.segments,
            rows = self.progress.rows.load(Ordering::Acquire),
        );
    }
}

/// One partition's part of a [`Report`], ended once: when its stream ends or is
/// dropped.
struct Tally {
    report: Arc<Report>,
    ended: bool,
}

impl Tally {
    fn add(&self, rows: usize) -> DFResult<()> {
        self.report.progress.rows.fetch_add(rows, Ordering::AcqRel);
        self.report.publish()
    }

    fn finish(&mut self) -> DFResult<()> {
        if std::mem::replace(&mut self.ended, true) || !self.report.progress.finish() {
            return Ok(());
        }
        self.report.log();
        self.report.publish()
    }
}

impl Drop for Tally {
    fn drop(&mut self) {
        if let Err(error) = self.finish() {
            tracing::warn!(%error, "query statistics not published");
        }
    }
}

impl fmt::Debug for StarTreeStatsExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StarTreeStatsExec")
            .field("coverage", &self.report.coverage)
            .finish_non_exhaustive()
    }
}

impl StarTreeStatsExec {
    /// `states` is the star-tree source under `input`, whose coverage is
    /// reported.
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        states: &StarTreeStateExec,
        query_stats: Option<QueryStatsSlot>,
    ) -> Self {
        Self {
            input,
            report: Arc::new(Report {
                coverage: states.coverage.clone(),
                fallbacks: Arc::clone(&states.fallbacks),
                query_stats,
                progress: Progress::default(),
            }),
        }
    }
}

impl DisplayAs for StarTreeStatsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("StarTreeStatsExec")
    }
}

impl ExecutionPlan for StarTreeStatsExec {
    fn name(&self) -> &'static str {
        "StarTreeStatsExec"
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return Err(DataFusionError::Internal(
                "StarTreeStatsExec has one input".to_owned(),
            ));
        };
        Ok(Arc::new(Self {
            input,
            report: Arc::clone(&self.report),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if self
            .report
            .progress
            .start(self.input.output_partitioning().partition_count())?
        {
            self.report.fallbacks.store(0, Ordering::Release);
            self.report.publish()?;
        }
        let tally = Tally {
            report: Arc::clone(&self.report),
            ended: false,
        };
        let input = self.input.execute(partition, context)?;
        let schema = input.schema();
        let rows = futures::stream::unfold((input, tally), |(mut input, mut tally)| async move {
            match input.next().await {
                Some(batch) => {
                    let batch = batch.and_then(|batch| {
                        tally.add(batch.num_rows())?;
                        Ok(batch)
                    });
                    Some((batch, (input, tally)))
                }
                None => match tally.finish() {
                    Ok(()) => None,
                    Err(error) => Some((Err(error), (input, tally))),
                },
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }
}

// ─── The scan yet to be planned ──────────────────────────────────────────

/// Stands for the table in the aggregate under a star-tree node, so
/// `DataFusion` plans its filters and partial aggregate before the segments the
/// index covers are known. The planner puts the scan of the others in its
/// place.
#[derive(Debug)]
pub(crate) struct PendingScan {
    schema: SchemaRef,
}

impl PendingScan {
    pub(crate) const fn new(schema: SchemaRef) -> Self {
        Self { schema }
    }
}

#[async_trait]
impl datafusion::catalog::TableProvider for PendingScan {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// As the table's own provider answers.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filter_pushdown(filters))
    }

    async fn scan(
        &self,
        _state: &dyn datafusion::catalog::Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(indices) => Arc::new(self.schema.project(indices)?),
            None => Arc::clone(&self.schema),
        };
        Ok(Arc::new(PendingScanExec::new(
            schema,
            projection.map(<[usize]>::to_vec),
            filters.to_vec(),
            limit,
        )))
    }
}

/// The arguments of the scan the planner still has to make.
#[derive(Debug)]
pub(crate) struct PendingScanExec {
    pub(crate) projection: Option<Vec<usize>>,
    pub(crate) filters: Vec<Expr>,
    pub(crate) limit: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl PendingScanExec {
    fn new(
        schema: SchemaRef,
        projection: Option<Vec<usize>>,
        filters: Vec<Expr>,
        limit: Option<usize>,
    ) -> Self {
        Self {
            projection,
            filters,
            limit,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        }
    }
}

impl DisplayAs for PendingScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("PendingScanExec")
    }
}

impl ExecutionPlan for PendingScanExec {
    fn name(&self) -> &'static str {
        "PendingScanExec"
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        Err(DataFusionError::Internal(
            "the scan under a star-tree aggregate was never planned".to_owned(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::*;
    use crate::segment_query::{AggFunction, AggregateExpr};
    use crate::star_tree::builder::StarTreeBuilder;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    /// A statement's timeout drops its stream. The blocking thread reading the
    /// star-trees must then stop, not read on to the last document.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_the_stream_stops_the_read() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let rows = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(0..100_000)),
                Arc::new(Int64Array::from_iter_values(0..100_000)),
            ],
        )
        .unwrap();
        let config = StarTreeConfig {
            dimensions_split_order: vec!["d".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "v".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 100,
        };
        let index = Arc::new(StarTreeBuilder::build(&[rows], &config).unwrap());
        let request = Arc::new(AggregationRequest {
            group_by: vec!["d".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "v".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: Vec::new(),
            range_predicates: Vec::new(),
            exclusion_predicates: Vec::new(),
            in_predicates: Vec::new(),
        });
        // Enough that reading them all would take far longer than the wait.
        let sources = (0..10_000)
            .map(|_| StateSource::Loaded(Arc::clone(&index), Arc::clone(&request)))
            .collect();
        let state = StarTreeStateExec::new(
            Stored {
                sources,
                count: None,
                scan: None,
            },
            1,
            Coverage {
                table: "t".to_owned(),
                segments: 10_000,
                indexed: 10_000,
                counts_only: false,
            },
            Arc::new(Schema::new(vec![
                Field::new("d", DataType::Int64, true),
                Field::new("sum(t.v)[sum]", DataType::Int64, true),
            ])),
            1,
        );

        let mut stream = state.execute(0, Arc::new(TaskContext::default())).unwrap();
        stream.next().await.unwrap().unwrap();
        assert!(
            Arc::strong_count(&state.sources) > 1,
            "the reader is still at work"
        );
        drop(stream);

        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&state.sources) > 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the reader must stop once nothing takes its rows");
    }
}
