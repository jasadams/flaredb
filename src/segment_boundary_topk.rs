// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-134: Segment-level boundary-skip for `ORDER BY sorted_column
//! DESC/ASC LIMIT N`.
//!
//! Replicates Pinot's `MinMaxValueBasedSelectionOrderByCombineOperator`:
//! processes file partitions sequentially (newest-first when DESC,
//! oldest-first when ASC), tracks a boundary value from the LIMIT-th
//! row, and **skips** file partitions whose per-file min/max stats prove
//! they cannot contribute any rows.
//!
//! For the events page (`ORDER BY event_time DESC LIMIT 100`), the
//! newest 100 rows all live in one segment. After reading that segment,
//! the boundary = "100th newest event_time". All older segments have
//! `max(event_time) < boundary` → all skipped. **Result: 1 segment
//! read instead of ~121.**
//!
//! # Plan shape
//!
//! The [`SegmentBoundaryTopKRule`] matches the physical plan produced
//! by [`TopKPushdown`](crate::topk_pushdown::TopKPushdown):
//!
//! ```text
//! GlobalLimitExec(fetch)
//!   → SortPreservingMergeExec(sort_keys, fetch)
//!     → SortExec(sort_keys, fetch, preserve_partitioning)
//!       → DataSourceExec [N partitions, one per file]
//! ```
//!
//! and replaces `SortPreservingMergeExec + SortExec` with
//! `SegmentBoundaryTopKExec` (which handles per-partition sorting
//! internally):
//!
//! ```text
//! GlobalLimitExec(fetch)
//!   → SegmentBoundaryTopKExec(sort_keys, fetch)
//!     → DataSourceExec [N partitions, one per file]
//! ```

use std::any::Any;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::array::{Array, RecordBatch, TimestampMillisecondArray};
use datafusion::arrow::compute::{concat_batches, sort_to_indices, take};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Result, ScalarValue};
use datafusion::common::stats::Precision;
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, PlanProperties};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, SendableRecordBatchStream, RecordBatchStream,
};
use datafusion::physical_expr::EquivalenceProperties;
use futures::{Stream, StreamExt};

// ─── Types ────────────────────────────────────────────────────────────────

/// Per-partition boundary statistics for the sort column, extracted
/// from the `PartitionedFile::statistics` attached by the scan.
#[derive(Debug, Clone)]
struct PartitionBoundaryStats {
    min: Option<i64>,
    max: Option<i64>,
}

/// Physical execution plan that processes file partitions sequentially
/// with boundary-based skip.
///
/// Replaces `SortPreservingMergeExec + SortExec` for `ORDER BY
/// sorted_column DESC/ASC LIMIT N` queries. Reads partitions one at a
/// time (newest-first for DESC), tracks a boundary value, and skips
/// partitions whose file-level stats prove they cannot contribute.
pub struct SegmentBoundaryTopKExec {
    /// Child plan — `DataSourceExec` (N partitions, one per file).
    child: Arc<dyn ExecutionPlan>,
    /// The single sort expression.
    sort_expr: PhysicalSortExpr,
    /// LIMIT N.
    fetch: usize,
    /// Per-partition boundary stats, one entry per child partition.
    partition_stats: Vec<PartitionBoundaryStats>,
    /// Output schema (matches child schema).
    schema: SchemaRef,
    /// Cached plan properties.
    properties: Arc<PlanProperties>,
}

// ─── Display / Debug ──────────────────────────────────────────────────────

impl fmt::Debug for SegmentBoundaryTopKExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentBoundaryTopKExec")
            .field("sort_expr", &self.sort_expr)
            .field("fetch", &self.fetch)
            .field("num_partitions", &self.partition_stats.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for SegmentBoundaryTopKExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SegmentBoundaryTopKExec: sort={}, fetch={}, files={}",
            self.sort_expr,
            self.fetch,
            self.partition_stats.len(),
        )
    }
}

// ─── SegmentBoundaryTopKExec impl ────────────────────────────────────────

impl SegmentBoundaryTopKExec {
    fn new(
        child: Arc<dyn ExecutionPlan>,
        sort_expr: PhysicalSortExpr,
        fetch: usize,
        partition_stats: Vec<PartitionBoundaryStats>,
        schema: SchemaRef,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            child,
            sort_expr,
            fetch,
            partition_stats,
            schema,
            properties,
        }
    }

    /// Whether the sort is descending.
    const fn descending(&self) -> bool {
        self.sort_expr.options.descending
    }

    /// Extract the sort column name from the expression.
    fn sort_col_name(&self) -> Option<&str> {
        self.sort_expr
            .expr
            .as_any()
            .downcast_ref::<Column>()
            .map(|c| c.name())
    }
}

// ─── ExecutionPlan ────────────────────────────────────────────────────────

impl ExecutionPlan for SegmentBoundaryTopKExec {
    fn name(&self) -> &'static str {
        "SegmentBoundaryTopKExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.child]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 1, "SegmentBoundaryTopKExec has 1 child");
        Ok(Arc::new(Self::new(
            children.into_iter().next().expect("len checked == 1"),
            self.sort_expr.clone(),
            self.fetch,
            self.partition_stats.clone(),
            Arc::clone(&self.schema),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        assert_eq!(partition, 0, "SegmentBoundaryTopKExec has 1 output partition");

        let num_partitions = self.child.output_partitioning().partition_count();
        let descending = self.descending();
        let fetch = self.fetch;
        let sort_expr = self.sort_expr.clone();
        let schema = Arc::clone(&self.schema);
        let partition_stats = self.partition_stats.clone();
        let child = Arc::clone(&self.child);
        let sort_col_name = self.sort_col_name().map(ToString::to_string);

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<RecordBatch>>(2);

        tokio::spawn(async move {
            let result = process_partitions(
                child,
                &partition_stats,
                descending,
                fetch,
                &sort_expr,
                sort_col_name.as_deref(),
                &schema,
                &ctx,
                num_partitions,
            )
            .await;

            match result {
                Ok(batch) => {
                    let _ = tx.send(Ok(batch)).await;
                }
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                }
            }
        });

        Ok(Box::pin(ChannelStream {
            rx,
            schema: Arc::clone(&self.schema),
        }))
    }
}

// ─── Partition processing ─────────────────────────────────────────────────

/// State carried across the sequential partition-processing loop.
struct BoundaryState {
    accumulated: Vec<RecordBatch>,
    accumulated_rows: usize,
    boundary: Option<i64>,
    skipped: usize,
    read: usize,
}

/// Process partitions sequentially with boundary skip.
#[expect(
    clippy::too_many_arguments,
    reason = "async task needs all params moved in; refactored into BoundaryState for loop-local state"
)]
async fn process_partitions(
    child: Arc<dyn ExecutionPlan>,
    partition_stats: &[PartitionBoundaryStats],
    descending: bool,
    fetch: usize,
    sort_expr: &PhysicalSortExpr,
    sort_col_name: Option<&str>,
    schema: &SchemaRef,
    ctx: &Arc<TaskContext>,
    num_partitions: usize,
) -> Result<RecordBatch> {
    let mut state = BoundaryState {
        accumulated: Vec::new(),
        accumulated_rows: 0,
        boundary: None,
        skipped: 0,
        read: 0,
    };

    for (part_idx, stats) in partition_stats.iter().enumerate().take(num_partitions) {
        // ── Boundary skip check ──────────────────────────────────────
        if let Some(b) = state.boundary {
            if descending {
                if stats.max.is_some_and(|max| max < b) {
                    state.skipped += 1;
                    continue;
                }
            } else if stats.min.is_some_and(|min| min > b) {
                state.skipped += 1;
                continue;
            }
        }

        // ── Read this partition from child (DataSourceExec) ──────────
        state.read += 1;
        let stream = child.execute(part_idx, Arc::clone(ctx))?;
        let batches = collect_stream(stream).await?;

        if batches.is_empty() {
            continue;
        }

        let batch = concat_batches(schema, &batches)?;
        if batch.num_rows() == 0 {
            continue;
        }

        let sorted = sort_and_limit(&batch, sort_expr, fetch)?;
        if sorted.num_rows() == 0 {
            continue;
        }

        state.accumulated_rows += sorted.num_rows();
        state.accumulated.push(sorted);

        // ── Update boundary if we have enough rows ───────────────────
        if state.accumulated_rows >= fetch {
            let merged = merge_and_limit(&state.accumulated, sort_expr, fetch, schema)?;
            state.boundary =
                extract_boundary_value(&merged, sort_col_name, fetch.min(merged.num_rows()) - 1);
            state.accumulated = vec![merged];
            state.accumulated_rows = fetch;
        }
    }

    tracing::info!(
        target: "query_profile",
        read = state.read,
        skipped = state.skipped,
        boundary = ?state.boundary,
        "SegmentBoundaryTopKExec: boundary-skip complete",
    );

    // ── Final merge ──────────────────────────────────────────────────
    if state.accumulated.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }

    if state.accumulated.len() == 1 {
        return Ok(state.accumulated.into_iter().next().expect("len == 1"));
    }

    merge_and_limit(&state.accumulated, sort_expr, fetch, schema)
}

// ─── Channel stream adapter ───────────────────────────────────────────────

/// Wraps a `tokio::sync::mpsc::Receiver` as a `RecordBatchStream`.
struct ChannelStream {
    rx: tokio::sync::mpsc::Receiver<Result<RecordBatch>>,
    schema: SchemaRef,
}

impl Stream for ChannelStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

impl RecordBatchStream for ChannelStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

// ─── Helper functions ─────────────────────────────────────────────────────

/// Collect all batches from a `SendableRecordBatchStream`.
async fn collect_stream(mut stream: SendableRecordBatchStream) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch?);
    }
    Ok(batches)
}

/// Sort a batch by the sort expression and limit to `fetch` rows.
fn sort_and_limit(
    batch: &RecordBatch,
    sort_expr: &PhysicalSortExpr,
    fetch: usize,
) -> Result<RecordBatch> {
    let sort_col = sort_expr.expr.evaluate(batch)?;
    let sort_array = sort_col.into_array(batch.num_rows())?;

    let limit = Some(fetch.min(batch.num_rows()));
    let indices = sort_to_indices(&sort_array, Some(sort_expr.options), limit)?;

    let sorted_columns: Vec<_> = batch
        .columns()
        .iter()
        .map(|col| take(col.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(RecordBatch::try_new(batch.schema(), sorted_columns)?)
}

/// Concatenate, sort, and limit multiple batches.
fn merge_and_limit(
    batches: &[RecordBatch],
    sort_expr: &PhysicalSortExpr,
    fetch: usize,
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    let merged = concat_batches(schema, batches)?;
    sort_and_limit(&merged, sort_expr, fetch)
}

/// Extract the boundary value (sort column value at `row_idx`) from a
/// sorted batch. Returns `None` if the value is null or the column
/// type doesn't match.
fn extract_boundary_value(
    batch: &RecordBatch,
    sort_col_name: Option<&str>,
    row_idx: usize,
) -> Option<i64> {
    let col_name = sort_col_name?;
    let col_idx = batch.schema().index_of(col_name).ok()?;
    let col = batch.column(col_idx);

    // Try TimestampMillisecond first (event_time case).
    if let Some(arr) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
        if arr.is_null(row_idx) {
            return None;
        }
        return Some(arr.value(row_idx));
    }

    // Fall back to Int64.
    if let Some(arr) = col
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
    {
        if arr.is_null(row_idx) {
            return None;
        }
        return Some(arr.value(row_idx));
    }

    None
}

// ─── Optimizer rule ───────────────────────────────────────────────────────

/// Physical optimizer rule that replaces `SortPreservingMergeExec +
/// SortExec` with `SegmentBoundaryTopKExec` for `ORDER BY sorted_column
/// DESC/ASC LIMIT N` queries.
///
/// Only fires when all of:
/// 1. `SortPreservingMergeExec` has a single sort key and a fetch limit
/// 2. Its child is a `SortExec` with a fetch limit
/// 3. The `SortExec`'s child is a `DataSourceExec` (Parquet files)
/// 4. The files have per-file statistics with min/max for the sort column
/// 5. At least 2 files exist (otherwise boundary skip can't help)
#[derive(Debug)]
pub struct SegmentBoundaryTopKRule;

impl PhysicalOptimizerRule for SegmentBoundaryTopKRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::rewrite_plan(plan)
    }

    fn name(&self) -> &'static str {
        "segment_boundary_topk"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl SegmentBoundaryTopKRule {
    /// Recursively walk the plan tree, attempting to rewrite at each node.
    fn rewrite_plan(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(rewritten) = Self::try_rewrite(&plan) {
            return Ok(rewritten);
        }

        let children = plan.children();
        if children.is_empty() {
            return Ok(plan);
        }

        let new_children: Vec<Arc<dyn ExecutionPlan>> = children
            .into_iter()
            .map(|child| Self::rewrite_plan(Arc::clone(child)))
            .collect::<Result<Vec<_>>>()?;

        plan.with_new_children(new_children)
    }

    /// Try to match the pattern and produce the rewritten plan.
    ///
    /// Matches two patterns:
    ///
    /// **Pattern A** (TopKPushdown applied — DESC without output_ordering):
    /// ```text
    /// SortPreservingMergeExec(sort_keys, fetch)
    ///   → SortExec(sort_keys, fetch)
    ///     → DataSourceExec [N partitions]
    /// ```
    ///
    /// **Pattern B** (output_ordering matches — ASC with FLA-126):
    /// ```text
    /// SortPreservingMergeExec(sort_keys, fetch)
    ///   → DataSourceExec [N partitions]
    /// ```
    fn try_rewrite(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        // Step 1: Match SortPreservingMergeExec at the top.
        let spm = plan.as_any().downcast_ref::<SortPreservingMergeExec>()?;
        let fetch = spm.fetch()?;
        let sort_exprs = spm.expr();

        // Must have exactly one sort key (single column ORDER BY).
        if sort_exprs.len() != 1 {
            return None;
        }
        let sort_expr = sort_exprs[0].clone();

        // Sort key must be a simple column reference.
        let _col = sort_expr.expr.as_any().downcast_ref::<Column>()?;

        // Step 2: Find the DataSourceExec — either directly as child
        // (Pattern B: output_ordering matches) or through SortExec
        // (Pattern A: TopKPushdown applied).
        let spm_child = spm.input();
        let (dse_arc, fsc, _parquet): (
            Arc<dyn ExecutionPlan>,
            &datafusion::datasource::physical_plan::FileScanConfig,
            &ParquetSource,
        ) = if let Some(sort_exec) = spm_child.as_any().downcast_ref::<SortExec>()
        {
            // Pattern A: SortPreservingMergeExec → SortExec → DataSourceExec
            if sort_exec.fetch().is_none() {
                return None;
            }
            let dse = sort_exec
                .input()
                .as_any()
                .downcast_ref::<DataSourceExec>()?;
            let (fsc, pq) = dse.downcast_to_file_source::<ParquetSource>()?;
            (Arc::clone(sort_exec.input()), fsc, pq)
        } else {
            // Pattern B: SortPreservingMergeExec → DataSourceExec (no SortExec)
            let dse = spm_child.as_any().downcast_ref::<DataSourceExec>()?;
            let (fsc, pq) = dse.downcast_to_file_source::<ParquetSource>()?;
            (Arc::clone(spm_child), fsc, pq)
        };

        // Step 3: Extract per-file boundary stats from the
        // DataSourceExec's FileScanConfig.
        let partition_stats = extract_boundary_stats(fsc, &sort_expr)?;

        // Must have stats for at least 2 files.
        if partition_stats.len() < 2 {
            return None;
        }

        // At least some files must have known min/max for the skip to
        // ever fire.
        let has_known_stats = partition_stats
            .iter()
            .any(|s| s.min.is_some() || s.max.is_some());
        if !has_known_stats {
            return None;
        }

        let schema = fsc.file_source().table_schema().table_schema().clone();

        tracing::debug!(
            "SegmentBoundaryTopKRule: replacing SortPreservingMergeExec({}, fetch={}) → SegmentBoundaryTopKExec [{} files]",
            sort_expr,
            fetch,
            partition_stats.len(),
        );

        // Step 4: Build replacement.
        // Replace SortPreservingMergeExec with SegmentBoundaryTopKExec
        // that wraps DataSourceExec directly.
        Some(Arc::new(SegmentBoundaryTopKExec::new(
            dse_arc,
            sort_expr,
            fetch,
            partition_stats,
            schema,
        )))
    }
}

/// Extract per-partition boundary stats from the `DataSourceExec`'s
/// `FileScanConfig`. Returns `None` if the sort column is not found or
/// stats are unavailable.
fn extract_boundary_stats(
    fsc: &datafusion::datasource::physical_plan::FileScanConfig,
    sort_expr: &PhysicalSortExpr,
) -> Option<Vec<PartitionBoundaryStats>> {
    let col_name = sort_expr
        .expr
        .as_any()
        .downcast_ref::<Column>()?
        .name();

    let schema = fsc.file_source().table_schema().table_schema();
    let col_idx = schema.index_of(col_name).ok()?;

    let mut stats = Vec::new();
    for fg in &fsc.file_groups {
        for file in fg.iter() {
            let (min, max) = if let Some(ref file_stats) = file.statistics {
                let col_stat = file_stats.column_statistics.get(col_idx)?;
                let min = extract_i64_from_scalar(&col_stat.min_value);
                let max = extract_i64_from_scalar(&col_stat.max_value);
                (min, max)
            } else {
                (None, None)
            };
            stats.push(PartitionBoundaryStats { min, max });
        }
    }

    Some(stats)
}

/// Extract an `Option<i64>` from a `Precision<ScalarValue>`, handling
/// `TimestampMillisecond` and `Int64` variants.
fn extract_i64_from_scalar(precision: &Precision<ScalarValue>) -> Option<i64> {
    match precision {
        Precision::Exact(ScalarValue::TimestampMillisecond(Some(v), _)) => Some(*v),
        Precision::Exact(ScalarValue::Int64(Some(v))) => Some(*v),
        _ => None,
    }
}
