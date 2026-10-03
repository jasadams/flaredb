//! `TopK` pushdown physical optimizer rule.
//!
//! Rewrites `GlobalLimitExec → SortExec → CoalescePartitionsExec → multi-partition child`
//! into `GlobalLimitExec → SortPreservingMergeExec → SortExec(per-partition) → child`.
//!
//! Instead of coalescing all partitions into one stream, sorting globally,
//! then limiting, we sort locally per partition (keeping only `skip + fetch`
//! rows each), then k-way merge the pre-sorted streams. This is the
//! standard top-K pushdown optimization for multi-partition queries with
//! `ORDER BY ... LIMIT`.
//!
//! Additionally, when `skip + fetch > total_rows / 2` (i.e. the requested
//! window falls in the back half of the dataset), we apply a **flip
//! optimization**: reverse the sort direction, read cheaply from the front of
//! the flipped ordering, then re-sort the tiny result set to restore the
//! original order.

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::common::Result;
use datafusion::common::stats::Precision;
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

/// Physical optimizer rule that pushes `ORDER BY ... LIMIT` down to
/// individual partitions for multi-partition queries.
///
/// # Pattern matched
///
/// ```text
/// GlobalLimitExec(skip, fetch)
///   → SortExec(sort_keys, fetch=None)
///     → CoalescePartitionsExec
///       → multi-partition child (partition_count > 1)
/// ```
///
/// # Phase 1 rewrite (always applied)
///
/// ```text
/// GlobalLimitExec(skip, fetch)
///   → SortPreservingMergeExec(sort_keys, fetch=Some(skip+fetch))
///     → SortExec(sort_keys, fetch=Some(skip+fetch)) [per-partition]
///       → child (preserves partitioning)
/// ```
///
/// # Phase 2 rewrite — flip optimization (when `skip+fetch > total_rows/2`)
///
/// When the requested window falls in the back half of the dataset it is
/// cheaper to flip the sort direction, read from the front of the reversed
/// ordering, then re-sort the tiny result set to restore original order:
///
/// ```text
/// SortExec(original_sort_keys, fetch=None)          ← re-sorts ~fetch rows
///   → GlobalLimitExec(new_skip, fetch)
///     → SortPreservingMergeExec(flipped_keys, fetch=Some(new_skip+fetch))
///       → SortExec(flipped_keys, fetch=Some(new_skip+fetch)) [per-partition]
///         → child
/// ```
///
/// where `new_skip = total_rows - skip - fetch`.
#[derive(Debug)]
pub struct TopKPushdown;

impl PhysicalOptimizerRule for TopKPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::rewrite_plan(plan)
    }

    fn name(&self) -> &'static str {
        "topk_pushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl TopKPushdown {
    /// Recursively walk the plan tree, attempting to rewrite at each node.
    fn rewrite_plan(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        // Try to match and rewrite at this node first.
        if let Some(rewritten) = Self::try_rewrite(&plan) {
            let children = rewritten.children();
            if children.is_empty() {
                return Ok(rewritten);
            }
            let new_children: Vec<Arc<dyn ExecutionPlan>> = children
                .into_iter()
                .map(|child| Self::rewrite_plan(Arc::clone(child)))
                .collect::<Result<Vec<_>>>()?;
            return rewritten.replace_children(
                new_children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            );
        }

        // Recursively rewrite children.
        let children = plan.children();
        if children.is_empty() {
            return Ok(plan);
        }

        let new_children: Vec<Arc<dyn ExecutionPlan>> = children
            .into_iter()
            .map(|child| Self::rewrite_plan(Arc::clone(child)))
            .collect::<Result<Vec<_>>>()?;

        plan.replace_children(
            new_children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    /// Attempt to match the pattern and produce the rewritten plan.
    ///
    /// Returns `None` if the pattern does not match at this node.
    fn try_rewrite(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        // Step 1: Match GlobalLimitExec at the top.
        let limit = plan.downcast_ref::<GlobalLimitExec>()?;

        // Must have a finite fetch (LIMIT clause present).
        let fetch = limit.fetch()?;
        let skip = limit.skip();

        // Step 2: Match SortExec as the child of GlobalLimitExec.
        let limit_child = limit.input();
        let sort = limit_child.downcast_ref::<SortExec>()?;

        // Only rewrite if the sort has no pre-existing fetch limit.
        if sort.fetch().is_some() {
            return None;
        }

        // Step 3: Match CoalescePartitionsExec as the child of SortExec.
        let sort_child = sort.input();
        let coalesce = sort_child.downcast_ref::<CoalescePartitionsExec>()?;

        // Step 4: The child of CoalescePartitionsExec must have > 1 partition.
        let coalesce_child = coalesce.input();
        let partition_count = coalesce_child.output_partitioning().partition_count();

        if partition_count <= 1 {
            return None;
        }

        // Step 5: Build the base rewritten plan (Phase 1).
        let total_fetch = skip.saturating_add(fetch);
        let sort_keys = sort.expr().clone();

        // Per-partition SortExec with fetch limit, preserving partitioning.
        let new_sort = SortExec::new(sort_keys.clone(), Arc::clone(coalesce_child))
            .with_preserve_partitioning(true)
            .with_fetch(Some(total_fetch));

        // SortPreservingMergeExec for k-way merge of pre-sorted streams.
        let merge = SortPreservingMergeExec::new(sort_keys.clone(), Arc::new(new_sort))
            .with_fetch(Some(total_fetch));

        // Keep the GlobalLimitExec on top to enforce the final skip + fetch.
        let base_plan: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(Arc::new(merge), skip, Some(fetch)));

        tracing::debug!(
            skip,
            fetch,
            total_fetch,
            partition_count,
            "TopK pushdown: rewrote sort+limit to per-partition sort with merge"
        );

        // Step 6: Flip optimization — when the offset window falls in the back half
        // of the dataset, reverse the sort direction so we read far fewer rows.
        //
        // Conditions:
        //   * fetch > 0 (LIMIT 0 is a degenerate case — nothing to read either way)
        //   * skip + fetch > total_rows / 2  (window is in the back half)
        //   * total_rows >= skip + fetch      (query is in-bounds; no underflow)
        if fetch == 0 {
            return Some(base_plan);
        }

        // Query overall statistics for the multi-partition source.  We need an
        // exact row count; anything else (Absent, Inexact) means we cannot safely
        // compute new_skip, so we fall back to the Phase 1 plan.
        let Ok(stats) =
            StatisticsContext::new().compute(coalesce_child.as_ref(), &StatisticsArgs::new())
        else {
            return Some(base_plan);
        };
        let Precision::Exact(total_rows) = stats.num_rows else {
            return Some(base_plan);
        };

        let end = skip.saturating_add(fetch);
        let half = total_rows / 2;

        if end <= half || total_rows < end {
            // Flip condition not met — return Phase 1 plan.
            return Some(base_plan);
        }

        // Compute the new (much smaller) skip from the flipped front.
        let new_skip = total_rows - skip - fetch;
        // How many rows the flipped sort+merge must deliver: new_skip rows to
        // skip plus the fetch rows we actually want.
        let new_total_fetch = new_skip + fetch; // == total_rows - skip

        // Flip every sort key: descending ↔ ascending, nulls_first ↔ nulls_last.
        let flipped_exprs: Vec<PhysicalSortExpr> = sort_keys
            .iter()
            .map(|e| {
                PhysicalSortExpr::new(
                    Arc::clone(&e.expr),
                    SortOptions {
                        descending: !e.options.descending,
                        nulls_first: !e.options.nulls_first,
                    },
                )
            })
            .collect();
        // sort_keys is non-empty (we matched a SortExec above), so this is safe.
        let flipped_sort_keys =
            LexOrdering::new(flipped_exprs).expect("sort keys were non-empty in original");

        // Build the flipped inner plan: cheap read from the other end.
        let flipped_per_partition =
            SortExec::new(flipped_sort_keys.clone(), Arc::clone(coalesce_child))
                .with_preserve_partitioning(true)
                .with_fetch(Some(new_total_fetch));

        let flipped_merge =
            SortPreservingMergeExec::new(flipped_sort_keys, Arc::new(flipped_per_partition))
                .with_fetch(Some(new_total_fetch));

        // Skip the cheap prefix, keep only `fetch` rows.
        let flipped_limit = GlobalLimitExec::new(Arc::new(flipped_merge), new_skip, Some(fetch));

        // Re-sort the tiny result (~fetch rows) to restore original order.
        let restore_sort = SortExec::new(sort_keys, Arc::new(flipped_limit));

        tracing::debug!(
            skip,
            fetch,
            total_rows,
            new_skip,
            new_total_fetch,
            "TopK pushdown: flip optimization — reading from reversed end to avoid large offset"
        );

        Some(Arc::new(restore_sort))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::config::ConfigOptions;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::col as phys_col;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
    use datafusion::physical_plan::union::UnionExec;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    /// Create a multi-partition source by unioning N single-partition plans.
    fn multi_partition_source(schema: &SchemaRef, partitions: usize) -> Arc<dyn ExecutionPlan> {
        let children: Vec<Arc<dyn ExecutionPlan>> = (0..partitions)
            .map(|_| Arc::new(PlaceholderRowExec::new(Arc::clone(schema))) as _)
            .collect();
        UnionExec::try_new(children).expect("UnionExec should be created")
    }

    /// Create a single-partition source.
    fn single_partition_source(schema: &SchemaRef) -> Arc<dyn ExecutionPlan> {
        Arc::new(PlaceholderRowExec::new(Arc::clone(schema)))
    }

    fn sort_expr(schema: &SchemaRef) -> datafusion::physical_expr_common::sort_expr::LexOrdering {
        let id_expr = phys_col("id", schema).expect("id column should exist");
        datafusion::physical_expr_common::sort_expr::LexOrdering::new(vec![
            PhysicalSortExpr::new_default(id_expr),
        ])
        .expect("LexOrdering should be created from non-empty vec")
    }

    /// Build the pattern: `GlobalLimitExec` → `SortExec` → `CoalescePartitionsExec` → source
    fn build_plan(
        source: Arc<dyn ExecutionPlan>,
        schema: &SchemaRef,
        skip: usize,
        fetch: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let coalesce = CoalescePartitionsExec::new(source);
        let sort = SortExec::new(sort_expr(schema), Arc::new(coalesce));
        let limit = GlobalLimitExec::new(Arc::new(sort), skip, Some(fetch));
        Arc::new(limit)
    }

    #[test]
    fn rewrites_multi_partition_sort_limit() {
        let schema = test_schema();
        let source = multi_partition_source(&schema, 4);
        let plan = build_plan(source, &schema, 0, 10);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        // Top node should still be GlobalLimitExec.
        let limit = optimized
            .downcast_ref::<GlobalLimitExec>()
            .expect("top should be GlobalLimitExec");
        assert_eq!(limit.skip(), 0);
        assert_eq!(limit.fetch(), Some(10));

        // Child should be SortPreservingMergeExec with fetch=10.
        let merge = limit
            .input()
            .downcast_ref::<SortPreservingMergeExec>()
            .expect("child of limit should be SortPreservingMergeExec");
        assert_eq!(
            merge.fetch(),
            Some(10),
            "merge should have fetch = skip + fetch = 0 + 10"
        );

        // Child of merge should be SortExec with fetch=10 and preserve_partitioning=true.
        let sort = merge
            .input()
            .downcast_ref::<SortExec>()
            .expect("child of merge should be SortExec");
        assert_eq!(
            sort.fetch(),
            Some(10),
            "per-partition sort should have fetch = skip + fetch = 0 + 10"
        );
        assert!(
            sort.preserve_partitioning(),
            "per-partition sort should preserve partitioning"
        );

        // Child of sort should be the original multi-partition MemoryExec.
        assert_eq!(
            sort.input().output_partitioning().partition_count(),
            4,
            "source should still have 4 partitions"
        );
    }

    #[test]
    fn rewrites_with_skip_and_fetch() {
        let schema = test_schema();
        let source = multi_partition_source(&schema, 3);
        let plan = build_plan(source, &schema, 5, 10);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        let limit = optimized
            .downcast_ref::<GlobalLimitExec>()
            .expect("top should be GlobalLimitExec");
        assert_eq!(limit.skip(), 5);
        assert_eq!(limit.fetch(), Some(10));

        let merge = limit
            .input()
            .downcast_ref::<SortPreservingMergeExec>()
            .expect("child of limit should be SortPreservingMergeExec");
        assert_eq!(
            merge.fetch(),
            Some(15),
            "merge fetch should be skip + fetch = 5 + 10 = 15"
        );

        let sort = merge
            .input()
            .downcast_ref::<SortExec>()
            .expect("child of merge should be SortExec");
        assert_eq!(
            sort.fetch(),
            Some(15),
            "per-partition sort fetch should be skip + fetch = 5 + 10 = 15"
        );
    }

    #[test]
    fn no_rewrite_for_single_partition() {
        let schema = test_schema();
        let source = single_partition_source(&schema);
        let plan = build_plan(source, &schema, 0, 10);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        // Should NOT be rewritten — SortPreservingMergeExec should NOT appear.
        assert!(
            optimized.downcast_ref::<GlobalLimitExec>().is_some(),
            "top should be GlobalLimitExec"
        );
        let limit = optimized
            .downcast_ref::<GlobalLimitExec>()
            .expect("GlobalLimitExec");
        // The child should still be SortExec (not SortPreservingMergeExec).
        assert!(
            limit.input().downcast_ref::<SortExec>().is_some(),
            "child of limit should still be SortExec (no rewrite for single partition)"
        );
        assert!(
            limit
                .input()
                .downcast_ref::<SortPreservingMergeExec>()
                .is_none(),
            "SortPreservingMergeExec should NOT be present for single partition"
        );
    }

    #[test]
    fn no_rewrite_without_fetch() {
        let schema = test_schema();
        let source = multi_partition_source(&schema, 4);

        // Build plan without LIMIT (fetch = None).
        let coalesce = CoalescePartitionsExec::new(source);
        let sort = SortExec::new(sort_expr(&schema), Arc::new(coalesce));
        let limit = GlobalLimitExec::new(Arc::new(sort), 0, None);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(limit);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        // Should NOT be rewritten — no fetch means no LIMIT.
        let limit = optimized
            .downcast_ref::<GlobalLimitExec>()
            .expect("top should be GlobalLimitExec");
        assert!(
            limit
                .input()
                .downcast_ref::<SortPreservingMergeExec>()
                .is_none(),
            "SortPreservingMergeExec should NOT appear without a LIMIT"
        );
    }

    #[test]
    fn no_rewrite_when_sort_already_has_fetch() {
        let schema = test_schema();
        let source = multi_partition_source(&schema, 4);

        // Build plan where SortExec already has a fetch limit.
        let coalesce = CoalescePartitionsExec::new(source);
        let sort = SortExec::new(sort_expr(&schema), Arc::new(coalesce)).with_fetch(Some(5));
        let limit = GlobalLimitExec::new(Arc::new(sort), 0, Some(10));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(limit);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        // Should NOT be rewritten — sort already has its own fetch limit.
        let limit = optimized
            .downcast_ref::<GlobalLimitExec>()
            .expect("top should be GlobalLimitExec");
        assert!(
            limit
                .input()
                .downcast_ref::<SortPreservingMergeExec>()
                .is_none(),
            "SortPreservingMergeExec should NOT appear when sort already has fetch"
        );
    }

    // -------------------------------------------------------------------------
    // Flip optimization tests
    // -------------------------------------------------------------------------

    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::memory::MemorySourceConfig;

    /// Build a `RecordBatch` with `n` rows for the test schema (id=0..n, name="").
    fn make_batch(schema: &SchemaRef, n: i64) -> RecordBatch {
        let ids: Vec<i64> = (0..n).collect();
        let names: Vec<&str> = vec![""; n as usize];
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(datafusion::arrow::array::StringArray::from(names)),
            ],
        )
        .expect("valid RecordBatch")
    }

    /// Build a multi-partition `MemorySourceConfig` source with exact statistics.
    ///
    /// `rows_per_partition` controls how many rows land in each partition.
    fn memory_source(schema: &SchemaRef, rows_per_partition: &[i64]) -> Arc<dyn ExecutionPlan> {
        let partitions: Vec<Vec<RecordBatch>> = rows_per_partition
            .iter()
            .map(|&n| vec![make_batch(schema, n)])
            .collect();
        MemorySourceConfig::try_new_exec(&partitions, Arc::clone(schema), None)
            .expect("MemorySourceConfig")
    }

    /// Flip triggers: N=1000, skip=900, fetch=10.
    ///
    /// skip + fetch = 910 > 1000/2 = 500, and 1000 >= 910, so the flip
    /// should fire.  Expected new_skip = 1000 - 900 - 10 = 90.
    #[test]
    fn flip_triggers_for_large_offset() {
        let schema = test_schema();
        // Two partitions of 500 rows each → total = 1000, Precision::Exact.
        let source = memory_source(&schema, &[500, 500]);
        let plan = build_plan(source, &schema, 900, 10);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        // Top node must be the re-sort SortExec (restoring original order).
        let restore_sort = optimized
            .downcast_ref::<SortExec>()
            .expect("top should be SortExec (restore sort for flip optimization)");

        // Its child must be GlobalLimitExec with new_skip=90 and fetch=10.
        let inner_limit = restore_sort
            .input()
            .downcast_ref::<GlobalLimitExec>()
            .expect("child of restore sort should be GlobalLimitExec");
        assert_eq!(
            inner_limit.skip(),
            90,
            "new_skip should be total_rows - skip - fetch = 1000 - 900 - 10 = 90"
        );
        assert_eq!(inner_limit.fetch(), Some(10), "fetch should be unchanged");

        // The child of GlobalLimitExec must be SortPreservingMergeExec with fetch=100.
        let merge = inner_limit
            .input()
            .downcast_ref::<SortPreservingMergeExec>()
            .expect("child of inner limit should be SortPreservingMergeExec");
        assert_eq!(
            merge.fetch(),
            Some(100),
            "merge fetch should be new_skip + fetch = 90 + 10 = 100"
        );
    }

    /// Flip does NOT trigger when the offset is small.
    ///
    /// N=1000, skip=100, fetch=10 → 110 ≤ 500 → Phase 1 rewrite only.
    #[test]
    fn flip_does_not_trigger_for_small_offset() {
        let schema = test_schema();
        let source = memory_source(&schema, &[500, 500]);
        let plan = build_plan(source, &schema, 100, 10);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        // Top node should be GlobalLimitExec (Phase 1, no flip).
        assert!(
            optimized.downcast_ref::<GlobalLimitExec>().is_some(),
            "top should be GlobalLimitExec when flip does not trigger"
        );
    }

    /// Flip does NOT trigger when the query window is out of bounds.
    ///
    /// `PlaceholderRowExec` returns `Precision::Exact(4)` (1 row per partition ×
    /// 4 partitions).  skip=900, fetch=10 → end=910.  The in-bounds guard
    /// `total_rows >= end` (4 >= 910) fires and the flip is skipped.
    #[test]
    fn flip_does_not_trigger_when_query_is_out_of_bounds() {
        let schema = test_schema();
        // PlaceholderRowExec has 1 row per partition → total = 4 (Precision::Exact).
        // The in-bounds guard (total_rows=4 >= end=910) fails, so no flip.
        let source = multi_partition_source(&schema, 4);
        let plan = build_plan(source, &schema, 900, 10);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        // Top node should be GlobalLimitExec (Phase 1, no flip).
        assert!(
            optimized.downcast_ref::<GlobalLimitExec>().is_some(),
            "top should be GlobalLimitExec when query is out of bounds"
        );
    }

    /// Flip does NOT trigger at the exact midpoint.
    ///
    /// N=100, skip=40, fetch=10 → end=50 = 100/2 → NOT strictly greater, so
    /// the flip condition `end > half` is false.
    #[test]
    fn flip_does_not_trigger_at_exact_midpoint() {
        let schema = test_schema();
        let source = memory_source(&schema, &[50, 50]);
        let plan = build_plan(source, &schema, 40, 10);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        // Top node should be GlobalLimitExec (Phase 1, no flip).
        assert!(
            optimized.downcast_ref::<GlobalLimitExec>().is_some(),
            "top should be GlobalLimitExec at exact midpoint (flip not triggered)"
        );
    }

    /// A minimal `ExecutionPlan` wrapper that overrides statistics to return unknown
    /// num_rows, forcing the flip optimization to fall back to Phase 1.
    #[derive(Debug)]
    struct UnknownStatsExec {
        inner: Arc<dyn ExecutionPlan>,
    }

    impl UnknownStatsExec {
        fn new(inner: Arc<dyn ExecutionPlan>) -> Arc<Self> {
            Arc::new(Self { inner })
        }
    }

    impl datafusion::physical_plan::DisplayAs for UnknownStatsExec {
        fn fmt_as(
            &self,
            _t: datafusion::physical_plan::DisplayFormatType,
            f: &mut std::fmt::Formatter<'_>,
        ) -> std::fmt::Result {
            write!(f, "UnknownStatsExec")
        }
    }

    impl ExecutionPlan for UnknownStatsExec {
        fn name(&self) -> &str {
            "UnknownStatsExec"
        }

        fn apply_expressions(
            &self,
            f: &mut dyn FnMut(
                &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            )
                -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
            self.inner.apply_expressions(f)
        }

        fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
            self.inner.properties()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            self.inner.children()
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            let new_inner = Arc::clone(&self.inner).replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            Ok(Arc::new(Self { inner: new_inner }))
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<datafusion::execution::TaskContext>,
        ) -> datafusion::common::Result<datafusion::physical_plan::SendableRecordBatchStream>
        {
            self.inner.execute(partition, context)
        }

        fn partition_statistics(
            &self,
            _partition: Option<usize>,
        ) -> datafusion::common::Result<Arc<datafusion::common::Statistics>> {
            Ok(Arc::new(datafusion::common::Statistics::new_unknown(
                &self.schema(),
            )))
        }
    }

    /// Flip does NOT trigger when the source returns unknown statistics.
    ///
    /// `UnknownStatsExec` wraps a 1000-row source but reports `Precision::Absent`
    /// for num_rows, so the `Precision::Exact` guard fires and the flip falls back
    /// to Phase 1 even though skip+fetch (910) is in the back half.
    #[test]
    fn flip_does_not_trigger_without_exact_statistics() {
        let schema = test_schema();
        // A source with 1000 rows, but wrapped to report unknown statistics.
        // skip=900, fetch=10 → end=910 > 1000/2=500 — flip WOULD trigger if
        // stats were exact.  But UnknownStatsExec returns Precision::Absent, so
        // the flip falls back to Phase 1.
        let inner = memory_source(&schema, &[500, 500]);
        let source = UnknownStatsExec::new(inner);
        let plan = build_plan(source, &schema, 900, 10);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown.optimize(plan, &config).expect("optimize");

        // Top node should be GlobalLimitExec (Phase 1, no flip).
        assert!(
            optimized.downcast_ref::<GlobalLimitExec>().is_some(),
            "top should be GlobalLimitExec when statistics are not exact"
        );
    }

    /// Flip result correctness: both the Phase 1 plan and the flip plan must
    /// return the same set of rows for a large-offset query.
    #[tokio::test]
    async fn flip_result_correctness() {
        use datafusion::arrow::array::Array;
        use datafusion::execution::TaskContext;

        let schema = test_schema();

        // 100 rows in a single partition (total = 100, Precision::Exact).
        // We use a single partition to avoid CoalescePartitionsExec being
        // introduced by the optimizer on the Phase-1 branch — we are testing
        // result equivalence, not plan shape.  But we need >1 partition to
        // trigger the Phase 1 rewrite, so we split into two partitions of 50.
        let source = memory_source(&schema, &[50, 50]);

        // skip=80, fetch=10 → end=90 > 50 → flip triggers (new_skip=10).
        let plan = build_plan(Arc::clone(&source), &schema, 80, 10);

        let config = ConfigOptions::default();
        let optimized = TopKPushdown
            .optimize(plan, &config)
            .expect("optimize should succeed");

        // Verify the flip did trigger (top node is SortExec, not GlobalLimitExec).
        assert!(
            optimized.downcast_ref::<SortExec>().is_some(),
            "flip should have triggered for skip=80, fetch=10 over 100 rows"
        );

        // Execute the optimized (flipped) plan and collect results.
        let ctx = Arc::new(TaskContext::default());
        let batches = datafusion::physical_plan::collect(optimized, ctx)
            .await
            .expect("execution should succeed");

        // The result must contain exactly `fetch` rows.
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            total_rows, 10,
            "flip plan should return exactly fetch=10 rows"
        );

        // Each id value must be in the expected range [80, 90).
        // The source has ids 0..50 in partition 1 and 0..50 in partition 2;
        // sorted globally ASC, the 80th row (0-indexed) is id=80 after the
        // union, but since both partitions contain ids 0..50, the merged
        // sorted stream produces ids 0,0,1,1,2,2,... so rows 80..90 are ids
        // 40,40,41,41,42,42,43,43,44,44.
        // We validate that every id falls in [40, 45) — a tighter check than
        // just "10 rows" but still robust to exact ordering details.
        for batch in &batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("column 0 should be Int64Array");
            for id in ids.values() {
                assert!(
                    (40..=44).contains(id),
                    "id={id} is outside expected range [40,44] for skip=80 over 100 duplicate rows"
                );
            }
        }
    }
}
