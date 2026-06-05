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

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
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
/// # Rewrite
///
/// ```text
/// GlobalLimitExec(skip, fetch)
///   → SortPreservingMergeExec(sort_keys, fetch=Some(skip+fetch))
///     → SortExec(sort_keys, fetch=Some(skip+fetch)) [per-partition]
///       → child (preserves partitioning)
/// ```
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
            return rewritten.with_new_children(new_children);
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

        plan.with_new_children(new_children)
    }

    /// Attempt to match the pattern and produce the rewritten plan.
    ///
    /// Returns `None` if the pattern does not match at this node.
    fn try_rewrite(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        // Step 1: Match GlobalLimitExec at the top.
        let limit = plan.as_any().downcast_ref::<GlobalLimitExec>()?;

        // Must have a finite fetch (LIMIT clause present).
        let fetch = limit.fetch()?;
        let skip = limit.skip();

        // Step 2: Match SortExec as the child of GlobalLimitExec.
        let limit_child = limit.input();
        let sort = limit_child.as_any().downcast_ref::<SortExec>()?;

        // Only rewrite if the sort has no pre-existing fetch limit.
        if sort.fetch().is_some() {
            return None;
        }

        // Step 3: Match CoalescePartitionsExec as the child of SortExec.
        let sort_child = sort.input();
        let coalesce = sort_child
            .as_any()
            .downcast_ref::<CoalescePartitionsExec>()?;

        // Step 4: The child of CoalescePartitionsExec must have > 1 partition.
        let coalesce_child = coalesce.input();
        let partition_count = coalesce_child.output_partitioning().partition_count();

        if partition_count <= 1 {
            return None;
        }

        // Step 5: Build the rewritten plan.
        let total_fetch = skip.saturating_add(fetch);
        let sort_keys = sort.expr().clone();

        // Per-partition SortExec with fetch limit, preserving partitioning.
        let new_sort = SortExec::new(sort_keys.clone(), Arc::clone(coalesce_child))
            .with_preserve_partitioning(true)
            .with_fetch(Some(total_fetch));

        // SortPreservingMergeExec for k-way merge of pre-sorted streams.
        let merge = SortPreservingMergeExec::new(sort_keys, Arc::new(new_sort))
            .with_fetch(Some(total_fetch));

        // Keep the GlobalLimitExec on top to enforce the final skip + fetch.
        let new_limit = GlobalLimitExec::new(Arc::new(merge), skip, Some(fetch));

        tracing::debug!(
            skip,
            fetch,
            total_fetch,
            partition_count,
            "TopK pushdown: rewrote sort+limit to per-partition sort with merge"
        );

        Some(Arc::new(new_limit))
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
            .as_any()
            .downcast_ref::<GlobalLimitExec>()
            .expect("top should be GlobalLimitExec");
        assert_eq!(limit.skip(), 0);
        assert_eq!(limit.fetch(), Some(10));

        // Child should be SortPreservingMergeExec with fetch=10.
        let merge = limit
            .input()
            .as_any()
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
            .as_any()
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
            .as_any()
            .downcast_ref::<GlobalLimitExec>()
            .expect("top should be GlobalLimitExec");
        assert_eq!(limit.skip(), 5);
        assert_eq!(limit.fetch(), Some(10));

        let merge = limit
            .input()
            .as_any()
            .downcast_ref::<SortPreservingMergeExec>()
            .expect("child of limit should be SortPreservingMergeExec");
        assert_eq!(
            merge.fetch(),
            Some(15),
            "merge fetch should be skip + fetch = 5 + 10 = 15"
        );

        let sort = merge
            .input()
            .as_any()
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
            optimized
                .as_any()
                .downcast_ref::<GlobalLimitExec>()
                .is_some(),
            "top should be GlobalLimitExec"
        );
        let limit = optimized
            .as_any()
            .downcast_ref::<GlobalLimitExec>()
            .expect("GlobalLimitExec");
        // The child should still be SortExec (not SortPreservingMergeExec).
        assert!(
            limit.input().as_any().downcast_ref::<SortExec>().is_some(),
            "child of limit should still be SortExec (no rewrite for single partition)"
        );
        assert!(
            limit
                .input()
                .as_any()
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
            .as_any()
            .downcast_ref::<GlobalLimitExec>()
            .expect("top should be GlobalLimitExec");
        assert!(
            limit
                .input()
                .as_any()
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
            .as_any()
            .downcast_ref::<GlobalLimitExec>()
            .expect("top should be GlobalLimitExec");
        assert!(
            limit
                .input()
                .as_any()
                .downcast_ref::<SortPreservingMergeExec>()
                .is_none(),
            "SortPreservingMergeExec should NOT appear when sort already has fetch"
        );
    }
}
