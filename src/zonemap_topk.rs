// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Zone-map top-N segment pruning physical optimizer rule.
//!
//! Matches `SortExec(fetch = Some(n))` over segment file scans and drops whole
//! segments that a zone-map (min/max + valid row count) proves cannot contain
//! any of the top-`n` rows for an `ORDER BY <col> LIMIT n` query — the general,
//! sound version of Pinot's `MinMaxValueBasedSelectionOrderByCombineOperator`.
//!
//! This is **plan-time file pruning**, the same class as FLA-124 (stats) and
//! FLA-128 (bloom). It removes `PartitionedFile`s from the scan's `file_groups`;
//! the unchanged `SortExec` / `SortPreservingMergeExec` above then run their
//! normal *parallel* top-K merge over the small surviving set. It does **not**
//! serialize execution (the reverted FLA-134 mistake) and it does **not**
//! fabricate an output ordering (the reverted FLA-126 sin).
//!
//! # Why match `SortExec`, not the scan
//!
//! `DataFusion` 53.1 hands `SegmentTable::scan` `limit = None` for `ORDER BY …
//! LIMIT` (the `Sort` blocks limit pushdown, and a `DESC` sort blocks it
//! further), and the scan has no sort key — so the scan itself cannot know it is
//! feeding a top-N. The physical `SortExec(fetch)` node is the first place the
//! `(sort column, direction, fetch)` triple is all known. This rule reads that
//! triple and prunes the scan beneath it.
//!
//! # Soundness
//!
//! The pruning math lives in [`crate::zonemap_prune::zone_map_topk_survivors`]
//! and is gated there (NULLs, incomparable stats, `fetch == 0` ⇒ keep all).
//! This rule adds the structural gates:
//!
//! * **No row-reducing predicate.** A `WHERE` leaves a `FilterExec` between the
//!   `SortExec` and the scan (filter pushdown is `Inexact`), so the scan's
//!   stored row count is only an upper bound on matching rows. The tree walk
//!   below descends **only** through row- and value-preserving nodes (unions,
//!   repartition, coalesce); any other node (a `FilterExec`, projection with a
//!   computed sort key, join, aggregate, nested sort) makes the walk bail and
//!   keep every segment.
//! * **Single plain-column sort key.** A composite or expression sort key is
//!   not pruned (we only have per-column zone maps).
//! * **Partial registry coverage is sound.** A file with no cached zone map is
//!   always kept and contributes zero displacing rows — so an incompletely
//!   warmed registry only prunes *less*, never wrongly.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;

use crate::zonemap_prune::{SegmentRange, ZoneMapRegistry, zone_map_topk_survivors};

/// Physical optimizer rule that prunes whole segments from an `ORDER BY <col>
/// LIMIT n` scan using cached zone maps. See the module docs.
#[derive(Debug)]
pub struct ZoneMapTopKPrune {
    registry: Arc<ZoneMapRegistry>,
}

impl ZoneMapTopKPrune {
    /// Build the rule over the shared, path-keyed zone-map registry populated by
    /// [`crate::table_provider::SegmentTable`]'s scan path.
    #[must_use]
    pub const fn new(registry: Arc<ZoneMapRegistry>) -> Self {
        Self { registry }
    }
}

impl PhysicalOptimizerRule for ZoneMapTopKPrune {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.rewrite(plan)
    }

    fn name(&self) -> &'static str {
        "zone_map_topk_prune"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl ZoneMapTopKPrune {
    /// Walk the plan top-down; at each `SortExec(fetch)` attempt to prune the
    /// scan beneath it, otherwise recurse into children.
    fn rewrite(&self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(sort) = plan.downcast_ref::<SortExec>()
            && let Some(new_input) = self.try_prune_sort(sort)?
        {
            // Swap the pruned scan subtree under the SAME SortExec, preserving
            // its fetch / sort keys / preserve_partitioning. `with_new_children`
            // recomputes the SortExec's (and, via the outer recursion, every
            // ancestor's) partitioning from the reduced file_groups.
            return plan.replace_children(
                vec![new_input],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            );
        }

        let children = plan.children();
        if children.is_empty() {
            return Ok(plan);
        }
        let new_children = children
            .into_iter()
            .map(|c| self.rewrite(Arc::clone(c)))
            .collect::<Result<Vec<_>>>()?;
        plan.replace_children(
            new_children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    /// Try to prune the segment scan under `sort`. Returns:
    /// * `Ok(Some(new_input))` — the rewritten scan subtree (pruning removed ≥1
    ///   segment),
    /// * `Ok(None)` — no pruning applies (gate failed, or nothing prunable).
    fn try_prune_sort(&self, sort: &SortExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(fetch) = sort.fetch() else {
            return Ok(None);
        };
        if fetch == 0 {
            return Ok(None);
        }

        // Single plain-column sort key only.
        let exprs = sort.expr();
        if exprs.len() != 1 {
            return Ok(None);
        }
        let sort_expr = &exprs[0];
        let Some(column) = sort_expr.expr.downcast_ref::<Column>() else {
            return Ok(None);
        };
        let column_name = column.name().to_string();
        let descending = sort_expr.options.descending;

        // Collect every segment file under the sort, bailing on any node that
        // could reduce rows or change the sort column's value.
        let mut files: Vec<String> = Vec::new();
        if !collect_scan_files(sort.input(), &mut files) {
            return Ok(None);
        }
        if files.len() <= 1 {
            return Ok(None);
        }

        // Build ranges for the files that have a cached zone map for this
        // column. Files without one are always kept (unknown ⇒ contribute zero
        // displacing rows); we run the math over the known subset only.
        let mut known_paths: Vec<&str> = Vec::new();
        let mut ranges: Vec<SegmentRange> = Vec::new();
        for path in &files {
            if let Some(zm) = self.registry.get(path)
                && let Some(range) = zm.range_for(&column_name)
            {
                known_paths.push(path);
                ranges.push(range);
            }
        }
        if ranges.len() <= 1 {
            // Nothing (or only one segment) has stats — no displacement possible.
            return Ok(None);
        }

        let survivors = zone_map_topk_survivors(&ranges, descending, fetch);

        // Keep set = every unknown-range file (always kept) ∪ the surviving
        // known files. Anything not in this set is provably displaced.
        let survivor_paths: HashSet<&str> = survivors.iter().map(|&i| known_paths[i]).collect();
        let known_set: HashSet<&str> = known_paths.iter().copied().collect();
        let keep: HashSet<&str> = files
            .iter()
            .map(String::as_str)
            .filter(|p| !known_set.contains(p) || survivor_paths.contains(p))
            .collect();

        if keep.len() == files.len() {
            // Nothing pruned — leave the plan untouched (no needless rebuild).
            return Ok(None);
        }

        let new_input = rewrite_scan_files(sort.input(), &keep)?;
        Ok(Some(new_input))
    }
}

/// Whether `plan` is a row- and value-preserving passthrough the walk may
/// descend through without affecting top-N soundness. A `RepartitionExec` or
/// `CoalescePartitionsExec` reshuffles rows but neither drops rows nor alters
/// the sort column; a `UnionExec` concatenates the immutable scan(s) with the
/// mutable in-memory partition.
fn is_prunable_passthrough(plan: &dyn ExecutionPlan) -> bool {
    plan.is::<UnionExec>() || plan.is::<RepartitionExec>() || plan.is::<CoalescePartitionsExec>()
}

/// Walk `plan`, collecting the object-store path of every file in every
/// `FileScanConfig` scan. Returns `false` (⇒ caller keeps all segments) on any
/// node that is neither a `DataSourceExec` nor a prunable passthrough — the
/// conservative bail that upholds the no-row-reducing-predicate gate.
fn collect_scan_files(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<String>) -> bool {
    if let Some(exec) = plan.downcast_ref::<DataSourceExec>() {
        // A file scan contributes its files; any other DataSource (e.g. the
        // mutable in-memory `MemorySourceConfig`) is a leaf we leave intact.
        if let Some(fsc) = exec.data_source().downcast_ref::<FileScanConfig>() {
            for group in &fsc.file_groups {
                for file in group.files() {
                    out.push(file.object_meta.location.as_ref().to_string());
                }
            }
        }
        return true;
    }

    if is_prunable_passthrough(plan.as_ref()) {
        return plan
            .children()
            .into_iter()
            .all(|child| collect_scan_files(child, out));
    }

    // Unknown / row-reducing node ⇒ bail.
    false
}

/// Rebuild `plan`, filtering every `FileScanConfig`'s `file_groups` to the files
/// in `keep`. Mirrors the node set accepted by [`collect_scan_files`], so it is
/// only ever called after that returned `true`.
fn rewrite_scan_files(
    plan: &Arc<dyn ExecutionPlan>,
    keep: &HashSet<&str>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(exec) = plan.downcast_ref::<DataSourceExec>() {
        let Some(fsc) = exec.data_source().downcast_ref::<FileScanConfig>() else {
            // Non-file DataSource (mutable partition) — keep as-is.
            return Ok(Arc::clone(plan));
        };

        // Clone the config (preserving preserve_order, output_ordering,
        // file_source, projection, limit, …) and filter its file_groups. Whole
        // kept/dropped groups keep their valid per-group statistics; a partially
        // kept group is rebuilt (its stale group stats dropped).
        let mut new_cfg = fsc.clone();
        new_cfg.file_groups = fsc
            .file_groups
            .iter()
            .filter_map(|group| {
                let kept: Vec<_> = group
                    .files()
                    .iter()
                    .filter(|f| keep.contains(f.object_meta.location.as_ref()))
                    .cloned()
                    .collect();
                match kept.len() {
                    0 => None,
                    n if n == group.files().len() => Some(group.clone()),
                    _ => Some(FileGroup::new(kept)),
                }
            })
            .collect();

        if new_cfg.file_groups.is_empty() {
            // Every file in this scan was displaced — emit an empty scan of the
            // same schema (correct in a union with the mutable partition).
            return Ok(Arc::new(EmptyExec::new(exec.schema())));
        }

        return Ok(DataSourceExec::from_data_source(new_cfg));
    }

    // Passthrough: rebuild with rewritten children.
    let new_children = plan
        .children()
        .into_iter()
        .map(|child| rewrite_scan_files(child, keep))
        .collect::<Result<Vec<_>>>()?;
    Arc::clone(plan).replace_children(
        new_children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}
