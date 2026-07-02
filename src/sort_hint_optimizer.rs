// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-131: threads `ORDER BY` direction into [`SegmentTable`] scans.
//!
//! Matches `ORDER BY <sorted_column> [ASC|DESC] LIMIT N` and lets the scan
//! order file groups newest-first (or oldest-first) instead of insertion
//! order.
//!
//! **Why this exists**: on the live M3 stack, `/events` runs `ORDER BY
//! event_time DESC LIMIT N` cold in 11-21s because
//! `SortPreservingMergeExec` reads every surviving segment (191 of 204,
//! verified live) — insertion order gives it no way to know which segments
//! hold the newest rows, so it cannot early-terminate. Ordering file groups
//! newest-first lets the merge stop after the first segment or two.
//!
//! **Why a logical-plan rewrite, not a scan-time API**: `TableProvider::scan`
//! (`ScanArgs` in both `DataFusion` 53.1 and 54.0) has no ordering field to
//! read the requested sort direction from. `Sort`, however, is a first-class
//! logical plan node visible to any `OptimizerRule` *before* physical
//! planning ever calls `scan()`. This rule matches `Sort(TableScan,
//! fetch=Some(_))` where the sort key is the scanned table's declared
//! `sorted_column`, downcasts the `TableScan`'s `DefaultTableSource` back to
//! the concrete `SegmentTable` (via
//! `datafusion::logical_expr::source_as_provider`), clones it with a
//! direction hint attached, and rewraps the `TableScan` with the new source.
//! `SegmentTable::scan` then reads the hint (if present) off the cloned
//! struct — no `DataFusion` API change required.
//!
//! **The `Sort -> Projection -> Filter -> TableScan` shape**: `SegmentTable`
//! declares `Inexact` filter pushdown (row-group/page stats prune
//! approximately, so `DataFusion` must still apply the predicate above the
//! scan for correctness), and a `SELECT <cols>` query keeps an explicit
//! `Projection` node even after column pruning is pushed into
//! `TableScan.projection`. Confirmed via `EXPLAIN` for the real `/events`
//! shape: `WHERE tenant_id = '...' ORDER BY event_time DESC LIMIT N` produces
//! `Sort(Projection(Filter(TableScan)))`, NOT a bare `Sort(TableScan)` — this
//! rule descends through a `Filter`/pure-column-`Projection` chain (see
//! [`SortHintOptimizer::rewrite_chain`]) to reach the scan, or it would only
//! ever fire for `SELECT * FROM t ORDER BY ...` with no `WHERE` clause and
//! silently miss the exact case FLA-131 was written for.
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::Transformed;
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::logical_expr::logical_plan::Sort;
use datafusion::logical_expr::{Expr, Filter, LogicalPlan, Projection, TableScan, TableSource};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

use crate::table_provider::SegmentTable;

/// Optimizer rule: threads `ORDER BY <sorted_column> DESC/ASC LIMIT N`
/// direction into a `SegmentTable` scan so file groups can be ordered
/// newest-first (or oldest-first) instead of insertion order.
#[derive(Debug, Default)]
pub struct SortHintOptimizer;

impl SortHintOptimizer {
    /// Downcast `scan.source` to a `SegmentTable`, confirm `sort_col_name`
    /// matches its declared `sorted_column`, and return a new `TableScan`
    /// over a clone of that table with the direction hint attached. Returns
    /// `None` when the source isn't a `SegmentTable` or the column doesn't
    /// match — callers must leave the plan untouched in that case, never
    /// fabricate a hint.
    fn hinted_scan(scan: &TableScan, sort_col_name: &str, descending: bool) -> Option<TableScan> {
        let provider = source_as_provider(&scan.source).ok()?;
        let segment_table = provider.as_any().downcast_ref::<SegmentTable>()?;

        // Only fire when the sort key IS the table's declared sorted_column —
        // ordering file groups by any other column would be meaningless.
        if segment_table.sorted_column_name() != Some(sort_col_name) {
            return None;
        }

        let hinted_table = segment_table
            .clone()
            .with_sort_direction_hint(Some(descending));
        let new_source: Arc<dyn TableSource> = provider_as_source(Arc::new(hinted_table));

        Some(TableScan {
            table_name: scan.table_name.clone(),
            source: new_source,
            projection: scan.projection.clone(),
            projected_schema: scan.projected_schema.clone(),
            filters: scan.filters.clone(),
            fetch: scan.fetch,
        })
    }

    /// Descend through the `Filter`/pure-column-`Projection` chain between
    /// `Sort` and the `TableScan` it orders, replacing the scan with a
    /// hinted clone and rebuilding the chain on the way back up.
    ///
    /// Deliberately bounded to two node kinds, not a generic
    /// `LogicalPlan::inputs()` walk over any single-input node:
    /// - `Filter`: a predicate never changes which column `sort_col_name`
    ///   refers to, so it's always safe to chase through.
    /// - `Projection`, but ONLY when every expression is a plain `Column`
    ///   reference (no aliasing, no computed expressions) — an aliasing
    ///   projection (`SELECT ts AS event_time`) would make `sort_col_name`
    ///   refer to a DIFFERENT column once past this node, and blindly
    ///   matching on name alone could silently attach a hint for the wrong
    ///   column.
    ///
    /// Anything else (`Aggregate`, `Join`, a computed `Projection`, …) stops
    /// the descent and returns `None` — those change row semantics in ways
    /// this rule does not reason about, so we leave the plan untouched
    /// rather than guess.
    fn rewrite_chain(
        plan: &LogicalPlan,
        sort_col_name: &str,
        descending: bool,
    ) -> Option<LogicalPlan> {
        match plan {
            LogicalPlan::TableScan(scan) => {
                let new_scan = Self::hinted_scan(scan, sort_col_name, descending)?;
                Some(LogicalPlan::TableScan(new_scan))
            }
            LogicalPlan::Filter(filter) => {
                let new_input = Self::rewrite_chain(&filter.input, sort_col_name, descending)?;
                Filter::try_new(filter.predicate.clone(), Arc::new(new_input))
                    .ok()
                    .map(LogicalPlan::Filter)
            }
            LogicalPlan::Projection(projection) => {
                if !projection.expr.iter().all(|e| matches!(e, Expr::Column(_))) {
                    return None;
                }
                let new_input = Self::rewrite_chain(&projection.input, sort_col_name, descending)?;
                Projection::try_new(projection.expr.clone(), Arc::new(new_input))
                    .ok()
                    .map(LogicalPlan::Projection)
            }
            _ => None,
        }
    }
}

impl OptimizerRule for SortHintOptimizer {
    fn name(&self) -> &'static str {
        "sort_hint_optimizer"
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Sort(ref sort) = plan else {
            return Ok(Transformed::no(plan));
        };

        // Only rewrite bounded sorts (ORDER BY ... LIMIT N) — an unbounded
        // sort has to read every row anyway, so file ordering can't help.
        let Some(_fetch) = sort.fetch else {
            return Ok(Transformed::no(plan));
        };

        // Match a single sort key that is a plain column reference.
        let [sort_expr] = sort.expr.as_slice() else {
            return Ok(Transformed::no(plan));
        };
        let Expr::Column(ref sort_col) = sort_expr.expr else {
            return Ok(Transformed::no(plan));
        };
        let descending = !sort_expr.asc;

        let Some(new_sort_input) =
            Self::rewrite_chain(sort.input.as_ref(), &sort_col.name, descending)
        else {
            return Ok(Transformed::no(plan));
        };

        let new_sort = Sort {
            expr: sort.expr.clone(),
            input: Arc::new(new_sort_input),
            fetch: sort.fetch,
        };

        Ok(Transformed::yes(LogicalPlan::Sort(new_sort)))
    }
}
