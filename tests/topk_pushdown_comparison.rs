//! FLA-195: does `FlareDB`'s `TopKPushdown` physical rule change any plan on
//! `DataFusion` 55.1?
//!
//! The design doc's Phase 0 question is "does `TopKPushdown` change any plan
//! today? It decides whether it is deleted in Phase 1 or 4." This file answers
//! it with evidence that stays reproducible:
//!
//! 1. For every `ORDER BY ... LIMIT` / `ORDER BY ... LIMIT ... OFFSET` shape
//!    the ticket names, plan the statement through two sessions that differ
//!    *only* in whether [`rust_olap::topk_pushdown::TopKPushdown`] is
//!    registered — both built by the shared production-mirroring session
//!    builder (`common::create_test_session`) over the same catalog and data
//!    directory — and assert the rendered physical plans are identical.
//! 2. Apply `TopKPushdown` directly to the `DataFusion`-only plan and assert the
//!    rule returns that plan text unchanged. This is the rule's own contract
//!    test against real plans: the two-session comparison in (1) could hide a
//!    rewrite whose output happens to render the same, while this asserts the
//!    rule itself does nothing, which is the claim the design doc records.
//! 3. Assert the plan really is a `DataFusion` Top-K (`SortExec: TopK(fetch=...)`),
//!    so the equality in (1) is not vacuous: `DataFusion`'s own `LimitPushdown`
//!    and `EnsureRequirements` have already produced the shape `FlareDB`'s rule
//!    exists to produce.
//!
//! `tests/topk_pushdown_benchmark.rs` carries the release-mode latency side of
//! the same question; it is `#[ignore]`d because it needs a quiet machine and a
//! multi-million-row fixture.
//!
//! ## Why the two-session comparison normalises two tokens
//!
//! Two things in a rendered plan are run-specific rather than plan-specific:
//!
//! - the local scan-lease path
//!   (`{tmp}/data/.flaredb-scan-leases/{pid}_{uuid}/{generation}.parquet`):
//!   the `{pid}_{uuid}` namespace directory changes per process. The
//!   `{generation}` basename is a hash over the source file's path, length,
//!   mtime and inode, so it is identical across two sessions over one fixture
//!   and stays in the comparison — a different segment cannot hide behind it.
//! - `DataSourceExec` file-group order, which comes from
//!   `SegmentTable::scan`'s `buffer_unordered` segment acquisition
//!   (`src/table_provider.rs`): the same session can render the groups in
//!   either order, so the group list is sorted before comparison.
//!
//! Both are removed by [`normalise_plan_text`], which has its own tests below.
//! Everything else — operator names, order, `fetch`/`skip`, sort expressions,
//! projections, predicates, file names — is compared verbatim, so a one-node
//! difference cannot be filtered away.

mod common;

use common::*;

use std::sync::Arc;

use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;

use rust_olap::topk_pushdown::TopKPushdown;

async fn physical_plan(ctx: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
    let df = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL parse failed for: {sql}\nerror: {e}"));
    df.create_physical_plan()
        .await
        .unwrap_or_else(|e| panic!("physical plan failed for: {sql}\nerror: {e}"))
}

/// A second session over the harness's own catalog and data directory with
/// `FlareDB`'s `TopKPushdown` omitted. Everything else — catalog, data files,
/// `default_session_config`, `StarTreeOptimizer`, the `SegmentQueryPlanner`
/// wiring, `OlapSchema`, the `DISTINCTCOUNTHLL` udaf and the pinned
/// `target_partitions` — comes from the one shared builder, so the only
/// difference between the returned session and `harness.ctx` is the rule
/// under test.
///
/// The harnesses used here register neither a range index nor a live mutable
/// segment, so the optional inputs the builder threads through are `None`
/// exactly as they are for `harness.ctx`; a future fixture that adds one must
/// pass them here too.
fn session_without_rule(h: &OptimizationTestHarness) -> SessionContext {
    let data_dir = h.tmp_dir.path().join("data");
    common::create_test_session(&h.catalog, &data_dir, None, None, None, false).0
}

/// Plan `sql` both ways and assert the rule changes nothing.
///
/// Returns the production plan text so callers can assert the Top-K shape on it.
async fn assert_rule_changes_nothing(h: &OptimizationTestHarness, sql: &str) -> String {
    let without = session_without_rule(h);
    let base_plan = physical_plan(&without, sql).await;
    let with_plan = physical_plan(&h.ctx, sql).await;

    let base_text = normalise_plan_text(&render_plan(base_plan.as_ref()));
    let with_text = normalise_plan_text(&render_plan(with_plan.as_ref()));

    assert_eq!(
        with_text, base_text,
        "TopKPushdown changed the physical plan for: {sql}"
    );

    // The rule's own contract against this plan: applied to the plan that
    // DataFusion alone produces it must return that plan unchanged. The same
    // `DataSourceExec` Arc is reused by the rule's child recursion, so its
    // file-group order is fixed here and an exact comparison is deterministic.
    let optimized = TopKPushdown
        .optimize(Arc::clone(&base_plan), &ConfigOptions::default())
        .expect("TopKPushdown.optimize should not fail");
    assert_eq!(
        render_plan(optimized.as_ref()),
        render_plan(base_plan.as_ref()),
        "TopKPushdown rewrote the DataFusion-only plan for: {sql}"
    );

    // Guard the comparison against becoming vacuous: DataFusion itself must
    // have converted the sort into a TopK, which is the shape the rule exists
    // to produce. If a future DataFusion stops doing that, this fails instead
    // of the equality quietly passing over two plain sorts.
    assert!(
        with_text.contains("TopK(fetch="),
        "expected DataFusion's own TopK sort for: {sql}\nplan:\n{with_text}"
    );

    with_text
}

// ---------------------------------------------------------------------------
// Plan-text normalisation (only the two run-specific tokens above)
// ---------------------------------------------------------------------------

/// Erase the run-specific parts of a rendered plan tree:
///
/// 1. replace `{…}/.flaredb-scan-leases/{pid}_{uuid}/` with `<LEASE_DIR>/`,
///    keeping the generation basename (the segment identity); and
/// 2. sort the file-group list of every `file_groups={N groups: [...]}`, whose
///    order is decided by concurrent segment acquisition.
fn normalise_plan_text(text: &str) -> String {
    text.lines()
        .map(|line| sort_file_groups(&normalise_lease_paths(line)))
        .collect::<Vec<_>>()
        .join("\n")
}

fn normalise_lease_paths(line: &str) -> String {
    const MARKER: &str = "/.flaredb-scan-leases/";
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(index) = rest.find(MARKER) {
        let head = &rest[..index];
        // The path token starts after the preceding `[` or `,` of the
        // `file_groups` list; dropping everything from there removes the temp
        // root along with the namespace directory. Separator spaces stay so
        // the list keeps its rendered shape.
        let mut cut = head.rfind(['[', ',']).map_or(0, |position| position + 1);
        while head.as_bytes().get(cut) == Some(&b' ') {
            cut += 1;
        }
        out.push_str(&head[..cut]);
        out.push_str("<LEASE_DIR>/");
        let after = &rest[index + MARKER.len()..];
        // Skip the `{pid}_{uuid}/` namespace directory; everything after it is
        // the stable generation basename.
        if let Some(slash) = after.find('/') {
            rest = &after[slash + 1..];
        } else {
            rest = after;
            break;
        }
    }
    out.push_str(rest);
    out
}

fn sort_file_groups(line: &str) -> String {
    const MARKER: &str = "file_groups={";
    let Some(start) = line.find(MARKER) else {
        return line.to_owned();
    };
    let body_start = start + MARKER.len();
    let Some(end_rel) = line[body_start..].find('}') else {
        return line.to_owned();
    };
    let body_end = body_start + end_rel;
    let body = &line[body_start..body_end];
    let Some(colon) = body.find(':') else {
        return line.to_owned();
    };
    let head = &body[..colon];
    let list = body[colon + 1..].trim();
    let mut groups = split_group_list(list);
    groups.sort();
    format!(
        "{}{head}: [{}]{}",
        &line[..body_start],
        groups.join(", "),
        &line[body_end..]
    )
}

/// Split `[[a], [b], …]` into its `[a]`, `[b]`, … members. Members contain no
/// brackets of their own, so a depth-1 split is exact.
fn split_group_list(list: &str) -> Vec<String> {
    let inner = list
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(list);
    let mut groups = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0_usize;
    for (index, ch) in inner.char_indices() {
        match ch {
            '[' => {
                if depth == 0 {
                    start = index;
                }
                depth += 1;
            }
            ']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    groups.push(inner[start..=index].to_owned());
                }
            }
            _ => {}
        }
    }
    if groups.is_empty() {
        vec![inner.to_owned()]
    } else {
        groups
    }
}

#[test]
fn normalisation_erases_only_run_specific_tokens() {
    // Lease path: temp root and namespace directory go, the generation stays.
    assert_eq!(
        normalise_lease_paths(
            "DataSourceExec: file_groups={1 groups: [[/tmp/T/.tmpabc/data/.flaredb-scan-leases/765_69e8-a710/0781dead.parquet]]}"
        ),
        "DataSourceExec: file_groups={1 groups: [[<LEASE_DIR>/0781dead.parquet]]}"
    );
    // Two files in one group keep their order: only the group list is sorted.
    assert_eq!(
        normalise_lease_paths(
            "file_groups={1 groups: [[/t/.flaredb-scan-leases/1_a/x.parquet, /t/.flaredb-scan-leases/1_a/y.parquet]]}"
        ),
        "file_groups={1 groups: [[<LEASE_DIR>/x.parquet, <LEASE_DIR>/y.parquet]]}"
    );
    // File groups: the group list is sorted, members keep their own order.
    assert_eq!(
        sort_file_groups("DataSourceExec: file_groups={2 groups: [[b], [a]]}, projection=[name]"),
        "DataSourceExec: file_groups={2 groups: [[a], [b]]}, projection=[name]"
    );
    // A count mismatch would be a plan difference and is preserved verbatim.
    assert_eq!(
        sort_file_groups("DataSourceExec: file_groups={1 groups: [[a]]}"),
        "DataSourceExec: file_groups={1 groups: [[a]]}"
    );
    // Lines without file groups pass through untouched.
    assert_eq!(
        sort_file_groups("SortExec: TopK(fetch=3), expr=[value@1 ASC NULLS LAST]"),
        "SortExec: TopK(fetch=3), expr=[value@1 ASC NULLS LAST]"
    );
    assert_eq!(split_group_list("[[a], [b, c]]"), vec!["[a]", "[b, c]"]);
}

// ---------------------------------------------------------------------------
// Corpus
// ---------------------------------------------------------------------------

/// The `ORDER BY ... LIMIT` / `LIMIT ... OFFSET` shapes the ticket names, for
/// a table called `topk` with `name`/`value` columns: ascending and
/// descending, unfiltered and filtered, a small offset, and a back-half offset
/// (the offset that makes the rule's "flip" branch a candidate).
const TOPK_SHAPES: &[&str] = &[
    "SELECT name, value FROM topk ORDER BY value ASC LIMIT 3",
    "SELECT name, value FROM topk ORDER BY value DESC LIMIT 3",
    "SELECT name, value FROM topk WHERE value > 20 ORDER BY value ASC LIMIT 3",
    "SELECT name, value FROM topk WHERE value > 20 ORDER BY value DESC LIMIT 3",
    "SELECT name, value FROM topk ORDER BY value ASC LIMIT 3 OFFSET 1",
    "SELECT name, value FROM topk ORDER BY value ASC LIMIT 3 OFFSET 6",
    "SELECT name, value FROM topk WHERE value > 20 ORDER BY value DESC LIMIT 2 OFFSET 5",
    "SELECT name FROM topk ORDER BY name ASC, value DESC LIMIT 3",
];

/// Single-segment table: one Parquet file, so the rule's `partition_count > 1`
/// guard could never hold. Included because the ticket asks for single- and
/// multi-segment fixtures, and a difference here would point somewhere other
/// than the multi-partition merge rewrite.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_segment_shapes_are_unchanged() {
    let h = OptimizationTestHarness::builder()
        .table("topk", TOPK_CSV_SEG1)
        .build()
        .await;
    for sql in TOPK_SHAPES {
        let plan = assert_rule_changes_nothing(&h, sql).await;
        assert!(
            plan.contains("file_groups={1 group:"),
            "expected a single-segment scan plan for: {sql}\nplan:\n{plan}"
        );
    }
}

/// The fixture the query-path suite already uses for Top-K: two segments, so
/// the `DataFusion` plan reaches the multi-partition sort the rule targets
/// (`SortPreservingMergeExec` over a per-partition `SortExec(TopK)`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_segment_shapes_are_unchanged() {
    let h = build_topk_harness().await;
    for sql in TOPK_SHAPES {
        let plan = assert_rule_changes_nothing(&h, sql).await;
        // Multi-partition fixture: the global sort must be a merge of
        // per-partition TopK sorts, which is exactly the cascade the rule's
        // docs say it builds by hand.
        assert!(
            plan.contains("SortPreservingMergeExec"),
            "expected a sort-preserving merge for the multi-segment plan: {sql}\nplan:\n{plan}"
        );
    }
}

/// The back-half offset on the multi-segment fixture: the rule's "flip" branch
/// (reverse the sort, read from the far end, re-sort the small result) is only
/// considered when `skip + fetch > total_rows / 2`. `LIMIT 3 OFFSET 6` over the
/// fixture's 10 rows is that case (6 + 3 = 9 > 5).
///
/// The flip output would be a bare `SortExec: expr=[...]` — the restore sort,
/// a `SortExec` with no fetch — wrapped around a `GlobalLimitExec` over a merge
/// of the flipped ordering. `DataFusion` has no flip rewrite, so the absence of
/// that restore sort is what proves the branch did not fire.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn back_half_offset_is_unchanged() {
    let h = build_topk_harness().await;
    let sql = "SELECT name, value FROM topk ORDER BY value ASC LIMIT 3 OFFSET 6";
    let plan = assert_rule_changes_nothing(&h, sql).await;

    assert!(
        !plan
            .lines()
            .any(|line| line.trim_start().starts_with("SortExec: expr=[")),
        "found the flip branch's restore sort above the flipped plan: {sql}\nplan:\n{plan}"
    );
    assert!(
        plan.starts_with("GlobalLimitExec"),
        "expected the offset to be enforced by a GlobalLimitExec: {sql}\nplan:\n{plan}"
    );
}

/// A production-shaped aggregate Top-K: `GROUP BY ... ORDER BY count DESC
/// LIMIT`, planned through the star-tree `SegmentQuery` path on the
/// multi-segment clickstream fixture. The aggregate makes the plan a
/// `SortExec(TopK)` over a `CooperativeExec`-wrapped `SegmentQueryExec`; the
/// rule's pattern (`GlobalLimitExec -> SortExec -> CoalescePartitionsExec`) is
/// absent, and this is the dashboard query shape the rule was written for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn star_tree_grouped_topk_is_unchanged() {
    let h = build_clickstream_multi_segment_harness().await;
    let sql = "SELECT country, COUNT(*) AS c FROM t GROUP BY country ORDER BY c DESC LIMIT 2";
    let plan = assert_rule_changes_nothing(&h, sql).await;
    assert!(
        plan.contains("SegmentQueryExec"),
        "expected the star-tree index path for: {sql}\nplan:\n{plan}"
    );
}

/// The rule's pattern never appears in a finished `DataFusion` 55.1 plan: count
/// the exact node sequence `GlobalLimitExec -> SortExec(fetch=None) ->
/// CoalescePartitionsExec` in every shape's plan. `DataFusion`'s built-in
/// `EnsureRequirements` turns coalesce-then-sort into sort-then-merge and
/// `LimitPushdown` gives the sort its `fetch` before `FlareDB`'s rule runs, so
/// no shape presents the input the rule matches.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rule_pattern_is_absent_from_datafusion_plans() {
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::sorts::sort::SortExec;

    let h = build_topk_harness().await;
    let without = session_without_rule(&h);
    for sql in TOPK_SHAPES {
        let plan = physical_plan(&without, sql).await;

        let mut matches = 0_usize;
        let mut stack = vec![Arc::clone(&plan)];
        while let Some(node) = stack.pop() {
            if let Some(limit) = node.downcast_ref::<GlobalLimitExec>()
                && let Some(sort) = limit.input().downcast_ref::<SortExec>()
                && sort.fetch().is_none()
                && sort.input().is::<CoalescePartitionsExec>()
            {
                matches += 1;
            }
            stack.extend(node.children().into_iter().map(Arc::clone));
        }
        assert_eq!(
            matches,
            0,
            "the rule's trigger pattern is present for: {sql}\nplan:\n{}",
            render_plan(plan.as_ref())
        );
    }
}

/// Sanity: the two sessions really do differ in their registered physical
/// rules, so an equality result above cannot mean "the builder ignored the
/// flag". Rule names come from `PhysicalOptimizerRule::name`; only
/// `TopKPushdown` uses `"topk_pushdown"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn twin_sessions_differ_only_in_the_rule() {
    let h = OptimizationTestHarness::builder()
        .table("topk", TOPK_CSV_SEG1)
        .build()
        .await;
    let without = session_without_rule(&h);

    let with_state = h.ctx.state();
    let without_state = without.state();
    let with_rules: Vec<&str> = with_state
        .physical_optimizers()
        .iter()
        .map(|rule| rule.name())
        .collect();
    let without_rules: Vec<&str> = without_state
        .physical_optimizers()
        .iter()
        .map(|rule| rule.name())
        .collect();

    assert!(
        with_rules.contains(&"topk_pushdown"),
        "the production session is missing TopKPushdown: {with_rules:?}"
    );
    assert!(
        !without_rules.contains(&"topk_pushdown"),
        "the comparison session still has TopKPushdown: {without_rules:?}"
    );
    let stripped: Vec<&str> = with_rules
        .iter()
        .copied()
        .filter(|name| *name != "topk_pushdown")
        .collect();
    assert_eq!(
        stripped, without_rules,
        "the two sessions differ in more than TopKPushdown"
    );
}

/// Sensitivity guard: the equality above must not be passing because the rule
/// is inert. Hand-build the exact cascade the rule documents as its input
/// (`GlobalLimitExec -> SortExec(fetch=None) -> CoalescePartitionsExec` ->
/// multi-partition child) and assert the rule still rewrites it into the
/// per-partition `TopK` + merge cascade.
///
/// What the rule produces here is node-for-node the plan `DataFusion`'s own
/// `EnsureRequirements`/`LimitPushdown` already produce for the real
/// statements above — which is the finding: the rule is not broken, it is
/// simply never handed its input any more.
#[test]
fn rule_still_fires_when_its_pattern_is_present() {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::col as phys_col;
    use datafusion::physical_expr_common::sort_expr::LexOrdering;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::union::UnionExec;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let partitions: Vec<Arc<dyn ExecutionPlan>> = (0..4)
        .map(|_| Arc::new(PlaceholderRowExec::new(Arc::clone(&schema))) as _)
        .collect();
    let source: Arc<dyn ExecutionPlan> =
        UnionExec::try_new(partitions).expect("multi-partition source");
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(
        phys_col("id", &schema).expect("id column"),
    )])
    .expect("non-empty ordering");
    let plan: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(
        Arc::new(SortExec::new(
            ordering,
            Arc::new(CoalescePartitionsExec::new(source)),
        )),
        0,
        Some(10),
    ));

    let rewritten = TopKPushdown
        .optimize(plan, &ConfigOptions::default())
        .expect("TopKPushdown.optimize should not fail");
    let text = render_plan(rewritten.as_ref());

    assert!(
        text.contains("SortPreservingMergeExec"),
        "the rule stopped rewriting its documented pattern:\n{text}"
    );
    assert!(
        text.lines()
            .any(|line| line.trim_start().starts_with("SortExec: TopK(fetch=10)")),
        "expected the per-partition TopK sort in the rewrite:\n{text}"
    );
}
