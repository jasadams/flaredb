//! Shared integration-test fixtures (FLA-194, FLA-201).
//!
//! Fixture builders, the optimization test harness, and shared CSV/schema
//! data moved here from `query_path_e2e.rs` so `plan_baseline.rs` can
//! snapshot physical plans over exactly the fixtures the query-path
//! contract tests exercise, without copying a second harness. Each test
//! crate includes this module with `use crate::common;`.
//!
//! # Plan snapshots (FLA-201)
//!
//! Every statement a test plans or executes through
//! [`OptimizationTestHarness`] — `physical_plan`, `query_path`, the
//! `assert_*` methods, and `execute_sql` — records an insta snapshot of its
//! normalised physical plan on the spot, so the query-path contract cannot
//! grow a statement without a plan guard. insta's file name is the running
//! test (from the test thread's name) plus a sequence number, so loops and
//! generated SQL are covered without a hand-written name list:
//!
//! ```text
//! query_path_e2e__index_total_sum__1.snap
//! query_path_e2e__fla93_exclusive_lower_bound_mid_granule__2.snap
//! ```
//!
//! Statements a test plans through a bespoke path the harness cannot reach
//! (a plan captured before an append, a directly built physical planner, or a
//! plain `SessionContext` ground-truth oracle) are recorded
//! with [`record_plan`], which uses the same rendering, filters, naming, and
//! per-test sequence as the harness.
//!
//! Every planning call takes the next sequence number in call order, with no
//! dedupe: a test that plans the same statement more than once (for example
//! over several column shapes in one loop) gets one snapshot per call, so a
//! later plan that collapses onto an earlier one changes the snapshot it
//! lands on instead of being skipped.
//!
//! `tests/integration/plan_baseline.rs` keeps the FLA-194 named snapshots for the cases
//! `query_path_e2e.rs` does not exercise; it plans through
//! [`OptimizationTestHarness::plan_unrecorded`] so those cases keep one
//! named guard each rather than an extra harness snapshot.
//!
//! The module exposes a fixture superset; individual test modules use only what
//! they need (hence `allow(dead_code)`).

#![allow(dead_code, reason = "not every module uses every fixture")]

pub mod fla264;
pub mod iceberg_rest_stack;
pub mod pyiceberg_interop;
pub mod step_catalog;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, RwLock};

use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use flaredb_engine::column_cache::DecodedColumnCache;
use flaredb_engine::parquet_segment::ParquetSegment;
use flaredb_engine::segment_query::{AggFunction, AggregationRequest};
use flaredb_engine::table_provider::FlareTable;

use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::*;
use tempfile::TempDir;

use flaredb_engine::catalog::Catalog;
use flaredb_engine::file_load::load_file;
use flaredb_engine::index_state::SidecarKind;
use flaredb_engine::ingestion::mutable_segment::MutableSegment;
use flaredb_engine::ingestion::transform::{
    TransformConfig, TransformExpression, TransformFunction,
};
use flaredb_engine::query_exec::MutableSegmentsRegistry;
use flaredb_engine::query_path::{QueryPath, QueryPathInfo, extract_query_path};
use flaredb_engine::schema_provider::OlapSchema;
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

// ---------------------------------------------------------------------------
// Plan rendering, normalisation, and snapshots (FLA-194, FLA-201)
// ---------------------------------------------------------------------------

/// The only run-specific text a rendered plan can contain: a local Iceberg
/// data file under the test warehouse
/// (`{tmp}/data/warehouse/{catalog}/{table}/data/{write-id}-{count}.parquet`).
/// The temp directory and the write id change on every run and machine, so the
/// whole token becomes a placeholder. The S3-backed segment path
/// (`tables/{table}/{segment_id}/data.parquet`) is deterministic and passes
/// through untouched, so a pruning change that scans the wrong segment shows
/// up in the diff.
const LOCAL_SCAN_PATH_FILTER: &str = r"[^\s\[\],]*/warehouse/[^\s\[\],]*\.parquet";
const SCAN_FILE_PLACEHOLDER: &str = "<SCAN_FILE>";

/// The write id in an Iceberg data file name
/// (`…/{warehouse}/{catalog}/{table}/data/{write-id}-{count}.parquet`), which
/// every write makes fresh. Outside a local test path (already replaced above)
/// only that id and the writer's counter become a placeholder, so the table
/// directory a plan scans stays visible in the snapshot.
const DATA_FILE_NAME_FILTER: &str = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}-[0-9]{5,}\.parquet";
const DATA_FILE_PLACEHOLDER: &str = "<DATA_FILE>.parquet";

/// The insta settings every plan snapshot runs under — the local warehouse path
/// and data-file write-id filters. Both the harness recorder and
/// `tests/integration/plan_baseline.rs`'s named snapshots use this one builder, so a filter
/// change cannot make one of them normalise differently.
pub fn plan_snapshot_settings() -> insta::Settings {
    let mut settings = insta::Settings::clone_current();
    settings.add_filter(LOCAL_SCAN_PATH_FILTER, SCAN_FILE_PLACEHOLDER);
    settings.add_filter(DATA_FILE_NAME_FILTER, DATA_FILE_PLACEHOLDER);
    settings
}

/// Render a plan exactly the way every baseline snapshot stores it.
pub fn render_plan(plan: &dyn ExecutionPlan) -> String {
    displayable(plan).indent(true).to_string()
}

/// Render a plan for a **with/without-rule comparison** (FLA-195): identical
/// to [`render_plan`] after erasing the one thing a rendered plan carries that
/// is decided outside any physical optimizer rule.
///
/// A `DataSourceExec`'s `file_groups={N groups: [...]}` becomes
/// `file_groups={N groups: [<files>]}`. Both the *order* of the groups and
/// which files land in which group come from `FlareTable::scan`'s
/// `buffer_unordered` segment acquisition (`src/table_provider.rs`) plus
/// `repartition_file_scans`, so the same session can render a different
/// grouping on two runs.
///
/// Nothing else is normalised: both sessions here share one data directory and
/// therefore the same immutable data-file paths. Operator names, tree order,
/// `fetch`/`skip`, sort expressions, projections, predicates and per-node
/// properties compare verbatim.
pub fn render_plan_for_comparison(plan: &dyn ExecutionPlan) -> String {
    normalise_plan_text(&render_plan(plan))
}

/// [`render_plan_for_comparison`] for already-rendered plan text. Split out so
/// its own tests can drive the exact path the comparison takes on multi-line
/// text without inventing a `dyn ExecutionPlan`.
fn normalise_plan_text(text: &str) -> String {
    text.lines()
        .map(canonicalise_file_groups)
        .collect::<Vec<_>>()
        .join("\n")
}

/// Rewrite `file_groups={N groups: [...]}` into a layout-independent form.
///
/// The rendered list is groups of `file[:start..end]` entries. Two things in
/// it are decided outside any physical rule:
///
/// - the *order* of the groups and which files land in which group, from
///   `FlareTable::scan`'s `buffer_unordered` segment acquisition; and
/// - *which* file gets split into byte ranges, because
///   `FileGroupPartitioner::repartition_evenly_by_size`
///   (`datafusion-datasource-55.1.0/src/file_groups.rs:204-267`) walks the
///   files in that same order, filling each partition up to a byte budget.
///
/// The invariant facts are the group count, the set of files, and how many
/// bytes of each file the scan reads. So each file is emitted once, sorted,
/// as `file@<sum of its range lengths>` (or `file@whole` when unsplit). A plan
/// that scans a different file, drops a file, reads fewer bytes of one, or
/// changes the number of groups still differs.
fn canonicalise_file_groups(line: &str) -> String {
    use std::collections::BTreeMap;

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
    let group_count = body[..colon].split_whitespace().next().unwrap_or_default();

    // file -> (bytes read, saw an explicit range)
    let mut per_file: BTreeMap<&str, (u64, bool)> = BTreeMap::new();
    for entry in split_group_entries(&body[colon + 1..]) {
        let (path, range) = entry.split_once(':').unwrap_or((entry, "whole"));
        let entry = per_file.entry(path).or_insert((0, false));
        if let Some((from, to)) = range.split_once("..")
            && let (Ok(from), Ok(to)) = (from.parse::<u64>(), to.parse::<u64>())
        {
            entry.0 += to.saturating_sub(from);
            entry.1 = true;
        }
    }
    let files: Vec<String> = per_file
        .into_iter()
        .map(|(path, (bytes, ranged))| {
            if ranged {
                format!("{path}@{bytes}")
            } else {
                format!("{path}@whole")
            }
        })
        .collect();
    format!(
        "{}{group_count} groups: [{}]{}",
        &line[..body_start],
        files.join(", "),
        &line[body_end..]
    )
}

/// Flatten `[[a, b], [c]]` into `["a", "b", "c"]`.
fn split_group_entries(list: &str) -> Vec<&str> {
    list.split([',', '[', ']'])
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .collect()
}

/// Next plan-snapshot sequence number per running test. insta derives a
/// file snapshot's name from the function containing the macro, which is
/// this module's helper rather than the test, so the running test's thread
/// name is the name source and this map supplies the per-test sequence
/// ("loops and generated SQL are covered without hand-written names").
///
/// Every planning call takes the next number in call order. There is
/// deliberately no dedupe: a test that plans the same statement twice (for
/// example over three column shapes in one loop) gets one snapshot per call,
/// so a later plan that collapses onto an earlier one changes the snapshot
/// it lands on instead of being skipped.
static PLAN_SNAPSHOT_SEQUENCES: LazyLock<Mutex<HashMap<String, usize>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The next plan-snapshot sequence number for `case`, in the running test.
fn next_sequence(case: &str) -> usize {
    let mut sequences = PLAN_SNAPSHOT_SEQUENCES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let next = {
        let counter = sequences.entry(case.to_owned()).or_insert(0);
        *counter += 1;
        *counter
    };
    drop(sequences);
    next
}

/// The test currently executing, as libtest's harness names its thread:
/// the full test path inside the test binary, e.g. `index_total_sum` or
/// `managed_path_plans::some_case`. `::` becomes `__` so the name is a
/// conventional snapshot file stem.
///
/// Panics when the thread has no name, or carries one of the runtime/process
/// names rather than a test's, because a plan recorded there has no stable
/// owner: two such callers would share a sequence and could compare against
/// another test's snapshot.
fn running_test_name() -> String {
    let name = std::thread::current().name().map(str::to_owned);
    match name.as_deref() {
        Some(name) if !name.is_empty() && name != "main" && name != "tokio-runtime-worker" => {
            name.replace("::", "__")
        }
        other => panic!(
            "plan snapshots must be recorded from the test thread, but this is {other:?}; \
             record the plan inside the test body, not in a spawned task"
        ),
    }
}

/// Record `plan` as the plan-snapshot for `sql` in the running test.
///
/// The snapshot is named `<test crate>__<running test>__<sequence>`, so it
/// is stable for a deterministic test and needs no hand-written list; the
/// statement itself is stored in the snapshot's description so a reviewer
/// can tell what each guard covers.
pub fn record_plan(sql: &str, plan: &dyn ExecutionPlan) {
    record_plan_text(sql, &render_plan(plan));
}

/// [`record_plan`] for plan text produced another way (an executed `EXPLAIN`
/// result). Shares the name, sequence, and filters of every plan snapshot.
pub fn record_plan_text(sql: &str, text: &str) {
    let case = running_test_name();
    let sequence = next_sequence(&case);
    let name = format!("{}__{}__{}", env!("CARGO_CRATE_NAME"), case, sequence);

    let mut settings = plan_snapshot_settings();
    // The shared helper lives in this crate, so insta's module prefix would
    // be `common` for every snapshot; the name above already carries the
    // test crate and the test.
    settings.set_prepend_module_to_snapshot(false);
    // Resolve relative to `tests/integration/common` (the file this macro lives in) so
    // harness snapshots sit beside the named `plan_baseline` ones.
    settings.set_snapshot_path(Path::new("..").join("snapshots"));
    settings.set_description(sql);
    settings.bind(|| insta::assert_snapshot!(name, text));
}

/// The plan text an `EXPLAIN` execution prints, from its result batches.
pub fn explain_output_text(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> String {
    use datafusion::arrow::array::{Array as _, StringArray};

    batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("EXPLAIN plan column should be Utf8");
            (0..column.len()).map(move |row| column.value(row).to_owned())
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub struct OptimizationTestHarness {
    pub ctx: SessionContext,
    pub catalog: Arc<RwLock<Catalog>>,
    pub mutable_provider: Option<Arc<flaredb_engine::ingestion::live_table::LiveTable>>,
    /// Handle to the registered live mutable segment (when the harness was
    /// built with one), so tests can assert fan-out snapshot cache behavior.
    pub mutable_segment: Option<Arc<MutableSegment>>,
    /// Shared inverted-index LRU cache wired into the `SegmentQuery` path, so
    /// tests can assert how many inverted-index loads a query triggers
    /// (FLA-119: a non-inverted predicate column must trigger zero loads).
    pub inverted_cache: Arc<flaredb_engine::index_cache::InvertedIndexCache>,
    /// The one validity store: the in-memory registry the session reads.
    pub bitmaps: flaredb_engine::bitmap_registry::BitmapRegistry,
    pub tmp_dir: TempDir,
}

impl OptimizationTestHarness {
    pub fn builder() -> HarnessBuilder {
        HarnessBuilder {
            upsert_mutable: false,
            upsert: None,
            csv_content: String::new(),
            table_name: "t".to_owned(),
            star_tree_config: None,
            transform_configs: None,
            extra_csvs: Vec::new(),
            index_second_segment: true,
            inverted_index_columns: None,
            range_index_columns: None,
            part_rows: None,
            bloom_columns: None,
            source_file: None,
            mutable_segment_csv: None,
            mutable_segment_batch: None,
        }
    }

    /// The physical plan the session produces for `sql`, through the same
    /// `SessionContext` entry the HTTP, Flight and REPL handlers use.
    ///
    /// Records the rendered plan as this test's next plan snapshot
    /// (FLA-201): every statement a `query_path_e2e` test plans through the
    /// harness is guarded with no hand-maintained list.
    pub async fn physical_plan(&self, sql: &str) -> Arc<dyn ExecutionPlan> {
        let plan = self.plan_unrecorded(sql).await;
        record_plan(sql, plan.as_ref());
        plan
    }

    /// Same planning path as [`Self::physical_plan`] without recording a
    /// snapshot. `tests/integration/plan_baseline.rs` uses this: its cases are the
    /// statements `query_path_e2e.rs` does not exercise, and they keep the
    /// FLA-194 named snapshots instead of a second, unnamed one.
    pub async fn plan_unrecorded(&self, sql: &str) -> Arc<dyn ExecutionPlan> {
        let df = self
            .ctx
            .sql(sql)
            .await
            .unwrap_or_else(|e| panic!("SQL parse failed for: {sql}\nerror: {e}"));
        df.create_physical_plan()
            .await
            .unwrap_or_else(|e| panic!("physical plan failed for: {sql}\nerror: {e}"))
    }

    pub async fn query_path(&self, sql: &str) -> QueryPathInfo {
        extract_query_path(&self.physical_plan(sql).await)
    }

    pub async fn assert_uses_index(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "expected SegmentQuery path for: {sql}\ngot: {info:?}"
        );
        assert_eq!(
            info.scan_segments, 0,
            "expected all segments indexed for: {sql}\ngot: {info:?}"
        );
        assert!(
            info.indexed_segments > 0,
            "expected at least one indexed segment for: {sql}\ngot: {info:?}"
        );
    }

    pub async fn assert_bypasses_optimizer(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::DataFusionScan,
            "expected DataFusionScan (optimizer bypass) for: {sql}\ngot: {info:?}"
        );
    }

    pub async fn assert_partial_index(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "expected SegmentQuery path for: {sql}\ngot: {info:?}"
        );
        assert!(
            info.indexed_segments > 0 && info.scan_segments > 0,
            "expected mixed index/scan for: {sql}\n\
             indexed={}, scan={}\ngot: {info:?}",
            info.indexed_segments,
            info.scan_segments
        );
    }

    /// Assert the query is rewritten to `SegmentQuery` but every segment
    /// falls back to the Parquet scan path (no index used). This proves a
    /// test exercises `query_via_scan_async`, not the star-tree querier.
    pub async fn assert_scan_fallback(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "expected SegmentQuery path for: {sql}\ngot: {info:?}"
        );
        assert_eq!(
            info.indexed_segments, 0,
            "expected no indexed segments for: {sql}\ngot: {info:?}"
        );
        assert!(
            info.scan_segments > 0,
            "expected at least one scan segment for: {sql}\ngot: {info:?}"
        );
    }

    pub async fn assert_inverted_count(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::InvertedCount,
            "expected InvertedCount path for: {sql}\ngot: {info:?}"
        );
        assert!(
            info.total_segments > 0,
            "expected at least one segment for: {sql}\ngot: {info:?}"
        );
        assert_eq!(
            info.scan_segments, 0,
            "expected no scan segments for: {sql}\ngot: {info:?}"
        );
    }

    pub async fn assert_not_inverted_count(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_ne!(
            info.path,
            QueryPath::InvertedCount,
            "expected non-InvertedCount path for: {sql}\ngot: {info:?}"
        );
    }

    pub async fn assert_metadata_only(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::MetadataOnly,
            "expected MetadataOnly path for: {sql}\ngot: {info:?}"
        );
    }

    pub async fn assert_not_metadata_only(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_ne!(
            info.path,
            QueryPath::MetadataOnly,
            "expected non-MetadataOnly path for: {sql}\ngot: {info:?}"
        );
    }

    /// Assert that every segment (immutable AND mutable) is pruned at plan
    /// time, so the query is answered via the PRUNED/empty fast path with
    /// zero segments queried.
    pub async fn assert_pruned(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "expected SegmentQuery path for: {sql}\ngot: {info:?}"
        );
        assert_eq!(
            info.total_segments, 0,
            "expected ALL segments pruned (PRUNED fast path) for: {sql}\ngot: {info:?}"
        );
    }

    /// Execute `sql` and return its batches, recording the physical plan it
    /// executes as this test's next plan snapshot (FLA-201). The plan is
    /// created once and both snapshotted and executed, so the guard covers
    /// exactly the plan that ran. An `EXPLAIN` statement records its executed
    /// output text (the plan it prints) rather than the bare `ExplainExec`
    /// node, matching the FLA-194 `topk_explain` snapshot.
    pub async fn execute_sql(
        &self,
        sql: &str,
    ) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
        let plan = self.plan_unrecorded(sql).await;
        if plan.name() == "ExplainExec" {
            let batches =
                datafusion::physical_plan::collect(Arc::clone(&plan), self.ctx.task_ctx())
                    .await
                    .unwrap_or_else(|e| panic!("SQL collect failed for: {sql}\nerror: {e}"));
            record_plan_text(sql, &explain_output_text(&batches));
            return batches;
        }
        record_plan(sql, plan.as_ref());
        datafusion::physical_plan::collect(plan, self.ctx.task_ctx())
            .await
            .unwrap_or_else(|e| panic!("SQL collect failed for: {sql}\nerror: {e}"))
    }
}

pub struct HarnessBuilder {
    pub upsert_mutable: bool,
    /// The table's upsert configuration.
    pub upsert: Option<flaredb_engine::upsert::UpsertConfig>,
    pub csv_content: String,
    pub table_name: String,
    pub star_tree_config: Option<StarTreeConfig>,
    pub transform_configs: Option<Vec<TransformConfig>>,
    /// Additional segments beyond the first, one per CSV, in order.
    pub extra_csvs: Vec<String>,
    pub index_second_segment: bool,
    pub inverted_index_columns: Option<Vec<String>>,
    pub range_index_columns: Option<Vec<String>>,
    /// The table's save limit in rows, which is also the size of the parts its
    /// indexes are built in. `None` keeps the node's default.
    pub part_rows: Option<usize>,
    /// Columns to write Parquet bloom filters for (and register in the catalog).
    pub bloom_columns: Option<Vec<String>>,
    /// A ready-made source file (for example Parquet with column types a CSV
    /// cannot express) loaded as the first segment instead of `csv_content`.
    pub source_file: Option<PathBuf>,
    /// `Some` registers a live mutable segment for the table (mirrors a
    /// table with active streaming ingestion). The CSV rows are appended
    /// to the segment; an empty string registers an empty segment (the
    /// post-flush state). Columns must match the table's FULL schema
    /// (base + derived), as the ingestion task applies transforms before
    /// appending.
    pub mutable_segment_csv: Option<String>,
    /// `Some` registers a live mutable segment holding this ready-made batch
    /// (its schema must be the table's), for column types a CSV cannot hold.
    pub mutable_segment_batch: Option<datafusion::arrow::record_batch::RecordBatch>,
}

impl HarnessBuilder {
    pub fn table(mut self, name: &str, csv: &str) -> Self {
        name.clone_into(&mut self.table_name);
        csv.clone_into(&mut self.csv_content);
        self
    }

    pub fn upsert(mut self, config: flaredb_engine::upsert::UpsertConfig) -> Self {
        self.upsert = Some(config);
        self
    }

    pub fn mutable_segment(mut self, csv: &str) -> Self {
        self.mutable_segment_csv = Some(csv.to_owned());
        self
    }

    pub fn mutable_segment_batch(
        mut self,
        batch: datafusion::arrow::record_batch::RecordBatch,
    ) -> Self {
        self.mutable_segment_batch = Some(batch);
        self
    }

    pub fn star_tree_config(mut self, config: StarTreeConfig) -> Self {
        self.star_tree_config = Some(config);
        self
    }

    pub fn transform_configs(mut self, configs: Vec<TransformConfig>) -> Self {
        self.transform_configs = Some(configs);
        self
    }

    pub fn extra_segment(mut self, csv: &str) -> Self {
        self.extra_csvs.push(csv.to_owned());
        self
    }

    pub const fn skip_index_on_second_segment(mut self) -> Self {
        self.index_second_segment = false;
        self
    }

    pub fn inverted_index_columns(mut self, columns: Vec<String>) -> Self {
        self.inverted_index_columns = Some(columns);
        self
    }

    pub fn source_file(mut self, path: PathBuf) -> Self {
        self.source_file = Some(path);
        self
    }

    pub fn bloom_columns(mut self, columns: Vec<String>) -> Self {
        self.bloom_columns = Some(columns);
        self
    }

    pub fn range_index_columns(mut self, columns: Vec<String>) -> Self {
        self.range_index_columns = Some(columns);
        self
    }

    pub const fn part_rows(mut self, rows: usize) -> Self {
        self.part_rows = Some(rows);
        self
    }

    #[expect(
        clippy::too_many_lines,
        reason = "the builder wires the full production-mirroring session in one place; splitting would scatter the cache/registry wiring across functions"
    )]
    pub async fn build(self) -> OptimizationTestHarness {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csv");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let catalog = new_harness_catalog(&data_dir);

        let bloom_cfgs: Option<Vec<flaredb_engine::catalog::BloomFilterColumnConfig>> =
            self.bloom_columns.as_ref().map(|cols| {
                cols.iter()
                    .map(|column| flaredb_engine::catalog::BloomFilterColumnConfig {
                        column: column.clone(),
                        fpp: 0.01,
                        ndv: None,
                    })
                    .collect()
            });

        let csv_path = self
            .source_file
            .clone()
            .unwrap_or_else(|| write_csv(&csv_dir, "data.csv", &self.csv_content));

        // The table is configured before its segments are loaded, so every index
        // is built at load as it is in production.
        let sink = local_warehouse_sink(&data_dir).await;
        {
            let (base_schema, _) = flaredb_engine::segment::read_source_batches(&csv_path, None)
                .await
                .expect("read the source file schema");
            sink.create_table(
                &catalog,
                &self.table_name,
                &base_schema,
                flaredb_engine::table_settings::TableSettings {
                    star_tree: self.star_tree_config.clone(),
                    upsert: self.upsert.clone(),
                    inverted_columns: self.inverted_index_columns.clone(),
                    bloom_columns: bloom_cfgs.clone(),
                    range_columns: self.range_index_columns.clone(),
                    transforms: self.transform_configs.clone(),
                    ingestion: self.part_rows.map(|rows| {
                        let mut config = flaredb_engine::ingestion::config::IngestionConfig::new(
                            "unused:9092".to_owned(),
                            "unused".to_owned(),
                            self.table_name.clone(),
                            "unused".to_owned(),
                        );
                        config.max_rows_per_segment = rows;
                        config
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("create table");
        }

        let registries =
            flaredb_engine::file_load::LoadRegistries::temporary().expect("temporary key store");
        if let Some(upsert) = &self.upsert {
            registries
                .pk_index
                .create_table_index(&self.table_name, upsert)
                .expect("create the upsert key index");
        }
        load_file(
            &catalog,
            &data_dir,
            &csv_path,
            &self.table_name,
            &sink,
            &registries,
        )
        .await
        .expect("load the first segment");
        if !self.index_second_segment {
            sink.update_table_config(&catalog, &self.table_name, |s| s.star_tree = None)
                .await
                .expect("clear star-tree config");
        }
        for (i, extra) in self.extra_csvs.iter().enumerate() {
            let extra_path = write_csv(&csv_dir, &format!("data{}.csv", i + 2), extra);
            load_file(
                &catalog,
                &data_dir,
                &extra_path,
                &self.table_name,
                &sink,
                &registries,
            )
            .await
            .expect("load an extra segment");
        }
        if !self.index_second_segment
            && let Some(config) = &self.star_tree_config
        {
            sink.update_table_config(&catalog, &self.table_name, |s| {
                s.star_tree = Some(config.clone());
            })
            .await
            .expect("restore star-tree config");
        }

        // Register a live mutable segment when requested, mirroring a table
        // with active streaming ingestion (the ingestion task registers one
        // mutable segment per table at startup and it stays registered even
        // when empty after a flush).
        let mut mutable_segment_handle: Option<Arc<MutableSegment>> = None;
        let mut mutable_table_list: Option<Arc<RwLock<Vec<Arc<MutableSegment>>>>> = None;
        let mutable_csv = self
            .mutable_segment_csv
            .as_deref()
            .or_else(|| self.mutable_segment_batch.is_some().then_some(""));
        let mutable_registry = mutable_csv.map(|csv| {
            let full_schema = {
                let cat = catalog.read().unwrap();
                let schema = Arc::clone(
                    cat.get_table(&self.table_name)
                        .expect("table must exist in catalog")
                        .schema(),
                );
                drop(cat);
                schema
            };
            let segment = Arc::new(if self.upsert_mutable {
                MutableSegment::new_with_upsert(Arc::clone(&full_schema), 0, 0)
            } else {
                MutableSegment::new(Arc::clone(&full_schema), 0, 0)
            });
            if !csv.trim().is_empty() {
                let batch = batch_from_csv(&full_schema, csv);
                segment.append(batch, 0).expect("append to mutable segment");
            }
            if let Some(batch) = &self.mutable_segment_batch {
                segment
                    .append(batch.clone(), 0)
                    .expect("append batch to mutable segment");
            }
            mutable_segment_handle = Some(Arc::clone(&segment));
            let list = Arc::new(RwLock::new(vec![segment]));
            mutable_table_list = Some(Arc::clone(&list));
            let registry: MutableSegmentsRegistry = Arc::new(RwLock::new(
                std::collections::HashMap::from([(self.table_name.clone(), list)]),
            ));
            registry
        });

        let range_cache = self.range_index_columns.as_ref().map(|_| {
            Arc::new(flaredb_engine::index_cache::RangeIndexCache::new(
                256 * 1024 * 1024,
            ))
        });

        let bitmaps = Arc::clone(&registries.bitmaps);
        let (ctx, inverted_cache, table_providers) = create_test_session_with_bitmaps(
            &catalog,
            &data_dir,
            range_cache,
            mutable_registry,
            None,
            Arc::clone(&sink),
            Arc::clone(&bitmaps),
        );

        // Mirror production (recovery.rs): register a LiveTable
        // override for the table so optimizer-BYPASSED queries
        // (COUNT(DISTINCT), AVG, SELECT *) also see mutable rows. The
        // StarTreePlanner wiring inside create_test_session only covers
        // the rewritten SegmentQuery path.
        let mut mutable_provider = None;
        if let Some(list) = mutable_table_list {
            use flaredb_engine::ingestion::live_table::LiveTable;
            use flaredb_engine::table_provider::FlareTable;

            let full_schema = {
                let cat = catalog.read().unwrap();
                Arc::clone(
                    cat.get_table(&self.table_name)
                        .expect("table must exist in catalog")
                        .schema(),
                )
            };
            let empty_immutable = Vec::new();
            let provider = Arc::new(
                LiveTable::new(full_schema, empty_immutable, list)
                    .unwrap()
                    .with_bitmap_registry(Arc::clone(&bitmaps))
                    .with_live_index_caches(&inverted_cache),
            );
            provider
                .refresh_from_catalog(&catalog, &self.table_name)
                .expect("refresh immutable snapshot from catalog");
            mutable_provider = Some(Arc::clone(&provider));
            ctx.register_table(
                format!("public.{}", self.table_name),
                Arc::new(FlareTable::live(Arc::clone(&provider)))
                    as Arc<dyn datafusion::catalog::TableProvider>,
            )
            .expect("register mutable table provider override");
            // Mirror recovery.rs: keep the live provider in the shared
            // table-provider registry other components (ingestion, file load,
            // indexer) consult.
            flaredb_engine::ingestion::live_table::register_live_table(
                &table_providers,
                &catalog,
                &self.table_name,
                Arc::clone(&provider),
            )
            .expect("register mutable table provider in planner registry");
        }

        OptimizationTestHarness {
            ctx,
            catalog,
            mutable_provider,
            mutable_segment: mutable_segment_handle,
            inverted_cache,
            bitmaps,
            tmp_dir: tmp,
        }
    }
}

/// Build the inverted index file `file_name` of `columns` from `batches`, which
/// are the rows of the data file in its order.
pub fn write_inverted_index(
    directory: &Path,
    batches: &[RecordBatch],
    columns: &[String],
    file_name: &str,
) {
    let memory = flaredb_engine::index_memory::BuildMemory::unbounded();
    let mut parts = flaredb_engine::inverted_index::InvertedParts::new(columns, directory, &memory)
        .expect("create the index staging directory");
    parts.add(batches).expect("index the rows");
    parts
        .publish(&directory.join(file_name))
        .expect("write the inverted index");
}

pub fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, content).expect("write CSV");
    path
}

/// Seal a CSV or Parquet file as one segment through the production
/// [`seal_loaded`](flaredb_engine::file_load::seal_loaded), exactly as `.load` does:
/// one Iceberg commit into `sink`, a ULID segment id, and the sidecar indexes
/// built from the file's rows. Returns the schema (derived columns included)
/// and the segment's metadata; registering it in a catalog is the caller's.
pub async fn seal_test_segment(
    sink: &flaredb_engine::iceberg_sink::IcebergSink,
    data_dir: &Path,
    table_name: &str,
    source: &Path,
    transforms: Option<&[TransformConfig]>,
    indexes: flaredb_engine::ingestion::flush::SealIndexConfig<'_>,
    write_config: flaredb_engine::iceberg_sink::SegmentWriteConfig<'_>,
) -> (
    datafusion::arrow::datatypes::SchemaRef,
    flaredb_engine::catalog::SegmentMetadata,
) {
    let (schema, batches) = flaredb_engine::segment::read_source_batches(source, transforms)
        .await
        .expect("read the source file");
    ensure_iceberg_table(sink, table_name, &schema).await;
    let metadata = flaredb_engine::file_load::seal_loaded(
        sink,
        flaredb_engine::file_load::LoadedSegment {
            batches,
            table_name,
            data_dir,
            schema: Arc::clone(&schema),
            indexes,
            native_uuid: None,
            write_config,
            memory_pool: unbounded_pool(),
            deletes: &[],
            key_columns: None,
            part_limits: flaredb_engine::index_parts::PartLimits::node_default()
                .expect("save limits"),
        },
    )
    .await
    .expect("seal_loaded should succeed")
    .expect("the source file has rows")
    .metadata;
    (schema, metadata)
}

/// Build the star-tree of a sealed segment after the fact, as the background
/// indexer does: read the segment's committed data file, named by the catalog,
/// and build the index into `segment_dir`. Returns the index size in bytes.
///
/// # Panics
/// If the segment is not in the catalog or the build fails.
pub async fn build_star_tree_for_sealed_segment(
    catalog: &Arc<RwLock<Catalog>>,
    segment_dir: &Path,
    config: &StarTreeConfig,
    transforms: Option<&[TransformConfig]>,
) -> u64 {
    let segment_id = segment_dir
        .file_name()
        .and_then(|name| name.to_str())
        .expect("segment directory name");
    let table = segment_dir
        .parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .expect("table directory name");
    let location = catalog
        .read()
        .expect("catalog read")
        .get_table(table)
        .expect("table in catalog")
        .segments()
        .iter()
        .find(|segment| segment.id == segment_id)
        .map(|segment| segment.parquet_location.clone())
        .expect("sealed segment with a data file in the catalog");
    let batches =
        datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(&location).expect("open the sealed data file"),
        )
        .expect("parquet reader")
        .build()
        .expect("build reader")
        .collect::<Result<Vec<_>, _>>()
        .expect("read the sealed data file");
    let indexes = catalog
        .read()
        .expect("catalog read")
        .get_table(table)
        .expect("table in catalog")
        .segments()
        .iter()
        .find(|segment| segment.id == segment_id)
        .map(|segment| segment.indexes.clone())
        .expect("segment in catalog");
    let generation =
        flaredb_engine::index_state::next_generation(segment_dir, SidecarKind::StarTree, &indexes)
            .expect("list the segment sidecars");
    let filename = SidecarKind::StarTree.file_name(None, generation);
    // Consume the generation before the file gets its name, like the indexer.
    catalog
        .write()
        .expect("catalog write")
        .advance_segment_index_generation(table, segment_id, SidecarKind::StarTree, generation)
        .expect("consume the generation");
    let batches: Vec<_> = batches
        .iter()
        .map(|batch| {
            let missing: Vec<_> = transforms
                .unwrap_or_default()
                .iter()
                .filter(|transform| batch.schema().index_of(&transform.derived_column).is_err())
                .cloned()
                .collect();
            flaredb_engine::ingestion::transform::apply_transforms(batch, &missing)
                .expect("apply transforms")
        })
        .collect();
    let memory = flaredb_engine::index_memory::BuildMemory::unbounded();
    let mut parts =
        flaredb_engine::star_tree::merge::StarTreeParts::new(config, segment_dir, &memory)
            .expect("start the build");
    parts.add(&batches).expect("index the rows");
    let size = parts
        .publish(&segment_dir.join(&filename))
        .expect("star-tree build should succeed");
    let config_hash = table_config_hash(catalog, table, config);
    // Record the generation exactly as the background indexer does, so catalog
    // resolution finds this file.
    catalog
        .write()
        .expect("catalog write")
        .set_segment_index(
            table,
            segment_id,
            SidecarKind::StarTree,
            Some(flaredb_engine::index_state::IndexState::built_now(
                config_hash,
                Some(size),
                generation,
                vec![filename],
            )),
        )
        .expect("record the star-tree generation");
    size
}

/// A [`ParquetSegment`](flaredb_engine::parquet_segment::ParquetSegment) over a
/// sealed segment: its data file is the committed Iceberg file the metadata
/// records, and its indexes load lazily from `segment_dir` through caches that
/// never evict.
pub fn sealed_parquet_segment(
    segment_dir: PathBuf,
    schema: datafusion::arrow::datatypes::SchemaRef,
    metadata: &flaredb_engine::catalog::SegmentMetadata,
) -> flaredb_engine::parquet_segment::ParquetSegment {
    use flaredb_engine::index_cache::{
        BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
    };
    flaredb_engine::parquet_segment::ParquetSegment::with_index_cache_and_location(
        segment_dir,
        schema,
        None,
        None,
        metadata.row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        metadata.parquet_location.clone(),
        metadata.size_bytes,
    )
}

/// Build a typed `RecordBatch` from header-prefixed CSV text, casting each
/// column from Utf8 to the schema's field type (e.g. Utf8 → Timestamp).
pub fn batch_from_csv(
    schema: &datafusion::arrow::datatypes::SchemaRef,
    csv: &str,
) -> datafusion::arrow::record_batch::RecordBatch {
    use datafusion::arrow::array::{ArrayRef, StringArray};

    let mut lines = csv.trim().lines();
    let header: Vec<&str> = lines.next().expect("csv header").split(',').collect();
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();

    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| {
            let col_idx = header
                .iter()
                .position(|h| h == field.name())
                .unwrap_or_else(|| panic!("csv missing column '{}'", field.name()));
            let values: Vec<&str> = rows.iter().map(|r| r[col_idx]).collect();
            let utf8: ArrayRef = Arc::new(StringArray::from(values));
            datafusion::arrow::compute::cast(&utf8, field.data_type())
                .unwrap_or_else(|e| panic!("cast column '{}': {e}", field.name()))
        })
        .collect();

    datafusion::arrow::record_batch::RecordBatch::try_new(Arc::clone(schema), columns)
        .expect("build mutable segment batch")
}

/// Fixed `target_partitions` for every test session (FLA-194 finding 1):
/// plans embed the partition count, and the machine's core count is not a
/// stable input. 4 matches the ubuntu-latest CI runner's vCPU count.
pub const TEST_TARGET_PARTITIONS: usize = 4;

/// A bare `DataFusion` session with [`TEST_TARGET_PARTITIONS`] pinned.
///
/// Test harnesses built by [`build_test_harness`] already pin this, but a
/// ground-truth oracle that registers its own batch on a fresh
/// `SessionContext::new()` would otherwise render a plan whose
/// `RepartitionExec`/`RoundRobinBatch` count is the host core count — stable
/// on this machine, different on a CI runner. Use this for every oracle
/// session whose plan is snapshotted.
pub fn oracle_session() -> SessionContext {
    SessionContext::new_with_config(
        SessionConfig::new().with_target_partitions(TEST_TARGET_PARTITIONS),
    )
}

/// The single test session builder. It calls
/// `flaredb_engine::session::build_server_session`, the function `src/main.rs`
/// wires the server's optimizer, planner, storage handles and `public` schema
/// with, so a query plans here as it does on the server. Around it the harness
/// builds the caches and `OlapSchema`. `None` for `s3_config` is a local-only
/// run; pass [`in_memory_s3_config`] for an S3-configured run over the
/// in-memory store `tests/integration/s3_inmemory_e2e.rs` uses.
///
/// One deliberate deviation: `target_partitions` is pinned to
/// [`TEST_TARGET_PARTITIONS`] instead of the machine's core count. The plan
/// text embeds the partition count (`RepartitionExec`/`RoundRobinBatch`), so
/// an unpinned session renders different plans on a 10-core dev Mac and a
/// 4-vCPU CI runner with no plan change; pinning keeps the FLA-194 baseline
/// snapshots identical everywhere. The memory pool is `DataFusion`'s default
/// unless a runtime is passed.
///
/// Returns the session, the shared inverted-index cache (so tests can assert
/// how many inverted-index loads a query triggers on the `SegmentQuery`
/// path, FLA-119), and the mutable-table-provider registry `main.rs` shares
/// with ingestion. Harnesses that register a `LiveTable`
/// (mirroring recovery) register it on the session override, which is the
/// statement's capture point, and in this registry for the other consumers.
pub fn create_test_session(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    range_cache: Option<Arc<flaredb_engine::index_cache::RangeIndexCache>>,
    mutable_registry: Option<MutableSegmentsRegistry>,
    s3_config: Option<Arc<flaredb_engine::object_storage::ObjectStorageConfig>>,
    sink: Arc<flaredb_engine::iceberg_sink::IcebergSink>,
) -> (
    SessionContext,
    Arc<flaredb_engine::index_cache::InvertedIndexCache>,
    flaredb_engine::ingestion::live_table::LiveTableRegistry,
) {
    create_test_session_with_bitmaps(
        catalog,
        data_dir,
        range_cache,
        mutable_registry,
        s3_config,
        sink,
        flaredb_engine::bitmap_registry::new_bitmap_registry(),
    )
}

/// [`create_test_session`] over a validity registry the caller already filled,
/// as the startup step does before a restarted server serves queries.
pub fn create_test_session_with_bitmaps(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    range_cache: Option<Arc<flaredb_engine::index_cache::RangeIndexCache>>,
    mutable_registry: Option<MutableSegmentsRegistry>,
    s3_config: Option<Arc<flaredb_engine::object_storage::ObjectStorageConfig>>,
    sink: Arc<flaredb_engine::iceberg_sink::IcebergSink>,
    bitmap_registry: flaredb_engine::bitmap_registry::BitmapRegistry,
) -> (
    SessionContext,
    Arc<flaredb_engine::index_cache::InvertedIndexCache>,
    flaredb_engine::ingestion::live_table::LiveTableRegistry,
) {
    create_test_session_with_bitmaps_and_runtime(
        catalog,
        data_dir,
        range_cache,
        mutable_registry,
        s3_config,
        sink,
        bitmap_registry,
        None,
    )
}

/// [`create_test_session_with_bitmaps`] over an explicit runtime environment
/// (for example one with the shared memory pool a timeout/cancellation test
/// observes). `None` uses DataFusion's default runtime.
pub fn create_test_session_with_bitmaps_and_runtime(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    range_cache: Option<Arc<flaredb_engine::index_cache::RangeIndexCache>>,
    mutable_registry: Option<MutableSegmentsRegistry>,
    s3_config: Option<Arc<flaredb_engine::object_storage::ObjectStorageConfig>>,
    sink: Arc<flaredb_engine::iceberg_sink::IcebergSink>,
    bitmap_registry: flaredb_engine::bitmap_registry::BitmapRegistry,
    runtime_env: Option<Arc<datafusion::execution::runtime_env::RuntimeEnv>>,
) -> (
    SessionContext,
    Arc<flaredb_engine::index_cache::InvertedIndexCache>,
    flaredb_engine::ingestion::live_table::LiveTableRegistry,
) {
    let inverted_cache = Arc::new(flaredb_engine::index_cache::InvertedIndexCache::new(
        256 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(flaredb_engine::index_cache::BloomFilterCache::new(
        64 * 1024 * 1024,
    ));
    // `main.rs` always wires a range cache; create one when the caller (the
    // harness builder) did not supply one.
    let range_cache = range_cache.unwrap_or_else(|| {
        Arc::new(flaredb_engine::index_cache::RangeIndexCache::new(
            256 * 1024 * 1024,
        ))
    });
    let column_cache = Arc::new(flaredb_engine::column_cache::DecodedColumnCache::new(
        256 * 1024 * 1024,
    ));
    let table_providers = flaredb_engine::ingestion::live_table::new_live_table_registry();

    let olap_schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        Some(Arc::clone(&range_cache)),
    )
    .with_bitmap_registry(Arc::clone(&bitmap_registry))
    // main.rs applies this unconditionally with the Option from
    // `build_object_store_config(&cli)?`.
    .with_object_store_config(s3_config.clone());

    let index_cache = Arc::new(flaredb_engine::index_cache::StarTreeIndexCache::new(
        256 * 1024 * 1024,
    ));
    // The statement capture comes from OlapSchema's live provider override, so
    // the planner no longer holds a mutable/provider registry of its own.
    let _ = mutable_registry;
    let ctx = flaredb_engine::session::build_server_session(
        flaredb_engine::session::ServerSessionParts {
            // Pinned for cross-machine plan determinism (FLA-194 finding 1);
            // `main.rs` leaves the machine default.
            config: flaredb_engine::default_session_config()
                .with_target_partitions(TEST_TARGET_PARTITIONS),
            runtime_env,
            schema: olap_schema,
            catalog: Arc::clone(catalog),
            data_dir: data_dir.to_path_buf(),
            index_cache,
            column_cache,
            sink,
            iceberg_registry: Arc::new(
                flaredb_engine::iceberg_startree::IcebergStarTreeRegistry::new(),
            ),
            object_store: s3_config,
        },
    )
    .expect("build FlareDB session");
    (ctx, inverted_cache, table_providers)
}

/// A session serving a table `t` whose rows are all in memory: one streaming
/// partition per element of `partitions`, one append per batch.
pub async fn live_session(
    schema: &datafusion::arrow::datatypes::SchemaRef,
    partitions: &[Vec<RecordBatch>],
) -> (TempDir, SessionContext) {
    use flaredb_engine::ingestion::live_table::{LiveTable, register_live_table};
    use flaredb_engine::table_provider::FlareTable;

    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let sink = local_warehouse_sink(&data_dir).await;
    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    sink.create_table(&catalog, "t", schema, Default::default())
        .await
        .expect("create table");
    let segments = partitions
        .iter()
        .map(|batches| {
            let segment = Arc::new(MutableSegment::new(Arc::clone(schema), 0, 0));
            let mut offset = 0;
            for batch in batches {
                segment.append(batch.clone(), offset).expect("append");
                offset += i64::try_from(batch.num_rows()).expect("rows");
            }
            segment
        })
        .collect();
    let list = Arc::new(RwLock::new(segments));
    let registry: MutableSegmentsRegistry = Arc::new(RwLock::new(std::collections::HashMap::from(
        [("t".to_owned(), Arc::clone(&list))],
    )));
    let (ctx, inverted, providers) = create_test_session_with_bitmaps(
        &catalog,
        &data_dir,
        None,
        Some(registry),
        None,
        sink,
        flaredb_engine::bitmap_registry::new_bitmap_registry(),
    );
    let provider = Arc::new(
        LiveTable::new(Arc::clone(schema), Vec::new(), list)
            .expect("live table")
            .with_live_index_caches(&inverted),
    );
    ctx.register_table(
        "public.t",
        Arc::new(FlareTable::live(Arc::clone(&provider)))
            as Arc<dyn datafusion::catalog::TableProvider>,
    )
    .expect("register");
    register_live_table(&providers, &catalog, "t", provider).expect("register for the planner");
    (tmp, ctx)
}

/// Attach index caches to a live provider, as `recovery.rs` does.
pub trait WithLiveIndexCaches {
    fn with_live_index_caches(
        self,
        inverted_cache: &Arc<flaredb_engine::index_cache::InvertedIndexCache>,
    ) -> Self;
}

impl WithLiveIndexCaches for flaredb_engine::ingestion::live_table::LiveTable {
    fn with_live_index_caches(
        self,
        inverted_cache: &Arc<flaredb_engine::index_cache::InvertedIndexCache>,
    ) -> Self {
        self.with_index_caches(
            Arc::new(flaredb_engine::index_cache::StarTreeIndexCache::new(0)),
            Some(Arc::clone(inverted_cache)),
            Some(Arc::new(
                flaredb_engine::index_cache::BloomFilterCache::new(64 * 1024 * 1024),
            )),
            Some(Arc::new(flaredb_engine::index_cache::RangeIndexCache::new(
                256 * 1024 * 1024,
            ))),
        )
    }
}

// ---------------------------------------------------------------------------
// Sealing: every fixture seals through the production `seal_segment`.
// ---------------------------------------------------------------------------

/// An empty catalog under `data_dir`.
pub fn new_harness_catalog(data_dir: &Path) -> Arc<RwLock<Catalog>> {
    Arc::new(RwLock::new(Catalog::new(data_dir)))
}

/// The caches a restarted server's startup step invalidates.
pub struct RecoveryCaches {
    pub star_tree: flaredb_engine::index_cache::StarTreeIndexCache,
    pub inverted: flaredb_engine::index_cache::InvertedIndexCache,
    pub bloom: flaredb_engine::index_cache::BloomFilterCache,
}

impl RecoveryCaches {
    #[must_use]
    pub fn new() -> Self {
        Self {
            star_tree: flaredb_engine::index_cache::StarTreeIndexCache::new(1 << 20),
            inverted: flaredb_engine::index_cache::InvertedIndexCache::new(1 << 20),
            bloom: flaredb_engine::index_cache::BloomFilterCache::new(1 << 20),
        }
    }
}

impl Default for RecoveryCaches {
    fn default() -> Self {
        Self::new()
    }
}

/// What the startup step rebuilds in memory: the catalog, the validity registry
/// and the upsert key indexes.
pub struct RecoveredTables {
    pub catalog: Arc<RwLock<Catalog>>,
    pub bitmaps: flaredb_engine::bitmap_registry::BitmapRegistry,
    pub pk: flaredb_engine::upsert::PkIndexRegistry,
}

/// Rebuild the in-memory catalog and every committed segment from Iceberg — the
/// startup step a restarted server runs. Panics with the table names when a
/// catalog load or a recovery fails: a test must not serve from partial state.
pub async fn recover_from_iceberg(
    data_dir: &Path,
    sink: &Arc<flaredb_engine::iceberg_sink::IcebergSink>,
    caches: &RecoveryCaches,
) -> RecoveredTables {
    let store = flaredb_engine::upsert::key_store::UpsertKeyStore::open_temporary(
        flaredb_engine::upsert::key_store::MIN_BUDGET_BYTES,
    )
    .unwrap();
    recover_from_iceberg_in(data_dir, sink, caches, &store).await
}

/// [`recover_from_iceberg`] over the given key store, as a server restarts with
/// its own `--upsert-key-memory`.
pub async fn recover_from_iceberg_in(
    data_dir: &Path,
    sink: &Arc<flaredb_engine::iceberg_sink::IcebergSink>,
    caches: &RecoveryCaches,
    store: &Arc<flaredb_engine::upsert::key_store::UpsertKeyStore>,
) -> RecoveredTables {
    let catalog = Arc::new(RwLock::new(Catalog::new(data_dir)));
    let bitmaps = flaredb_engine::bitmap_registry::new_accounted_bitmap_registry(store.pool());
    let pk = flaredb_engine::upsert::new_pk_index_registry(store);
    let definitions =
        flaredb_engine::committed_recovery::load_catalog_from_iceberg(&catalog, sink.as_ref())
            .await
            .expect("load the catalog from Iceberg")
            .failures;
    assert!(definitions.is_empty(), "catalog loads: {definitions:?}");
    let failures = flaredb_engine::committed_recovery::recover_committed_tables(
        data_dir,
        &catalog,
        flaredb_engine::committed_recovery::RecoveryTargets {
            sink: sink.as_ref(),
            bitmap_registry: &bitmaps,
            pk_index_registry: &pk,
            star_tree_cache: &caches.star_tree,
            inverted_cache: &caches.inverted,
            bloom_cache: &caches.bloom,
            range_cache: None,
            notices: &flaredb_engine::engine::notice::Notices::default(),
        },
    )
    .await
    .expect("recover committed tables");
    assert!(failures.is_empty(), "recoveries: {failures:?}");
    RecoveredTables {
        catalog,
        bitmaps,
        pk,
    }
}

/// A writer sink over a file catalog with a local warehouse, both under
/// `data_dir` — what the server opens without `--iceberg-warehouse`.
pub async fn local_warehouse_sink(
    data_dir: &Path,
) -> Arc<flaredb_engine::iceberg_sink::IcebergSink> {
    std::fs::create_dir_all(data_dir).expect("create data dir");
    Arc::new(
        flaredb_engine::iceberg_sink::IcebergSink::open_writer_warehouse(
            data_dir, None, "flaredb", None,
        )
        .await
        .expect("open local warehouse sink"),
    )
}

/// A real sink over its own empty warehouse under `data_dir`, for a hand-built
/// session whose planner needs the writer's sink but whose segments were sealed
/// through another one (the catalog lock admits one sink per directory).
pub fn planner_sink(data_dir: impl AsRef<Path>) -> Arc<flaredb_engine::iceberg_sink::IcebergSink> {
    // One directory per call: a session of the same test may already hold one.
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let dir = data_dir.as_ref().join(format!(
        "planner-sink-{}",
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    // Its own thread and runtime: callers may already be inside a runtime.
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Runtime::new()
                    .expect("runtime")
                    .block_on(local_warehouse_sink(&dir))
            })
            .join()
            .expect("sink thread")
    })
}

/// A writer sink whose warehouse is `s3://{bucket}/{prefix}` in the in-memory
/// store of `config`; the catalog pointers and lock live under `data_dir`.
pub async fn s3_warehouse_sink(
    data_dir: &Path,
    config: &flaredb_engine::object_storage::ObjectStorageConfig,
    prefix: &str,
) -> Arc<flaredb_engine::iceberg_sink::IcebergSink> {
    std::fs::create_dir_all(data_dir).expect("create data dir");
    let warehouse = format!("s3://{}/{prefix}", config.bucket);
    Arc::new(
        flaredb_engine::iceberg_sink::IcebergSink::open_writer_warehouse(
            data_dir,
            Some(&warehouse),
            "flaredb",
            Some(config),
        )
        .await
        .expect("open s3 warehouse sink"),
    )
}

/// One segment to seal through [`seal_with`]: where it goes, its rows, and
/// optionally its sidecar indexes and Parquet write options.
pub struct SealSpec<'a> {
    data_dir: &'a Path,
    table: &'a str,
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
    partition: i32,
    offset: i64,
    indexes: flaredb_engine::ingestion::flush::SealIndexConfig<'a>,
    write_config: flaredb_engine::iceberg_sink::SegmentWriteConfig<'a>,
}

impl<'a> SealSpec<'a> {
    /// A segment of `table` at (`partition`, `offset`) with no indexes and the
    /// default write options.
    pub fn new(
        data_dir: &'a Path,
        table: &'a str,
        schema: datafusion::arrow::datatypes::SchemaRef,
        batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
        partition: i32,
        offset: i64,
    ) -> Self {
        Self {
            data_dir,
            table,
            schema,
            batches,
            partition,
            offset,
            indexes: flaredb_engine::ingestion::flush::SealIndexConfig::default(),
            write_config: flaredb_engine::iceberg_sink::SegmentWriteConfig::default(),
        }
    }

    pub fn indexes(
        mut self,
        indexes: flaredb_engine::ingestion::flush::SealIndexConfig<'a>,
    ) -> Self {
        self.indexes = indexes;
        self
    }

    pub fn write_config(
        mut self,
        write_config: flaredb_engine::iceberg_sink::SegmentWriteConfig<'a>,
    ) -> Self {
        self.write_config = write_config;
        self
    }
}

/// The Iceberg table a fixture seals into, created plain when the test has not
/// created it with settings: a seal commits to an existing table only.
///
/// # Panics
/// If the Iceberg catalog cannot be read or the table cannot be created.
pub async fn ensure_iceberg_table(
    sink: &flaredb_engine::iceberg_sink::IcebergSink,
    table: &str,
    schema: &datafusion::arrow::datatypes::Schema,
) {
    let held = sink
        .list_owned_tables()
        .await
        .expect("list the owned Iceberg tables");
    if !held.iter().any(|name| name == table) {
        sink.create_iceberg_table(
            table,
            schema,
            &flaredb_engine::table_settings::TableSettings::default(),
            "fixture-native-uuid",
        )
        .await
        .expect("create the fixture Iceberg table");
    }
}

/// Seal `spec` through the production `seal_segment`.
pub async fn seal_with(
    sink: &flaredb_engine::iceberg_sink::IcebergSink,
    spec: SealSpec<'_>,
) -> flaredb_engine::catalog::SegmentMetadata {
    ensure_iceberg_table(sink, spec.table, &spec.schema).await;
    let watermark = flaredb_engine::iceberg_sink::OffsetWatermark::new(
        spec.table,
        vec![(spec.partition, spec.offset)],
    );
    flaredb_engine::ingestion::flush::seal_segment(
        sink,
        flaredb_engine::ingestion::flush::SealInput {
            batches: spec.batches,
            table_name: spec.table,
            data_dir: spec.data_dir,
            schema: spec.schema,
            indexes: spec.indexes,
            segment_id: flaredb_engine::ingestion::flush::streaming_segment_id(
                spec.table,
                spec.partition,
                spec.offset,
            ),
            watermark: &watermark,
            native_uuid: None,
            write_config: spec.write_config,
            deletes: &[],
            memory_pool: unbounded_pool(),
            key_columns: None,
            part_limits: flaredb_engine::index_parts::PartLimits::node_default()
                .expect("save limits"),
        },
    )
    .await
    .expect("seal_segment should succeed")
    .expect("non-empty batches yield a segment")
    .metadata
}

/// [`seal_with`] with no sidecar indexes and default write options.
pub async fn seal_plain(
    sink: &flaredb_engine::iceberg_sink::IcebergSink,
    data_dir: &Path,
    table: &str,
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
    partition: i32,
    offset: i64,
) -> flaredb_engine::catalog::SegmentMetadata {
    seal_with(
        sink,
        SealSpec::new(data_dir, table, schema, batches, partition, offset),
    )
    .await
}

/// Put `batch` as a plain Parquet object at the native
/// `tables/{table}/{segment}/data.parquet` key of the in-memory store and
/// describe it as a catalog segment. The caller registers it.
pub async fn put_native_s3_segment(
    config: &flaredb_engine::object_storage::ObjectStorageConfig,
    table: &str,
    schema: &datafusion::arrow::datatypes::SchemaRef,
    batch: &datafusion::arrow::record_batch::RecordBatch,
    partition: i32,
    offset: i64,
) -> flaredb_engine::catalog::SegmentMetadata {
    let segment_id = format!("{table}__p{partition}__o{offset}");
    let mut buffer = Vec::new();
    let mut writer =
        datafusion::parquet::arrow::ArrowWriter::try_new(&mut buffer, Arc::clone(schema), None)
            .expect("create Parquet writer");
    writer.write(batch).expect("write batch");
    writer.close().expect("close Parquet writer");
    let size_bytes = u64::try_from(buffer.len()).expect("size fits u64");
    flaredb_engine::object_storage::put_object_bytes(
        config,
        &config.segment_key(table, &segment_id),
        buffer,
    )
    .await
    .expect("upload the segment object");
    flaredb_engine::catalog::SegmentMetadata {
        sorted: None,
        id: segment_id.clone(),
        row_count: batch.num_rows(),
        size_bytes,
        parquet_location: config.segment_url(table, &segment_id),
        indexes: Default::default(),
    }
}

/// A `ParquetSegment` over a sealed segment: its data file is the Iceberg data
/// file the seal committed (`meta.parquet_location`) and its sidecar indexes are
/// in `{data_dir}/tables/{table}/{id}/`. Index caches are unbounded.
pub fn sealed_segment(
    data_dir: &Path,
    table: &str,
    meta: &flaredb_engine::catalog::SegmentMetadata,
    schema: datafusion::arrow::datatypes::SchemaRef,
    star_tree_config: Option<StarTreeConfig>,
) -> Arc<flaredb_engine::parquet_segment::ParquetSegment> {
    use flaredb_engine::index_cache::{
        BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
    };
    let star_tree_hash = star_tree_config
        .as_ref()
        .map(|config| config_hash(config, &schema));
    Arc::new(
        flaredb_engine::parquet_segment::ParquetSegment::with_index_cache_and_location(
            data_dir.join("tables").join(table).join(&meta.id),
            schema,
            star_tree_config,
            None,
            meta.row_count,
            Arc::new(StarTreeIndexCache::new(usize::MAX)),
            Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
            Some(Arc::new(BloomFilterCache::new(usize::MAX))),
            Some(Arc::new(RangeIndexCache::new(usize::MAX))),
            meta.parquet_location.clone(),
            meta.size_bytes,
        )
        .with_index_catalog(
            Arc::new(flaredb_engine::index_catalog::ManifestIndexCatalog::empty()),
            table,
            meta.indexes.clone(),
            star_tree_hash.as_deref(),
        ),
    )
}

/// The indexes a sealed fixture table is configured with. They are set on the
/// catalog table and built by the seal.
#[derive(Default, Clone)]
pub struct SealedIndexes {
    pub star_tree: Option<StarTreeConfig>,
    pub inverted: Option<Vec<String>>,
    pub bloom: Option<Vec<flaredb_engine::catalog::BloomFilterColumnConfig>>,
    pub range: Option<Vec<String>>,
}

/// A table whose segments were sealed through `seal_segment`, with the writer's
/// sink kept so a test can read the Iceberg commits back.
pub struct SealedFixture {
    pub harness: OptimizationTestHarness,
    pub sink: Arc<flaredb_engine::iceberg_sink::IcebergSink>,
    pub segments: Vec<flaredb_engine::catalog::SegmentMetadata>,
    pub data_dir: PathBuf,
    pub schema: datafusion::arrow::datatypes::SchemaRef,
}

/// Seal each entry of `segment_batches` as one segment (partition 0, offsets
/// 10, 20, ...) of `table`, register them in a fresh catalog configured with
/// `indexes`, and serve the table through the production session. With
/// `bucket`, the warehouse is `s3://{bucket}/warehouse` in the in-memory store;
/// without, a local warehouse under the data directory. `hot_rows` stay in a
/// live mutable segment registered like a table with active ingestion.
pub async fn build_sealed_fixture(
    table: &str,
    bucket: Option<&str>,
    schema: datafusion::arrow::datatypes::SchemaRef,
    segment_batches: Vec<Vec<datafusion::arrow::record_batch::RecordBatch>>,
    indexes: SealedIndexes,
    hot_rows: Option<datafusion::arrow::record_batch::RecordBatch>,
) -> SealedFixture {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = new_harness_catalog(&data_dir);
    let s3 = bucket.map(in_memory_s3_config);
    let sink = match &s3 {
        Some(config) => s3_warehouse_sink(&data_dir, config, "warehouse").await,
        None => local_warehouse_sink(&data_dir).await,
    };
    sink.create_table(
        &catalog,
        table,
        &schema,
        flaredb_engine::table_settings::TableSettings {
            star_tree: indexes.star_tree.clone(),
            inverted_columns: indexes.inverted.clone(),
            bloom_columns: indexes.bloom.clone(),
            range_columns: indexes.range.clone(),
            ..Default::default()
        },
    )
    .await
    .expect("create table");
    let mut segments = Vec::new();
    for (index, batches) in segment_batches.into_iter().enumerate() {
        let offset = i64::try_from(index + 1).expect("segment index") * 10;
        let meta = seal_with(
            &sink,
            SealSpec::new(&data_dir, table, Arc::clone(&schema), batches, 0, offset)
                .indexes(flaredb_engine::ingestion::flush::SealIndexConfig {
                    star_tree: indexes.star_tree.as_ref(),
                    inverted_index_columns: indexes.inverted.as_deref(),
                    range_index_columns: indexes.range.as_deref(),
                })
                .write_config(flaredb_engine::iceberg_sink::SegmentWriteConfig {
                    bloom_filter_columns: indexes.bloom.as_deref(),
                    ..Default::default()
                }),
        )
        .await;
        catalog
            .write()
            .expect("catalog write")
            .add_segment(table, meta.clone())
            .expect("add segment");
        segments.push(meta);
    }
    let mut mutable_segment = None;
    let mut mutable_list = None;
    let mutable_registry = hot_rows.map(|rows| {
        let segment = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        segment.append(rows, 0).expect("append hot rows");
        mutable_segment = Some(Arc::clone(&segment));
        let list = Arc::new(RwLock::new(vec![segment]));
        mutable_list = Some(Arc::clone(&list));
        let registry: MutableSegmentsRegistry = Arc::new(RwLock::new(
            std::collections::HashMap::from([(table.to_owned(), list)]),
        ));
        registry
    });
    let bitmaps = flaredb_engine::bitmap_registry::new_bitmap_registry();
    let (ctx, inverted_cache, table_providers) = create_test_session_with_bitmaps(
        &catalog,
        &data_dir,
        None,
        mutable_registry,
        s3,
        Arc::clone(&sink),
        Arc::clone(&bitmaps),
    );
    let mut mutable_provider = None;
    if let Some(list) = mutable_list {
        use flaredb_engine::ingestion::live_table::LiveTable;
        use flaredb_engine::table_provider::FlareTable;
        let empty = Vec::new();
        let provider = Arc::new(
            LiveTable::new(Arc::clone(&schema), empty, list)
                .unwrap()
                .with_bitmap_registry(Arc::clone(&bitmaps))
                .with_live_index_caches(&inverted_cache),
        );
        provider
            .refresh_from_catalog(&catalog, table)
            .expect("refresh immutable snapshot from catalog");
        mutable_provider = Some(Arc::clone(&provider));
        ctx.register_table(
            format!("public.{table}"),
            Arc::new(FlareTable::live(Arc::clone(&provider)))
                as Arc<dyn datafusion::catalog::TableProvider>,
        )
        .expect("register mutable table provider override");
        flaredb_engine::ingestion::live_table::register_live_table(
            &table_providers,
            &catalog,
            table,
            provider,
        )
        .expect("register mutable table provider in planner registry");
    }
    SealedFixture {
        harness: OptimizationTestHarness {
            ctx,
            catalog,
            mutable_provider,
            mutable_segment,
            inverted_cache,
            bitmaps,
            tmp_dir: tmp,
        },
        sink,
        segments,
        data_dir,
        schema,
    }
}

/// In-memory S3 store configuration shared with `tests/integration/s3_inmemory_e2e.rs`
/// (the same `IN_MEMORY_ENDPOINT` + fixed test credentials that suite uses).
/// Registering the resulting config on a session mirrors `main.rs` with
/// `--s3-endpoint`/`--s3-bucket` pointed at the in-memory store.
pub fn in_memory_s3_config(
    bucket: &str,
) -> Arc<flaredb_engine::object_storage::ObjectStorageConfig> {
    Arc::new(flaredb_engine::object_storage::ObjectStorageConfig {
        endpoint: flaredb_engine::object_storage::IN_MEMORY_ENDPOINT.to_owned(),
        bucket: bucket.to_owned(),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    })
}

// ---------------------------------------------------------------------------
// S3 events fixture — single source shared by `tests/integration/s3_inmemory_e2e.rs` and
// `tests/integration/plan_baseline.rs` (FLA-194 finding 8: the copies had drifted).
// ---------------------------------------------------------------------------

pub const S3_COUNTRY_CYCLE: [&str; 4] = ["US", "DE", "JP", "BR"];

/// Country for an events-fixture row id: cycles the values of
/// [`S3_COUNTRY_CYCLE`] by id. `rem_euclid` keeps the index in
/// `[0, S3_COUNTRY_CYCLE.len())` for any `i64` (including negatives),
/// matching the original wrapping-cast behaviour without a lossy `as`
/// cast. The cycle length is derived from the array itself — no hand-kept
/// constant to drift (FLA-194 round-2 finding 6).
pub fn s3_country_for(id: i64) -> &'static str {
    let cycle_len = i64::try_from(S3_COUNTRY_CYCLE.len()).expect("cycle length fits in i64");
    S3_COUNTRY_CYCLE
        [usize::try_from(id.rem_euclid(cycle_len)).expect("remainder is within the cycle length")]
}

pub fn s3_events_schema() -> datafusion::arrow::datatypes::SchemaRef {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

/// One S3 events batch with `rows` rows: `event_id` in `[base, base + rows)`,
/// country cycling the four values by id, `amount = id % 50`.
pub fn s3_events_batch(base: i64, rows: i64) -> datafusion::arrow::record_batch::RecordBatch {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::record_batch::RecordBatch;

    let ids: Vec<i64> = (base..base + rows).collect();
    let countries: Vec<&str> = ids.iter().map(|id| s3_country_for(*id)).collect();
    let amounts: Vec<i64> = ids.iter().map(|id| id % 50).collect();
    RecordBatch::try_new(
        s3_events_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(countries)),
            Arc::new(Int64Array::from(amounts)),
        ],
    )
    .expect("build S3 events batch")
}

// ---------------------------------------------------------------------------
// Upsert table fixture (the reset design's "an upsert table") — shared by
// `tests/integration/query_path_e2e.rs` (fla189_managed_nullable_count_and_mutable_invalidation)
// and `tests/integration/plan_baseline.rs` (FLA-194 finding 3: the fixture lived only in
// the e2e test, so the baseline had no upsert-table case).
// ---------------------------------------------------------------------------

/// Sealed segment CSV: clickstream schema with a nullable `duration_ms` (the
/// second row's duration is NULL).
pub const UPSERT_NULLABLE_TABLE_CSV: &str = "\
country,device,browser,page_url,duration_ms
US,mobile,Chrome,/a,10
US,mobile,Chrome,/b,
";

/// Mutable-segment CSV in upsert mode: `/a` re-upserted with duration 20,
/// `/b` again with a NULL duration.
pub const UPSERT_NULLABLE_MUTABLE_CSV: &str = "\
country,device,browser,page_url,duration_ms
US,mobile,Chrome,/a,20
US,mobile,Chrome,/b,
";

/// Build the upsert-nullable harness exactly like the e2e fixture: clickstream
/// schema, star-tree config, upsert-mode mutable segment.
pub async fn build_upsert_nullable_harness() -> OptimizationTestHarness {
    let mut builder = OptimizationTestHarness::builder()
        .table("t", UPSERT_NULLABLE_TABLE_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .mutable_segment(UPSERT_NULLABLE_MUTABLE_CSV);
    builder.upsert_mutable = true;
    builder.build().await
}

/// Build an S3-backed plan harness (FLA-194): one table whose single sealed
/// segment goes through the production seal — one Iceberg commit into an
/// `s3://` warehouse in the in-memory object store (no local `data.parquet`),
/// star-tree index built locally from the in-memory batch — and served
/// through [`create_test_session`] with the S3 store registered, mirroring
/// `main.rs` when S3 is configured. The returned harness plans queries
/// exactly like the CSV-backed harnesses.
pub async fn build_s3_plan_harness(
    bucket: &str,
    table: &str,
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
    star_tree_config: Option<StarTreeConfig>,
) -> OptimizationTestHarness {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = new_harness_catalog(&data_dir);

    let config = in_memory_s3_config(bucket);
    let sink = s3_warehouse_sink(&data_dir, &config, &format!("{table}-warehouse")).await;
    sink.create_table(
        &catalog,
        table,
        &schema,
        flaredb_engine::table_settings::TableSettings {
            star_tree: star_tree_config.clone(),
            ..Default::default()
        },
    )
    .await
    .expect("create table");
    let meta = seal_with(
        &sink,
        SealSpec::new(&data_dir, table, schema, batches, 0, 0).indexes(
            flaredb_engine::ingestion::flush::SealIndexConfig {
                star_tree: star_tree_config.as_ref(),
                ..Default::default()
            },
        ),
    )
    .await;

    {
        let mut cat = catalog.write().expect("catalog write");
        cat.add_segment(table, meta).expect("add segment");
    }

    let bitmaps = flaredb_engine::bitmap_registry::new_bitmap_registry();
    let (ctx, inverted_cache, _table_providers) = create_test_session_with_bitmaps(
        &catalog,
        &data_dir,
        None,
        None,
        Some(Arc::clone(&config)),
        Arc::clone(&sink),
        Arc::clone(&bitmaps),
    );

    OptimizationTestHarness {
        ctx,
        catalog,
        mutable_provider: None,
        mutable_segment: None,
        inverted_cache,
        bitmaps,
        tmp_dir: tmp,
    }
}

pub const CLICKSTREAM_CSV: &str = "\
country,device,browser,page_url,duration_ms
US,mobile,Chrome,/home,100
US,desktop,Firefox,/about,200
US,mobile,Safari,/home,300
US,tablet,Chrome,/cart,150
DE,desktop,Chrome,/home,400
DE,mobile,Firefox,/about,500
DE,tablet,Safari,/cart,250
JP,mobile,Chrome,/home,600
JP,desktop,Edge,/about,700
BR,mobile,Safari,/cart,800
";

pub const CLICKSTREAM_BATCH2: &str = "\
country,device,browser,page_url,duration_ms
US,desktop,Chrome,/pricing,350
DE,mobile,Chrome,/docs,450
JP,tablet,Firefox,/blog,550
";

pub fn clickstream_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "country".to_owned(),
            "device".to_owned(),
            "browser".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Count,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 10,
    }
}

pub async fn build_indexed_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await
}

pub const EVENTS_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-05-25 10:00:00,click,1,100
2026-05-25 14:30:00,view,2,200
2026-05-26 09:00:00,click,3,300
2026-05-26 11:00:00,purchase,1,400
2026-05-27 08:00:00,view,2,500
2026-05-27 16:00:00,click,3,600
2026-05-28 12:00:00,view,1,700
2026-05-28 20:00:00,purchase,2,800
";

pub fn events_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig::legacy(
        "event_time",
        "event_date",
        TransformFunction::DateFromTimestamp,
    )]
}

pub fn events_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["event_date".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

pub async fn build_events_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(events_transform_configs())
        .star_tree_config(events_star_tree_config())
        .build()
        .await
}

/// The FLA-91 events fixture with a mutable segment holding `mutable_rows`
/// (the empty string is the post-flush state). One builder for the whole
/// pruning corpus — the chain had been copied three times in each test
/// file (FLA-194 round-3 finding 2).
pub async fn build_fla91_events_harness(mutable_rows: &str) -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(events_transform_configs())
        .star_tree_config(events_star_tree_config())
        .mutable_segment(mutable_rows)
        .build()
        .await
}

pub const PRUNING_CSV_OLD: &str = "\
tenant_id,event_type,event_time,country,value
acme,page_view,2026-01-01 10:00:00,US,100
acme,click,2026-01-01 11:00:00,US,200
acme,page_view,2026-01-01 12:00:00,US,300
acme,click,2026-01-01 13:00:00,US,400
acme,page_view,2026-01-01 14:00:00,US,500
";

pub const PRUNING_CSV_RECENT: &str = "\
tenant_id,event_type,event_time,country,value
acme,page_view,2026-06-01 10:00:00,DE,600
acme,click,2026-06-01 11:00:00,DE,700
acme,page_view,2026-06-01 12:00:00,DE,800
";

pub fn pruning_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "tenant_id".to_owned(),
            "event_type".to_owned(),
            "country".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
        ],
        max_leaf_records: 1,
    }
}

/// Star-tree config for timestamp pruning tests.
///
/// Uses `event_date` (derived from `event_time` via `DateFromTimestamp`)
/// as a dimension. The optimizer translates `event_time >= '...'` range
/// predicates to `event_date >= '...'`, and `stats_prune()` checks the
/// Parquet column statistics on `event_date`.
pub fn pruning_star_tree_config_with_time() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "tenant_id".to_owned(),
            "event_type".to_owned(),
            "event_date".to_owned(),
            "country".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
        ],
        max_leaf_records: 1,
    }
}

pub fn pruning_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig::legacy(
        "event_time",
        "event_date",
        TransformFunction::DateFromTimestamp,
    )]
}

/// Build a two-segment harness for timestamp pruning tests.
///
/// Segment 1: old data (2026-01-01) → `event_date` = "2026-01-01"
/// Segment 2: recent data (2026-06-01) → `event_date` = "2026-06-01"
///
/// The optimizer translates `event_time >= '2026-05-01 00:00:00'` to
/// `event_date >= '2026-05-01'`, and `stats_prune()` checks `event_date`
/// column statistics to prune segment 1 whose max is "2026-01-01".
pub async fn build_time_pruning_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", PRUNING_CSV_OLD)
        .extra_segment(PRUNING_CSV_RECENT)
        .transform_configs(pruning_transform_configs())
        .star_tree_config(pruning_star_tree_config_with_time())
        .build()
        .await
}

/// Build a two-segment harness for string equality pruning tests.
///
/// Segment 1: all rows have country = 'US'
/// Segment 2: all rows have country = 'DE'
pub async fn build_country_pruning_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", PRUNING_CSV_OLD)
        .extra_segment(PRUNING_CSV_RECENT)
        .star_tree_config(pruning_star_tree_config())
        .build()
        .await
}

/// CSV test data for inverted index tests. No star-tree config — the inverted
/// index on `tenant_id` is the only index available.
pub const INVERTED_CSV: &str = "\
tenant_id,event_type,value
acme,click,100
acme,view,200
acme,click,300
globex,view,400
globex,purchase,500
initech,click,600
";

/// Build a harness with inverted index on `tenant_id` but NO star-tree config.
pub async fn build_inverted_index_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("inv", INVERTED_CSV)
        .inverted_index_columns(vec!["tenant_id".to_owned()])
        .build()
        .await
}

/// CSV data for segment 1: values 10, 30, 50, 70, 90
pub const TOPK_CSV_SEG1: &str = "\
name,value
alice,10
carol,30
eve,50
grace,70
iris,90
";

/// CSV data for segment 2: values 20, 40, 60, 80, 100
pub const TOPK_CSV_SEG2: &str = "\
name,value
bob,20
dave,40
frank,60
henry,80
jack,100
";

pub const FLA87_CSV: &str = "\
event_time,event_type,value
2026-06-01 10:05:00,click,100
2026-06-01 10:30:00,view,100
2026-06-01 11:10:00,click,100
2026-06-01 11:45:00,view,100
2026-06-01 12:15:00,click,100
2026-06-01 12:50:00,view,100
2026-06-01 13:05:00,click,100
2026-06-01 13:40:00,view,100
2026-06-01 14:20:00,click,100
2026-06-01 14:55:00,view,100
2026-06-01 15:10:00,click,100
2026-06-01 15:45:00,view,100
";

pub async fn build_fla87_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", FLA87_CSV)
        .transform_configs(vec![
            TransformConfig::legacy(
                "event_time",
                "event_date",
                TransformFunction::DateFromTimestamp,
            ),
            TransformConfig::legacy(
                "event_time",
                "event_hour",
                TransformFunction::HourFromTimestamp,
            ),
        ])
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec![
                "event_date".to_owned(),
                "event_hour".to_owned(),
                "event_type".to_owned(),
            ],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "value".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 1,
        })
        .build()
        .await
}

/// Distinct sessions: 2026-05-25 has 20 (`old_0..old_19`), 2026-05-27 has 8
/// (`new_0..new_7`); 28 total, NOTHING on 2026-05-26 (a gap inside the
/// segment's min/max, so a range targeting it survives stats pruning yet
/// matches zero rows). Each session appears in 2 rows. Even-indexed
/// sessions are `click`, odd are `view`; `i % 4 < 2` is tenant `acme`
/// (14 sessions), the rest `beta`.
pub fn fla90_events_csv() -> String {
    let mut csv = String::from("event_time,event_type,tenant,session_id,duration_ms\n");
    for (date, count, prefix) in [("2026-05-25", 20, "old"), ("2026-05-27", 8, "new")] {
        for i in 0..count {
            let etype = if i % 2 == 0 { "click" } else { "view" };
            let tenant = if i % 4 < 2 { "acme" } else { "beta" };
            for minute in [10, 40] {
                writeln!(
                    csv,
                    "{date} 11:{minute}:00,{etype},{tenant},{prefix}_{i},100"
                )
                .expect("writing to a String cannot fail");
            }
        }
    }
    csv
}

/// Build the events harness for the FLA-90 tests, then delete the star-tree
/// index files so every segment takes the scan path while the optimizer
/// still rewrites the query to `SegmentQuery`.
/// Star-tree config for the FLA-90 scan-path events fixture.
pub fn fla90_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "event_date".to_owned(),
            "tenant".to_owned(),
            "event_type".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "session_id".to_owned(),
                functions: vec![AggregationFunction::DistinctCountHll],
            },
        ],
        max_leaf_records: 2,
    }
}

/// Delete the star-tree index files for `table` so every segment scans.
/// Shared by `query_path_e2e.rs`, `plan_baseline.rs`, and
/// [`build_fla90_scan_harness`] (FLA-194 round-2 finding 4: the copies had
/// drifted into three places).
/// Remove every segment's star-tree index and clear the recorded state, so a
/// later plan takes the scan fallback.
pub fn delete_star_tree_indexes(h: &OptimizationTestHarness, table: &str) {
    let segments = h
        .catalog
        .read()
        .expect("catalog read")
        .get_table(table)
        .expect("fixture table")
        .segments()
        .to_vec();
    for segment in segments {
        let seg_dir = h
            .tmp_dir
            .path()
            .join("data/tables")
            .join(table)
            .join(&segment.id);
        if let Some(state) = segment.indexes.star_tree.as_ref() {
            for file in &state.files {
                let path = seg_dir.join(file);
                if path.exists() {
                    std::fs::remove_file(path).expect("remove star-tree index");
                }
            }
        }
        h.catalog
            .write()
            .expect("catalog write")
            .set_segment_index(
                table,
                &segment.id,
                flaredb_engine::index_state::SidecarKind::StarTree,
                None,
            )
            .expect("clear recorded star-tree");
    }
}

pub async fn build_fla90_scan_harness() -> OptimizationTestHarness {
    let h = OptimizationTestHarness::builder()
        .table("events", &fla90_events_csv())
        .transform_configs(vec![TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromTimestamp,
        )])
        .star_tree_config(fla90_star_tree_config())
        .build()
        .await;

    h.ctx
        .register_udaf(flaredb_engine::udaf::distinctcounthll_udaf_owned());

    delete_star_tree_indexes(&h, "events");

    h
}

/// Mutable-segment rows in the FULL events schema (base + derived
/// `event_date`), as the ingestion task appends post-transform batches.
pub const MUTABLE_ROWS_JUNE: &str = "\
event_time,event_type,user_id,duration_ms,event_date
2026-06-15 10:00:00,click,7,900,2026-06-15
2026-06-15 11:00:00,view,8,950,2026-06-15
";

/// Five rows across three hours of 2026-06-10. Hand-computed expectations in
/// the tests reference these rows by their timestamp.
pub const FLA93_EVENTS_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-06-10 06:30:00,click,1,10
2026-06-10 07:05:00,click,2,100
2026-06-10 07:30:00,view,3,200
2026-06-10 07:45:00,click,4,400
2026-06-10 08:15:00,view,5,800
";

pub fn fla93_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig::legacy(
        "event_time",
        "event_hour",
        TransformFunction::HourFromTimestamp,
    )]
}

pub fn fla93_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["event_hour".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

/// Events harness with an HOUR-granularity transform (`event_time` →
/// `event_hour`), the granularity where misaligned live-window bounds bite.
pub async fn build_fla93_hour_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", FLA93_EVENTS_CSV)
        .transform_configs(fla93_transform_configs())
        .star_tree_config(fla93_star_tree_config())
        .build()
        .await
}

/// Mutable-segment rows in the FULL fla93 events schema (base + derived
/// `event_hour`), as the ingestion task appends post-transform batches.
pub const FLA93_MUTABLE_ROWS: &str = "\
event_time,event_type,user_id,duration_ms,event_hour
2026-06-10 09:05:00,click,7,32,2026-06-10 09
2026-06-10 09:40:00,view,8,64,2026-06-10 09
";

/// FLA-93 fixture WITH a live mutable segment — the harness of
/// `fla93_misaligned_bound_filters_mutable_segment_rows_exactly`, FLA-103,
/// the FLA-189 derived-hour full-schema test, and the plan baseline's
/// mutable-segment cases (FLA-194 round-2 finding 4: the copies lived in
/// `query_path_e2e.rs` and `plan_baseline.rs`).
pub async fn build_fla93_mutable_harness() -> OptimizationTestHarness {
    let builder = OptimizationTestHarness::builder()
        .table("events", FLA93_EVENTS_CSV)
        .transform_configs(fla93_transform_configs())
        .star_tree_config(fla93_star_tree_config())
        .mutable_segment(FLA93_MUTABLE_ROWS);
    builder.build().await
}

pub const RANGE_INDEX_CSV: &str = "\
tenant_id,event_type,value
acme,click,100
acme,view,200
acme,click,300
globex,view,400
globex,purchase,500
initech,click,600
";

/// Build a harness with range index on `value` but NO star-tree config.
pub async fn build_range_index_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("ri", RANGE_INDEX_CSV)
        .range_index_columns(vec!["value".to_owned()])
        .build()
        .await
}

/// Harness with BOTH an inverted index on `tenant_id` AND a range index on
/// `value`, for the composed-index COUNT(*) case.
pub async fn build_composite_index_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("ri", RANGE_INDEX_CSV)
        .inverted_index_columns(vec!["tenant_id".to_owned()])
        .range_index_columns(vec!["value".to_owned()])
        .build()
        .await
}

/// Segment 1: 2026-06-01 00:10:00.000 → 2026-06-02 11:59:59.999.
/// durations 10, 20, 40 (sum 70). Users u1, u2, u3.
pub const FLA106_SEG1_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-06-01 00:10:00.000,click,u1,10
2026-06-01 09:00:00.500,view,u2,20
2026-06-02 11:59:59.999,click,u3,40
";

/// Segment 2: 2026-06-02 12:00:00.000 → 2026-06-02 23:00:00.000.
/// durations 80, 160, 320 (sum 560). Users u3, u4, u5 (u3 also in SEG1).
pub const FLA106_SEG2_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-06-02 12:00:00.000,view,u3,80
2026-06-02 15:30:00.250,click,u4,160
2026-06-02 23:00:00.000,view,u5,320
";

/// Segment 3: 2026-06-03 01:00:00.000 → 2026-06-03 21:00:00.000.
/// durations 640, 1280, 2560 (sum 4480). Users u1, u6, u7.
pub const FLA106_SEG3_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-06-03 01:00:00.000,click,u1,640
2026-06-03 08:45:10.123,view,u6,1280
2026-06-03 21:00:00.000,click,u7,2560
";

/// Mutable-segment rows (FULL schema: base + derived `event_date`), the
/// most recent data. durations 5120, 10240. Users u1 (repeat), u8.
pub const FLA106_MUTABLE_ROWS: &str = "\
event_time,event_type,user_id,duration_ms,event_date
2026-06-03 22:00:00.000,click,u1,5120,2026-06-03
2026-06-03 22:30:00.500,view,u8,10240,2026-06-03
";

pub fn fla106_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig::legacy(
        "event_time",
        "event_date",
        TransformFunction::DateFromTimestamp,
    )]
}

pub fn fla106_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["event_date".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Count,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "user_id".to_owned(),
                functions: vec![AggregationFunction::DistinctCountHll],
            },
        ],
        max_leaf_records: 2,
    }
}

/// Three immutable segments with disjoint `event_time` ranges, day-granule
/// transform, star-tree on every segment.
pub async fn build_fla106_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", FLA106_SEG1_CSV)
        .extra_segment(FLA106_SEG2_CSV)
        .extra_segment(FLA106_SEG3_CSV)
        .transform_configs(fla106_transform_configs())
        .star_tree_config(fla106_star_tree_config())
        .build()
        .await
}

/// Same harness plus a live mutable segment with in-window rows.
pub async fn build_fla106_harness_with_mutable() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", FLA106_SEG1_CSV)
        .extra_segment(FLA106_SEG2_CSV)
        .extra_segment(FLA106_SEG3_CSV)
        .transform_configs(fla106_transform_configs())
        .star_tree_config(fla106_star_tree_config())
        .mutable_segment(FLA106_MUTABLE_ROWS)
        .build()
        .await
}

pub const FLA189_SEALED: &str = "event_hour,event_type,duration_ms,session\n2026-10-29 13,click,10,a\n2026-10-29 14,view,20,b\n2026-10-29 15,click,30,a\n";

pub const FLA189_SECOND: &str = "event_hour,event_type,duration_ms,session\n2026-10-29 13,view,40,b\n2026-10-29 14,click,50,c\n";

pub const FLA189_HOT: &str = "event_hour,event_type,duration_ms,session\n2026-10-29 13,click,60,a\n2026-10-29 14,view,70,d\n";

/// Star-tree config for the FLA-189 frozen fixture (hour-bucketed events with
/// a live mutable tail).
pub fn fla189_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["event_hour".into(), "event_type".into()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".into(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "duration_ms".into(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
            MetricAggregation {
                column: "session".into(),
                functions: vec![AggregationFunction::DistinctCountHll],
            },
        ],
        max_leaf_records: 1,
    }
}

pub async fn fla189_harness(hot: &str, partial: bool) -> OptimizationTestHarness {
    let mut builder = OptimizationTestHarness::builder()
        .table("events", FLA189_SEALED)
        .extra_segment(FLA189_SECOND)
        .mutable_segment(hot)
        .star_tree_config(fla189_star_tree_config());
    if partial {
        builder = builder.skip_index_on_second_segment();
    }
    let harness = builder.build().await;
    harness
        .ctx
        .register_udaf(flaredb_engine::udaf::distinctcounthll_udaf_owned());
    harness
}

// ---------------------------------------------------------------------------
// Shared test data: FLA-191 clickstream-shaped fixture (COUNT(column) NULL handling)
// ---------------------------------------------------------------------------

/// Second segment for the multi-segment inverted-index test.
pub const INVERTED_CSV2: &str = "\
tenant_id,event_type,value
acme,purchase,700
globex,click,800
";

pub fn fla191_config() -> StarTreeConfig {
    let mut config = clickstream_star_tree_config();
    config.metric_aggregations.push(MetricAggregation {
        column: "session".to_owned(),
        functions: vec![AggregationFunction::DistinctCountHll],
    });
    config
}

pub fn fla191_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/fla191")
        .join(name)
}

/// The first batch of a FLA-191 fixture Parquet file. Shared so
/// `query_path_e2e` and the plan baseline use one reader (FLA-194
/// round-3 finding 3).
pub fn fla191_read_raw(name: &str) -> datafusion::arrow::record_batch::RecordBatch {
    datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(fla191_fixture(name)).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .next()
    .unwrap()
    .unwrap()
}

/// The `raw.parquet` fixture batch — the FLA-191 ground truth.
pub fn fla191_raw_batch() -> datafusion::arrow::record_batch::RecordBatch {
    fla191_read_raw("raw.parquet")
}

// ---------------------------------------------------------------------------
// Shared fixture builders: clickstream variants (FLA-194 final-sweep finding)
//
// `plan_baseline.rs` had copied these harness chains from `query_path_e2e.rs`
// verbatim; both files now build them here.
// ---------------------------------------------------------------------------

/// Multi-segment clickstream star-tree fixture — the chain
/// `metadata_count_star_multi_segment_result_correct` and the plan
/// baseline's metadata case share.
pub async fn build_clickstream_multi_segment_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .extra_segment(CLICKSTREAM_BATCH2)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await
}

/// Multi-segment clickstream star-tree fixture with the second segment's
/// index skipped — the partial-index case (`partial_index_one_of_two_segments`).
pub async fn build_clickstream_partial_index_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .extra_segment(CLICKSTREAM_BATCH2)
        .star_tree_config(clickstream_star_tree_config())
        .skip_index_on_second_segment()
        .build()
        .await
}

/// `country` is both a star-tree split dimension and inverted-indexed on the
/// single clickstream segment — the star-servable filtered-COUNT fixture
/// (`star_servable_filtered_count_not_inverted_count_path`).
pub async fn build_clickstream_star_servable_inverted_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .inverted_index_columns(vec!["country".to_owned()])
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await
}

/// The same fixture plus a second segment — the non-inverted-dimension
/// pruning case (`device_predicate_non_inverted`).
pub async fn build_clickstream_star_servable_two_segment_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .inverted_index_columns(vec!["country".to_owned()])
        .extra_segment(CLICKSTREAM_BATCH2)
        .build()
        .await
}

/// Two-segment fixture with only `country` inverted-indexed (no star-tree
/// config) — the inverted-index pruning case
/// (`can_prune_still_loads_inverted_for_inverted_dimension`).
pub async fn build_clickstream_inverted_two_segment_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .inverted_index_columns(vec!["country".to_owned()])
        .extra_segment(CLICKSTREAM_BATCH2)
        .build()
        .await
}

/// Two-segment inverted-index fixture — the multi-segment inverted COUNT(*) plan.
pub async fn build_inverted_index_multi_segment_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("inv", INVERTED_CSV)
        .extra_segment(INVERTED_CSV2)
        .inverted_index_columns(vec!["tenant_id".to_owned()])
        .build()
        .await
}

/// Two-segment `TopK` fixture (`TOPK_CSV_SEG1` / `TOPK_CSV_SEG2`) — the plan
/// baseline's `TopK` and EXPLAIN-output cases and the query-path suite's
/// `TopK` test share it.
pub async fn build_topk_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("topk", TOPK_CSV_SEG1)
        .extra_segment(TOPK_CSV_SEG2)
        .build()
        .await
}

// ---------------------------------------------------------------------------
// Shared fixture builders: events transform variants (FLA-194 final sweep)
// ---------------------------------------------------------------------------

/// The clickstream-shaped events table derived by an `HourFromTimestamp`
/// transform on `event_time`, star-tree keyed on the derived hour.
pub fn hour_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig::legacy(
        "event_time",
        "event_hour",
        TransformFunction::HourFromTimestamp,
    )]
}

pub fn hour_transform_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["event_hour".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

/// `EVENTS_CSV` with the derived `event_hour` dimension and its star-tree.
pub async fn build_hour_transform_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(hour_transform_configs())
        .star_tree_config(hour_transform_star_tree_config())
        .build()
        .await
}

/// The same table derived by a `DateFormat` transform expression instead.
pub fn date_format_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig {
        derived_column: "event_date".to_owned(),
        expression: TransformExpression::DateFormat {
            column: "event_time".to_owned(),
            pattern: "%Y-%m-%d".to_owned(),
        },
    }]
}

pub fn date_format_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["event_date".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

/// `EVENTS_CSV` with the `DateFormat`-derived `event_date` dimension.
pub async fn build_date_format_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(date_format_transform_configs())
        .star_tree_config(date_format_star_tree_config())
        .build()
        .await
}

// ---------------------------------------------------------------------------
// Shared fixture builders: HLL fixtures (FLA-194 final sweep)
// ---------------------------------------------------------------------------

/// The generated tenant/date/hour/country HLL fixture: every
/// (date, hour, country) bucket's session set repeated five times, so many
/// rows share few distinct sessions across the starred `event_date` level.
pub fn hll_grouped_deeper_dim_csv() -> String {
    let mut csv = String::from("tenant,event_time,country,session_id,duration_ms\n");
    let dates = ["2026-05-26", "2026-05-27"];
    // (hour, country) -> its own session set, reused across both dates.
    let buckets: [(&str, &str, &[&str]); 4] = [
        ("10", "US", &["s_us_10_a", "s_us_10_b", "s_us_10_c"]),
        ("11", "US", &["s_us_11_a", "s_us_11_b", "s_us_11_c"]),
        ("10", "DE", &["s_de_10_a", "s_de_10_b"]),
        ("11", "DE", &["s_de_11_a", "s_de_11_b"]),
    ];
    for date in dates {
        for (hour, country, sessions) in buckets {
            // Repeat each bucket's sessions several times: many rows, few
            // distinct.
            for _ in 0..5 {
                for s in sessions {
                    writeln!(csv, "A,{date} {hour}:30:00,{country},{s},100")
                        .expect("writing to a String cannot fail");
                }
            }
        }
    }
    csv
}

/// Two transforms (date + hour) over `event_time`, with the split order
/// `[tenant, event_date, event_hour, country]`: `event_date` is starred while
/// `event_hour` is grouped and `country` filtered — the deeper-dimension HLL
/// scoping fixture. `max_leaf_records: 2` forces star nodes at intermediate
/// dimensions.
pub fn hll_grouped_deeper_dim_transform_configs() -> Vec<TransformConfig> {
    vec![
        TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromTimestamp,
        ),
        TransformConfig::legacy(
            "event_time",
            "event_hour",
            TransformFunction::HourFromTimestamp,
        ),
    ]
}

pub fn hll_grouped_deeper_dim_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "tenant".to_owned(),
            "event_date".to_owned(),
            "event_hour".to_owned(),
            "country".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "session_id".to_owned(),
                functions: vec![AggregationFunction::DistinctCountHll],
            },
        ],
        // Small leaf -> forces star nodes at intermediate dimensions, which
        // is what triggers the scoping decision under test.
        max_leaf_records: 2,
    }
}

/// The deeper-dimension HLL fixture with its UDAF registered.
pub async fn build_hll_grouped_deeper_dim_harness() -> OptimizationTestHarness {
    let h = OptimizationTestHarness::builder()
        .table("events", &hll_grouped_deeper_dim_csv())
        .transform_configs(hll_grouped_deeper_dim_transform_configs())
        .star_tree_config(hll_grouped_deeper_dim_star_tree_config())
        .build()
        .await;
    h.ctx
        .register_udaf(flaredb_engine::udaf::distinctcounthll_udaf_owned());
    h
}

/// Two generated segments of the same shape: tenant A, 100 distinct
/// `bucket` values per segment, but only 10 distinct `session` values
/// overall — so `DISTINCTCOUNTHLL(session)` must merge sketches, not sum
/// per-segment estimates.
pub fn hll_multi_segment_csvs() -> (String, String) {
    let mut csv1 = String::from("tenant,bucket,session\n");
    for i in 0..100 {
        writeln!(csv1, "A,b{i},s{}", i % 10).expect("writing to a String cannot fail");
    }
    let mut csv2 = String::from("tenant,bucket,session\n");
    for i in 100..200 {
        writeln!(csv2, "A,b{i},s{}", i % 10).expect("writing to a String cannot fail");
    }
    (csv1, csv2)
}

pub fn hll_multi_segment_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["tenant".to_owned(), "bucket".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "session".to_owned(),
            functions: vec![AggregationFunction::DistinctCountHll],
        }],
        max_leaf_records: 10,
    }
}

/// The multi-segment HLL fixture with its UDAF registered.
pub async fn build_hll_multi_segment_harness() -> OptimizationTestHarness {
    let (csv1, csv2) = hll_multi_segment_csvs();
    let h = OptimizationTestHarness::builder()
        .table("t", &csv1)
        .extra_segment(&csv2)
        .star_tree_config(hll_multi_segment_star_tree_config())
        .build()
        .await;
    h.ctx
        .register_udaf(flaredb_engine::udaf::distinctcounthll_udaf_owned());
    h
}

// ---------------------------------------------------------------------------
// Plan rendering for with/without-rule comparisons (FLA-195)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod comparison_rendering_tests {
    use super::{canonicalise_file_groups, normalise_plan_text};

    #[test]
    fn file_groups_become_layout_independent_but_keep_coverage_facts() {
        // Group order and membership differ; files and group count do not.
        assert_eq!(
            canonicalise_file_groups(
                "DataSourceExec: file_groups={2 groups: [[b.parquet], [a.parquet]]}"
            ),
            canonicalise_file_groups(
                "DataSourceExec: file_groups={2 groups: [[a.parquet], [b.parquet]]}"
            )
        );
        // WHICH file the partitioner splits is positional, so the same total
        // coverage must normalise identically regardless of the split point.
        assert_eq!(
            canonicalise_file_groups(
                "DataSourceExec: file_groups={4 groups: [[a.parquet:0..10, b.parquet:0..5], [b.parquet:5..15], [c.parquet:0..10], [d.parquet:0..10]]}"
            ),
            canonicalise_file_groups(
                "DataSourceExec: file_groups={4 groups: [[a.parquet:0..5, b.parquet:0..5], [a.parquet:5..10, b.parquet:5..15], [c.parquet:0..10], [d.parquet:0..10]]}"
            )
        );
        // Reading less of a file is different work and stays different.
        assert_ne!(
            canonicalise_file_groups("DataSourceExec: file_groups={1 groups: [[a.parquet:0..10]]}"),
            canonicalise_file_groups("DataSourceExec: file_groups={1 groups: [[a.parquet:0..20]]}")
        );
        // A missing file is a different plan and stays different.
        assert_ne!(
            canonicalise_file_groups(
                "DataSourceExec: file_groups={1 groups: [[a.parquet, b.parquet]]}"
            ),
            canonicalise_file_groups("DataSourceExec: file_groups={1 groups: [[a.parquet]]}")
        );
        // A different group count is a different plan and stays different.
        assert_ne!(
            canonicalise_file_groups("DataSourceExec: file_groups={1 group: [[a.parquet]]}"),
            canonicalise_file_groups(
                "DataSourceExec: file_groups={2 groups: [[a.parquet], [b.parquet]]}"
            )
        );
        // Lines without file groups pass through untouched.
        assert_eq!(
            canonicalise_file_groups("SortExec: TopK(fetch=3), expr=[value@1 ASC NULLS LAST]"),
            "SortExec: TopK(fetch=3), expr=[value@1 ASC NULLS LAST]"
        );
    }

    /// The normaliser must not hide a real plan difference: every operator,
    /// `fetch` value and node count survives the full multi-line path, so a
    /// plan that differs only by one `fetch` number still differs.
    #[test]
    fn unrelated_plan_differences_survive() {
        let fetch_three = "SortPreservingMergeExec: [v@0 ASC], fetch=3\n\
                           \x20   SortExec: TopK(fetch=3), expr=[v@0 ASC], preserve_partitioning=[true]\n\
                           \x20     DataSourceExec: file_groups={2 groups: [[a.parquet, b.parquet]]}";
        let fetch_four = "SortPreservingMergeExec: [v@0 ASC], fetch=4\n\
                          \x20   SortExec: TopK(fetch=4), expr=[v@0 ASC], preserve_partitioning=[true]\n\
                          \x20     DataSourceExec: file_groups={2 groups: [[a.parquet, b.parquet]]}";
        assert_ne!(
            normalise_plan_text(fetch_three),
            normalise_plan_text(fetch_four)
        );

        // A different set of files behind the same group count differs.
        let two_files = "DataSourceExec: file_groups={2 groups: [[a.parquet, b.parquet]]}";
        let one_file = "DataSourceExec: file_groups={2 groups: [[a.parquet]]}";
        assert_ne!(
            normalise_plan_text(two_files),
            normalise_plan_text(one_file)
        );

        // The one layout difference it DOES erase, it erases across lines too.
        let groups_ab = "DataSourceExec: file_groups={2 groups: [[a.parquet], [b.parquet]]}";
        let groups_ba = "DataSourceExec: file_groups={2 groups: [[b.parquet], [a.parquet]]}";
        assert_eq!(
            normalise_plan_text(groups_ab),
            normalise_plan_text(groups_ba)
        );
    }
}

// ---------------------------------------------------------------------------
// Shared counting object store (FLA-198)
// ---------------------------------------------------------------------------

/// An `ObjectStore` wrapper that records what a test's reads actually issue.
///
/// Four suites had their own copy of this wrapper (decoded-column cache, point
/// filter pushdown, native scan cache, and the FLA-198 bloom measurement), each
/// recording a slightly different subset. This one covers all of them:
///
/// - [`Self::reads`] / [`Self::heads`]: monotonic counters, for "this warm query
///   must read zero Parquet bytes" style assertions.
/// - [`Self::ranged_reads`]: every non-HEAD read as `(path, had_range)`, for tests
///   that assert which object a request touched and whether it was ranged.
/// - [`Self::set_object_layout`] plus [`Self::classified_reads`]: optional
///   footer/bloom/data classification, for the bloom measurement. Objects with no
///   recorded layout are simply not classified; the counters above still apply.
///
/// It delegates every other method to the wrapped store, so it is a transparent
/// pass-through for the caller's storage semantics. Reads are counted at the same
/// `get_opts` choke point `get_range`/`get_ranges` funnel through, so a coalesced
/// multi-range read counts once, exactly as the store issued it.
#[derive(Debug)]
pub struct CountingObjectStore {
    inner: Arc<dyn object_store::ObjectStore>,
    reads: std::sync::atomic::AtomicUsize,
    heads: std::sync::atomic::AtomicUsize,
    ranged_reads: std::sync::Mutex<Vec<(String, bool)>>,
    layout: std::sync::Mutex<std::collections::HashMap<String, ObjectLayout>>,
    classified: std::sync::Mutex<Vec<ClassifiedRead>>,
}

/// Resolve a requested `GetRange` against the object's size, so every read form
/// becomes a concrete byte range that can be classified.
///
/// `None` means "the whole object", which is the most important case to resolve:
/// a full fetch of a bloom-negative candidate is exactly the raw-data read these
/// tests exist to rule out.
fn resolve_read_range(
    requested: Option<&object_store::GetRange>,
    size: u64,
) -> Option<std::ops::Range<u64>> {
    match requested {
        Some(object_store::GetRange::Bounded(range)) => Some(range.clone()),
        // Open-ended: everything from `offset` to EOF.
        Some(object_store::GetRange::Offset(offset)) => Some((*offset).min(size)..size),
        // The last `n` bytes.
        Some(object_store::GetRange::Suffix(n)) => Some(size.saturating_sub(*n)..size),
        None => Some(0..size),
    }
}

/// Where the interesting bytes are in one object, for read classification.
#[derive(Debug, Clone)]
pub struct ObjectLayout {
    /// Total object size.
    pub size: u64,
    /// The Parquet footer byte range: from the start of the metadata to EOF.
    ///
    /// A footer load is normally TWO reads — the trailing 8 bytes (metadata
    /// length and magic, which end at EOF) and the metadata block before them.
    /// Classifying only reads that end at EOF therefore mistakes the metadata
    /// block for row data, so the whole trailing region is recorded instead.
    pub footer: std::ops::Range<u64>,
    /// Byte ranges holding embedded Parquet bloom bitsets.
    pub bloom: Vec<std::ops::Range<u64>>,
}

/// What class of bytes one read touched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadKind {
    /// Overlaps the Parquet footer region: metadata block plus trailer.
    ///
    /// A footer load is normally two reads — the trailing 8 bytes (metadata
    /// length and magic) and the metadata block before them — so this is an
    /// overlap test against metadata-start..EOF, not "reaches EOF".
    Footer,
    /// Overlaps an embedded bloom bitset.
    Bloom,
    /// Anything else: data pages, page indexes, dictionary pages.
    Data,
}

/// One classified read.
#[derive(Debug, Clone)]
pub struct ClassifiedRead {
    pub object: String,
    pub range: std::ops::Range<u64>,
    pub kind: ReadKind,
}

impl CountingObjectStore {
    /// Wrap `inner`, ready to record.
    pub fn new(inner: Arc<dyn object_store::ObjectStore>) -> Self {
        Self {
            inner,
            reads: std::sync::atomic::AtomicUsize::new(0),
            heads: std::sync::atomic::AtomicUsize::new(0),
            ranged_reads: std::sync::Mutex::new(Vec::new()),
            layout: std::sync::Mutex::new(std::collections::HashMap::new()),
            classified: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Wrap a fresh in-memory store.
    pub fn in_memory() -> Self {
        Self::new(Arc::new(object_store::memory::InMemory::new()))
    }

    /// The wrapped store, for tests that need to seed it directly.
    pub fn inner(&self) -> Arc<dyn object_store::ObjectStore> {
        Arc::clone(&self.inner)
    }

    /// Record where an object's footer-EOF and bloom bytes are, enabling
    /// [`Self::classified_reads`] for that object.
    pub fn set_object_layout(&self, object: &str, layout: ObjectLayout) {
        self.layout
            .lock()
            .expect("layout lock")
            .insert(object.to_owned(), layout);
    }

    /// Non-HEAD reads since construction.
    pub fn reads(&self) -> usize {
        self.reads.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// HEAD reads since construction.
    pub fn heads(&self) -> usize {
        self.heads.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Every non-HEAD read as `(path, had_a_bounded_range)`.
    pub fn ranged_reads(&self) -> Vec<(String, bool)> {
        self.ranged_reads.lock().expect("reads lock").clone()
    }

    /// Every non-HEAD read with its classification, for objects whose layout was
    /// recorded. Reads on unrecorded objects are left out.
    pub fn classified_reads(&self) -> Vec<ClassifiedRead> {
        self.classified.lock().expect("classified lock").clone()
    }

    /// Zero the counters and recorded reads, so a test can measure one query.
    pub fn reset(&self) {
        self.reads.store(0, std::sync::atomic::Ordering::SeqCst);
        self.heads.store(0, std::sync::atomic::Ordering::SeqCst);
        self.ranged_reads.lock().expect("reads lock").clear();
        self.classified.lock().expect("classified lock").clear();
    }
}

impl std::fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingObjectStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        use std::sync::atomic::Ordering as AtomicOrdering;

        if opts.head {
            self.heads.fetch_add(1, AtomicOrdering::SeqCst);
            return self.inner.get_opts(location, opts).await;
        }
        self.reads.fetch_add(1, AtomicOrdering::SeqCst);
        // `had_range` means "the caller asked for part of the object", which is
        // what a test asserting "ranged reads happened" wants. All three
        // `GetRange` forms qualify; a full-object get does not.
        let had_range = opts.range.is_some();
        let requested = opts.range.clone();
        let object = location.as_ref().to_owned();
        self.ranged_reads
            .lock()
            .expect("reads lock")
            .push((object.clone(), had_range));

        // Classify EVERY read of an object with a recorded layout, not just the
        // `Bounded` ones. A caller can ask for the object's tail, an open-ended
        // offset range, or the whole object, and a consumer asserting "no row
        // data was read" must see all of those. `ObjectLayout::size` makes each
        // form resolvable to a concrete range, so nothing is left unclassified
        // and nothing is guessed.
        let layout = self
            .layout
            .lock()
            .expect("layout lock")
            .get(&object)
            .cloned();
        if let Some(layout) = layout
            && let Some(range) = resolve_read_range(requested.as_ref(), layout.size)
        {
            // CONTAINMENT, not overlap. A footer load may be split into the
            // trailing trailer and the metadata block, and both lie wholly inside
            // [metadata_start, size), so both classify as footer. A read that only
            // overlaps a region — most importantly a whole-object fetch, which
            // spans row data and the footer — did read row data, so it must be
            // `Data`. Overlap would label a whole-file fetch as `Footer` and let a
            // "no row data" assertion pass while the entire file was fetched.
            let contains = |candidate: &std::ops::Range<u64>| {
                range.start >= candidate.start && range.end <= candidate.end
            };
            let kind = if contains(&layout.footer) {
                ReadKind::Footer
            } else if layout.bloom.iter().any(contains) {
                ReadKind::Bloom
            } else {
                ReadKind::Data
            };
            self.classified
                .lock()
                .expect("classified lock")
                .push(ClassifiedRead {
                    object,
                    range,
                    kind,
                });
        }

        self.inner.get_opts(location, opts).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

/// Exercises the counting store's own recording, so its two facts cannot drift
/// from the assertions that consume them (FLA-198).
///
/// The three `GetRange` forms are all "a ranged read" to a test asking whether
/// Parquet issued partial object reads; only a full-object get is not. A copy of
/// this wrapper once recorded only `Bounded(..)`, which silently turned
/// `any(|(_, ranged)| ranged)` false for the `Suffix`/`Offset` reads the Parquet
/// reader actually issues.
mod counting_object_store_tests {
    use super::{CountingObjectStore, ObjectLayout, ReadKind};
    use object_store::ObjectStore as _;
    use object_store::ObjectStoreExt as _;

    /// A 100-byte object whose bloom bitset sits at 10..20 and blanket footer at
    /// 90..100, matching the real ordering (blooms before the footer).
    async fn fixture() -> CountingObjectStore {
        let store = CountingObjectStore::in_memory();
        store
            .inner()
            .put(
                &object_store::path::Path::from("seg/data.parquet"),
                vec![0_u8; 100].into(),
            )
            .await
            .expect("seed fixture object");
        store.set_object_layout(
            "seg/data.parquet",
            ObjectLayout {
                size: 100,
                footer: 90..100,
                bloom: vec![10..20],
            },
        );
        store
    }

    #[tokio::test]
    async fn every_get_range_form_counts_as_a_ranged_read() {
        let store = fixture().await;
        store.reset();
        let path = object_store::path::Path::from("seg/data.parquet");

        store.get_range(&path, 0..4).await.expect("bounded range");
        store
            .get_opts(
                &path,
                object_store::GetOptions::default()
                    .with_range(Some(object_store::GetRange::Offset(0))),
            )
            .await
            .expect("offset range");
        store
            .get_opts(
                &path,
                object_store::GetOptions::default()
                    .with_range(Some(object_store::GetRange::Suffix(4))),
            )
            .await
            .expect("suffix range");

        let reads = store.ranged_reads();
        assert_eq!(reads.len(), 3, "three non-HEAD reads: {reads:?}");
        assert!(
            reads.iter().all(|(_, had_range)| *had_range),
            "every GetRange form must read as ranged, not just Bounded: {reads:?}"
        );
    }

    #[tokio::test]
    async fn a_full_object_get_is_not_ranged_and_heads_are_separate() {
        let store = fixture().await;
        store.reset();
        let path = object_store::path::Path::from("seg/data.parquet");

        store.get(&path).await.expect("full object get");
        let _ = store.head(&path).await.expect("head");

        assert_eq!(store.reads(), 1, "the full get is one read");
        assert_eq!(store.heads(), 1, "the HEAD is counted separately");
        assert_eq!(
            store.ranged_reads(),
            vec![("seg/data.parquet".to_owned(), false)],
            "a full-object get is not a ranged read"
        );
    }

    #[tokio::test]
    async fn layouts_classify_footer_bloom_and_data_ranges() {
        let store = fixture().await;
        store.reset();
        let path = object_store::path::Path::from("seg/data.parquet");

        store
            .get_opts(
                &path,
                object_store::GetOptions::default()
                    .with_range(Some(object_store::GetRange::Bounded(96..100))),
            )
            .await
            .expect("footer");
        store
            .get_opts(
                &path,
                object_store::GetOptions::default()
                    .with_range(Some(object_store::GetRange::Bounded(10..20))),
            )
            .await
            .expect("bloom");
        store
            .get_opts(
                &path,
                object_store::GetOptions::default()
                    .with_range(Some(object_store::GetRange::Bounded(30..40))),
            )
            .await
            .expect("data");

        let kinds: Vec<ReadKind> = store.classified_reads().iter().map(|r| r.kind).collect();
        assert_eq!(
            kinds,
            vec![ReadKind::Footer, ReadKind::Bloom, ReadKind::Data],
            "a read overlapping the footer region (metadata through EOF) is a footer; \
             one overlapping the recorded bloom range is a bloom; the rest is data"
        );
    }

    #[test]
    fn every_get_range_form_resolves_to_a_concrete_range() {
        use super::resolve_read_range;
        use object_store::GetRange;

        assert_eq!(
            resolve_read_range(Some(&GetRange::Bounded(10..20)), 100),
            Some(10..20)
        );
        assert_eq!(
            resolve_read_range(Some(&GetRange::Offset(30)), 100),
            Some(30..100),
            "an offset read runs to EOF"
        );
        assert_eq!(
            resolve_read_range(Some(&GetRange::Suffix(8)), 100),
            Some(92..100),
            "a suffix read is the object's tail"
        );
        assert_eq!(
            resolve_read_range(None, 100),
            Some(0..100),
            "a full-object get must resolve, or a whole-file fetch could go unclassified"
        );
        assert_eq!(
            resolve_read_range(Some(&GetRange::Suffix(200)), 100),
            Some(0..100),
            "a suffix larger than the object is the whole object"
        );
    }

    #[tokio::test]
    async fn a_full_object_get_of_a_laid_out_object_is_classified_as_data() {
        // The reviewer's case: a full GET of the bloom-negative candidate must not
        // escape classification. Nothing about it overlaps the footer, so it is a
        // row-data read.
        use object_store::ObjectStoreExt as _;

        let store = fixture().await;
        store.reset();
        let path = object_store::path::Path::from("seg/data.parquet");

        store.get(&path).await.expect("full object get");

        let classified = store.classified_reads();
        assert_eq!(
            classified.len(),
            1,
            "the full GET must be classified, not skipped because it has no bounded range: \
             {classified:?}"
        );
        assert_eq!(classified[0].range, 0..100, "it covers the whole object");
        // A whole-object read spans row data and the footer, so under containment
        // classification it is row data. This is the case an overlap rule would
        // have mislabelled as `Footer`, hiding a full-file fetch from a
        // "no row data" assertion.
        assert_eq!(
            classified[0].kind,
            ReadKind::Data,
            "a whole-object fetch spans row data, so it must classify as Data: {:?}",
            classified[0]
        );
    }

    #[tokio::test]
    async fn unrecorded_objects_are_counted_but_not_classified() {
        // Classification needs a recorded layout. An unrecorded object must still
        // be counted, so a measurement cannot silently lose reads — but it must
        // not be classified against a guess.
        use object_store::ObjectStoreExt as _;

        let store = CountingObjectStore::in_memory();
        store
            .inner()
            .put(
                &object_store::path::Path::from("unrecorded/data.parquet"),
                vec![7_u8; 64].into(),
            )
            .await
            .expect("seed unrecorded object");
        store.reset();

        store
            .get_range(
                &object_store::path::Path::from("unrecorded/data.parquet"),
                0..8,
            )
            .await
            .expect("read the unrecorded object");

        assert_eq!(store.reads(), 1, "the read must still be counted");
        assert_eq!(
            store.ranged_reads(),
            vec![("unrecorded/data.parquet".to_owned(), true)],
            "the read must still appear in the ranged list"
        );
        assert!(
            store.classified_reads().is_empty(),
            "an object with no recorded layout must not be classified against a guess"
        );
    }
}

/// A shared pool with no limit, for sealing and building outside a server.
pub fn unbounded_pool() -> &'static Arc<dyn datafusion::execution::memory_pool::MemoryPool> {
    static POOL: std::sync::LazyLock<Arc<dyn datafusion::execution::memory_pool::MemoryPool>> =
        std::sync::LazyLock::new(|| {
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default())
        });
    &POOL
}

/// What a foreign table's index build uses, for tests: a data directory under
/// the system's temporary one and an unlimited pool.
pub fn build_resources() -> flaredb_engine::iceberg_startree::build::BuildResources {
    flaredb_engine::iceberg_startree::build::BuildResources {
        data_dir: std::env::temp_dir().join("flaredb-test-index-builds"),
        memory_pool: Arc::clone(unbounded_pool()),
    }
}

/// The rows `sql` returns, each as its values joined by commas.
pub async fn query_rows(ctx: &datafusion::prelude::SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let columns: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| {
                    datafusion::arrow::util::display::array_value_to_string(column, row).unwrap()
                })
                .collect();
            rows.push(columns.join(","));
        }
    }
    rows
}

/// `request` as SQL over `table`.
pub fn aggregation_sql(table: &str, request: &AggregationRequest) -> String {
    let quote = |value: &str| format!("'{}'", value.replace('\'', "''"));
    let list = |values: &[String]| {
        values
            .iter()
            .map(|value| quote(value))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut select: Vec<String> = request.group_by.clone();
    select.extend(request.aggregates.iter().map(|aggregate| {
        let function = match aggregate.function {
            AggFunction::Sum => "sum",
            AggFunction::Count => "count",
            AggFunction::Min => "min",
            AggFunction::Max => "max",
            AggFunction::Avg => "avg",
            AggFunction::DistinctCountHll => "distinctcounthll",
        };
        format!("{function}({})", aggregate.column)
    }));
    let mut filters = Vec::new();
    for predicate in &request.predicates {
        filters.push(format!(
            "{} = {}",
            predicate.column,
            quote(&predicate.value)
        ));
    }
    for predicate in &request.in_predicates {
        filters.push(format!(
            "{} IN ({})",
            predicate.column,
            list(&predicate.values)
        ));
    }
    for predicate in &request.exclusion_predicates {
        filters.push(format!(
            "{} NOT IN ({})",
            predicate.column,
            list(&predicate.values)
        ));
    }
    for range in &request.range_predicates {
        if let Some(lower) = &range.lower {
            let op = if range.lower_inclusive { ">=" } else { ">" };
            filters.push(format!("{} {op} {}", range.column, quote(lower)));
        }
        if let Some(upper) = &range.upper {
            let op = if range.upper_inclusive { "<=" } else { "<" };
            filters.push(format!("{} {op} {}", range.column, quote(upper)));
        }
    }
    let mut sql = format!("SELECT {} FROM {table}", select.join(", "));
    if !filters.is_empty() {
        sql = format!("{sql} WHERE {}", filters.join(" AND "));
    }
    if !request.group_by.is_empty() {
        sql = format!("{sql} GROUP BY {by}", by = request.group_by.join(", "));
    }
    sql
}

/// The answer of `request` over one segment, scanned as what no index covers is.
pub async fn scan_aggregate(
    segment: &ParquetSegment,
    execution: Option<(SessionConfig, Arc<RuntimeEnv>)>,
    cache: Option<&Arc<DecodedColumnCache>>,
    request: &AggregationRequest,
) -> datafusion::common::Result<RecordBatch> {
    let (mut config, runtime) = match execution {
        Some((config, runtime)) => (config, Some(runtime)),
        None => (
            flaredb_engine::default_session_config(),
            cache
                .and_then(|cache| cache.memory_pool())
                .map(|pool| RuntimeEnvBuilder::new().with_memory_pool(pool).build_arc())
                .transpose()?,
        ),
    };
    if let Some(cache) = cache {
        config = config.with_extension(Arc::clone(cache));
    }
    let ctx = match runtime {
        Some(runtime) => SessionContext::new_with_config_rt(config, runtime),
        None => SessionContext::new_with_config(config),
    };
    ctx.register_udaf(flaredb_engine::udaf::distinctcounthll_udaf_owned());
    let schema = segment.scan_provider().schema();
    let table =
        FlareTable::new(schema, vec![Arc::new(segment.clone())]).with_complete_column_scans();
    ctx.register_table("segment_data", Arc::new(table))?;
    let frame = ctx.sql(&aggregation_sql("segment_data", request)).await?;
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let batches = frame.collect().await?;
    let answer = concat_batches(&schema, &batches)?;
    // Ordered here, outside the query, which may run under a small memory
    // budget that a sort operator's reservation would not fit.
    if request.group_by.is_empty() {
        return Ok(answer);
    }
    let keys: Vec<_> = (0..request.group_by.len())
        .map(|column| datafusion::arrow::compute::SortColumn {
            values: Arc::clone(answer.column(column)),
            options: None,
        })
        .collect();
    let order = datafusion::arrow::compute::lexsort_to_indices(&keys, None)?;
    Ok(datafusion::arrow::compute::take_record_batch(
        &answer, &order,
    )?)
}

/// The hash a star-tree built from `config` over `schema` is recorded under.
pub fn config_hash(
    config: &StarTreeConfig,
    schema: &datafusion::arrow::datatypes::SchemaRef,
) -> String {
    config.config_hash(schema).expect("config hash")
}

/// [`config_hash`] over the registered schema of `table`.
pub fn table_config_hash(
    catalog: &std::sync::RwLock<flaredb_engine::catalog::Catalog>,
    table: &str,
    config: &StarTreeConfig,
) -> String {
    let catalog = catalog.read().expect("catalog read");
    config_hash(
        config,
        catalog.get_table(table).expect("table in catalog").schema(),
    )
}

/// Every row a star-tree selects for a query, concatenated: the requested group
/// columns, then the stored state columns of each metric in `metrics`. Several
/// rows can belong to one group; `DataFusion`'s final aggregate merges them.
pub fn star_tree_states(
    index: &flaredb_engine::star_tree::builder::StarTreeIndex,
    predicates: &[flaredb_engine::star_tree::query::DimensionPredicate],
    group_by: &[String],
    metrics: &[(
        String,
        flaredb_engine::star_tree::config::AggregationFunction,
    )],
) -> (
    Vec<datafusion::arrow::array::ArrayRef>,
    Vec<datafusion::arrow::array::ArrayRef>,
) {
    let positions: Vec<usize> = metrics
        .iter()
        .map(|(column, function)| {
            index
                .metric_specs
                .iter()
                .position(|(c, f)| c == column && f == function)
                .unwrap_or_else(|| panic!("metric ({column}, {function:?}) is not in the index"))
        })
        .collect();
    let mut selection = flaredb_engine::star_tree::query::StarTreeQuerier::new(index)
        .select(predicates, &[], &[], &[], group_by)
        .expect("select from the star-tree");
    let mut parts = Vec::new();
    while let Some(rows) = selection
        .next_rows(index, &positions, 8192)
        .expect("read the selected rows")
    {
        parts.push(rows);
    }
    assert!(!parts.is_empty(), "the query selects no rows");
    let concat = |columns: Vec<&datafusion::arrow::array::ArrayRef>| {
        let columns: Vec<&dyn datafusion::arrow::array::Array> =
            columns.into_iter().map(AsRef::as_ref).collect();
        datafusion::arrow::compute::concat(&columns).expect("concatenate selected rows")
    };
    let groups = (0..group_by.len())
        .map(|column| concat(parts.iter().map(|part| &part.groups[column]).collect()))
        .collect();
    let states = (0..parts[0].states.len())
        .map(|column| concat(parts.iter().map(|part| &part.states[column]).collect()))
        .collect();
    (groups, states)
}

/// `COUNT` per group answered by a star-tree alone: the requested group columns
/// (strings), then one count per column of `columns`.
pub fn star_tree_counts(
    index: &flaredb_engine::star_tree::builder::StarTreeIndex,
    predicates: &[flaredb_engine::star_tree::query::DimensionPredicate],
    group_by: &[String],
    columns: &[&str],
) -> RecordBatch {
    use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};

    let metrics: Vec<_> = columns
        .iter()
        .map(|column| {
            (
                (*column).to_owned(),
                flaredb_engine::star_tree::config::AggregationFunction::Count,
            )
        })
        .collect();
    let (groups, states) = star_tree_states(index, predicates, group_by, &metrics);
    let rows = states[0].len();
    let mut merged = std::collections::BTreeMap::<Vec<String>, Vec<i64>>::new();
    for row in 0..rows {
        let key = groups
            .iter()
            .map(|group| group.as_string::<i32>().value(row).to_owned())
            .collect();
        let counts = merged.entry(key).or_insert_with(|| vec![0; columns.len()]);
        for (count, state) in counts.iter_mut().zip(&states) {
            *count += state.as_primitive::<Int64Type>().value(row);
        }
    }
    let mut fields = Vec::new();
    let mut output: Vec<ArrayRef> = Vec::new();
    for (position, name) in group_by.iter().enumerate() {
        fields.push(Field::new(name, DataType::Utf8, true));
        output.push(Arc::new(StringArray::from_iter_values(
            merged.keys().map(|key| key[position].as_str()),
        )));
    }
    for (position, column) in columns.iter().enumerate() {
        fields.push(Field::new(*column, DataType::Int64, false));
        output.push(Arc::new(Int64Array::from_iter_values(
            merged.values().map(|counts| counts[position]),
        )));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), output).expect("counts batch")
}

/// The sum of the pruning or count metric `name` over `plan`, counting what was
/// ruled out.
pub fn pruned(plan: &dyn datafusion::physical_plan::ExecutionPlan, name: &str) -> usize {
    use datafusion::physical_plan::metrics::MetricValue;
    let own = plan
        .metrics()
        .and_then(|metrics| metrics.sum_by_name(name))
        .map_or(0, |metric| match metric {
            MetricValue::PruningMetrics {
                pruning_metrics, ..
            } => pruning_metrics.pruned(),
            other => other.as_usize(),
        });
    own + plan
        .children()
        .iter()
        .map(|child| pruned(child.as_ref(), name))
        .sum::<usize>()
}
