//! FLA-237: concurrent ingest and query never double-count, dip or ask for a retry.
//!
//! One writer appends rows to a live mutable segment and seals it into a local
//! file-backed Iceberg warehouse many times, in the order the Kafka task's flush
//! uses (`IngestionTask::flush_segment_locked`): take the table's seal lock,
//! `freeze_capture`, `seal_segment`, then publish the sealed segment, which
//! retires the flushed mutable rows in the same snapshot. Several readers query
//! the table through the plain session the HTTP API uses, the whole time.
//!
//! Two tables run the same way: an append-only one, and an upsert one whose
//! writer repeats keys. Both writers admit every batch through
//! `upsert::manager::Admission::append` and publish every seal through
//! `ingestion::publish::SealedPublication`: the code the Kafka task runs, not
//! copies of it.
//!
//! The count tests assert what a reader may see: `COUNT(*)` never goes backwards
//! per reader and never exceeds the rows (append-only) or distinct keys (upsert)
//! the writer has started to write, `COUNT(DISTINCT id)` equals `COUNT(*)`, and
//! the totals are exact once the writer stops. The no-error tests assert that no
//! query failed, a retry request from the publication fence included.
//!
//! Nothing here synchronises with sleeps: readers loop until the writer sets its
//! done flag, and the writer's size is fixed, so a run is bounded by the writer.

use crate::common;

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use tokio::task::JoinHandle;

use common::{SealSpec, local_warehouse_sink, new_harness_catalog, seal_with};
use datafusion::arrow::array::{Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use rust_olap::bitmap_registry::new_bitmap_registry;
use rust_olap::catalog::Catalog;
use rust_olap::ingestion::flush::streaming_segment_id;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::{MutableTableProvider, register_table_provider};
use rust_olap::ingestion::publish::SealedPublication;
use rust_olap::query_exec::MutableSegmentsRegistry;
use rust_olap::table_provider::SegmentTable;
use rust_olap::upsert::manager::{Admission, PartitionUpsertManager};
use rust_olap::upsert::{UpsertConfig, UpsertMode};
use tempfile::TempDir;

const TABLE: &str = "events";
const READERS: usize = 4;
/// Rows per appended batch.
const BATCH_ROWS: i64 = 25;
/// Appended batches per seal, so a seal covers `BATCH_ROWS * BATCHES_PER_SEAL` rows.
const BATCHES_PER_SEAL: i64 = 2;
/// Seals in one run.
const SEALS: i64 = 8;
const TOTAL_ROWS: i64 = BATCH_ROWS * BATCHES_PER_SEAL * SEALS;
/// Distinct keys the upsert writer cycles through, so every key is written
/// many times, across mutable rows and sealed segments.
const KEYS: i64 = 40;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Append,
    Upsert,
}

impl Kind {
    /// The most rows a count may show once `started` rows have begun to be written.
    fn upper_bound(self, started: i64) -> i64 {
        match self {
            Self::Append => started,
            Self::Upsert => started.min(KEYS),
        }
    }

    const fn expected_total(self) -> i64 {
        match self {
            Self::Append => TOTAL_ROWS,
            Self::Upsert => KEYS,
        }
    }

    /// `SUM(v)` once the writer is done: `v` is the row's number, so an upsert
    /// table keeps the last write of each key.
    fn expected_sum(self) -> i64 {
        match self {
            Self::Append => (0..TOTAL_ROWS).sum(),
            Self::Upsert => (TOTAL_ROWS - KEYS..TOTAL_ROWS).sum(),
        }
    }
}

fn upsert_config() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
        max_entries: None,
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn batch(kind: Kind, first_row: i64, rows: i64) -> RecordBatch {
    let numbers: Vec<i64> = (first_row..first_row + rows).collect();
    let ids: Vec<i64> = match kind {
        Kind::Append => numbers.clone(),
        Kind::Upsert => numbers.iter().map(|row| row % KEYS).collect(),
    };
    let values = numbers;
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("build batch")
}

/// The table, its live mutable segment and the session readers query through.
struct Rig {
    // Keeps the warehouse directory alive for the run.
    _tmp: TempDir,
    data_dir: std::path::PathBuf,
    ctx: datafusion::prelude::SessionContext,
    catalog: Arc<RwLock<Catalog>>,
    bitmaps: rust_olap::bitmap_registry::BitmapRegistry,
    sink: Arc<rust_olap::iceberg_sink::IcebergSink>,
    segment: Mutex<Arc<MutableSegment>>,
    provider: Arc<MutableTableProvider>,
    kind: Kind,
    manager: Option<Arc<Mutex<PartitionUpsertManager>>>,
}

impl Rig {
    async fn new(kind: Kind) -> Self {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        // Managed: the catalog carries the reader policy, as the server's does.
        let catalog = new_harness_catalog(&data_dir);
        let sink = local_warehouse_sink(&data_dir).await;
        let schema = schema();
        sink.create_table(
            &catalog,
            TABLE,
            &schema,
            rust_olap::table_settings::TableSettings {
                upsert: (kind == Kind::Upsert).then(upsert_config),
                ..Default::default()
            },
        )
        .await
        .expect("create table");

        let segment = Arc::new(match kind {
            Kind::Append => MutableSegment::new(Arc::clone(&schema), 0, 0),
            Kind::Upsert => MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0),
        });
        let pk_registry = rust_olap::upsert::new_temporary_pk_index_registry().unwrap();
        let manager = (kind == Kind::Upsert).then(|| {
            pk_registry
                .create_table_index(TABLE, &upsert_config())
                .expect("shared upsert manager")
        });
        let list = Arc::new(RwLock::new(vec![Arc::clone(&segment)]));
        let registry: MutableSegmentsRegistry = Arc::new(RwLock::new(
            std::collections::HashMap::from([(TABLE.to_owned(), Arc::clone(&list))]),
        ));
        let bitmaps = new_bitmap_registry();
        let (ctx, _inverted, table_providers) = common::create_test_session_with_bitmaps(
            &catalog,
            &data_dir,
            None,
            Some(registry),
            None,
            Arc::clone(&sink),
            Arc::clone(&bitmaps),
        );
        let cache = Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0));
        let empty: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            Vec::new(),
            Arc::clone(&cache),
        ));
        let provider = Arc::new(
            MutableTableProvider::new(Arc::clone(&schema), empty, list, cache)
                .expect("mutable table provider")
                .with_bitmap_registry(Arc::clone(&bitmaps)),
        );
        provider
            .refresh_from_catalog(&catalog, TABLE)
            .expect("refresh immutable snapshot");
        ctx.register_table(
            format!("public.{TABLE}"),
            Arc::clone(&provider) as Arc<dyn datafusion::catalog::TableProvider>,
        )
        .expect("register mutable table provider");
        register_table_provider(&table_providers, TABLE, Arc::clone(&provider))
            .expect("register provider in the planner registry");
        Self {
            _tmp: tmp,
            data_dir,
            ctx,
            catalog,
            bitmaps,
            sink,
            segment: Mutex::new(segment),
            provider,
            kind,
            manager,
        }
    }

    fn segment(&self) -> Arc<MutableSegment> {
        self.segment.lock().expect("segment slot").clone()
    }

    /// One record's admission, as the Kafka task does it.
    fn append(&self, first_row: i64) {
        let rows = batch(self.kind, first_row, BATCH_ROWS);
        let offset = first_row + BATCH_ROWS - 1;
        let segment = self.segment();
        Admission::new(
            &self.provider,
            &segment,
            self.manager.as_deref(),
            &self.bitmaps,
            TABLE,
        )
        .append(&rows, offset)
        .expect("admit batch");
    }

    /// One flush, in the Kafka task's order, letting the readers finish a query
    /// that began after each step (the points a reader could see a dip).
    async fn seal(&self, pace: &Pace) {
        let _seal = self.provider.seal_lock().lock_owned().await;
        let segment = self.segment();
        let (frozen, latest_offset) = segment.freeze_capture().expect("freeze_capture");
        assert!(!frozen.is_empty(), "a seal needs captured rows");
        pace.wait().await;
        let meta = seal_with(
            &self.sink,
            SealSpec::new(
                &self.data_dir,
                TABLE,
                schema(),
                frozen.to_vec(),
                0,
                latest_offset,
            ),
        )
        .await;
        assert_eq!(meta.id, streaming_segment_id(TABLE, 0, latest_offset));
        pace.wait().await;
        let table_uuid = self
            .catalog
            .read()
            .expect("catalog read")
            .get_table(TABLE)
            .expect("table exists")
            .table_uuid()
            .to_owned();
        let publication = SealedPublication {
            provider: &self.provider,
            catalog: &self.catalog,
            bitmaps: &self.bitmaps,
            manager: self.manager.as_deref(),
            segment: &segment,
            table_name: TABLE,
            table_uuid: &table_uuid,
        };
        let keys = publication
            .read_sealed_keys(&self.sink, &meta)
            .await
            .expect("read sealed keys");
        let successor = publication
            .publish(meta, keys.as_deref())
            .expect("publish sealed segment");
        *self.segment.lock().expect("segment slot") = successor;
        pace.wait().await;
    }
}

/// One statement on the session the API handlers use.
async fn collect_sql(
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
) -> anyhow::Result<Vec<RecordBatch>> {
    Ok(ctx.sql(sql).await?.collect().await?)
}

/// What a run saw: every violation and every query error, as text.
#[derive(Default)]
struct Outcome {
    count_violations: Vec<String>,
    query_errors: Vec<String>,
    /// Queries that returned a result.
    succeeded: usize,
    /// Of those, the ones that began while the writer was still running.
    succeeded_while_writing: usize,
}

fn first_i64(batches: &[RecordBatch], column: usize) -> Option<i64> {
    let array = batches
        .first()?
        .columns()
        .get(column)?
        .as_any()
        .downcast_ref::<Int64Array>()?;
    (array.len() == 1 && array.is_valid(0)).then(|| array.value(0))
}

fn only_i64(batches: &[RecordBatch], column: usize) -> i64 {
    first_i64(batches, column).expect("a single non-null Int64 result")
}

/// One reader: query until the writer is done, then once more.
async fn reader(
    id: usize,
    kind: Kind,
    ctx: datafusion::prelude::SessionContext,
    started: Arc<AtomicI64>,
    done: Arc<AtomicBool>,
    completed: Arc<AtomicUsize>,
) -> Outcome {
    let mut outcome = Outcome::default();
    let mut previous = 0_i64;
    loop {
        let finished = done.load(Ordering::SeqCst);
        // Use the writer's flag read BEFORE the query: when it was already set,
        // every row had been appended and this is the final pass.
        for sql in [
            "SELECT COUNT(*) FROM events",
            "SELECT COUNT(*), COUNT(DISTINCT id) FROM events",
        ] {
            let result = collect_sql(&ctx, sql).await;
            // Rows the writer has begun to append, read AFTER the query: nothing
            // the query saw can exceed it.
            let upper = started.load(Ordering::SeqCst);
            completed.fetch_add(1, Ordering::SeqCst);
            match result {
                Ok(batches) if first_i64(&batches, 0).is_none() => {
                    outcome.count_violations.push(format!(
                        "reader {id}: `{sql}` returned a malformed result: {batches:?}"
                    ));
                }
                Err(error) => outcome
                    .query_errors
                    .push(format!("reader {id}: `{sql}`: {error:#}")),
                Ok(batches) => {
                    outcome.succeeded += 1;
                    outcome.succeeded_while_writing += usize::from(!finished);
                    let count = only_i64(&batches, 0);
                    if count < previous {
                        outcome.count_violations.push(format!(
                            "reader {id}: `{sql}` went backwards: {count} after {previous}"
                        ));
                    }
                    if count > kind.upper_bound(upper) {
                        outcome.count_violations.push(format!(
                            "reader {id}: `{sql}` counted {count}, more than the {} the writer has started to write",
                            kind.upper_bound(upper)
                        ));
                    }
                    if batches[0].num_columns() == 2 {
                        let distinct = first_i64(&batches, 1);
                        if distinct != Some(count) {
                            outcome.count_violations.push(format!(
                                "reader {id}: `{sql}`: COUNT(DISTINCT id) {distinct:?} != COUNT(*) {count}"
                            ));
                        }
                    }
                    previous = previous.max(count);
                }
            }
        }
        if finished {
            return outcome;
        }
        tokio::task::yield_now().await;
    }
}

/// Lets the writer wait for the readers, so every writer step overlaps queries.
struct Pace {
    completed: Arc<AtomicUsize>,
    readers: Vec<JoinHandle<Outcome>>,
}

impl Pace {
    /// Wait until `READERS + 1` queries have finished since this call. Each
    /// reader runs one query at a time, so at most `READERS` were already in
    /// flight; the last one to finish began after the call. A yield loop, not a
    /// sleep. Fails if a reader ends early, which would otherwise hang.
    async fn wait(&self) {
        let target = self.completed.load(Ordering::SeqCst) + READERS + 1;
        while self.completed.load(Ordering::SeqCst) < target {
            assert!(
                self.readers.iter().all(|reader| !reader.is_finished()),
                "a reader ended before the writer finished (it panicked)"
            );
            tokio::task::yield_now().await;
        }
    }
}

/// Run the writer against `READERS` readers; return their outcomes.
async fn run(kind: Kind) -> Vec<Outcome> {
    let rig = Rig::new(kind).await;
    let started = Arc::new(AtomicI64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicUsize::new(0));
    let readers: Vec<JoinHandle<Outcome>> = (0..READERS)
        .map(|id| {
            tokio::spawn(reader(
                id,
                kind,
                rig.ctx.clone(),
                Arc::clone(&started),
                Arc::clone(&done),
                Arc::clone(&completed),
            ))
        })
        .collect();

    let pace = Pace { completed, readers };

    let mut next_id = 0_i64;
    for _ in 0..SEALS {
        for _ in 0..BATCHES_PER_SEAL {
            // Count the rows before they become visible, so a reader's upper
            // bound can never be behind what it saw.
            started.fetch_add(BATCH_ROWS, Ordering::SeqCst);
            rig.append(next_id);
            next_id += BATCH_ROWS;
            pace.wait().await;
        }
        rig.seal(&pace).await;
    }
    assert_eq!(next_id, TOTAL_ROWS);
    done.store(true, Ordering::SeqCst);

    let mut outcomes = Vec::new();
    for reader in pace.readers {
        outcomes.push(reader.await.expect("reader task"));
    }

    // The writer has stopped: the table holds exactly what was written.
    let batches = collect_sql(
        &rig.ctx,
        "SELECT COUNT(*), COUNT(DISTINCT id), SUM(v) FROM events",
    )
    .await
    .expect("final query");
    assert_eq!(
        only_i64(&batches, 0),
        kind.expected_total(),
        "final COUNT(*)"
    );
    assert_eq!(
        only_i64(&batches, 1),
        kind.expected_total(),
        "final COUNT(DISTINCT id)"
    );
    assert_eq!(only_i64(&batches, 2), kind.expected_sum(), "final SUM(v)");
    outcomes
}

/// A test that passed because every query failed, or because the readers only
/// ran after the writer stopped, would prove nothing.
fn assert_readers_ran(outcomes: &[Outcome]) {
    for (id, outcome) in outcomes.iter().enumerate() {
        assert!(
            outcome.succeeded_while_writing > 0,
            "reader {id} completed no query while the writer was running ({} succeeded, {} errors)",
            outcome.succeeded,
            outcome.query_errors.len()
        );
    }
}

async fn assert_counts_hold(kind: Kind) {
    let outcomes = run(kind).await;
    assert_readers_ran(&outcomes);
    let queries: usize = outcomes.iter().map(|o| o.succeeded).sum();
    let violations: Vec<&String> = outcomes
        .iter()
        .flat_map(|o| o.count_violations.iter())
        .collect();
    assert!(
        violations.is_empty(),
        "{} count violations in {queries} queries: {violations:#?}",
        violations.len()
    );
}

async fn assert_no_query_fails(kind: Kind) {
    let outcomes = run(kind).await;
    assert_readers_ran(&outcomes);
    let errors: Vec<&String> = outcomes
        .iter()
        .flat_map(|o| o.query_errors.iter())
        .collect();
    assert!(
        errors.is_empty(),
        "{} queries failed: {errors:#?}",
        errors.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn counts_never_dip_or_double_count_while_data_streams_in() {
    assert_counts_hold(Kind::Append).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_query_fails_while_data_streams_in() {
    assert_no_query_fails(Kind::Append).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upsert_counts_never_exceed_distinct_keys_or_dip_while_data_streams_in() {
    assert_counts_hold(Kind::Upsert).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_upsert_query_fails_while_data_streams_in() {
    assert_no_query_fails(Kind::Upsert).await;
}
