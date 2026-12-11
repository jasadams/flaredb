//! FLA-237: concurrent ingest and query never double-count, dip or ask for a retry.
//!
//! One writer appends rows to a live mutable segment and seals it into a local
//! file-backed Iceberg warehouse many times, in the order the Kafka task's flush
//! uses (`IngestionTask::flush_segment_locked`): take the table's seal lock,
//! `freeze_capture`, `seal_segment`, publish the sealed segment's catalog
//! membership under the publication fence, then `finish_flush` (refresh the
//! immutable side and drop the flushed mutable rows). Several readers query the
//! table through `ManagedQuery`, the entry the HTTP API uses, the whole time.
//!
//! The count test asserts what a reader may see: `COUNT(*)` never goes
//! backwards per reader and never exceeds the rows the writer has started to
//! append, `COUNT(DISTINCT id)` equals `COUNT(*)` for an append-only table, and
//! the totals are exact once the writer stops. The no-error test asserts that no
//! query failed, a retry request from the publication fence included.
//!
//! Nothing here synchronises with sleeps: readers loop until the writer sets its
//! done flag, and the writer's size is fixed, so a run is bounded by the writer.

mod common;

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use common::{SealSpec, local_warehouse_sink, new_harness_catalog, seal_with};
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use rust_olap::bitmap_registry::{new_bitmap_registry, publish_segment};
use rust_olap::catalog::Catalog;
use rust_olap::ingestion::flush::streaming_segment_id;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::{MutableTableProvider, register_table_provider};
use rust_olap::managed_query::ManagedQuery;
use rust_olap::query_exec::MutableSegmentsRegistry;
use rust_olap::table_provider::SegmentTable;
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

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn batch(first_id: i64, rows: i64) -> RecordBatch {
    let ids: Vec<i64> = (first_id..first_id + rows).collect();
    let values: Vec<i64> = ids.iter().map(|id| id % 7).collect();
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
    segment: Arc<MutableSegment>,
    provider: Arc<MutableTableProvider>,
}

impl Rig {
    async fn new() -> Self {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        // Managed: the catalog carries the reader policy, as the server's does.
        let catalog = new_harness_catalog(&data_dir, true);
        let sink = local_warehouse_sink(&data_dir).await;
        let schema = schema();
        sink.create_table(
            &catalog,
            TABLE,
            &schema,
            rust_olap::table_settings::TableSettings::default(),
        )
        .await
        .expect("create table");

        let segment = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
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
                .expect("mutable table provider"),
        );
        provider
            .refresh_immutable_from_catalog(&catalog, TABLE)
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
            segment,
            provider,
        }
    }

    /// One flush, in the Kafka task's order, letting the readers finish a query
    /// at every point between its steps (the points a reader could see a dip).
    async fn seal(&self, completed: &AtomicUsize) {
        let _seal = self.provider.seal_lock().lock_owned().await;
        let (frozen, latest_offset) = self.segment.freeze_capture().expect("freeze_capture");
        assert!(!frozen.is_empty(), "a seal needs captured rows");
        wait_for_reader_progress(completed).await;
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
        wait_for_reader_progress(completed).await;
        let table_uuid = self
            .catalog
            .read()
            .expect("catalog read")
            .get_table(TABLE)
            .expect("table exists")
            .table_uuid()
            .to_owned();
        {
            let _publication = self
                .provider
                .publication_fence()
                .lock()
                .expect("publication fence");
            self.provider
                .stage_flush_unfenced(&self.segment, &meta.id)
                .expect("stage flush");
            publish_segment(&self.catalog, &self.bitmaps, TABLE, &table_uuid, meta, None)
                .expect("publish segment");
        }
        wait_for_reader_progress(completed).await;
        self.provider
            .finish_flush(&self.catalog, TABLE, &self.segment)
            .expect("finish flush");
        wait_for_reader_progress(completed).await;
    }
}

/// What a run saw: every violation and every query error, as text.
#[derive(Default)]
struct Outcome {
    count_violations: Vec<String>,
    query_errors: Vec<String>,
    queries: usize,
}

fn first_i64(batches: &[RecordBatch], column: usize) -> i64 {
    batches[0]
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("COUNT is Int64")
        .value(0)
}

/// One reader: query until the writer is done, then once more.
async fn reader(
    id: usize,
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
            outcome.queries += 1;
            let result = async {
                let query = ManagedQuery::begin(&ctx, None).await?;
                query.collect(sql).await
            }
            .await;
            // Rows the writer has begun to append, read AFTER the query: nothing
            // the query saw can exceed it.
            let upper = started.load(Ordering::SeqCst);
            completed.fetch_add(1, Ordering::SeqCst);
            match result {
                Err(error) => outcome
                    .query_errors
                    .push(format!("reader {id}: `{sql}`: {error:#}")),
                Ok(batches) => {
                    let count = first_i64(&batches, 0);
                    if count < previous {
                        outcome.count_violations.push(format!(
                            "reader {id}: `{sql}` went backwards: {count} after {previous}"
                        ));
                    }
                    if count > upper {
                        outcome.count_violations.push(format!(
                            "reader {id}: `{sql}` counted {count}, more than the {upper} rows appended"
                        ));
                    }
                    if batches[0].num_columns() == 2 {
                        let distinct = first_i64(&batches, 1);
                        if distinct != count {
                            outcome.count_violations.push(format!(
                                "reader {id}: `{sql}`: COUNT(DISTINCT id) {distinct} != COUNT(*) {count}"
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

/// Wait until the readers have finished a query that began after this call, so
/// every writer step overlaps queries. A yield loop, not a sleep.
async fn wait_for_reader_progress(completed: &AtomicUsize) {
    let target = completed.load(Ordering::SeqCst) + READERS;
    while completed.load(Ordering::SeqCst) < target {
        tokio::task::yield_now().await;
    }
}

/// Run the writer against `READERS` readers; return their outcomes.
async fn run() -> Vec<Outcome> {
    let rig = Rig::new().await;
    let started = Arc::new(AtomicI64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicUsize::new(0));
    let readers: Vec<_> = (0..READERS)
        .map(|id| {
            tokio::spawn(reader(
                id,
                rig.ctx.clone(),
                Arc::clone(&started),
                Arc::clone(&done),
                Arc::clone(&completed),
            ))
        })
        .collect();

    let mut next_id = 0_i64;
    for _ in 0..SEALS {
        for _ in 0..BATCHES_PER_SEAL {
            // Count the rows before they become visible, so a reader's upper
            // bound can never be behind what it saw.
            started.fetch_add(BATCH_ROWS, Ordering::SeqCst);
            rig.segment
                .append(batch(next_id, BATCH_ROWS), next_id + BATCH_ROWS - 1)
                .expect("append");
            next_id += BATCH_ROWS;
            wait_for_reader_progress(&completed).await;
        }
        rig.seal(&completed).await;
    }
    assert_eq!(next_id, TOTAL_ROWS);
    done.store(true, Ordering::SeqCst);

    let mut outcomes = Vec::new();
    for reader in readers {
        outcomes.push(reader.await.expect("reader task"));
    }

    // The writer has stopped: the table holds exactly what was written.
    let query = ManagedQuery::begin(&rig.ctx, None).await.expect("begin");
    let batches = query
        .collect("SELECT COUNT(*), COUNT(DISTINCT id), SUM(v) FROM events")
        .await
        .expect("final query");
    assert_eq!(first_i64(&batches, 0), TOTAL_ROWS, "final COUNT(*)");
    assert_eq!(
        first_i64(&batches, 1),
        TOTAL_ROWS,
        "final COUNT(DISTINCT id)"
    );
    let expected_sum: i64 = (0..TOTAL_ROWS).map(|id| id % 7).sum();
    assert_eq!(first_i64(&batches, 2), expected_sum, "final SUM(v)");
    outcomes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn counts_never_dip_or_double_count_while_data_streams_in() {
    let outcomes = run().await;
    let queries: usize = outcomes.iter().map(|o| o.queries).sum();
    assert!(queries > 0, "the readers must have run queries");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_query_fails_while_data_streams_in() {
    let outcomes = run().await;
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
