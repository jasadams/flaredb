//! FLA-246: a crash at any point of an ingest and seal loses no acknowledged row
//! and duplicates none.
//!
//! "Acknowledged" means committed to Iceberg: the commit is what makes a Kafka
//! offset durable, and a restart resumes one past it. Everything else a task
//! holds (the mutable segment, the key index, the validity registry, the
//! published snapshot) is memory that a crash discards and a restart rebuilds
//! from Iceberg alone.
//!
//! Each test runs the same public calls the ingestion task makes, in its order:
//! `Admission::append`, the table's seal lock, `freeze_capture`,
//! `SealedPublication::replaced_rows`, `seal_segment`,
//! `SealedPublication::publish`. It stops after one of them, drops every
//! in-memory object (the crash), reopens the warehouse the way a restarted
//! server does (`recover_from_iceberg`), and asserts what a reader sees and where
//! ingestion resumes.
//!
//! Two durable states are reachable between those calls:
//! - **uncommitted**: rows were admitted and captured, the data file may even be
//!   on disk, but the Iceberg commit did not happen. The replay of the topic from
//!   the committed offset must bring the rows back exactly once.
//! - **committed, not published**: the commit happened and nothing after it did.
//!   The rows must be there exactly once after the restart, and sealing the same
//!   offsets again must not commit a second copy.
//!
//! No Kafka is involved: a record the broker redelivers after the crash is the
//! same `Admission::append` call.
//!
//! FLA-270: an upsert seal also deletes, in its own commit, the committed rows
//! its rows replace. Another engine (an Iceberg scan, which applies position
//! deletes) must see exactly the newest committed row of each key after every
//! seal.

use crate::common;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

use common::{
    RecoveryCaches, SealSpec, local_warehouse_sink, new_harness_catalog, seal_with, unbounded_pool,
};
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use futures::TryStreamExt;
use rust_olap::bitmap_registry::BitmapRegistry;
use rust_olap::catalog::{Catalog, SegmentMetadata};
use rust_olap::iceberg_sink::{IcebergSink, OffsetWatermark, PositionDeletes, SegmentWriteConfig};
use rust_olap::ingestion::flush::{SealIndexConfig, SealInput, seal_segment, streaming_segment_id};
use rust_olap::ingestion::live_table::{LiveTable, register_live_table};
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::publish::SealedPublication;
use rust_olap::query_exec::MutableSegmentsRegistry;
use rust_olap::table_provider::FlareTable;
use rust_olap::upsert::manager::{Admission, PartitionUpsertManager};
use rust_olap::upsert::{UpsertConfig, UpsertMode};
use tempfile::TempDir;

const TABLE: &str = "events";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Append,
    Upsert,
}

fn upsert_config() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]))
}

/// One Kafka record's rows: `ids[i]` with value `values[i]`.
fn batch(ids: &[i64], values: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int64Array::from(values.to_vec())),
        ],
    )
    .expect("build batch")
}

/// The table, its live mutable segment and the session readers query through.
struct Rig {
    data_dir: PathBuf,
    sink: Arc<IcebergSink>,
    catalog: Arc<RwLock<Catalog>>,
    bitmaps: BitmapRegistry,
    ctx: datafusion::prelude::SessionContext,
    pk: rust_olap::upsert::PkIndexRegistry,
    provider: Arc<LiveTable>,
    /// The live mutable segment of each partition, by partition number.
    segments: Vec<(i32, Mutex<Arc<MutableSegment>>)>,
    manager: Option<Arc<Mutex<PartitionUpsertManager>>>,
}

impl Rig {
    /// A new warehouse with the table created and nothing in it.
    async fn create(data_dir: &Path, kind: Kind) -> Self {
        let sink = local_warehouse_sink(data_dir).await;
        let catalog = new_harness_catalog(data_dir);
        sink.create_table(
            &catalog,
            TABLE,
            &schema(),
            rust_olap::table_settings::TableSettings {
                upsert: (kind == Kind::Upsert).then(upsert_config),
                ..Default::default()
            },
        )
        .await
        .expect("create table");
        drop(sink);
        drop(catalog);
        Self::open(data_dir, kind).await
    }

    /// As [`Self::create`], with one live segment for each of `partitions`.
    async fn create_partitioned(data_dir: &Path, kind: Kind, partitions: &[i32]) -> Self {
        let rig = Self::create(data_dir, kind).await;
        drop(rig);
        Self::open_partitioned(data_dir, kind, partitions).await
    }

    /// A restart: every in-memory object is built from Iceberg alone, and the
    /// live segment starts one past the committed offset.
    async fn open(data_dir: &Path, kind: Kind) -> Self {
        Self::open_partitioned(data_dir, kind, &[0]).await
    }

    async fn open_partitioned(data_dir: &Path, kind: Kind, partitions: &[i32]) -> Self {
        let store = rust_olap::upsert::key_store::UpsertKeyStore::open_temporary(
            rust_olap::upsert::key_store::MIN_BUDGET_BYTES,
        )
        .expect("temporary key store");
        Self::open_in(data_dir, kind, partitions, &store).await
    }

    /// As [`Self::open_partitioned`], over the given key store.
    async fn open_in(
        data_dir: &Path,
        kind: Kind,
        partitions: &[i32],
        store: &Arc<rust_olap::upsert::key_store::UpsertKeyStore>,
    ) -> Self {
        let sink = local_warehouse_sink(data_dir).await;
        let recovered =
            common::recover_from_iceberg_in(data_dir, &sink, &RecoveryCaches::new(), store).await;
        let watermark = sink
            .committed_watermark(TABLE)
            .await
            .expect("committed watermark");
        let schema = schema();
        let segments: Vec<(i32, Arc<MutableSegment>)> = partitions
            .iter()
            .map(|partition| {
                let resume = watermark
                    .as_ref()
                    .and_then(|watermark| watermark.offset(*partition))
                    .map_or(0, |committed| committed + 1);
                let segment = Arc::new(match kind {
                    Kind::Append => MutableSegment::new(Arc::clone(&schema), *partition, resume),
                    Kind::Upsert => {
                        MutableSegment::new_with_upsert(Arc::clone(&schema), *partition, resume)
                    }
                });
                (*partition, segment)
            })
            .collect();
        let manager = (kind == Kind::Upsert).then(|| {
            recovered
                .pk
                .shared_manager(TABLE)
                .expect("shared upsert manager")
        });
        let list = Arc::new(RwLock::new(
            segments
                .iter()
                .map(|(_, segment)| Arc::clone(segment))
                .collect::<Vec<_>>(),
        ));
        let registry: MutableSegmentsRegistry = Arc::new(RwLock::new(
            std::collections::HashMap::from([(TABLE.to_owned(), Arc::clone(&list))]),
        ));
        let (ctx, _inverted, table_providers) = common::create_test_session_with_bitmaps(
            &recovered.catalog,
            data_dir,
            None,
            Some(registry),
            None,
            Arc::clone(&sink),
            Arc::clone(&recovered.bitmaps),
        );
        let empty = Vec::new();
        let provider = Arc::new(
            LiveTable::new(Arc::clone(&schema), empty, Arc::clone(&list))
                .expect("mutable table provider")
                .with_bitmap_registry(Arc::clone(&recovered.bitmaps)),
        );
        provider
            .refresh_from_catalog(&recovered.catalog, TABLE)
            .expect("refresh immutable snapshot");
        ctx.register_table(
            format!("public.{TABLE}"),
            Arc::new(FlareTable::live(Arc::clone(&provider)))
                as Arc<dyn datafusion::catalog::TableProvider>,
        )
        .expect("register mutable table provider");
        register_live_table(&table_providers, TABLE, Arc::clone(&provider))
            .expect("register provider in the planner registry");
        Self {
            data_dir: data_dir.to_owned(),
            sink,
            catalog: recovered.catalog,
            bitmaps: recovered.bitmaps,
            ctx,
            pk: recovered.pk,
            provider,
            segments: segments
                .into_iter()
                .map(|(partition, segment)| (partition, Mutex::new(segment)))
                .collect(),
            manager,
        }
    }

    fn slot(&self, partition: i32) -> &Mutex<Arc<MutableSegment>> {
        &self
            .segments
            .iter()
            .find(|(candidate, _)| *candidate == partition)
            .expect("partition")
            .1
    }

    fn segment(&self) -> Arc<MutableSegment> {
        self.segment_of(0)
    }

    fn segment_of(&self, partition: i32) -> Arc<MutableSegment> {
        self.slot(partition).lock().expect("segment slot").clone()
    }

    /// Admit one record at `offset`, as the Kafka task does.
    fn append(&self, ids: &[i64], values: &[i64], offset: i64) {
        self.append_to(0, ids, values, offset);
    }

    fn try_append_batch(&self, batch: &RecordBatch, offset: i64) -> anyhow::Result<()> {
        let segment = self.segment();
        Admission::new(
            &self.provider,
            &segment,
            self.manager.as_deref(),
            &self.bitmaps,
            TABLE,
        )
        .append(batch, offset)
    }

    fn append_to(&self, partition: i32, ids: &[i64], values: &[i64], offset: i64) {
        let segment = self.segment_of(partition);
        Admission::new(
            &self.provider,
            &segment,
            self.manager.as_deref(),
            &self.bitmaps,
            TABLE,
        )
        .append(&batch(ids, values), offset)
        .expect("admit batch");
    }

    /// The first half of a seal: capture the rows and commit them to Iceberg.
    /// Nothing in memory changes afterwards; a crash here is "committed, not
    /// published".
    async fn commit(&self) -> (SegmentMetadata, i64) {
        self.commit_partition(0).await
    }

    async fn commit_partition(&self, partition: i32) -> (SegmentMetadata, i64) {
        let _seal = self.provider.seal_lock().lock_owned().await;
        let segment = self.segment_of(partition);
        let (frozen, latest_offset) = segment.freeze_capture().expect("freeze_capture");
        let rows = frozen.to_vec();
        let deletes = self.replaced_rows(&segment, &rows);
        let meta = self
            .commit_rows(partition, rows, latest_offset, &deletes)
            .await;
        (meta, latest_offset)
    }

    /// What the Kafka task computes between the capture and the commit.
    fn replaced_rows(
        &self,
        segment: &Arc<MutableSegment>,
        rows: &[RecordBatch],
    ) -> Vec<PositionDeletes> {
        let table_uuid = self.table_uuid();
        self.publication(segment, &table_uuid)
            .replaced_rows(rows, unbounded_pool())
            .expect("replaced rows")
            .deletes
    }

    async fn commit_rows(
        &self,
        partition: i32,
        rows: Vec<RecordBatch>,
        latest_offset: i64,
        deletes: &[PositionDeletes],
    ) -> SegmentMetadata {
        let watermark = OffsetWatermark::new(TABLE, vec![(partition, latest_offset)]);
        seal_segment(
            &self.sink,
            SealInput {
                batches: rows,
                table_name: TABLE,
                data_dir: &self.data_dir,
                schema: schema(),
                indexes: SealIndexConfig::default(),
                segment_id: streaming_segment_id(TABLE, partition, latest_offset),
                watermark: &watermark,
                native_uuid: None,
                write_config: SegmentWriteConfig::default(),
                deletes,
                memory_pool: unbounded_pool(),
                key_columns: None,
            },
        )
        .await
        .expect("seal_segment")
        .expect("rows to seal")
        .metadata
    }

    fn table_uuid(&self) -> String {
        self.catalog
            .read()
            .expect("catalog read")
            .get_table(TABLE)
            .expect("table exists")
            .table_uuid()
            .to_owned()
    }

    fn publication<'a>(
        &'a self,
        segment: &'a Arc<MutableSegment>,
        table_uuid: &'a str,
    ) -> SealedPublication<'a> {
        SealedPublication {
            provider: &self.provider,
            catalog: &self.catalog,
            bitmaps: &self.bitmaps,
            manager: self.manager.as_deref(),
            segment,
            table_name: TABLE,
            table_uuid,
        }
    }

    /// The committed rows another engine reads: an Iceberg scan, which applies
    /// the position deletes, as `(id, v)` sorted.
    async fn iceberg_rows(&self) -> Vec<(i64, i64)> {
        let batches: Vec<RecordBatch> = self
            .sink
            .load_owned_table(TABLE)
            .await
            .expect("load the table")
            .scan()
            .build()
            .expect("build the scan")
            .to_arrow(iceberg::arrow::ArrowReaderOptions::default())
            .await
            .expect("plan the scan")
            .try_collect()
            .await
            .expect("scan");
        let mut rows = Vec::new();
        for batch in batches {
            let column = |name: &str| {
                batch
                    .column_by_name(name)
                    .expect("column")
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64")
                    .clone()
            };
            let (ids, values) = (column("id"), column("v"));
            rows.extend((0..batch.num_rows()).map(|row| (ids.value(row), values.value(row))));
        }
        rows.sort_unstable();
        rows
    }

    /// The second half: publish the committed segment, which retires the
    /// flushed mutable rows in the same snapshot.
    async fn publish(&self, meta: SegmentMetadata) {
        self.publish_partition(0, meta).await;
    }

    async fn publish_partition(&self, partition: i32, meta: SegmentMetadata) {
        let segment = self.segment_of(partition);
        let table_uuid = self.table_uuid();
        let publication = self.publication(&segment, &table_uuid);
        let keys = publication
            .read_sealed_keys(&self.sink, &meta)
            .await
            .expect("read sealed keys");
        let successor = publication
            .publish(meta, keys.as_deref())
            .expect("publish sealed segment");
        *self.slot(partition).lock().expect("segment slot") = successor;
    }

    /// A whole seal.
    async fn seal(&self) -> i64 {
        self.seal_partition(0).await
    }

    async fn seal_partition(&self, partition: i32) -> i64 {
        let (meta, offset) = self.commit_partition(partition).await;
        self.publish_partition(partition, meta).await;
        offset
    }

    /// Every row a reader sees, as `id=v` sorted by id.
    async fn rows(&self) -> Vec<String> {
        self.rows_in(&self.ctx).await
    }

    /// [`Self::rows`] through the provider alone: planning reads no catalog, so it
    /// answers while the catalog is locked.
    async fn rows_from_snapshot(&self) -> Vec<String> {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table(
            TABLE,
            Arc::new(FlareTable::live(Arc::clone(&self.provider))) as _,
        )
        .expect("register the provider");
        self.rows_in(&ctx).await
    }

    async fn rows_in(&self, ctx: &datafusion::prelude::SessionContext) -> Vec<String> {
        let batches = ctx
            .sql("SELECT id, v FROM events ORDER BY id, v")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("query");
        let mut rows = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id");
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("v");
            rows.extend(
                (0..batch.num_rows())
                    .map(|row| format!("{}={}", ids.value(row), values.value(row))),
            );
        }
        rows
    }

    /// The offset ingestion resumes at: one past the last commit.
    async fn resume_offset(&self) -> i64 {
        self.resume_offset_of(0).await
    }

    async fn resume_offset_of(&self, partition: i32) -> i64 {
        self.sink
            .committed_watermark(TABLE)
            .await
            .expect("committed watermark")
            .and_then(|watermark| watermark.offset(partition))
            .map_or(0, |committed| committed + 1)
    }

    /// The Iceberg snapshot the table is at: it changes with every commit.
    async fn snapshot(&self) -> Option<i64> {
        self.sink.current_snapshot_id(TABLE).await
    }
}

fn expected(rows: &[(i64, i64)]) -> Vec<String> {
    let mut rows: Vec<_> = rows.to_vec();
    rows.sort_unstable();
    rows.iter().map(|(id, v)| format!("{id}={v}")).collect()
}

/// Ids `0..10` at offsets 0..9, committed and published. Returns the rig.
async fn first_commit(dir: &Path, kind: Kind) -> Rig {
    let rig = Rig::create(dir, kind).await;
    let ids: Vec<i64> = (0..10).collect();
    for id in &ids {
        rig.append(&[*id], &[*id], *id);
    }
    assert_eq!(rig.seal().await, 9);
    rig
}

/// The second record batch: for an append-only table new ids 10..20, for an
/// upsert table ids 5..15 (five overwrite committed keys, five are new), with
/// values 100 + id so a winner is visible.
fn second_batch(kind: Kind) -> Vec<(i64, i64)> {
    match kind {
        Kind::Append => (10..20).map(|id| (id, 100 + id)).collect(),
        Kind::Upsert => (5..15).map(|id| (id, 100 + id)).collect(),
    }
}

fn admit_second(rig: &Rig, kind: Kind) {
    for (index, (id, value)) in second_batch(kind).into_iter().enumerate() {
        rig.append(&[id], &[value], 10 + i64::try_from(index).unwrap());
    }
}

/// What a reader must see once the first commit and the second batch are both
/// durable: no row lost, none twice, and for an upsert table each key at its
/// latest value.
fn after_both(kind: Kind) -> Vec<String> {
    let mut rows: Vec<(i64, i64)> = (0..10).map(|id| (id, id)).collect();
    match kind {
        Kind::Append => rows.extend(second_batch(kind)),
        Kind::Upsert => {
            rows.retain(|(id, _)| *id < 5);
            rows.extend(second_batch(kind));
        }
    }
    expected(&rows)
}

fn after_first_only() -> Vec<String> {
    expected(&(0..10).map(|id| (id, id)).collect::<Vec<_>>())
}

/// Admitted and captured but never committed (the data file is even on disk):
/// the restart sees exactly the committed rows and resumes at the first
/// uncommitted offset; the broker's redelivery then brings each row back once.
async fn crash_before_the_commit(kind: Kind) {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = first_commit(&dir, kind).await;
    admit_second(&rig, kind);
    // Live, a reader already sees the uncommitted rows: that is why they are not
    // acknowledged until the commit.
    assert_ne!(rig.rows().await, after_first_only());
    // The capture wrote nothing durable; leave a stray data file in the table's
    // warehouse directory, as a crash between the file write and the commit does.
    let (frozen, _) = rig.segment().freeze_capture().expect("freeze_capture");
    let stray = stray_data_file(&dir, &frozen.to_vec());
    let snapshot = rig.snapshot().await;
    drop(rig);

    let restarted = Rig::open(&dir, kind).await;
    assert!(stray.exists(), "the stray file is still there");
    assert_eq!(restarted.snapshot().await, snapshot, "no commit was made");
    assert_eq!(restarted.rows().await, after_first_only());
    assert_eq!(restarted.resume_offset().await, 10);

    // The broker redelivers offsets 10.. and the task seals them.
    admit_second(&restarted, kind);
    assert_eq!(restarted.seal().await, 19);
    assert_eq!(restarted.rows().await, after_both(kind));
    assert_eq!(restarted.resume_offset().await, 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_only_crash_before_the_commit_loses_nothing_acknowledged_and_replays_each_row_once()
 {
    crash_before_the_commit(Kind::Append).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_crash_before_the_commit_keeps_the_committed_winner_and_replays_the_new_one_once()
{
    crash_before_the_commit(Kind::Upsert).await;
}

/// The commit happened, nothing after it did (the publication, the validity, the
/// key index and the offset bookkeeping were all in memory): the restart finds
/// every row once, and sealing the same offsets again commits nothing.
async fn crash_after_the_commit_before_the_publish(kind: Kind) {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = first_commit(&dir, kind).await;
    admit_second(&rig, kind);
    let (meta, offset) = rig.commit().await;
    assert_eq!(offset, 19);
    let committed_at = rig.snapshot().await;
    drop(rig);

    let restarted = Rig::open(&dir, kind).await;
    assert_eq!(restarted.snapshot().await, committed_at);
    assert_eq!(restarted.rows().await, after_both(kind));
    assert_eq!(restarted.resume_offset().await, 20);

    // A task that did not know the commit happened seals the same offsets
    // again: the sink recognises the segment and commits nothing.
    restarted.append(&[], &[], 0);
    drop(meta);
    let again = seal_with(
        &restarted.sink,
        SealSpec::new(&dir, TABLE, schema(), second_rows(kind), 0, 19),
    )
    .await;
    assert_eq!(
        again.id,
        rust_olap::ingestion::flush::streaming_segment_id(TABLE, 0, 19)
    );
    assert_eq!(restarted.snapshot().await, committed_at, "no second commit");
    assert_eq!(restarted.rows().await, after_both(kind));
}

fn second_rows(kind: Kind) -> Vec<RecordBatch> {
    let (ids, values): (Vec<i64>, Vec<i64>) = second_batch(kind).into_iter().unzip();
    vec![batch(&ids, &values)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_only_crash_after_the_commit_keeps_each_row_once_and_resealing_commits_nothing() {
    crash_after_the_commit_before_the_publish(Kind::Append).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_crash_after_the_commit_keeps_one_winner_per_key_and_resealing_commits_nothing() {
    crash_after_the_commit_before_the_publish(Kind::Upsert).await;
}

/// The publication completed and the table served the new rows; a crash after
/// it loses only what was never committed (the rows still in the mutable tier).
async fn crash_after_the_publish(kind: Kind) {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = first_commit(&dir, kind).await;
    admit_second(&rig, kind);
    assert_eq!(rig.seal().await, 19);
    let live = rig.rows().await;
    assert_eq!(live, after_both(kind));
    // A third record is admitted and visible, but never sealed.
    rig.append(&[0], &[900], 20);
    assert!(rig.rows().await.contains(&"0=900".to_owned()) || kind == Kind::Append);
    drop(rig);

    let restarted = Rig::open(&dir, kind).await;
    assert_eq!(
        restarted.rows().await,
        live,
        "only the committed rows survive"
    );
    assert_eq!(restarted.resume_offset().await, 20);
    // The unsealed record is redelivered and wins.
    restarted.append(&[0], &[900], 20);
    assert_eq!(restarted.seal().await, 20);
    let mut expected_rows = live;
    match kind {
        Kind::Append => expected_rows.push("0=900".to_owned()),
        Kind::Upsert => {
            let at = expected_rows
                .iter()
                .position(|row| row == "0=0")
                .expect("key 0");
            expected_rows[at] = "0=900".to_owned();
        }
    }
    expected_rows.sort_by_key(|row| {
        let (id, value) = row.split_once('=').unwrap();
        (id.parse::<i64>().unwrap(), value.parse::<i64>().unwrap())
    });
    assert_eq!(restarted.rows().await, expected_rows);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_only_crash_after_the_publish_loses_only_the_unsealed_rows() {
    crash_after_the_publish(Kind::Append).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_crash_after_the_publish_loses_only_the_unsealed_overwrite() {
    crash_after_the_publish(Kind::Upsert).await;
}

/// Writes `batches` as a Parquet file under the table's warehouse directory
/// without telling Iceberg: the file a crash between the write and the commit
/// leaves.
fn stray_data_file(data_dir: &Path, batches: &[RecordBatch]) -> PathBuf {
    let table_dir = find_table_dir(data_dir);
    let path = table_dir.join("data").join("uncommitted-crash.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = std::fs::File::create(&path).unwrap();
    let mut writer =
        datafusion::parquet::arrow::ArrowWriter::try_new(file, schema(), None).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
    }
    writer.close().unwrap();
    path
}

/// The directory of the Iceberg table named `TABLE` under the warehouse.
fn find_table_dir(root: &Path) -> PathBuf {
    fn walk(directory: &Path, found: &mut Option<PathBuf>) {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == TABLE)
                    && path.join("metadata").is_dir()
                {
                    *found = Some(path);
                    return;
                }
                walk(&path, found);
            }
        }
    }
    let mut found = None;
    walk(root, &mut found);
    found.expect("the Iceberg table directory")
}

// ---------------------------------------------------------------------------
// A refused record leaves the table as it was (the live rollback that matters
// while the server keeps running).
// ---------------------------------------------------------------------------

/// A record the table refuses (its columns are not the table's) changes
/// nothing: the prior winner is still served, the segment's offset has not
/// moved, and the next valid record for the key wins.
async fn a_refused_record_changes_nothing(kind: Kind) {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = first_commit(&dir, kind).await;
    rig.append(&[3], &[300], 10);
    let before = rig.rows().await;
    let offset_before = rig.segment().latest_offset();

    let wrong_columns = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("other", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(Int64Array::from(vec![999])),
        ],
    )
    .unwrap();
    let error = rig
        .try_append_batch(&wrong_columns, 11)
        .expect_err("a batch with other columns is refused");
    assert!(
        format!("{error:#}").contains("schema mismatch"),
        "{error:#}"
    );

    assert_eq!(
        rig.rows().await,
        before,
        "the refused record changed no row"
    );
    assert_eq!(rig.segment().latest_offset(), offset_before);
    // The next record for the same key is admitted and wins.
    rig.append(&[3], &[301], 12);
    let rows = rig.rows().await;
    match kind {
        Kind::Upsert => {
            assert!(rows.contains(&"3=301".to_owned()) && !rows.contains(&"3=300".to_owned()))
        }
        Kind::Append => {
            assert!(rows.contains(&"3=301".to_owned()) && rows.contains(&"3=300".to_owned()))
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_only_table_refuses_a_record_with_other_columns_and_admits_the_next() {
    a_refused_record_changes_nothing(Kind::Append).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_table_refuses_a_record_with_other_columns_and_keeps_the_prior_winner() {
    a_refused_record_changes_nothing(Kind::Upsert).await;
}

// ---------------------------------------------------------------------------
// Two partitions of one upsert table
// ---------------------------------------------------------------------------

/// Sealing partition 0 leaves partition 1's live keys alone, and each
/// partition's committed offset is its own: after the crash both partitions'
/// committed rows are back, each resumes after its own commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_partitions_seal_independently_and_a_restart_resumes_each_after_its_own_commit() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = Rig::create_partitioned(&dir, Kind::Upsert, &[0, 1]).await;
    rig.append_to(1, &[7], &[1], 0);
    rig.append_to(0, &[1], &[1], 0);
    assert_eq!(rig.seal_partition(0).await, 0);
    rig.append_to(1, &[7], &[2], 2);
    // Partition 1's live key was not touched by partition 0's seal.
    assert_eq!(rig.rows().await, expected(&[(1, 1), (7, 2)]));
    assert_eq!(rig.seal_partition(1).await, 2);
    // A third record on partition 0 is never sealed.
    rig.append_to(0, &[1], &[9], 1);
    assert_eq!(rig.rows().await, expected(&[(1, 9), (7, 2)]));
    drop(rig);

    let restarted = Rig::open_partitioned(&dir, Kind::Upsert, &[0, 1]).await;
    assert_eq!(restarted.rows().await, expected(&[(1, 1), (7, 2)]));
    assert_eq!(restarted.resume_offset_of(0).await, 1);
    assert_eq!(restarted.resume_offset_of(1).await, 3);
    // Partition 0's record is redelivered and wins; partition 1's winner stays.
    restarted.append_to(0, &[1], &[9], 1);
    restarted.seal_partition(0).await;
    assert_eq!(restarted.rows().await, expected(&[(1, 9), (7, 2)]));
}

// ---------------------------------------------------------------------------
// `.load` and streaming into one table
// ---------------------------------------------------------------------------

impl Rig {
    fn load_registries(&self) -> rust_olap::file_load::LoadRegistries {
        let registries = rust_olap::file_load::LoadRegistries {
            bitmaps: Arc::clone(&self.bitmaps),
            pk_index: Arc::clone(&self.pk),
            ..rust_olap::file_load::LoadRegistries::temporary().unwrap()
        };
        rust_olap::ingestion::live_table::register_live_table(
            &registries.providers,
            TABLE,
            Arc::clone(&self.provider),
        )
        .expect("register the live provider for the load");
        registries
    }

    /// `.load` of `rows` into the table, as the REPL runs it.
    async fn load(&self, name: &str, rows: &[(i64, i64)]) -> anyhow::Result<usize> {
        let mut text = String::from("id,v\n");
        for (id, value) in rows {
            text.push_str(&format!("{id},{value}\n"));
        }
        let file = self.data_dir.parent().expect("temp dir").join(name);
        std::fs::write(&file, text).expect("write the load file");
        rust_olap::file_load::load_file(
            &self.catalog,
            &self.data_dir,
            &file,
            TABLE,
            &self.sink,
            &self.load_registries(),
        )
        .await
    }
}

/// A loaded row supersedes a row in the mutable tier and one in a sealed
/// segment, and a later streamed row supersedes the loaded one: each at once
/// through the running table, and the same after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_load_and_a_streamed_row_supersede_each_other_live_and_after_a_restart() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = Rig::create(&dir, Kind::Upsert).await;
    rig.append(&[1], &[1], 0); // a
    rig.append(&[2], &[1], 1); // b
    rig.seal().await;
    rig.append(&[3], &[1], 2); // c stays in the mutable tier
    rig.load("load.csv", &[(3, 9), (1, 9)]).await.expect("load");
    assert_eq!(rig.rows().await, expected(&[(1, 9), (2, 1), (3, 9)]));

    rig.append(&[1], &[5], 3);
    assert_eq!(rig.rows().await, expected(&[(1, 5), (2, 1), (3, 9)]));
    rig.seal().await;
    assert_eq!(rig.rows().await, expected(&[(1, 5), (2, 1), (3, 9)]));
    drop(rig);
    let restarted = Rig::open(&dir, Kind::Upsert).await;
    assert_eq!(restarted.rows().await, expected(&[(1, 5), (2, 1), (3, 9)]));
}

/// An append-only load into a table being streamed into is visible through the
/// live provider at once, with no flush and no refresh.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_only_load_is_visible_through_the_live_provider_and_after_a_restart() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = Rig::create(&dir, Kind::Append).await;
    assert!(rig.rows().await.is_empty());
    rig.load("load.csv", &[(1, 1), (2, 2)]).await.expect("load");
    assert_eq!(rig.rows().await, expected(&[(1, 1), (2, 2)]));
    drop(rig);
    let restarted = Rig::open(&dir, Kind::Append).await;
    assert_eq!(restarted.rows().await, expected(&[(1, 1), (2, 2)]));
}

/// A load and a flush of the same key serialize on the table's seal lock. While
/// a flush holds the lock (here the test holds it, as the flush does for its
/// whole capture-commit-publish) the load does not commit; once it is released
/// the load commits after it and wins, live and after a restart. Never both rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_load_waits_for_the_seal_lock_and_commits_after_the_flush_that_held_it() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = Arc::new(Rig::create(&dir, Kind::Upsert).await);
    rig.append(&[1], &[1], 0);
    let before = rig.snapshot().await;

    let flush_holds_the_lock = rig.provider.seal_lock().lock_owned().await;
    let loading = {
        let rig = Arc::clone(&rig);
        tokio::spawn(async move { rig.load("load.csv", &[(1, 2)]).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !loading.is_finished(),
        "the load must wait for the seal lock"
    );
    assert_eq!(
        rig.snapshot().await,
        before,
        "the load committed nothing while it waited"
    );

    // The flush finishes (its commit and publication both run under the lock),
    // then the load proceeds.
    let (frozen, latest) = rig.segment().freeze_capture().expect("capture");
    let meta = seal_with(
        &rig.sink,
        SealSpec::new(&dir, TABLE, schema(), frozen.to_vec(), 0, latest),
    )
    .await;
    rig.publish(meta).await;
    drop(flush_holds_the_lock);
    loading.await.expect("join").expect("load");

    assert_eq!(
        rig.rows().await,
        expected(&[(1, 2)]),
        "the later commit wins live"
    );
    let rig = Arc::try_unwrap(rig).ok().expect("no other owner");
    drop(rig);
    let restarted = Rig::open(&dir, Kind::Upsert).await;
    assert_eq!(
        restarted.rows().await,
        expected(&[(1, 2)]),
        "and after a restart"
    );
}

/// The other order: the load commits first, a streamed row for the same key
/// arrives afterwards and seals: the streamed row wins live and after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_row_sealed_after_a_load_wins_live_and_after_a_restart() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = Rig::create(&dir, Kind::Upsert).await;
    rig.load("load.csv", &[(1, 2)]).await.expect("load");
    rig.append(&[1], &[3], 0);
    rig.seal().await;
    assert_eq!(rig.rows().await, expected(&[(1, 3)]));
    drop(rig);
    let restarted = Rig::open(&dir, Kind::Upsert).await;
    assert_eq!(restarted.rows().await, expected(&[(1, 3)]));
}

// ---------------------------------------------------------------------------
// A refused record while a reader holds the sealed winner
// ---------------------------------------------------------------------------

/// The sealed winner of a key survives a refused overwrite and a reader that
/// planned before it: the refused record changes no answer, the next valid
/// record replaces the winner for new queries only, and the old plan still reads
/// the winner it was planned against.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_sealed_winner_survives_a_refused_overwrite_and_an_old_plan_reads_it_unchanged() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = Rig::create(&dir, Kind::Upsert).await;
    rig.append(&[1], &[1], 0);
    rig.seal().await;
    let old_plan = rig
        .ctx
        .sql("SELECT v FROM events")
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");

    let wrong_columns = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("other", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![2])),
        ],
    )
    .unwrap();
    rig.try_append_batch(&wrong_columns, 1)
        .expect_err("the batch is refused");
    assert_eq!(rig.rows().await, expected(&[(1, 1)]));
    assert_eq!(rig.segment().num_rows(), 0, "nothing was buffered");
    assert_eq!(rig.resume_offset().await, 1);

    rig.append(&[1], &[2], 1);
    assert_eq!(rig.rows().await, expected(&[(1, 2)]));
    let old = datafusion::physical_plan::collect(old_plan, rig.ctx.task_ctx())
        .await
        .expect("the old plan runs");
    let old_values: Vec<i64> = old
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(
        old_values,
        [1],
        "the old plan keeps the winner it planned against"
    );
    rig.seal().await;
    assert_eq!(rig.rows().await, expected(&[(1, 2)]));
    assert_eq!(rig.resume_offset().await, 2);
}

/// The one validity store is the in-memory registry: nothing validity-related is
/// ever written next to the data, however many seals overwrite keys, and a
/// restart rebuilds the same winners from Iceberg alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upsert_validity_is_never_written_to_disk_and_a_restart_rebuilds_the_winners() {
    fn files(root: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                files(&path, found);
            } else {
                found.push(path);
            }
        }
    }
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = Rig::create(&dir, Kind::Upsert).await;
    rig.append(&[1], &[1], 0);
    rig.append(&[2], &[1], 1);
    rig.seal().await;
    rig.append(&[1], &[2], 2);
    rig.append(&[3], &[1], 3);
    rig.seal().await;
    rig.append(&[2], &[2], 4);
    let live = expected(&[(1, 2), (2, 2), (3, 1)]);
    assert_eq!(rig.rows().await, live);
    rig.seal().await;
    assert_eq!(rig.rows().await, live);
    drop(rig);

    let mut found = Vec::new();
    files(&dir, &mut found);
    let validity: Vec<_> = found
        .iter()
        .filter(|path| {
            let name = path.file_name().unwrap().to_string_lossy().to_lowercase();
            name.contains("valid") || name.contains("bitmap")
        })
        .collect();
    assert!(validity.is_empty(), "validity stored on disk: {validity:?}");
    // Nor does anything record an offset: Iceberg's commits are the only record.
    let offsets: Vec<_> = found
        .iter()
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .contains("offsets")
        })
        .collect();
    assert!(offsets.is_empty(), "an offsets file is kept: {offsets:?}");
    let restarted = Rig::open(&dir, Kind::Upsert).await;
    assert_eq!(restarted.rows().await, live);
}

// ─── FLA-251: the upsert primary-key map lives in fjall ────────────────────────
//
// The key store is a disposable cache under `--upsert-key-memory`: it is rebuilt
// from Iceberg at every start, and what it holds is charged to the shared pool.

mod key_store {
    use super::*;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use rust_olap::ingestion::flush::streaming_segment_id;
    use rust_olap::upsert::key_store::{
        CommittedRow, DEFAULT_MEMTABLE_HEADROOM_BYTES, StoredLocation, TableKeys, UpsertKeyStore,
        available_cpus, cache_need_bytes, encode_key,
    };

    /// A small limit: its memtables hold a few tens of thousands of keys, so
    /// most of the table's keys must live on disk.
    const SMALL_BUDGET: usize = 16 << 20;
    const POOL_LIMIT: usize = 64 << 20;

    fn small_store(dir: &Path) -> (Arc<dyn MemoryPool>, Arc<UpsertKeyStore>) {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL_LIMIT));
        let store = UpsertKeyStore::open(&dir.join("upsert-keys"), SMALL_BUDGET, &pool)
            .expect("open the key store");
        (pool, store)
    }

    async fn count(rig: &Rig) -> i64 {
        let batches = rig
            .ctx
            .sql("SELECT COUNT(*) FROM events")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("query");
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count")
            .value(0)
    }

    async fn value_of(rig: &Rig, id: i64) -> Vec<i64> {
        let batches = rig
            .ctx
            .sql(&format!("SELECT v FROM events WHERE id = {id}"))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("query");
        batches
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("v");
                (0..batch.num_rows())
                    .map(|row| column.value(row))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    const KEYS: i64 = 100_000;
    const CHUNK: i64 = 5_000;

    /// What one admitted batch adds to the memtables at most: `CHUNK` keys
    /// whose unsaved rows each replace a row of a sealed segment, the largest
    /// location the store holds, measured in an otherwise empty store.
    fn batch_heap(dir: &Path) -> u64 {
        let (_pool, store) = small_store(dir);
        let table = store.open_table().expect("table");
        let segment_id = streaming_segment_id(TABLE, 0, KEYS / CHUNK - 1);
        let mut batch = store.batch();
        for row in 0..u32::try_from(CHUNK).expect("chunk") {
            let location = StoredLocation::Mutable {
                segment: 0,
                doc_id: row,
                replaced: Some(CommittedRow {
                    segment_id: segment_id.clone(),
                    doc_id: row,
                }),
            };
            batch.insert(
                table.keyspace(),
                encode_key(u64::from(row)),
                location.encode(),
            );
        }
        store.commit(batch).expect("write one batch");
        store.charge().expect("measure").memtables
    }

    /// A table with far more keys than its budget keeps ingesting correctly:
    /// old and new keys are updated across a seal, `COUNT(*)` and the latest
    /// values are right, most keys are on disk, and the pool never goes over.
    /// The key store stays within its budget plus two batches: a write is
    /// checked before it is added, so both the active memtable and the flushed
    /// copy fjall keeps can pass half the memtable share by a batch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_upsert_table_with_more_keys_than_its_budget_stays_correct_and_inside_the_pool() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        drop(Rig::create(&dir, Kind::Upsert).await);
        let (pool, store) = small_store(&dir);
        let rig = Rig::open_in(&dir, Kind::Upsert, &[0], &store).await;
        let bound = SMALL_BUDGET as u64 + 2 * batch_heap(&tmp.path().join("one-batch"));
        let mut offset = 0;
        let mut peak = 0;
        let admit = |rig: &Rig, ids: Vec<i64>, value: i64, offset: &mut i64, peak: &mut usize| {
            for chunk in ids.chunks(CHUNK as usize) {
                let values: Vec<i64> = chunk.iter().map(|id| id * 10 + value).collect();
                rig.append(chunk, &values, *offset);
                *offset += 1;
                *peak = (*peak).max(pool.reserved());
                assert!(
                    pool.reserved() <= POOL_LIMIT,
                    "the pool is never over its limit"
                );
                // Memtables and cache stay inside the limit and two batches;
                // the pool is charged what is held.
                let held = store.charge().expect("measure");
                assert!(
                    held.memtables + held.cache <= bound,
                    "{held:?} against {bound} bytes"
                );
                let charged = store.charged_bytes().expect("charge");
                assert_eq!(charged as u64, held.charged());
                assert!(pool.reserved() >= charged, "the charge is in the pool");
            }
        };

        // Every key once, sealed; then update the older half and add new keys.
        admit(&rig, (0..KEYS).collect(), 1, &mut offset, &mut peak);
        assert_eq!(rig.seal().await, offset - 1);
        admit(&rig, (0..KEYS / 2).collect(), 2, &mut offset, &mut peak);
        admit(
            &rig,
            (KEYS..KEYS + KEYS / 2).collect(),
            3,
            &mut offset,
            &mut peak,
        );
        // Keys of the sealed segment and of the mutable one, in one batch.
        admit(
            &rig,
            vec![0, 1, KEYS, KEYS + 1, 5, 5],
            4,
            &mut offset,
            &mut peak,
        );
        assert_eq!(rig.seal().await, offset - 1);
        admit(&rig, vec![KEYS / 2, KEYS + 7], 5, &mut offset, &mut peak);

        assert_eq!(count(&rig).await, KEYS + KEYS / 2);
        for (id, latest) in [
            (0, 4),
            (1, 4),
            (5, 4),
            (7, 2),
            (KEYS / 2, 5),
            (KEYS / 2 + 1, 1),
            (KEYS, 4),
            (KEYS + 7, 5),
            (KEYS + 100, 3),
        ] {
            assert_eq!(value_of(&rig, id).await, [id * 10 + latest], "key {id}");
        }

        // The index holds every distinct key; none still names the sealed
        // mutable source; most of them are on disk, not in the memtable.
        let manager = rig.manager.as_ref().expect("upsert manager");
        let manager = manager.lock().unwrap();
        let (total, mutable) = manager.count_entries_scanning().unwrap();
        assert_eq!(total, u64::try_from(KEYS + KEYS / 2).unwrap());
        assert_eq!(manager.len() as u64, total, "the key count stays exact");
        assert_eq!(mutable, 2, "only the two rows still in the live segment");
        let table_count = manager.table_keys().expect("keys").keyspace().table_count();
        assert!(table_count > 0, "the keys spilled to disk tables");
        assert!(
            store.disk_bytes().unwrap() > 100_000,
            "{} keys cannot fit a {SMALL_BUDGET}-byte budget",
            total
        );
        assert!(peak <= POOL_LIMIT);
    }

    /// A restart rebuilds the keyspace from Iceberg alone, and upserts after it
    /// replace the right rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restart_rebuilds_the_keyspace_from_iceberg_and_upserts_still_replace_the_right_rows()
    {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        drop(Rig::create(&dir, Kind::Upsert).await);
        let (_pool, store) = small_store(&dir);
        let rig = Rig::open_in(&dir, Kind::Upsert, &[0], &store).await;
        let ids: Vec<i64> = (0..20_000).collect();
        let values: Vec<i64> = ids.iter().map(|id| id * 10 + 1).collect();
        rig.append(&ids, &values, 0);
        assert_eq!(rig.seal().await, 0);
        // Second segment overwrites a slice of the first.
        let ids: Vec<i64> = (10_000..30_000).collect();
        let values: Vec<i64> = ids.iter().map(|id| id * 10 + 2).collect();
        rig.append(&ids, &values, 1);
        assert_eq!(rig.seal().await, 1);
        drop(rig);
        drop(store);

        // A new process: a new store, its directory deleted and rebuilt.
        let (_pool, store) = small_store(&dir);
        assert_eq!(store.keyspace_count(), 0, "the old store is gone");
        let restarted = Rig::open_in(&dir, Kind::Upsert, &[0], &store).await;
        assert_eq!(store.keyspace_count(), 1, "one keyspace for the one table");
        {
            let manager = restarted.manager.as_ref().unwrap().lock().unwrap();
            let (total, mutable) = manager.count_entries_scanning().unwrap();
            assert_eq!((total, mutable), (30_000, 0));
            assert_eq!(manager.len(), 30_000);
        }
        assert_eq!(count(&restarted).await, 30_000);
        assert_eq!(value_of(&restarted, 5).await, [51]);
        assert_eq!(value_of(&restarted, 15_000).await, [150_002]);

        // Upserts after the restart replace the right rows, in the old
        // segments' ranges and among new keys.
        restarted.append(&[5, 15_000, 29_999, 30_000], &[0, 0, 0, 0], 2);
        assert_eq!(count(&restarted).await, 30_001);
        for id in [5, 15_000, 29_999, 30_000] {
            assert_eq!(value_of(&restarted, id).await, [0], "key {id}");
        }
        assert_eq!(value_of(&restarted, 6).await, [61]);
        assert_eq!(restarted.seal().await, 2);
        assert_eq!(count(&restarted).await, 30_001);
    }

    /// A recovered table whose rebuild memory the pool cannot cover refuses
    /// startup instead of being served without its key index.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_startup_rebuild_that_does_not_fit_the_pool_refuses_with_the_numbers() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        drop(Rig::create(&dir, Kind::Upsert).await);
        let (_pool, store) = small_store(&dir);
        let rig = Rig::open_in(&dir, Kind::Upsert, &[0], &store).await;
        let ids: Vec<i64> = (0..40_000).collect();
        rig.append(&ids, &ids, 0);
        assert_eq!(rig.seal().await, 0);
        drop(rig);
        drop(store);

        // The 40,000 x 16-byte rebuild vector does not fit.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(300_000));
        let store = UpsertKeyStore::open(&dir.join("upsert-keys"), SMALL_BUDGET, &pool).unwrap();
        let sink = local_warehouse_sink(&dir).await;
        let catalog = Arc::new(RwLock::new(Catalog::new(&dir)));
        rust_olap::committed_recovery::load_catalog_from_iceberg(&catalog, sink.as_ref())
            .await
            .unwrap();
        let caches = RecoveryCaches::new();
        let bitmaps = rust_olap::bitmap_registry::new_accounted_bitmap_registry(store.pool());
        let pk = rust_olap::upsert::new_pk_index_registry(&store);
        let error = rust_olap::committed_recovery::recover_committed_tables(
            &dir,
            &catalog,
            rust_olap::committed_recovery::RecoveryTargets {
                sink: sink.as_ref(),
                bitmap_registry: &bitmaps,
                pk_index_registry: &pk,
                star_tree_cache: &caches.star_tree,
                inverted_cache: &caches.inverted,
                bloom_cache: &caches.bloom,
                range_cache: None,
            },
        )
        .await
        .expect_err("startup refuses");
        let message = format!("{error:#}");
        assert!(
            message.contains("640000 bytes")
                && message.contains("startup rebuild")
                && message.contains("--memory-limit"),
            "{message}"
        );
        assert_eq!(
            store.keyspace_count(),
            0,
            "the failed rebuild left no keyspace"
        );
    }

    /// A key that arrives on two partitions (the topic is meant to be partitioned
    /// by key, so this is outside the contract). Partition 0's seal captures a
    /// row; before it publishes, partition 1 admits a newer row of the same key,
    /// which invalidates the captured row in partition 0's live segment. The
    /// seal then publishes the captured row as valid.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_on_two_partitions_is_read_once_after_the_first_partition_seals() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        let rig = Rig::create_partitioned(&dir, Kind::Upsert, &[0, 1]).await;
        rig.append_to(0, &[7], &[1], 0);
        let (meta, _) = rig.commit_partition(0).await;
        // Partition 1's newer row of key 7 arrives while partition 0's seal is
        // between its capture and its publication.
        rig.append_to(1, &[7], &[2], 0);
        rig.publish_partition(0, meta).await;
        assert_eq!(
            rig.rows().await,
            expected(&[(7, 2)]),
            "one visible row for key 7, the newer one"
        );
        // A later update of the key leaves one row, not two.
        rig.append_to(1, &[7], &[3], 1);
        assert_eq!(rig.rows().await, expected(&[(7, 3)]));
    }

    /// A stop discards a partition's unsealed rows: the key index removes the keys
    /// whose latest row was one of them (one scan), releases the segment's buffer
    /// and keeps its key count exact.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_removes_the_keys_of_the_discarded_rows_and_releases_their_segment() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        let rig = Rig::create_partitioned(&dir, Kind::Upsert, &[0, 1]).await;
        rig.append(&[1, 2, 3], &[1, 2, 3], 0);
        assert_eq!(rig.seal().await, 0);
        // Keys 2 and 9 get a hot row on partition 0; key 5 a hot row on partition 1.
        rig.append_to(0, &[2, 9], &[20, 90], 1);
        rig.append_to(1, &[5], &[50], 0);
        let discarded = rig.segment_of(0);
        let before = Arc::strong_count(&discarded);
        let removed = {
            let mut manager = rig.manager.as_ref().unwrap().lock().unwrap();
            assert_eq!(manager.len(), 5);
            manager
                .discard_mutables(std::slice::from_ref(&discarded))
                .unwrap()
        };
        assert_eq!(
            removed, 2,
            "keys 2 and 9: their latest row was a discarded one"
        );
        assert_eq!(
            Arc::strong_count(&discarded),
            before - 1,
            "the index no longer holds the segment"
        );
        let manager = rig.manager.as_ref().unwrap().lock().unwrap();
        let (total, mutable) = manager.count_entries_scanning().unwrap();
        assert_eq!(
            (total, mutable),
            (3, 1),
            "keys 1, 3 sealed and 5 on partition 1"
        );
        assert_eq!(manager.len(), 3, "the count follows the scan");
    }

    /// Another writer (an index build) publishing while a failed stop's rebuild
    /// is installing never pairs the rebuilt validity with the discarded rows.
    /// A held catalog read lock stops the rebuild at its install.
    #[test]
    fn a_publication_during_the_rebuild_after_a_failed_stop_shows_each_key_once() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        let rig = runtime.block_on(async {
            let rig = Rig::create(&dir, Kind::Upsert).await;
            rig.append(&[1, 2], &[1, 2], 0);
            assert_eq!(rig.seal().await, 0);
            rig.append(&[1], &[10], 1);
            rig
        });
        let caches = RecoveryCaches::new();
        let (published, rows) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let reader = rig.catalog.read().unwrap();
            let rebuild = scope.spawn(|| {
                runtime.block_on(rust_olap::committed_recovery::recover_after_failed_stop(
                    &dir,
                    &rig.catalog,
                    rust_olap::committed_recovery::RecoveryTargets {
                        sink: rig.sink.as_ref(),
                        bitmap_registry: &rig.bitmaps,
                        pk_index_registry: &rig.pk,
                        star_tree_cache: &caches.star_tree,
                        inverted_cache: &caches.inverted,
                        bloom_cache: &caches.bloom,
                        range_cache: None,
                    },
                    &rig.provider,
                    TABLE,
                ))
            });
            // A queued writer refuses new readers: the rebuild has reached its install.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while rig.catalog.try_read().is_ok() {
                assert!(std::time::Instant::now() < deadline, "no install");
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            scope.spawn(|| {
                rig.provider.publish_current(TABLE).expect("publish");
                published
                    .send(runtime.block_on(rig.rows_from_snapshot()))
                    .expect("report rows");
            });
            let early = rows.recv_timeout(std::time::Duration::from_secs(2));
            drop(reader);
            rebuild.join().unwrap().expect("rebuild");
            let seen = early.unwrap_or_else(|_| rows.recv().expect("rows"));
            assert_eq!(seen, expected(&[(1, 1), (2, 2)]));
        });
        // One keyspace, the rebuilt one, and the pool charged with what the
        // store holds now.
        assert_charge_is_current(&rig, 1);
    }

    /// The store holds `keyspaces` tables and its charge was left at what it
    /// holds. `rig.manager` is the manager from before a rebuild.
    fn assert_charge_is_current(rig: &Rig, keyspaces: usize) {
        let manager = rig.manager.as_ref().expect("upsert manager");
        let store = Arc::clone(manager.lock().unwrap().store());
        assert_eq!(store.keyspace_count(), keyspaces);
        let charged = store.charged_bytes().expect("charge") as u64;
        assert_eq!(charged, store.charge().expect("measure").charged());
    }

    /// A failed stop releases the discarded rows even when the rebuild cannot
    /// read Iceberg: their reservation is returned either way.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rebuild_that_cannot_read_iceberg_releases_the_discarded_rows() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        let rig = Rig::create(&dir, Kind::Upsert).await;
        rig.append(&[1, 2], &[1, 2], 0);
        assert_eq!(rig.seal().await, 0);
        rig.append(&[1], &[10], 1);
        let discarded = rig.segment();
        let warehouse = dir.join("warehouse");
        let access = |mode| {
            std::fs::set_permissions(&warehouse, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        access(0o000);
        let caches = RecoveryCaches::new();
        let rebuilt = rust_olap::committed_recovery::recover_after_failed_stop(
            &dir,
            &rig.catalog,
            rust_olap::committed_recovery::RecoveryTargets {
                sink: rig.sink.as_ref(),
                bitmap_registry: &rig.bitmaps,
                pk_index_registry: &rig.pk,
                star_tree_cache: &caches.star_tree,
                inverted_cache: &caches.inverted,
                bloom_cache: &caches.bloom,
                range_cache: None,
            },
            &rig.provider,
            TABLE,
        )
        .await;
        access(0o755);
        rebuilt.expect_err("Iceberg cannot be read");
        rust_olap::committed_recovery::publish_no_segments(&rig.catalog, &rig.provider, TABLE)
            .expect("publish the empty table");
        assert_eq!(
            Arc::strong_count(&discarded),
            2,
            "only the rig's slot and this test still hold the discarded rows"
        );
        assert_charge_is_current(&rig, 0);
    }

    /// An admission that fails before it publishes changes nothing: no rows are
    /// left in the segment without a key entry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_admission_leaves_no_rows_without_a_key_entry() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        let rig = Rig::create(&dir, Kind::Upsert).await;
        rig.append(&[1, 2], &[1, 2], 0);
        // The table's key index goes away (as a DROP does) under a live segment.
        rig.manager
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .retire()
            .unwrap();
        let before = rig.rows().await;
        let error = rig
            .try_append_batch(&batch(&[3], &[3]), 1)
            .expect_err("no key index");
        assert!(format!("{error:#}").contains("key index"), "{error:#}");
        assert_eq!(rig.rows().await, before, "the refused record added no row");
    }

    /// DROP deletes the table's keyspace and a
    /// table created again under the name starts empty.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_a_table_deletes_its_keyspace_and_returns_its_memory() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        drop(Rig::create(&dir, Kind::Upsert).await);
        let (_pool, store) = small_store(&dir);
        let rig = Rig::open_in(&dir, Kind::Upsert, &[0], &store).await;
        rig.append(&[1, 2, 3], &[1, 2, 3], 0);
        rig.pk
            .create_table_index("second", &upsert_config())
            .expect("second table");
        assert_eq!(store.keyspace_count(), 2);
        rig.pk.release_table("second").unwrap();
        assert_eq!(store.keyspace_count(), 1);
        rig.pk.release_table(TABLE).unwrap();
        assert_eq!(
            store.keyspace_count(),
            0,
            "DROP removed the table's keyspace"
        );
    }

    /// FLA-251 measurement, release only: upsert ingest throughput through the
    /// real admission path, the seal, and the startup rebuild, at `FLA251_KEYS`
    /// distinct keys (default 1,000,000). The same test body ran on the base
    /// commit (in-memory map) and on this one (fjall), on the same machine.
    ///
    /// ```text
    /// FLA251_KEYS=1000000 cargo test --release --test integration \
    ///   ingest_crash_restart_e2e::key_store::measure -- --ignored --nocapture
    /// ```
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "FLA-251 measurement; release builds only"]
    async fn measure_upsert_ingest_seal_and_rebuild() {
        assert!(!cfg!(debug_assertions), "measure in a release build");
        let keys: i64 = std::env::var("FLA251_KEYS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(1_000_000);
        const BATCH: i64 = 1_000;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        let rig = Rig::create(&dir, Kind::Upsert).await;
        drop(rig);
        // The `--upsert-key-memory` to measure at; unset, the default's floor
        // (the cache need plus the memtable headroom).
        let limit: usize = std::env::var("FLA251_KEY_MEMORY_BYTES")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| {
                cache_need_bytes(available_cpus()) + DEFAULT_MEMTABLE_HEADROOM_BYTES
            });
        let store = UpsertKeyStore::open_temporary(limit).expect("temporary key store");
        let rig = Rig::open_in(&dir, Kind::Upsert, &[0], &store).await;
        let report = |phase: &str, rows: i64, elapsed: std::time::Duration| {
            eprintln!(
                "FLA251 {phase}: {rows} rows in {:.2} s = {:.0} rows/s, {:.2} us/row",
                elapsed.as_secs_f64(),
                rows as f64 / elapsed.as_secs_f64(),
                elapsed.as_secs_f64() * 1e6 / rows as f64
            );
        };
        let mut offset = 0_i64;
        let started = std::time::Instant::now();
        for start in (0..keys).step_by(BATCH as usize) {
            let ids: Vec<i64> = (start..(start + BATCH).min(keys)).collect();
            rig.append(&ids, &ids, offset);
            offset += 1;
        }
        report("insert-new-keys", keys, started.elapsed());

        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut random_key = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            i64::try_from(state % u64::try_from(keys).unwrap()).unwrap()
        };
        let started = std::time::Instant::now();
        for _ in (0..keys).step_by(BATCH as usize) {
            let ids: Vec<i64> = (0..BATCH).map(|_| random_key()).collect();
            rig.append(&ids, &ids, offset);
            offset += 1;
        }
        report("update-uniform-live", keys, started.elapsed());

        let started = std::time::Instant::now();
        rig.seal().await;
        report("seal", keys, started.elapsed());

        // Sealed keys are now immutable entries: update them again.
        let started = std::time::Instant::now();
        for _ in (0..keys).step_by(BATCH as usize) {
            let ids: Vec<i64> = (0..BATCH).map(|_| random_key()).collect();
            rig.append(&ids, &ids, offset);
            offset += 1;
        }
        report("update-uniform-sealed", keys, started.elapsed());
        rig.seal().await;
        drop(rig);

        let started = std::time::Instant::now();
        let restarted = Rig::open(&dir, Kind::Upsert).await;
        report("startup-recovery (rebuild)", keys, started.elapsed());
        eprintln!("FLA251 writers stalled {:?}", store.stalled());
        drop(restarted);
    }

    // FLA-260 measurements, release only.

    fn env_number(name: &str, default: u64) -> u64 {
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    }

    fn rss_bytes() -> u64 {
        let output = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .expect("run ps");
        let kib: u64 = String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse()
            .expect("rss");
        kib * 1024
    }

    fn unlimited_pool_store(dir: &Path, limit: u64) -> Arc<UpsertKeyStore> {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 40));
        UpsertKeyStore::open(dir, usize::try_from(limit).unwrap(), &pool).expect("open")
    }

    /// Commit `rows` keys from `first` to `table`, as ingestion does: look each
    /// up, then write its location.
    fn upsert_batch(
        store: &UpsertKeyStore,
        table: &TableKeys,
        first: u64,
        rows: u64,
        charged: bool,
    ) {
        let mut batch = store.batch();
        for key in first..first + rows {
            table.keyspace().get(encode_key(key)).expect("read");
            batch.insert(
                table.keyspace(),
                encode_key(key),
                StoredLocation::Mutable {
                    replaced: None,
                    segment: 1,
                    doc_id: 1,
                }
                .encode(),
            );
        }
        if charged {
            store.commit(batch).expect("commit");
        } else {
            batch.commit().expect("commit");
        }
    }

    /// Rows per second and memory with four busy tables beside
    /// `FLA260_IDLE_TABLES` idle ones under `FLA260_LIMIT_BYTES`. One process
    /// per arm, so RSS is the arm's own.
    ///
    /// ```text
    /// FLA260_LIMIT_BYTES=67108864 cargo test --release --test integration \
    ///   ingest_crash_restart_e2e::key_store::measure_early_flushing -- --ignored --nocapture
    /// ```
    #[test]
    #[ignore = "FLA-260 measurement; release builds only"]
    fn measure_early_flushing() {
        const BUSY: u64 = 4;
        const BATCH: u64 = 1_000;
        const ROUNDS: u64 = 1_000;
        let release = std::hint::black_box(cfg!(not(debug_assertions)));
        assert!(release, "measure in a release build");
        let limit = env_number("FLA260_LIMIT_BYTES", 64 << 20);
        let idle = env_number("FLA260_IDLE_TABLES", 0);
        let tmp = TempDir::new().unwrap();
        let store = unlimited_pool_store(&tmp.path().join("keys"), limit);
        let idle_tables: Vec<TableKeys> = (0..idle)
            .map(|_| store.open_table().expect("table"))
            .collect();
        for table in &idle_tables {
            upsert_batch(&store, table, 0, 10, true);
        }
        let busy: Vec<TableKeys> = (0..BUSY)
            .map(|_| store.open_table().expect("table"))
            .collect();
        let baseline = rss_bytes();
        let done = std::sync::atomic::AtomicBool::new(false);
        let (peak_rss, elapsed, peak) = std::thread::scope(|scope| {
            let sampler = scope.spawn(|| {
                let mut peak = 0;
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    peak = peak.max(rss_bytes());
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                peak
            });
            let mut peak = rust_olap::upsert::key_store::MemoryUse::default();
            let started = std::time::Instant::now();
            for round in 0..ROUNDS {
                for table in &busy {
                    // New keys, then updates of the same range.
                    upsert_batch(&store, table, (round / 2) * BATCH, BATCH, true);
                }
                if round % 20 == 19 {
                    let held = store.charge().expect("measure");
                    if held.charged() > peak.charged() {
                        peak = held;
                    }
                }
            }
            let elapsed = started.elapsed();
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            (sampler.join().unwrap(), elapsed, peak)
        });
        let rows = ROUNDS * BUSY * BATCH;
        let tables: usize = busy.iter().map(|t| t.keyspace().table_count()).sum();
        let growth = peak_rss.saturating_sub(baseline);
        eprintln!(
            "FLA260 limit {limit} idle {idle}: {rows} rows in {elapsed:.2?} = {} rows/s; \
             {tables} disk tables; peak charge {peak:?} = {}; peak RSS growth {growth} \
             ({}% of limit, {}% of charge); writers stalled {:?}",
            u128::from(rows) * 1_000_000_000 / elapsed.as_nanos(),
            peak.charged(),
            growth * 100 / limit,
            growth * 100 / peak.charged(),
            store.stalled(),
        );
    }

    /// `FLA260_WRITERS` threads inserting into a table each, `FLA260_BATCH` keys
    /// a commit, under `FLA260_LIMIT_BYTES`, sampling what the store holds
    /// while they write.
    #[test]
    #[ignore = "FLA-260 measurement; release builds only"]
    fn measure_concurrent_writers() {
        let release = std::hint::black_box(cfg!(not(debug_assertions)));
        assert!(release, "measure in a release build");
        let limit = env_number("FLA260_LIMIT_BYTES", 64 << 20);
        let writers = env_number("FLA260_WRITERS", 32);
        let rows = env_number("FLA260_BATCH", 5_000);
        let commits = env_number("FLA260_COMMITS", 60);
        // Keys per table. Fewer than are written makes later commits updates,
        // whose lookups fill the block cache.
        let keys = env_number("FLA260_KEYS", rows * commits);
        let tmp = TempDir::new().unwrap();
        let store = unlimited_pool_store(&tmp.path().join("keys"), limit);
        let tables: Vec<TableKeys> = (0..writers)
            .map(|_| store.open_table().expect("table"))
            .collect();
        let done = std::sync::atomic::AtomicBool::new(false);
        let (peak, elapsed) = std::thread::scope(|scope| {
            let sampler = scope.spawn(|| {
                let mut peak = (0, 0);
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    let held = store.charge().expect("measure");
                    peak.0 = peak.0.max(held.memtables);
                    peak.1 = peak.1.max(held.memtables + held.cache);
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                peak
            });
            let started = std::time::Instant::now();
            let threads: Vec<_> = tables
                .iter()
                .map(|table| {
                    let store = &store;
                    scope.spawn(move || {
                        for commit in 0..commits {
                            upsert_batch(store, table, commit * rows % keys, rows, true);
                        }
                    })
                })
                .collect();
            for thread in threads {
                thread.join().expect("writer");
            }
            let elapsed = started.elapsed();
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            (sampler.join().unwrap(), elapsed)
        });
        let total = writers * rows * commits;
        eprintln!(
            "FLA260 writers {writers} batch {rows} limit {limit}: {total} rows, {} rows/s, peak memtables {} and with cache {}, writers stalled {:?} of {elapsed:?} each",
            u128::from(total) * 1_000_000_000 / elapsed.as_nanos(),
            peak.0,
            peak.1,
            store.stalled() / u32::try_from(writers).unwrap(),
        );
    }

    /// The cost of the charge per write batch: `store.commit` against the bare
    /// batch commit, with `FLA260_TABLES` tables (six disk tables each),
    /// `FLA260_BATCH` rows a batch and `FLA260_WRITERS` threads writing at once.
    #[test]
    #[ignore = "FLA-260 measurement; release builds only"]
    fn measure_charge_cost() {
        const BATCHES: u64 = 2_000;
        let release = std::hint::black_box(cfg!(not(debug_assertions)));
        assert!(release, "measure in a release build");
        let count = env_number("FLA260_TABLES", 100);
        let rows = env_number("FLA260_BATCH", 1_000);
        let writers = env_number("FLA260_WRITERS", 1);
        for charged in [false, true] {
            let tmp = TempDir::new().unwrap();
            // Far above what is written: nothing is flushed early.
            let store = unlimited_pool_store(&tmp.path().join("keys"), 8 << 30);
            let tables: Vec<TableKeys> = (0..count)
                .map(|_| store.open_table().expect("table"))
                .collect();
            for round in 0..6 {
                for table in &tables {
                    upsert_batch(&store, table, round * 2_000, 2_000, false);
                    table.keyspace().rotate_memtable().expect("rotate");
                }
            }
            std::thread::sleep(std::time::Duration::from_secs(5));
            let files: usize = tables.iter().map(|t| t.keyspace().table_count()).sum();
            let started = std::time::Instant::now();
            std::thread::scope(|scope| {
                for writer in 0..writers {
                    let (store, tables) = (&store, &tables);
                    scope.spawn(move || {
                        for batch in 0..BATCHES {
                            // Each writer has its own tables (all share one when
                            // there are fewer tables than writers).
                            let table = &tables
                                [usize::try_from((writer + batch * writers) % count).unwrap()];
                            upsert_batch(store, table, batch % 12 * rows, rows, charged);
                        }
                    });
                }
            });
            eprintln!(
                "FLA260 tables {count} ({files} disk tables) batch {rows} writers {writers} \
                 charged {charged}: {:.1?} per batch per writer",
                started.elapsed() / u32::try_from(BATCHES).unwrap()
            );
        }
    }
}

/// A small fixed-seed generator: the sequence is the same on every run.
struct Sequence(u64);

impl Sequence {
    const fn below(&mut self, bound: u64) -> u64 {
        // xorshift64
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

/// What the generated sequence has admitted and committed.
#[derive(Default)]
struct Model {
    /// The newest committed row of each key.
    committed: std::collections::BTreeMap<i64, i64>,
    /// The newest admitted row of each key: what `FlareDB` itself shows.
    live: std::collections::BTreeMap<i64, i64>,
    /// Every row admitted so far; it names the offset and the value of the next.
    admitted: i64,
}

impl Model {
    /// Admit a batch of one to six rows, keys repeating, into `partition`.
    fn admit(&mut self, rig: &Rig, sequence: &mut Sequence, partition: i32) {
        let rows = 1 + sequence.below(6);
        let ids: Vec<i64> = (0..rows)
            .map(|_| i64::try_from(sequence.below(24)).unwrap())
            .collect();
        let values: Vec<i64> = ids
            .iter()
            .map(|id| {
                self.admitted += 1;
                self.live.insert(*id, self.admitted);
                self.admitted
            })
            .collect();
        rig.append_to(partition, &ids, &values, self.admitted);
    }

    /// Seal `partition`, admitting into the other partition between the capture
    /// and the publication when `during` is set.
    async fn seal(&mut self, rig: &Rig, sequence: &mut Sequence, partition: i32, during: bool) {
        let segment = rig.segment_of(partition);
        let (frozen, _) = segment.freeze_capture().expect("freeze_capture");
        if frozen.is_empty() {
            return;
        }
        let captured: Vec<(i64, i64)> = frozen
            .iter()
            .flat_map(|batch| {
                let column = |index: usize| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("Int64")
                        .clone()
                };
                let (ids, values) = (column(0), column(1));
                (0..batch.num_rows())
                    .map(move |row| (ids.value(row), values.value(row)))
                    .collect::<Vec<_>>()
            })
            .collect();
        let (meta, _) = rig.commit_partition(partition).await;
        self.committed.extend(captured);
        if during {
            self.admit(rig, sequence, 1 - partition);
        }
        rig.publish_partition(partition, meta).await;
        let expected: Vec<(i64, i64)> = self.committed.iter().map(|(k, v)| (*k, *v)).collect();
        assert_eq!(
            rig.iceberg_rows().await,
            expected,
            "another engine sees the newest committed row of each key, once"
        );
    }

    /// `FlareDB`'s own answer.
    async fn check_live(&self, rig: &Rig) {
        let rows: Vec<(i64, i64)> = self.live.iter().map(|(k, v)| (*k, *v)).collect();
        assert_eq!(rig.rows().await, expected(&rows));
    }
}

/// Admissions on two partitions with repeated keys, seals, admissions while a
/// seal is committing, refused batches and restarts, in a fixed generated order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_seal_leaves_one_committed_row_per_key_in_a_generated_history() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let mut rig = Rig::create_partitioned(&dir, Kind::Upsert, &[0, 1]).await;
    let mut sequence = Sequence(0x0005_EEDF_1A27_0001);
    let mut model = Model::default();
    let (mut restarts, mut seals) = (0, 0);
    for step in 0..320 {
        let partition = i32::try_from(sequence.below(2)).unwrap();
        match sequence.below(20) {
            0..=10 => model.admit(&rig, &mut sequence, partition),
            11..=14 => {
                seals += 1;
                model.seal(&rig, &mut sequence, partition, false).await;
            }
            15..=17 => {
                seals += 1;
                model.seal(&rig, &mut sequence, partition, true).await;
            }
            18 => {
                // A batch the segment refuses changes nothing.
                let wrong = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
                    vec![Arc::new(Int64Array::from(vec![1]))],
                )
                .unwrap();
                rig.try_append_batch(&wrong, model.admitted)
                    .expect_err("a batch of another schema is refused");
            }
            _ if step % 3 == 0 => {
                // Unsaved rows are lost with the process; committed ones stay.
                drop(rig);
                restarts += 1;
                model.live = model.committed.clone();
                rig = Rig::open_partitioned(&dir, Kind::Upsert, &[0, 1]).await;
            }
            _ => {}
        }
        model.check_live(&rig).await;
    }
    assert!(
        seals > 60 && restarts > 1,
        "{seals} seals, {restarts} restarts"
    );
}

/// A key that was never committed is replaced while the seal that commits it is
/// running: the newer row, in another segment, had nothing to remember when it
/// was admitted. The publication gives it the committed row, and its own seal
/// must delete that row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_first_committed_by_the_seal_it_was_replaced_during_is_deleted_by_the_next() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = Rig::create_partitioned(&dir, Kind::Upsert, &[0, 1]).await;
    rig.append_to(0, &[1], &[10], 0);
    let (meta, _) = rig.commit_partition(0).await;
    rig.append_to(1, &[1], &[11], 1);
    rig.publish_partition(0, meta).await;
    assert_eq!(rig.iceberg_rows().await, [(1, 10)]);
    rig.seal_partition(1).await;
    assert_eq!(rig.iceberg_rows().await, [(1, 11)]);
}

/// A seal that replaces rows and is sealed again finds its commit: no second
/// snapshot, one data file, and it goes on to publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_seal_with_deletes_finds_its_commit() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = first_commit(&dir, Kind::Upsert).await;
    admit_second(&rig, Kind::Upsert);
    let segment = rig.segment();
    let (frozen, offset) = segment.freeze_capture().expect("freeze_capture");
    let rows = frozen.to_vec();
    let deletes = rig.replaced_rows(&segment, &rows);
    assert_eq!(deletes.len(), 1, "one earlier data file loses rows");
    assert_eq!(deletes[0].positions.len(), 5);

    let first = rig.commit_rows(0, rows.clone(), offset, &deletes).await;
    let snapshot = rig.snapshot().await;
    let again = rig.commit_rows(0, rows, offset, &deletes).await;
    assert_eq!(again.parquet_location, first.parquet_location);
    assert_eq!(rig.snapshot().await, snapshot, "no second commit");
    rig.publish(again).await;
    let expected: Vec<(i64, i64)> = (0..5)
        .map(|id| (id, id))
        .chain(second_batch(Kind::Upsert))
        .collect();
    assert_eq!(rig.iceberg_rows().await, expected);
    assert_eq!(rig.rows().await, after_both(Kind::Upsert));
}

/// FLA-273: a `.load` replaces a streamed row that no save has covered yet; a
/// restart reads the stream again from the last saved offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loaded_row_survives_a_restart_that_reads_the_stream_again() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let rig = Rig::create(&dir, Kind::Upsert).await;
    rig.append(&[1], &[1], 0);
    rig.load("load.csv", &[(1, 9)]).await.expect("load");
    assert_eq!(rig.rows().await, expected(&[(1, 9)]));

    // A clean stop seals what is left. The only unsaved row is replaced, so
    // there is nothing to commit and the offset is not recorded.
    let (frozen, offset) = rig.segment().freeze_capture().expect("capture");
    assert_eq!((frozen.len(), offset), (0, 0));
    drop(rig);

    let restarted = Rig::open(&dir, Kind::Upsert).await;
    assert_eq!(
        restarted.resume_offset().await,
        0,
        "the record is read again"
    );
    restarted.append(&[1], &[1], 0);
    assert_eq!(restarted.rows().await, expected(&[(1, 9)]));
}
