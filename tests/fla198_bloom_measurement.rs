// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-198: measure native Parquet bloom-on-read against `FlareDB`'s plan-time
//! bloom pruning, on object storage, and record the object-store requests each
//! path issues for the same point lookups.
//!
//! # What is measured
//!
//! The design decision (open question in
//! `docs/plans/2026-12-05-back-to-basics-design.md`) is whether `FlareDB`'s custom
//! plan-time bloom pruning can be replaced by `DataFusion`'s native
//! `bloom_filter_on_read`, now that footers can be cached (FLA-196). FLA-132
//! disabled the native path because it appeared to cost uncached object-store
//! reads; this suite puts numbers on that.
//!
//! # Why the two arms are measured with two instruments
//!
//! The arms do their bloom work in different layers, so no single probe can see
//! both from a test:
//!
//! - **Native arm** (`bloom_filter_on_read = true`): bloom bitsets are fetched
//!   during *execution*, by `DataFusion`'s parquet opener, through the object
//!   store resolved from the session `RuntimeEnv`. A counting `ObjectStore`
//!   registered on the session sees every one of those reads.
//! - **Today's arm** (custom plan-time pruning, native off): bloom bitsets are
//!   fetched during *planning*, in `ParquetSegment::ensure_bloom`, through
//!   `object_storage::build_object_store`, which is a private process-global
//!   store cache — deliberately not the `RuntimeEnv` store. A
//!   session-registered wrapper cannot see those reads at all.
//!
//! So the native arm is measured by the counting store (exact), and today's arm
//! by the shared `BloomFilterCache` miss counter plus the counting store for its
//! execution-phase reads. Each table row states which instrument produced it;
//! neither table claims the other instrument's numbers.
//!
//! # Why a synthetic `ParquetSource` rather than the `SegmentTable` provider
//!
//! The native arm must run with on-read bloom *on*, and `FlareDB`'s provider pins
//! it to `false` (`src/table_provider.rs`, the FLA-132 decision this ticket is
//! evaluating). `ParquetSource::with_bloom_filter_on_read` is public `DataFusion`
//! API, so the arm is built the same way `DataFusion`'s own parquet tests build
//! one: a `FileScanConfig` over the same fixture files, using `DataFusion`'s own
//! `CachedParquetFileReaderFactory` + `FileMetadataCache` (the FLA-196
//! configuration). That changes no production behaviour and needs no test-only
//! seam. Today's arm uses the real production path end to end.
//!
//! # The fixture
//!
//! 50 `memory://` segments, 10,000 rows each, 2,000-row groups, with an
//! embedded Parquet bloom filter on a high-cardinality `event_id`. Every segment
//! carries the same min/max sentinels (`event_aaaaaaaa` … `event_zzzzzzzz`), so
//! statistics can never prune a file and **only a bloom filter can**. Without
//! that property the measurement would silently be a statistics comparison.
//!
//! Run with `--nocapture` to see the recorded tables; the assertions pin the
//! findings the design doc quotes.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::*;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tempfile::TempDir;

use rust_olap::index_cache::BloomFilterCache;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::scan_bloom_policy::ScanBloomPolicy;
use rust_olap::table_provider::SegmentTable;

mod common;

const SEGMENTS: usize = 50;
const ROWS_PER_SEGMENT: usize = 10_000;
const ROWS_PER_GROUP: usize = 2_000;
/// Pinned so recorded figures are reproducible (see `measure_provider_arm`).
const TARGET_PARTITIONS: usize = 4;

/// Identical in every segment, so `event_id` min/max can never prune a file.
const MIN_SENTINEL: &str = "event_aaaaaaaa";
const MAX_SENTINEL: &str = "event_zzzzzzzz";

/// The point lookups the ticket asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Lookup {
    /// Present in exactly one segment.
    Present,
    /// Absent from every segment, but inside every segment's min/max range.
    Absent,
    /// An `IN` list of three, all absent.
    InList,
}

impl Lookup {
    const ALL: [Self; 3] = [Self::Present, Self::Absent, Self::InList];

    const fn label(self) -> &'static str {
        match self {
            Self::Present => "present",
            Self::Absent => "absent",
            Self::InList => "in-list",
        }
    }

    const fn expected_rows(self) -> usize {
        match self {
            Self::Present => 1,
            Self::Absent | Self::InList => 0,
        }
    }

    /// The `event_id` values, and the SQL predicate.
    fn predicate(self) -> (Vec<String>, String) {
        match self {
            Self::Present => {
                let value = present_value();
                (vec![value.clone()], format!("event_id = '{value}'"))
            }
            Self::Absent => {
                let value = "event_c_absent_everywhere".to_owned();
                (vec![value.clone()], format!("event_id = '{value}'"))
            }
            Self::InList => {
                let values = vec![
                    "event_c_absent_one".to_owned(),
                    "event_c_absent_two".to_owned(),
                    "event_c_absent_three".to_owned(),
                ];
                let list = values
                    .iter()
                    .map(|v| format!("'{v}'"))
                    .collect::<Vec<_>>()
                    .join(", ");
                (values, format!("event_id IN ({list})"))
            }
        }
    }
}

/// The `event_id` present in segment `SEGMENTS / 2` only.
fn present_value() -> String {
    format!("event_b{}{:08}", SEGMENTS / 2, 4321)
}

// ---------------------------------------------------------------------------
// Counting object store
// ---------------------------------------------------------------------------

/// Classification of one non-HEAD range read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadKind {
    /// Reaches EOF: a Parquet footer load.
    Footer,
    /// Overlaps an embedded bloom bitset: a bloom-filter fetch.
    Bloom,
    /// Anything else: data pages, page indexes, dictionary pages.
    Data,
}

/// One recorded non-HEAD read.
#[derive(Debug, Clone)]
struct Read {
    object: String,
    range: std::ops::Range<u64>,
    kind: ReadKind,
}

/// Wraps an object store and records every non-HEAD range read, classifying it
/// against the fixture's known footer-EOF and bloom byte ranges.
///
/// A footer load always ends at EOF (magic + metadata length), which data,
/// index and bloom reads never do; and bloom bitsets are located from the
/// footer's `bloom_filter_offset`/`bloom_filter_length`. Classification is
/// therefore exact for this fixture. An object with no recorded layout is
/// classified `Data` and tagged, never silently dropped.
#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    layout: std::sync::Mutex<std::collections::HashMap<String, ObjectLayout>>,
    reads: std::sync::Mutex<Vec<Read>>,
    heads: AtomicUsize,
}

/// Where the interesting bytes are in one object.
#[derive(Debug, Clone)]
struct ObjectLayout {
    size: u64,
    bloom: Vec<std::ops::Range<u64>>,
}

impl CountingStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            layout: std::sync::Mutex::new(std::collections::HashMap::new()),
            reads: std::sync::Mutex::new(Vec::new()),
            heads: AtomicUsize::new(0),
        }
    }

    fn record_layout(&self, object: &str, size: u64, bloom: Vec<std::ops::Range<u64>>) {
        self.layout
            .lock()
            .expect("layout lock")
            .insert(object.to_owned(), ObjectLayout { size, bloom });
    }

    fn reset(&self) {
        self.reads.lock().expect("reads lock").clear();
        self.heads.store(0, Ordering::SeqCst);
    }

    fn reads(&self) -> Vec<Read> {
        self.reads.lock().expect("reads lock").clone()
    }
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CountingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        opts: GetOptions,
    ) -> object_store::Result<GetResult> {
        if opts.head {
            self.heads.fetch_add(1, Ordering::SeqCst);
            return self.inner.get_opts(location, opts).await;
        }
        // `get_ranges` fans out to `get_opts` with a bounded range, so this is
        // the single choke point for every byte read.
        let Some(object_store::GetRange::Bounded(range)) = &opts.range else {
            return self.inner.get_opts(location, opts).await;
        };
        let object = location.as_ref().to_owned();
        let layout = self
            .layout
            .lock()
            .expect("layout lock")
            .get(&object)
            .cloned();
        let kind = match layout {
            Some(layout) => {
                if range.end == layout.size {
                    ReadKind::Footer
                } else if layout
                    .bloom
                    .iter()
                    .any(|b| range.start < b.end && b.start < range.end)
                {
                    ReadKind::Bloom
                } else {
                    ReadKind::Data
                }
            }
            // Not part of the fixture: count it as data rather than hide it.
            None => ReadKind::Data,
        };
        self.reads.lock().expect("reads lock").push(Read {
            object,
            range: range.clone(),
            kind,
        });
        self.inner.get_opts(location, opts).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

/// The object-store cost of one query, as the ticket asks for it.
#[derive(Debug, Default, Clone)]
struct Measurement {
    /// All non-HEAD range requests, of any kind.
    requests: usize,
    /// All bytes returned by those requests.
    bytes: u64,
    footer_requests: usize,
    bloom_requests: usize,
    bloom_bytes: u64,
    data_requests: usize,
    data_bytes: u64,
    /// Distinct segment objects that were opened at all.
    segments_opened: usize,
    /// Planning wall time.
    planning: std::time::Duration,
    /// Execution wall time.
    execution: std::time::Duration,
}

impl Measurement {
    fn from_reads(
        reads: &[Read],
        planning: std::time::Duration,
        execution: std::time::Duration,
    ) -> Self {
        let mut this = Self {
            planning,
            execution,
            ..Self::default()
        };
        let mut opened = std::collections::HashSet::new();
        for read in reads {
            let len = read.range.end - read.range.start;
            this.requests += 1;
            this.bytes += len;
            match read.kind {
                ReadKind::Footer => this.footer_requests += 1,
                ReadKind::Bloom => {
                    this.bloom_requests += 1;
                    this.bloom_bytes += len;
                }
                ReadKind::Data => {
                    this.data_requests += 1;
                    this.data_bytes += len;
                }
            }
            opened.insert(read.object.clone());
        }
        this.segments_opened = opened.len();
        this
    }
}

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

fn fixture_schema() -> Arc<datafusion::arrow::datatypes::Schema> {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
    ]))
}

/// The fixture's rows: min sentinel, per-segment unique ids, max sentinel.
fn fixture_ids(segment: usize) -> Vec<String> {
    let mut ids = Vec::with_capacity(ROWS_PER_SEGMENT);
    ids.push(MIN_SENTINEL.to_owned());
    for row in 0..ROWS_PER_SEGMENT - 2 {
        ids.push(format!("event_b{segment}{row:08}"));
    }
    ids.push(MAX_SENTINEL.to_owned());
    ids
}

/// Write one segment's Parquet with an embedded bloom filter on `event_id` and
/// return its bytes plus the bloom byte ranges recorded in its footer.
fn write_segment_parquet(dir: &Path, segment: usize) -> (Vec<u8>, Vec<std::ops::Range<u64>>) {
    use datafusion::arrow::array::StringArray;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::basic::Compression;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::parquet::file::reader::{FileReader as _, SerializedFileReader};

    let schema = fixture_schema();
    let ids = fixture_ids(segment);
    let payloads: Vec<String> = (0..ROWS_PER_SEGMENT)
        .map(|row| format!("payload_{segment}_{row}"))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(StringArray::from(payloads)),
        ],
    )
    .expect("build fixture batch");

    let column = datafusion::parquet::schema::types::ColumnPath::from("event_id");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_GROUP))
        .set_compression(Compression::SNAPPY)
        .set_column_bloom_filter_enabled(column.clone(), true)
        .set_column_bloom_filter_fpp(column.clone(), 0.01)
        .set_column_bloom_filter_max_ndv(column, 4096)
        .build();

    let path = dir.join(format!("segment_{segment}.parquet"));
    let file = std::fs::File::create(&path).expect("create fixture parquet");
    let mut writer =
        ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties)).expect("parquet writer");
    writer.write(&batch).expect("write fixture batch");
    writer.close().expect("close fixture parquet");

    let bytes = std::fs::read(&path).expect("read fixture parquet");
    let reader: SerializedFileReader<bytes::Bytes> =
        SerializedFileReader::new(bytes.clone().into()).expect("parse fixture footer");
    let bloom = reader
        .metadata()
        .row_groups()
        .iter()
        .flat_map(datafusion::parquet::file::metadata::RowGroupMetaData::columns)
        .filter_map(|column| {
            column.bloom_filter_offset().map(|offset| {
                let start = u64::try_from(offset).expect("bloom offset fits u64");
                let length = u64::try_from(column.bloom_filter_length().expect("bloom length"))
                    .expect("bloom length fits u64");
                start..start + length
            })
        })
        .collect::<Vec<_>>();
    assert!(
        !bloom.is_empty(),
        "fixture invariant: segment {segment} must carry embedded bloom filters \
         (without them this suite would measure statistics pruning, not bloom)"
    );
    (bytes, bloom)
}

/// Publish all fixture segments into `store` and return each object's size.
async fn publish_fixture(
    dir: &Path,
    store: &InMemory,
    counting: &CountingStore,
) -> Vec<(String, u64)> {
    use object_store::ObjectStoreExt as _;

    let mut files = Vec::with_capacity(SEGMENTS);
    for segment in 0..SEGMENTS {
        let (bytes, bloom) = write_segment_parquet(dir, segment);
        let object = format!("tables/events/seg{segment}/data.parquet");
        let size = bytes.len() as u64;
        store
            .put(&ObjPath::from(object.as_str()), bytes.clone().into())
            .await
            .expect("publish fixture object");
        counting.record_layout(&object, size, bloom);
        files.push((object, size));
    }
    files
}

/// A bucket name unique to `tag` within this test process.
///
/// `object_storage::build_object_store` caches one in-memory store per config
/// identity, and these tests run in parallel in one process, so each test needs
/// its own bucket or one test's fixture would be visible to another.
fn probe_bucket(tag: &str) -> String {
    format!("fla198-bloom-{}-{tag}", std::process::id())
}

// ---------------------------------------------------------------------------
// Native arm: DataFusion's caching reader with bloom-on-read
// ---------------------------------------------------------------------------

/// A `SegmentTable` over the very same fixture objects the native arm reads.
///
/// The objects are not rewritten: today's arm points each `ParquetSegment` at
/// the object key and size the fixture published, so both arms read byte-identical
/// files and the comparison is like-for-like. What differs is only each arm's
/// pruning and reader wiring — the production provider with custom plan-time
/// pruning here, `DataFusion`'s caching reader with bloom-on-read in the native arm.
///
/// Wired as production does when S3 is configured: `ParquetSegment`s carry the
/// object-store config and the shared bloom cache, and the session uses
/// `default_session_config()` (custom pruning on, native on-read bloom pinned off).
fn todays_arm_table(
    dir: &Path,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
    bloom_cache: &Arc<BloomFilterCache>,
    metadata_cache: &Arc<ParquetMetadataCache>,
    files: &[(String, u64)],
) -> Arc<SegmentTable> {
    use rust_olap::index_cache::{InvertedIndexCache, RangeIndexCache, StarTreeIndexCache};

    let schema = fixture_schema();
    let mut segments = Vec::with_capacity(SEGMENTS);

    for (object, size) in files {
        // `Segments/<id>/` is this segment's sidecar directory. The Parquet
        // itself stays only in the object store (split storage), exactly as
        // production stores a remote segment.
        let segment_dir = dir
            .join("segments")
            .join(object.trim_end_matches("/data.parquet").replace('/', "_"));
        std::fs::create_dir_all(&segment_dir).expect("create segment sidecar dir");

        let url = format!("s3://{}/{object}", config.bucket);
        let segment = ParquetSegment::with_index_cache_and_location(
            segment_dir,
            Arc::clone(&schema),
            None,
            None,
            None,
            ROWS_PER_SEGMENT,
            Arc::new(StarTreeIndexCache::new(0)),
            Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
            Some(Arc::clone(bloom_cache)),
            Some(Arc::new(RangeIndexCache::new(usize::MAX))),
            Some(url),
            *size,
        )
        .with_object_store_config(Arc::clone(config));
        segments.push(Arc::new(segment));
    }

    Arc::new(SegmentTable::new(
        schema,
        segments,
        Arc::clone(metadata_cache),
    ))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Build the shared fixture once per test: 50 segments in an in-memory bucket,
/// the same objects visible to both arms.
async fn fixture() -> Fixture {
    let dir = TempDir::new().expect("fixture dir");
    let inner = Arc::new(InMemory::new());
    let counting = Arc::new(CountingStore::new(
        Arc::clone(&inner) as Arc<dyn ObjectStore>
    ));
    let files = publish_fixture(dir.path(), inner.as_ref(), counting.as_ref()).await;
    assert_eq!(
        files.len(),
        SEGMENTS,
        "fixture must publish {SEGMENTS} segments"
    );
    Fixture {
        _dir: dir,
        inner,
        counting,
        files,
    }
}

/// The published fixture: one 50-segment bucket, the counting wrapper over it,
/// and each object's key, size and exact bytes.
struct Fixture {
    _dir: TempDir,
    inner: Arc<InMemory>,
    counting: Arc<CountingStore>,
    files: Vec<(String, u64)>,
}

/// Run one lookup through the **production provider** with the given bloom
/// policy, and return its cold and warm cost.
///
/// Both bloom sources are session-scoped now (FLA-198), so this is the real
/// `SegmentTable` path with the strategy chosen by session configuration rather
/// than by editing src/. One counting store is registered on the session, and
/// because plan-time and execution reads both travel the session's store they
/// are counted by the same instrument — that is the point of the (C) seam.
async fn measure_provider_arm(
    lookup: Lookup,
    fixture: &Fixture,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
    sidecar_root: &Path,
    policy: ScanBloomPolicy,
) -> (Measurement, Measurement) {
    let bloom_cache = Arc::new(BloomFilterCache::new(256 * 1024 * 1024));
    // Two entries per segment: `get_or_load_versioned` stores a footer-only
    // entry under one policy key and a page-index entry under another. Sized for
    // both so a warm query is genuinely warm instead of thrashing an undersized
    // LRU — an artifact that inflated this arm's I/O before it was fixed.
    let metadata_cache = Arc::new(ParquetMetadataCache::new(SEGMENTS * 2));
    let table = todays_arm_table(
        sidecar_root,
        config,
        &bloom_cache,
        &metadata_cache,
        &fixture.files,
    );

    // The policy is the only difference between the two provider arms. Target
    // partitions are pinned so a recorded figure is reproducible run to run:
    // with the machine default, concurrent per-segment reads batch differently
    // and the request count moves by a few percent between identical runs. This
    // is the same determinism control the shared test harness uses.
    let session = rust_olap::default_session_config()
        .with_target_partitions(TARGET_PARTITIONS)
        .with_extension(Arc::new(policy));
    assert_eq!(
        ScanBloomPolicy::from_session(&session),
        policy,
        "precondition: the session really carries the requested policy"
    );
    let ctx = SessionContext::new_with_config(session);

    // One instrument for both halves: plan-time resolves its store from this
    // same `RuntimeEnv` entry, so its footer and bloom reads land here too.
    let execution_counter = Arc::new(CountingStore::new(
        Arc::clone(&fixture.inner) as Arc<dyn ObjectStore>
    ));
    for (object, size) in &fixture.files {
        let layout = fixture
            .counting
            .layout
            .lock()
            .expect("layout lock")
            .get(object)
            .cloned()
            .expect("fixture layout");
        execution_counter.record_layout(object, *size, layout.bloom);
    }
    ctx.register_object_store(
        &url::Url::parse(&format!("s3://{}", config.bucket)).expect("bucket URL"),
        Arc::clone(&execution_counter) as Arc<dyn ObjectStore>,
    );
    ctx.register_table(
        "events",
        Arc::clone(&table) as Arc<dyn datafusion::catalog::TableProvider>,
    )
    .expect("register fixture table");

    let (_, predicate) = lookup.predicate();
    let sql = format!("SELECT payload FROM events WHERE {predicate}");
    let mut phases = Vec::with_capacity(2);
    for phase in ["cold", "warm"] {
        execution_counter.reset();
        let started = std::time::Instant::now();
        let plan = ctx
            .sql(&sql)
            .await
            .expect("plan fixture query")
            .create_physical_plan()
            .await
            .expect("create fixture plan");
        let planning = started.elapsed();
        let execution_started = std::time::Instant::now();
        let rows = collect_rows(&ctx, Arc::clone(&plan)).await;
        let execution = execution_started.elapsed();
        let measurement = Measurement::from_reads(&execution_counter.reads(), planning, execution);

        println!(
            "  {:<9} {phase:<4} {:<8}: rows={rows} requests={} bytes={} footer={} bloom={} \
             ({} B) data={} segments={} plan={:?} exec={:?}",
            policy_label(policy),
            lookup.label(),
            measurement.requests,
            measurement.bytes,
            measurement.footer_requests,
            measurement.bloom_requests,
            measurement.bloom_bytes,
            measurement.data_requests,
            measurement.segments_opened,
            measurement.planning,
            measurement.execution,
        );
        assert_eq!(
            rows,
            lookup.expected_rows(),
            "{} {} rows",
            policy_label(policy),
            lookup.label()
        );
        phases.push(measurement);
    }
    (phases[0].clone(), phases[1].clone())
}

/// Run a plan and count its rows.
async fn collect_rows(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> usize {
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("collect scan")
        .iter()
        .map(datafusion::arrow::record_batch::RecordBatch::num_rows)
        .sum()
}

/// Short label for a policy, for the recorded tables.
const fn policy_label(policy: ScanBloomPolicy) -> &'static str {
    match (policy.on_read, policy.plan_time_pruning) {
        (false, true) => "today",
        (true, false) => "native",
        _ => "custom",
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plan_time_pruning_versus_native_bloom_on_read() {
    let fixture = fixture().await;
    let bucket = probe_bucket("compare");
    let config = common::in_memory_s3_config(&bucket);
    let sidecar_root = TempDir::new().expect("sidecar dir");

    // The two strategies, differing in exactly these two session fields.
    let today = ScanBloomPolicy {
        on_read: false,
        plan_time_pruning: true,
    };
    let native = ScanBloomPolicy {
        on_read: true,
        plan_time_pruning: false,
    };

    let mut cold = std::collections::HashMap::new();
    let mut warm = std::collections::HashMap::new();
    for lookup in Lookup::ALL {
        println!("FLA-198 {}:", lookup.label());
        for policy in [today, native] {
            let (cold_m, warm_m) =
                measure_provider_arm(lookup, &fixture, &config, sidecar_root.path(), policy).await;
            cold.insert((lookup, policy_label(policy)), cold_m);
            warm.insert((lookup, policy_label(policy)), warm_m);
        }
    }

    println!("FLA-198 COLD cost per lookup:");
    print_cost_table(&cold);
    println!("FLA-198 WARM cost per lookup:");
    print_cost_table(&warm);

    let get = |phase: &std::collections::HashMap<(Lookup, &'static str), Measurement>,
               lookup: Lookup,
               arm: &'static str| {
        phase
            .get(&(lookup, arm))
            .unwrap_or_else(|| panic!("missing {arm} measurement for {}", lookup.label()))
            .clone()
    };

    // FINDING 1: plan-time pruning removes whole segments before any execution
    // read, which on-read bloom cannot do — it must open every file first.
    let today_absent = get(&warm, Lookup::Absent, "today");
    assert_eq!(
        today_absent.segments_opened, 0,
        "FLA-198: plan-time bloom must prune every segment for an absent equality; \
         opened {} of {SEGMENTS}",
        today_absent.segments_opened
    );

    // FINDING 2: plan-time pruning cannot see an IN list, so the same values as
    // an IN cost it every segment...
    let today_in = get(&warm, Lookup::InList, "today");
    assert!(
        today_in.segments_opened > 0,
        "FLA-198: plan-time pruning cannot see an IN list, so it must open segments for \
         values absent from every bloom filter; opened {}",
        today_in.segments_opened
    );
    assert!(
        today_in.bytes > today_absent.bytes,
        "the unpruned IN list must cost more bytes than the pruned equality: {} vs {}",
        today_in.bytes,
        today_absent.bytes
    );

    // ...while on-read bloom DOES prune it, from the same in-file filters.
    let native_in = get(&warm, Lookup::InList, "native");
    assert!(
        native_in.bytes < today_in.bytes,
        "FLA-198: on-read bloom must prune the IN list that plan-time pruning cannot, and so \
         read fewer bytes: today {} vs native {}",
        today_in.bytes,
        native_in.bytes
    );

    // FINDING 3: on-read bloom re-reads every bitset on every warm query. The
    // footer cache works (zero footer reads warm), so this is purely the bitsets.
    let native_present = get(&warm, Lookup::Present, "native");
    assert_eq!(
        native_present.footer_requests, 0,
        "the warm on-read query must not re-read footers: the FLA-196 cache works"
    );
    assert!(
        native_present.bloom_requests >= SEGMENTS,
        "FLA-198: a WARM on-read query must still fetch one bloom filter per segment, because \
         bitsets are not part of the cached footer; got {} (expected >= {SEGMENTS})",
        native_present.bloom_requests
    );
    assert!(
        native_present.bloom_bytes > 0,
        "the re-read bloom bitsets must account for real bytes"
    );

    // Both arms must do storage work for anything they cannot prune, so a zero
    // cannot come from a silently empty fixture.
    for lookup in Lookup::ALL {
        for arm in ["today", "native"] {
            let m = get(&warm, lookup, arm);
            if !(lookup == Lookup::Absent && arm == "today") {
                assert!(
                    m.requests > 0,
                    "{} {}: a lookup that is not fully pruned must issue at least one read",
                    arm,
                    lookup.label()
                );
            }
        }
    }
}

/// Print one cost table: per lookup and arm, the ticket's columns.
fn print_cost_table(costs: &std::collections::HashMap<(Lookup, &'static str), Measurement>) {
    println!(
        "  lookup   | arm    | req  | bytes      | footer | bloom (bytes)      | data       | seg | plan      | exec"
    );
    for lookup in Lookup::ALL {
        for arm in ["today", "native"] {
            let Some(m) = costs.get(&(lookup, arm)) else {
                continue;
            };
            println!(
                "  {:<8} | {:<6} | {:>4} | {:>10} | {:>6} | {:>4} ({:>9}) | {:>4} ({:>9}) | {:>3} | \
                 {:>9?} | {:?}",
                lookup.label(),
                arm,
                m.requests,
                m.bytes,
                m.footer_requests,
                m.bloom_requests,
                m.bloom_bytes,
                m.data_requests,
                m.data_bytes,
                m.segments_opened,
                m.planning,
                m.execution,
            );
        }
    }
}
