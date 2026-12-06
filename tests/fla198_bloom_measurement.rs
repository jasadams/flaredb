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
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::CachedParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::*;
use datafusion::scalar::ScalarValue;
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
use rust_olap::table_provider::SegmentTable;

mod common;

const SEGMENTS: usize = 50;
const ROWS_PER_SEGMENT: usize = 10_000;
const ROWS_PER_GROUP: usize = 2_000;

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
    /// Footer loads served by the provider's plan-time metadata cache.
    plan_footer_loads: u64,
    /// Bloom-filter loads served through the shared `BloomFilterCache`.
    bloom_cache_loads: u64,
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
) -> (Vec<(String, u64)>, Vec<(String, Vec<u8>)>) {
    use object_store::ObjectStoreExt as _;

    let mut files = Vec::with_capacity(SEGMENTS);
    let mut payloads = Vec::with_capacity(SEGMENTS);
    for segment in 0..SEGMENTS {
        let (bytes, bloom) = write_segment_parquet(dir, segment);
        let object = format!("tables/events/seg{segment}/data.parquet");
        let size = bytes.len() as u64;
        store
            .put(&ObjPath::from(object.as_str()), bytes.clone().into())
            .await
            .expect("publish fixture object");
        counting.record_layout(&object, size, bloom);
        files.push((object.clone(), size));
        payloads.push((object, bytes));
    }
    (files, payloads)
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

/// The physical predicate for one lookup, built the way `DataFusion`'s own planner
/// would: `col = lit` for equality and an `InListExpr` for `IN`.
fn native_predicate(lookup: Lookup) -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
    use datafusion::physical_expr::expressions::InListExpr;

    let column = Arc::new(Column::new("event_id", 0));
    let (values, _) = lookup.predicate();
    let literals = values
        .into_iter()
        .map(|value| {
            Arc::new(Literal::new(ScalarValue::Utf8(Some(value))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>
        })
        .collect::<Vec<_>>();

    if lookup == Lookup::InList {
        let schema = fixture_schema();
        return Arc::new(
            InListExpr::try_new(
                column as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                literals,
                false,
                schema.as_ref(),
            )
            .expect("build IN list predicate"),
        );
    }
    let value = literals.into_iter().next().expect("one equality literal");
    Arc::new(BinaryExpr::new(column, Operator::Eq, value))
}

fn build_native_plan(
    store: Arc<CountingStore>,
    metadata_cache: Arc<FileMetadataCache>,
    bucket: &str,
    files: &[(String, u64)],
    lookup: Lookup,
    bloom_on_read: bool,
) -> Arc<dyn ExecutionPlan> {
    let expression = native_predicate(lookup);

    let source = ParquetSource::new(fixture_schema())
        .with_bloom_filter_on_read(bloom_on_read)
        .with_pushdown_filters(true)
        .with_predicate(expression)
        .with_parquet_file_reader_factory(Arc::new(CachedParquetFileReaderFactory::new(
            store as Arc<dyn ObjectStore>,
            metadata_cache,
        )));
    let source: Arc<dyn FileSource> = Arc::new(source);

    let url = ObjectStoreUrl::parse(format!("s3://{bucket}")).expect("bucket URL");
    let mut builder = FileScanConfigBuilder::new(url, source);
    for (object, size) in files {
        builder = builder.with_file(PartitionedFile::new(object.clone(), *size));
    }
    DataSourceExec::from_data_source(builder.build())
}

/// A native-arm session: fresh `RuntimeEnv`, `DataFusion`'s metadata cache, the
/// counting store registered under the probe bucket.
fn native_session(store: &Arc<CountingStore>, bucket: &str) -> SessionContext {
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    let runtime = RuntimeEnvBuilder::new().build_arc().expect("runtime env");
    let state = SessionStateBuilder::new()
        .with_config(rust_olap::default_session_config())
        .with_runtime_env(runtime)
        .with_default_features()
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.runtime_env().register_object_store(
        &url::Url::parse(&format!("s3://{bucket}")).expect("bucket URL"),
        Arc::clone(store) as Arc<dyn ObjectStore>,
    );
    ctx
}

async fn collect_rows(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> usize {
    collect(plan, ctx.task_ctx())
        .await
        .expect("collect scan")
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

// ---------------------------------------------------------------------------
// Today's arm: the production provider, custom plan-time pruning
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
    let (files, payloads) = publish_fixture(dir.path(), inner.as_ref(), counting.as_ref()).await;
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
        payloads,
    }
}

/// The published fixture: one 50-segment bucket, the counting wrapper over it,
/// and each object's key, size and exact bytes.
struct Fixture {
    _dir: TempDir,
    inner: Arc<InMemory>,
    counting: Arc<CountingStore>,
    files: Vec<(String, u64)>,
    /// The exact published bytes, so every arm can publish identical objects.
    payloads: Vec<(String, Vec<u8>)>,
}

/// FLA-198 NATIVE ARM: once the footer cache is warm, does on-read bloom still
/// issue object-store requests? Yes — and this test pins the number.
///
/// The finding: a Parquet bloom bitset lives outside `ParquetMetaData`
/// (addressed by `bloom_filter_offset`/`bloom_filter_length`), so
/// `FileMetadataCache` cannot serve it. Every warm query re-fetches each
/// (row-group, column) bitset, so the native path's bloom cost never amortises —
/// but it still wins on total bytes, because skipping row groups saves far more
/// than the bitsets cost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_bloom_on_read_rereads_bitsets_on_every_warm_query() {
    let Fixture {
        counting, files, ..
    } = fixture().await;
    let bucket = probe_bucket("native");
    let ctx = native_session(&counting, &bucket);

    let mut warm = std::collections::HashMap::new();
    for bloom_on_read in [false, true] {
        let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
        for query in 1..=3u8 {
            counting.reset();
            let started = std::time::Instant::now();
            let plan = build_native_plan(
                Arc::clone(&counting),
                Arc::clone(&metadata_cache),
                &bucket,
                &files,
                Lookup::Present,
                bloom_on_read,
            );
            let planning = started.elapsed();
            let execution_started = std::time::Instant::now();
            let rows = collect_rows(&ctx, plan).await;
            let execution = execution_started.elapsed();
            let measurement = Measurement::from_reads(&counting.reads(), planning, execution);

            println!(
                "native bloom={bloom_on_read} q{query}: rows={rows} requests={} bytes={} \
                 footer={} bloom={} ({} bytes) data={} segments={} plan={:?} exec={:?}",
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
                Lookup::Present.expected_rows(),
                "the present value must match exactly one row"
            );
            if query == 3 {
                warm.insert(bloom_on_read, measurement);
            }
        }
    }

    let off = warm.get(&false).expect("bloom-off warm measurement");
    let on = warm.get(&true).expect("bloom-on warm measurement");

    // The footer cache works in both arms: a warm query re-reads no footer.
    assert_eq!(
        off.footer_requests, 0,
        "warm query with bloom off must not re-read footers"
    );
    assert_eq!(
        on.footer_requests, 0,
        "warm query with bloom on must not re-read footers"
    );

    // The finding: bloom bitsets are NOT cached with the footer.
    assert_eq!(
        off.bloom_requests, 0,
        "bloom off must not fetch bloom bitsets at all"
    );
    assert!(
        on.bloom_requests >= SEGMENTS,
        "FLA-198: a WARM query with on-read bloom must still fetch one bloom filter per \
         segment, because bitsets are not part of the cached footer; got {} \
         (expected >= {SEGMENTS})",
        on.bloom_requests
    );
    assert!(
        on.bloom_bytes > 0,
        "the re-read bloom bitsets must account for real bytes"
    );

    // ...and yet the native path is cheaper overall on this fixture, which is
    // the number the keep-or-replace decision turns on.
    assert!(
        on.bytes < off.bytes,
        "FLA-198: on this 50-segment sentinel fixture the native path must read FEWER total \
         bytes than the bloom-off path even after paying for the bitsets: bloom off {} bytes, \
         bloom on {} bytes ({} of them bloom)",
        off.bytes,
        on.bytes,
        on.bloom_bytes
    );

    println!(
        "SUMMARY native warm: bloom off {} requests/{} bytes -> bloom on {} requests/{} bytes \
         ({} bloom bytes, {} data bytes)",
        off.requests, off.bytes, on.requests, on.bytes, on.bloom_bytes, on.data_bytes
    );
}

/// Run one lookup through today's production path (custom plan-time bloom
/// pruning on, native on-read bloom pinned off) with fresh caches, and return
/// its warm-phase cost.
///
/// Plan-time footer loads are counted through the provider's own cache, because
/// they happen in `scan()` through `object_storage::build_object_store` — a
/// private process-global store that no `RuntimeEnv` wrapper can observe.
/// Execution reads are counted byte-exactly by [`CountingStore`].
async fn measure_todays_arm(
    lookup: Lookup,
    fixture: &Fixture,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
    sidecar_root: &Path,
) -> Measurement {
    let bloom_cache = Arc::new(BloomFilterCache::new(256 * 1024 * 1024));
    // Two entries per segment: `get_or_load_versioned` stores a footer-only
    // entry under one policy key and a page-index entry under another. Sized for
    // both so a warm query is genuinely warm instead of thrashing an undersized
    // LRU — an artifact that inflated today's-arm I/O before it was fixed.
    let metadata_cache = Arc::new(ParquetMetadataCache::new(SEGMENTS * 2));
    let table = todays_arm_table(
        sidecar_root,
        config,
        &bloom_cache,
        &metadata_cache,
        &fixture.files,
    );

    let ctx = SessionContext::new_with_config(rust_olap::default_session_config());
    let inner_exec: Arc<dyn object_store::ObjectStore> =
        Arc::clone(&fixture.inner) as Arc<dyn ObjectStore>;
    let execution_counter = Arc::new(CountingStore::new(inner_exec));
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
    let mut warm = Measurement::default();
    for phase in ["cold", "warm"] {
        execution_counter.reset();
        let bloom_before = bloom_cache.miss_count();
        let footers_before = metadata_cache.miss_count();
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
        let mut measurement =
            Measurement::from_reads(&execution_counter.reads(), planning, execution);
        measurement.plan_footer_loads = metadata_cache.miss_count() - footers_before;
        measurement.bloom_cache_loads = bloom_cache.miss_count() - bloom_before;

        println!(
            "  today  {phase} {:<8}: rows={rows} requests={} bytes={} footer={} bloom={} \
             data={} segments={} plan_footer_loads={} plan={:?} exec={:?}",
            lookup.label(),
            measurement.requests,
            measurement.bytes,
            measurement.footer_requests,
            measurement.bloom_requests,
            measurement.data_requests,
            measurement.segments_opened,
            measurement.plan_footer_loads,
            measurement.planning,
            measurement.execution,
        );
        assert_eq!(
            rows,
            lookup.expected_rows(),
            "today {} rows",
            lookup.label()
        );
        if phase == "warm" {
            warm = measurement;
        }
    }
    warm
}

/// Run one lookup through the native path (on-read bloom on, FLA-196 metadata
/// cache) with a fresh session, and return its warm-phase cost.
///
/// Every read goes through the session's `RuntimeEnv` store, so the counting
/// wrapper sees both requests and bytes exactly.
async fn measure_native_arm(lookup: Lookup, fixture: &Fixture, bucket: &str) -> Measurement {
    let ctx = native_session(&fixture.counting, bucket);
    let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    let mut warm = Measurement::default();
    for phase in ["cold", "warm"] {
        fixture.counting.reset();
        let started = std::time::Instant::now();
        let plan = build_native_plan(
            Arc::clone(&fixture.counting),
            Arc::clone(&metadata_cache),
            bucket,
            &fixture.files,
            lookup,
            true,
        );
        let planning = started.elapsed();
        let execution_started = std::time::Instant::now();
        let rows = collect_rows(&ctx, plan).await;
        let execution = execution_started.elapsed();
        let measurement = Measurement::from_reads(&fixture.counting.reads(), planning, execution);

        println!(
            "  native {phase} {:<8}: rows={rows} requests={} bytes={} footer={} bloom={} \
             ({} B) data={} segments={} plan={:?} exec={:?}",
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
            "native {} rows",
            lookup.label()
        );
        if phase == "warm" {
            warm = measurement;
        }
    }
    warm
}

/// Publish the fixture into the config's object store as well as the counting
/// one. Today's arm resolves plan-time storage through
/// `object_storage::build_object_store` (a separate private process-global
/// store), while execution uses the session's `RuntimeEnv` store; both must see
/// byte-identical objects for the comparison to be like-for-like.
async fn publish_to_plan_time_store(
    fixture: &Fixture,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
) {
    use object_store::ObjectStoreExt as _;
    let plan_store =
        rust_olap::object_storage::build_object_store(config).expect("build the plan-time store");
    for (object, payload) in &fixture.payloads {
        plan_store
            .put(&ObjPath::from(object.as_str()), payload.clone().into())
            .await
            .expect("publish fixture to the plan-time store");
    }
}

/// FLA-198 DECISION COMPARISON: the three lookups the ticket names, through both
/// paths, cold and warm, with each path's object-store cost recorded by the
/// instrument that can actually see it.
///
/// This pins the three facts the design-doc row quotes:
///
/// 1. Today's arm prunes an absent equality to zero segments, so it costs zero
///    execution requests — something the native path cannot match, because it
///    has no whole-file pruning step.
/// 2. Today's arm cannot prune an `IN` list at all: `collect_equality_predicates`
///    (`src/table_provider.rs`) matches only `Expr::BinaryExpr(Eq)`. The same
///    three values as an `IN` open every segment, while `DataFusion`'s opener
///    prunes them from the same in-file bloom filters. Both return the right
///    rows, so correctness hides the cost difference.
/// 3. Native bloom-on-read still reads fewer bytes on `IN`, which is the only
///    shape where it beats plan-time pruning here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn todays_plan_time_pruning_versus_native_bloom_on_read() {
    let fixture = fixture().await;
    let bucket = probe_bucket("compare");
    let config = common::in_memory_s3_config(&bucket);
    publish_to_plan_time_store(&fixture, &config).await;

    let sidecar_root = TempDir::new().expect("sidecar dir");
    let mut todays = std::collections::HashMap::new();
    let mut native = std::collections::HashMap::new();
    for lookup in Lookup::ALL {
        println!("FLA-198 {}:", lookup.label());
        todays.insert(
            lookup,
            measure_todays_arm(lookup, &fixture, &config, sidecar_root.path()).await,
        );
        native.insert(lookup, measure_native_arm(lookup, &fixture, &bucket).await);
    }

    // The honest totals. Today's arm splits its cost across two stores: its
    // execution reads are byte-exact from the counting wrapper, while its
    // plan-time footer loads are exact in *count* (from the provider's cache)
    // but cannot report bytes, because they bypass the session store entirely.
    // The native arm's reads all go through one wrapper, so both columns are
    // exact for it.
    println!("FLA-198 WARM cost per lookup:");
    println!(
        "  lookup   | today: exec req/B/seg | today: plan-time footer loads | native: req/B/seg"
    );
    for lookup in Lookup::ALL {
        let ours = todays.get(&lookup).expect("today's measurement");
        let theirs = native.get(&lookup).expect("native measurement");
        println!(
            "  {:<8} | {:>4} req / {:>8} B / {:<2} | {:>29} | {:>4} req / {:>8} B / {}",
            lookup.label(),
            ours.requests,
            ours.bytes,
            ours.segments_opened,
            ours.plan_footer_loads,
            theirs.requests,
            theirs.bytes,
            theirs.segments_opened,
        );
    }
    println!(
        "  (today's plan-time footer loads bypass the session store, so its true request \
         count is higher than its exec column by at least that number)"
    );

    // FINDING 1: today's arm prunes an absent equality to nothing at plan time,
    // and therefore issues no execution requests at all.
    let ours_absent = todays.get(&Lookup::Absent).expect("today's absent");
    assert_eq!(
        ours_absent.segments_opened, 0,
        "today's arm must prune an absent equality to zero segments at plan time"
    );
    assert_eq!(
        ours_absent.requests, 0,
        "a fully pruned plan must issue no execution reads"
    );

    // FINDING 2: today's arm cannot prune an IN list, so it reads far more than
    // for the same values expressed as equalities.
    let ours_in = todays.get(&Lookup::InList).expect("today's IN");
    assert!(
        ours_in.segments_opened > 0,
        "FLA-198: today's arm cannot prune an IN list, so it must open segments for values \
         absent from every bloom filter (an absent equality opened {})",
        ours_absent.segments_opened
    );
    assert!(
        ours_in.bytes > ours_absent.bytes,
        "the unpruned IN list must cost more bytes than the pruned equality: {} vs {}",
        ours_in.bytes,
        ours_absent.bytes
    );

    // FINDING 2b: the native arm DOES prune the same IN list, and reads less.
    let theirs_in = native.get(&Lookup::InList).expect("native IN");
    assert!(
        theirs_in.bytes < ours_in.bytes,
        "FLA-198: native bloom-on-read must prune the IN list that plan-time pruning cannot, \
         and so read fewer bytes: today {} vs native {}",
        ours_in.bytes,
        theirs_in.bytes
    );

    // FINDING 3: the native path still re-reads every bitset on a warm query.
    let theirs_present = native.get(&Lookup::Present).expect("native present");
    assert!(
        theirs_present.bloom_requests >= SEGMENTS,
        "FLA-198: a WARM native query must still fetch one bloom filter per segment; got {} \
         (expected >= {SEGMENTS})",
        theirs_present.bloom_requests
    );
    assert_eq!(
        theirs_present.footer_requests, 0,
        "the warm native query must not re-read footers: the FLA-196 cache works"
    );
    assert!(
        theirs_present.bloom_bytes > 0,
        "the re-read bloom bitsets must account for real bytes"
    );
}
