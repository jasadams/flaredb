//! FLA-196 prototype: route the native `SegmentTable` Parquet scan through
//! DataFusion 55.1's `FileMetadataCache` (the `RuntimeEnv` cache manager) and
//! count footer requests with a counting `ObjectStore` wrapper.
//!
//! The counts are the evidence for the ticket's question: does the built-in
//! cache avoid re-reading a footer on a repeated query, and does it notice an
//! object rewritten at the same key with a larger footer?
//!
//! A "footer read" is a bounded range request that ends at EOF. A Parquet
//! footer load always includes the trailing 8 bytes (metadata length and
//! magic), while column-chunk reads never reach EOF, so the classification is
//! exact for these fixtures.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tempfile::TempDir;

use rust_olap::default_session_config;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::segment::write_segment;
use rust_olap::table_provider::SegmentTable;

// ─── Counting store ───────────────────────────────────────────────────────

/// Wraps an `InMemory` store and records what a Parquet metadata load actually
/// issues: HEAD calls, EOF-terminated (footer) range reads and their bytes.
#[derive(Debug)]
struct CountingStore {
    inner: InMemory,
    file_size: AtomicU64,
    /// Every bounded range read observed since the last `reset`, in order.
    /// A Parquet page index sits between the data pages and the footer, so the
    /// ranges a warm query still issues show exactly which bytes it refetches.
    reads: std::sync::Mutex<Vec<std::ops::Range<u64>>>,
    head_calls: AtomicUsize,
    footer_reads: AtomicUsize,
    footer_bytes: AtomicU64,
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CountingStore")
    }
}

impl CountingStore {
    fn new(file_size: u64) -> Self {
        Self {
            inner: InMemory::new(),
            file_size: AtomicU64::new(file_size),
            reads: std::sync::Mutex::new(Vec::new()),
            head_calls: AtomicUsize::new(0),
            footer_reads: AtomicUsize::new(0),
            footer_bytes: AtomicU64::new(0),
        }
    }

    fn reset(&self) {
        self.head_calls.store(0, Ordering::SeqCst);
        self.footer_reads.store(0, Ordering::SeqCst);
        self.footer_bytes.store(0, Ordering::SeqCst);
        self.reads.lock().expect("reads lock").clear();
    }

    fn footer_reads(&self) -> usize {
        self.footer_reads.load(Ordering::SeqCst)
    }

    fn head_calls(&self) -> usize {
        self.head_calls.load(Ordering::SeqCst)
    }

    fn set_file_size(&self, size: u64) {
        self.file_size.store(size, Ordering::SeqCst);
    }

    fn file_size(&self) -> u64 {
        self.file_size.load(Ordering::SeqCst)
    }

    /// Bounded range reads since the last `reset`.
    fn reads(&self) -> Vec<std::ops::Range<u64>> {
        self.reads.lock().expect("reads lock").clone()
    }

    /// Non-footer bytes fetched since the last `reset`.
    fn non_footer_bytes(&self) -> u64 {
        let file_size = self.file_size.load(Ordering::SeqCst);
        self.reads()
            .iter()
            .filter(|range| range.end != file_size)
            .map(|range| range.end - range.start)
            .sum()
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let result = self.inner.put_opts(location, payload, opts).await;
        if result.is_ok()
            && let Ok(meta) = self.inner.head(location).await
        {
            // Track EOF so a rewritten object's new footer is still classified.
            self.set_file_size(meta.size);
        }
        result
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
            self.head_calls.fetch_add(1, Ordering::SeqCst);
            return self.inner.get_opts(location, opts).await;
        }
        let file_size = self.file_size.load(Ordering::SeqCst);
        if let Some(GetRange::Bounded(range)) = &opts.range {
            self.reads.lock().expect("reads lock").push(range.clone());
            if range.end == file_size {
                self.footer_reads.fetch_add(1, Ordering::SeqCst);
                self.footer_bytes
                    .fetch_add(range.end - range.start, Ordering::SeqCst);
            }
        }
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

// ─── Fixtures ─────────────────────────────────────────────────────────────

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("population", DataType::Int64, false),
    ]))
}

/// Write Parquet for `csv_body` into `dir` and return its bytes.
async fn parquet_bytes(dir: &std::path::Path, name: &str, csv_body: &str) -> Vec<u8> {
    let csv_dir = dir.join("csvs");
    std::fs::create_dir_all(&csv_dir).expect("csv dir");
    let csv = csv_dir.join(format!("{name}.csv"));
    std::fs::write(&csv, csv_body).expect("write csv");
    let data_dir = dir.join(format!("{name}_data"));
    let (_schema, meta) = write_segment(
        &csv, "cities", &data_dir, None, None, None, None, None, None,
    )
    .await
    .expect("write_segment");
    std::fs::read(
        data_dir
            .join("tables")
            .join("cities")
            .join(&meta.id)
            .join("data.parquet"),
    )
    .expect("read parquet bytes")
}

/// Publish Parquet bytes at `object_key` in a counting store and build an
/// S3-backed segment that points at them.
async fn publish(
    dir: &std::path::Path,
    bucket: &str,
    object_key: &str,
    csv_body: &str,
) -> (Arc<CountingStore>, Arc<ParquetSegment>) {
    let bytes = parquet_bytes(dir, "segment", csv_body).await;
    let file_size = bytes.len() as u64;
    let store = Arc::new(CountingStore::new(file_size));
    store
        .inner
        .put(&ObjPath::from(object_key), bytes.into())
        .await
        .expect("put segment bytes");
    store.set_file_size(file_size);

    // A segment needs a real directory for its local index bookkeeping; the
    // Parquet itself is read from object storage.
    let segment_dir = dir.join("segment_dir");
    std::fs::create_dir_all(&segment_dir).expect("segment dir");
    let row_count = 0;
    let segment = Arc::new(ParquetSegment::with_index_cache_and_location(
        segment_dir,
        schema(),
        None,
        None,
        None,
        row_count,
        Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(usize::MAX)),
        None,
        None,
        None,
        Some(format!("s3://{bucket}/{object_key}")),
        file_size,
    ));
    (store, segment)
}

/// A session whose `RuntimeEnv` cache manager owns a fresh
/// `DefaultFileMetadataCache`, with `store` registered under `bucket`.
fn session(bucket: &str, store: Arc<CountingStore>) -> SessionContext {
    let state = SessionStateBuilder::new()
        .with_config(default_session_config())
        .with_default_features()
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.runtime_env().register_object_store(
        &url::Url::parse(&format!("s3://{bucket}/")).expect("bucket url"),
        store as Arc<dyn object_store::ObjectStore>,
    );
    ctx
}

fn provider(segment: Arc<ParquetSegment>) -> SegmentTable {
    // The prototype keeps the hand-written cache handle only because the
    // provider still requires one; no footer is loaded through it.
    SegmentTable::new(
        schema(),
        vec![segment],
        Arc::new(ParquetMetadataCache::new(0)),
    )
}

async fn rows(ctx: &SessionContext, sql: &str) -> usize {
    ctx.sql(sql)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("collect")
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

const SQL: &str = "SELECT city, country, population FROM cities ORDER BY population";

// ─── Tests ────────────────────────────────────────────────────────────────

/// A repeated identical query must not re-read the footer: the first query
/// loads it (once, from whichever pass comes first) and every later query is
/// served from DataFusion's `FileMetadataCache`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn datafusion_metadata_cache_serves_repeated_query_without_footer_reread() {
    let tmp = TempDir::new().expect("tempdir");
    let (store, segment) = publish(
        tmp.path(),
        "fla196-cache",
        "tables/cities/seg-a/data.parquet",
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\n",
    )
    .await;
    let ctx = session("fla196-cache", Arc::clone(&store));
    ctx.register_table("cities", Arc::new(provider(segment)))
        .expect("register table");

    store.reset();
    assert_eq!(rows(&ctx, SQL).await, 2, "first query returns both rows");
    let first_footer_reads = store.footer_reads();
    assert!(
        first_footer_reads >= 1,
        "the cold query must read the footer at least once, got {first_footer_reads}"
    );
    let first_heads = store.head_calls();
    assert!(
        first_heads >= 1,
        "the prototype HEADs the object to build live PartitionedFile identity"
    );

    for query in 2..=3 {
        store.reset();
        assert_eq!(rows(&ctx, SQL).await, 2, "query {query} returns both rows");
        assert_eq!(
            store.footer_reads(),
            0,
            "query {query} must be served from the FileMetadataCache, but it \
             issued {} footer range read(s)",
            store.footer_reads()
        );
    }
}

/// FLA-120 shape: an object is rewritten at the same key with a different size
/// and a different footer. DataFusion validates a cache entry on size and
/// last-modified, so it must notice and reload instead of serving the stale
/// footer. The prototype supplies that identity with a plan-time HEAD, which is
/// what makes validation possible when the catalog size has drifted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn datafusion_metadata_cache_reloads_after_same_key_footer_size_change() {
    let tmp = TempDir::new().expect("tempdir");
    let bucket = "fla196-drift";
    let object_key = "tables/cities/seg-drift/data.parquet";
    let (store, segment) = publish(
        tmp.path(),
        bucket,
        object_key,
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\n",
    )
    .await;
    let ctx = session(bucket, Arc::clone(&store));
    ctx.register_table("cities", Arc::new(provider(segment)))
        .expect("register table");

    store.reset();
    assert_eq!(rows(&ctx, SQL).await, 2, "cold query returns both rows");
    assert!(store.footer_reads() >= 1, "cold query reads the footer");

    store.reset();
    assert_eq!(rows(&ctx, SQL).await, 2, "warm query returns both rows");
    assert_eq!(
        store.footer_reads(),
        0,
        "warm query reuses the cached footer"
    );

    // Rewrite the object at the same key with three rows: the footer grows, so
    // both the size and the last-modified identity change.
    let replacement = parquet_bytes(
        &tmp.path().join("replacement"),
        "replacement",
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\nKyoto,JP,1464000\n",
    )
    .await;
    assert!(
        replacement.len() > 0,
        "the replacement payload must be non-empty"
    );
    store
        .inner
        .put(&ObjPath::from(object_key), replacement.clone().into())
        .await
        .expect("rewrite object at the same key");
    store.set_file_size(replacement.len() as u64);

    store.reset();
    let after_drift = rows(&ctx, SQL).await;
    assert_eq!(
        after_drift, 3,
        "the query must see the replacement object's three rows, not the stale two"
    );
    assert!(
        store.footer_reads() >= 1,
        "the stale cache entry must be rejected and the new footer read"
    );
}

/// MAJOR 3: cross-bucket is a correctness risk, not just thrash.
///
/// `FileMetadataCache`'s key is the bucket-relative `Path` and nothing else
/// (`cache_manager.rs:90`), and validation is size + last_modified
/// (`:284-287`). Two buckets can hold different objects at the same relative
/// path with the same size, written in the same second (S3 timestamps are
/// second-granular). This drives exactly that through the public cache API and
/// shows bucket B being served bucket A's entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_path_same_identity_crosses_buckets_with_a_wrong_footer() {
    use datafusion::datasource::physical_plan::parquet::CachedParquetMetaData;
    use datafusion::execution::cache::Cache as _;
    use datafusion::execution::cache::cache_manager::CachedFileMetadataEntry;

    let tmp = TempDir::new().expect("tempdir");
    let two_rows = parquet_bytes(
        tmp.path(),
        "two",
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\n",
    )
    .await;
    let three_rows = parquet_bytes(
        tmp.path(),
        "three",
        "city,country,population\nLondon,UK,8982000\nParis,FR,2161000\nBerlin,DE,3645000\n",
    )
    .await;
    let parse = |bytes: &[u8]| {
        Arc::new(
            parquet::file::metadata::ParquetMetaDataReader::new()
                .parse_and_finish(&bytes::Bytes::copy_from_slice(bytes))
                .expect("parse metadata"),
        )
    };
    let meta_two = parse(&two_rows);
    let meta_three = parse(&three_rows);
    assert_ne!(
        meta_two.file_metadata().num_rows(),
        meta_three.file_metadata().num_rows(),
        "the two buckets must hold genuinely different footers"
    );

    let path = ObjPath::from("tables/cities/shared/data.parquet");
    // Identical size and last-modified: the only difference between the two
    // buckets that DataFusion would ignore is which object is there.
    let identity = ObjectMeta {
        location: path.clone(),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size: 4096,
        e_tag: Some("bucket-a-generation".to_owned()),
        version: None,
    };
    let bucket_b = ObjectMeta {
        e_tag: Some("bucket-b-generation".to_owned()),
        ..identity.clone()
    };
    assert_eq!(
        identity.size, bucket_b.size,
        "the fixture's point is equal size"
    );
    assert_eq!(
        identity.last_modified, bucket_b.last_modified,
        "the fixture's point is equal last-modified"
    );

    let ctx = session("fla196-bucket-a", Arc::new(CountingStore::new(4096)));
    let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    cache.put(
        &path,
        CachedFileMetadataEntry::new(
            identity.clone(),
            Arc::new(CachedParquetMetaData::new(meta_two)),
        ),
    );

    let hit = cache
        .get(&path)
        .expect("entry is present under the bare path");
    assert!(
        hit.is_valid_for(&bucket_b),
        "bucket B's object validates against bucket A's entry because neither          the key nor the validation distinguishes buckets"
    );
    let served = hit
        .file_metadata
        .as_any()
        .downcast_ref::<CachedParquetMetaData>()
        .expect("parquet metadata")
        .parquet_metadata()
        .file_metadata()
        .num_rows();
    println!(
        "PROTOTYPE cross-bucket wrong-footer: bucket B would read a {served}-row footer \
         while its own object has a different one"
    );
}

/// Condition 2: keep the stock-factory cost reproducible. A bare drop-in
/// replacement uses DataFusion's `CachedParquetFileReaderFactory` unchanged, and
/// because the opener always asks for `PageIndexPolicy::Skip`
/// (`opener/mod.rs:909-910` via `reader.rs:285-291`) the cache never reaches its
/// page-index write-back (`metadata.rs:228-234`). A warm filtered scan therefore
/// re-fetches index coverage every time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stock_factory_refetches_page_indexes_on_every_warm_filtered_scan() {
    let tmp = TempDir::new().expect("tempdir");
    let (store, segment) = publish(
        tmp.path(),
        "fla196-stock",
        "tables/cities/seg-stock/data.parquet",
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\nKyoto,JP,1464000\n",
    )
    .await;
    let filtered = "SELECT city FROM cities WHERE population = 2750000";

    let mut warm_reads = Vec::new();
    for page_index in [false, true] {
        let mut config = default_session_config();
        config.options_mut().execution.parquet.enable_page_index = page_index;
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.runtime_env().register_object_store(
            &url::Url::parse("s3://fla196-stock/").expect("bucket url"),
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
        );
        let table = SegmentTable::new(
            schema(),
            vec![Arc::clone(&segment)],
            Arc::new(ParquetMetadataCache::new(0)),
        )
        .with_stock_factory_only();
        ctx.register_table("cities", Arc::new(table))
            .expect("register table");

        assert_eq!(rows(&ctx, filtered).await, 1, "filter matches one row");
        store.reset();
        assert_eq!(rows(&ctx, filtered).await, 1, "warm filter matches one row");
        assert_eq!(
            store.footer_reads(),
            0,
            "page_index={page_index}: the footer is still cached"
        );
        warm_reads.push((page_index, store.non_footer_bytes(), store.reads()));
    }

    let (_, without_index, ranges_without) = &warm_reads[0];
    let (_, with_index, ranges_with) = &warm_reads[1];
    println!(
        "PROTOTYPE stock factory: indexes-off warm bytes={without_index} ranges={ranges_without:?}"
    );
    println!("PROTOTYPE stock factory: indexes-on  warm bytes={with_index} ranges={ranges_with:?}");
    assert!(
        with_index > without_index,
        "the stock factory must re-fetch index bytes on a warm filtered scan: \
         {with_index} vs {without_index}, ranges {ranges_with:?} vs {ranges_without:?}"
    );
}

/// With the provider's prefetching factory (below), a warm filtered scan must
/// cost the same as the same query with page indexes disabled: the index bytes
/// were fetched once and are now retained by `FileMetadataCache`.
///
/// This is the review's decisive experiment. The opener always requests
/// `PageIndexPolicy::Skip` (`opener/mod.rs:909-910`, forwarded at
/// `reader.rs:285-291`), so a stock factory never reaches
/// `DFParquetMetadata`'s footer-only write-back branch. Asking for `Optional`
/// does reach it (`metadata.rs:228-234`), which turns "page indexes are never
/// cached" from a DataFusion limitation into a caller choice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prefetching_factory_retains_page_indexes_across_warm_filtered_scans() {
    let tmp = TempDir::new().expect("tempdir");
    let (store, segment) = publish(
        tmp.path(),
        "fla196-page-index",
        "tables/cities/seg-pi/data.parquet",
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\nKyoto,JP,1464000\n",
    )
    .await;
    let filtered = "SELECT city FROM cities WHERE population = 2750000";

    let mut warm_reads = Vec::new();
    for page_index in [false, true] {
        let mut config = default_session_config();
        config.options_mut().execution.parquet.enable_page_index = page_index;
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.runtime_env().register_object_store(
            &url::Url::parse("s3://fla196-page-index/").expect("bucket url"),
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
        );
        ctx.register_table("cities", Arc::new(provider(Arc::clone(&segment))))
            .expect("register table");

        // Cold run populates footer and index coverage; measure the warm run.
        assert_eq!(rows(&ctx, filtered).await, 1, "filter matches one row");
        store.reset();
        assert_eq!(rows(&ctx, filtered).await, 1, "warm filter matches one row");
        assert_eq!(
            store.footer_reads(),
            0,
            "page_index={page_index}: the footer is retained on a warm run"
        );
        warm_reads.push((page_index, store.non_footer_bytes(), store.reads()));
    }

    let (_, without_index, ranges_without) = &warm_reads[0];
    let (_, with_index, ranges_with) = &warm_reads[1];
    println!(
        "PROTOTYPE prefetch: indexes-off warm bytes={without_index} ranges={ranges_without:?}"
    );
    println!("PROTOTYPE prefetch: indexes-on  warm bytes={with_index} ranges={ranges_with:?}");
    assert_eq!(
        with_index, without_index,
        "with the prefetching factory, a warm filtered scan must not re-fetch index \
         bytes: {with_index} vs {without_index}, ranges {ranges_with:?} vs {ranges_without:?}"
    );
}

/// MAJOR 4: prove, rather than assert, that DataFusion's cache cannot keep
/// FLA-120 by itself.
///
/// DataFusion derives the footer offset from whatever `ObjectMeta` the caller
/// puts in `PartitionedFile` (`metadata.rs:293`, `reader.rs:273`), so a drop-in
/// replacement that trusts the catalog `size_bytes` reads the wrong footer
/// suffix once the object is replaced at the same key with a different size.
///
/// The prototype's provider HEADs each file per planned scan, which is why
/// `fla120_s3_footer_size_drift_e2e` passes. This test drives the
/// `with_catalog_size_only` arm, which skips that HEAD, and asserts the read
/// does not see the grown object — the failure the design doc describes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_size_wiring_misreads_after_a_same_key_growth() {
    let tmp = TempDir::new().expect("tempdir");
    let bucket = "fla196-catalog-size";
    let object_key = "tables/cities/seg-cat/data.parquet";
    let (store, segment) = publish(
        tmp.path(),
        bucket,
        object_key,
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\n",
    )
    .await;
    let catalog_size = store.file_size();

    // Grow the object at the same key. The catalog size the provider was built
    // with is now stale, which is exactly FLA-120's shape.
    let grown = parquet_bytes(
        &tmp.path().join("grown"),
        "grown",
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\nKyoto,JP,1464000\n\
         Nara,JP,1352000\nTakamatsu,JP,420000\nMatsuyama,JP,510000\nOita,JP,478000\n",
    )
    .await;
    assert!(
        grown.len() as u64 > catalog_size,
        "the replacement must be larger than the catalog size"
    );
    store
        .inner
        .put(&ObjPath::from(object_key), grown.clone().into())
        .await
        .expect("rewrite the object at the same key");
    store.set_file_size(grown.len() as u64);

    // The catalog-size arm: no HEAD, so the reader is told the old size.
    let table = SegmentTable::new(
        schema(),
        vec![segment],
        Arc::new(ParquetMetadataCache::new(0)),
    )
    .with_catalog_size_only();
    let ctx = session(bucket, Arc::clone(&store));
    ctx.register_table("cities", Arc::new(table))
        .expect("register table");

    let result = async {
        ctx.sql(SQL)
            .await
            .map_err(|error| error.to_string())?
            .collect()
            .await
            .map_err(|error| format!("{error:#}"))
    }
    .await;

    // Review condition 1: assert the exact failure, not "some error" and not
    // "some other row count". A stale size makes the reader slice the footer at
    // the old offset, so the Thrift footer magic is wrong and the parquet reader
    // reports a corrupt footer. Object-not-found or a wrong row count would not
    // demonstrate that.
    let error = result.err().unwrap_or_else(|| {
        panic!(
            "the catalog-size arm must fail to read the grown object (catalog size \
             {catalog_size}, live size {}); if this starts succeeding, DataFusion began \
             using live identity and the FLA-120 gap is gone",
            grown.len()
        )
    });
    println!("PROTOTYPE catalog-size arm errored as expected: {error}");
    assert!(
        error.contains("Corrupt footer"),
        "the failure must be the stale-offset wrong-footer read, not another error: {error}"
    );
}

/// `CachedFileMetadataEntry::is_valid_for` compares `size` and `last_modified`
/// only (cache_manager.rs:284-287). Iceberg and S3 both identify a physical
/// object by more than that — e_tag, version — and S3's `last_modified` is only
/// second-granular. This pins the consequence: an entry whose e_tag/version
/// changed but whose size and mtime did not is reported valid, so the stale
/// footer is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn datafusion_metadata_cache_ignores_etag_and_version_in_validation() {
    use datafusion::datasource::physical_plan::parquet::CachedParquetMetaData;
    use datafusion::execution::cache::cache_manager::CachedFileMetadataEntry;
    use datafusion::execution::cache::{Cache as _, CacheValue as _};

    let tmp = TempDir::new().expect("tempdir");
    let bytes = parquet_bytes(
        tmp.path(),
        "etag",
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\n",
    )
    .await;
    let metadata = Arc::new(
        parquet::file::metadata::ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(bytes))
            .expect("parse metadata"),
    );

    let location = ObjPath::from("tables/cities/seg-etag/data.parquet");
    let stored_meta = ObjectMeta {
        location: location.clone(),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size: 4096,
        e_tag: Some("generation-one".to_owned()),
        version: Some("v1".to_owned()),
    };
    let entry = CachedFileMetadataEntry::new(
        stored_meta.clone(),
        Arc::new(CachedParquetMetaData::new(metadata)),
    );

    // Same size, same mtime, different physical generation.
    let replaced = ObjectMeta {
        e_tag: Some("generation-two".to_owned()),
        version: Some("v2".to_owned()),
        ..stored_meta.clone()
    };
    println!(
        "PROTOTYPE is_valid_for(different e_tag+version, same size+mtime) = {}",
        entry.is_valid_for(&replaced)
    );
    assert!(
        entry.is_valid_for(&replaced),
        "DataFusion reports the replaced object's entry as valid: neither e_tag \
         nor version participates in validation"
    );
    assert!(
        entry.size() > 0,
        "entry reports a heap size for the byte budget"
    );

    // The built-in cache is keyed by object path with no store authority.
    let state = SessionStateBuilder::new()
        .with_config(default_session_config())
        .with_default_features()
        .build();
    let ctx = SessionContext::new_with_state(state);
    let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    cache.put(&location, entry);
    assert!(
        cache.get(&location).is_some(),
        "the cache key is the bucket-relative object path alone"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn datafusion_metadata_cache_thrashes_on_cross_bucket_same_path() {
    let tmp = TempDir::new().expect("tempdir");
    let object_key = "tables/cities/shared/data.parquet";
    let (store_a, segment_a) = publish(
        &tmp.path().join("a"),
        "fla196-bucket-a",
        object_key,
        "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2750000\n",
    )
    .await;
    let (store_b, segment_b) = publish(
        &tmp.path().join("b"),
        "fla196-bucket-b",
        object_key,
        "city,country,population\nLondon,UK,8982000\nParis,FR,2161000\nBerlin,DE,3645000\n",
    )
    .await;

    // One provider over both segments: two store groups, one runtime env, one
    // cache manager — exactly the shape `SegmentTable` builds today.
    let table = SegmentTable::new(
        schema(),
        vec![Arc::clone(&segment_a), Arc::clone(&segment_b)],
        Arc::new(ParquetMetadataCache::new(0)),
    );
    let ctx = session("fla196-bucket-a", Arc::clone(&store_a));
    ctx.runtime_env().register_object_store(
        &url::Url::parse("s3://fla196-bucket-b/").expect("bucket url"),
        Arc::clone(&store_b) as Arc<dyn object_store::ObjectStore>,
    );
    ctx.register_table("cities", Arc::new(table))
        .expect("register table");

    store_a.reset();
    store_b.reset();

    // Both buckets are scanned by every query, in one plan.
    for query in 1..=3 {
        let total = rows(&ctx, SQL).await;
        assert_eq!(
            total, 5,
            "query {query} must return both buckets' rows; a wrong-footer read \
             would corrupt or fail one side"
        );
    }

    let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    let entries = cache.list_entries();
    println!(
        "PROTOTYPE cross-bucket same path: entries={} keys={:?} footer_reads a={} b={}",
        entries.len(),
        entries.keys().map(|k| k.as_ref()).collect::<Vec<_>>(),
        store_a.footer_reads(),
        store_b.footer_reads()
    );
    assert_eq!(
        entries.len(),
        1,
        "one cache slot serves both buckets because the key is path-only"
    );
    // MINOR 9: assert the read counts, not just the entry count. With one slot
    // the two buckets evict each other, so every query re-reads both footers.
    assert!(
        store_a.footer_reads() >= 2 && store_b.footer_reads() >= 2,
        "one shared slot must thrash: bucket a={} bucket b={} footer reads over 3 queries",
        store_a.footer_reads(),
        store_b.footer_reads()
    );
}
