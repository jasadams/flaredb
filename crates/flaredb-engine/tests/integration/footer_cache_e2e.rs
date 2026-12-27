//! FLA-269: footers come from `DataFusion`'s byte-bounded file metadata cache.
//!
//! Every test counts what the object store is asked for: a warm query makes no
//! HEAD, footer or page-index request, a footer-only entry is completed by
//! reading its page indexes alone, a cache too small for the files only costs
//! re-reads, and a file size 100 bytes off the manifest's fails the query.

use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::parquet::file::metadata::ParquetMetaDataReader;
use datafusion::prelude::SessionContext;
use object_store::{ObjectStore, ObjectStoreExt, path::Path as ObjectPath};
use tempfile::TempDir;

use flaredb_engine::catalog::Catalog;
use flaredb_engine::ingestion::flush::SealIndexConfig;

use crate::common::{self, CountingObjectStore, ObjectLayout, ReadKind};

const SEGMENTS: i64 = 3;
const ROWS: i64 = 2_000;

/// One query of each way a scan asks for a footer: the whole file, a filtered
/// read (which also wants page indexes) and a read of the rows an inverted index
/// selects.
const UNFILTERED: &str = "SELECT SUM(amount) FROM events";
const FILTERED: &str = "SELECT SUM(event_id) FROM events WHERE amount > 10";
const INVERTED: &str = "SELECT event_id FROM events WHERE country = 'US'";

struct Fixture {
    ctx: SessionContext,
    store: Arc<CountingObjectStore>,
    files: Vec<String>,
    _data: TempDir,
}

/// What one query asked the store for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Requests {
    heads: usize,
    footer: usize,
    /// Page-index reads ([`ReadKind::Bloom`]: the layout below records the
    /// region between the column chunks and the footer there).
    index: usize,
}

const NONE: Requests = Requests {
    heads: 0,
    footer: 0,
    index: 0,
};

impl Fixture {
    /// Three sealed segments in an in-memory object store, each with an inverted
    /// index on `country`. `size_error` is added to each segment's recorded size.
    async fn new(bucket: &str, size_error: i64) -> Self {
        let data = tempfile::tempdir().expect("temp dir");
        let catalog = Arc::new(RwLock::new(Catalog::new(data.path())));
        let config = common::in_memory_s3_config(bucket);
        let sink = common::s3_warehouse_sink(data.path(), &config, "warehouse").await;
        let schema = common::s3_events_schema();
        catalog
            .write()
            .unwrap()
            .create_table("events", Arc::clone(&schema))
            .unwrap();
        let inverted = vec!["country".to_owned()];
        catalog
            .write()
            .unwrap()
            .apply_config("events", |s| s.inverted_columns = Some(inverted.clone()))
            .unwrap();

        let objects = flaredb_engine::object_storage::build_object_store(&config).unwrap();
        let store = Arc::new(CountingObjectStore::new(Arc::clone(&objects)));
        let mut files = Vec::new();
        for segment in 0..SEGMENTS {
            let mut metadata = common::seal_with(
                &sink,
                common::SealSpec::new(
                    data.path(),
                    "events",
                    Arc::clone(&schema),
                    vec![common::s3_events_batch(segment * ROWS, ROWS)],
                    0,
                    (segment + 1) * ROWS - 1,
                )
                .indexes(SealIndexConfig {
                    inverted_index_columns: Some(&inverted),
                    ..Default::default()
                }),
            )
            .await;
            let key = metadata
                .parquet_location
                .strip_prefix(&format!("s3://{bucket}/"))
                .expect("the data file is in the warehouse bucket")
                .to_owned();
            store.set_object_layout(&key, layout(objects.as_ref(), &key).await);
            files.push(key);
            metadata.size_bytes = metadata
                .size_bytes
                .checked_add_signed(size_error)
                .expect("recorded size");
            catalog
                .write()
                .unwrap()
                .add_segment("events", metadata)
                .unwrap();
        }

        let (ctx, _, _) = common::create_test_session(
            &catalog,
            data.path(),
            None,
            None,
            Some(Arc::clone(&config)),
            sink,
        );
        ctx.register_object_store(
            &url::Url::parse(&format!("s3://{bucket}")).unwrap(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        // Without a size hint the reader asks for the trailer and then the
        // footer, so a footer read is not one request with the data before it in
        // these small files.
        ctx.sql("SET datafusion.execution.parquet.metadata_size_hint = 8")
            .await
            .unwrap();
        Self {
            ctx,
            store,
            files,
            _data: data,
        }
    }

    async fn run(&self, sql: &str) -> datafusion::common::Result<Vec<RecordBatch>> {
        self.store.reset();
        self.ctx.sql(sql).await?.collect().await
    }

    /// The query's answer, as the sum of its one integer column, and what it
    /// asked the store for.
    async fn measure(&self, sql: &str) -> (i64, Requests) {
        let batches = self.run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let answer = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().iter())
            .flatten()
            .sum();
        let reads = self.store.classified_reads();
        let count = |kind| reads.iter().filter(|read| read.kind == kind).count();
        let requests = Requests {
            heads: self.store.heads(),
            footer: count(ReadKind::Footer),
            index: count(ReadKind::Bloom),
        };
        (answer, requests)
    }

    fn cached_footers(&self) -> usize {
        self.ctx
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache()
            .len()
    }
}

/// Where the footer of `key` is, and the page indexes before it.
async fn layout(store: &dyn ObjectStore, key: &str) -> ObjectLayout {
    let bytes = store
        .get(&ObjectPath::parse(key).unwrap())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let size = bytes.len() as u64;
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&bytes)
        .expect("parse the sealed file's footer");
    let data_end = metadata
        .row_groups()
        .iter()
        .flat_map(|group| group.columns())
        .map(|column| {
            let (start, length) = column.byte_range();
            start + length
        })
        .max()
        .expect("the file has column chunks");
    let trailer = &bytes[bytes.len() - 8..bytes.len() - 4];
    let footer_start = size - 8 - u64::from(u32::from_le_bytes(trailer.try_into().unwrap()));
    assert!(data_end < footer_start, "the file has page indexes");
    ObjectLayout {
        size,
        footer: footer_start..size,
        bloom: vec![data_end..footer_start],
    }
}

fn expected(sql: &str) -> i64 {
    let rows = 0..SEGMENTS * ROWS;
    match sql {
        UNFILTERED => rows.map(|id| id % 50).sum(),
        FILTERED => rows.filter(|id| id % 50 > 10).sum(),
        INVERTED => rows.filter(|id| common::s3_country_for(*id) == "US").sum(),
        _ => unreachable!("unknown query"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_warm_query_makes_no_head_footer_or_index_request() {
    for (bucket, sql) in [
        ("fla269-unfiltered", UNFILTERED),
        ("fla269-filtered", FILTERED),
        ("fla269-inverted", INVERTED),
    ] {
        let fixture = Fixture::new(bucket, 0).await;
        let (answer, cold) = fixture.measure(sql).await;
        assert_eq!(answer, expected(sql), "{sql}");
        assert_eq!(cold.heads, 0, "{sql}: sizes come from the manifest");
        assert!(cold.footer > 0, "{sql}: {cold:?}");
        assert_eq!(cold.index > 0, sql != UNFILTERED, "{sql}: {cold:?}");
        assert_eq!(fixture.cached_footers(), fixture.files.len(), "{sql}");

        let (answer, warm) = fixture.measure(sql).await;
        assert_eq!(answer, expected(sql), "{sql}");
        assert_eq!(warm, NONE, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filtered_query_adds_page_indexes_to_a_cached_footer() {
    let fixture = Fixture::new("fla269-upgrade", 0).await;
    fixture.measure(UNFILTERED).await;

    let (answer, upgrade) = fixture.measure(FILTERED).await;
    assert_eq!(answer, expected(FILTERED));
    assert_eq!(upgrade.footer, 0, "{upgrade:?}");
    assert!(upgrade.index > 0, "{upgrade:?}");

    let (_, warm) = fixture.measure(FILTERED).await;
    assert_eq!(warm, NONE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn footers_that_do_not_fit_are_read_again_and_answers_stay_right() {
    let fixture = Fixture::new("fla269-small-cache", 0).await;
    fixture
        .ctx
        .sql("SET datafusion.runtime.metadata_cache_limit = '1K'")
        .await
        .unwrap();
    // Each query reads the footers the one before it could not keep. (A repeat
    // of one query would be answered by the decoded column cache.)
    for sql in [UNFILTERED, FILTERED, INVERTED] {
        let (answer, requests) = fixture.measure(sql).await;
        assert_eq!(answer, expected(sql), "{sql}");
        assert!(requests.footer > 0, "{sql}: {requests:?}");
        assert_eq!(requests.heads, 0, "{sql}");
    }
    assert_eq!(fixture.cached_footers(), 0);
}

/// The manifest is the only source of a file's size. One 100 bytes too large or
/// too small must fail the query rather than answer it, whether the footer is
/// read while planning (the inverted and filtered queries) or by the running
/// scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_size_100_bytes_wrong_fails_the_query() {
    for (bucket, size_error) in [("fla269-larger", 100), ("fla269-smaller", -100)] {
        let fixture = Fixture::new(bucket, size_error).await;
        for sql in [UNFILTERED, FILTERED, INVERTED] {
            let error = match fixture.run(sql).await {
                Ok(_) => panic!("{size_error} {sql}: answered"),
                Err(error) => format!("{error:?}"),
            };
            assert!(
                fixture.files.iter().any(|file| error.contains(file)),
                "{size_error} {sql}: the error names no file: {error}"
            );
        }
    }
}
