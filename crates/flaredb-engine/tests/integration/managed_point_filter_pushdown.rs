//! FLA-193: real managed native point scans retain cold Bloom hints and an
//! exact upper residual over the same admitted cold/hot snapshot.
use crate::common;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::physical_expr::{PhysicalExpr, expressions::Column};
use datafusion::physical_plan::{ExecutionPlan, filter::FilterExec};
use datafusion::prelude::*;
use flaredb_engine::bitmap_registry::{self, BitmapRegistry};
use flaredb_engine::bloom_filter::BloomFilterSet;
use flaredb_engine::catalog::{BloomFilterColumnConfig, Catalog, SegmentMetadata};
use flaredb_engine::iceberg_sink::{IcebergSink, SegmentWriteConfig};
use flaredb_engine::index_cache::{
    BloomFilterCache, CacheableIndex, InvertedIndexCache, StarTreeIndexCache,
};
use flaredb_engine::ingestion::{live_table::LiveTable, mutable_segment::MutableSegment};
use flaredb_engine::object_storage::{self, ObjectStorageConfig};
use flaredb_engine::schema_provider::OlapSchema;
use flaredb_engine::table_provider::FlareTable;
use object_store::{ObjectStoreExt as _, path::Path as ObjectPath};
use tempfile::TempDir;

const TENANT: &str = "tenant-193";
const DAY: &str = "2026-10-31";
const OUTPUT: &str = "event_id,event_type,tenant_id,event_time,canonical_id,anonymous_id,user_id,page_url,device_type,browser,country";
const FIELDS: [&str; 12] = [
    "event_id",
    "event_type",
    "tenant_id",
    "event_time",
    "canonical_id",
    "anonymous_id",
    "user_id",
    "page_url",
    "device_type",
    "browser",
    "country",
    "event_date",
];

type InputRow<'a> = (&'a str, &'a str, bool);
fn schema() -> SchemaRef {
    Arc::new(Schema::new(
        FIELDS
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8, true))
            .collect::<Vec<_>>(),
    ))
}
fn row(event: &str, kind: &str, null_user: bool) -> Vec<Option<String>> {
    [
        Some(event.to_owned()),
        Some(kind.to_owned()),
        Some(TENANT.to_owned()),
        Some("2026-10-31T12:00:00Z".to_owned()),
        Some(format!("canonical-{event}")),
        Some(format!("anonymous-{event}")),
        (!null_user).then(|| format!("user-{event}")),
        Some(format!("/events/{event}")),
        Some("mobile".to_owned()),
        Some("Firefox".to_owned()),
        Some("AU".to_owned()),
        Some(DAY.to_owned()),
    ]
    .into()
}
fn batch(rows: &[InputRow<'_>]) -> RecordBatch {
    let rows: Vec<_> = rows
        .iter()
        .map(|(event, kind, null_user)| row(event, kind, *null_user))
        .collect();
    let columns: Vec<ArrayRef> = (0..FIELDS.len())
        .map(|column| {
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| row[column].as_deref())
                    .collect::<Vec<_>>(),
            )) as ArrayRef
        })
        .collect();
    RecordBatch::try_new(schema(), columns).unwrap()
}
fn output(event: &str, kind: &str, null_user: bool) -> Vec<String> {
    row(event, kind, null_user)
        .into_iter()
        .take(11)
        .map(|value| value.unwrap_or_default())
        .collect()
}
fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        datafusion::arrow::util::display::array_value_to_string(
                            column.as_ref(),
                            row,
                        )
                        .unwrap()
                    })
                    .collect()
            })
        })
        .collect()
}
fn point(event: &str) -> String {
    format!(
        "SELECT {OUTPUT} FROM events WHERE tenant_id = '{TENANT}' AND event_id = '{event}' AND event_date = '{DAY}' LIMIT 1"
    )
}
fn bloom_config() -> Vec<BloomFilterColumnConfig> {
    vec![BloomFilterColumnConfig {
        column: "event_id".to_owned(),
        fpp: 0.000_001,
        ndv: None,
    }]
}

struct Fixture {
    ctx: SessionContext,
    catalog: Arc<RwLock<Catalog>>,
    bloom: Arc<BloomFilterCache>,
    bitmaps: BitmapRegistry,
    source: Arc<MutableSegment>,
    provider: Arc<LiveTable>,
    cold: Vec<SegmentMetadata>,
    remote: Option<Arc<ObjectStorageConfig>>,
    io: Option<Arc<common::CountingObjectStore>>,
    sink: std::sync::Arc<IcebergSink>,
    tmp: TempDir,
}
impl Fixture {
    async fn new(remote: bool, hot: bool) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::new(tmp.path())));
        catalog
            .write()
            .unwrap()
            .create_table("events", schema())
            .unwrap();
        catalog
            .write()
            .unwrap()
            .apply_config("events", |s| s.bloom_columns = Some(bloom_config()))
            .unwrap();
        let config = remote.then(|| {
            Arc::new(ObjectStorageConfig {
                endpoint: object_storage::IN_MEMORY_ENDPOINT.to_owned(),
                bucket: format!("fla193-{}", ulid::Ulid::new()),
                access_key_id: "test".to_owned(),
                secret_access_key: "test".to_owned(),
                region: "us-east-1".to_owned(),
                allow_http: true,
            })
        });
        let sink = match config.as_deref() {
            Some(remote) => common::s3_warehouse_sink(tmp.path(), remote, "warehouse").await,
            None => common::local_warehouse_sink(tmp.path()).await,
        };
        let bitmaps = bitmap_registry::new_bitmap_registry();
        let bloom_columns = bloom_config();
        let write_config = SegmentWriteConfig {
            bloom_filter_columns: Some(&bloom_columns),
            ..SegmentWriteConfig::default()
        };
        let mut cold = Vec::new();
        for input in [
            vec![
                ("a000", "cold-negative-low", false),
                ("z999", "cold-negative-high", false),
            ],
            vec![
                ("a001", "cold-prefix", false),
                ("m500", "cold-target", false),
                ("q600", "null-user", true),
                ("z998", "cold-suffix", false),
            ],
        ] {
            let metadata = common::seal_with(
                &sink,
                common::SealSpec::new(
                    tmp.path(),
                    "events",
                    schema(),
                    vec![batch(&input)],
                    0,
                    i64::try_from(input.len()).unwrap(),
                )
                .write_config(write_config),
            )
            .await;
            bitmap_registry::register_bitmap(
                &bitmaps,
                "events",
                &metadata.id,
                (0..u32::try_from(input.len()).unwrap()).collect(),
            )
            .unwrap();
            catalog
                .write()
                .unwrap()
                .add_segment("events", metadata.clone())
                .unwrap();
            cold.push(metadata);
        }
        let bloom = Arc::new(BloomFilterCache::new(8 * 1024 * 1024));
        let inverted = Arc::new(InvertedIndexCache::new(0));
        let mut olap = OlapSchema::new(
            Arc::clone(&catalog),
            Arc::clone(&inverted),
            Arc::clone(&bloom),
            None,
        )
        .with_bitmap_registry(Arc::clone(&bitmaps));
        if config.is_some() {
            olap = olap.with_object_store_config(config.clone());
        }
        let ctx = SessionContext::new_with_config(
            flaredb_engine::default_session_config().with_extension(Arc::clone(&sink)),
        );
        ctx.catalog("datafusion")
            .unwrap()
            .register_schema("public", Arc::new(olap))
            .unwrap();
        let source = Arc::new(MutableSegment::new_with_upsert(schema(), 0, 0));
        if hot {
            source
                .append(
                    batch(&[
                        ("b010", "hot-prefix", false),
                        ("h700", "hot-target", false),
                        ("y900", "hot-suffix", false),
                    ]),
                    2,
                )
                .unwrap();
        }
        let empty = Vec::new();
        let provider = Arc::new(
            LiveTable::new(
                schema(),
                empty,
                Arc::new(RwLock::new(vec![Arc::clone(&source)])),
            )
            .unwrap()
            .with_object_store_config(config.clone())
            .with_bitmap_registry(Arc::clone(&bitmaps))
            .with_index_caches(
                Arc::new(StarTreeIndexCache::new(0)),
                Some(inverted),
                Some(Arc::clone(&bloom)),
                None,
            ),
        );
        provider.refresh_from_catalog(&catalog, "events").unwrap();
        ctx.register_table(
            "public.events",
            Arc::new(FlareTable::live(provider.clone())) as Arc<dyn TableProvider>,
        )
        .unwrap();
        let io = config.as_ref().map(|config| {
            let store = Arc::new(common::CountingObjectStore::new(
                object_storage::build_object_store(config).unwrap(),
            ));
            ctx.register_object_store(
                &url::Url::parse(&format!("s3://{}", config.bucket)).unwrap(),
                store.clone(),
            );
            store
        });
        let fixture = Self {
            ctx,
            catalog,
            bloom,
            bitmaps,
            source,
            provider,
            cold,
            remote: config,
            io,
            sink,
            tmp,
        };
        fixture.assert_bloom_fixture().await;
        fixture
    }
    async fn assert_bloom_fixture(&self) {
        for (ordinal, metadata) in self.cold.iter().enumerate() {
            let path = self
                .tmp
                .path()
                .join("tables/events")
                .join(&metadata.id)
                .join("data.parquet");
            let (bytes, filters) = if let Some(config) = &self.remote {
                assert!(
                    !path.exists(),
                    "remote fixture must use the shared object-store reader"
                );
                let location = &metadata.parquet_location;
                let key = location
                    .strip_prefix(&format!("s3://{}/", config.bucket))
                    .unwrap();
                let bytes = object_storage::build_object_store(config)
                    .unwrap()
                    .get(&ObjectPath::from(key))
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap();
                let reader = SerializedFileReader::new(bytes.clone()).unwrap();
                let filters = BloomFilterSet::load_from_object_store(
                    config,
                    location,
                    Arc::new(reader.metadata().clone()),
                )
                .await
                .unwrap();
                (bytes, filters)
            } else {
                let path = PathBuf::from(&metadata.parquet_location);
                (
                    bytes::Bytes::from(std::fs::read(&path).unwrap()),
                    BloomFilterSet::load_from_path(&path).unwrap(),
                )
            };
            let reader = SerializedFileReader::new(bytes.clone()).unwrap();
            // Record where this object's footer-EOF and bloom bitsets are, so the
            // shared counting store can classify its reads as footer, bloom or
            // data. The fixture already reads this object; recording costs no IO.
            if let (Some(config), Some(io)) = (&self.remote, &self.io) {
                let location = &metadata.parquet_location;
                let key = location
                    .strip_prefix(&format!("s3://{}/", config.bucket))
                    .unwrap();
                let bloom = reader
                    .metadata()
                    .row_groups()
                    .iter()
                    .flat_map(datafusion::parquet::file::metadata::RowGroupMetaData::columns)
                    .filter_map(|column| {
                        column.bloom_filter_offset().map(|offset| {
                            let start = u64::try_from(offset).unwrap();
                            let length =
                                u64::try_from(column.bloom_filter_length().unwrap()).unwrap();
                            start..start + length
                        })
                    })
                    .collect::<Vec<_>>();
                assert!(
                    !bloom.is_empty(),
                    "cold segment {} must embed bloom bitsets",
                    metadata.id
                );
                // Compute the footer region exactly from the trailer, which is
                // authoritative: Parquet ends with 4 bytes of magic preceded by a
                // 4-byte little-endian metadata length, and the footer metadata
                // block immediately precedes that. Inferring the start from column
                // or bloom offsets is not reliable — embedded bloom filters sit
                // between the row data and the footer, so either offset can fall
                // on the wrong side.
                let size = u64::try_from(bytes.len()).unwrap();
                let trailer = 8_u64;
                let length_at = usize::try_from(size - trailer).unwrap();
                let metadata_len = u64::from(u32::from_le_bytes(
                    bytes[length_at..length_at + 4]
                        .try_into()
                        .expect("four-byte Parquet metadata length"),
                ));
                let footer_start = size - trailer - metadata_len;
                io.set_object_layout(
                    key,
                    common::ObjectLayout {
                        size,
                        footer: footer_start..size,
                        bloom,
                    },
                );
            }
            for group in reader.metadata().row_groups() {
                let stats = group.column(0).statistics().unwrap();
                for target in [b"m500".as_slice(), b"h700".as_slice(), b"n550".as_slice()] {
                    assert!(
                        stats.min_bytes_opt().unwrap() < target
                            && target < stats.max_bytes_opt().unwrap(),
                        "stats must straddle targets so candidate exclusion actually needs Bloom"
                    );
                }
            }
            assert_eq!(filters.is_absent("event_id", b"m500"), ordinal == 0);
            assert!(filters.is_absent("event_id", b"h700"));
            assert!(filters.is_absent("event_id", b"n550"));
        }
        assert_eq!(
            self.bloom.miss_count(),
            0,
            "fixture witness must not prepopulate the production shared cache"
        );
    }
    async fn plan(&self, sql: &str) -> Arc<dyn ExecutionPlan> {
        self.ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap()
    }
}

fn cold_scans<'a>(plan: &'a dyn ExecutionPlan, scans: &mut Vec<&'a FileScanConfig>) {
    if let Some(source) = plan.downcast_ref::<DataSourceExec>() {
        if let Some(config) = source.data_source().downcast_ref::<FileScanConfig>() {
            scans.push(config);
        }
    }
    for child in plan.children() {
        cold_scans(child.as_ref(), scans);
    }
}
fn columns(expr: &dyn PhysicalExpr, names: &mut BTreeSet<String>) {
    if let Some(column) = expr.downcast_ref::<Column>() {
        names.insert(column.name().to_owned());
    }
    for child in expr.children() {
        columns(child.as_ref(), names);
    }
}
/// The `WHERE` clause is applied to the rows a source returns: by a
/// `FilterExec`, or by the Parquet scan the planner handed it to.
fn has_residual(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<FilterExec>().is_some()
        || plan
            .downcast_ref::<DataSourceExec>()
            .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
            .is_some_and(|config| config.file_source().filter().is_some())
        || plan
            .children()
            .iter()
            .any(|child| has_residual(child.as_ref()))
}
/// The sealed segment whose data file the object-store key `path` names, if any.
///
/// A data file's name is Iceberg's unique write id, never the segment id, so the
/// fixture's published sealed set is the file→segment binding.
fn sealed_segment_id<'a>(path: &str, cold: &'a [SegmentMetadata]) -> Option<&'a str> {
    let name = Path::new(path)
        .file_name()
        .and_then(std::ffi::OsStr::to_str)?;
    cold.iter()
        .find(|segment| {
            Path::new(segment.parquet_location.as_str())
                .file_name()
                .and_then(std::ffi::OsStr::to_str)
                == Some(name)
        })
        .map(|segment| segment.id.as_str())
}

/// The segment ids of the cold data files `plan` would scan.
///
/// The catalog is the file→segment binding: a data file's name is Iceberg's own
/// (unique per write), so it carries no segment id to parse. `cold` is the
/// fixture's published sealed set, whose `parquet_location` names each file.
fn candidate_ids(
    plan: &dyn ExecutionPlan,
    cold: &[SegmentMetadata],
    expected_columns: &[&str],
) -> Vec<String> {
    let mut scans = Vec::new();
    cold_scans(plan, &mut scans);
    let mut ids = Vec::new();
    for scan in scans {
        let predicate = scan
            .file_source
            .filter()
            .expect("actual cold FileSource must receive the pruning predicates");
        let mut names = BTreeSet::new();
        columns(predicate.as_ref(), &mut names);
        for name in expected_columns {
            assert!(
                names.contains(*name),
                "cold predicate delivery omitted {name}: {names:?}"
            );
        }
        // A limit is only safe when the scan itself carries the predicate, so
        // the limit applies after filtering (asserted above). The old admitted
        // wrapper hid the scan from DataFusion's FilterPushdown/LimitPushdown,
        // so it suppressed the child limit instead.
        assert!(
            scan.limit.is_none() || scan.file_source.filter().is_some(),
            "a cold child limit without its predicate could discard the first match"
        );
        for group in &scan.file_groups {
            for file in group.iter() {
                let location = file.object_meta.location.as_ref();
                let sealed = sealed_segment_id(location, cold)
                    .expect("a scanned cold file is one of the published sealed segments");
                ids.push(sealed.to_owned());
            }
        }
    }
    ids.sort();
    ids
}
async fn collect(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Vec<RecordBatch> {
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap()
}
async fn query_rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    rows(&ctx.sql(sql).await.unwrap().collect().await.unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla193_registered_provider_advertises_inexact() {
    let h = Fixture::new(false, true).await;
    let provider = h.ctx.table_provider("events").await.unwrap();
    let filters = [
        col("tenant_id").eq(lit(TENANT)),
        col("event_id").eq(lit("m500")),
        col("event_date").eq(lit(DAY)),
    ];
    assert_eq!(
        provider
            .supports_filters_pushdown(&filters.iter().collect::<Vec<_>>())
            .unwrap(),
        vec![TableProviderFilterPushDown::Inexact; 3],
        "the frozen table view must deliver nonvolatile pruning hints while retaining residuals"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla193_point_projects_eleven_fields_prunes_bloom_and_keeps_hot() {
    for (target, kind, expected_candidates) in [
        ("m500", "cold-target", 1),
        ("h700", "hot-target", 0),
        ("n550", "missing", 0),
    ] {
        let h = Fixture::new(false, true).await;
        let plan = h.plan(&point(target)).await;
        let planned_bloom_loads = h.bloom.miss_count();
        let result = collect(&h.ctx, Arc::clone(&plan)).await;
        println!(
            "FLA193 exact eleven-field row oracle target={target} rows={:?}",
            rows(&result)
        );
        if target == "n550" {
            assert!(rows(&result).is_empty());
        } else {
            assert_eq!(rows(&result), vec![output(target, kind, false)]);
            assert_eq!(
                result[0]
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                OUTPUT.split(',').collect::<Vec<_>>()
            );
        }
        assert!(
            has_residual(plan.as_ref()),
            "exact SQL residual must remain above inexact children"
        );
        // The residual no longer needs a FilterExec above the union: DataFusion
        // pushes the filter into each child that accepts it (the sealed scan's
        // predicate, FilterExec over the hot MemTable); `has_residual` above
        // still requires at least one exact residual somewhere.
        let ids = candidate_ids(
            plan.as_ref(),
            &h.cold,
            &["tenant_id", "event_id", "event_date"],
        );
        println!(
            "FLA193 managed point target={target} cold_candidates={ids:?} shared_bloom_loads={} expected={expected_candidates}",
            planned_bloom_loads
        );
        assert_eq!(
            ids.len(),
            expected_candidates,
            "Bloom-negative cold files must be absent from the typed candidate scan"
        );
        if expected_candidates != 0 {
            assert_eq!(ids, vec![h.cold[1].id.clone()]);
        }
        assert_eq!(
            planned_bloom_loads, 2,
            "both min/max-surviving candidates must actually consult shared Bloom files"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla193_residual_null_candidate_survivor_and_omitted_filter_projection() {
    let h = Fixture::new(false, true).await;
    for (sql, expected, candidates, expected_columns) in [
        (format!("SELECT event_id FROM events WHERE event_id = 'q600' AND user_id IS NULL AND event_date = '{DAY}' LIMIT 1"), vec![vec!["q600".to_owned()]], 1, vec!["event_id", "event_date", "user_id"]),
        ("SELECT event_id FROM events WHERE event_id = 'm500' AND event_type = 'no-match' LIMIT 1".to_owned(), vec![], 1, vec!["event_id", "event_type"]),
        ("SELECT event_id FROM events WHERE strpos(page_url, '/never') > 0 LIMIT 1".to_owned(), vec![], 2, vec!["page_url"]),
    ] {
        let plan = h.plan(&sql).await;
        assert!(has_residual(plan.as_ref()));
        assert_eq!(candidate_ids(plan.as_ref(), &h.cold, &expected_columns).len(), candidates);
        assert_eq!(rows(&collect(&h.ctx, plan).await), expected);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla193_empty_hot_and_direct_filtered_limit_keep_late_cold_match() {
    let h = Fixture::new(false, false).await;
    let provider = h.ctx.table_provider("events").await.unwrap();
    let filters = [
        col("event_id").eq(lit("m500")),
        col("event_date").eq(lit(DAY)),
    ];
    let plan = provider
        .scan(&h.ctx.state(), None, &filters, Some(1))
        .await
        .unwrap();
    // No optimizer has run, so the scan carries no predicate yet: the caller
    // filters its rows. It must then not stop at the limit.
    let mut scans = Vec::new();
    cold_scans(plan.as_ref(), &mut scans);
    assert!(!scans.is_empty());
    let mut ids = Vec::new();
    for scan in scans {
        assert_eq!(scan.limit, None, "a limit would apply before the filter");
        for file in scan.file_groups.iter().flat_map(|group| group.iter()) {
            let location = file.object_meta.location.as_ref();
            ids.push(sealed_segment_id(location, &h.cold).unwrap().to_owned());
        }
    }
    assert_eq!(ids, vec![h.cold[1].id.clone()]);
    let plan = h.plan(&point("m500")).await;
    assert_eq!(
        rows(&collect(&h.ctx, plan).await),
        vec![output("m500", "cold-target", false)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla193_aliases_append_invalidation_and_flush_keep_one_view() {
    let h = Fixture::new(false, true).await;
    // The plan captures the published snapshot when it is built. A writer batch
    // that lands afterwards is invisible to that plan.
    let old = h.plan(&point("m500")).await;
    h.source
        .append(batch(&[("h700", "hot-replacement", false)]), 3)
        .unwrap();
    h.source.invalidate_row(1).unwrap();
    bitmap_registry::register_bitmap(
        &h.bitmaps,
        "events",
        &h.cold[1].id,
        [0, 2, 3].into_iter().collect(),
    )
    .unwrap();
    h.provider.publish_current("events").unwrap();
    assert_eq!(
        rows(&collect(&h.ctx, old).await),
        vec![output("m500", "cold-target", false)]
    );
    // One statement resolves each table reference once, so both aliases of the
    // self-join read the same frozen snapshot (the hot replacement row).
    let aliases = "SELECT a.event_type,b.event_type FROM events a CROSS JOIN events b WHERE a.event_id = 'h700' AND b.event_id = 'h700'";
    assert_eq!(
        rows(&h.ctx.sql(aliases).await.unwrap().collect().await.unwrap()),
        vec![vec!["hot-replacement", "hot-replacement"]],
        "both aliases of one statement read the published view"
    );
    // Seal the mutable rows: a statement planned afterwards sees the sealed
    // segment and no hot row.
    let (captured, offset) = h.source.freeze_capture().unwrap();
    let bloom_columns = bloom_config();
    let metadata = common::seal_with(
        &h.sink,
        common::SealSpec::new(
            h.tmp.path(),
            "events",
            schema(),
            captured.to_vec(),
            0,
            offset,
        )
        .write_config(SegmentWriteConfig {
            bloom_filter_columns: Some(&bloom_columns),
            ..SegmentWriteConfig::default()
        }),
    )
    .await;
    {
        bitmap_registry::register_bitmap(
            &h.bitmaps,
            "events",
            &metadata.id,
            (0..u32::try_from(metadata.row_count).unwrap()).collect(),
        )
        .unwrap();
        let mut catalog = h.catalog.write().unwrap();
        catalog.add_segment("events", metadata).unwrap();
    }
    let retired_rows = h.source.num_rows();
    h.provider
        .publish_sealed(&h.catalog, "events", &h.source)
        .unwrap();
    // The sealed snapshot no longer lists the mutable source; the segment keeps
    // the rows it committed.
    assert_eq!(h.source.num_rows(), retired_rows);
    assert!(query_rows(&h.ctx, &point("m500")).await.is_empty());
    assert_eq!(
        query_rows(&h.ctx, &point("h700")).await,
        vec![output("h700", "hot-replacement", false)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla193_remote_point_uses_bloom_candidates_and_shared_range_reader() {
    let h = Fixture::new(true, true).await;
    let plan = h.plan(&point("m500")).await;
    let planned_bloom_loads = h.bloom.miss_count();
    let result = collect(&h.ctx, Arc::clone(&plan)).await;
    let actual = rows(&result);
    let reads = h.io.as_ref().unwrap().ranged_reads();
    println!(
        "FLA193 remote exact eleven-field row oracle rows={actual:?} shared_raw_reads={reads:?}"
    );
    assert_eq!(actual, vec![output("m500", "cold-target", false)]);
    assert_eq!(
        candidate_ids(
            plan.as_ref(),
            &h.cold,
            &["tenant_id", "event_id", "event_date"]
        ),
        vec![h.cold[1].id.clone()]
    );
    // Remote Bloom columns are kept in the Bloom LRU, but reading one is not a
    // local disk load, so it is not counted as one. Actual remote pruning is proved by the
    // fixture's Bloom/statistics witnesses, typed candidate, and ranged IO below.
    assert_eq!(
        planned_bloom_loads, 0,
        "remote Bloom pruning must not be mistaken for local-LRU disk loads"
    );

    assert!(!reads.is_empty(), "real object-store reader must run");
    assert!(
        reads.iter().any(|(_, range)| *range),
        "shared Parquet reader must issue actual ranged object reads"
    );

    // The Bloom-negative candidate must never reach shared raw object IO.
    //
    // "IO" here means row DATA, not the Bloom probe. Plan-time pruning has to
    // touch a candidate object to prove it absent — it reads the footer and the
    // bitset, which is what makes plan-time pruning never free. Those probe reads
    // became visible to this store when plan-time reads started resolving the
    // session's object store (FLA-198 seam C); before that they went through a
    // separate store and this wrapper could not see them, so the old assertion
    // only passed because the probe was invisible.
    //
    // So assert the real intent: the candidate is probed (footer/bloom reads
    // happen) and no row data is ever read from it.
    let classified = h.io.as_ref().unwrap().classified_reads();
    let cold_id = &h.cold[0].id;

    // Every read of the candidate must be classified, so the checks below cannot
    // be satisfied by a read that escaped classification. The store resolves every
    // `GetRange` form (and a full-object get) against the recorded layout, so the
    // counts must agree exactly. A data file's name is Iceberg's write id, not the
    // segment id, so each object key is resolved through the published sealed set.
    let candidate_read_paths = reads
        .iter()
        .filter(|(path, _)| sealed_segment_id(path, &h.cold) == Some(cold_id.as_str()))
        .count();
    let candidate_classified = classified
        .iter()
        .filter(|read| sealed_segment_id(&read.object, &h.cold) == Some(cold_id.as_str()))
        .count();
    assert_eq!(
        candidate_read_paths, candidate_classified,
        "every read of the Bloom-negative candidate must be classified, or the \
         no-row-data check could be bypassed"
    );
    let candidate_reads: Vec<_> = classified
        .iter()
        .filter(|read| sealed_segment_id(&read.object, &h.cold) == Some(cold_id.as_str()))
        .collect();
    assert!(
        !candidate_reads.is_empty(),
        "FLA-198: plan-time pruning must probe the Bloom-negative candidate \
         ({cold_id}) to exclude it; the counting store saw no reads for it"
    );
    assert!(
        candidate_reads
            .iter()
            .all(|read| read.kind != common::ReadKind::Data),
        "FLA-198: the Bloom-negative candidate must never reach shared raw row data. \
         Every read on {cold_id} must be a footer or Bloom probe; got {:?}",
        candidate_reads
    );
    assert!(
        candidate_reads
            .iter()
            .any(|read| read.kind == common::ReadKind::Bloom),
        "FLA-198: the candidate must be excluded by its Bloom bitsets, so at least \
         one classified read on {cold_id} must be a Bloom probe; got {:?}",
        candidate_reads
    );
    // The survivor is read for real: row data reads must exist somewhere, so a
    // zero above cannot come from classification silently dropping everything.
    assert!(
        classified
            .iter()
            .any(|read| read.kind == common::ReadKind::Data),
        "the surviving candidate must still be read for row data, so the \
         classification above is meaningful: {classified:?}"
    );
}
