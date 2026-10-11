// SPDX-License-Identifier: Apache-2.0
//! Real independent-process reader and retirement tests. See docs/reader-lifetime-e2e.md.
use anyhow::{Context, Result, ensure};
use datafusion::arrow::{
    array::{ArrayRef, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema as ArrowSchema},
    record_batch::RecordBatch,
};
use futures::TryStreamExt;
use iceberg::{
    Catalog, CatalogBuilder, NamespaceIdent, TableIdent, TableUpdate,
    spec::{Snapshot, SnapshotReference, SnapshotRetention},
};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use object_store::ObjectStoreExt;
use rust_olap::{
    iceberg_sink::{
        IcebergSink, IcebergSinkConfig, OffsetWatermark, SegmentCommit, SegmentWriteConfig,
    },
    managed_query::ManagedQuery,
    object_storage::{ObjectStorageConfig, build_object_store},
    read_lifetime::{ReadLifetimeError, ReaderPolicy},
    read_replica::{ReadReplicaConfig, build_engine},
    reader_retirement::{RetirementCatalog, RetirementRoot, RetirementState},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use testcontainers::{
    GenericImage, ImageExt,
    core::{ContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::process::{Child, Command};
const MINIO_IMAGE: &str = "minio/minio";
const MINIO_TAG: &str = "RELEASE.2025-05-24T17-08-30Z";
const REST_IMAGE: &str = "apache/iceberg-rest-fixture";
const REST_TAG: &str = "1.10.1";
const ACCESS_KEY: &str = "admin";
const SECRET_KEY: &str = "password";
const REGION: &str = "us-east-1";
const BUCKET: &str = "warehouse";
const NAMESPACE: &str = "flaredb";
const QUERY_MS: u64 = 5000;
const HOLD_MS: u64 = 16000;
// The independent process fixture performs several remote warm-up phases before
// suspension. Keep one finite original token and the full production hold.
const INDEPENDENT_QUERY_MS: u64 = 30_000;
const INDEPENDENT_HOLD_MS: u64 = 3 * INDEPENDENT_QUERY_MS + 1000;
const INDEPENDENT_PROTOCOL_MS: u64 = INDEPENDENT_HOLD_MS + INDEPENDENT_QUERY_MS + 30_000;
#[derive(Serialize, Deserialize)]
struct Connection {
    rest_uri: String,
    endpoint: String,
    directory: PathBuf,
    expired: bool,
    expected_sum: i64,
    upsert: bool,
}
impl Connection {
    fn object_config(&self) -> ObjectStorageConfig {
        ObjectStorageConfig {
            endpoint: self.endpoint.clone(),
            bucket: BUCKET.into(),
            access_key_id: ACCESS_KEY.into(),
            secret_access_key: SECRET_KEY.into(),
            region: REGION.into(),
            allow_http: true,
        }
    }
    fn sink_config(&self) -> IcebergSinkConfig {
        IcebergSinkConfig {
            catalog_name: "owned".into(),
            uri: self.rest_uri.clone(),
            warehouse: format!("s3://{BUCKET}/wh"),
            namespace: NAMESPACE.into(),
            object_store: self.object_config(),
        }
    }
}
fn schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("country", DataType::Utf8, true),
        Field::new("device", DataType::Utf8, true),
        Field::new("duration_ms", DataType::Int64, true),
    ]))
}
fn batch(scale: i64) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from(vec!["US", "DE", "US"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["ios", "web", "ios"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![10 * scale, 20 * scale, 30 * scale])) as ArrayRef,
        ],
    )
    .unwrap()
}
async fn commit(sink: &IcebergSink, table: &str, scale: i64) -> Result<()> {
    let watermark = OffsetWatermark::new("events", vec![(0, scale)]);
    let segment_id = format!("{table}__p0__o{scale}");
    sink.commit_segment(SegmentCommit {
        table,
        arrow_schema: &schema(),
        batches: &[batch(scale)],
        segment_id: &segment_id,
        watermark: &watermark,
        schema_id: 0,
        write_config: SegmentWriteConfig::default(),
    })
    .await?;
    Ok(())
}
fn ident(table: &str) -> TableIdent {
    TableIdent::new(NamespaceIdent::new(NAMESPACE.into()), table.into())
}
async fn wait_for(path: &Path) -> Result<()> {
    tokio::time::timeout(Duration::from_millis(INDEPENDENT_PROTOCOL_MS), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("child protocol timed out")?;
    Ok(())
}
async fn wait_for_reader(path: &Path, child: &mut Child) -> Result<()> {
    tokio::time::timeout(Duration::from_millis(INDEPENDENT_PROTOCOL_MS), async {
        while !path.exists() {
            if let Some(status) = child.try_wait()? {
                anyhow::bail!(
                    "reader exited with {status} before marker {}",
                    path.display()
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .with_context(|| format!("reader protocol timed out waiting for {}", path.display()))??;
    Ok(())
}

async fn signal(child: &Child, signal: &str) -> Result<()> {
    ensure!(
        Command::new("kill")
            .args([
                signal,
                &child
                    .id()
                    .context("reader exited before signal")?
                    .to_string()
            ])
            .status()
            .await?
            .success(),
        "signal delivery failed"
    );
    Ok(())
}
fn spawn_reader(connection: &Connection) -> Result<Child> {
    let path = connection.directory.join("connection.json");
    std::fs::write(&path, serde_json::to_vec(connection)?)?;
    Ok(Command::new(std::env::current_exe()?)
        .args(["--exact", "reader_child", "--ignored", "--nocapture"])
        .env("FLA143_CHILD_CONNECTION", path)
        .kill_on_drop(true)
        .spawn()?)
}
async fn run_writer_child(
    connection: &Connection,
    journal: &Path,
    descriptor: &RetirementRoot,
    current: bool,
) -> Result<()> {
    let connection_path = connection.directory.join("writer-connection.json");
    let descriptor_path = connection.directory.join("writer-root.json");
    std::fs::write(&connection_path, serde_json::to_vec(connection)?)?;
    std::fs::write(&descriptor_path, serde_json::to_vec(descriptor)?)?;
    let status = Command::new(std::env::current_exe()?)
        .args(["--exact", "writer_child", "--ignored", "--nocapture"])
        .env("FLA143_WRITER_CONNECTION", connection_path)
        .env("FLA143_WRITER_ROOT", descriptor_path)
        .env("FLA143_WRITER_JOURNAL", journal)
        .env(
            "FLA143_WRITER_EXPECT_CURRENT",
            if current { "true" } else { "false" },
        )
        .kill_on_drop(true)
        .status()
        .await?;
    ensure!(status.success(), "independent writer failed");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writer subprocess entry point; launched by the acceptance fixture"]
async fn writer_child() -> Result<()> {
    let connection: Connection =
        serde_json::from_slice(&std::fs::read(std::env::var("FLA143_WRITER_CONNECTION")?)?)?;
    let descriptor: RetirementRoot =
        serde_json::from_slice(&std::fs::read(std::env::var("FLA143_WRITER_ROOT")?)?)?;
    let journal = PathBuf::from(std::env::var("FLA143_WRITER_JOURNAL")?);
    let expected_current = std::env::var("FLA143_WRITER_EXPECT_CURRENT")? == "true";
    let policy = ReaderPolicy::new(
        "independent-process-policy".into(),
        INDEPENDENT_QUERY_MS,
        INDEPENDENT_HOLD_MS,
    )?;
    let sink = Arc::new(
        IcebergSink::connect(&connection.sink_config())
            .await?
            .with_reader_policy(policy.clone())?,
    );
    let authority = rust_olap::owned_retirement::OwnedRetirementAuthority {
        sink,
        policy: policy.clone(),
    };
    tokio::task::spawn_blocking(move || -> Result<()> {
        use rust_olap::reader_retirement::RetirementAuthority;
        let mut gate = RetirementCatalog::open(&journal, policy, true)?;
        let native = rust_olap::catalog::Catalog::load(&journal)?;
        let _maintenance = authority.maintenance_guard()?;
        let observation = authority.observe(&descriptor, &native)?;
        assert_eq!(observation.current, expected_current);
        let mut deletion_attempts = 0;
        assert_eq!(
            gate.collect(&descriptor.root_id, 16, &observation, |_| {
                deletion_attempts += 1;
                Ok(())
            })?,
            0
        );
        assert_eq!(deletion_attempts, 0, "restart must wait a full new H");
        Ok(())
    })
    .await??;
    Ok(())
}

struct CompletionBarrier {
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}
#[derive(Clone)]
struct RangeProxy {
    endpoint: String,
    catalog_barrier: Arc<std::sync::Mutex<Option<Arc<CompletionBarrier>>>>,
    range_barrier: Arc<std::sync::Mutex<Option<Arc<CompletionBarrier>>>>,
    requests: Arc<tokio::sync::Mutex<Vec<String>>>,
}
async fn proxy_request(
    axum::extract::State(proxy): axum::extract::State<RangeProxy>,
    request: axum::extract::Request,
) -> Result<axum::response::Response, axum::http::StatusCode> {
    let (parts, body) = request.into_parts();
    if parts.uri.path() == "/__fla143_ranges" {
        let body = serde_json::to_vec(&*proxy.requests.lock().await)
            .map_err(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR)?;
        return Ok(axum::response::Response::new(axum::body::Body::from(body)));
    }
    if parts.method == axum::http::Method::GET
        && parts.headers.contains_key(axum::http::header::RANGE)
    {
        proxy
            .requests
            .lock()
            .await
            .push(parts.uri.path().to_owned());
    }
    let bytes = axum::body::to_bytes(body, 1024 * 1024)
        .await
        .map_err(|_| axum::http::StatusCode::BAD_GATEWAY)?;
    let response = reqwest::Client::new()
        .request(
            parts.method.clone(),
            format!("{}{}", proxy.endpoint, parts.uri),
        )
        .headers(parts.headers)
        .body(bytes)
        .send()
        .await
        .map_err(|_| axum::http::StatusCode::BAD_GATEWAY)?;
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response
        .bytes()
        .await
        .map_err(|_| axum::http::StatusCode::BAD_GATEWAY)?;
    if parts.method == axum::http::Method::GET && parts.uri.path().ends_with("/tables/events") {
        let barrier = proxy.catalog_barrier.lock().unwrap().clone();
        if let Some(barrier) = barrier {
            // The authoritative backend has completed load_table. Hold its
            // immutable response while a real commit changes the pointer.
            barrier.entered.notify_one();
            barrier.resume.notified().await;
        }
    }
    if parts.method == axum::http::Method::GET
        && parts.uri.path().ends_with("fla143-expired-missing")
    {
        let barrier = proxy.range_barrier.lock().unwrap().clone();
        if let Some(barrier) = barrier {
            barrier.entered.notify_one();
            barrier.resume.notified().await;
        }
    }
    let mut response = axum::response::Response::new(axum::body::Body::from(bytes));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    Ok(response)
}
/// Cancel fixture tasks on every exit path, including assertion failures.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);
impl<T> AbortOnDrop<T> {
    fn abort(&self) {
        self.0.abort();
    }
    fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}
impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
impl<T> std::future::Future for AbortOnDrop<T> {
    type Output = std::result::Result<T, tokio::task::JoinError>;
    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::future::Future::poll(std::pin::Pin::new(&mut self.get_mut().0), cx)
    }
}

async fn range_proxy(endpoint: String) -> Result<(String, RangeProxy, AbortOnDrop<()>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("http://{}", listener.local_addr()?);
    let proxy = RangeProxy {
        endpoint,
        catalog_barrier: Arc::new(std::sync::Mutex::new(None)),
        range_barrier: Arc::new(std::sync::Mutex::new(None)),
        requests: Arc::new(tokio::sync::Mutex::new(Vec::new())),
    };
    let router = axum::Router::new()
        .fallback(proxy_request)
        .with_state(proxy.clone());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    Ok((uri, proxy, AbortOnDrop(task)))
}
async fn update(env: &IcebergTestEnv, updates: Vec<TableUpdate>) -> Result<()> {
    let response = reqwest::Client::new()
        .post(format!(
            "{}/v1/namespaces/{NAMESPACE}/tables/events",
            env.rest_uri
        ))
        .json(&serde_json::json!({"requirements":[],"updates":updates}))
        .send()
        .await?;
    ensure!(
        response.status().is_success(),
        "fixture TableCommit failed: {}",
        response.text().await?
    );
    Ok(())
}
async fn replace(
    env: &IcebergTestEnv,
    source: &str,
    policy: &ReaderPolicy,
) -> Result<(iceberg::table::Table, Vec<String>)> {
    let catalog = env.read_catalog().await;
    let previous = catalog.load_table(&ident("events")).await?;
    let source_table = catalog.load_table(&ident(source)).await?;
    let old = previous
        .metadata()
        .current_snapshot()
        .context("previous snapshot missing")?;
    let incoming = source_table
        .metadata()
        .current_snapshot()
        .context("replacement snapshot missing")?;
    let snapshot = Snapshot::builder()
        .with_snapshot_id(incoming.snapshot_id())
        .with_parent_snapshot_id(Some(old.snapshot_id()))
        .with_sequence_number(old.sequence_number() + 1)
        .with_timestamp_ms(incoming.timestamp_ms())
        .with_manifest_list(incoming.manifest_list())
        .with_summary(incoming.summary().clone())
        .build();
    let files = previous
        .scan()
        .build()?
        .plan_files()
        .await?
        .map_ok(|task| task.data_file_path().to_owned())
        .try_collect::<Vec<_>>()
        .await?;
    update(
        env,
        vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: "main".into(),
                reference: SnapshotReference::new(
                    incoming.snapshot_id(),
                    SnapshotRetention::branch(None, None, None),
                ),
            },
            TableUpdate::SetProperties {
                updates: policy.to_properties(),
            },
        ],
    )
    .await?;
    catalog.drop_table(&ident(source)).await?;
    Ok((previous, files))
}
fn root(
    table: &iceberg::table::Table,
    files: Vec<String>,
    policy: &ReaderPolicy,
) -> RetirementRoot {
    let snapshot = table.metadata().current_snapshot().unwrap();
    RetirementRoot {
        root_id: format!("snapshot-{}", snapshot.snapshot_id()),
        table_uuid: table.metadata().uuid().to_string(),
        authority: "fixture-linearizable-rest".into(),
        identity: snapshot.manifest_list().into(),
        policy_id: policy.policy_id.clone(),
        objects: files,
        state: RetirementState::Prepared,
        next_object: 0,
        retained_bytes: 0,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MinIO and shared REST catalog containers; run dedicated acceptance command"]
async fn independent_reader_replacement_and_sigstop_expiry() -> Result<()> {
    scenario(false).await?;
    scenario(true).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MinIO and shared REST catalog containers"]
async fn load_table_completion_barrier_retains_selected_snapshot() -> Result<()> {
    let env = IcebergTestEnv::start("catalog-admission-barrier").await;
    let policy = ReaderPolicy::new("catalog-barrier-policy".into(), QUERY_MS, HOLD_MS)?;
    let sink = IcebergSink::connect(&env.sink_config())
        .await?
        .with_reader_policy(policy.clone())?;
    commit(&sink, "events", 1).await?;
    commit(&sink, "replacement", 10).await?;
    let before = env
        .read_catalog()
        .await
        .load_table(&ident("events"))
        .await?;
    let (rest_uri, proxy, proxy_task) = range_proxy(env.rest_uri.clone()).await?;
    let barrier = Arc::new(CompletionBarrier {
        entered: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
    });
    *proxy.catalog_barrier.lock().unwrap() = Some(Arc::clone(&barrier));
    let directory = tempfile::tempdir()?;
    let connection = Connection {
        rest_uri: rest_uri.clone(),
        endpoint: env.object_store_config.endpoint.clone(),
        directory: directory.path().into(),
        expired: false,
        expected_sum: 60,
        upsert: false,
    };
    let selected = AbortOnDrop(tokio::spawn(async move {
        let catalog = connect_catalog(&connection).await;
        catalog.load_table(&ident("events")).await
    }));
    tokio::time::timeout(Duration::from_secs(30), barrier.entered.notified())
        .await
        .context("timed out waiting for selected catalog response barrier")?;
    assert!(!selected.is_finished());
    replace(&env, "replacement", &policy).await?;
    let after = env
        .read_catalog()
        .await
        .load_table(&ident("events"))
        .await?;
    assert_ne!(
        after.metadata().current_snapshot_id(),
        before.metadata().current_snapshot_id()
    );
    barrier.resume.notify_one();
    let selected = selected.await??;
    assert_eq!(
        selected.metadata().current_snapshot_id(),
        before.metadata().current_snapshot_id(),
        "catalog response selected before publication must remain immutable"
    );
    assert_ne!(
        selected.metadata().current_snapshot_id(),
        after.metadata().current_snapshot_id()
    );
    let selected_files = selected
        .scan()
        .build()?
        .plan_files()
        .await?
        .map_ok(|task| task.data_file_path().to_owned())
        .try_collect::<Vec<_>>()
        .await?;
    let old_files = before
        .scan()
        .build()?
        .plan_files()
        .await?
        .map_ok(|task| task.data_file_path().to_owned())
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(selected_files, old_files);
    // Exercise the completion seam against a real MinIO ranged GET too:
    // hold the authoritative 404 before delivering it to bounded storage.
    #[derive(Debug)]
    struct SeamClock(std::sync::atomic::AtomicU64);
    impl rust_olap::read_lifetime::ReaderClock for SeamClock {
        fn now_ns(&self) -> std::result::Result<u64, ReadLifetimeError> {
            Ok(self.0.load(std::sync::atomic::Ordering::SeqCst))
        }
    }
    let (object_endpoint, object_proxy, object_task) =
        range_proxy(env.object_store_config.endpoint.clone()).await?;
    let range_barrier = Arc::new(CompletionBarrier {
        entered: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
    });
    *object_proxy.range_barrier.lock().unwrap() = Some(Arc::clone(&range_barrier));
    let mut object_config = env.object_store_config.clone();
    object_config.endpoint = object_endpoint;
    let seam_clock = Arc::new(SeamClock(std::sync::atomic::AtomicU64::new(0)));
    let token = rust_olap::read_lifetime::ReadLifetime::with_clock(
        Duration::from_secs(10),
        seam_clock.clone(),
    )?;
    let bounded_store = Arc::new(rust_olap::deadline_storage::DeadlineObjectStore::new(
        build_object_store(&object_config)?,
        token,
    ));
    let dispatched_store = Arc::clone(&bounded_store);
    let dispatched = AbortOnDrop(tokio::spawn(async move {
        object_store::ObjectStore::get_ranges(
            dispatched_store.as_ref(),
            &object_store::path::Path::from("fla143-expired-missing"),
            &[0..8],
        )
        .await
    }));
    tokio::time::timeout(Duration::from_secs(30), range_barrier.entered.notified())
        .await
        .context("timed out waiting for real ranged GET completion barrier")?;
    seam_clock
        .0
        .store(10_000_000_000, std::sync::atomic::Ordering::SeqCst);
    range_barrier.resume.notify_one();
    let late = dispatched.await?.unwrap_err();
    match late {
        object_store::Error::Generic { source, .. } => assert_eq!(
            source.downcast_ref::<ReadLifetimeError>(),
            Some(&ReadLifetimeError::DeadlineExceeded)
        ),
        error => anyhow::bail!("late real MinIO 404 escaped: {error}"),
    }
    let range_count = object_proxy.requests.lock().await.len();
    assert!(range_count > 0, "real MinIO ranged GET missing");
    assert!(
        object_store::ObjectStore::get_ranges(
            bounded_store.as_ref(),
            &object_store::path::Path::from("next"),
            &[0..8]
        )
        .await
        .is_err()
    );
    assert_eq!(
        object_proxy.requests.lock().await.len(),
        range_count,
        "expired token dispatched another remote range"
    );
    object_task.abort();
    // Deadline includes the owned fresh catalog load during ManagedQuery.begin.
    *proxy.catalog_barrier.lock().unwrap() = None;
    let connection = Connection {
        rest_uri: rest_uri.clone(),
        endpoint: env.object_store_config.endpoint.clone(),
        directory: directory.path().into(),
        expired: false,
        expected_sum: 600,
        upsert: false,
    };
    let proxied_sink = Arc::new(
        IcebergSink::connect(&connection.sink_config())
            .await?
            .with_reader_policy(policy.clone())?,
    );
    let engine_directory = tempfile::tempdir()?;
    let replica_config = ReadReplicaConfig {
        index_cache_bytes: 1024 * 1024,
        inverted_cache_bytes: 0,
        bloom_cache_bytes: 0,
        range_cache_bytes: 0,
        column_cache_bytes: 8 * 1024 * 1024,
        memory_limit_bytes: 32 * 1024 * 1024,
        index_prefix: "indexes".into(),
    };
    let engine = build_engine(
        &proxied_sink,
        &Arc::new(env.object_store_config.clone()),
        engine_directory.path(),
        &replica_config,
    )
    .await?;
    let admission_barrier = Arc::new(CompletionBarrier {
        entered: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
    });
    *proxy.catalog_barrier.lock().unwrap() = Some(Arc::clone(&admission_barrier));
    let query = ManagedQuery::begin(&engine.ctx, Some(Duration::from_millis(QUERY_MS))).await?;
    let original_lifetime = Arc::clone(&query.lifetime);
    let mut delayed = AbortOnDrop(tokio::spawn(async move {
        query.sql("SELECT SUM(duration_ms) FROM events").await?;
        Ok::<_, anyhow::Error>(query)
    }));
    tokio::select! {
        result = &mut delayed => {
            *proxy.catalog_barrier.lock().unwrap() = None;
            match result.context("managed admission task failed before entering catalog barrier")? {
                Ok(_) => anyhow::bail!("managed admission completed without entering catalog barrier"),
                Err(error) => return Err(error.context(
                    "managed admission failed before entering catalog barrier"
                )),
            }
        }
        entered = tokio::time::timeout(
            Duration::from_secs(30), admission_barrier.entered.notified()
        ) => {
            entered.context("timed out waiting for managed catalog admission barrier")?;
        }
    }
    let expiry = original_lifetime
        .run(std::future::pending::<()>())
        .await
        .expect_err("held catalog response must exhaust the original admission token");
    assert_eq!(expiry, ReadLifetimeError::DeadlineExceeded);
    admission_barrier.resume.notify_one();
    let error = match delayed.await? {
        Ok(_) => anyhow::bail!("expired catalog admission returned a usable query"),
        Err(error) => error,
    };
    ensure!(
        error
            .chain()
            .any(|error| error.downcast_ref::<ReadLifetimeError>()
                == Some(&ReadLifetimeError::DeadlineExceeded)),
        "delayed load was not terminal deadline: {error:#}"
    );
    *proxy.catalog_barrier.lock().unwrap() = None;
    update(
        &env,
        vec![TableUpdate::SetProperties {
            updates: HashMap::from([("history.expire.max-snapshot-age-ms".into(), "1".into())]),
        }],
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let aged_current = env
        .read_catalog()
        .await
        .load_table(&ident("events"))
        .await?;
    assert!(
        chrono::Utc::now().timestamp_millis()
            - aged_current
                .metadata()
                .current_snapshot()
                .unwrap()
                .timestamp_ms()
            > 1
    );
    let current_query = ManagedQuery::begin(&engine.ctx, Some(Duration::from_secs(5))).await?;
    let current_rows = current_query
        .collect("SELECT SUM(duration_ms) FROM events")
        .await?;
    assert_eq!(
        current_rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        600,
        "aged CURRENT must still admit with finite lifetime"
    );
    proxy_task.abort();
    Ok(())
}

async fn publish_remote_equality_delete(env: &IcebergTestEnv) -> Result<(String, String, String)> {
    use iceberg::spec::{
        DataFileFormat, ManifestListWriter, ManifestWriterBuilder, Operation, Summary,
    };
    use iceberg::writer::base_writer::equality_delete_writer::{
        EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
    };
    use iceberg::writer::file_writer::{
        ParquetWriterBuilder,
        location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
        rolling_writer::RollingFileWriterBuilder,
    };
    use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
    let table = env
        .read_catalog()
        .await
        .load_table(&ident("events"))
        .await?;
    let old = table
        .metadata()
        .current_snapshot()
        .context("delete fixture snapshot")?;
    let snapshot_id = old
        .snapshot_id()
        .checked_add(1)
        .context("snapshot id overflow")?;
    let sequence = old.sequence_number() + 1;
    let iceberg_schema = Arc::clone(table.metadata().current_schema());
    let equality_id = iceberg_schema
        .field_by_name("country")
        .context("delete PK field absent")?
        .id;
    let equality = EqualityDeleteWriterConfig::new(vec![equality_id], iceberg_schema.clone())?;
    let delete_schema =
        iceberg::arrow::arrow_schema_to_schema(equality.projected_arrow_schema_ref())?;
    let directory = format!("s3://{BUCKET}/delete-fixture/{snapshot_id}");
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(
            parquet::file::properties::WriterProperties::builder().build(),
            Arc::new(delete_schema),
        ),
        table.file_io().clone(),
        DefaultLocationGenerator::with_data_location(directory.clone()),
        DefaultFileNameGenerator::new("equality-delete".into(), None, DataFileFormat::Parquet),
    );
    let mut writer = EqualityDeleteFileWriterBuilder::new(rolling, equality)
        .build(None)
        .await?;
    let arrow_schema = Arc::new(ArrowSchema::try_from(iceberg_schema.as_ref())?);
    writer
        .write(RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(StringArray::from(vec!["US"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["ios"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10])) as ArrayRef,
            ],
        )?)
        .await?;
    let delete_file = writer
        .close()
        .await?
        .into_iter()
        .next()
        .context("delete writer returned no file")?;
    let delete_url = delete_file.file_path().to_owned();
    let manifest_url = format!("{directory}/delete-manifest.avro");
    let mut delete_manifest = ManifestWriterBuilder::new(
        table.file_io().new_output(&manifest_url)?,
        Some(snapshot_id),
        iceberg_schema,
        table.metadata().default_partition_spec().as_ref().clone(),
    )
    .build_v2_deletes();
    delete_manifest.add_file(delete_file, sequence)?;
    let delete_manifest = delete_manifest.write_manifest_file().await?;
    let mut manifests = table
        .manifest_list_reader(old)
        .load()
        .await?
        .consume_entries()
        .into_iter()
        .collect::<Vec<_>>();
    manifests.push(delete_manifest);
    let list_url = format!("{directory}/manifest-list.avro");
    let mut list = ManifestListWriter::v2(
        table.file_io().new_output(&list_url)?.writer().await?,
        snapshot_id,
        Some(old.snapshot_id()),
        sequence,
    );
    list.add_manifests(manifests.into_iter())?;
    list.close().await?;
    let snapshot = Snapshot::builder()
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(Some(old.snapshot_id()))
        .with_sequence_number(sequence)
        .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
        .with_schema_id(table.metadata().current_schema_id())
        .with_manifest_list(&list_url)
        .with_summary(Summary {
            operation: Operation::Delete,
            additional_properties: HashMap::new(),
        })
        .build();
    update(
        env,
        vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: "main".into(),
                reference: SnapshotReference::new(
                    snapshot_id,
                    SnapshotRetention::branch(None, None, None),
                ),
            },
        ],
    )
    .await?;
    Ok((delete_url, manifest_url, list_url))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MinIO and REST catalog; genuine remote equality delete fixture"]
async fn remote_delete_snapshot_lifetime_and_retained_graph() -> Result<()> {
    let env = IcebergTestEnv::start("remote-delete-lifetime").await;
    let policy = ReaderPolicy::new("delete-fixture-policy".into(), QUERY_MS, HOLD_MS)?;
    let sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await?
            .with_reader_policy(policy.clone())?,
    );
    commit(&sink, "events", 1).await?;
    commit(&sink, "replacement", 100).await?;
    let index_config = rust_olap::star_tree::config::StarTreeConfig {
        dimensions_split_order: vec!["country".into()],
        metric_aggregations: vec![rust_olap::star_tree::config::MetricAggregation {
            column: "duration_ms".into(),
            functions: vec![rust_olap::star_tree::config::AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    };
    sink.set_table_star_tree_config("events", &index_config)
        .await?;
    build_index(&env, &index_config).await?;
    let predelete_table = env
        .read_catalog()
        .await
        .load_table(&ident("events"))
        .await?;
    let predelete_index = rust_olap::iceberg_startree::build::artifact_key(
        "indexes",
        rust_olap::iceberg_sink::OWNED_CATALOG_NAME,
        NAMESPACE,
        "events",
        predelete_table.metadata().current_snapshot_id().unwrap(),
    );
    build_object_store(&env.object_store_config)?
        .head(&object_store::path::Path::from(predelete_index))
        .await?;

    let catalog =
        iceberg_datafusion::IcebergCatalogProvider::try_new(Arc::new(env.read_catalog().await))
            .await?;
    let ctx = datafusion::prelude::SessionContext::new();
    ctx.register_catalog("fixture", Arc::new(catalog));
    let sql = format!(
        "SELECT country, duration_ms FROM fixture.{NAMESPACE}.events ORDER BY country, duration_ms"
    );
    let before = ManagedQuery::begin(&ctx, Some(Duration::from_secs(2))).await?;
    let before_plan = before.plan(before.sql(&sql).await?).await?;
    let (delete_url, delete_manifest, delete_list) = publish_remote_equality_delete(&env).await?;
    let deleted_table = env
        .read_catalog()
        .await
        .load_table(&ident("events"))
        .await?;
    let deleted_id = deleted_table
        .metadata()
        .current_snapshot_id()
        .context("delete snapshot id")?;
    let deleted_metadata = deleted_table.metadata_location_result()?.to_owned();
    let original_rows = before
        .lifetime
        .run(datafusion::physical_plan::collect(
            before_plan,
            before.ctx.task_ctx(),
        ))
        .await??;
    assert_eq!(
        original_rows
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        3,
        "pre-delete admission changed membership"
    );
    let after = ManagedQuery::begin(&ctx, Some(Duration::from_secs(2))).await?;
    let after_rows = after.collect(&sql).await?;
    assert_eq!(
        after_rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1,
        "remote equality delete was not applied"
    );
    assert_eq!(
        after_rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "DE"
    );
    let aggregate = after
        .plan(
            after
                .sql(&format!(
                    "SELECT SUM(duration_ms) FROM fixture.{NAMESPACE}.events"
                ))
                .await?,
        )
        .await?;
    assert_eq!(
        rust_olap::query_path::extract_query_path(&aggregate).indexed_segments,
        0,
        "MoR scan must not use an append-only index"
    );
    let owned_directory = tempfile::tempdir()?;
    let owned_config = ReadReplicaConfig {
        index_cache_bytes: 1024 * 1024,
        inverted_cache_bytes: 0,
        bloom_cache_bytes: 0,
        range_cache_bytes: 0,
        column_cache_bytes: 8 * 1024 * 1024,
        memory_limit_bytes: 32 * 1024 * 1024,
        index_prefix: "indexes".into(),
    };
    let owned_engine = build_engine(
        &sink,
        &Arc::new(env.object_store_config.clone()),
        owned_directory.path(),
        &owned_config,
    )
    .await?;
    let owned_query = ManagedQuery::begin(&owned_engine.ctx, Some(Duration::from_secs(2))).await?;
    let owned_rows = owned_query
        .collect("SELECT country, duration_ms FROM events ORDER BY country")
        .await?;
    assert_eq!(
        owned_rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1,
        "owned replica ignored equality delete"
    );
    let owned_aggregate = owned_query
        .plan(
            owned_query
                .sql("SELECT SUM(duration_ms) FROM events")
                .await?,
        )
        .await?;
    assert_eq!(
        rust_olap::query_path::extract_query_path(&owned_aggregate).indexed_segments,
        0,
        "owned delete-bearing snapshot used an incompatible index"
    );
    let owned_sum = owned_query
        .lifetime
        .run(datafusion::physical_plan::collect(
            owned_aggregate,
            owned_query.ctx.task_ctx(),
        ))
        .await??;
    assert_eq!(
        owned_sum[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        20
    );
    let owned_alias = owned_query
        .collect("SELECT COUNT(*) FROM events a JOIN events b ON a.country = b.country")
        .await?;
    assert_eq!(
        owned_alias[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    let short = ManagedQuery::begin(&ctx, Some(Duration::from_secs(2))).await?;
    let expired_plan = short.plan(short.sql(&sql).await?).await?;
    tokio::time::sleep(Duration::from_millis(2100)).await;
    let error = short
        .lifetime
        .run(datafusion::physical_plan::collect(
            expired_plan,
            short.ctx.task_ctx(),
        ))
        .await
        .unwrap_err();
    assert_eq!(error, ReadLifetimeError::DeadlineExceeded);
    replace(&env, "replacement", &policy).await?;
    let authority = rust_olap::owned_retirement::OwnedRetirementAuthority {
        sink,
        policy: policy.clone(),
    };
    let journal = tempfile::tempdir()?;
    let mut gate = RetirementCatalog::open(journal.path(), policy.clone(), true)?;
    for reference_type in ["branch", "tag"] {
        let name = format!("keep-delete-{reference_type}");
        let set_ref = serde_json::from_value(
            serde_json::json!({"action":"set-snapshot-ref", "ref-name":name, "snapshot-id":deleted_id, "type":reference_type}),
        )?;
        update(&env, vec![set_ref]).await?;
        for (index, object) in [
            &delete_url,
            &delete_manifest,
            &delete_list,
            &deleted_metadata,
        ]
        .into_iter()
        .enumerate()
        {
            let descriptor = RetirementRoot {
                root_id: format!("delete-{reference_type}-{index}"),
                table_uuid: deleted_table.metadata().uuid().to_string(),
                authority: "remote-delete-fixture".into(),
                identity: object.clone(),
                policy_id: policy.policy_id.clone(),
                objects: vec![object.clone()],
                state: RetirementState::Prepared,
                next_object: 0,
                retained_bytes: 0,
            };
            gate.prepare(descriptor.clone())?;
            let observed = authority.observe_owned(&descriptor).await?;
            assert!(!observed.current);
            assert!(
                observed.retained_reference,
                "retained delete graph lost {object}"
            );
            let mut attempts = 0;
            assert_eq!(
                gate.collect(&descriptor.root_id, 1, &observed, |_| {
                    attempts += 1;
                    Ok(())
                })?,
                0
            );
            assert_eq!(attempts, 0);
            let key = object
                .strip_prefix(&format!("s3://{BUCKET}/"))
                .context("delete graph object outside bucket")?;
            build_object_store(&env.object_store_config)?
                .head(&object_store::path::Path::from(key))
                .await?;
        }
        update(
            &env,
            vec![TableUpdate::RemoveSnapshotRef { ref_name: name }],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real MinIO/REST owned upsert plus delete snapshot"]
async fn owned_upsert_visibility_and_remote_equality_delete_share_frozen_admission() -> Result<()> {
    let env = IcebergTestEnv::start("owned-upsert-delete").await;
    let policy = ReaderPolicy::new("owned-upsert-delete-policy".into(), QUERY_MS, HOLD_MS)?;
    let sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await?
            .with_reader_policy(policy)?,
    );
    commit(&sink, "events", 1).await?;
    sink.set_table_upsert_config(
        "events",
        &rust_olap::upsert::UpsertConfig {
            mode: rust_olap::upsert::UpsertMode::Full,
            primary_key_columns: vec!["country".into()],
            comparison_column: None,
            max_entries: None,
        },
    )
    .await?;
    let directory = tempfile::tempdir()?;
    let config = ReadReplicaConfig {
        index_cache_bytes: 1024 * 1024,
        inverted_cache_bytes: 0,
        bloom_cache_bytes: 0,
        range_cache_bytes: 0,
        column_cache_bytes: 8 * 1024 * 1024,
        memory_limit_bytes: 32 * 1024 * 1024,
        index_prefix: "indexes".into(),
    };
    let engine = build_engine(
        &sink,
        &Arc::new(env.object_store_config.clone()),
        directory.path(),
        &config,
    )
    .await?;
    let before = ManagedQuery::begin(&engine.ctx, Some(Duration::from_secs(5))).await?;
    let old_plan = before
        .plan(
            before
                .sql("SELECT country, duration_ms FROM events ORDER BY country")
                .await?,
        )
        .await?;
    commit(&sink, "events", 2).await?;
    publish_remote_equality_delete(&env).await?;
    let after = ManagedQuery::begin(&engine.ctx, Some(Duration::from_secs(5))).await?;
    let rows = after
        .collect("SELECT country, duration_ms FROM events ORDER BY country")
        .await?;
    assert_eq!(
        rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1,
        "upsert-invalidated DE20 or equality-deleted US leaked"
    );
    assert_eq!(
        rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "DE"
    );
    assert_eq!(
        rows[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        40
    );
    let raw = after
        .collect("SELECT duration_ms FROM events WHERE duration_ms > 0")
        .await?;
    assert_eq!(
        raw[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        40
    );
    let aggregate = after
        .plan(after.sql("SELECT SUM(duration_ms) FROM events").await?)
        .await?;
    assert_eq!(
        rust_olap::query_path::extract_query_path(&aggregate).indexed_segments,
        0
    );
    let sum = after
        .lifetime
        .run(datafusion::physical_plan::collect(
            aggregate,
            after.ctx.task_ctx(),
        ))
        .await??;
    assert_eq!(
        sum[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        40
    );
    let alias = after
        .collect("SELECT COUNT(*) FROM events a JOIN events b ON a.country=b.country")
        .await?;
    assert_eq!(
        alias[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    let old_rows = before
        .lifetime
        .run(datafusion::physical_plan::collect(
            old_plan,
            before.ctx.task_ctx(),
        ))
        .await??;
    assert_eq!(old_rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let old_values = old_rows
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(|row| values.value(row))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        old_values,
        vec![20, 30],
        "earlier upsert admission changed after delete/append publication"
    );
    Ok(())
}

async fn scenario(upsert: bool) -> Result<()> {
    let env = IcebergTestEnv::start(if upsert {
        "bounded-upsert"
    } else {
        "bounded-append"
    })
    .await;
    let (proxy_endpoint, proxy, proxy_task) =
        range_proxy(env.object_store_config.endpoint.clone()).await?;
    let policy = ReaderPolicy::new(
        "independent-process-policy".into(),
        INDEPENDENT_QUERY_MS,
        INDEPENDENT_HOLD_MS,
    )?;
    let sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await?
            .with_reader_policy(policy.clone())?,
    );
    let mut authority_provider = rust_olap::owned_retirement::OwnedRetirementAuthority {
        sink: Arc::clone(&sink),
        policy: policy.clone(),
    };
    commit(&sink, "events", 1).await?;
    commit(&sink, "replacement", 10).await?;
    commit(&sink, "replacement_second", 100).await?;
    update(
        &env,
        vec![TableUpdate::SetProperties {
            updates: policy.to_properties(),
        }],
    )
    .await?;
    let config = rust_olap::star_tree::config::StarTreeConfig {
        dimensions_split_order: vec!["country".into()],
        metric_aggregations: vec![rust_olap::star_tree::config::MetricAggregation {
            column: "duration_ms".into(),
            functions: vec![rust_olap::star_tree::config::AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    };
    // Advertise mutually exclusive logical table configurations. The physical
    // artifact is still built below for both modes so upsert must bypass its
    // unbound pre-deduplication index and retirement must protect the artifact.
    if !upsert {
        sink.set_table_star_tree_config("events", &config).await?;
    }
    if upsert {
        let config = rust_olap::upsert::UpsertConfig {
            mode: rust_olap::upsert::UpsertMode::Full,
            primary_key_columns: vec!["country".into()],
            comparison_column: None,
            max_entries: None,
        };
        sink.set_table_upsert_config("events", &config).await?;
    }
    let advertised = sink.load_owned_table("events").await?;
    let properties = advertised.metadata().properties();
    ensure!(
        properties.contains_key(rust_olap::iceberg_sink::PROP_STAR_TREE_CONFIG) == !upsert
            && properties.contains_key(rust_olap::iceberg_sink::PROP_UPSERT_CONFIG) == upsert,
        "fixture must advertise mutually exclusive append/upsert configuration before reader start: upsert={upsert} properties={properties:?}"
    );
    build_index(&env, &config).await?;
    let journal = tempfile::tempdir()?;
    let mut gate = RetirementCatalog::open(journal.path(), policy.clone(), true)?;
    for expired in [false, true] {
        if expired {
            build_index(&env, &config).await?;
        }
        let protocol = tempfile::tempdir()?;
        let connection = Connection {
            rest_uri: env.rest_uri.clone(),
            endpoint: proxy_endpoint.clone(),
            directory: protocol.path().into(),
            expired,
            expected_sum: (if expired { 10 } else { 1 }) * if upsert { 50 } else { 60 },
            upsert,
        };
        let mut child = spawn_reader(&connection)?;
        wait_for_reader(&protocol.path().join("admitted"), &mut child).await?;
        let old_url = std::fs::read_to_string(protocol.path().join("admitted"))?;
        let request_path = format!("/{BUCKET}{}", url::Url::parse(&old_url)?.path());
        let before = proxy
            .requests
            .lock()
            .await
            .iter()
            .filter(|path| *path == &request_path)
            .count();
        if expired {
            signal(&child, "-STOP").await?;
        }
        // Journal before the authoritative publication erases reachability information.
        let catalog = env.read_catalog().await;
        let old = catalog.load_table(&ident("events")).await?;
        let files = old
            .scan()
            .build()?
            .plan_files()
            .await?
            .map_ok(|task| task.data_file_path().to_owned())
            .try_collect::<Vec<_>>()
            .await?;
        let descriptor = root(&old, files.clone(), &policy);
        gate.prepare(descriptor.clone())?;
        // A current root is protected irrespective of when its snapshot was created.
        let current_observation = authority_provider.observe_owned(&descriptor).await?;
        // Age expiration is never a substitute for authoritative CURRENT.
        update(
            &env,
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("history.expire.max-snapshot-age-ms".into(), "1".into())]),
            }],
        )
        .await?;
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(
            chrono::Utc::now().timestamp_millis()
                - old.metadata().current_snapshot().unwrap().timestamp_ms()
                > 1
        );
        let aged_current = authority_provider.observe_owned(&descriptor).await?;
        assert!(aged_current.current, "aged CURRENT incorrectly eligible");
        assert!(current_observation.current);
        assert!(!gate.observe(&descriptor.root_id, &current_observation)?);
        if expired {
            drop(gate);
            // Writer A exits while the separately admitted replica is stopped.
            run_writer_child(&connection, journal.path(), &descriptor, true).await?;
            gate = RetirementCatalog::open(journal.path(), policy.clone(), true)?;
        }
        replace(
            &env,
            if expired {
                "replacement_second"
            } else {
                "replacement"
            },
            &policy,
        )
        .await?;
        let published = catalog.load_table(&ident("events")).await?;
        assert_ne!(
            published.metadata().current_snapshot_id(),
            old.metadata().current_snapshot_id()
        );
        let authority = authority_provider.observe_owned(&descriptor).await?;
        assert!(!gate.observe(&descriptor.root_id, &authority)?);
        if expired {
            // Reader remains SIGSTOPed while the writer's durable gate and catalog
            // connection are reopened. Restart must discard elapsed hold evidence.
            drop(gate);
            // Fresh writer B replays the same durable journal after publication.
            run_writer_child(&connection, journal.path(), &descriptor, false).await?;
            gate = RetirementCatalog::open(journal.path(), policy.clone(), true)?;
            let restarted_sink = Arc::new(
                IcebergSink::connect(&env.sink_config())
                    .await?
                    .with_reader_policy(policy.clone())?,
            );
            authority_provider = rust_olap::owned_retirement::OwnedRetirementAuthority {
                sink: restarted_sink,
                policy: policy.clone(),
            };
            // Lost-journal operation must remain conservative: unrecorded remote
            // roots cannot dispatch deletion, even when authoritative noncurrent.
            let lost_journal = tempfile::tempdir()?;
            let mut empty_gate =
                RetirementCatalog::open(lost_journal.path(), policy.clone(), true)?;
            assert!(empty_gate.roots().collect::<Result<Vec<_>>>()?.is_empty());
            let lost_observation = authority_provider.observe_owned(&descriptor).await?;
            let mut lost_delete_attempts = 0;
            assert!(
                empty_gate
                    .collect(&descriptor.root_id, 16, &lost_observation, |_| {
                        lost_delete_attempts += 1;
                        Ok(())
                    })
                    .is_err()
            );
            assert_eq!(lost_delete_attempts, 0);
            let remote_store = build_object_store(&env.object_store_config)?;
            for file in &files {
                let key = file
                    .strip_prefix(&format!("s3://{BUCKET}/"))
                    .context("fixture object outside bucket")?;
                remote_store
                    .head(&object_store::path::Path::from(key))
                    .await?;
            }
            drop(empty_gate);
            // Ownership survives loss of the retirement journal. Publish two
            // immutable remote versions only after the durable UUID binding.
            let captured_files = IcebergSink::committed_data_files_from(&old, "events").await?;
            ensure!(
                captured_files.len() == 1,
                "captured snapshot must contain one fixture file: {captured_files:?}"
            );
            let captured_file = &captured_files[0];
            ensure!(
                captured_file.url == old_url && files.contains(&captured_file.url),
                "validity binding must match admitted/retired file: admitted={old_url} captured={captured_file:?} retired={files:?}"
            );
            let validity_segment = captured_file.segment_id.as_str();
            let shared_uuid = old.metadata().uuid().to_string();
            eprintln!(
                "validity fixture captured UUID={shared_uuid} segment={validity_segment} snapshot={:?} file={old_url}",
                old.metadata().current_snapshot_id()
            );
            // This fixture has no native table; recovery uses the shared UUID
            // as its native authority identity, exactly as production does.
            let validity_table = rust_olap::owned_recovery::persist_validity_binding(
                lost_journal.path(),
                &env.object_store_config,
                "indexes",
                "events",
                validity_segment,
                &shared_uuid,
                &shared_uuid,
            )?;
            let mut validity_urls = Vec::new();
            for (version, valid_ids) in [(0_u64, vec![0_u32, 1, 2]), (1, vec![1, 2])] {
                let valid = valid_ids.into_iter().collect::<roaring::RoaringBitmap>();
                assert_eq!(
                    rust_olap::shared_validity::publish_next(
                        &env.object_store_config,
                        "indexes",
                        &validity_table,
                        validity_segment,
                        &valid,
                    )
                    .await?,
                    version
                );
                let key = rust_olap::shared_validity::version_key(
                    "indexes",
                    &validity_table,
                    validity_segment,
                    version,
                );
                remote_store
                    .head(&object_store::path::Path::from(key.clone()))
                    .await?;
                validity_urls.push(format!("s3://{BUCKET}/{key}"));
            }
            for (version, expected) in [(0_u64, vec![0_u32, 1, 2]), (1, vec![1, 2])] {
                assert_eq!(
                    rust_olap::shared_validity::fetch_version(
                        &env.object_store_config,
                        "indexes",
                        &validity_table,
                        validity_segment,
                        version,
                    )
                    .await?
                    .iter()
                    .collect::<Vec<_>>(),
                    expected,
                    "advancing the pointer must not mutate an admitted immutable version"
                );
            }
            assert_eq!(
                rust_olap::shared_validity::current_version(
                    &env.object_store_config,
                    "indexes",
                    &validity_table,
                    validity_segment,
                )
                .await?,
                Some(1)
            );
            let recovery_authority =
                Arc::new(rust_olap::owned_retirement::OwnedRetirementAuthority {
                    sink: Arc::clone(&authority_provider.sink),
                    policy: policy.clone(),
                });
            rust_olap::reader_retirement::install_writer_gate(
                lost_journal.path(),
                policy.clone(),
                true,
                recovery_authority.clone(),
            )?;
            rust_olap::owned_recovery::register_owned_recovery_index_store(
                lost_journal.path(),
                Arc::new(env.object_store_config.clone()),
                "indexes".into(),
            )?;
            let native_recovery = rust_olap::catalog::Catalog::load(lost_journal.path())?;
            let mut recovery = rust_olap::owned_recovery::OwnedRecoveryCursor::default()
                .with_index_store(Arc::new(env.object_store_config.clone()), "indexes".into());
            let serialization = authority_provider.sink.maintenance_gate();
            let _maintenance = serialization.lock().await;
            let mut steps = 0;
            while !recovery.is_complete() {
                let recorded = rust_olap::owned_recovery::quarantine_owned_inventory(
                    &authority_provider.sink,
                    lost_journal.path(),
                    &native_recovery,
                    &policy,
                    &mut recovery,
                    1,
                )
                .await?;
                assert!(recorded <= 1, "recovery exceeded budget-one page");
                steps += 1;
                ensure!(steps < 10_000, "bounded owned recovery did not complete");
            }
            drop(_maintenance);
            let mut recovered = RetirementCatalog::open(lost_journal.path(), policy.clone(), true)?;
            let recovered_roots = recovered.roots().collect::<Result<Vec<_>>>()?;
            let recovered_objects = recovered_roots
                .iter()
                .flat_map(|root| root.objects.iter())
                .collect::<Vec<_>>();
            assert!(
                files.iter().all(|file| recovered_objects.contains(&file)),
                "lost owned data inventory missing"
            );
            assert!(
                recovered_objects.contains(&&descriptor.identity),
                "lost manifest-list inventory missing"
            );
            assert!(
                recovered_objects
                    .iter()
                    .any(|object| object.ends_with(".metadata.json")),
                "lost metadata inventory missing"
            );
            let expected_index = rust_olap::iceberg_startree::build::artifact_key(
                "indexes",
                rust_olap::iceberg_sink::OWNED_CATALOG_NAME,
                NAMESPACE,
                "events",
                old.metadata().current_snapshot_id().unwrap(),
            );
            assert!(
                recovered_objects
                    .iter()
                    .any(|object| object.ends_with(&expected_index)),
                "lost bound index inventory missing"
            );
            let recovered_validity = recovered_roots
                .iter()
                .filter(|root| {
                    root.objects
                        .iter()
                        .any(|object| validity_urls.contains(object))
                })
                .collect::<Vec<_>>();
            // Recovery roots may overlap metadata/snapshot/object scopes. The
            // inventory contract concerns immutable object identities, not the
            // number of protective roots that reference them.
            let validity_prefix = format!(
                "{}/",
                validity_urls[0]
                    .rsplit_once('/')
                    .context("version directory")?
                    .0
            );
            let expected_versions = validity_urls.iter().cloned().collect::<BTreeSet<_>>();
            let recovered_versions = recovered_objects
                .iter()
                .filter(|object| object.starts_with(&validity_prefix))
                .map(|object| (*object).clone())
                .collect::<BTreeSet<_>>();
            assert_eq!(
                recovered_versions,
                expected_versions,
                "budget-one recovery must discover exactly v0/v1 in {validity_prefix}; root identities={:?}",
                recovered_validity
                    .iter()
                    .map(|root| (&root.root_id, &root.identity))
                    .collect::<Vec<_>>()
            );
            for url in &validity_urls {
                assert!(
                    recovered_objects.contains(&url),
                    "immutable validity version missing: {url}"
                );
            }
            // Exercise actual CURRENT graph reachability independently of a
            // retained historical reference, using owner-serialized publication.
            let current_id = published
                .metadata()
                .current_snapshot_id()
                .context("replacement snapshot")?;
            authority_provider
                .sink
                .set_owned_snapshot_reference(
                    "events",
                    "main".into(),
                    SnapshotReference::new(
                        old.metadata().current_snapshot_id().unwrap(),
                        SnapshotRetention::branch(None, None, None),
                    ),
                )
                .await?;
            for root in &recovered_validity {
                assert!(
                    recovery_authority.observe_owned(root).await?.current,
                    "CURRENT must protect root={} identity={}",
                    root.root_id,
                    root.identity
                );
            }
            authority_provider
                .sink
                .set_owned_snapshot_reference(
                    "events",
                    "main".into(),
                    SnapshotReference::new(current_id, SnapshotRetention::branch(None, None, None)),
                )
                .await?;
            for recovered_root in &recovered_roots {
                let observation = recovery_authority.observe_owned(recovered_root).await?;
                let mut attempts = 0;
                assert_eq!(
                    recovered.collect(&recovered_root.root_id, 1, &observation, |_| {
                        attempts += 1;
                        Ok(())
                    })?,
                    0
                );
                assert_eq!(
                    attempts, 0,
                    "reconstructed root={} identity={} must wait a fresh H",
                    recovered_root.root_id, recovered_root.identity
                );
            }
            let restarted_observation = authority_provider.observe_owned(&descriptor).await?;
            assert!(!gate.observe(&descriptor.root_id, &restarted_observation)?);
            // Both explicit branch and tag references veto historical data collection.
            for reference_type in ["branch", "tag"] {
                let reference_name = format!("fixture-retained-{reference_type}");
                let set_reference: TableUpdate = serde_json::from_value(serde_json::json!({
                    "action": "set-snapshot-ref", "ref-name": reference_name,
                    "snapshot-id": old.metadata().current_snapshot_id().unwrap(),
                    "type": reference_type
                }))?;
                update(&env, vec![set_reference]).await?;
                let retained = authority_provider.observe_owned(&descriptor).await?;
                assert!(!retained.current);
                assert!(retained.retained_reference);
                for root in &recovered_validity {
                    let protected = recovery_authority.observe_owned(root).await?;
                    assert!(
                        !protected.current && protected.retained_reference,
                        "{reference_type} must protect root={} identity={}",
                        root.root_id,
                        root.identity
                    );
                }
                // Artifact and metadata protections are checked independently
                // of the data-file retirement page.
                for object in [
                    format!("s3://{BUCKET}/{expected_index}"),
                    old.metadata_location_result()?.to_owned(),
                    descriptor.identity.clone(),
                ] {
                    let mut protected = descriptor.clone();
                    protected.root_id = format!("retained-{reference_type}-{}", object.len());
                    protected.objects = vec![object.clone()];
                    protected.identity = if object.ends_with("startree-v1.idx") {
                        descriptor.identity.clone()
                    } else {
                        object
                    };
                    let reachability = authority_provider.observe_owned(&protected).await?;
                    assert!(!reachability.current);
                    assert!(
                        reachability.retained_reference,
                        "shared artifact or metadata reference lost: {:?}",
                        protected.objects
                    );
                }
                let mut attempted = 0;
                assert_eq!(
                    gate.collect(&descriptor.root_id, 16, &retained, |_| {
                        attempted += 1;
                        Ok(())
                    })?,
                    0
                );
                assert_eq!(attempted, 0);
                let remove_reference: TableUpdate = serde_json::from_value(serde_json::json!({
                    "action": "remove-snapshot-ref", "ref-name": reference_name
                }))?;
                update(&env, vec![remove_reference]).await?;
            }
            let historical = authority_provider.observe_owned(&descriptor).await?;
            assert!(
                !historical.current && historical.retained_reference,
                "listed historical snapshot must still veto physical deletion: root={} identity={}",
                descriptor.root_id,
                descriptor.identity
            );
            // Historical reachability vetoes deletion while the noncurrent H
            // clock runs; branch/tag removal does not erase snapshots[].
            assert!(!gate.observe(&descriptor.root_id, &historical)?);
            let recovered_path = lost_journal.path().to_owned();
            tokio::task::spawn_blocking(move || {
                let native = rust_olap::catalog::Catalog::load(&recovered_path)?;
                rust_olap::reader_retirement::collect_writer_roots(
                    &recovered_path,
                    &native,
                    64,
                    |_| anyhow::bail!("lost-journal reconstruction deleted before fresh H"),
                )
            })
            .await??;
            tokio::time::sleep(Duration::from_millis(INDEPENDENT_HOLD_MS + 100)).await;
            // Eligible historical metadata is expired only after the production hold.
            update(
                &env,
                vec![TableUpdate::RemoveSnapshots {
                    snapshot_ids: vec![
                        old.metadata()
                            .current_snapshot_id()
                            .context("old snapshot")?,
                    ],
                }],
            )
            .await?;
            let unreferenced = authority_provider.observe_owned(&descriptor).await?;
            assert!(
                !unreferenced.current && !unreferenced.retained_reference,
                "expired historical root must no longer be reachable before physical deletion: root={} identity={}",
                descriptor.root_id,
                descriptor.identity
            );
            // Recheck the live catalog immediately before production collector invocation.
            let current = catalog.load_table(&ident("events")).await?;
            assert_ne!(
                current.metadata().current_snapshot_id(),
                old.metadata().current_snapshot_id()
            );
            let current_files = current
                .scan()
                .build()?
                .plan_files()
                .await?
                .map_ok(|task| task.data_file_path().to_owned())
                .try_collect::<Vec<_>>()
                .await?;
            ensure!(
                files.iter().all(|file| !current_files.contains(file)),
                "retired file still current"
            );
            // The installed production collector must now delete the recovered
            // immutable validity versions after authoritative snapshot removal.
            let recovered_path = lost_journal.path().to_owned();
            let recovered_store = build_object_store(&env.object_store_config)?;
            let expected_validity = expected_versions.clone();
            let deleted_validity = tokio::task::spawn_blocking(move || -> Result<BTreeSet<String>> {
                let native = rust_olap::catalog::Catalog::load(&recovered_path)?;
                let mut deleted_versions = BTreeSet::new();
                // Bound each pass while covering a complete small fixture inventory.
                for _ in 0..16 {
                    rust_olap::reader_retirement::collect_writer_roots(
                        &recovered_path,
                        &native,
                        64,
                        |url| {
                            let key = url
                                .strip_prefix("s3://warehouse/")
                                .context("unexpected recovered object URL")?;
                            let target_version = url.starts_with(&validity_prefix);
                            if target_version {
                                anyhow::ensure!(expected_validity.contains(url),
                                    "collector attempted unexpected validity version: {url}; expected={expected_validity:?}");
                            }
                            tokio::runtime::Handle::current().block_on(
                                recovered_store.delete(&object_store::path::Path::from(key)),
                            )?;
                            if target_version {
                                deleted_versions.insert(url.to_owned());
                            }
                            Ok(())
                        },
                    )?;
                    if deleted_versions == expected_validity {
                        break;
                    }
                }
                Ok(deleted_versions)
            })
            .await??;
            assert_eq!(
                deleted_validity, expected_versions,
                "production collector must reclaim exactly both recovered version identities"
            );
            for url in &validity_urls {
                let key = url.strip_prefix("s3://warehouse/").unwrap();
                assert!(
                    matches!(
                        remote_store
                            .head(&object_store::path::Path::from(key))
                            .await,
                        Err(object_store::Error::NotFound { .. })
                    ),
                    "retired validity version still remote: {url}"
                );
            }
            let store = build_object_store(&env.object_store_config)?;
            let collector_authority = rust_olap::owned_retirement::OwnedRetirementAuthority {
                sink: Arc::clone(&authority_provider.sink),
                policy: policy.clone(),
            };
            let native = rust_olap::catalog::Catalog::load(journal.path())?;
            let collector_root = descriptor.clone();
            let (returned_gate, deleted) = tokio::task::spawn_blocking(move || -> Result<_> {
                use rust_olap::reader_retirement::RetirementAuthority;
                let _maintenance = collector_authority.maintenance_guard()?;
                let observation = collector_authority.observe(&collector_root, &native)?;
                let deleted = gate.collect(&collector_root.root_id, 16, &observation, |url| {
                    let key = url
                        .strip_prefix(&format!("s3://{BUCKET}/"))
                        .context("fixture object outside bucket")?;
                    tokio::runtime::Handle::current()
                        .block_on(store.delete(&object_store::path::Path::from(key)))?;
                    Ok(())
                })?;
                Ok((gate, deleted))
            })
            .await??;
            gate = returned_gate;
            assert_eq!(deleted, files.len());
            std::fs::write(protocol.path().join("resume"), b"ready")?;
            signal(&child, "-CONT").await?;
        } else {
            std::fs::write(protocol.path().join("resume"), b"ready")?;
        }
        wait_for_reader(&protocol.path().join("result"), &mut child).await?;
        ensure!(child.wait().await?.success(), "independent reader failed");
        let result = std::fs::read_to_string(protocol.path().join("result"))?;
        if !expired {
            let after = proxy
                .requests
                .lock()
                .await
                .iter()
                .filter(|path| *path == &request_path)
                .count();
            assert!(
                after > before,
                "remote Range GET against admitted old file after publication"
            );
        }
        assert_eq!(
            result,
            if expired {
                "deadline"
            } else {
                "original-snapshot-and-range"
            }
        );
    }
    proxy_task.abort();
    Ok(())
}

async fn build_index(
    env: &IcebergTestEnv,
    config: &rust_olap::star_tree::config::StarTreeConfig,
) -> Result<()> {
    let registry = Arc::new(rust_olap::iceberg_startree::registry::IcebergStarTreeRegistry::new());
    let store = Arc::new(env.object_store_config.clone());
    registry.set_index_store(Arc::clone(&store), "indexes")?;
    registry.register_catalog(
        rust_olap::iceberg_sink::OWNED_CATALOG_NAME,
        Arc::new(env.read_catalog().await),
        Some(store),
    )?;
    rust_olap::iceberg_startree::build::IcebergStarTreeBuildJob {
        catalog_name: rust_olap::iceberg_sink::OWNED_CATALOG_NAME.into(),
        namespace: NAMESPACE.into(),
        table: "events".into(),
        config: config.clone(),
    }
    .run(&registry)
    .await?;
    Ok(())
}
async fn raw_sum(query: &ManagedQuery) -> Result<Vec<RecordBatch>> {
    let plan = query
        .plan(
            query
                .sql("SELECT SUM(duration_ms) FROM events WHERE duration_ms > 0")
                .await?,
        )
        .await?;
    let path = rust_olap::query_path::extract_query_path(&plan);
    ensure!(
        path.indexed_segments == 0
            && (path.scan_segments > 0
                || path.path == rust_olap::query_path::QueryPath::DataFusionScan),
        "non-indexed metric predicate did not force raw scan"
    );
    Ok(query
        .lifetime
        .run(datafusion::physical_plan::collect(
            plan,
            query.ctx.task_ctx(),
        ))
        .await??)
}
async fn indexed_sum(query: &ManagedQuery, expected: i64, upsert: bool) -> Result<()> {
    let sql = "SELECT SUM(duration_ms) FROM events";
    let plan = query.plan(query.sql(sql).await?).await?;
    let path = rust_olap::query_path::extract_query_path(&plan);
    if upsert {
        ensure!(
            path.indexed_segments == 0
                && (path.scan_segments > 0
                    || path.path == rust_olap::query_path::QueryPath::DataFusionScan),
            "upsert snapshot must use validity-aware raw fallback, not an unbound pre-dedup index: {path:?}"
        );
    } else {
        ensure!(
            path.indexed_segments > 0,
            "append-only aggregation did not use its snapshot-bound index"
        );
    }
    let rows = query
        .lifetime
        .run(datafusion::physical_plan::collect(
            plan,
            query.ctx.task_ctx(),
        ))
        .await??;
    assert_eq!(
        rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected
    );
    Ok(())
}
// Warm physical columns from the admitted immutable file, independently of
// the logical upsert mask. This provider does not change query visibility.
async fn physical_warm(query: &ManagedQuery, expected_physical_sum: i64) -> Result<String> {
    let views = query
        .ctx
        .state()
        .config()
        .get_extension::<rust_olap::read_replica::AdmittedViews>()
        .context("original admitted views")?;
    ensure!(
        Arc::ptr_eq(&views.lifetime, &query.lifetime),
        "warm-up changed query token"
    );
    let view = views
        .tables
        .lock()
        .await
        .get("events")
        .cloned()
        .context("original admitted events view")?;
    let (schema, metadata) = {
        let catalog = view.catalog.read().unwrap();
        let table = catalog
            .get_table("events")
            .context("frozen table metadata")?;
        ensure!(
            table.segments().len() == 1,
            "fixture expects one immutable file"
        );
        (Arc::clone(table.schema()), table.segments()[0].clone())
    };
    let original = metadata
        .parquet_location
        .clone()
        .context("frozen remote location")?;
    let segment = rust_olap::parquet_segment::ParquetSegment::with_index_cache_and_location(
        std::path::PathBuf::from("physical-warm-unused-indexes"),
        Arc::clone(&schema),
        None,
        None,
        None,
        metadata.row_count,
        Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        Some(original.clone()),
        metadata.size_bytes,
    );
    let provider = Arc::new(rust_olap::table_provider::SegmentTable::new(
        schema,
        vec![Arc::new(segment)],
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(16)),
    ));
    let shared = query.ctx.runtime_env();
    let runtime =
        datafusion::execution::runtime_env::RuntimeEnvBuilder::from_runtime_env(shared.as_ref())
            .with_object_store_registry(Arc::new(
                datafusion::execution::object_store::DefaultObjectStoreRegistry::new(),
            ))
            .build()?;
    let authority =
        datafusion::execution::object_store::ObjectStoreUrl::parse(format!("s3://{BUCKET}"))?;
    let guarded = Arc::new(rust_olap::deadline_storage::DeadlineObjectStore::new(
        shared.object_store(&authority)?,
        Arc::clone(&query.lifetime),
    ));
    runtime.register_object_store(authority.as_ref(), guarded);
    let config = query
        .ctx
        .state()
        .config()
        .clone()
        .with_create_default_catalog_and_schema(false);
    let physical =
        datafusion::prelude::SessionContext::new_with_config_rt(config, Arc::new(runtime));
    let plan = query.plan(physical.read_table(provider)?).await?;
    let rows = query
        .lifetime
        .run(datafusion::physical_plan::collect(
            plan,
            physical.task_ctx(),
        ))
        .await??;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    let sum: i64 = rows
        .iter()
        .map(|batch| {
            let column = batch
                .column_by_name("duration_ms")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            column.values().iter().sum::<i64>()
        })
        .sum();
    assert_eq!(
        sum, expected_physical_sum,
        "physical cache fill includes all original rows"
    );
    Ok(original)
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "subprocess entry point; launched by the dedicated acceptance test"]
async fn reader_child() -> Result<()> {
    let path =
        std::env::var("FLA143_CHILD_CONNECTION").context("run the parent acceptance test")?;
    let connection: Connection = serde_json::from_reader(std::fs::File::open(path)?)?;
    let sink = Arc::new(IcebergSink::connect(&connection.sink_config()).await?);
    let local = tempfile::tempdir()?;
    let config = ReadReplicaConfig {
        index_cache_bytes: 1024 * 1024,
        inverted_cache_bytes: 0,
        bloom_cache_bytes: 0,
        range_cache_bytes: 0,
        column_cache_bytes: 8 * 1024 * 1024,
        memory_limit_bytes: 32 * 1024 * 1024,
        index_prefix: "indexes".into(),
    };
    let engine = build_engine(
        &sink,
        &Arc::new(connection.object_config()),
        local.path(),
        &config,
    )
    .await
    .context("reader phase=engine construction before original admission")?;
    let started = std::time::Instant::now();
    let query = ManagedQuery::begin(
        &engine.ctx,
        Some(Duration::from_millis(INDEPENDENT_QUERY_MS)),
    )
    .await?;
    let phase = |name: &str| {
        format!(
            "reader phase={name} elapsed={:?} original_remaining={:?}",
            started.elapsed(),
            query.lifetime.remaining()
        )
    };
    indexed_sum(&query, connection.expected_sum, connection.upsert)
        .await
        .with_context(|| phase("indexed admission"))?;
    eprintln!("{}", phase("indexed admission complete"));
    let warm = raw_sum(&query)
        .await
        .with_context(|| phase("logical raw warm"))?;
    eprintln!("{}", phase("logical raw warm complete"));
    assert_eq!(
        warm[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        connection.expected_sum
    );
    let expected_physical_sum =
        connection.expected_sum * 60 / if connection.upsert { 50 } else { 60 };
    let original = physical_warm(&query, expected_physical_sum)
        .await
        .with_context(|| phase("physical cache fill"))?;
    eprintln!("{}", phase("physical cache fill complete"));
    let decoded_cache = engine
        .ctx
        .state()
        .config()
        .get_extension::<rust_olap::column_cache::DecodedColumnCache>()
        .context("replica decoded cache extension")?;
    let before_eviction = decoded_cache.stats();
    ensure!(
        before_eviction.entries > 0,
        "warm raw scan did not populate decoded cache"
    );
    physical_warm(&query, expected_physical_sum)
        .await
        .with_context(|| phase("physical cache repeat"))?;
    eprintln!("{}", phase("physical cache repeat complete"));
    ensure!(
        decoded_cache.stats().hits > before_eviction.hits,
        "repeat physical scan must hit the decoded cache"
    );
    decoded_cache.invalidate_location(&original);
    ensure!(
        decoded_cache.stats().entries < before_eviction.entries,
        "decoded old file was not evicted"
    );
    let request_path = format!("/{BUCKET}{}", url::Url::parse(&original)?.path());
    let before_ranges: Vec<String> =
        reqwest::get(format!("{}/__fla143_ranges", connection.endpoint))
            .await?
            .json()
            .await?;
    let before_ranges = before_ranges
        .iter()
        .filter(|path| *path == &request_path)
        .count();
    eprintln!("{}", phase("cache evicted; publishing admitted marker"));
    std::fs::write(connection.directory.join("admitted"), original.as_bytes())?;
    wait_for(&connection.directory.join("resume"))
        .await
        .with_context(|| phase("awaiting resume"))?;
    eprintln!("{}", phase("resume received"));
    let result = raw_sum(&query)
        .await
        .with_context(|| phase("resumed logical raw SQL"));
    if connection.expired {
        let error = result.err().context("expired reader succeeded")?;
        ensure!(
            error
                .chain()
                .any(|error| error.downcast_ref::<ReadLifetimeError>()
                    == Some(&ReadLifetimeError::DeadlineExceeded)),
            "expired query did not preserve typed deadline"
        );
        std::fs::write(connection.directory.join("result"), b"deadline")?;
    } else {
        let rows = result?;
        indexed_sum(&query, connection.expected_sum, connection.upsert)
            .await
            .with_context(|| phase("resumed indexed SQL"))?;
        let detail = query
            .collect("SELECT country, duration_ms FROM events ORDER BY country, duration_ms")
            .await
            .with_context(|| phase("resumed logical detail SQL"))?;
        assert_eq!(
            detail.iter().map(RecordBatch::num_rows).sum::<usize>(),
            if connection.upsert { 2 } else { 3 },
            "snapshot validity removes duplicate primary keys"
        );
        assert_eq!(
            rows[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            connection.expected_sum
        );
        let after_ranges: Vec<String> =
            reqwest::get(format!("{}/__fla143_ranges", connection.endpoint))
                .await?
                .json()
                .await?;
        ensure!(
            after_ranges
                .iter()
                .filter(|path| *path == &request_path)
                .count()
                > before_ranges,
            "post-eviction SQL did not issue remote old-file Range GET"
        );
        ensure!(
            physical_warm(&query, expected_physical_sum)
                .await
                .with_context(|| phase("resumed physical cache fill"))?
                == original,
            "warm-up changed frozen URL"
        );
        ensure!(
            decoded_cache.stats().decoded_rows > before_eviction.decoded_rows,
            "post-eviction physical scan did not decode original rows again"
        );
        std::fs::write(
            connection.directory.join("result"),
            b"original-snapshot-and-range",
        )?;
    }
    Ok(())
}
async fn connect_catalog(connection: &Connection) -> impl Catalog {
    use iceberg::io::{
        S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
    };
    let props = HashMap::from([
        (REST_CATALOG_PROP_URI.into(), connection.rest_uri.clone()),
        (
            REST_CATALOG_PROP_WAREHOUSE.into(),
            format!("s3://{BUCKET}/wh"),
        ),
        (S3_ENDPOINT.into(), connection.endpoint.clone()),
        (S3_ACCESS_KEY_ID.into(), ACCESS_KEY.into()),
        (S3_SECRET_ACCESS_KEY.into(), SECRET_KEY.into()),
        (S3_REGION.into(), REGION.into()),
        (S3_PATH_STYLE_ACCESS.into(), "true".into()),
    ]);
    RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load("child", props)
        .await
        .unwrap()
}
// ───────────────────────── container harness ────────────────────────────────

/// Running `MinIO` + iceberg-rest, with connection facts. Per-test-unique container
/// names (token + PID) so the suite can run concurrently (Ryuk is disabled).
struct IcebergTestEnv {
    _minio: testcontainers::ContainerAsync<GenericImage>,
    _mc: testcontainers::ContainerAsync<GenericImage>,
    _rest: testcontainers::ContainerAsync<GenericImage>,
    rest_uri: String,
    object_store_config: ObjectStorageConfig,
}

impl IcebergTestEnv {
    async fn start(token: &str) -> Self {
        let uid = format!("{}-{token}", std::process::id());
        let network = format!("flaredb_reader_lifetime_test_{uid}");
        let minio_alias = format!("minio-{uid}");

        let minio = GenericImage::new(MINIO_IMAGE, MINIO_TAG)
            .with_exposed_port(ContainerPort::Tcp(9000))
            .with_wait_for(WaitFor::message_on_stderr("API:"))
            .with_env_var("MINIO_ROOT_USER", ACCESS_KEY)
            .with_env_var("MINIO_ROOT_PASSWORD", SECRET_KEY)
            .with_env_var("MINIO_DOMAIN", &minio_alias)
            .with_network(&network)
            .with_container_name(&minio_alias)
            .with_cmd(["server", "/data"])
            .start()
            .await
            .expect("MinIO container should start (is DOCKER_HOST pointed at podman?)");

        let minio_host_port = minio
            .get_host_port_ipv4(9000)
            .await
            .expect("MinIO host port");
        let minio_host = minio.get_host().await.expect("MinIO host");
        let minio_host_endpoint = format!("http://{minio_host}:{minio_host_port}");

        let mc = GenericImage::new("minio/mc", "latest")
            .with_entrypoint("/bin/sh")
            .with_wait_for(WaitFor::message_on_stdout("MC_BUCKET_READY"))
            .with_network(&network)
            .with_cmd([
                "-c".to_owned(),
                format!(
                    "until mc alias set m http://{minio_alias}:9000 {ACCESS_KEY} {SECRET_KEY}; \
                     do sleep 1; done; mc mb --ignore-existing m/{BUCKET} && \
                     echo MC_BUCKET_READY && sleep infinity"
                ),
            ])
            .start()
            .await
            .expect("mc bucket-init should create the warehouse bucket");

        let rest = GenericImage::new(REST_IMAGE, REST_TAG)
            .with_exposed_port(ContainerPort::Tcp(8181))
            .with_wait_for(WaitFor::message_on_stderr("Started ServerConnector"))
            .with_env_var("AWS_ACCESS_KEY_ID", ACCESS_KEY)
            .with_env_var("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
            .with_env_var("AWS_REGION", REGION)
            .with_env_var(
                "CATALOG_CATALOG__IMPL",
                "org.apache.iceberg.jdbc.JdbcCatalog",
            )
            .with_env_var(
                "CATALOG_URI",
                "jdbc:sqlite:file:/tmp/iceberg_rest_mode=memory",
            )
            .with_env_var("CATALOG_WAREHOUSE", format!("s3://{BUCKET}/wh"))
            .with_env_var("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
            .with_env_var("CATALOG_S3_ENDPOINT", format!("http://{minio_alias}:9000"))
            .with_env_var("CATALOG_S3_PATH__STYLE__ACCESS", "true")
            .with_network(&network)
            .start()
            .await
            .expect("iceberg-rest fixture should start");

        let rest_host_port = rest.get_host_port_ipv4(8181).await.expect("REST host port");
        let rest_host = rest.get_host().await.expect("REST host");
        let rest_uri = format!("http://{rest_host}:{rest_host_port}");

        let object_store_config = ObjectStorageConfig {
            endpoint: minio_host_endpoint,
            bucket: BUCKET.to_owned(),
            access_key_id: ACCESS_KEY.to_owned(),
            secret_access_key: SECRET_KEY.to_owned(),
            region: REGION.to_owned(),
            allow_http: true,
        };

        Self {
            _minio: minio,
            _mc: mc,
            _rest: rest,
            rest_uri,
            object_store_config,
        }
    }

    fn sink_config(&self) -> IcebergSinkConfig {
        IcebergSinkConfig {
            catalog_name: "owned".to_owned(),
            uri: self.rest_uri.clone(),
            warehouse: format!("s3://{BUCKET}/wh"),
            namespace: NAMESPACE.to_owned(),
            object_store: self.object_store_config.clone(),
        }
    }

    /// A separate read-only catalog handle for asserting the committed state.
    async fn read_catalog(&self) -> impl Catalog + use<> {
        use iceberg::io::{
            S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
        };
        let props = HashMap::from([
            (REST_CATALOG_PROP_URI.to_owned(), self.rest_uri.clone()),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_owned(),
                format!("s3://{BUCKET}/wh"),
            ),
            (
                S3_ENDPOINT.to_owned(),
                self.object_store_config.endpoint.clone(),
            ),
            (S3_ACCESS_KEY_ID.to_owned(), ACCESS_KEY.to_owned()),
            (S3_SECRET_ACCESS_KEY.to_owned(), SECRET_KEY.to_owned()),
            (S3_REGION.to_owned(), REGION.to_owned()),
            (S3_PATH_STYLE_ACCESS.to_owned(), "true".to_owned()),
        ]);
        RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }))
            .load("read", props)
            .await
            .expect("read catalog")
    }
}

/// Pause the real collector immediately before or after it owns the sink gate.
/// Observation and expiration remain the production owned authority operations.
struct ReferenceRaceAuthority {
    owned: rust_olap::owned_retirement::OwnedRetirementAuthority,
    before_lock: bool,
    armed: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    resume: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}
impl rust_olap::reader_retirement::RetirementAuthority for ReferenceRaceAuthority {
    fn maintenance_guard(&self) -> Result<Option<Box<dyn Send>>> {
        let pause = self.armed.swap(false, std::sync::atomic::Ordering::SeqCst);
        let wait = || -> Result<()> {
            self.entered.notify_one();
            self.resume
                .lock()
                .unwrap()
                .recv()
                .context("reference race barrier closed")?;
            Ok(())
        };
        if pause && self.before_lock {
            wait()?;
        }
        let guard = self.owned.maintenance_guard()?;
        if pause && !self.before_lock {
            wait()?;
        }
        Ok(guard)
    }
    fn observe(
        &self,
        root: &RetirementRoot,
        catalog: &rust_olap::catalog::Catalog,
    ) -> Result<rust_olap::reader_retirement::AuthorityObservation> {
        self.owned.observe(root, catalog)
    }
    fn expire_eligible(
        &self,
        root: &RetirementRoot,
        catalog: &rust_olap::catalog::Catalog,
    ) -> Result<()> {
        self.owned.expire_eligible(root, catalog)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MinIO and shared REST catalog containers"]
async fn internal_reference_and_remote_collection_serialize_both_orderings() -> Result<()> {
    use rust_olap::reader_retirement::{
        collect_writer_roots, install_writer_gate, prepare_writer_root,
    };
    for reference_first in [true, false] {
        let env = IcebergTestEnv::start(if reference_first {
            "reference-first"
        } else {
            "collector-first"
        })
        .await;
        let directory = tempfile::tempdir()?;
        let policy = ReaderPolicy::new("reference-race".into(), 10, 1030)?;
        let sink = Arc::new(
            IcebergSink::connect(&env.sink_config())
                .await?
                .with_reader_policy(policy.clone())?,
        );
        commit(&sink, "events", 1).await?;
        commit(&sink, "replacement", 10).await?;
        let (previous, files) = replace(&env, "replacement", &policy).await?;
        update(
            &env,
            vec![TableUpdate::SetProperties {
                updates: HashMap::from([("history.expire.max-snapshot-age-ms".into(), "1".into())]),
            }],
        )
        .await?;
        let snapshot_id = previous.metadata().current_snapshot_id().unwrap();
        let descriptor = root(&previous, files.clone(), &policy);
        let (resume, receiver) = std::sync::mpsc::channel();
        let authority = Arc::new(ReferenceRaceAuthority {
            owned: rust_olap::owned_retirement::OwnedRetirementAuthority {
                sink: Arc::clone(&sink),
                policy: policy.clone(),
            },
            before_lock: reference_first,
            armed: std::sync::atomic::AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            resume: std::sync::Mutex::new(receiver),
        });
        install_writer_gate(directory.path(), policy.clone(), true, authority.clone())?;
        assert!(prepare_writer_root(directory.path(), descriptor)?);
        let path = directory.path().to_owned();
        tokio::task::spawn_blocking(move || {
            let catalog = rust_olap::catalog::Catalog::load(&path)?;
            collect_writer_roots(&path, &catalog, 64, |_| {
                anyhow::bail!("deleted before full hold")
            })
        })
        .await??;
        tokio::time::sleep(Duration::from_millis(policy.retirement_hold_ms + 50)).await;
        authority
            .armed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let path = directory.path().to_owned();
        let store = build_object_store(&env.object_store_config)?;
        let deletion_store = Arc::clone(&store);
        let collector = tokio::task::spawn_blocking(move || {
            let catalog = rust_olap::catalog::Catalog::load(&path)?;
            collect_writer_roots(&path, &catalog, 64, |url| {
                let key = url
                    .strip_prefix("s3://warehouse/")
                    .context("unexpected retirement URL")?;
                tokio::runtime::Handle::current()
                    .block_on(deletion_store.delete(&object_store::path::Path::from(key)))?;
                Ok(())
            })
        });
        tokio::time::timeout(Duration::from_secs(30), authority.entered.notified())
            .await
            .context("timed out waiting for owner reference/collector gate barrier")?;
        let reference_sink = Arc::clone(&sink);
        let reference = AbortOnDrop(tokio::spawn(async move {
            reference_sink
                .set_owned_snapshot_reference(
                    "events",
                    "race-retained".into(),
                    SnapshotReference::new(
                        snapshot_id,
                        SnapshotRetention::branch(None, None, None),
                    ),
                )
                .await
        }));
        if reference_first {
            let publication = reference.await;
            resume.send(())?;
            publication??;
            assert_eq!(
                collector.await??,
                0,
                "published branch must veto expiration and deletion"
            );
        } else {
            tokio::task::yield_now().await;
            assert!(
                !reference.is_finished(),
                "reference publication must wait for collector gate"
            );
            resume.send(())?;
            assert_eq!(collector.await??, files.len());
            assert!(
                reference.await?.is_err(),
                "fresh reference publication cannot resurrect expired snapshot"
            );
        }
        let loaded = sink.load_owned_table("events").await?;
        assert_eq!(
            loaded.metadata().snapshot_by_id(snapshot_id).is_some(),
            reference_first
        );
        for url in files {
            let key = url
                .strip_prefix("s3://warehouse/")
                .context("unexpected data URL")?;
            assert_eq!(
                store
                    .head(&object_store::path::Path::from(key))
                    .await
                    .is_ok(),
                reference_first,
                "remote object presence must agree with serialized reference publication"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated MinIO and shared REST catalog containers"]
async fn remote_validity_drop_recreate_recovers_lost_journal_without_cross_generation_veto()
-> Result<()> {
    use rust_olap::reader_retirement::{
        NativeRetirementAuthority, collect_writer_roots, install_writer_gate,
    };
    let env = IcebergTestEnv::start("validity-drop-recreate").await;
    let directory = tempfile::tempdir()?;
    let policy = ReaderPolicy::new("validity-drop-recreate".into(), 10, 1030)?;
    let sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await?
            .with_reader_policy(policy.clone())?,
    );
    let mut catalog = rust_olap::catalog::Catalog::load(directory.path())?;
    catalog.set_reader_policy(&policy)?;
    catalog.create_table("events", schema())?;
    catalog.save()?;
    let catalog = Arc::new(std::sync::RwLock::new(catalog));
    let owned = Arc::new(rust_olap::owned_retirement::OwnedRetirementAuthority {
        sink: Arc::clone(&sink),
        policy: policy.clone(),
    });
    let authority = Arc::new(NativeRetirementAuthority {
        data_dir: directory.path().to_owned(),
        policy: policy.clone(),
        owned: Some(owned),
        native_remote: false,
    });
    install_writer_gate(directory.path(), policy.clone(), true, authority.clone())?;
    let store = build_object_store(&env.object_store_config)?;
    let segment = "same-segment-across-generations";
    let mut version_urls = Vec::new();
    let mut generations = Vec::new();
    for generation in 0..2 {
        let native_uuid = catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .table_uuid()
            .to_owned();
        let input = batch(1);
        let arrow_schema = schema();
        let watermark = OffsetWatermark::new("events", vec![(0, 1)]);
        sink.commit_segment_with_generation(
            SegmentCommit {
                table: "events",
                arrow_schema: &arrow_schema,
                batches: &[input],
                segment_id: segment,
                watermark: &watermark,
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            },
            &native_uuid,
        )
        .await?;
        let shared = sink.load_owned_table("events").await?;
        let shared_uuid = shared.metadata().uuid().to_string();
        generations.push((native_uuid.clone(), shared_uuid.clone()));
        let qualified = rust_olap::owned_recovery::persist_validity_binding(
            directory.path(),
            &env.object_store_config,
            "indexes",
            "events",
            segment,
            &native_uuid,
            &shared_uuid,
        )?;
        let mut urls = Vec::new();
        for version in 0..2_u64 {
            let valid = [1_u32, 2].into_iter().collect::<roaring::RoaringBitmap>();
            assert_eq!(
                rust_olap::shared_validity::publish_next(
                    &env.object_store_config,
                    "indexes",
                    &qualified,
                    segment,
                    &valid,
                )
                .await?,
                version
            );
            let key =
                rust_olap::shared_validity::version_key("indexes", &qualified, segment, version);
            store
                .head(&object_store::path::Path::from(key.clone()))
                .await?;
            urls.push(format!("s3://{BUCKET}/{key}"));
        }
        version_urls.push(urls);
        if generation == 0 {
            rust_olap::storage_drop::drop_table(
                Arc::clone(&catalog),
                directory.path().into(),
                "events".into(),
                Some(Arc::clone(&sink)),
            )
            .await?;
            assert!(!sink.catalog().table_exists(&ident("events")).await?);
            // Delete the retirement journal, preserving durable ownership. A
            // new table under the same name must neither veto old UUID roots
            // nor donate authority to delete its own versions.
            std::fs::remove_dir_all(directory.path().join("reader-retirement"))?;
            {
                let mut native = catalog.write().unwrap();
                native.create_table("events", schema())?;
                native.save()?;
            }
            install_writer_gate(directory.path(), policy.clone(), true, authority.clone())?;
        }
    }
    assert_ne!(generations[0].0, generations[1].0);
    assert_ne!(generations[0].1, generations[1].1);
    rust_olap::owned_recovery::register_owned_recovery_index_store(
        directory.path(),
        Arc::new(env.object_store_config.clone()),
        "indexes".into(),
    )?;
    let path = directory.path().to_owned();
    let native = Arc::clone(&catalog);
    let reconstruction_authority = Arc::clone(&authority);
    tokio::task::spawn_blocking(move || -> Result<()> {
        use rust_olap::reader_retirement::RetirementAuthority;
        let _maintenance = reconstruction_authority.maintenance_guard()?;
        for _ in 0..128 {
            assert!(
                reconstruction_authority.reconstruct(&path, &native.read().unwrap(), 1)? <= 1,
                "production recovery exceeded budget one"
            );
        }
        drop(_maintenance);
        // The first authoritative collector observations start fresh H only
        // after enumeration; enumeration duration cannot donate elapsed hold.
        collect_writer_roots(&path, &native.read().unwrap(), 64, |_| {
            anyhow::bail!("journal loss must restart a full hold")
        })?;
        Ok(())
    })
    .await??;
    let journal = RetirementCatalog::open(directory.path(), policy.clone(), true)?;
    let recovered = journal.roots().collect::<Result<Vec<_>>>()?;
    for urls in &version_urls {
        for url in urls {
            assert!(
                recovered.iter().any(|root| root.objects.contains(url)),
                "budget-one production reconstruction missed immutable validity object {url}"
            );
        }
    }
    for urls in &version_urls {
        for url in urls {
            let key = url.strip_prefix("s3://warehouse/").unwrap();
            store.head(&object_store::path::Path::from(key)).await?;
        }
    }
    tokio::time::sleep(Duration::from_millis(policy.retirement_hold_ms + 50)).await;
    let path = directory.path().to_owned();
    let native = Arc::clone(&catalog);
    let deletion_store = Arc::clone(&store);
    tokio::task::spawn_blocking(move || -> Result<()> {
        for _ in 0..128 {
            collect_writer_roots(&path, &native.read().unwrap(), 1, |url| {
                let key = url
                    .strip_prefix("s3://warehouse/")
                    .context("unexpected remote retirement root")?;
                tokio::runtime::Handle::current()
                    .block_on(deletion_store.delete(&object_store::path::Path::from(key)))?;
                Ok(())
            })?;
        }
        Ok(())
    })
    .await??;
    for (generation, urls) in version_urls.iter().enumerate() {
        for url in urls {
            let key = url.strip_prefix("s3://warehouse/").unwrap();
            let result = store.head(&object_store::path::Path::from(key)).await;
            if generation == 0 {
                assert!(
                    matches!(result, Err(object_store::Error::NotFound { .. })),
                    "old immutable version survived eligible DROP recovery: {url}"
                );
            } else {
                result.context("recreated table's current immutable version was deleted")?;
            }
        }
    }
    Ok(())
}
