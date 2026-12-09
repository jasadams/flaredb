// SPDX-License-Identifier: Apache-2.0
//! Real independent-process reader and retirement tests. See docs/archive/reader-lifetime-e2e.md.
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
    object_storage::{ObjectStorageConfig, build_object_store},
    read_lifetime::ReaderPolicy,
    reader_retirement::{RetirementCatalog, RetirementRoot, RetirementState},
};
use std::{collections::HashMap, sync::Arc, time::Duration};
use testcontainers::{
    GenericImage, ImageExt,
    core::{ContainerPort, WaitFor},
    runners::AsyncRunner,
};
const MINIO_IMAGE: &str = "minio/minio";
const MINIO_TAG: &str = "RELEASE.2025-05-24T17-08-30Z";
const REST_IMAGE: &str = "apache/iceberg-rest-fixture";
const REST_TAG: &str = "1.10.1";
const ACCESS_KEY: &str = "admin";
const SECRET_KEY: &str = "password";
const REGION: &str = "us-east-1";
const BUCKET: &str = "warehouse";
const NAMESPACE: &str = "flaredb";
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
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);
impl<T> AbortOnDrop<T> {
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
