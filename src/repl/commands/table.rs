use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};

use rust_olap::catalog::{Catalog, FieldDef};
use rust_olap::table_settings::TableSettings;
use rust_olap::upsert::UpsertConfig;

pub fn handle_tables(catalog: &Arc<RwLock<Catalog>>) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let mut names: Vec<&str> = cat.list_tables();
    names.sort_unstable();
    let table_info: Vec<(String, usize, usize)> = names
        .iter()
        .filter_map(|name| {
            cat.get_table(name).map(|table| {
                let segment_count = table.segments().len();
                let total_rows: usize = table.segments().iter().map(|s| s.row_count).sum();
                ((*name).to_owned(), segment_count, total_rows)
            })
        })
        .collect();
    drop(cat);

    if table_info.is_empty() {
        println!("No tables registered. Use .load <path> <table_name>");
        return Ok(());
    }

    for (name, segment_count, total_rows) in &table_info {
        println!("  {name}  ({segment_count} segments, {total_rows} rows)");
    }

    Ok(())
}

pub fn handle_schema(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?;
    let schema = Arc::clone(table.schema());
    drop(cat);

    for field in schema.fields() {
        println!("  {:<30} {}", field.name(), field.data_type());
    }

    Ok(())
}

pub async fn handle_drop(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
    decoded_column_cache: Option<&rust_olap::column_cache::DecodedColumnCache>,
    sink: &Arc<rust_olap::iceberg_sink::IcebergSink>,
    recovery: &rust_olap::health::RecoveryRegistry,
) -> Result<()> {
    let locations = rust_olap::storage_drop::drop_table(
        Arc::clone(catalog),
        data_dir.to_owned(),
        table_name.to_owned(),
        Arc::clone(sink),
    )
    .await?;
    if let Some(cache) = decoded_column_cache {
        for location in locations {
            cache.invalidate_location(&location);
        }
    }

    // The name may be created again: nothing recorded about the dropped table
    // (an Unavailable mark and its cause) applies to the new one.
    rust_olap::health::remove(recovery, table_name)?;
    println!("Dropped table '{table_name}'");
    Ok(())
}

pub async fn handle_create(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &rust_olap::iceberg_sink::IcebergSink,
    args: &str,
) -> Result<()> {
    let (table_name, schema_json, upsert_json) = parse_create_args(args)?;

    let field_defs: Vec<FieldDef> =
        serde_json::from_str(&schema_json).context("failed to parse schema JSON")?;

    if field_defs.is_empty() {
        bail!("schema must have at least one field");
    }

    let fields: Vec<datafusion::arrow::datatypes::Field> = field_defs
        .iter()
        .map(FieldDef::to_arrow_field)
        .collect::<anyhow::Result<_>>()?;

    let schema = datafusion::arrow::datatypes::Schema::new(fields);

    let upsert_config: Option<UpsertConfig> = upsert_json
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .context("failed to parse upsert config JSON")?;

    sink.create_table(
        catalog,
        &table_name,
        &schema,
        TableSettings {
            upsert: upsert_config,
            ..TableSettings::default()
        },
    )
    .await?;

    println!("Created table '{table_name}'");
    Ok(())
}

fn parse_create_args(args: &str) -> Result<(String, String, Option<String>)> {
    let args = args.trim();
    let space_idx = args
        .find(char::is_whitespace)
        .context("Usage: .create <table_name> '<schema_json>' [--upsert '<upsert_json>']")?;

    let table_name = args[..space_idx].to_owned();
    let rest = args[space_idx..].trim();

    let (schema_json, rest) =
        extract_single_quoted(rest).context("schema JSON must be wrapped in single quotes")?;

    let upsert_json = if let Some(after_flag) = rest.strip_prefix("--upsert") {
        let (json, _) = extract_single_quoted(after_flag.trim())
            .context("upsert JSON must be wrapped in single quotes")?;
        Some(json)
    } else {
        None
    };

    Ok((table_name, schema_json, upsert_json))
}

pub(super) fn extract_single_quoted(s: &str) -> Option<(String, &str)> {
    let s = s.trim();
    let s = s.strip_prefix('\'')?;
    let end = s.find('\'')?;
    let content = s[..end].to_owned();
    let rest = s[end + 1..].trim();
    Some((content, rest))
}

#[cfg(test)]
mod lifetime_drop_tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use rust_olap::reader_retirement::{NativeRetirementAuthority, install_writer_gate};

    /// A catalog with table `hot` and a writer gate over the writer's default sink
    /// (file catalog, local warehouse), which it returns for the test to drop through.
    async fn fixture(
        root: &Path,
    ) -> Result<(
        Arc<RwLock<Catalog>>,
        Arc<rust_olap::iceberg_sink::IcebergSink>,
    )> {
        let mut catalog = Catalog::new(root);
        let policy = rust_olap::read_lifetime::ReaderPolicy::new("drop-test".into(), 1000, 4000)?;
        catalog.set_reader_policy(&policy)?;
        let catalog = Arc::new(RwLock::new(catalog));
        let sink = Arc::new(
            rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
                root, None, "flaredb", None,
            )
            .await?
            .with_reader_policy(policy.clone())?,
        );
        sink.create_table(
            &catalog,
            "hot",
            &Schema::new(vec![Field::new("id", DataType::Int64, false)]),
            TableSettings::default(),
        )
        .await?;
        std::fs::create_dir_all(root.join("tables/hot"))?;
        std::fs::write(root.join("tables/hot/hot-marker"), b"live")?;
        install_writer_gate(
            root,
            policy.clone(),
            true,
            Arc::new(NativeRetirementAuthority {
                data_dir: root.to_owned(),
                policy: policy.clone(),
                owned: Arc::new(rust_olap::owned_retirement::OwnedRetirementAuthority {
                    sink: Arc::clone(&sink),
                    policy,
                }),
            }),
        )?;
        Ok((catalog, sink))
    }

    #[tokio::test]
    async fn legacy_native_drop_removes_visibility_and_retains_unknown_policy_data() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut native = Catalog::new(root.path());
        native.create_table(
            "legacy",
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        )?;
        let uuid = native.get_table("legacy").unwrap().table_uuid().to_owned();
        std::fs::create_dir_all(root.path().join("tables/legacy"))?;
        std::fs::write(root.path().join("tables/legacy/data.parquet"), b"retained")?;
        let catalog = Arc::new(RwLock::new(native));
        let sink = Arc::new(
            rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
                root.path(),
                None,
                "flaredb",
                None,
            )
            .await?,
        );
        handle_drop(
            &catalog,
            root.path(),
            "legacy",
            None,
            &sink,
            &rust_olap::health::new_recovery_registry(),
        )
        .await?;
        assert!(catalog.read().unwrap().get_table("legacy").is_none());
        assert!(!root.path().join("tables/legacy").exists());
        let restarted = Arc::new(RwLock::new(Catalog::new(root.path())));
        assert!(restarted.read().unwrap().get_table("legacy").is_none());
        assert_eq!(
            rust_olap::storage_drop::recover_pending_drops(root.path(), &sink).await?,
            0
        );
        assert_eq!(
            std::fs::read(
                root.path()
                    .join("reader-retirement/data")
                    .join(uuid)
                    .join("data.parquet")
            )?,
            b"retained"
        );
        assert!(
            std::fs::read_dir(root.path().join("reader-retirement"))?.all(|entry| entry.is_ok_and(
                |entry| entry
                    .path()
                    .extension()
                    .is_none_or(|extension| extension != "json")
            ))
        );
        Ok(())
    }

    #[tokio::test]
    async fn hot_only_drop_with_configured_sink_and_recreate_uses_distinct_uuid() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;
        let old = catalog
            .read()
            .unwrap()
            .get_table("hot")
            .unwrap()
            .table_uuid()
            .to_owned();
        handle_drop(
            &catalog,
            root.path(),
            "hot",
            None,
            &sink,
            &rust_olap::health::new_recovery_registry(),
        )
        .await?;
        assert!(catalog.read().unwrap().get_table("hot").is_none());
        assert!(
            root.path()
                .join("reader-retirement/data")
                .join(&old)
                .join("hot-marker")
                .exists()
        );
        catalog.write().unwrap().create_table(
            "hot",
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        )?;
        assert_ne!(
            catalog
                .read()
                .unwrap()
                .get_table("hot")
                .unwrap()
                .table_uuid(),
            old
        );
        Ok(())
    }

    /// `.load t`, `.drop t`, `.load t` in one session: the sink fences the dropped
    /// generation, and the table the second load creates has a generation of its
    /// own.
    #[tokio::test]
    async fn a_table_loads_after_a_drop_of_the_same_name_in_one_session() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (catalog, _plain_sink) = fixture(root.path()).await?;
        let (sink, _fault, _) = owned_fixture(root.path(), &catalog).await?;
        let csv = root.path().join("hot.csv");
        std::fs::write(&csv, "id\n7\n")?;
        let registries = rust_olap::file_load::LoadRegistries::default();
        let load = || {
            rust_olap::file_load::load_file(&catalog, root.path(), &csv, "hot", &sink, &registries)
        };

        handle_drop(
            &catalog,
            root.path(),
            "hot",
            None,
            &sink,
            &rust_olap::health::new_recovery_registry(),
        )
        .await?;
        assert_eq!(load().await?, 1);
        handle_drop(
            &catalog,
            root.path(),
            "hot",
            None,
            &sink,
            &rust_olap::health::new_recovery_registry(),
        )
        .await?;
        assert_eq!(load().await?, 1, "the same name loads again after a drop");
        assert_eq!(
            catalog
                .read()
                .unwrap()
                .get_table("hot")
                .unwrap()
                .segments()
                .len(),
            1
        );
        Ok(())
    }

    #[derive(Debug)]
    struct FaultCatalog {
        inner: Arc<dyn iceberg::Catalog>,
        pause: std::sync::atomic::AtomicBool,
        lose_response: std::sync::atomic::AtomicBool,
        fail_before_drop: std::sync::atomic::AtomicBool,
        recreate_after_lost_response: std::sync::atomic::AtomicBool,
        drops: std::sync::atomic::AtomicUsize,
        entered: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl iceberg::Catalog for FaultCatalog {
        async fn list_namespaces(
            &self,
            parent: Option<&iceberg::NamespaceIdent>,
        ) -> iceberg::Result<Vec<iceberg::NamespaceIdent>> {
            self.inner.list_namespaces(parent).await
        }
        async fn create_namespace(
            &self,
            namespace: &iceberg::NamespaceIdent,
            properties: std::collections::HashMap<String, String>,
        ) -> iceberg::Result<iceberg::Namespace> {
            self.inner.create_namespace(namespace, properties).await
        }
        async fn get_namespace(
            &self,
            namespace: &iceberg::NamespaceIdent,
        ) -> iceberg::Result<iceberg::Namespace> {
            self.inner.get_namespace(namespace).await
        }
        async fn namespace_exists(
            &self,
            namespace: &iceberg::NamespaceIdent,
        ) -> iceberg::Result<bool> {
            self.inner.namespace_exists(namespace).await
        }
        async fn update_namespace(
            &self,
            namespace: &iceberg::NamespaceIdent,
            properties: std::collections::HashMap<String, String>,
        ) -> iceberg::Result<()> {
            self.inner.update_namespace(namespace, properties).await
        }
        async fn drop_namespace(&self, namespace: &iceberg::NamespaceIdent) -> iceberg::Result<()> {
            self.inner.drop_namespace(namespace).await
        }
        async fn list_tables(
            &self,
            namespace: &iceberg::NamespaceIdent,
        ) -> iceberg::Result<Vec<iceberg::TableIdent>> {
            self.inner.list_tables(namespace).await
        }
        async fn create_table(
            &self,
            namespace: &iceberg::NamespaceIdent,
            creation: iceberg::TableCreation,
        ) -> iceberg::Result<iceberg::table::Table> {
            self.inner.create_table(namespace, creation).await
        }
        async fn load_table(
            &self,
            table: &iceberg::TableIdent,
        ) -> iceberg::Result<iceberg::table::Table> {
            self.inner.load_table(table).await
        }
        async fn purge_table(&self, table: &iceberg::TableIdent) -> iceberg::Result<()> {
            self.inner.purge_table(table).await
        }
        async fn table_exists(&self, table: &iceberg::TableIdent) -> iceberg::Result<bool> {
            self.inner.table_exists(table).await
        }
        async fn rename_table(
            &self,
            src: &iceberg::TableIdent,
            dest: &iceberg::TableIdent,
        ) -> iceberg::Result<()> {
            self.inner.rename_table(src, dest).await
        }
        async fn register_table(
            &self,
            table: &iceberg::TableIdent,
            metadata_location: String,
        ) -> iceberg::Result<iceberg::table::Table> {
            self.inner.register_table(table, metadata_location).await
        }
        async fn update_table(
            &self,
            commit: iceberg::TableCommit,
        ) -> iceberg::Result<iceberg::table::Table> {
            self.inner.update_table(commit).await
        }
        async fn drop_table(&self, table: &iceberg::TableIdent) -> iceberg::Result<()> {
            use std::sync::atomic::Ordering::SeqCst;
            self.drops.fetch_add(1, SeqCst);
            if self.pause.swap(false, SeqCst) {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            if self.fail_before_drop.swap(false, SeqCst) {
                return Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "DROP refused before any change",
                ));
            }
            let before = self.inner.load_table(table).await?;
            self.inner.drop_table(table).await?;
            if self.lose_response.swap(false, SeqCst) {
                if self.recreate_after_lost_response.swap(false, SeqCst) {
                    // Another client creates the name again before the caller
                    // looks at the outcome.
                    self.inner
                        .create_table(
                            &table.namespace,
                            iceberg::TableCreation::builder()
                                .name(table.name.clone())
                                .schema(before.metadata().current_schema().as_ref().clone())
                                .properties(before.metadata().properties().clone())
                                .build(),
                        )
                        .await?;
                }
                return Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "DROP response lost after authoritative success",
                ));
            }
            Ok(())
        }
    }

    fn drop_batch() -> datafusion::arrow::record_batch::RecordBatch {
        datafusion::arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                7,
            ]))],
        )
        .unwrap()
    }
    async fn owned_fixture(
        root: &Path,
        native: &Arc<RwLock<Catalog>>,
    ) -> Result<(
        Arc<rust_olap::iceberg_sink::IcebergSink>,
        Arc<FaultCatalog>,
        String,
    )> {
        use iceberg::CatalogBuilder;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        let memory = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
            .load(
                "owned",
                std::collections::HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.into(),
                    root.join("warehouse").to_string_lossy().into_owned(),
                )]),
            )
            .await?;
        iceberg::Catalog::create_namespace(
            &memory,
            &iceberg::NamespaceIdent::new("owned".into()),
            std::collections::HashMap::new(),
        )
        .await?;
        let fault = Arc::new(FaultCatalog {
            inner: Arc::new(memory),
            pause: false.into(),
            lose_response: false.into(),
            fail_before_drop: false.into(),
            recreate_after_lost_response: false.into(),
            drops: 0.into(),
            entered: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        });
        let policy = native
            .read()
            .unwrap()
            .get_table("hot")
            .unwrap()
            .reader_policy()
            .unwrap()
            .clone();
        let uuid = native
            .read()
            .unwrap()
            .get_table("hot")
            .unwrap()
            .table_uuid()
            .to_owned();
        let sink = Arc::new(
            rust_olap::iceberg_sink::IcebergSink::with_catalog(fault.clone(), "owned")
                .with_reader_policy(policy.clone())?,
        );
        let batch = drop_batch();
        sink.create_iceberg_table(
            "hot",
            batch.schema().as_ref(),
            &TableSettings::default(),
            &uuid,
        )
        .await?;
        sink.commit_segment_with_generation(
            rust_olap::iceberg_sink::SegmentCommit {
                table: "hot",
                arrow_schema: batch.schema().as_ref(),
                batches: std::slice::from_ref(&batch),
                segment_id: "hot__p0__o1",
                watermark: &rust_olap::iceberg_sink::OffsetWatermark::new("hot", vec![(0, 1)]),
                schema_id: 0,
                write_config: rust_olap::iceberg_sink::SegmentWriteConfig::default(),
            },
            &uuid,
        )
        .await?;
        install_writer_gate(
            root,
            policy.clone(),
            true,
            Arc::new(NativeRetirementAuthority {
                data_dir: root.into(),
                policy: policy.clone(),
                owned: Arc::new(rust_olap::owned_retirement::OwnedRetirementAuthority {
                    sink: Arc::clone(&sink),
                    policy: policy.clone(),
                }),
            }),
        )?;
        Ok((sink, fault, uuid))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn owned_drop_boundary_rejects_queued_original_generation_seal_and_preserves_admitted_read()
    -> Result<()> {
        let root = tempfile::tempdir()?;
        let (native, _plain_sink) = fixture(root.path()).await?;
        let (sink, fault, uuid) = owned_fixture(root.path(), &native).await?;
        let csv = root.path().join("cold.csv");
        std::fs::write(&csv, "id\n7\n")?;
        let (schema, batches) = rust_olap::segment::read_source_batches(&csv, None).await?;
        let segment = rust_olap::file_load::seal_loaded(
            &sink,
            rust_olap::file_load::LoadedSegment {
                batches,
                table_name: "hot",
                data_dir: root.path(),
                schema,
                indexes: rust_olap::ingestion::flush::SealIndexConfig::default(),
                native_uuid: Some(&uuid),
                write_config: rust_olap::iceberg_sink::SegmentWriteConfig::default(),
            },
        )
        .await?
        .expect("the file has a row");
        let data_file = std::path::PathBuf::from(segment.parquet_location.clone());
        native.write().unwrap().add_segment("hot", segment)?;
        let schema = rust_olap::schema_provider::OlapSchema::new(
            native.clone(),
            Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
            Arc::new(rust_olap::index_cache::BloomFilterCache::new(0)),
            None,
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        #[derive(Debug)]
        struct FixedReaderClock;
        impl rust_olap::read_lifetime::ReaderClock for FixedReaderClock {
            fn now_ns(
                &self,
            ) -> std::result::Result<u64, rust_olap::read_lifetime::ReadLifetimeError> {
                Ok(1)
            }
        }
        let token = rust_olap::read_lifetime::ReadLifetime::with_clock(
            std::time::Duration::from_secs(1),
            Arc::new(FixedReaderClock),
        )?;
        let admitted = schema
            .admit_native(
                "hot",
                token.clone(),
                std::time::Duration::from_secs(1),
                sink.clone(),
            )
            .await?
            .unwrap();
        fault.pause.store(true, std::sync::atomic::Ordering::SeqCst);
        let dropped_native = native.clone();
        let dropped_sink = sink.clone();
        let dropped_root = root.path().to_owned();
        let dropping = tokio::spawn(async move {
            handle_drop(
                &dropped_native,
                &dropped_root,
                "hot",
                None,
                &dropped_sink,
                &rust_olap::health::new_recovery_registry(),
            )
            .await
        });
        fault.entered.notified().await;
        let sealing_sink = sink.clone();
        let original_uuid = uuid.clone();
        let queued = tokio::spawn(async move {
            let batch = drop_batch();
            sealing_sink
                .commit_segment_with_generation(
                    rust_olap::iceberg_sink::SegmentCommit {
                        table: "hot",
                        arrow_schema: batch.schema().as_ref(),
                        batches: std::slice::from_ref(&batch),
                        segment_id: "hot__p0__o2",
                        watermark: &rust_olap::iceberg_sink::OffsetWatermark::new(
                            "hot",
                            vec![(0, 2)],
                        ),
                        schema_id: 0,
                        write_config: rust_olap::iceberg_sink::SegmentWriteConfig::default(),
                    },
                    &original_uuid,
                )
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        assert!(
            !queued.is_finished(),
            "seal must wait for shared publication serialization"
        );
        fault.resume.notify_one();
        dropping.await??;
        assert!(
            queued.await?.is_err(),
            "queued old-generation seal recreated dropped owned table"
        );
        let ctx = datafusion::prelude::SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_extension(token),
        );
        ctx.register_table("hot", admitted.provider)?;
        let batches = ctx.sql("SELECT id FROM hot").await?.collect().await?;
        assert_eq!(
            batches
                .iter()
                .map(datafusion::arrow::record_batch::RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
        assert!(native.read().unwrap().get_table("hot").is_none());
        assert!(
            !sink
                .catalog()
                .table_exists(&iceberg::TableIdent::new(
                    sink.namespace().clone(),
                    "hot".into()
                ))
                .await?
        );
        assert!(
            data_file.exists(),
            "the owned drop must not retire a file an admitted read still holds"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn owned_drop_response_lost_replays_durable_pending_without_redeleting() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (native, _plain_sink) = fixture(root.path()).await?;
        let (sink, fault, _) = owned_fixture(root.path(), &native).await?;
        fault
            .lose_response
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(
            handle_drop(
                &native,
                root.path(),
                "hot",
                None,
                &sink,
                &rust_olap::health::new_recovery_registry()
            )
            .await
            .is_err()
        );
        assert!(native.read().unwrap().get_table("hot").is_none());
        assert_eq!(
            std::fs::read_dir(root.path().join("reader-pending-drops"))?.count(),
            1
        );
        assert_eq!(
            rust_olap::storage_drop::recover_pending_drops(root.path(), &sink).await?,
            1
        );
        assert_eq!(
            std::fs::read_dir(root.path().join("reader-pending-drops"))?.count(),
            0
        );
        assert_eq!(fault.drops.load(std::sync::atomic::Ordering::SeqCst), 1);
        Ok(())
    }

    /// DROP is durable once the Iceberg table is dropped: a restart (memory rebuilt
    /// from Iceberg alone) no longer has the table, and a table created again under
    /// the name is empty.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_dropped_table_stays_dropped_after_a_restart_and_a_recreated_one_is_empty()
    -> Result<()> {
        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;
        let csv = root.path().join("cold.csv");
        std::fs::write(&csv, "id\n7\n8\n")?;
        let registries = rust_olap::file_load::LoadRegistries::default();
        rust_olap::file_load::load_file(&catalog, root.path(), &csv, "cold", &sink, &registries)
            .await?;
        assert_eq!(
            catalog
                .read()
                .unwrap()
                .get_table("cold")
                .unwrap()
                .segments()
                .len(),
            1
        );
        handle_drop(
            &catalog,
            root.path(),
            "cold",
            None,
            &sink,
            &rust_olap::health::new_recovery_registry(),
        )
        .await?;

        // The restart: nothing in memory; Iceberg alone decides what exists.
        let mut restarted = Catalog::new(root.path());
        restarted.set_reader_policy(&rust_olap::read_lifetime::ReaderPolicy::new(
            "drop-test".into(),
            1000,
            4000,
        )?)?;
        let restarted = Arc::new(RwLock::new(restarted));
        let failures =
            rust_olap::committed_recovery::load_catalog_from_iceberg(&restarted, &sink).await?;
        assert!(failures.is_empty(), "{failures:?}");
        assert!(restarted.read().unwrap().get_table("cold").is_none());

        sink.create_table(
            &restarted,
            "cold",
            &Schema::new(vec![Field::new("id", DataType::Int64, true)]),
            TableSettings::default(),
        )
        .await?;
        let committed = sink.capture_committed_snapshot("cold").await?;
        assert!(
            committed.is_none_or(|view| view.data_files.is_empty()),
            "a table created again under the name holds none of the dropped table's rows"
        );
        assert!(
            restarted
                .read()
                .unwrap()
                .get_table("cold")
                .unwrap()
                .segments()
                .is_empty()
        );
        Ok(())
    }

    /// A DROP whose outcome was unknown leaves its descriptor; if the name is
    /// created again before the restart, the restart finishes the old DROP without
    /// touching the new table and without failing startup.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_pending_drop_of_a_recreated_name_is_finished_without_touching_the_new_table()
    -> Result<()> {
        let root = tempfile::tempdir()?;
        let (native, _plain_sink) = fixture(root.path()).await?;
        let (sink, fault, _) = owned_fixture(root.path(), &native).await?;
        fault
            .lose_response
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(
            handle_drop(
                &native,
                root.path(),
                "hot",
                None,
                &sink,
                &rust_olap::health::new_recovery_registry()
            )
            .await
            .is_err()
        );
        assert_eq!(
            std::fs::read_dir(root.path().join("reader-pending-drops"))?.count(),
            1
        );
        // The name is created again before the restart.
        let batch = drop_batch();
        let recreated = sink
            .create_iceberg_table(
                "hot",
                batch.schema().as_ref(),
                &TableSettings::default(),
                "recreated-generation",
            )
            .await?;
        assert_eq!(
            rust_olap::storage_drop::recover_pending_drops(root.path(), &sink).await?,
            1
        );
        assert_eq!(
            std::fs::read_dir(root.path().join("reader-pending-drops"))?.count(),
            0
        );
        let still = sink.load_owned_table("hot").await?;
        assert_eq!(still.metadata().uuid(), recreated.metadata().uuid());
        assert_eq!(fault.drops.load(std::sync::atomic::Ordering::SeqCst), 1);
        Ok(())
    }

    /// The response of a DROP that succeeded is lost and another client creates the
    /// name again before the caller checks: the table now there is not the one that
    /// was dropped, so the DROP rolls forward (nothing is restored, the dropped
    /// generation stays fenced, the new table is untouched).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lost_drop_response_followed_by_a_recreation_rolls_forward() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (native, _plain_sink) = fixture(root.path()).await?;
        let (sink, fault, uuid) = owned_fixture(root.path(), &native).await?;
        fault
            .lose_response
            .store(true, std::sync::atomic::Ordering::SeqCst);
        fault
            .recreate_after_lost_response
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(
            handle_drop(
                &native,
                root.path(),
                "hot",
                None,
                &sink,
                &rust_olap::health::new_recovery_registry()
            )
            .await
            .is_err()
        );
        assert!(
            native.read().unwrap().get_table("hot").is_none(),
            "the dropped table leaves memory"
        );
        assert!(
            !root.path().join("tables/hot/hot-marker").exists(),
            "the dropped generation's files are not restored"
        );
        assert_eq!(
            std::fs::read_dir(root.path().join("reader-pending-drops"))?.count(),
            1,
            "the descriptor stays for the restart"
        );
        assert!(
            sink.catalog()
                .table_exists(&iceberg::TableIdent::new(
                    sink.namespace().clone(),
                    "hot".into()
                ))
                .await?,
            "the recreated table is untouched"
        );
        // A seal of the dropped generation is still refused.
        let csv = root.path().join("old.csv");
        std::fs::write(&csv, "id\n7\n")?;
        let (schema, batches) = rust_olap::segment::read_source_batches(&csv, None).await?;
        let sealed = rust_olap::file_load::seal_loaded(
            &sink,
            rust_olap::file_load::LoadedSegment {
                batches,
                table_name: "hot",
                data_dir: root.path(),
                schema,
                indexes: rust_olap::ingestion::flush::SealIndexConfig::default(),
                native_uuid: Some(&uuid),
                write_config: rust_olap::iceberg_sink::SegmentWriteConfig::default(),
            },
        )
        .await;
        assert!(sealed.is_err(), "the old generation stays fenced");
        Ok(())
    }

    /// A DROP the Iceberg catalog refuses changes nothing: the table stays in
    /// memory and in Iceberg, its files are back where they were and no pending
    /// descriptor remains.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_refused_drop_publication_restores_catalog_and_storage() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (native, _plain_sink) = fixture(root.path()).await?;
        let (sink, fault, uuid) = owned_fixture(root.path(), &native).await?;
        fault
            .fail_before_drop
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(
            handle_drop(
                &native,
                root.path(),
                "hot",
                None,
                &sink,
                &rust_olap::health::new_recovery_registry()
            )
            .await
            .is_err()
        );
        assert_eq!(fault.drops.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            native
                .read()
                .unwrap()
                .get_table("hot")
                .unwrap()
                .table_uuid(),
            uuid
        );
        assert!(
            sink.catalog()
                .table_exists(&iceberg::TableIdent::new(
                    sink.namespace().clone(),
                    "hot".into()
                ))
                .await?
        );
        assert!(root.path().join("tables/hot/hot-marker").exists());
        assert!(
            !root
                .path()
                .join("reader-retirement/data")
                .join(&uuid)
                .exists()
        );
        assert_eq!(
            std::fs::read_dir(root.path().join("reader-pending-drops"))?.count(),
            0
        );

        // The table gains a segment, and the same DROP is tried again: the refused
        // attempt left nothing that makes the retry conflict.
        let csv = root.path().join("cold.csv");
        std::fs::write(&csv, "id\n7\n")?;
        let (schema, batches) = rust_olap::segment::read_source_batches(&csv, None).await?;
        let segment = rust_olap::file_load::seal_loaded(
            &sink,
            rust_olap::file_load::LoadedSegment {
                batches,
                table_name: "hot",
                data_dir: root.path(),
                schema,
                indexes: rust_olap::ingestion::flush::SealIndexConfig::default(),
                native_uuid: Some(&uuid),
                write_config: rust_olap::iceberg_sink::SegmentWriteConfig::default(),
            },
        )
        .await?
        .expect("the file has a row");
        native.write().unwrap().add_segment("hot", segment)?;
        handle_drop(
            &native,
            root.path(),
            "hot",
            None,
            &sink,
            &rust_olap::health::new_recovery_registry(),
        )
        .await?;
        assert!(native.read().unwrap().get_table("hot").is_none());
        assert_eq!(fault.drops.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(
            std::fs::read_dir(root.path().join("reader-pending-drops"))?.count(),
            0
        );
        Ok(())
    }
}
