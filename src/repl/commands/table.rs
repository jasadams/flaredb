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
    registries: rust_olap::storage_drop::DropRegistries<'_>,
) -> Result<()> {
    let locations = rust_olap::storage_drop::drop_table(
        Arc::clone(catalog),
        data_dir.to_owned(),
        table_name.to_owned(),
        Arc::clone(sink),
        registries,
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
mod drop_tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use rust_olap::catalog::{Catalog, SegmentMetadata};
    use rust_olap::iceberg_sink::IcebergSink;
    use rust_olap::ingestion::mutable_table_provider::{
        MutableTableProvider, get_table_provider, new_table_provider_registry,
        register_table_provider,
    };
    use rust_olap::query_exec::MutableSegmentsRegistry;
    use rust_olap::storage_drop::DropRegistries;
    use rust_olap::table_provider::SegmentTable;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]))
    }

    /// A file-catalog sink and an in-memory catalog holding table `t`, created in
    /// both.
    async fn fixture(root: &Path) -> Result<(Arc<RwLock<Catalog>>, Arc<IcebergSink>)> {
        let catalog = Arc::new(RwLock::new(Catalog::new(root)));
        let sink = Arc::new(
            rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
                root, None, "flaredb", None,
            )
            .await?,
        );
        sink.create_table(&catalog, "t", &schema(), TableSettings::default())
            .await?;
        Ok((catalog, sink))
    }

    async fn drop_t(
        catalog: &Arc<RwLock<Catalog>>,
        root: &Path,
        sink: &Arc<IcebergSink>,
        registries: DropRegistries<'_>,
    ) -> Result<()> {
        handle_drop(
            catalog,
            root,
            "t",
            None,
            sink,
            &rust_olap::health::new_recovery_registry(),
            registries,
        )
        .await
    }

    /// Done when: after `DROP TABLE t`, `tables/t` is gone and `t` is not in the
    /// Iceberg catalog; after a restart it stays gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_drop_deletes_the_local_directory_and_the_iceberg_table() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;
        let csv = root.path().join("rows.csv");
        std::fs::write(&csv, "id\n7\n8\n")?;
        let loaded = rust_olap::file_load::load_file(
            &catalog,
            root.path(),
            &csv,
            "t",
            &sink,
            &rust_olap::file_load::LoadRegistries::default(),
        )
        .await?;
        assert_eq!(loaded, 2);
        let table_dir = root.path().join("tables").join("t");
        assert!(table_dir.exists(), "the seal wrote local index state");

        drop_t(&catalog, root.path(), &sink, DropRegistries::default()).await?;

        assert!(catalog.read().unwrap().get_table("t").is_none());
        assert!(
            !table_dir.exists(),
            "DROP deletes the local table directory"
        );
        assert!(
            !sink
                .catalog()
                .table_exists(&iceberg::TableIdent::new(
                    sink.namespace().clone(),
                    "t".into()
                ))
                .await?,
            "DROP removes the table from the Iceberg catalog"
        );

        // The restart: nothing in memory; Iceberg alone decides what exists.
        let restarted = Arc::new(RwLock::new(Catalog::new(root.path())));
        let failures =
            rust_olap::committed_recovery::load_catalog_from_iceberg(&restarted, &sink).await?;
        assert!(failures.is_empty(), "{failures:?}");
        assert!(
            restarted.read().unwrap().get_table("t").is_none(),
            "the dropped table stays gone after a restart"
        );

        sink.create_table(&restarted, "t", &schema(), TableSettings::default())
            .await?;
        let committed = sink.capture_committed_snapshot("t").await?;
        assert!(
            committed.is_none_or(|view| view.data_files.is_empty()),
            "a table created again under the name holds none of the dropped table's rows"
        );
        Ok(())
    }

    /// Also fixed: DROP releases the table's validity bitmaps, upsert manager,
    /// published provider (snapshot cell) and mutable segment lists.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_drop_releases_the_table_registries() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;

        let bitmaps = rust_olap::bitmap_registry::new_bitmap_registry();
        rust_olap::bitmap_registry::register_bitmap(
            &bitmaps,
            "t",
            "segment",
            roaring::RoaringBitmap::new(),
        )?;
        let pk_index = rust_olap::upsert::new_pk_index_registry();
        pk_index.write().unwrap().insert(
            "t".to_owned(),
            Arc::new(std::sync::Mutex::new(
                rust_olap::upsert::manager::PartitionUpsertManager::new(vec!["id".to_owned()]),
            )),
        );
        let providers = new_table_provider_registry();
        let mutable_segments = Arc::new(RwLock::new(Vec::new()));
        let cache = Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0));
        let provider = MutableTableProvider::new(
            schema(),
            Arc::new(SegmentTable::new(schema(), Vec::new(), Arc::clone(&cache))),
            Arc::clone(&mutable_segments),
            cache,
        )?;
        register_table_provider(&providers, "t", Arc::new(provider))?;
        let mutable_registry: MutableSegmentsRegistry = Arc::new(RwLock::new(
            std::collections::HashMap::from([("t".to_owned(), mutable_segments)]),
        ));

        drop_t(
            &catalog,
            root.path(),
            &sink,
            DropRegistries {
                bitmaps: Some(&bitmaps),
                pk_index: Some(&pk_index),
                table_providers: Some(&providers),
                mutable_segments: Some(&mutable_registry),
            },
        )
        .await?;

        assert!(
            rust_olap::bitmap_registry::get_bitmap(&bitmaps, "t", "segment").is_none(),
            "validity bitmaps must not outlive the table"
        );
        assert!(
            pk_index.read().unwrap().get("t").is_none(),
            "the upsert key index must not outlive the table"
        );
        assert!(
            get_table_provider(&providers, "t").is_none(),
            "the published provider and its snapshot cell must be released"
        );
        assert!(
            mutable_registry.read().unwrap().get("t").is_none(),
            "the mutable segment lists must be released"
        );
        Ok(())
    }

    /// `.load t`, `.drop t`, `.load t` in one session: the dropped generation is
    /// fenced and the table the second load creates has a generation of its own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_loads_after_a_drop_of_the_same_name_in_one_session() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;
        let csv = root.path().join("rows.csv");
        std::fs::write(&csv, "id\n7\n")?;
        let registries = rust_olap::file_load::LoadRegistries::default();
        let load = || {
            rust_olap::file_load::load_file(&catalog, root.path(), &csv, "t", &sink, &registries)
        };

        drop_t(&catalog, root.path(), &sink, DropRegistries::default()).await?;
        assert_eq!(load().await?, 1);
        drop_t(&catalog, root.path(), &sink, DropRegistries::default()).await?;
        assert_eq!(load().await?, 1, "the same name loads again after a drop");
        assert_eq!(
            catalog
                .read()
                .unwrap()
                .get_table("t")
                .unwrap()
                .segments()
                .len(),
            1
        );
        Ok(())
    }

    fn write_local_segment(
        dir: &Path,
        schema: &Arc<Schema>,
        start: i64,
        rows: usize,
    ) -> Result<SegmentMetadata> {
        std::fs::create_dir_all(dir)?;
        let ids: Vec<i64> = (0..i64::try_from(rows)?).map(|row| start + row).collect();
        let batch =
            RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(Int64Array::from(ids))])?;
        let file = dir.join("data.parquet");
        let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(&file)?,
            Arc::clone(schema),
            None,
        )?;
        writer.write(&batch)?;
        writer.close()?;
        Ok(SegmentMetadata {
            id: dir
                .file_name()
                .context("segment directory has a name")?
                .to_string_lossy()
                .into_owned(),
            row_count: rows,
            size_bytes: std::fs::metadata(&file)?.len(),
            parquet_location: file.to_string_lossy().into_owned(),
            indexes: rust_olap::index_state::SegmentIndexes::default(),
        })
    }

    /// A query accepted before its table is dropped may fail while it scans,
    /// but only with a clean not-found: never a panic or a hang.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_query_running_when_the_table_is_dropped_fails_cleanly() -> Result<()> {
        const ROWS: usize = 4096;
        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;
        let schema = schema();
        let table_dir = root.path().join("tables").join("t");
        for (index, name) in ["first", "second"].iter().enumerate() {
            let segment = write_local_segment(
                &table_dir.join(name),
                &schema,
                i64::try_from(index)? * 1_000_000,
                ROWS,
            )?;
            catalog.write().unwrap().add_segment("t", segment)?;
        }
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        ctx.catalog("datafusion")
            .context("datafusion catalog")?
            .register_schema(
                "public",
                Arc::new(rust_olap::schema_provider::OlapSchema::new(
                    Arc::clone(&catalog),
                    Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
                    Arc::new(rust_olap::index_cache::BloomFilterCache::new(0)),
                    None,
                    Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(16)),
                )),
            )?;

        // The query is accepted while `t` exists; its physical scan runs after
        // the drop deleted the table's local directory.
        let running = ctx.sql("SELECT id FROM t").await?;
        drop_t(&catalog, root.path(), &sink, DropRegistries::default()).await?;
        assert!(
            !root.path().join("tables/t/first/data.parquet").exists(),
            "the segment input is gone before the scan starts"
        );
        let error = tokio::time::timeout(std::time::Duration::from_secs(5), running.collect())
            .await
            .expect("the query must finish or fail, never hang")
            .expect_err("the scan of a deleted input must fail");
        let message = format!("{error:#}").to_lowercase();
        assert!(
            message.contains("no such file")
                || message.contains("not found")
                || message.contains("resolve immutable file")
                || message.contains("object store"),
            "the query failed with a clean not-found error, not: {message}"
        );
        Ok(())
    }

    /// An Iceberg catalog whose `drop_table` can be made to fail once before
    /// changing anything.
    #[derive(Debug)]
    struct FaultCatalog {
        inner: Arc<dyn iceberg::Catalog>,
        fail_drop: std::sync::atomic::AtomicBool,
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
            if self
                .fail_drop
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "DROP refused before any change",
                ));
            }
            self.inner.drop_table(table).await
        }
    }

    async fn owned_fixture(
        root: &Path,
    ) -> Result<(Arc<RwLock<Catalog>>, Arc<IcebergSink>, Arc<FaultCatalog>)> {
        use iceberg::CatalogBuilder as _;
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
            fail_drop: true.into(),
        });
        let sink = Arc::new(IcebergSink::with_catalog(fault.clone(), "owned"));
        let table = sink
            .create_iceberg_table("t", &schema(), &TableSettings::default(), "native-uuid")
            .await?;
        let mut catalog = Catalog::new(root);
        catalog.install_iceberg_table(
            "t",
            schema(),
            TableSettings::default(),
            &table.metadata().uuid().to_string(),
        )?;
        std::fs::create_dir_all(root.join("tables/t/segment"))?;
        Ok((Arc::new(RwLock::new(catalog)), sink, fault))
    }

    /// An Iceberg catalog that refuses the drop changes nothing: the table stays
    /// in memory, in Iceberg and on disk, and the DROP can be retried.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_iceberg_drop_restores_the_in_memory_table() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (catalog, sink, _fault) = owned_fixture(root.path()).await?;
        let error = drop_t(&catalog, root.path(), &sink, DropRegistries::default())
            .await
            .expect_err("the Iceberg drop was refused");
        assert!(
            format!("{error:#}").contains("still in Iceberg"),
            "the error says the table was not dropped: {error:#}"
        );
        assert!(
            catalog.read().unwrap().get_table("t").is_some(),
            "a refused DROP restores the in-memory table"
        );
        assert!(
            sink.catalog()
                .table_exists(&iceberg::TableIdent::new(
                    sink.namespace().clone(),
                    "t".into()
                ))
                .await?,
            "the Iceberg table was never dropped"
        );
        assert!(
            root.path().join("tables/t/segment").exists(),
            "a refused DROP keeps the local directory"
        );

        drop_t(&catalog, root.path(), &sink, DropRegistries::default()).await?;
        assert!(catalog.read().unwrap().get_table("t").is_none());
        assert!(!root.path().join("tables/t").exists());
        assert!(
            !sink
                .catalog()
                .table_exists(&iceberg::TableIdent::new(
                    sink.namespace().clone(),
                    "t".into()
                ))
                .await?
        );
        Ok(())
    }
}
