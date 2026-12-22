use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};

use rust_olap::bitmap_registry::{BitmapRegistry, table_validity};
use rust_olap::catalog::{Catalog, FieldDef};
use rust_olap::health::unavailable_cause_nonblocking;
use rust_olap::ingestion::mutable_table_provider::{TableProviderRegistry, get_table_provider};
use rust_olap::table_settings::TableSettings;
use rust_olap::table_snapshot::RowCounts;
use rust_olap::upsert::UpsertConfig;

pub fn handle_tables(
    catalog: &Arc<RwLock<Catalog>>,
    providers: &TableProviderRegistry,
    bitmaps: &BitmapRegistry,
    recovery: &rust_olap::health::RecoveryRegistry,
) -> Result<()> {
    let lines = table_lines(catalog, providers, bitmaps, recovery)?;
    if lines.is_empty() {
        println!("No tables registered. Use .load <path> <table_name>");
    }
    for line in lines {
        println!("{line}");
    }
    Ok(())
}

/// One `.tables` line per table, in name order. The row count is the rows a
/// query sees; rows an upsert replaced that are still stored are named apart.
///
/// Counted from memory alone: the published snapshot of a table that has a live
/// provider (one publication, so a seal in progress cannot mix two states),
/// otherwise the catalog's segments and the validity bitmaps. A table that
/// could not be rebuilt has no rows in memory, so its line gives the cause
/// instead of a count.
fn table_lines(
    catalog: &Arc<RwLock<Catalog>>,
    providers: &TableProviderRegistry,
    bitmaps: &BitmapRegistry,
    recovery: &rust_olap::health::RecoveryRegistry,
) -> Result<Vec<String>> {
    // Owned copies, so the catalog lock is not held while snapshots are read.
    let mut tables: Vec<_> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                cat.get_table(name)
                    .map(|table| (name.to_owned(), table.segments().to_vec()))
            })
            .collect()
    };
    tables.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    tables
        .into_iter()
        .map(|(name, sealed)| {
            if let Some(cause) = unavailable_cause_nonblocking(recovery, &name) {
                return Ok(format!("  {name}  (unavailable: {cause})"));
            }
            let (segments, rows) = if let Some(provider) = get_table_provider(providers, &name) {
                let snapshot = provider.snapshot()?;
                (snapshot.sealed_metadata().len(), snapshot.row_counts()?)
            } else {
                let validity = table_validity(bitmaps, &name)?;
                (sealed.len(), RowCounts::sealed(&sealed, validity.as_ref())?)
            };
            let superseded = if rows.superseded == 0 {
                String::new()
            } else {
                format!("; {} superseded rows still stored", rows.superseded)
            };
            Ok(format!(
                "  {name}  ({segments} segments, {} rows{superseded})",
                rows.live
            ))
        })
        .collect()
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
    let dropped = rust_olap::storage_drop::drop_table(
        Arc::clone(catalog),
        data_dir.to_owned(),
        table_name.to_owned(),
        Arc::clone(sink),
        registries,
    )
    .await;
    match dropped {
        Ok(locations) => {
            cleanup_dropped_table(decoded_column_cache, recovery, table_name, &locations)?;
            println!("Dropped table '{table_name}'");
            Ok(())
        }
        Err(error) => {
            // The table has left memory and its Iceberg table is gone or its
            // outcome is unknown: the name is no longer served, so its cache
            // entries and recovery mark must not outlive it either.
            if let Some(step) =
                error.downcast_ref::<rust_olap::storage_drop::DropAfterDurableStep>()
            {
                cleanup_dropped_table(decoded_column_cache, recovery, table_name, &step.locations)?;
            }
            Err(error)
        }
    }
}

/// Drop the name's disposable state: decoded-cache entries for its data files
/// and its recovery mark. The name may be created again, and nothing recorded
/// about the dropped table applies to the new one.
fn cleanup_dropped_table(
    cache: Option<&rust_olap::column_cache::DecodedColumnCache>,
    recovery: &rust_olap::health::RecoveryRegistry,
    table_name: &str,
    locations: &[String],
) -> Result<()> {
    if let Some(cache) = cache {
        for location in locations {
            cache.invalidate_location(location);
        }
    }
    rust_olap::health::remove(recovery, table_name)
}

pub async fn handle_create(
    catalog: &Arc<RwLock<Catalog>>,
    sink: &rust_olap::iceberg_sink::IcebergSink,
    pk_index: &rust_olap::upsert::PkIndexRegistry,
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

    // An upsert table's key index (its keyspace and its memtable memory in the
    // shared pool) is reserved first, so a pool that cannot cover it refuses the
    // table before anything is created; a failed create gives it back.
    let reserved = match upsert_config.as_ref() {
        Some(upsert) if pk_index.get(&table_name)?.is_none() => {
            pk_index.reserve_table(&table_name, upsert)?;
            true
        }
        _ => false,
    };
    let created = sink
        .create_table(
            catalog,
            &table_name,
            &schema,
            TableSettings {
                upsert: upsert_config,
                ..TableSettings::default()
            },
        )
        .await;
    if let Err(error) = created {
        if reserved {
            pk_index.release_table(&table_name)?;
        }
        return Err(error);
    }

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

    let (upsert_json, rest) = match rest.strip_prefix("--upsert") {
        Some(after_flag) => {
            let (json, rest) = extract_single_quoted(after_flag.trim())
                .context("upsert JSON must be wrapped in single quotes")?;
            (Some(json), rest)
        }
        None => (None, rest),
    };
    anyhow::ensure!(
        rest.is_empty(),
        "unexpected text after the .create arguments: '{rest}'"
    );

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
    use crate::test_support::FaultCatalog;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use futures::StreamExt as _;
    use rust_olap::catalog::Catalog;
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

    /// Empty per-table registries for tests that do not exercise the release.
    struct TestRegistries {
        bitmaps: rust_olap::bitmap_registry::BitmapRegistry,
        pk_index: rust_olap::upsert::PkIndexRegistry,
        table_providers: rust_olap::ingestion::mutable_table_provider::TableProviderRegistry,
        mutable_segments: MutableSegmentsRegistry,
        health: rust_olap::health::HealthRegistry,
    }

    impl TestRegistries {
        fn new() -> Self {
            Self {
                bitmaps: rust_olap::bitmap_registry::new_bitmap_registry(),
                pk_index: rust_olap::upsert::new_temporary_pk_index_registry()
                    .expect("temporary key store"),
                table_providers: new_table_provider_registry(),
                mutable_segments: Arc::new(RwLock::new(std::collections::HashMap::new())),
                health: Arc::new(RwLock::new(std::collections::HashMap::new())),
            }
        }

        fn view(&self) -> DropRegistries<'_> {
            DropRegistries {
                bitmaps: &self.bitmaps,
                pk_index: &self.pk_index,
                table_providers: &self.table_providers,
                mutable_segments: &self.mutable_segments,
                health: &self.health,
            }
        }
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
            &rust_olap::file_load::LoadRegistries::temporary().expect("temporary key store"),
        )
        .await?;
        assert_eq!(loaded, 2);
        let table_dir = root.path().join("tables").join("t");
        assert!(table_dir.exists(), "the seal wrote local index state");

        drop_t(&catalog, root.path(), &sink, TestRegistries::new().view()).await?;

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
        let failures = rust_olap::committed_recovery::load_catalog_from_iceberg(&restarted, &sink)
            .await?
            .failures;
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

    /// `.tables` counts what `COUNT(*)` returns, and names the replaced rows
    /// that are still stored.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_tables_count_leaves_out_superseded_rows() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;
        let upsert = UpsertConfig {
            mode: rust_olap::upsert::UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        };
        let registries = rust_olap::file_load::LoadRegistries::temporary()?;
        registries.pk_index.reserve_table("u", &upsert)?;
        sink.create_table(
            &catalog,
            "u",
            &schema(),
            TableSettings {
                upsert: Some(upsert),
                ..TableSettings::default()
            },
        )
        .await?;
        for (name, content) in [("a.csv", "id\n1\n2\n3\n"), ("b.csv", "id\n2\n3\n4\n")] {
            let csv = root.path().join(name);
            std::fs::write(&csv, content)?;
            rust_olap::file_load::load_file(&catalog, root.path(), &csv, "u", &sink, &registries)
                .await?;
        }

        let recovery = rust_olap::health::RecoveryRegistry::default();
        let lines = table_lines(
            &catalog,
            &registries.providers,
            &registries.bitmaps,
            &recovery,
        )?;

        assert_eq!(
            lines,
            [
                "  t  (0 segments, 0 rows)",
                "  u  (2 segments, 4 rows; 2 superseded rows still stored)",
            ]
        );

        // A table that could not be rebuilt is not shown as an empty one.
        rust_olap::health::mark_unavailable(&recovery, "t", "a data file is missing")?;
        let lines = table_lines(
            &catalog,
            &registries.providers,
            &registries.bitmaps,
            &recovery,
        )?;
        assert_eq!(lines[0], "  t  (unavailable: a data file is missing)");
        Ok(())
    }

    /// CREATE reserves an upsert table's key index first: a pool that cannot
    /// cover another table's memtable memory refuses the table, naming the
    /// numbers, and nothing is created in Iceberg, the catalog or the store.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn create_refuses_an_upsert_table_the_pool_cannot_cover() -> Result<()> {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;
        let budget = 4 << 20;
        let need =
            rust_olap::upsert::key_store::UpsertKeyBudget::new(budget, 1).table_memtable_bytes();
        // At 4 MiB the cache is capped at half the budget on any CPU count.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(budget + need - 1));
        let store = rust_olap::upsert::key_store::UpsertKeyStore::open(
            &root.path().join("upsert-keys"),
            budget,
            &pool,
        )?;
        let pk_index = rust_olap::upsert::new_pk_index_registry(&store);
        let args = |name: &str| {
            format!(
                r#"{name} '[{{"name":"id","type":"Int64","nullable":false}}]' --upsert '{{"mode":"FULL","primary_key_columns":["id"]}}'"#
            )
        };
        handle_create(&catalog, &sink, &pk_index, &args("first")).await?;
        assert_eq!(store.keyspace_count(), 1);

        let error = handle_create(&catalog, &sink, &pk_index, &args("second"))
            .await
            .expect_err("the pool cannot cover a second table");
        let message = format!("{error:#}");
        assert!(
            message.contains(&need.to_string()) && message.contains("--memory-limit"),
            "{message}"
        );
        assert!(catalog.read().unwrap().get_table("second").is_none());
        assert!(
            !sink
                .list_owned_tables()
                .await?
                .contains(&"second".to_owned()),
            "nothing was created in Iceberg"
        );
        assert_eq!(
            store.keyspace_count(),
            1,
            "no keyspace for the refused table"
        );
        assert_eq!(pool.reserved(), budget);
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
        let pk_index = rust_olap::upsert::new_temporary_pk_index_registry()?;
        // A first table holds the store's own memtable share; `t` is the second
        // table and reserves its own memory from the pool.
        let upsert = UpsertConfig {
            mode: rust_olap::upsert::UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        };
        pk_index.reserve_table("first", &upsert)?;
        pk_index.insert(
            "t",
            rust_olap::upsert::manager::PartitionUpsertManager::new(
                pk_index.store(),
                vec!["id".to_owned()],
            )?,
        )?;
        let store = Arc::clone(pk_index.store());
        assert_eq!(store.keyspace_count(), 2);
        let table_memory = store.budget().table_memtable_bytes();
        let reserved_before = store.pool().reserved();
        assert_eq!(
            reserved_before,
            store.budget().total + table_memory,
            "the second table reserved its own memtable memory"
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
        let health_entry = || rust_olap::health::TableHealth {
            status: "consuming".to_owned(),
            last_flush_at: None,
            flush_count: 0,
            latest_offset: None,
            partition: None,
            error: None,
        };
        let health: rust_olap::health::HealthRegistry =
            Arc::new(RwLock::new(std::collections::HashMap::from([
                ("t".to_owned(), health_entry()),
                ("t:p0".to_owned(), health_entry()),
                ("other".to_owned(), health_entry()),
            ])));

        drop_t(
            &catalog,
            root.path(),
            &sink,
            DropRegistries {
                bitmaps: &bitmaps,
                pk_index: &pk_index,
                table_providers: &providers,
                mutable_segments: &mutable_registry,
                health: &health,
            },
        )
        .await?;

        assert!(
            rust_olap::bitmap_registry::get_bitmap(&bitmaps, "t", "segment").is_none(),
            "validity bitmaps must not outlive the table"
        );
        assert!(
            pk_index.get("t")?.is_none(),
            "the upsert key index must not outlive the table"
        );
        assert_eq!(store.keyspace_count(), 1, "the table's keyspace is deleted");
        assert_eq!(
            store.pool().reserved(),
            reserved_before - table_memory,
            "the table's memtable reservation is returned"
        );
        assert!(
            get_table_provider(&providers, "t").is_none(),
            "the published provider and its snapshot cell must be released"
        );
        assert!(
            mutable_registry.read().unwrap().get("t").is_none(),
            "the mutable segment lists must be released"
        );
        {
            let health = health.read().unwrap();
            assert!(
                !health.contains_key("t") && !health.contains_key("t:p0"),
                "the dropped table's ingestion health entries must not outlive it"
            );
            assert!(
                health.contains_key("other"),
                "another table's ingestion health is untouched"
            );
        }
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
        let registries =
            rust_olap::file_load::LoadRegistries::temporary().expect("temporary key store");
        let load = || {
            rust_olap::file_load::load_file(&catalog, root.path(), &csv, "t", &sink, &registries)
        };

        drop_t(&catalog, root.path(), &sink, TestRegistries::new().view()).await?;
        assert_eq!(load().await?, 1);
        drop_t(&catalog, root.path(), &sink, TestRegistries::new().view()).await?;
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

    /// A query already streaming when its table is dropped uses the production
    /// layout (data in the Iceberg warehouse, sidecars under tables/), reads with
    /// a one-row batch across two segments, and keeps reading after DROP deleted
    /// the sidecars. It must finish or fail with a clean not-found error, never
    /// panic or hang.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_query_running_when_the_table_is_dropped_fails_cleanly() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;
        for (index, name) in ["first.csv", "second.csv"].iter().enumerate() {
            let csv = root.path().join(name);
            std::fs::write(
                &csv,
                format!(
                    "id\n{}\n{}\n{}\n",
                    index * 3 + 1,
                    index * 3 + 2,
                    index * 3 + 3
                ),
            )?;
            assert_eq!(
                rust_olap::file_load::load_file(
                    &catalog,
                    root.path(),
                    &csv,
                    "t",
                    &sink,
                    &rust_olap::file_load::LoadRegistries::temporary()
                        .expect("temporary key store"),
                )
                .await?,
                3
            );
        }
        let segments = catalog
            .read()
            .unwrap()
            .get_table("t")
            .unwrap()
            .segments()
            .to_vec();
        assert_eq!(segments.len(), 2, "two sealed segments");
        for segment in &segments {
            assert!(
                Path::new(&segment.parquet_location).starts_with(root.path().join("warehouse")),
                "the committed data file is in the Iceberg warehouse"
            );
            assert!(
                !Path::new(&segment.parquet_location).starts_with(root.path().join("tables")),
                "production data is not stored under tables/"
            );
        }
        assert!(
            root.path().join("tables/t").exists(),
            "the seals wrote the table's sidecar directory"
        );

        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(1)
                .with_batch_size(1),
        );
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
        let plan = ctx
            .sql("SELECT id FROM t")
            .await?
            .create_physical_plan()
            .await?;
        let mut stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())?;
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .expect("the query starts without hanging")
            .expect("the query yields its first batch")?;
        assert_eq!(
            first.num_rows(),
            1,
            "the first batch is not the whole result"
        );

        drop_t(&catalog, root.path(), &sink, TestRegistries::new().view()).await?;
        assert!(
            !root.path().join("tables/t").exists(),
            "DROP deleted the sidecars while the query was running"
        );

        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut rows = first.num_rows();
            while let Some(item) = stream.next().await {
                match item {
                    Ok(batch) => rows += batch.num_rows(),
                    Err(error) => return (rows, Some(error)),
                }
            }
            (rows, None)
        })
        .await
        .expect("the running query must finish or fail, never hang");
        if let Some(error) = outcome.1 {
            let message = format!("{error:#}").to_lowercase();
            assert!(
                message.contains("no such file")
                    || message.contains("not found")
                    || message.contains("resolve immutable file")
                    || message.contains("object store"),
                "the query failed with a clean not-found error, not: {message}"
            );
        } else {
            assert_eq!(
                outcome.0, 6,
                "the query read the remaining rows after the sidecars were deleted"
            );
        }
        Ok(())
    }

    /// DROP that failed after the Iceberg table was dropped still clears the
    /// name's recovery mark and decoded-cache entries.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_local_delete_still_clears_health_and_cache() -> Result<()> {
        use std::os::unix::fs::PermissionsExt as _;

        struct RestorePermissions(std::path::PathBuf);
        impl Drop for RestorePermissions {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
            }
        }

        let root = tempfile::tempdir()?;
        let (catalog, sink) = fixture(root.path()).await?;
        let csv = root.path().join("rows.csv");
        std::fs::write(&csv, "id\n7\n8\n")?;
        assert_eq!(
            rust_olap::file_load::load_file(
                &catalog,
                root.path(),
                &csv,
                "t",
                &sink,
                &rust_olap::file_load::LoadRegistries::temporary().expect("temporary key store"),
            )
            .await?,
            2
        );
        let mut segment = catalog.read().unwrap().get_table("t").unwrap().segments()[0].clone();
        let canonical = std::fs::canonicalize(&segment.parquet_location)?
            .to_string_lossy()
            .into_owned();
        segment.parquet_location.clone_from(&canonical);
        {
            let mut catalog = catalog.write().unwrap();
            catalog.remove_segment("t", &segment.id)?;
            catalog.add_segment("t", segment.clone())?;
        }

        let cache = Arc::new(rust_olap::column_cache::DecodedColumnCache::new(1 << 20));
        let table_dir = root.path().join("tables").join("t");
        let parquet = Arc::new(
            rust_olap::parquet_segment::ParquetSegment::new(
                table_dir.join(&segment.id),
                canonical,
                schema(),
                None,
                None,
                segment.row_count,
            )
            .with_column_cache(Arc::clone(&cache)),
        );
        let ctx = SessionContext::new_with_config(SessionConfig::new());
        ctx.register_table(
            "t",
            Arc::new(SegmentTable::new(
                schema(),
                vec![parquet],
                Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(16)),
            )),
        )?;
        let rows = ctx.sql("SELECT id FROM t").await?.collect().await?;
        assert_eq!(
            rows.iter()
                .map(datafusion::arrow::record_batch::RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        assert!(
            cache.stats().entries > 0,
            "the native scan warmed the decoded cache"
        );

        let recovery = rust_olap::health::new_recovery_registry();
        rust_olap::health::mark(&recovery, "t", rust_olap::health::RecoveryStatus::Ready)?;
        // A read-only table directory makes the local delete fail after the
        // Iceberg drop has already happened.
        let restore = RestorePermissions(table_dir.clone());
        std::fs::set_permissions(&table_dir, std::fs::Permissions::from_mode(0o555))?;

        let error = handle_drop(
            &catalog,
            root.path(),
            "t",
            Some(&cache),
            &sink,
            &recovery,
            TestRegistries::new().view(),
        )
        .await
        .expect_err("the local directory cannot be deleted");
        assert!(
            format!("{error:#}").contains("delete local table directory"),
            "{error:#}"
        );
        assert!(catalog.read().unwrap().get_table("t").is_none());
        assert!(
            !sink
                .catalog()
                .table_exists(&iceberg::TableIdent::new(
                    sink.namespace().clone(),
                    "t".into()
                ))
                .await?
        );
        assert_eq!(
            rust_olap::health::status_nonblocking(&recovery, "t"),
            None,
            "the dropped table's recovery mark is cleared after a failed local delete"
        );
        assert_eq!(
            cache.stats().entries,
            0,
            "the dropped table's decoded cache entries are invalidated"
        );
        assert!(
            table_dir.exists(),
            "the failed delete leaves the directory for the startup sweep"
        );
        drop(restore);
        Ok(())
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
        let fault = FaultCatalog::new(Arc::new(memory));
        fault
            .fail_drop
            .store(true, std::sync::atomic::Ordering::SeqCst);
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
        let error = drop_t(&catalog, root.path(), &sink, TestRegistries::new().view())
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

        drop_t(&catalog, root.path(), &sink, TestRegistries::new().view()).await?;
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

#[cfg(test)]
mod help_tests {
    use super::*;
    use crate::repl::help::HELP;

    /// The JSON the help shows after `label`.
    fn example(label: &str) -> &'static str {
        HELP.lines()
            .find_map(|line| line.trim().strip_prefix(label))
            .unwrap_or_else(|| panic!("the help has no '{label}' line"))
    }

    #[test]
    fn the_create_help_shows_upsert_and_its_examples_are_accepted() {
        assert!(HELP.contains(".create <table> '<schema_json>' [--upsert '<upsert_json>']"));
        let args = format!(
            "t '{}' --upsert '{}'",
            example("schema_json: "),
            example("upsert_json: ")
        );
        let (_, schema, upsert) = parse_create_args(&args).expect("the help's own arguments");
        let fields: Vec<FieldDef> = serde_json::from_str(&schema).expect("schema example");
        let fields = fields
            .iter()
            .map(FieldDef::to_arrow_field)
            .collect::<Result<Vec<_>>>()
            .expect("type names");
        let upsert: UpsertConfig =
            serde_json::from_str(&upsert.expect("upsert json")).expect("upsert example");
        upsert
            .validate(&Arc::new(datafusion::arrow::datatypes::Schema::new(fields)))
            .expect("a valid upsert config");
        rust_olap::catalog::data_type_from_string("List(item:Utf8:true)")
            .expect("the List form the help shows");
    }

    #[test]
    fn the_help_offers_no_transform_subcommand_the_command_lacks() {
        assert!(!HELP.contains(".transform <table> clear"));
    }

    #[test]
    fn create_refuses_text_it_does_not_understand() {
        for args in [
            r#"t '[]' --upsrt '{"mode":"FULL"}'"#,
            r#"t '[]' --upsert '{"mode":"FULL"}' extra"#,
        ] {
            let error = parse_create_args(args).expect_err(args);
            assert!(error.to_string().contains("unexpected text"), "{error}");
        }
    }
}
