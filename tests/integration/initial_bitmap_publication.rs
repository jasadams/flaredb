//! Initial upsert validity and catalog membership publish as one visible state.
use crate::common;

use std::sync::{Arc, RwLock, TryLockError};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::SessionContext;
use parquet::arrow::ArrowWriter;
use roaring::RoaringBitmap;
use rust_olap::bitmap_registry::{get_bitmap, new_bitmap_registry, publish_segment};
use rust_olap::catalog::{Catalog, SegmentMetadata};
use rust_olap::column_cache::DecodedColumnCache;
use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::query_path::{QueryPath, extract_query_path};
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::{UpsertConfig, UpsertMode};

async fn count(ctx: &SessionContext) -> Result<i64> {
    let frame = ctx.sql("SELECT COUNT(*) FROM events").await?;
    let plan = frame.create_physical_plan().await?;
    let path = extract_query_path(&plan);
    ensure!(
        path.path == QueryPath::MetadataOnly && path.total_segments == 1,
        "regression must exercise SegmentQueryPlanner's single cached-segment metadata COUNT: {path:?}"
    );
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
    Ok(batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("COUNT type")?
        .value(0))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn initial_bitmap_publication_blocks_planning_and_cached_segments_keep_live_bitmap()
-> Result<()> {
    const ROWS: usize = 2000;
    let root = tempfile::tempdir()?;
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("country", DataType::Utf8, false),
    ]));
    let directory = root.path().join("tables/events/segment");
    std::fs::create_dir_all(&directory)?;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(
                (0..i64::try_from(ROWS)?).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                (0..ROWS)
                    .map(|row| if row % 2 == 0 { "US" } else { "DE" })
                    .collect::<Vec<_>>(),
            )),
        ],
    )?;
    let path = directory.join("data.parquet");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path)?, Arc::clone(&schema), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let initial: RoaringBitmap = (0..u32::try_from(ROWS)?).collect();
    let mut catalog = Catalog::new(root.path());
    catalog.create_table_with_settings(
        "events",
        &schema,
        rust_olap::table_settings::TableSettings {
            star_tree: None,
            upsert: Some(UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["id".into()],
                comparison_column: None,
                max_entries: None,
            }),
            ..Default::default()
        },
    )?;
    let uuid = catalog
        .get_table("events")
        .context("table")?
        .table_uuid()
        .to_owned();
    let catalog = Arc::new(RwLock::new(catalog));
    let registry = new_bitmap_registry();
    let cache = Arc::new(DecodedColumnCache::new(4 * 1024 * 1024));
    let schema_provider = OlapSchema::new(
        Arc::clone(&catalog),
        Arc::new(InvertedIndexCache::new(0)),
        Arc::new(BloomFilterCache::new(0)),
        None,
        Arc::new(ParquetMetadataCache::new(16)),
    )
    .with_bitmap_registry(Arc::clone(&registry));
    let planner_sink = common::planner_sink(root.path());
    let planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        root.path().into(),
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        Arc::clone(&planner_sink),
    )
    .with_bitmap_registry(Arc::clone(&registry))
    .with_column_cache(Arc::clone(&cache));
    let mut parts = rust_olap::session::SessionParts::new(
        StarTreeOptimizer::new(Arc::clone(&catalog)),
        StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        },
        Arc::clone(&planner_sink),
    );
    parts.config = rust_olap::default_session_config().with_extension(Arc::clone(&cache));
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
    ctx.catalog("datafusion")
        .context("default catalog")?
        .register_schema("public", Arc::new(schema_provider))?;

    // The blocker owns only the registry; the real publisher must acquire the
    // catalog first. No observer can admit newly visible membership without its
    // initial bitmap while that publisher waits for this blocker.
    let (ready_send, ready_receive) = std::sync::mpsc::channel();
    let (release_send, release_receive) = std::sync::mpsc::channel();
    let blocked_registry = Arc::clone(&registry);
    let blocker = std::thread::spawn(move || {
        let _guard = blocked_registry.write().unwrap();
        ready_send.send(()).unwrap();
        let _ = release_receive.recv();
    });
    ready_receive.recv_timeout(Duration::from_secs(2))?;
    let publication_catalog = Arc::clone(&catalog);
    let publication_registry = Arc::clone(&registry);
    let metadata = SegmentMetadata {
        id: "segment".into(),
        row_count: ROWS,
        size_bytes: std::fs::metadata(&path)?.len(),
        parquet_location: path.to_string_lossy().into_owned(),
        indexes: Default::default(),
    };
    let replay_metadata = metadata.clone();
    let publisher = tokio::task::spawn_blocking(move || {
        publish_segment(
            &publication_catalog,
            &publication_registry,
            "events",
            &uuid,
            metadata,
            Some(initial),
            std::iter::empty(),
        )
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match catalog.try_read() {
                Err(TryLockError::WouldBlock) => break,
                Err(TryLockError::Poisoned(error)) => panic!("catalog poisoned: {error}"),
                Ok(guard) => drop(guard),
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .context("publisher never owned catalog while waiting for initial bitmap registry")?;
    let started = Arc::new(tokio::sync::Notify::new());
    let query_started = Arc::clone(&started);
    let original_context = ctx.clone();
    let pending_count = tokio::task::spawn_blocking(move || {
        query_started.notify_one();
        tokio::runtime::Handle::current().block_on(count(&original_context))
    });
    tokio::time::timeout(Duration::from_secs(2), started.notified()).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !publisher.is_finished(),
        "registry blocker must hold publication"
    );
    assert!(
        !pending_count.is_finished(),
        "COUNT planning must not observe half-published membership"
    );
    release_send.send(())?;
    blocker.join().expect("registry blocker");
    publisher.await??;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending_count).await???,
        2000
    );

    assert_eq!(
        count(&ctx).await?,
        2000,
        "repeat planning warms the original SegmentQueryPlanner segment cache"
    );
    let raw = ctx.sql("SELECT id FROM events").await?.collect().await?;
    assert_eq!(raw.iter().map(RecordBatch::num_rows).sum::<usize>(), ROWS);
    let live = get_bitmap(&registry, "events", "segment").context("published initial bitmap")?;
    let mut invalidations = std::collections::HashMap::new();
    invalidations.insert("segment".to_owned(), (0..50u32).collect());
    rust_olap::bitmap_registry::invalidate_rows(&registry, "events", &invalidations)?;
    let invalidated = get_bitmap(&registry, "events", "segment").unwrap();
    assert_eq!(
        count(&ctx).await?,
        1950,
        "a later query captures the invalidated registry generation"
    );
    let grouped = ctx
        .sql("SELECT country, COUNT(*) FROM events GROUP BY country ORDER BY country")
        .await?
        .create_physical_plan()
        .await?;
    let grouped_path = extract_query_path(&grouped);
    ensure!(
        grouped_path.path == QueryPath::SegmentQuery && grouped_path.total_segments == 1,
        "GROUP BY must reuse SegmentQueryPlanner's cached segment: {grouped_path:?}"
    );
    let grouped = datafusion::physical_plan::collect(grouped, ctx.task_ctx()).await?;
    let mut groups = Vec::new();
    for batch in grouped {
        for row in 0..batch.num_rows() {
            groups.push((
                array_value_to_string(batch.column(0), row)?,
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .context("group COUNT type")?
                    .value(row),
            ));
        }
    }
    assert_eq!(groups, vec![("DE".into(), 975), ("US".into(), 975)]);
    assert_eq!(
        count(&ctx).await?,
        1950,
        "same original context remains correct after grouped cache reuse"
    );
    let generation = catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .table_uuid()
        .to_owned();
    let all_valid: RoaringBitmap = (0..u32::try_from(ROWS)?).collect();
    publish_segment(
        &catalog,
        &registry,
        "events",
        &generation,
        replay_metadata.clone(),
        Some(all_valid.clone()),
        std::iter::empty(),
    )?;
    let replayed = get_bitmap(&registry, "events", "segment").context("replayed bitmap")?;
    assert!(
        Arc::ptr_eq(&invalidated, &replayed),
        "an idempotent replay retains the invalidated generation"
    );
    assert_eq!(replayed.len(), 1950);
    assert_eq!(
        count(&ctx).await?,
        1950,
        "all-valid replay must not resurrect invalid rows"
    );

    let mut conflicting_metadata = replay_metadata.clone();
    conflicting_metadata.parquet_location = "s3://other/replayed.parquet".into();
    assert!(
        publish_segment(
            &catalog,
            &registry,
            "events",
            &generation,
            conflicting_metadata,
            Some((0..u32::try_from(ROWS)?).collect()),
            std::iter::empty(),
        )
        .is_err(),
        "replay cannot change committed physical identity"
    );
    assert_eq!(invalidated.len(), 1950);

    // A replay of the committed segment changes nothing: the original live bitmap
    // and its invalidations survive and membership is unchanged.
    publish_segment(
        &catalog,
        &registry,
        "events",
        &generation,
        replay_metadata,
        Some(all_valid),
        std::iter::empty(),
    )?;
    let after_replay = get_bitmap(&registry, "events", "segment").context("bitmap after replay")?;
    assert!(Arc::ptr_eq(&invalidated, &after_replay));
    assert_eq!(after_replay.len(), 1950);
    assert_eq!(
        catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segments()
            .len(),
        1
    );
    assert_eq!(
        count(&ctx).await?,
        1950,
        "a replay preserves the original cached count"
    );
    Ok(())
}

/// The loader publishes the new segment and the rows it supersedes in one
/// catalog+registry critical section. A reader with no streaming provider takes
/// only those locks; it must never see both the old and the new row of a key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_load_never_shows_a_superseded_key_twice() -> Result<()> {
    use rust_olap::file_load::{LoadRegistries, load_file};
    use rust_olap::table_settings::TableSettings;

    const LOADS: i64 = 20;
    let root = tempfile::tempdir()?;
    // The same nullability `.load` infers for a CSV.
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let catalog = Arc::new(RwLock::new(Catalog::new(root.path())));
    let sink = common::local_warehouse_sink(root.path()).await;
    sink.create_table(
        &catalog,
        "events",
        &schema,
        TableSettings {
            upsert: Some(UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["id".into()],
                comparison_column: None,
                max_entries: None,
            }),
            ..Default::default()
        },
    )
    .await?;
    let registry = new_bitmap_registry();
    let registries = LoadRegistries {
        pk_index: rust_olap::upsert::new_temporary_pk_index_registry().unwrap(),
        bitmaps: Arc::clone(&registry),
        providers: Default::default(),
        memory_pool: std::sync::Arc::clone(crate::common::unbounded_pool()),
        index_queue: rust_olap::indexer::IndexQueue::default(),
    };
    registries.pk_index.create_table_index(
        "events",
        &UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".into()],
            comparison_column: None,
            max_entries: None,
        },
    )?;
    let load = |value: i64| {
        let catalog = Arc::clone(&catalog);
        let sink = Arc::clone(&sink);
        let registries = registries.clone();
        let path = root.path().join(format!("row_{value}.csv"));
        std::fs::write(&path, format!("id,v\nkey,{value}\n")).unwrap();
        let root = root.path().to_owned();
        async move {
            let loaded = load_file(&catalog, &root, &path, "events", &sink, &registries).await?;
            ensure!(loaded == 1, "each load loads one row, got {loaded}");
            Ok::<_, anyhow::Error>(())
        }
    };
    load(0).await?;

    // A reader with no streaming provider: it takes the catalog and registry
    // directly, with no publication fence.
    let cache = Arc::new(DecodedColumnCache::new(4 * 1024 * 1024));
    let schema_provider = OlapSchema::new(
        Arc::clone(&catalog),
        Arc::new(InvertedIndexCache::new(0)),
        Arc::new(BloomFilterCache::new(0)),
        None,
        Arc::new(ParquetMetadataCache::new(16)),
    )
    .with_bitmap_registry(Arc::clone(&registry));
    let planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        root.path().into(),
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        Arc::clone(&sink),
    )
    .with_bitmap_registry(Arc::clone(&registry))
    .with_column_cache(Arc::clone(&cache));
    let mut parts = rust_olap::session::SessionParts::new(
        StarTreeOptimizer::new(Arc::clone(&catalog)),
        StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        },
        Arc::clone(&sink),
    );
    parts.config = rust_olap::default_session_config().with_extension(Arc::clone(&cache));
    let ctx = rust_olap::session::build_session(parts)?;
    ctx.catalog("datafusion")
        .context("default catalog")?
        .register_schema("public", Arc::new(schema_provider))?;
    let plain_count = |ctx: SessionContext| async move {
        let batches = ctx
            .sql("SELECT COUNT(*) FROM events")
            .await?
            .collect()
            .await?;
        Ok::<_, anyhow::Error>(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .context("count type")?
                .value(0),
        )
    };
    ensure!(
        plain_count(ctx.clone()).await? == 1,
        "one key is visible after the first load"
    );

    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = {
        let ctx = ctx.clone();
        let done = Arc::clone(&done);
        tokio::spawn(async move {
            let mut reads = 0_u64;
            while !done.load(std::sync::atomic::Ordering::Acquire) {
                let count = plain_count(ctx.clone())
                    .await
                    .map_err(|error| format!("reader query failed: {error:#}"))?;
                assert_eq!(count, 1, "a superseded key must never be visible twice");
                reads += 1;
                tokio::task::yield_now().await;
            }
            Ok::<_, String>(reads)
        })
    };

    for value in 1..=LOADS {
        load(value).await?;
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    let reads = reader
        .await
        .map_err(|error| anyhow::anyhow!("reader task failed: {error}"))?
        .map_err(anyhow::Error::msg)?;
    ensure!(reads > 0, "the reader must have queried during the loads");
    ensure!(
        plain_count(ctx).await? == 1,
        "one key is visible after every load"
    );
    Ok(())
}
