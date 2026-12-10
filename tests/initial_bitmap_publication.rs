//! Initial upsert validity and catalog membership publish as one visible state.
mod common;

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
    initial.serialize_into(std::fs::File::create(directory.join("valid_docs.bitmap"))?)?;
    let mut catalog = Catalog::load(root.path())?;
    catalog.create_table_with_config(
        "events",
        Arc::clone(&schema),
        None,
        Some(UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".into()],
            comparison_column: None,
            max_entries: None,
        }),
    )?;
    catalog.save()?;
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
        size_bytes: std::fs::metadata(path)?.len(),
        created_at: chrono::Utc::now(),
        index_config_hash: None,
        index_size_bytes: None,
        indexed_at: None,
        inverted_index_hash: None,
        bloom_filter_hash: None,
        range_index_hash: None,
        parquet_location: None,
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
    live.write().unwrap().remove_range(0..50);
    assert_eq!(
        count(&ctx).await?,
        1950,
        "cached segment must retain the live registry Arc"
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
    )?;
    let replayed = get_bitmap(&registry, "events", "segment").context("replayed bitmap")?;
    assert!(
        Arc::ptr_eq(&live, &replayed),
        "idempotent replay must retain the invalidated live Arc"
    );
    assert_eq!(replayed.read().unwrap().len(), 1950);
    assert_eq!(
        count(&ctx).await?,
        1950,
        "all-valid replay must not resurrect invalid rows"
    );

    let mut conflicting_metadata = replay_metadata.clone();
    conflicting_metadata.parquet_location = Some("s3://other/replayed.parquet".into());
    assert!(
        publish_segment(
            &catalog,
            &registry,
            "events",
            &generation,
            conflicting_metadata,
            Some((0..u32::try_from(ROWS)?).collect()),
        )
        .is_err(),
        "replay cannot change committed physical identity"
    );
    assert_eq!(live.read().unwrap().len(), 1950);

    // Force the actual durable save to fail on both replay and new publication.
    // Existing membership and invalidations survive; a newly inserted member
    // must roll back before any reader can observe it.
    let saved = root.path().join("catalog.saved");
    let durable = root.path().join("catalog.json");
    std::fs::rename(&durable, &saved)?;
    std::fs::create_dir(&durable)?;
    assert!(
        publish_segment(
            &catalog,
            &registry,
            "events",
            &generation,
            replay_metadata.clone(),
            Some(all_valid.clone())
        )
        .is_err()
    );
    let after_failed_replay =
        get_bitmap(&registry, "events", "segment").context("bitmap after failed replay")?;
    assert!(Arc::ptr_eq(&live, &after_failed_replay));
    assert_eq!(after_failed_replay.read().unwrap().len(), 1950);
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
    let failed_directory = root.path().join("tables/events/failed-segment");
    std::fs::create_dir_all(&failed_directory)?;
    std::fs::copy(
        directory.join("data.parquet"),
        failed_directory.join("data.parquet"),
    )?;
    all_valid.serialize_into(std::fs::File::create(
        failed_directory.join("valid_docs.bitmap"),
    )?)?;
    let mut failed_metadata = replay_metadata;
    failed_metadata.id = "failed-segment".into();
    assert!(
        publish_segment(
            &catalog,
            &registry,
            "events",
            &generation,
            failed_metadata,
            Some(all_valid)
        )
        .is_err()
    );
    assert!(
        get_bitmap(&registry, "events", "failed-segment").is_none(),
        "failed new publication must not install a registry member"
    );
    assert!(
        catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segments()
            .iter()
            .all(|segment| segment.id != "failed-segment"),
        "failed new publication must roll back catalog membership"
    );
    assert!(Arc::ptr_eq(
        &live,
        &get_bitmap(&registry, "events", "segment").unwrap()
    ));
    std::fs::remove_dir(&durable)?;
    std::fs::rename(&saved, &durable)?;
    assert_eq!(
        count(&ctx).await?,
        1950,
        "failed replay and new publication preserve original cached count"
    );
    Ok(())
}
