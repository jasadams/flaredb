use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionContext;

use rust_olap::catalog::Catalog;
use rust_olap::ingestion::checkpoint::OffsetCheckpoint;
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::ingestion::mutable_segment::MutableSegment;

use crate::recovery::start_ingestion_pipeline;
use crate::repl::ReplState;

pub fn handle_ingest(
    ctx: &SessionContext,
    args: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let (topic, table_name, brokers) = parse_ingest_args(args)?;

    if repl_state.active_ingestions.contains_key(table_name) {
        bail!("ingestion is already active for table '{table_name}'");
    }

    {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        if cat.get_table(table_name).is_none() {
            bail!("table '{table_name}' not found in catalog");
        }
    }

    let config = IngestionConfig::new(
        brokers,
        topic.to_owned(),
        table_name.to_owned(),
        format!("rust-olap-{table_name}"),
    )
    .with_table_overrides(None, None, None);
    config
        .validate()
        .with_context(|| format!("invalid ingestion config for table '{table_name}'"))?;

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.set_ingestion_config(table_name, config.clone())
            .context("failed to save ingestion config to catalog")?;
        cat.save()
            .context("failed to save catalog after setting ingestion config")?;
    }

    start_ingestion_pipeline(ctx, data_dir, catalog, repl_state, table_name, &config)?;

    let partition_count = repl_state
        .active_ingestions
        .get(table_name)
        .map_or(1, |a| a.partition_count);
    println!("Ingestion started: {topic} ({partition_count} partitions) -> {table_name}");

    Ok(())
}

pub async fn handle_stop(
    ctx: &SessionContext,
    table_name: &str,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    // Keep the command owner reachable if shutdown/finalization fails. A task
    // may have already retired hot rows while its PendingSeal still needs a
    // checkpoint/PK acknowledgement; flush_now resumes that same capture.
    let active = repl_state
        .active_ingestions
        .get_mut(table_name)
        .with_context(|| format!("no active ingestion for table '{table_name}'"))?;
    for (i, task) in active.tasks.iter_mut().enumerate() {
        task.shutdown()
            .await
            .with_context(|| format!("failed to shut down ingestion task for partition {i}"))?;
        task.flush_now()
            .await
            .with_context(|| format!("failed to finalize stopped ingestion for partition {i}"))?;
    }
    anyhow::ensure!(
        active
            .mutable_segments
            .read()
            .map_err(|error| anyhow::anyhow!("stopped mutable segment lock: {error}"))?
            .iter()
            .all(|source| source.num_rows() == 0),
        "stopped ingestion still has unpublished rows; retry coordinated FLUSH before STOP"
    );
    let provider = rust_olap::ingestion::mutable_table_provider::get_table_provider(
        &repl_state.table_provider_registry,
        table_name,
    )
    .context("stopped ingestion is missing its coherent table provider")?;
    // SessionContext registration rejects duplicate names. Retain the exact
    // already-visible owner rather than creating a deregister/register gap.
    let registered = ctx
        .table_provider(datafusion::common::TableReference::partial(
            "public", table_name,
        ))
        .await
        .context("stopped ingestion is missing its registered table provider")?;
    let expected = Arc::clone(&provider) as Arc<dyn datafusion::catalog::TableProvider>;
    anyhow::ensure!(
        Arc::ptr_eq(&registered, &expected),
        "stopped ingestion registered provider differs from its coherent owner"
    );
    // The existing provider owns exact physical locations, committed masks,
    // and the configured cache/pool. Its hot sources are empty; replacing it
    // with a raw local-only SegmentTable would resurrect invalidated rows.
    provider.refresh_immutable_from_catalog(catalog, table_name)?;
    {
        let mut cat = catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        cat.clear_ingestion_config(table_name)
            .context("failed to clear ingestion config from catalog")?;
        cat.save()
            .context("failed to save catalog after clearing ingestion config")?;
    }
    repl_state
        .mutable_segments_registry
        .write()
        .map_err(|error| anyhow::anyhow!("mutable segments registry lock poisoned: {error}"))?
        .remove(table_name);
    repl_state.active_ingestions.remove(table_name);

    println!("Ingestion stopped for '{table_name}'");

    Ok(())
}

pub async fn handle_flush(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
) -> Result<()> {
    if let Some(active) = repl_state.active_ingestions.get(table_name)
        && !active.tasks.is_empty()
    {
        // Dispatch before acquiring the manual limiter. Each partition's
        // coordinator owns capture/finalization and acquires that same permit.
        for task in &active.tasks {
            task.flush_now().await?;
        }
        println!("Flushed '{table_name}'");
        return Ok(());
    }
    repl_state
        .seal_limiter
        .run(
            table_name,
            Box::pin(handle_flush_inner(
                table_name, data_dir, catalog, repl_state,
            )),
        )
        .await
}

async fn handle_flush_inner(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
) -> Result<()> {
    let active = repl_state
        .active_ingestions
        .get(table_name)
        .with_context(|| format!("no active ingestion for table '{table_name}'"))?;

    require_append_only_manual_flush(catalog, table_name)?;

    let segments_snapshot: Vec<Arc<MutableSegment>> = {
        let guard = active
            .mutable_segments
            .read()
            .map_err(|e| anyhow::anyhow!("mutable segments lock poisoned: {e}"))?;
        guard.clone()
    };

    let (
        schema,
        star_tree_config,
        inverted_index_columns,
        bloom_filter_columns,
        sorted_column,
        no_dictionary_columns,
    ) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .context("table disappeared from catalog during flush")?;
        let s = Arc::clone(table_meta.schema());
        let stc = table_meta.star_tree_config().cloned();
        let inv = table_meta.inverted_index_columns().map(<[_]>::to_vec);
        let bloom = table_meta.bloom_filter_columns().map(<[_]>::to_vec);
        let sc = table_meta.sorted_column().map(String::from);
        let ndc = table_meta.no_dictionary_columns().map(<[_]>::to_vec);
        drop(cat);
        (s, stc, inv, bloom, sc, ndc)
    };

    let mut total_flushed: usize = 0;

    for seg in &segments_snapshot {
        let _mutation = seg.mutation_guard().await;
        let (frozen, latest_offset) = capture_manual_flush(seg, repl_state)?;

        if frozen.is_empty() {
            continue;
        }

        let row_count: usize = frozen
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum();
        total_flushed += row_count;

        let segment_meta = flush_batches(
            frozen,
            table_name,
            data_dir,
            Arc::clone(&schema),
            star_tree_config.as_ref(),
            inverted_index_columns.as_deref(),
            bloom_filter_columns.as_deref(),
            None,
            sorted_column.as_deref(),
            no_dictionary_columns.as_deref(),
            seg.partition(),
            latest_offset,
            repl_state.object_store_config.as_deref(),
        )
        .await
        .context("failed to flush batches to Parquet during manual flush")?;

        if let Some(meta) = segment_meta {
            let mut cat = catalog
                .write()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.add_segment(table_name, meta)
                .context("failed to add flushed segment to catalog")?;
            cat.save()
                .context("failed to save catalog after manual flush")?;
        }

        if let Some(provider) = rust_olap::ingestion::mutable_table_provider::get_table_provider(
            &repl_state.table_provider_registry,
            table_name,
        ) {
            provider.refresh_immutable_from_catalog(catalog, table_name)?;
        }
        seg.drop_flushed()
            .context("retire durably flushed mutable rows")?;
        save_manual_flush_checkpoint(
            data_dir,
            table_name,
            &active.topic,
            seg.partition(),
            latest_offset,
        )?;
    }

    println!("Flushed {total_flushed} rows for '{table_name}'");

    Ok(())
}

fn capture_manual_flush(
    seg: &MutableSegment,
    repl_state: &ReplState,
) -> Result<(Vec<datafusion::arrow::array::RecordBatch>, i64)> {
    if let Some(pool) = &repl_state.worker_memory_pool {
        let mut grant = pool.try_reserve(
            rust_olap::cache_memory_pool::WorkerMemoryKind::SealScratch,
            seg.seal_capture_scratch_bytes()?,
        )?;
        seg.freeze_capture_with_reservation(pool, &mut grant)
    } else {
        seg.freeze_capture()
    }
}

fn require_append_only_manual_flush(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
) -> Result<()> {
    anyhow::ensure!(
        catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
            .get_table(table_name)
            .context("flush table missing")?
            .upsert_config()
            .is_none(),
        "upsert flush requires its active partition coordinators"
    );
    Ok(())
}

fn save_manual_flush_checkpoint(
    data_dir: &Path,
    table_name: &str,
    topic: &str,
    partition: i32,
    latest_offset: i64,
) -> Result<()> {
    let checkpoint_path = data_dir
        .join("tables")
        .join(table_name)
        .join("offsets.json");
    let mut checkpoint = OffsetCheckpoint::load(&checkpoint_path, topic)
        .context("failed to load offset checkpoint during manual flush")?;
    checkpoint.update(partition, latest_offset);
    checkpoint
        .save(&checkpoint_path)
        .context("failed to save offset checkpoint during manual flush")
}

pub fn handle_status(repl_state: &ReplState) {
    if repl_state.active_ingestions.is_empty() {
        println!("No active ingestion tasks.");
        return;
    }

    for (table_name, active) in &repl_state.active_ingestions {
        let mut total_rows: u64 = 0;
        let mut total_errors: u64 = 0;
        let mut total_flushes: u64 = 0;
        for task in &active.tasks {
            let stats = task.stats();
            total_rows += stats.rows_ingested();
            total_errors += stats.errors();
            total_flushes += stats.flushes();
        }

        let (seg_rows, seg_age_secs) = {
            let guard = active.mutable_segments.read();
            match guard {
                Ok(segs) => {
                    let r: usize = segs.iter().map(|s| s.num_rows()).sum();
                    let age = segs
                        .first()
                        .map_or(0.0, |s| s.created_at().elapsed().as_secs_f64());
                    (r, age)
                }
                Err(e) => {
                    eprintln!("Warning: mutable segments lock poisoned for '{table_name}': {e}");
                    (0, 0.0)
                }
            }
        };

        println!(
            "  {table_name}: ingesting from {} ({} partitions)",
            active.topic, active.partition_count
        );
        println!("    rows: {total_rows}  errors: {total_errors}  flushes: {total_flushes}");
        println!("    mutable segments: {seg_rows} rows ({seg_age_secs:.1}s old)");
    }
}

fn parse_ingest_args(args: &str) -> Result<(&str, &str, String)> {
    let parts: Vec<&str> = args.split_whitespace().collect();

    if parts.len() < 2 {
        bail!("Usage: .ingest <topic> <table_name> [--brokers host:port]");
    }

    let topic = parts[0];
    let table_name = parts[1];
    let mut brokers = "localhost:9092".to_owned();

    let mut i = 2;
    while i < parts.len() {
        if parts[i] == "--brokers" {
            if i + 1 >= parts.len() {
                bail!("--brokers requires a value (e.g. --brokers localhost:9092)");
            }
            parts[i + 1].clone_into(&mut brokers);
            i += 2;
        } else {
            bail!("Unknown argument: {}", parts[i]);
        }
    }

    Ok((topic, table_name, brokers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repl::{ActiveIngestion, IndexCaches};
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
    use rust_olap::parquet_metadata_cache::ParquetMetadataCache;

    fn manual_flush_state(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path) -> ReplState {
        ReplState::new(
            catalog,
            data_dir,
            Arc::new(RwLock::new(std::collections::HashMap::new())),
            Arc::new(RwLock::new(std::collections::HashMap::new())),
            Arc::new(ParquetMetadataCache::new(0)),
            None,
            IndexCaches {
                star_tree: Arc::new(StarTreeIndexCache::new(0)),
                inverted: Arc::new(InvertedIndexCache::new(0)),
                bloom: Arc::new(BloomFilterCache::new(0)),
                range: None,
            },
        )
    }

    struct ManualFlushFixture {
        directory: tempfile::TempDir,
        catalog: Arc<RwLock<Catalog>>,
        segment: Arc<MutableSegment>,
        state: ReplState,
    }

    fn manual_flush_fixture() -> ManualFlushFixture {
        let directory = tempfile::TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let catalog = Arc::new(RwLock::new(Catalog::load(directory.path()).unwrap()));
        catalog
            .write()
            .unwrap()
            .create_table("events", Arc::clone(&schema))
            .unwrap();
        let segment = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        segment
            .append(
                RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![42]))]).unwrap(),
                7,
            )
            .unwrap();
        let mut state = manual_flush_state(&catalog, directory.path());
        state.active_ingestions.insert(
            "events".to_owned(),
            ActiveIngestion {
                tasks: Vec::new(),
                mutable_segments: Arc::new(RwLock::new(vec![Arc::clone(&segment)])),
                topic: "events-topic".to_owned(),
                partition_count: 1,
            },
        );
        ManualFlushFixture {
            directory,
            catalog,
            segment,
            state,
        }
    }

    #[tokio::test]
    async fn no_coordinator_upsert_flush_preserves_rows_and_offsets() {
        let fixture = manual_flush_fixture();
        fixture
            .catalog
            .write()
            .unwrap()
            .set_upsert_config(
                "events",
                rust_olap::upsert::UpsertConfig {
                    mode: rust_olap::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["id".to_owned()],
                    comparison_column: None,
                    max_entries: None,
                },
            )
            .unwrap();
        let error = handle_flush(
            "events",
            fixture.directory.path(),
            &fixture.catalog,
            &fixture.state,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("active partition coordinators"));
        assert_eq!(fixture.segment.num_rows(), 1);
        assert!(
            fixture
                .catalog
                .read()
                .unwrap()
                .get_table("events")
                .unwrap()
                .segments()
                .is_empty()
        );
        assert!(
            !fixture
                .directory
                .path()
                .join("tables/events/offsets.json")
                .exists()
        );
    }

    #[tokio::test]
    async fn manual_flush_waits_before_capture_and_releases_on_cancel_error_and_success() {
        let ManualFlushFixture {
            directory,
            catalog,
            segment,
            state,
        } = manual_flush_fixture();
        let limiter = Arc::clone(&state.seal_limiter);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let occupied = tokio::spawn(async move {
            limiter
                .run("profiles", async move {
                    started_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    Ok(())
                })
                .await
                .unwrap();
        });
        started_rx.await.unwrap();
        let checkpoint_path = directory.path().join("tables/events/offsets.json");
        let mut pending = Box::pin(handle_flush("events", directory.path(), &catalog, &state));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), pending.as_mut())
                .await
                .is_err()
        );
        assert_eq!(
            segment.num_rows(),
            1,
            "queued manual command must not capture/drop live rows"
        );
        assert!(
            catalog
                .read()
                .unwrap()
                .get_table("events")
                .unwrap()
                .segments()
                .is_empty()
        );
        assert!(
            !checkpoint_path.exists(),
            "queued command must not advance recovery offsets"
        );
        assert!(
            !directory
                .path()
                .join("tables/events/events__p0__o7")
                .exists()
        );
        drop(pending);
        assert_eq!(
            segment.num_rows(),
            1,
            "canceling admission preserves the live rows"
        );
        release_tx.send(()).unwrap();
        occupied.await.unwrap();

        handle_flush("events", directory.path(), &catalog, &state)
            .await
            .unwrap();
        assert_eq!(segment.num_rows(), 0);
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
            OffsetCheckpoint::load(&checkpoint_path, "events-topic")
                .unwrap()
                .get(0),
            Some(7)
        );
        assert!(
            directory
                .path()
                .join("tables/events/events__p0__o7/data.parquet")
                .exists()
        );
        assert!(
            handle_flush("missing", directory.path(), &catalog, &state)
                .await
                .is_err()
        );
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle_flush("events", directory.path(), &catalog, &state),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[tokio::test]
    async fn manual_flush_storage_failure_retains_rows_and_recoverable_offset() {
        let ManualFlushFixture {
            directory,
            catalog,
            segment,
            state,
        } = manual_flush_fixture();
        let parent = directory.path().join("tables/events");
        std::fs::create_dir_all(&parent).unwrap();
        std::fs::write(parent.join("events__p0__o7"), b"block segment directory").unwrap();
        assert!(
            handle_flush("events", directory.path(), &catalog, &state)
                .await
                .is_err()
        );
        assert_eq!(segment.num_rows(), 1);
        assert!(!parent.join("offsets.json").exists());
        assert!(
            catalog
                .read()
                .unwrap()
                .get_table("events")
                .unwrap()
                .segments()
                .is_empty()
        );
    }

    async fn stopped_upsert_query(
        remote: bool,
        extra: bool,
    ) -> (
        tempfile::TempDir,
        Arc<RwLock<Catalog>>,
        ReplState,
        SessionContext,
        Arc<rust_olap::ingestion::mutable_table_provider::MutableTableProvider>,
    ) {
        use rust_olap::ingestion::mutable_table_provider::{
            MutableTableProvider, get_table_provider, register_table_provider,
        };
        let directory = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let catalog = Arc::new(RwLock::new(Catalog::load(directory.path()).unwrap()));
        catalog
            .write()
            .unwrap()
            .create_table("events", Arc::clone(&schema))
            .unwrap();
        catalog
            .write()
            .unwrap()
            .set_upsert_config(
                "events",
                rust_olap::upsert::UpsertConfig {
                    mode: rust_olap::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["id".to_owned()],
                    comparison_column: None,
                    max_entries: None,
                },
            )
            .unwrap();
        let mut state = manual_flush_state(&catalog, directory.path());
        let config = remote.then(|| {
            Arc::new(rust_olap::object_storage::ObjectStorageConfig {
                endpoint: "memory://".to_owned(),
                bucket: uuid::Uuid::new_v4().to_string(),
                access_key_id: String::new(),
                secret_access_key: String::new(),
                region: "us-east-1".to_owned(),
                allow_http: true,
            })
        });
        for (offset, value) in [(1, 10), (2, 20)] {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(if extra && offset == 1 {
                        vec![1, 2]
                    } else {
                        vec![1]
                    })),
                    Arc::new(Int64Array::from(if extra && offset == 1 {
                        vec![value, 30]
                    } else {
                        vec![value]
                    })),
                ],
            )
            .unwrap();
            let mut meta = flush_batches(
                vec![batch],
                "events",
                directory.path(),
                Arc::clone(&schema),
                None,
                None,
                None,
                None,
                None,
                None,
                0,
                offset,
                None,
            )
            .await
            .unwrap()
            .unwrap();
            if let Some(config) = &config {
                let path = directory
                    .path()
                    .join("tables/events")
                    .join(&meta.id)
                    .join("data.parquet");
                rust_olap::object_storage::upload_to_object_store(
                    &rust_olap::object_storage::build_object_store(config).unwrap(),
                    &path,
                    &config.segment_key("events", &meta.id),
                )
                .await
                .unwrap();
                meta.parquet_location = Some(config.segment_url("events", &meta.id));
                std::fs::remove_file(path).unwrap();
            }
            let valid = if offset == 1 {
                if extra {
                    (1..2).collect()
                } else {
                    roaring::RoaringBitmap::new()
                }
            } else {
                (0..1).collect()
            };
            rust_olap::bitmap_registry::register_durable_bitmap(
                &state.bitmap_registry,
                "events",
                &meta.id,
                valid,
            )
            .unwrap();
            catalog
                .write()
                .unwrap()
                .add_segment("events", meta)
                .unwrap();
        }
        state.object_store_config = config.clone();
        let hot = Arc::new(RwLock::new(vec![Arc::new(
            MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 2),
        )]));
        let provider = Arc::new(
            MutableTableProvider::new(
                Arc::clone(&schema),
                Arc::new(datafusion::datasource::empty::EmptyTable::new(schema)),
                Arc::clone(&hot),
                Arc::clone(&state.parquet_metadata_cache),
            )
            .with_bitmap_registry(Arc::clone(&state.bitmap_registry))
            .with_object_store_config(config.clone()),
        );
        provider
            .refresh_immutable_from_catalog(&catalog, "events")
            .unwrap();
        register_table_provider(
            &state.table_provider_registry,
            "events",
            Arc::clone(&provider),
        )
        .unwrap();
        state.active_ingestions.insert(
            "events".to_owned(),
            ActiveIngestion {
                tasks: Vec::new(),
                mutable_segments: hot,
                topic: "events".to_owned(),
                partition_count: 1,
            },
        );
        let ctx = SessionContext::new();
        if let Some(config) = &config {
            rust_olap::register_s3_object_store(&ctx, config).unwrap();
        }
        ctx.register_table(
            "public.events",
            Arc::clone(&provider) as Arc<dyn datafusion::catalog::TableProvider>,
        )
        .unwrap();
        handle_stop(&ctx, "events", &catalog, &mut state)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(
            &provider,
            &get_table_provider(&state.table_provider_registry, "events").unwrap()
        ));
        let registered = ctx.table_provider("public.events").await.unwrap();
        let expected = Arc::clone(&provider) as Arc<dyn datafusion::catalog::TableProvider>;
        assert!(Arc::ptr_eq(&registered, &expected));
        let rows = ctx
            .sql("SELECT value FROM events ORDER BY value")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values: Vec<i64> = rows
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(values, if extra { vec![20, 30] } else { vec![20] });
        let count = ctx
            .sql("SELECT COUNT(*) FROM events")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            count[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            if extra { 2 } else { 1 }
        );
        assert!(!state.active_ingestions.contains_key("events"));
        (directory, catalog, state, ctx, provider)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stop_keeps_committed_upsert_mask_for_native_sql() {
        drop(stopped_upsert_query(false, false).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stop_keeps_remote_physical_locations_without_local_parquet() {
        drop(stopped_upsert_query(true, false).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stop_rejects_mismatched_registered_provider_without_clearing_owner() {
        let (_directory, catalog, mut state, ctx, provider) =
            stopped_upsert_query(false, false).await;
        let config = IngestionConfig::new(
            "events".to_owned(),
            "events".to_owned(),
            "events".to_owned(),
            "test".to_owned(),
        );
        catalog
            .write()
            .unwrap()
            .set_ingestion_config("events", config)
            .unwrap();
        state.active_ingestions.insert(
            "events".to_owned(),
            ActiveIngestion {
                tasks: Vec::new(),
                mutable_segments: Arc::new(RwLock::new(Vec::new())),
                topic: "events".to_owned(),
                partition_count: 1,
            },
        );
        let other: Arc<dyn datafusion::catalog::TableProvider> =
            Arc::new(datafusion::datasource::empty::EmptyTable::new(
                datafusion::catalog::TableProvider::schema(provider.as_ref()),
            ));
        ctx.deregister_table("public.events").unwrap();
        ctx.register_table("public.events", Arc::clone(&other))
            .unwrap();
        let error = handle_stop(&ctx, "events", &catalog, &mut state)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("registered provider differs"));
        assert!(state.active_ingestions.contains_key("events"));
        assert!(
            catalog
                .read()
                .unwrap()
                .get_table("events")
                .unwrap()
                .ingestion_config()
                .is_some()
        );
        assert!(Arc::ptr_eq(
            &other,
            &ctx.table_provider("public.events").await.unwrap()
        ));
        assert!(Arc::ptr_eq(
            &provider,
            &rust_olap::ingestion::mutable_table_provider::get_table_provider(
                &state.table_provider_registry,
                "events",
            )
            .unwrap(),
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stop_ingest_recovery_failure_fences_new_plans_and_retry_installs_coherent_provider() {
        let (directory, catalog, mut state, ctx, old_provider) =
            stopped_upsert_query(false, false).await;
        let delayed = ctx.sql("SELECT COUNT(*) FROM events").await.unwrap();
        let old_plan = ctx
            .sql("SELECT COUNT(*) FROM events")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("events-topic", 1, 1).unwrap();
        let args = format!(
            "events-topic events --brokers {}",
            cluster.bootstrap_servers()
        );
        crate::recovery::fail_next_manual_recovery(&catalog);
        assert!(handle_ingest(&ctx, &args, directory.path(), &catalog, &mut state).is_err());
        assert!(
            ctx.sql("SELECT COUNT(*) FROM events")
                .await
                .unwrap()
                .collect()
                .await
                .is_err()
        );
        assert!(delayed.collect().await.is_err());
        let old = datafusion::physical_plan::collect(old_plan, ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(
            old[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1
        );
        handle_ingest(&ctx, &args, directory.path(), &catalog, &mut state).unwrap();
        let new_provider = rust_olap::ingestion::mutable_table_provider::get_table_provider(
            &state.table_provider_registry,
            "events",
        )
        .unwrap();
        assert!(!Arc::ptr_eq(&old_provider, &new_provider));
        let rows = ctx
            .sql("SELECT value FROM events")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(
            rows[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            20
        );
        assert!(
            old_provider
                .with_upsert_visibility(
                    rust_olap::ingestion::mutable_table_provider::VisibilityOwner {
                        partition: 0,
                        offset: 99
                    },
                    || Ok(())
                )
                .is_err()
        );
        handle_stop(&ctx, "events", &catalog, &mut state)
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn paused_remote_recovery_prevents_compaction_publication_and_preserves_both_keys() {
        use futures::StreamExt as _;
        let (directory, catalog, state, ctx, _) = stopped_upsert_query(true, true).await;
        let original = catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segment("events__p0__o1")
            .unwrap()
            .clone();
        let config = state.object_store_config.as_ref().unwrap().clone();
        let store = rust_olap::object_storage::build_object_store(&config).unwrap();
        let mut compaction = rust_olap::compaction::BackgroundCompactionTask::new(
            Arc::clone(&catalog),
            directory.path().to_path_buf(),
            Arc::clone(&state.bitmap_registry),
            Arc::clone(&state.pk_index_registry),
            Arc::clone(&state.table_provider_registry),
            Arc::clone(&state.parquet_metadata_cache),
        )
        .with_object_store_config(config)
        .with_policy(rust_olap::compaction::CompactionPolicy {
            min_segment_age: std::time::Duration::ZERO,
            min_invalid_rows: 1,
            min_invalid_ratio: 0.1,
            scan_interval: std::time::Duration::from_secs(1),
        });
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("events-topic", 1, 1).unwrap();
        let args = format!(
            "events-topic events --brokers {}",
            cluster.bootstrap_servers()
        );
        let (selected, release) = crate::recovery::pause_next_manual_recovery(&catalog);
        let recovery_catalog = Arc::clone(&catalog);
        let recovery_ctx = ctx.clone();
        let recovery_root = directory.path().to_path_buf();
        let recovering = tokio::task::spawn_blocking(move || {
            let mut state = state;
            let result = handle_ingest(
                &recovery_ctx,
                &args,
                &recovery_root,
                &recovery_catalog,
                &mut state,
            );
            (state, result)
        });
        tokio::task::spawn_blocking(move || {
            selected
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap()
        })
        .await
        .unwrap();
        compaction.start();
        // A new immutable Parquet object proves the actual remote staging path
        // ran, while the selected descriptor must remain unchanged under the gate.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let objects: Vec<_> = store.list(None).collect().await;
                if objects
                    .iter()
                    .filter(|entry| {
                        entry
                            .as_ref()
                            .is_ok_and(|meta| meta.location.as_ref().ends_with(".parquet"))
                    })
                    .count()
                    > 2
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            catalog
                .read()
                .unwrap()
                .get_table("events")
                .unwrap()
                .segment(&original.id),
            Some(&original)
        );
        release.send(()).unwrap();
        let (mut state, result) = recovering.await.unwrap();
        result.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if catalog
                    .read()
                    .unwrap()
                    .get_table("events")
                    .unwrap()
                    .segment(&original.id)
                    .unwrap()
                    .row_count
                    == 1
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        compaction.shutdown().await;
        let rows = ctx
            .sql("SELECT value FROM events ORDER BY value")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values: Vec<_> = rows
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(values, [20, 30]);
        handle_stop(&ctx, "events", &catalog, &mut state)
            .await
            .unwrap();
    }
}
