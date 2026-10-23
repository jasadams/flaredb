//! Installed native retirement and admission integration. These tests run the
//! production background collector, real immutable Parquet generations and
//! native provider admission; no direct deletion stands in for collection.
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use chrono::Utc;
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::{SessionConfig, SessionContext};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::physical_plan::collect;
use roaring::RoaringBitmap;
use rust_olap::bitmap_registry::{BitmapRegistry, new_bitmap_registry, register_bitmap};
use rust_olap::catalog::{Catalog, SegmentMetadata};
use rust_olap::compaction::{BackgroundCompactionTask, CompactionPolicy};
use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::read_lifetime::{ReadLifetime, ReadLifetimeError, ReaderClock, ReaderPolicy};
use rust_olap::reader_retirement::{
    NativeRetirementAuthority, RetirementCatalog, RetirementRoot, RetirementState,
    install_writer_gate, prepare_writer_root,
};
use rust_olap::schema_provider::OlapSchema;
use rust_olap::upsert::{UpsertConfig, UpsertMode};
use tempfile::TempDir;

#[derive(Debug, Default)]
struct Clock(AtomicU64);
impl ReaderClock for Clock {
    fn now_ns(&self) -> std::result::Result<u64, ReadLifetimeError> {
        Ok(self.0.load(Ordering::SeqCst))
    }
}

struct Fixture {
    root: TempDir,
    catalog: Arc<RwLock<Catalog>>,
    bitmaps: BitmapRegistry,
    metadata: Arc<ParquetMetadataCache>,
    policy: ReaderPolicy,
}
impl Fixture {
    fn new(upsert: bool) -> Result<Self> {
        Self::new_with_policy(
            upsert,
            ReaderPolicy::new("retirement-integration".into(), 10, 1030)?,
        )
    }
    fn new_with_policy(upsert: bool, policy: ReaderPolicy) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let mut catalog = Catalog::load(root.path())?;
        let upsert = upsert.then(|| UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".into()],
            comparison_column: None,
            max_entries: None,
        });
        catalog.create_table_with_config("items", schema(), None, upsert)?;
        catalog.set_reader_policy(&policy)?;
        let segment = write_generation(root.path(), "segment", &[1, 2, 3, 4, 5], &[0, 2, 4])?;
        catalog.add_segment("items", metadata("segment", &segment, 5, Some(2))?)?;
        catalog.save()?;
        let bitmaps = new_bitmap_registry();
        register_bitmap(
            &bitmaps,
            "items",
            "segment",
            [0, 2, 4].into_iter().collect(),
        )?;
        let fixture = Self {
            root,
            catalog: Arc::new(RwLock::new(catalog)),
            bitmaps,
            metadata: Arc::new(ParquetMetadataCache::new(32)),
            policy,
        };
        fixture.install(true)?;
        Ok(fixture)
    }
    fn install(&self, enabled: bool) -> Result<()> {
        install_writer_gate(
            self.root.path(),
            self.policy.clone(),
            enabled,
            Arc::new(NativeRetirementAuthority {
                data_dir: self.root.path().to_owned(),
                policy: self.policy.clone(),
                owned: None,
                native_remote: true,
            }),
        )
    }
    fn background(&self, compact: bool) -> BackgroundCompactionTask {
        BackgroundCompactionTask::new(
            Arc::clone(&self.catalog),
            self.root.path().to_owned(),
            Arc::clone(&self.bitmaps),
            rust_olap::upsert::new_pk_index_registry(),
            rust_olap::ingestion::mutable_table_provider::new_table_provider_registry(),
            Arc::clone(&self.metadata),
        )
        .with_policy(CompactionPolicy {
            min_segment_age: Duration::ZERO,
            min_invalid_rows: if compact { 1 } else { usize::MAX },
            min_invalid_ratio: 0.1,
            scan_interval: Duration::from_secs(1),
        })
    }
    fn storage(&self) -> OlapSchema {
        OlapSchema::new(
            Arc::clone(&self.catalog),
            Arc::new(InvertedIndexCache::new(0)),
            Arc::new(BloomFilterCache::new(0)),
            None,
            Arc::clone(&self.metadata),
        )
        .with_bitmap_registry(Arc::clone(&self.bitmaps))
    }
    fn root_for(&self, id: &str, object: &Path, identity: String) -> Result<RetirementRoot> {
        let catalog = self
            .catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        let table = catalog.get_table("items").context("items table")?;
        Ok(RetirementRoot {
            root_id: id.into(),
            table_uuid: table.table_uuid().to_owned(),
            authority: self.root.path().to_string_lossy().into_owned(),
            identity,
            policy_id: self.policy.policy_id.clone(),
            objects: vec![object.to_string_lossy().into_owned()],
            state: RetirementState::Prepared,
            next_object: 0,
            retained_bytes: 0,
        })
    }
}
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}
fn write_generation(data_dir: &Path, id: &str, ids: &[i64], valid: &[u32]) -> Result<PathBuf> {
    let directory = data_dir.join("tables/items").join(id);
    std::fs::create_dir_all(&directory)?;
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(vec!["value"; ids.len()])),
        ],
    )?;
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(directory.join("data.parquet"))?,
        schema(),
        None,
    )?;
    writer.write(&batch)?;
    writer.close()?;
    let bitmap: RoaringBitmap = valid.iter().copied().collect();
    bitmap.serialize_into(std::fs::File::create(directory.join("valid_docs.bitmap"))?)?;
    Ok(directory)
}
fn metadata(
    id: &str,
    directory: &Path,
    rows: usize,
    invalid: Option<usize>,
) -> Result<SegmentMetadata> {
    Ok(SegmentMetadata {
        id: id.into(),
        row_count: rows,
        size_bytes: std::fs::metadata(directory.join("data.parquet"))?.len(),
        created_at: Utc::now() - chrono::Duration::days(5000),
        index_config_hash: None,
        index_size_bytes: None,
        indexed_at: None,
        invalid_row_count: invalid,
        inverted_index_hash: None,
        bloom_filter_hash: None,
        range_index_hash: None,
        parquet_location: None,
    })
}
fn raw_rows(path: &Path) -> Result<usize> {
    let mut reader =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path)?)?.build()?;
    reader.try_fold(0, |rows, batch| Ok(rows + batch?.num_rows()))
}
async fn until(condition: impl Fn() -> bool) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(7), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("background production collector did not make expected progress")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_admitted_generation_survives_real_compaction_and_expired_plan_does_not_succeed()
-> Result<()> {
    let fixture = Fixture::new(true)?;
    let clock = Arc::new(Clock::default());
    let lifetime = ReadLifetime::with_clock(Duration::from_millis(10), clock.clone())?;
    let admitted = fixture
        .storage()
        .admit_native("items", Arc::clone(&lifetime), Duration::from_millis(10))
        .await?
        .context("admitted items")?;
    let context =
        SessionContext::new_with_config(SessionConfig::new().with_extension(Arc::clone(&lifetime)));
    let old_plan = admitted
        .provider
        .scan(&context.state(), None, &[], None)
        .await?;
    let old_alias = admitted
        .local_leases
        .values()
        .next()
        .context("admission pins original generation")?
        .path()
        .context("local alias")?
        .to_owned();
    ensure!(
        raw_rows(&old_alias)? == 5,
        "old view must retain original physical rows"
    );
    let mut task = fixture.background(true);
    task.start();
    let directory = fixture.root.path().join("tables/items/segment");
    until(|| {
        fixture.catalog.read().is_ok_and(|catalog| {
            catalog
                .get_table("items")
                .is_some_and(|table| table.segments()[0].row_count == 3)
        })
    })
    .await?;
    ensure!(
        directory.with_extension("old").exists(),
        "compaction backup must wait for production gate"
    );
    ensure!(
        raw_rows(&directory.join("data.parquet"))? == 3,
        "compaction wrote a new immutable physical generation"
    );
    let batches = collect(Arc::clone(&old_plan), context.task_ctx()).await?;
    let ids: Vec<i64> = batches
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
    ensure!(
        ids == [1, 3, 5],
        "old admission must retain original generation AND its original bitmap"
    );
    clock.0.store(10_000_000, Ordering::SeqCst);
    until(|| !directory.with_extension("old").exists()).await?;
    ensure!(
        old_alias.exists(),
        "additional local hardlink protection remains independent"
    );
    let error = collect(old_plan, context.task_ctx()).await.unwrap_err();
    ensure!(
        error.to_string().contains("deadline"),
        "expired retained plan must report deadline: {error}"
    );
    task.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn old_current_age_restart_lost_journal_and_drop_recreate_use_installed_gate() -> Result<()> {
    let fixture = Fixture::new(false)?;
    let source = fixture
        .root
        .path()
        .join("tables/items/segment/data.parquet");
    let current = fixture.root_for(
        "old-current",
        source.parent().unwrap(),
        rust_olap::file_lifetime::local_generation(&source)?,
    )?;
    prepare_writer_root(fixture.root.path(), current)?;
    let mut task = fixture.background(false);
    task.start();
    tokio::time::sleep(Duration::from_millis(1250)).await;
    ensure!(
        source.exists(),
        "very old CURRENT generation is never retired by creation age"
    );
    task.shutdown().await;
    let lease = rust_olap::file_lifetime::acquire_local(&source)?;
    let alias = lease.path().context("native original hardlink")?.to_owned();
    let archive;
    {
        let mut catalog = fixture
            .catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        let uuid = catalog
            .get_table("items")
            .context("current native table")?
            .table_uuid()
            .to_owned();
        archive = fixture
            .root
            .path()
            .join("reader-retirement/data")
            .join(&uuid);
        std::fs::create_dir_all(archive.parent().unwrap())?;
        let root = RetirementRoot {
            root_id: "drop-original".into(),
            table_uuid: uuid.clone(),
            authority: fixture.root.path().to_string_lossy().into_owned(),
            identity: rust_olap::file_lifetime::local_generation(&source)?,
            policy_id: fixture.policy.policy_id.clone(),
            objects: vec![archive.to_string_lossy().into_owned()],
            state: RetirementState::Prepared,
            next_object: 0,
            retained_bytes: 0,
        };
        prepare_writer_root(fixture.root.path(), root)?;
        rust_olap::file_lifetime::with_local_mutation(|| {
            std::fs::rename(fixture.root.path().join("tables/items"), &archive)?;
            Ok(())
        })?;
        catalog.drop_table("items")?;
        catalog.create_table("items", schema())?;
        let recreated = write_generation(fixture.root.path(), "segment", &[999], &[0])?;
        catalog.add_segment("items", metadata("segment", &recreated, 1, None)?)?;
        catalog.save()?;
        ensure!(
            catalog.get_table("items").unwrap().table_uuid() != uuid,
            "recreate has fresh ownership"
        );
    }
    ensure!(
        raw_rows(&alias)? == 5,
        "DROP archive must preserve admitted hardlink namespace"
    );
    fixture.install(true)?; // Writer restart while old independent lease remains alive.
    let mut task = fixture.background(false);
    task.start();
    tokio::time::sleep(Duration::from_millis(100)).await;
    ensure!(
        archive.exists(),
        "replay must not treat restart as draining readers"
    );
    until(|| !archive.exists()).await?;
    ensure!(
        raw_rows(&source)? == 1,
        "DROP cleanup must preserve recreated name's fresh generation"
    );
    task.shutdown().await;
    // Simulate losing journal records for a native orphan while catalog and
    // managed inventory remain. Startup reconstructs ownership and full hold.
    for entry in std::fs::read_dir(fixture.root.path().join("reader-retirement"))? {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "json")
        {
            std::fs::remove_file(path)?;
        }
    }
    let orphan = write_generation(fixture.root.path(), "orphan", &[42], &[0])?;
    fixture.install(true)?;
    let mut task = fixture.background(false);
    task.start();
    tokio::time::sleep(Duration::from_millis(100)).await;
    ensure!(
        orphan.exists(),
        "unknown orphan full quarantine starts from first observation"
    );
    until(|| !orphan.exists()).await?;
    ensure!(
        source.exists(),
        "lost journal rebuild preserves authoritative current"
    );
    let replay = RetirementCatalog::open(fixture.root.path(), fixture.policy.clone(), true)?;
    // Object removal precedes the collector's durable Done journal write.
    // Synchronize on that write rather than treating file absence as completion.
    until(|| {
        replay
            .roots()
            .any(|root| root.is_ok_and(|root| root.state == RetirementState::Done))
    })
    .await?;
    ensure!(
        replay
            .roots()
            .any(|root| root.is_ok_and(|root| root.state == RetirementState::Done)),
        "collector durably records completion"
    );
    task.shutdown().await;
    Ok(())
}

/// The first awaited SQL resolution is the admission barrier: compaction cannot
/// start until the original generation and bitmap are captured. The second
/// barrier waits for publication before building the mixed physical plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_mixed_aliases_keep_admitted_generation_across_compaction() -> Result<()> {
    use datafusion::execution::SessionStateBuilder;
    use rust_olap::index_cache::StarTreeIndexCache;
    use rust_olap::managed_query::{ManagedQuery, QuerySettings};
    use rust_olap::query_exec::SegmentQueryPlanner;
    use rust_olap::query_path::{QueryPath, extract_query_path};
    use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

    let fixture = Fixture::new_with_policy(
        true,
        ReaderPolicy::new("mixed-native-admission".into(), 1000, 4000)?,
    )?;
    let planner = SegmentQueryPlanner::new(
        Arc::clone(&fixture.catalog),
        fixture.root.path().to_owned(),
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
    )
    .with_bitmap_registry(Arc::clone(&fixture.bitmaps))
    .with_metadata_cache(Arc::clone(&fixture.metadata));
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(SessionConfig::new().with_extension(Arc::new(QuerySettings {
            timeout: Duration::from_secs(1),
            managed_gc: true,
        })))
        .with_optimizer_rule(Arc::new(StarTreeOptimizer::new(Arc::clone(
            &fixture.catalog,
        ))))
        .with_query_planner(Arc::new(StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        }))
        .build();
    let context = SessionContext::new_with_state(state);
    context
        .catalog("datafusion")
        .context("default catalog")?
        .register_schema("public", Arc::new(fixture.storage()))?;
    let query = ManagedQuery::begin(&context, Some(Duration::from_secs(1))).await?;
    let admitted = query.sql("SELECT id FROM items").await?;
    let admitted_plan = query.plan(admitted).await?;
    let mut task = fixture.background(true);
    task.start();
    until(|| {
        fixture.catalog.read().is_ok_and(|catalog| {
            catalog
                .get_table("items")
                .is_some_and(|table| table.segments()[0].row_count == 3)
        })
    })
    .await?;
    let mixed = query.sql(
        "WITH raw AS (SELECT id, name FROM items), \
         grouped AS (SELECT name, SUM(id) AS total FROM items GROUP BY name) \
         SELECT raw.id, grouped.total FROM raw JOIN grouped ON raw.name = grouped.name ORDER BY raw.id",
    ).await?;
    let plan = query.plan(mixed).await?;
    let path = extract_query_path(&plan);
    ensure!(
        path.path == QueryPath::SegmentQuery && path.scan_segments > 0,
        "mixed query must execute the aggregate extension and raw alias: {path:?}"
    );
    let batches = collect(Arc::clone(&plan), query.ctx.task_ctx()).await?;
    let mut values = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("id")?;
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("sum")?;
        values.extend((0..batch.num_rows()).map(|row| (ids.value(row), sums.value(row))));
    }
    ensure!(
        values == [(1, 9), (3, 9), (5, 9)],
        "both aliases must use the original physical generation with its original validity mask: {values:?}"
    );
    let backup = fixture.root.path().join("tables/items/segment.old");
    ensure!(backup.exists(), "full retirement hold must protect backup");
    until(|| !backup.exists()).await?;
    let error = collect(plan, query.ctx.task_ctx()).await.unwrap_err();
    ensure!(
        error.to_string().contains("deadline"),
        "retained mixed plan must expire: {error}"
    );
    // Keep the independently admitted raw plan alive through collection too.
    let error = collect(admitted_plan, query.ctx.task_ctx())
        .await
        .unwrap_err();
    ensure!(
        error.to_string().contains("deadline"),
        "raw alias must share the original deadline: {error}"
    );
    task.shutdown().await;
    Ok(())
}
