// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-254 spike: write Iceberg position deletes for upsert rows FlareDB replaced.
//!
//! The production seal is append-only (`fast_append`), so this test seals two
//! upsert segments through the real [`seal_segment`] path (which is what
//! produces the data files and the exact committed row order), then commits
//! position deletes for the older versions of the keys segment two replaced.
//!
//! The delete commit needs the prototype `RowDeltaAction` in
//! `vendor/iceberg-rust` (separate commit, marked as a spike): the pinned rev has
//! no delete-commit API, and `FastAppendAction` refuses non-`Data` content. The
//! test proves both shapes the design considers:
//!
//! 1. delete files in their own row-delta snapshot (after both production seals);
//! 2. data files and delete files in one row-delta snapshot (the shape the
//!    recommended design uses at seal time).
//!
//! Readers exercised: iceberg-rust's own `TableScan::to_arrow`, FlareDB's
//! `IcebergScanProvider` (the provider that serves foreign Iceberg reads and owns
//! the owned cold-scan fallback), the same provider with the worker decoded-column
//! cache hooks, and the foreign-Iceberg star-tree delete gate. A second ignored
//! test writes the same position deletes to the FLA-253 REST+MinIO stack and has
//! PyIceberg read the table, so the interop contract is proven against a different
//! engine as well. The same test also shows FlareDB's native all-local upsert path
//! still returning only the latest versions from its in-memory validity, and
//! records that `capture_committed_snapshot` currently refuses a row-delta
//! snapshot (the recovery change the design needs).
//!
//! Run the container-free prototype with:
//! `cargo test --test iceberg_position_delete_spike upsert_seals -- --ignored --nocapture`
//! and the PyIceberg variant (Docker + the pinned venv) with
//! `cargo test --test iceberg_position_delete_spike pyiceberg -- --ignored --nocapture`.

#[path = "common/iceberg_rest_stack.rs"]
mod iceberg_rest_stack;

mod common;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt as _;
use iceberg::CatalogBuilder;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Schema as IcebergSchema,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;
use roaring::RoaringBitmap;
use rust_olap::catalog::{Catalog as OlapCatalog, SegmentMetadata};
use rust_olap::column_cache::DecodedColumnCache;
use rust_olap::iceberg_sink::IcebergSink;
use rust_olap::iceberg_startree::cache_hooks::WorkerIcebergReadHooks;
use rust_olap::iceberg_startree::scan_segment::IcebergScanProvider;
use rust_olap::index_catalog::SnapshotId;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::table_settings::TableSettings;
use rust_olap::upsert::manager::{PartitionUpsertManager, SegmentRef};
use rust_olap::upsert::{UpsertConfig, UpsertMode};
use serde::Deserialize;
use tempfile::TempDir;
use tokio::io::AsyncReadExt as _;

use common::{SealSpec, seal_with};
use iceberg_rest_stack::IcebergRestStack;

const TABLE: &str = "accounts";

fn schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn batch(rows: &[(i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
        ],
    )
    .expect("record batch")
}

fn upsert() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
        max_entries: None,
    }
}

/// A writer sink over the raw (mutable) file catalog, plus the same catalog
/// handle for the prototype row delta. `IcebergSink::catalog()` deliberately
/// returns a read-only facade, so a production delete commit must be a gated
/// sink API; this test needs the raw handle to prove the commit itself works.
async fn raw_warehouse(data_dir: &Path) -> Result<(Arc<dyn Catalog>, Arc<IcebergSink>)> {
    let warehouse = data_dir.join("warehouse");
    std::fs::create_dir_all(&warehouse).context("create warehouse")?;
    let file_io =
        iceberg::io::FileIOBuilder::new(Arc::new(iceberg::io::LocalFsStorageFactory)).build();
    let catalog: Arc<dyn Catalog> = Arc::new(
        rust_olap::iceberg_file_catalog::FileCatalog::open(
            &data_dir.join("iceberg_catalog"),
            warehouse
                .to_str()
                .context("warehouse path is UTF-8")?
                .to_owned(),
            file_io,
        )
        .context("open file catalog")?,
    );
    let namespace = iceberg::NamespaceIdent::new("flaredb".to_owned());
    if !catalog
        .namespace_exists(&namespace)
        .await
        .context("namespace exists")?
    {
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .context("create namespace")?;
    }
    let sink = Arc::new(IcebergSink::with_catalog(Arc::clone(&catalog), "flaredb"));
    Ok((catalog, sink))
}

/// The table the writer's catalog currently holds. Reloaded after every commit:
/// a `Table` carries the metadata generation it was loaded at.
async fn load_table(sink: &IcebergSink) -> Result<Table> {
    let ident = TableIdent::new(sink.namespace().clone(), TABLE.to_owned());
    sink.catalog()
        .load_table(&ident)
        .await
        .context("load accounts table")
}

/// Rows as `id,name`, sorted by `id`, from record batches with an `id` and a
/// `name` column.
fn rows(batches: &[RecordBatch]) -> Result<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column_by_name("id")
            .context("id column")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("id is Int64")?;
        let names = batch
            .column_by_name("name")
            .context("name column")?
            .as_any()
            .downcast_ref::<StringArray>()
            .context("name is Utf8")?;
        for row in 0..batch.num_rows() {
            rows.push(format!("{},{}", ids.value(row), names.value(row)));
        }
    }
    rows.sort();
    Ok(rows)
}

async fn read_with_iceberg(table: &Table) -> Result<Vec<String>> {
    let scan = table
        .scan()
        .select(["id", "name"])
        .build()
        .context("build iceberg scan")?;
    let batches = scan
        .to_arrow()
        .await
        .context("iceberg TableScan::to_arrow")?
        .try_collect::<Vec<_>>()
        .await
        .context("collect iceberg scan batches")?;
    rows(&batches)
}

async fn query_rows(ctx: &SessionContext) -> Result<Vec<String>> {
    let batches = ctx
        .sql("SELECT id, name FROM accounts ORDER BY id")
        .await
        .context("plan FlareDB scan")?
        .collect()
        .await
        .context("execute FlareDB scan")?;
    rows(&batches)
}

async fn read_with_flaredb(table: Table, snapshot_id: i64) -> Result<Vec<String>> {
    let provider = IcebergScanProvider::new(table, SnapshotId(snapshot_id))
        .context("FlareDB IcebergScanProvider")?;
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, Arc::new(provider))
        .context("register FlareDB iceberg scan table")?;
    query_rows(&ctx).await
}

/// The same FlareDB scan with the worker's decoded-column cache hooks, as the
/// production session config installs them (`main.rs`). iceberg-rust declines
/// the raw/cache replacement for any scan task that has delete files
/// (`arrow/reader/pipeline.rs`, `cache_eligible`), so this path must still see
/// only the latest rows; sharing the cache across the before/after reads proves
/// the cached bytes cannot bypass the deletes.
async fn read_with_flaredb_cache_hooks(
    table: Table,
    snapshot_id: i64,
    decoded: Arc<DecodedColumnCache>,
) -> Result<Vec<String>> {
    let provider = IcebergScanProvider::new(table, SnapshotId(snapshot_id))
        .context("FlareDB IcebergScanProvider")?;
    let config = rust_olap::default_session_config().with_extension(
        WorkerIcebergReadHooks::extension(Arc::new(ParquetMetadataCache::new(0)), decoded),
    );
    let ctx = SessionContext::new_with_config(config);
    ctx.register_table(TABLE, Arc::new(provider))
        .context("register FlareDB iceberg scan table")?;
    query_rows(&ctx).await
}

/// Write `rows` as a Parquet data file of `table`, using the same writer (and
/// the same table-schema alignment) the production seal uses.
async fn write_data_file(table: &Table, rows: RecordBatch) -> Result<DataFile> {
    let table_arrow = Arc::new(
        <ArrowSchema as TryFrom<&iceberg::spec::Schema>>::try_from(
            table.metadata().current_schema().as_ref(),
        )
        .context("table arrow schema")?,
    );
    let aligned = rust_olap::iceberg_schema::cast_batch_to_schema(&rows, &table_arrow)
        .context("align batch to table schema")?;
    let rolling = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(
            WriterProperties::builder().build(),
            table.metadata().current_schema().clone(),
        ),
        usize::MAX,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).context("location generator")?,
        DefaultFileNameGenerator::new(
            uuid::Uuid::now_v7().to_string(),
            None,
            DataFileFormat::Parquet,
        ),
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .context("build data file writer")?;
    writer.write(aligned).await.context("write data file")?;
    let mut files = writer.close().await.context("close data file writer")?;
    anyhow::ensure!(
        files.len() == 1,
        "expected one data file, got {}",
        files.len()
    );
    Ok(files.remove(0))
}

/// The canonical position-delete schema: `file_path` (string) and `pos` (long)
/// with Iceberg's reserved field ids.
fn position_delete_schema() -> Arc<IcebergSchema> {
    Arc::new(
        IcebergSchema::builder()
            .with_fields(vec![
                iceberg::metadata_columns::delete_file_path_field().clone(),
                iceberg::metadata_columns::delete_file_pos_field().clone(),
            ])
            .build()
            .expect("position delete schema"),
    )
}

/// Write a position delete Parquet file for `(data_file_path, row_position)`
/// entries, sorted by path then position as the spec requires. The generic
/// Parquet writer tags its output `Data`; retag it as position deletes (the
/// pinned rev has no position-delete writer, so this is the spike's stand-in for
/// the writer upstream `main` now has).
async fn write_position_delete_file(table: &Table, entries: &[(String, i64)]) -> Result<DataFile> {
    let mut entries = entries.to_vec();
    entries.sort();
    let schema = position_delete_schema();
    let arrow_schema = Arc::new(schema_to_arrow_schema(&schema).context("delete arrow schema")?);
    let paths = StringArray::from_iter_values(entries.iter().map(|(path, _)| path.as_str()));
    let positions = Int64Array::from_iter_values(entries.iter().map(|(_, pos)| *pos));
    let batch = RecordBatch::try_new(arrow_schema, vec![Arc::new(paths), Arc::new(positions)])
        .context("position delete batch")?;

    let rolling = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(WriterProperties::builder().build(), schema),
        usize::MAX,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).context("location generator")?,
        DefaultFileNameGenerator::new(
            uuid::Uuid::now_v7().to_string(),
            Some("deletes".to_owned()),
            DataFileFormat::Parquet,
        ),
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .context("build position delete writer")?;
    writer
        .write(batch)
        .await
        .context("write position delete file")?;
    let mut files = writer
        .close()
        .await
        .context("close position delete writer")?;
    anyhow::ensure!(
        files.len() == 1,
        "expected one position delete file, got {}",
        files.len()
    );
    let file = files.remove(0);
    let mut builder = DataFileBuilder::default();
    builder
        .content(DataContentType::PositionDeletes)
        .file_path(file.file_path().to_owned())
        .file_format(file.file_format())
        .partition(file.partition().clone())
        .record_count(file.record_count())
        .file_size_in_bytes(file.file_size_in_bytes())
        .column_sizes(file.column_sizes().clone())
        .value_counts(file.value_counts().clone())
        .null_value_counts(file.null_value_counts().clone())
        .nan_value_counts(file.nan_value_counts().clone())
        .lower_bounds(file.lower_bounds().clone())
        .upper_bounds(file.upper_bounds().clone())
        .split_offsets(file.split_offsets().map(<[i64]>::to_vec));
    if let Some(key_metadata) = file.key_metadata() {
        builder.key_metadata(Some(key_metadata.to_vec()));
    }
    let unique_paths: HashSet<&str> = entries.iter().map(|(path, _)| path.as_str()).collect();
    if unique_paths.len() == 1 {
        let path = unique_paths
            .into_iter()
            .next()
            .expect("one unique path")
            .to_owned();
        builder.referenced_data_file(Some(path));
    }
    builder.build().context("build position delete descriptor")
}

/// Commit the prototype row delta and print the snapshot it produced.
async fn commit_row_delta(
    catalog: &dyn Catalog,
    table: &Table,
    data_files: Vec<DataFile>,
    delete_files: Vec<DataFile>,
) -> Result<i64> {
    let tx = Transaction::new(table);
    let applied = tx
        .row_delta()
        .add_data_files(data_files)
        .add_delete_files(delete_files)
        .apply(tx.clone())
        .context("build row delta")?;
    let committed = applied.commit(catalog).await.context("commit row delta")?;
    let snapshot = committed
        .metadata()
        .current_snapshot()
        .context("row delta snapshot")?;
    let summary = snapshot.summary();
    println!(
        "row delta snapshot {}: operation={:?} added-data-files={:?} \
         added-delete-files={:?} added-position-deletes={:?} total-data-files={:?} \
         total-records={:?} total-delete-files={:?} total-position-deletes={:?}",
        snapshot.snapshot_id(),
        summary.operation,
        summary.additional_properties.get("added-data-files"),
        summary.additional_properties.get("added-delete-files"),
        summary.additional_properties.get("added-position-deletes"),
        summary.additional_properties.get("total-data-files"),
        summary.additional_properties.get("total-records"),
        summary.additional_properties.get("total-delete-files"),
        summary.additional_properties.get("total-position-deletes"),
    );
    Ok(snapshot.snapshot_id())
}

/// The physical positions of one committed segment that the rebuilt validity
/// marks invalid: every superseded row, derived from the manager's winner set
/// rather than from hand-picked keys.
fn replaced_positions(
    segment: &SegmentMetadata,
    validity: &HashMap<String, RoaringBitmap>,
) -> Result<Vec<u32>> {
    let row_count = u32::try_from(segment.row_count).context("segment row count fits u32")?;
    let valid = validity.get(&segment.id).cloned().unwrap_or_default();
    Ok((0..row_count).filter(|pos| !valid.contains(*pos)).collect())
}

/// Run the production owned-query path (`SELECT COUNT(*)` takes the upsert
/// SegmentQuery branch, whose hybrid split captures the committed generation).
async fn owned_count(ctx: &SessionContext) -> Result<usize> {
    let batches = ctx
        .sql("SELECT COUNT(*) FROM accounts")
        .await
        .context("plan owned query")?
        .collect()
        .await
        .context("execute owned query")?;
    let count = batches
        .first()
        .context("count batch")?
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("count is Int64")?
        .value(0);
    usize::try_from(count).context("count fits usize")
}

/// The committed row position of `key` if it currently points at `segment_id`.
fn committed_position(manager: &PartitionUpsertManager, segment_id: &str, key: i64) -> Result<u32> {
    let hash = manager.hash_primary_key(&batch(&[(key, "")]), 0)?;
    let location = manager.lookup(hash).context("old key is indexed")?;
    let SegmentRef::Immutable {
        segment_id: located,
    } = &location.segment_ref
    else {
        anyhow::bail!("old key is not in a sealed segment");
    };
    anyhow::ensure!(
        located == segment_id,
        "old key is in {located}, not {segment_id}"
    );
    Ok(location.doc_id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "FLA-254 spike: prototype row-delta commit in the vendored fork; run with --ignored"]
async fn upsert_seals_publish_position_deletes_for_replaced_rows() -> Result<()> {
    let tmp = TempDir::new().context("temp dir")?;
    let data_dir = tmp.path().join("data");
    let (raw_catalog, sink) = raw_warehouse(&data_dir).await?;
    let catalog = Arc::new(std::sync::RwLock::new(OlapCatalog::new(&data_dir)));
    sink.create_table(
        catalog.as_ref(),
        TABLE,
        &schema(),
        TableSettings {
            upsert: Some(upsert()),
            ..TableSettings::default()
        },
    )
    .await
    .context("create upsert table")?;

    // Segment one: keys 1, 2, 3. Sealed through the production seal.
    let segment_one = seal_with(
        &sink,
        SealSpec::new(
            &data_dir,
            TABLE,
            schema(),
            vec![batch(&[(1, "a1"), (2, "a2"), (3, "a3")])],
            0,
            10,
        ),
    )
    .await;
    catalog
        .write()
        .expect("catalog write")
        .add_segment(TABLE, segment_one.clone())?;

    // Segment two: keys 2 and 3 are replaced, 4 is new. Also a production seal.
    let segment_two = seal_with(
        &sink,
        SealSpec::new(
            &data_dir,
            TABLE,
            schema(),
            vec![batch(&[(2, "b2"), (3, "b3"), (4, "a4")])],
            0,
            20,
        ),
    )
    .await;
    catalog
        .write()
        .expect("catalog write")
        .add_segment(TABLE, segment_two.clone())?;

    // Derive the replaced positions the way startup does: `rebuild_upsert` reads
    // every committed row in commit order and returns the winner bitmaps. The
    // complement of a segment's bitmap is exactly the set a seal must delete.
    let captured = sink
        .capture_committed_snapshot(TABLE)
        .await
        .context("capture both segments")?
        .context("committed table")?;
    let rebuilt = captured
        .rebuild_upsert(&["id".to_owned()])
        .await
        .context("rebuild upsert validity")?;
    let validity: HashMap<String, RoaringBitmap> = rebuilt.validity.into_iter().collect();
    let manager = rebuilt.manager;
    let replaced_one = replaced_positions(&segment_one, &validity)?;
    println!(
        "segment one {}: {} rows, replaced positions {:?}",
        segment_one.id, segment_one.row_count, replaced_one
    );
    assert_eq!(replaced_one, [1, 2], "segment two replaced keys 2 and 3");
    let replaced_two = [(2, committed_position(&manager, &segment_two.id, 2)?)];

    let table = load_table(&sink).await?;
    let before = read_with_iceberg(&table).await?;
    println!(
        "before any deletes, iceberg reader sees {} versions: {:?}",
        before.len(),
        before
    );
    assert_eq!(before.len(), 6, "both versions of every key are visible");

    // The decoded-column cache path is eligible while there are no deletes.
    let decoded = Arc::new(DecodedColumnCache::new(8 << 20));
    let before_snapshot = table
        .metadata()
        .current_snapshot_id()
        .context("current snapshot before deletes")?;
    let hooked_before =
        read_with_flaredb_cache_hooks(table.clone(), before_snapshot, Arc::clone(&decoded)).await?;
    println!(
        "before any deletes, FlareDB with decoded-column hooks sees {} versions",
        hooked_before.len()
    );
    assert_eq!(hooked_before.len(), 6);

    // The real owned-query path works before deletes; this is the path that must
    // be corrected after deletes, not a hand-built SegmentTable.
    let bitmaps = rust_olap::bitmap_registry::new_bitmap_registry();
    rust_olap::bitmap_registry::register_bitmaps(
        &bitmaps,
        TABLE,
        validity
            .iter()
            .map(|(segment, bitmap)| (segment.clone(), bitmap.clone())),
    )?;
    let (owned_ctx, _, _) = common::create_test_session_with_bitmaps(
        &catalog,
        &data_dir,
        None,
        None,
        None,
        Arc::clone(&sink),
        Arc::clone(&bitmaps),
    );
    let count_before = owned_count(&owned_ctx).await?;
    println!("before any deletes, owned query path COUNT(*)={count_before}");
    assert_eq!(count_before, 4);

    // The row delta refuses a delete whose referenced data file is not live.
    let bogus =
        write_position_delete_file(&table, &[("s3://warehouse/missing.parquet".to_owned(), 0)])
            .await?;
    let error = commit_row_delta(raw_catalog.as_ref(), &table, Vec::new(), vec![bogus])
        .await
        .expect_err("a delete for a non-live data file must be refused");
    let rendered = format!("{error:#}");
    println!("row delta with a stale data-file reference refused: {rendered}");
    assert!(rendered.contains("not live"));

    // Shape one: a delete-only row-delta snapshot. Every delete names the exact
    // data file and physical row position of the version it replaces.
    let delete_one = write_position_delete_file(
        &table,
        &replaced_one
            .iter()
            .map(|pos| (segment_one.parquet_location.clone(), i64::from(*pos)))
            .collect::<Vec<_>>(),
    )
    .await?;
    println!(
        "position delete file: path={} rows={} bytes={}",
        delete_one.file_path(),
        delete_one.record_count(),
        delete_one.file_size_in_bytes()
    );
    let delete_snapshot =
        commit_row_delta(raw_catalog.as_ref(), &table, Vec::new(), vec![delete_one]).await?;
    let after_delete = load_table(&sink).await?;
    let delete_summary = after_delete
        .metadata()
        .snapshot_by_id(delete_snapshot)
        .context("delete snapshot")?
        .summary()
        .additional_properties
        .clone();
    assert_eq!(
        delete_summary.get("total-delete-files").map(String::as_str),
        Some("1")
    );
    assert_eq!(
        delete_summary
            .get("total-position-deletes")
            .map(String::as_str),
        Some("2")
    );

    // Shape two: data files and delete files in ONE snapshot, the seal-time
    // shape the design recommends. New row for key 2 replaces segment two's
    // version, and the delete names that version's exact position.
    let table = load_table(&sink).await?;
    let new_data = write_data_file(&table, batch(&[(2, "c2")])).await?;
    let delete_two = write_position_delete_file(
        &table,
        &replaced_two
            .iter()
            .map(|(_, pos)| (segment_two.parquet_location.clone(), i64::from(*pos)))
            .collect::<Vec<_>>(),
    )
    .await?;
    println!(
        "same-commit position delete file: path={} rows={} bytes={}",
        delete_two.file_path(),
        delete_two.record_count(),
        delete_two.file_size_in_bytes()
    );
    let same_commit = commit_row_delta(
        raw_catalog.as_ref(),
        &table,
        vec![new_data],
        vec![delete_two],
    )
    .await?;
    let table = load_table(&sink).await?;
    let same_summary = table
        .metadata()
        .snapshot_by_id(same_commit)
        .context("same-commit snapshot")?
        .summary()
        .additional_properties
        .clone();
    assert_eq!(
        same_summary.get("total-data-files").map(String::as_str),
        Some("3")
    );
    assert_eq!(
        same_summary.get("total-records").map(String::as_str),
        Some("7")
    );
    assert_eq!(
        same_summary.get("total-delete-files").map(String::as_str),
        Some("2")
    );
    assert_eq!(
        same_summary
            .get("total-position-deletes")
            .map(String::as_str),
        Some("3")
    );

    // Reader one: iceberg-rust's own TableScan, which applies the deletes.
    let latest = read_with_iceberg(&table).await?;
    println!("after deletes, iceberg reader sees: {latest:?}");
    assert_eq!(latest, ["1,a1", "2,c2", "3,b3", "4,a4"]);

    // Reader two: FlareDB's IcebergScanProvider, the TableScan path used for
    // foreign Iceberg tables and the owned cold-scan fallback.
    let snapshot_id = table
        .metadata()
        .current_snapshot_id()
        .context("current snapshot")?;
    let flaredb_latest = read_with_flaredb(table.clone(), snapshot_id).await?;
    println!("after deletes, FlareDB IcebergScanProvider sees: {flaredb_latest:?}");
    assert_eq!(flaredb_latest, latest);

    let hooked_latest =
        read_with_flaredb_cache_hooks(table.clone(), snapshot_id, Arc::clone(&decoded)).await?;
    println!("after deletes, FlareDB with decoded-column hooks sees: {hooked_latest:?}");
    assert_eq!(hooked_latest, latest);

    // The foreign-Iceberg star-tree gate accepts Parquet position deletes as an
    // applied delete kind, so a build reads post-delete rows; a Puffin deletion
    // vector is refused (see the design doc). This is the gate, not a build.
    let plan = rust_olap::iceberg_startree::build::resolve_supported_snapshot(
        &raw_catalog,
        "flaredb",
        TABLE,
    )
    .await
    .context("resolve star-tree build snapshot")?;
    println!(
        "star-tree build gate after deletes: merge_on_read={} data_files={}",
        plan.is_merge_on_read,
        plan.data_files.len()
    );
    assert!(
        plan.is_merge_on_read,
        "position deletes must be an applied delete kind for a star-tree build"
    );

    // The real owned-query path after the first delete commit must now fail: the
    // hybrid split captures the committed generation, and recovery refuses a
    // row-delta snapshot in the owned append ancestry. This is the gap ticket 4
    // must close; the hand-built SegmentTable this test used to assert around
    // bypassed the real planner.
    let error = owned_count(&owned_ctx)
        .await
        .expect_err("owned query path must fail on the row-delta ancestry today");
    let rendered = format!("{error:#}");
    println!("after deletes, owned query path error: {rendered}");
    assert!(
        rendered.contains("append-only snapshot history"),
        "expected the recovery refusal, got: {rendered}"
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// PyIceberg interop variant (container-backed, ignored)
// ---------------------------------------------------------------------------

/// The pinned PyIceberg/pyarrow versions from FLA-253.
const PYICEBERG_VERSION: &str = "0.12.0";
const PYARROW_VERSION: &str = "26.0.1";
/// A stalled catalog must fail the test, not hang it.
const PYICEBERG_TIMEOUT: Duration = Duration::from_secs(120);
const SETUP_COMMAND: &str = "run scripts/iceberg-interop/setup-venv.sh";

fn interop_python() -> PathBuf {
    if let Some(python) = std::env::var_os("FLAREDB_ICEBERG_INTEROP_PYTHON") {
        return PathBuf::from(python);
    }
    if let Some(venv) = std::env::var_os("FLAREDB_ICEBERG_INTEROP_VENV") {
        return PathBuf::from(venv).join("bin/python");
    }
    let cache = std::env::var_os("XDG_CACHE_HOME").map_or_else(
        || PathBuf::from(std::env::var_os("HOME").expect("HOME is set")).join(".cache"),
        PathBuf::from,
    );
    cache.join("flaredb/iceberg-interop-venv/bin/python")
}

fn require_pyiceberg() -> PathBuf {
    let python = interop_python();
    let output = std::process::Command::new(&python)
        .args([
            "-c",
            "import pyiceberg, pyarrow; \
             print(pyiceberg.__version__); print(pyarrow.__version__)",
        ])
        .output();
    let Ok(output) = output else {
        panic!(
            "PyIceberg is not installed for `{}`; {SETUP_COMMAND} (or set \
             FLAREDB_ICEBERG_INTEROP_PYTHON)",
            python.display()
        );
    };
    let versions = String::from_utf8_lossy(&output.stdout);
    let mut lines = versions.lines();
    let pyiceberg = lines.next().unwrap_or("<missing>").trim();
    let pyarrow = lines.next().unwrap_or("<missing>").trim();
    assert!(
        output.status.success() && pyiceberg == PYICEBERG_VERSION && pyarrow == PYARROW_VERSION,
        "`{}` has PyIceberg {pyiceberg} / pyarrow {pyarrow}, but the test requires \
         PyIceberg {PYICEBERG_VERSION} / pyarrow {PYARROW_VERSION}; {SETUP_COMMAND}",
        python.display()
    );
    python
}

async fn require_stack(test: &str) -> IcebergRestStack {
    IcebergRestStack::start(test).await.unwrap_or_else(|error| {
        panic!(
            "cannot start the REST catalog and MinIO (container runtime or image pull \
             failure): {error:#}. Start Docker or podman; docs/ICEBERG.md has the podman settings"
        )
    })
}

fn pyiceberg_args(stack: &IcebergRestStack, table: &str) -> Vec<String> {
    vec![
        "--uri".to_owned(),
        stack.rest_uri.clone(),
        "--warehouse".to_owned(),
        stack.warehouse(),
        "--s3-endpoint".to_owned(),
        stack.object_store.endpoint.clone(),
        "--s3-access-key".to_owned(),
        stack.object_store.access_key_id.clone(),
        "--s3-secret-key".to_owned(),
        stack.object_store.secret_access_key.clone(),
        "--s3-region".to_owned(),
        stack.object_store.region.clone(),
        "--table".to_owned(),
        table.to_owned(),
    ]
}

/// Run `scripts/iceberg-interop/pyiceberg_interop.py read` through the pinned
/// interpreter.
async fn pyiceberg_read(python: &Path, stack: &IcebergRestStack, table: &str) -> serde_json::Value {
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/iceberg-interop/pyiceberg_interop.py");
    let mut child = tokio::process::Command::new(python)
        .arg(&script)
        .arg("read")
        .args(pyiceberg_args(stack, table))
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap_or_else(|error| panic!("spawn {} read: {error}", script.display()));
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let stdout_task = tokio::spawn(async move {
        let mut buffer = Vec::new();
        let _ = stdout.read_to_end(&mut buffer).await;
        buffer
    });
    let stderr_task = tokio::spawn(async move {
        let mut buffer = Vec::new();
        let _ = stderr.read_to_end(&mut buffer).await;
        buffer
    });
    let status = match tokio::time::timeout(PYICEBERG_TIMEOUT, child.wait()).await {
        Ok(status) => status.expect("wait for the PyIceberg child"),
        Err(_) => {
            let _ = child.start_kill();
            let _ = child.wait().await;
            let stderr = stderr_task.await.expect("stderr reader");
            panic!(
                "PyIceberg read did not finish within {}s (child killed); stderr:\n{}",
                PYICEBERG_TIMEOUT.as_secs(),
                String::from_utf8_lossy(&stderr)
            );
        }
    };
    let stdout = stdout_task.await.expect("stdout reader");
    let stderr = stderr_task.await.expect("stderr reader");
    assert!(
        status.success(),
        "PyIceberg read failed with {status}\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&stdout),
        String::from_utf8_lossy(&stderr),
    );
    serde_json::from_slice(&stdout).unwrap_or_else(|error| {
        panic!(
            "PyIceberg read did not print JSON: {error}\nstdout:\n{}",
            String::from_utf8_lossy(&stdout)
        )
    })
}

/// A raw REST catalog handle and a writer sink over it, so the prototype row
/// delta can commit through the same catalog PyIceberg reads. The production sink
/// exposes only its read-only catalog facade.
async fn rest_warehouse(stack: &IcebergRestStack) -> Result<(Arc<dyn Catalog>, Arc<IcebergSink>)> {
    let catalog: Arc<dyn Catalog> = Arc::new(
        RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }))
            .load("flaredb", stack.catalog_props())
            .await
            .context("connect the REST catalog")?,
    );
    let sink = Arc::new(IcebergSink::with_catalog(Arc::clone(&catalog), "interop"));
    Ok((catalog, sink))
}

#[derive(Debug, Deserialize)]
struct PyIcebergRead {
    rows: Vec<Vec<String>>,
}

/// The same two-production-seal scenario as the local prototype, read by
/// PyIceberg through the REST catalog. This is the interop contract FLA-253's
/// ignored `upsert_table_pyiceberg_sees_only_the_latest_version_per_key` asserts;
/// here the deletes are authored by the prototype row delta so the reader sees
/// how the production delete commit must behave.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "FLA-254 spike: needs Docker (REST+MinIO) and the pinned PyIceberg venv"]
async fn pyiceberg_sees_only_latest_after_position_deletes() -> Result<()> {
    let python = require_pyiceberg();
    let stack = require_stack("fla254-pydel").await;
    let tmp = TempDir::new().context("temp dir")?;
    let data_dir = tmp.path().join("data");
    let (raw_catalog, sink) = rest_warehouse(&stack).await?;
    let catalog = std::sync::RwLock::new(OlapCatalog::new(&data_dir));
    sink.create_table(
        &catalog,
        TABLE,
        &schema(),
        TableSettings {
            upsert: Some(upsert()),
            ..TableSettings::default()
        },
    )
    .await
    .context("create upsert table")?;

    let segment_one = seal_with(
        &sink,
        SealSpec::new(
            &data_dir,
            TABLE,
            schema(),
            vec![batch(&[(1, "a1"), (2, "a2"), (3, "a3")])],
            0,
            10,
        ),
    )
    .await;
    let _segment_two = seal_with(
        &sink,
        SealSpec::new(
            &data_dir,
            TABLE,
            schema(),
            vec![batch(&[(2, "b2"), (3, "b3"), (4, "a4")])],
            0,
            20,
        ),
    )
    .await;
    let captured = sink
        .capture_committed_snapshot(TABLE)
        .await
        .context("capture both segments")?
        .context("committed table")?;
    let rebuilt = captured
        .rebuild_upsert(&["id".to_owned()])
        .await
        .context("rebuild upsert validity")?;
    let validity: HashMap<String, RoaringBitmap> = rebuilt.validity.into_iter().collect();
    let replaced = replaced_positions(&segment_one, &validity)?;
    println!(
        "PyIceberg scenario segment one {}: replaced positions {:?}",
        segment_one.id, replaced
    );

    let ident = TableIdent::new(NamespaceIdent::new("interop".to_owned()), TABLE.to_owned());
    let table = raw_catalog
        .load_table(&ident)
        .await
        .context("load the REST table")?;
    let delete_file = write_position_delete_file(
        &table,
        &replaced
            .iter()
            .map(|pos| (segment_one.parquet_location.clone(), i64::from(*pos)))
            .collect::<Vec<_>>(),
    )
    .await?;
    println!(
        "PyIceberg scenario position delete file: path={} rows={} bytes={}",
        delete_file.file_path(),
        delete_file.record_count(),
        delete_file.file_size_in_bytes()
    );
    commit_row_delta(raw_catalog.as_ref(), &table, Vec::new(), vec![delete_file]).await?;

    let read: PyIcebergRead =
        serde_json::from_value(pyiceberg_read(&python, &stack, &format!("interop.{TABLE}")).await)
            .context("PyIceberg read JSON shape")?;
    println!("PyIceberg rows after position deletes: {:?}", read.rows);
    assert_eq!(
        read.rows,
        vec![
            vec!["int:1".to_owned(), "string:a1".to_owned()],
            vec!["int:2".to_owned(), "string:b2".to_owned()],
            vec!["int:3".to_owned(), "string:b3".to_owned()],
            vec!["int:4".to_owned(), "string:a4".to_owned()],
        ],
        "PyIceberg must see only the latest version per key"
    );
    Ok(())
}
