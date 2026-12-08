// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Container-free **Phase 2b** proof: iceberg-rust's reader applies deletes, so a
//! star-tree built over a merge-on-read snapshot never aggregates a deleted row.
//!
//! ## Why this test exists (and what it covers vs the others)
//!
//! Phase 2b builds a star-tree over a foreign Iceberg snapshot by reading
//! POST-DELETE rows from [`iceberg::scan::TableScan::to_arrow`] (the engine
//! behind `read_postdelete_batches`). The load-bearing assumption is that the
//! reader actually removes deleted rows — if it did not, the index would carry a
//! deleted row and return a silently-wrong aggregate. The three layers of
//! coverage:
//!   - `classify_delete` unit tests (`src/iceberg_startree/build.rs`) — the
//!     fail-closed gate that refuses delete kinds the reader does NOT apply.
//!   - the append-only container e2e (`iceberg_startree_e2e.rs`) — the full
//!     ATTACH → DDL → build → SEAM 1 → SEAM 2 → serve query path.
//!   - **this test** — the MoR-specific link: the reader applies the deletes and
//!     a star-tree built from the post-delete rows answers the post-delete
//!     aggregate.
//!
//! It is **container-free**: it authors a data Parquet file and an equality-delete
//! Parquet file via iceberg-rust's writers to a local-filesystem `FileIO`, then
//! drives the reader directly (the writers exist at the pinned rev even though a
//! delete cannot be *committed* to a snapshot — see the Phase 2b design §7-A), so
//! it runs in the normal `cargo test` suite with no podman/MinIO.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::Schema as ArrowSchema;
use futures::TryStreamExt as _;
use iceberg::Runtime;
use iceberg::arrow::{ArrowReaderBuilder, arrow_schema_to_schema};
use iceberg::io::FileIO;
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile, FileScanTaskStream};
use iceberg::spec::DataFile;
use iceberg::spec::{
    DataContentType, DataFileFormat, NestedField, PrimitiveType, Schema as IcebergSchema, Type,
};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::base_writer::equality_delete_writer::{
    EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use parquet::file::properties::WriterProperties;

use rust_olap::iceberg_startree::segment::IcebergStarTreeSegment;
use rust_olap::index_catalog::SnapshotId;
use rust_olap::segment_query::{AggFunction, AggregateExpr, AggregationRequest, Segment};
use rust_olap::star_tree::builder::StarTreeBuilder;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

/// `(country, device, duration_ms)` rows. The `JP` row is the one the equality
/// delete removes, so its `60` must NOT appear in any post-delete aggregate.
fn data_rows() -> (Vec<&'static str>, Vec<&'static str>, Vec<i64>) {
    (
        vec!["US", "US", "DE", "US", "DE", "JP"],
        vec!["ios", "web", "ios", "ios", "web", "ios"],
        vec![10, 20, 30, 40, 50, 60],
    )
}

/// The iceberg (and matching arrow) schema for the events rows.
fn schemas() -> (Arc<IcebergSchema>, Arc<ArrowSchema>) {
    let iceberg = Arc::new(
        IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "country", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "device", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(3, "duration_ms", Type::Primitive(PrimitiveType::Long))
                    .into(),
            ])
            .build()
            .expect("iceberg schema"),
    );
    let arrow = Arc::new(ArrowSchema::try_from(iceberg.as_ref()).expect("arrow schema"));
    (iceberg, arrow)
}

/// Author the data Parquet file via iceberg-rust's `DataFileWriter` (stamps the
/// field-id metadata the reader needs to bind the delete predicate).
async fn write_data_file(
    file_io: &FileIO,
    dir: &str,
    schema: &Arc<IcebergSchema>,
    arrow_schema: &Arc<ArrowSchema>,
) -> DataFile {
    write_data_file_with_options(
        file_io,
        dir,
        schema,
        arrow_schema,
        WriterProperties::builder().build(),
    )
    .await
}

async fn write_data_file_with_options(
    file_io: &FileIO,
    dir: &str,
    schema: &Arc<IcebergSchema>,
    arrow_schema: &Arc<ArrowSchema>,
    options: WriterProperties,
) -> DataFile {
    let location = DefaultLocationGenerator::with_data_location(dir.to_owned());
    let names = DefaultFileNameGenerator::new("data".to_owned(), None, DataFileFormat::Parquet);
    let parquet = ParquetWriterBuilder::new(options, schema.clone());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet,
        file_io.clone(),
        location,
        names,
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .expect("build data writer");

    let (countries, devices, durations) = data_rows();
    let batch = RecordBatch::try_new(
        arrow_schema.clone(),
        vec![
            Arc::new(StringArray::from(countries)) as ArrayRef,
            Arc::new(StringArray::from(devices)) as ArrayRef,
            Arc::new(Int64Array::from(durations)) as ArrayRef,
        ],
    )
    .expect("data batch");
    writer.write(batch).await.expect("write data");
    writer
        .close()
        .await
        .expect("close data writer")
        .into_iter()
        .next()
        .expect("one data file")
}

/// Author an equality-delete Parquet file keyed on `country`, deleting `JP`.
async fn write_equality_delete(
    file_io: &FileIO,
    dir: &str,
    schema: &Arc<IcebergSchema>,
    arrow_schema: &Arc<ArrowSchema>,
) -> DataFile {
    // Equality delete on field id 1 (`country`).
    let config = EqualityDeleteWriterConfig::new(vec![1], schema.clone()).expect("eq config");
    let location = DefaultLocationGenerator::with_data_location(dir.to_owned());
    let names = DefaultFileNameGenerator::new("eqdelete".to_owned(), None, DataFileFormat::Parquet);
    // The delete writer projects the input batch down to the equality columns, so
    // the parquet schema is the projected (country-only) schema.
    let delete_schema =
        arrow_schema_to_schema(config.projected_arrow_schema_ref()).expect("delete schema");
    let parquet =
        ParquetWriterBuilder::new(WriterProperties::builder().build(), Arc::new(delete_schema));
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet,
        file_io.clone(),
        location,
        names,
    );
    let mut writer = EqualityDeleteFileWriterBuilder::new(rolling, config)
        .build(None)
        .await
        .expect("build eq-delete writer");

    // Feed a full-schema row identifying the rows to delete (country == "JP");
    // the writer projects to the equality column.
    let batch = RecordBatch::try_new(
        arrow_schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["JP"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["ios"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![60])) as ArrayRef,
        ],
    )
    .expect("delete batch");
    writer.write(batch).await.expect("write delete");
    writer
        .close()
        .await
        .expect("close delete writer")
        .into_iter()
        .next()
        .expect("one delete file")
}

/// `SUM(duration_ms)` grouped by `country` over the reader's output batches.
fn country_sums(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    use std::collections::HashMap;
    let mut by: HashMap<String, i64> = HashMap::new();
    for b in batches {
        let countries = b
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country Utf8");
        let durations = b
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("duration Int64");
        for i in 0..b.num_rows() {
            *by.entry(countries.value(i).to_owned()).or_default() += durations.value(i);
        }
    }
    let mut v: Vec<(String, i64)> = by.into_iter().collect();
    v.sort();
    v
}

fn star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "duration_ms".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    }
}

fn sum_by_country_request() -> AggregationRequest {
    AggregationRequest {
        group_by: vec!["country".to_owned()],
        aggregates: vec![AggregateExpr {
            column: "duration_ms".to_owned(),
            function: AggFunction::Sum,
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
        in_predicates: vec![],
    }
}

/// The reader must drop the equality-deleted (`JP`) rows, and a star-tree built
/// from those post-delete rows must answer the post-delete aggregate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn star_tree_over_post_delete_rows_excludes_deleted() {
    let tmp = tempfile::tempdir().expect("tmp");
    let dir = tmp.path().to_str().expect("utf8 path").to_owned();
    let file_io = FileIO::new_with_fs();
    let (schema, arrow_schema) = schemas();

    // Author the data + equality-delete files on local disk.
    let data_file = write_data_file(&file_io, &dir, &schema, &arrow_schema).await;
    let delete_file = write_equality_delete(&file_io, &dir, &schema, &arrow_schema).await;
    assert_eq!(
        delete_file.content_type(),
        DataContentType::EqualityDeletes,
        "fixture must produce an equality-delete file"
    );

    // Hand-build the scan task referencing the data file + its delete, exactly as
    // the scan planner would feed `to_arrow()`.
    let eq_delete = FileScanTaskDeleteFile::builder()
        .with_file_path(delete_file.file_path().to_owned())
        .with_file_size_in_bytes(delete_file.file_size_in_bytes())
        .with_file_type(delete_file.content_type())
        .with_file_format(delete_file.file_format())
        .with_partition_spec_id(0)
        .with_equality_ids(delete_file.equality_ids())
        .build();
    let task = FileScanTask::builder()
        .with_file_size_in_bytes(data_file.file_size_in_bytes())
        .with_start(0)
        .with_length(data_file.file_size_in_bytes())
        .with_data_file_path(data_file.file_path().to_owned())
        .with_data_file_format(DataFileFormat::Parquet)
        .with_schema(schema.clone())
        .with_project_field_ids(vec![1, 2, 3])
        .with_deletes(vec![eq_delete])
        .with_case_sensitive(false)
        .build()
        .expect("valid equality-delete file scan task");

    // Drive the reader — the same engine `TableScan::to_arrow()` uses.
    let reader = ArrowReaderBuilder::new(file_io, Runtime::current()).build();
    let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
    let batches: Vec<RecordBatch> = reader
        .read(tasks)
        .expect("reader")
        .stream()
        .try_collect()
        .await
        .expect("collect post-delete batches");

    // ── Reader proof: the deleted JP row is gone; sums are post-delete. ──
    let sums = country_sums(&batches);
    assert_eq!(
        sums,
        vec![("DE".to_owned(), 80), ("US".to_owned(), 70)],
        "reader must drop the equality-deleted JP row (post-delete: DE=80, US=70)"
    );
    assert!(
        !sums.iter().any(|(c, _)| c == "JP"),
        "the deleted country must be absent from the reader output"
    );

    // ── Feature proof: a star-tree built from the post-delete rows serves the
    //    post-delete aggregate (the path Phase 2b's build feeds). ──
    let index = Arc::new(StarTreeBuilder::build(&batches, &star_tree_config()).expect("build"));
    let segment = IcebergStarTreeSegment::new(
        Arc::from("lake.bench.events"),
        SnapshotId(1),
        index,
        star_tree_config(),
    );
    assert!(segment.can_use_index(&sum_by_country_request()));
    let answer = segment
        .query(&sum_by_country_request())
        .expect("star-tree query");

    let countries = answer
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("country group key");
    let star_sums = answer
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int64 sum");
    let mut got: Vec<(String, i64)> = (0..answer.num_rows())
        .map(|i| (countries.value(i).to_owned(), star_sums.value(i)))
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![("DE".to_owned(), 80), ("US".to_owned(), 70)],
        "the star-tree built from post-delete rows must exclude the deleted JP row"
    );
}

/// Position delete removes the first US row; equality delete removes JP.
fn write_position_delete(dir: &str, data_file: &DataFile) -> DataFile {
    use datafusion::arrow::datatypes::{DataType, Field};
    use iceberg::spec::{DataFileBuilder, Struct};
    use parquet::arrow::ArrowWriter;
    use std::collections::HashMap;

    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("file_path", DataType::Utf8, false).with_metadata(HashMap::from([(
            "PARQUET:field_id".to_owned(),
            "2147483546".to_owned(),
        )])),
        Field::new("pos", DataType::Int64, false).with_metadata(HashMap::from([(
            "PARQUET:field_id".to_owned(),
            "2147483545".to_owned(),
        )])),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![data_file.file_path()])),
            Arc::new(Int64Array::from(vec![0])),
        ],
    )
    .expect("position delete batch");
    let path = format!("{dir}/position-delete.parquet");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).expect("file"), schema, None)
            .expect("position writer");
    writer.write(&batch).expect("write position");
    writer.close().expect("close position");
    DataFileBuilder::default()
        .partition_spec_id(0)
        .content(DataContentType::PositionDeletes)
        .file_path(path.clone())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(std::fs::metadata(path).expect("size").len())
        .record_count(1)
        .partition(Struct::empty())
        .build()
        .expect("position file")
}

async fn write_snapshot_manifest_list(
    dir: &str,
    file_io: &FileIO,
    schema: &Arc<IcebergSchema>,
    partition_spec: &iceberg::spec::PartitionSpec,
    data: DataFile,
    deletes: Vec<DataFile>,
) -> String {
    use iceberg::spec::{ManifestListWriter, ManifestWriterBuilder};

    let mut manifests = Vec::new();
    for (name, files) in [("data", vec![data]), ("deletes", deletes)] {
        if files.is_empty() {
            continue;
        }
        let builder = ManifestWriterBuilder::new(
            file_io
                .new_output(format!("{dir}/{name}.avro"))
                .expect("manifest output"),
            Some(1),
            Arc::clone(schema),
            partition_spec.clone(),
        );
        let mut writer = if name == "data" {
            builder.build_v2_data()
        } else {
            builder.build_v2_deletes()
        };
        for file in files {
            writer
                .add_existing_file(
                    file,
                    1,
                    i64::from(name != "data"),
                    Some(i64::from(name != "data")),
                )
                .expect("manifest entry");
        }
        manifests.push(writer.write_manifest_file().await.expect("write manifest"));
    }
    let list_path = format!("{dir}/manifest-list.avro");
    let output = file_io
        .new_output(&list_path)
        .expect("manifest list output")
        .writer()
        .await
        .expect("manifest list writer");
    let mut list = ManifestListWriter::v2(output, 1, None, 1);
    list.add_manifests(manifests.into_iter())
        .expect("list entries");
    list.close().await.expect("close list");
    list_path
}

/// Author real manifests because the pinned Iceberg transaction API cannot
/// commit delete files. The provider still exercises `TableScan` planning itself.
async fn snapshot_with_deletes(dir: &str, include_deletes: bool) -> iceberg::table::Table {
    use iceberg::io::{FileIOBuilder, LocalFsStorageFactory};
    use iceberg::memory::MEMORY_CATALOG_WAREHOUSE;

    // Match the catalog's storage properties for stable authority reconstruction.
    let file_io = FileIOBuilder::new(Arc::new(LocalFsStorageFactory))
        .with_prop(MEMORY_CATALOG_WAREHOUSE, dir)
        .build();
    snapshot_with_file_io(dir, include_deletes, file_io).await
}

async fn snapshot_with_file_io(
    dir: &str,
    include_deletes: bool,
    file_io: FileIO,
) -> iceberg::table::Table {
    snapshot_with_grouped_file_io(dir, include_deletes, file_io, false).await
}

async fn snapshot_with_grouped_file_io(
    dir: &str,
    include_deletes: bool,
    file_io: FileIO,
    grouped: bool,
) -> iceberg::table::Table {
    use iceberg::spec::{
        FormatVersion, MAIN_BRANCH, Operation, Snapshot, SortOrder, Summary, TableMetadataBuilder,
        UnboundPartitionSpec,
    };
    use std::collections::HashMap;

    let (schema, arrow_schema) = schemas();
    let data = if grouped {
        write_data_file_with_options(
            &file_io,
            dir,
            &schema,
            &arrow_schema,
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(2))
                .build(),
        )
        .await
    } else {
        write_data_file(&file_io, dir, &schema, &arrow_schema).await
    };
    let delete_files = if include_deletes {
        vec![
            write_equality_delete(&file_io, dir, &schema, &arrow_schema).await,
            write_position_delete(dir, &data),
        ]
    } else {
        Vec::new()
    };
    let metadata = TableMetadataBuilder::new(
        schema.as_ref().clone(),
        UnboundPartitionSpec::builder().build(),
        SortOrder::unsorted_order(),
        dir.to_owned(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .expect("metadata")
    .build()
    .expect("metadata build")
    .metadata;
    let list_path = write_snapshot_manifest_list(
        dir,
        &file_io,
        &schema,
        metadata.default_partition_spec(),
        data,
        delete_files,
    )
    .await;
    let snapshot = Snapshot::builder()
        .with_snapshot_id(1)
        .with_sequence_number(1)
        .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
        .with_schema_id(0)
        .with_manifest_list(list_path)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build();
    let metadata = TableMetadataBuilder::new_from_metadata(metadata, None)
        .set_branch_snapshot(snapshot, MAIN_BRANCH)
        .expect("snapshot")
        .build()
        .expect("snapshot metadata")
        .metadata;
    iceberg::table::Table::builder()
        .runtime(iceberg::Runtime::try_current().expect("runtime"))
        .file_io(file_io)
        .metadata(metadata)
        .identifier(iceberg::TableIdent::new(
            iceberg::NamespaceIdent::new("bench".to_owned()),
            "events".to_owned(),
        ))
        .build()
        .expect("table")
}

#[tokio::test]
async fn sparse_upsert_visibility_combines_with_both_delete_kinds_before_row_group_pruning() {
    use datafusion::prelude::{SessionConfig, SessionContext};
    use iceberg::io::{FileIOBuilder, LocalFsStorageFactory};
    use iceberg::memory::MEMORY_CATALOG_WAREHOUSE;
    use std::collections::HashMap;
    let directory = tempfile::tempdir().unwrap();
    let dir = directory.path().to_str().unwrap();
    let file_io = FileIOBuilder::new(Arc::new(LocalFsStorageFactory))
        .with_prop(MEMORY_CATALOG_WAREHOUSE, dir)
        .build();
    let table = snapshot_with_grouped_file_io(dir, true, file_io, true).await;
    let tasks = table
        .scan()
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        tasks[0].deletes().len(),
        2,
        "both physical position and equality deletes required"
    );
    let file = tasks[0].data_file_path().to_owned();
    let bytes = std::fs::read(&file).unwrap();
    let parquet = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::from(bytes),
    )
    .unwrap();
    assert_eq!(parquet.metadata().num_row_groups(), 3);
    // Original positions: 0 US10 is position-deleted,5 JP60 equality-deleted;
    // sparse upsert validity preserves2 DE30 and4 DE50, excludes1 US20/3 US40.
    let mut frozen = roaring::RoaringBitmap::from_iter([0, 2, 4, 5]);
    let provider = Arc::new(
        rust_olap::iceberg_startree::scan_segment::IcebergScanProvider::new(
            table.clone(),
            SnapshotId(1),
        )
        .unwrap()
        .with_validity(HashMap::from([(file.clone(), frozen.clone())])),
    );
    frozen.clear();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(1));
    ctx.register_table("events", provider).unwrap();
    let rows = ctx
        .sql("SELECT country, device, duration_ms FROM events ORDER BY duration_ms")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(country_sums(&rows), vec![("DE".into(), 80)]);
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let projected = ctx
        .sql("SELECT duration_ms FROM events ORDER BY duration_ms")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(duration_values(&projected, 0), vec![30, 50]);
    let pruned = ctx
        .sql("SELECT duration_ms FROM events WHERE duration_ms > 40")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        duration_values(&pruned, 0),
        vec![50],
        "pruned row groups must retain absolute original positions"
    );
    let sum = ctx
        .sql("SELECT SUM(duration_ms) FROM events WHERE duration_ms > 40")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        sum[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        50
    );
    let empty = Arc::new(
        rust_olap::iceberg_startree::scan_segment::IcebergScanProvider::new(
            table.clone(),
            SnapshotId(1),
        )
        .unwrap()
        .with_validity(HashMap::from([(file, roaring::RoaringBitmap::new())])),
    );
    ctx.register_table("empty_visibility", empty).unwrap();
    let no_rows = ctx
        .sql("SELECT duration_ms FROM empty_visibility")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(no_rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    let unknown = Arc::new(
        rust_olap::iceberg_startree::scan_segment::IcebergScanProvider::new(table, SnapshotId(1))
            .unwrap()
            .with_validity(HashMap::new()),
    );
    ctx.register_table("unknown_visibility", unknown).unwrap();
    let error = ctx
        .sql("SELECT duration_ms FROM unknown_visibility")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("frozen upsert visibility missing immutable file"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streaming_storage_adapter_applies_position_and_equality_deletes_before_projection() {
    use datafusion::catalog::TableProvider;
    use datafusion::prelude::SessionContext;
    use rust_olap::iceberg_startree::scan_segment::{IcebergScanExec, IcebergScanProvider};

    let tmp = tempfile::tempdir().expect("tmp");
    let table = snapshot_with_deletes(tmp.path().to_str().expect("path"), true).await;
    let provider = IcebergScanProvider::new(table, SnapshotId(1)).expect("provider");
    let ctx = SessionContext::new();
    let plan = provider
        .scan(&ctx.state(), Some(&vec![2]), &[], None)
        .await
        .expect("plan");
    assert!(
        plan.downcast_ref::<IcebergScanExec>().is_some(),
        "actual typed streaming storage adapter"
    );
    let batches: Vec<RecordBatch> = plan
        .execute(0, ctx.task_ctx())
        .expect("stream")
        .try_collect()
        .await
        .expect("post-delete stream");
    let mut values: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("duration")
                .values()
                .iter()
                .copied()
        })
        .collect();
    values.sort_unstable();
    assert_eq!(
        values,
        vec![20, 30, 40, 50],
        "both deletes apply even when delete key is not projected"
    );
}

fn worker_cache_context(
    metadata: &Arc<rust_olap::parquet_metadata_cache::ParquetMetadataCache>,
    decoded: &Arc<rust_olap::column_cache::DecodedColumnCache>,
) -> (
    datafusion::prelude::SessionContext,
    Arc<rust_olap::iceberg_startree::cache_hooks::WorkerIcebergReadHooks>,
) {
    use datafusion::prelude::SessionContext;
    use rust_olap::iceberg_startree::cache_hooks::WorkerIcebergReadHooks;
    use rust_olap::query_exec::ScanExecutionContext;

    let config = rust_olap::default_session_config().with_batch_size(2);
    let base = SessionContext::new_with_config(config.clone());
    let execution = ScanExecutionContext {
        config: config.clone(),
        runtime: base.runtime_env(),
    };
    let hooks = Arc::new(WorkerIcebergReadHooks::new(
        execution,
        Arc::clone(metadata),
        Arc::clone(decoded),
    ));
    let config = config.with_extension(WorkerIcebergReadHooks::extension(
        Arc::clone(metadata),
        Arc::clone(decoded),
    ));
    (
        SessionContext::new_with_config_rt(config, base.runtime_env()),
        hooks,
    )
}

async fn catalog_backed_foreign_provider(
    table: &iceberg::table::Table,
    directory: &std::path::Path,
) -> Arc<dyn datafusion::catalog::TableProvider> {
    use datafusion::catalog::CatalogProvider;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::{Catalog, CatalogBuilder};
    use std::collections::HashMap;

    let metadata_path = directory.join("foreign-metadata.json");
    std::fs::write(
        &metadata_path,
        serde_json::to_vec(table.metadata()).expect("serialize fixture metadata"),
    )
    .expect("write fixture metadata");
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "fixture",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                directory.to_string_lossy().into_owned(),
            )]),
        )
        .await
        .expect("filesystem-backed memory catalog");
    catalog
        .create_namespace(table.identifier().namespace(), HashMap::new())
        .await
        .expect("namespace");
    catalog
        .register_table(
            table.identifier(),
            metadata_path.to_string_lossy().into_owned(),
        )
        .await
        .expect("register actual fixture snapshot");
    let catalog = iceberg_datafusion::IcebergCatalogProvider::try_new(Arc::new(catalog))
        .await
        .expect("foreign catalog provider");
    let provider = catalog
        .schema("bench")
        .expect("foreign namespace")
        .table("events")
        .await
        .expect("foreign provider")
        .expect("registered events table");
    assert!(
        provider
            .downcast_ref::<iceberg_datafusion::IcebergTableProvider>()
            .is_some(),
        "exercise production catalog-backed foreign provider"
    );
    provider
}

fn duration_values(batches: &[RecordBatch], column: usize) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("duration Int64")
                .values()
                .iter()
                .copied()
        })
        .collect()
}

async fn verify_foreign_cache_reuse(
    ctx: &datafusion::prelude::SessionContext,
    table: &iceberg::table::Table,
    directory: &std::path::Path,
    baseline: &[RecordBatch],
    metadata: &rust_olap::parquet_metadata_cache::ParquetMetadataCache,
    decoded: &rust_olap::column_cache::DecodedColumnCache,
) {
    let before = decoded.stats();
    let foreign = catalog_backed_foreign_provider(table, directory).await;
    ctx.register_table("foreign_events", foreign)
        .expect("register foreign SQL provider");
    for _ in 0..2 {
        let batches = ctx
            .sql("SELECT country, device, duration_ms FROM foreign_events")
            .await
            .expect("foreign SQL")
            .collect()
            .await
            .expect("foreign SQL rows");
        assert_eq!(duration_values(&batches, 2), duration_values(baseline, 2));
        assert_eq!(
            batches[0].schema(),
            baseline[0].schema(),
            "foreign schema equals owned schema"
        );
        assert!(
            decoded.stats().hits > before.hits,
            "foreign SQL reaches the same decoded entries"
        );
        assert_eq!(decoded.stats().decoded_rows, before.decoded_rows);
        assert_eq!(
            metadata.miss_count(),
            1,
            "catalog reload retains footer authority identity"
        );
        assert_eq!(decoded.stats().entries, 3);
    }
    let before_filtered = decoded.stats();
    let filtered = ctx
        .sql("SELECT duration_ms FROM foreign_events WHERE country = 'DE'")
        .await
        .expect("selective foreign SQL")
        .collect()
        .await
        .expect("filtered foreign rows");
    assert_eq!(duration_values(&filtered, 0), vec![30, 50]);
    assert_eq!(
        decoded.stats().hits,
        before_filtered.hits,
        "Iceberg predicate uses configured reader rather than an unfiltered decoded stream"
    );
    assert_eq!(decoded.stats().decoded_rows, before_filtered.decoded_rows);
    assert_eq!(
        metadata.miss_count(),
        1,
        "filtered read still reaches shared footer cache"
    );
    let ordered = ctx
        .sql("SELECT duration_ms FROM foreign_events ORDER BY duration_ms DESC LIMIT 2")
        .await
        .expect("ordered limited foreign SQL")
        .collect()
        .await
        .expect("ordered limited rows");
    assert_eq!(duration_values(&ordered, 0), vec![60, 50]);
    assert!(
        decoded.stats().hits > before_filtered.hits,
        "ORDER/LIMIT above eligible raw scan keeps decoded reuse"
    );
    assert_eq!(metadata.miss_count(), 1);
}

async fn verify_cached_projection(
    provider: &rust_olap::iceberg_startree::scan_segment::IcebergScanProvider,
    ctx: &datafusion::prelude::SessionContext,
    decoded: &rust_olap::column_cache::DecodedColumnCache,
) {
    use datafusion::catalog::TableProvider;

    let before_projection = decoded.stats();
    let projection = vec![2];
    let plan = provider
        .scan(&ctx.state(), Some(&projection), &[], None)
        .await
        .expect("narrow owned scan");
    let projected: Vec<RecordBatch> = plan
        .execute(0, ctx.task_ctx())
        .expect("narrow stream")
        .try_collect()
        .await
        .expect("narrow rows");
    assert_eq!(duration_values(&projected, 0), vec![10, 20, 30, 40, 50, 60]);
    assert!(decoded.stats().hits > before_projection.hits);
    assert_eq!(decoded.stats().decoded_rows, before_projection.decoded_rows);
    assert_eq!(
        decoded.stats().entries,
        3,
        "projection reuses physical columns rather than a second result cache"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_foreign_and_direct_iceberg_scans_share_actual_worker_decoded_and_footer_caches() {
    use datafusion::catalog::TableProvider;
    use rust_olap::column_cache::DecodedColumnCache;
    use rust_olap::iceberg_startree::scan_segment::{IcebergScanExec, IcebergScanProvider};
    use rust_olap::parquet_metadata_cache::ParquetMetadataCache;

    let tmp = tempfile::tempdir().expect("fixture");
    let table = snapshot_with_deletes(tmp.path().to_str().expect("path"), false).await;
    let metadata = Arc::new(ParquetMetadataCache::new(64));
    let decoded = Arc::new(DecodedColumnCache::new(4 * 1024 * 1024));
    let (ctx, hooks) = worker_cache_context(&metadata, &decoded);
    let provider = IcebergScanProvider::new(table.clone(), SnapshotId(1)).expect("owned provider");
    let mut baseline = Vec::new();
    for pass in 0..2 {
        let plan = provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("owned scan");
        assert!(
            plan.downcast_ref::<IcebergScanExec>().is_some(),
            "actual owned storage scan"
        );
        let batches: Vec<RecordBatch> = plan
            .execute(0, ctx.task_ctx())
            .expect("owned stream")
            .try_collect()
            .await
            .expect("owned batches");
        assert_eq!(duration_values(&batches, 2), vec![10, 20, 30, 40, 50, 60]);
        assert_eq!(
            decoded.stats().entries,
            3,
            "one cache entry per physical column across three batches"
        );
        assert_eq!(
            metadata.miss_count(),
            1,
            "warm owned scan reuses shared footer"
        );
        if pass == 0 {
            baseline = batches;
        } else {
            assert!(
                decoded.stats().hits > 0,
                "owned warm scan must hit actual decoded cache"
            );
            assert_eq!(
                decoded.stats().decoded_rows,
                6,
                "warm scan does not decode rows again"
            );
        }
    }
    verify_foreign_cache_reuse(&ctx, &table, tmp.path(), &baseline, &metadata, &decoded).await;
    for _ in 0..2 {
        let before_direct = decoded.stats();
        let tasks = table
            .scan()
            .snapshot_id(1)
            .select_all()
            .build()
            .expect("direct snapshot scan")
            .plan_files()
            .await
            .expect("direct planned files");
        let batches: Vec<RecordBatch> =
            ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
                .with_batch_size(2)
                .with_parquet_read_hooks(hooks.clone())
                .build()
                .read(tasks)
                .expect("direct fallback reader")
                .stream()
                .try_collect()
                .await
                .expect("direct rows");
        assert_eq!(duration_values(&batches, 2), duration_values(&baseline, 2));
        assert_eq!(batches[0].schema(), baseline[0].schema());
        assert!(
            decoded.stats().hits > before_direct.hits,
            "direct fallback uses shared decoded entries"
        );
        assert_eq!(decoded.stats().decoded_rows, before_direct.decoded_rows);
        assert_eq!(metadata.miss_count(), 1);
    }
    verify_cached_projection(&provider, &ctx, &decoded).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_footer_cache_preserves_both_delete_kinds_and_decoded_bypass() {
    use datafusion::catalog::TableProvider;
    use rust_olap::column_cache::DecodedColumnCache;
    use rust_olap::iceberg_startree::scan_segment::IcebergScanProvider;
    use rust_olap::parquet_metadata_cache::ParquetMetadataCache;

    let tmp = tempfile::tempdir().expect("fixture");
    let table = snapshot_with_deletes(tmp.path().to_str().expect("path"), true).await;
    let metadata = Arc::new(ParquetMetadataCache::new(64));
    let decoded = Arc::new(DecodedColumnCache::new(4 * 1024 * 1024));
    let (ctx, hooks) = worker_cache_context(&metadata, &decoded);
    let provider = IcebergScanProvider::new(table.clone(), SnapshotId(1)).expect("owned provider");
    let mut cold_misses = 0;
    for pass in 0..2 {
        let plan = provider
            .scan(&ctx.state(), Some(&vec![2]), &[], None)
            .await
            .expect("delete-bound scan");
        let batches: Vec<RecordBatch> = plan
            .execute(0, ctx.task_ctx())
            .expect("stream")
            .try_collect()
            .await
            .expect("post-delete rows");
        assert_eq!(
            duration_values(&batches, 0),
            vec![20, 30, 40, 50],
            "position and equality deletes apply without projected delete keys"
        );
        assert_eq!(
            decoded.stats().entries,
            0,
            "delete-bearing reads bypass raw decoded delegation"
        );
        assert_eq!(decoded.stats().decoded_rows, 0);
        if pass == 0 {
            cold_misses = metadata.miss_count();
            assert_eq!(
                cold_misses, 3,
                "shared metadata cache covers data and both delete Parquet files"
            );
        } else {
            assert_eq!(
                metadata.miss_count(),
                cold_misses,
                "second delete scan reuses all three configured footers"
            );
        }
    }
    for _ in 0..2 {
        let tasks = table
            .scan()
            .snapshot_id(1)
            .select(["duration_ms"])
            .build()
            .expect("direct delete snapshot")
            .plan_files()
            .await
            .expect("direct delete tasks");
        let batches: Vec<RecordBatch> =
            ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
                .with_batch_size(2)
                .with_parquet_read_hooks(hooks.clone())
                .build()
                .read(tasks)
                .expect("direct reader")
                .stream()
                .try_collect()
                .await
                .expect("direct post-delete rows");
        assert_eq!(duration_values(&batches, 0), vec![20, 30, 40, 50]);
        assert_eq!(metadata.miss_count(), cold_misses);
        assert_eq!(decoded.stats().entries, 0);
    }
    let foreign = catalog_backed_foreign_provider(&table, tmp.path()).await;
    ctx.register_table("deleted_events", foreign)
        .expect("foreign delete table");
    for _ in 0..2 {
        let batches = ctx
            .sql("SELECT duration_ms FROM deleted_events")
            .await
            .expect("foreign SQL")
            .collect()
            .await
            .expect("foreign post-delete rows");
        assert_eq!(duration_values(&batches, 0), vec![20, 30, 40, 50]);
        assert_eq!(metadata.miss_count(), cold_misses);
        assert_eq!(decoded.stats().entries, 0);
    }
}

async fn decoded_two_file_budget(
    table: &iceberg::table::Table,
    metadata: &Arc<rust_olap::parquet_metadata_cache::ParquetMetadataCache>,
) -> usize {
    // Measure actual physical-column footprint rather than relying on Arrow
    // buffer capacity constants. Retain at most two files during this test.
    let probe_cache = Arc::new(rust_olap::column_cache::DecodedColumnCache::new(
        4 * 1024 * 1024,
    ));
    let (_, probe_hooks) = worker_cache_context(metadata, &probe_cache);
    let probe_tasks = table
        .scan()
        .snapshot_id(1)
        .select_all()
        .build()
        .expect("probe snapshot")
        .plan_files()
        .await
        .expect("probe tasks");
    let probe_batches: Vec<RecordBatch> =
        ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
            .with_batch_size(2)
            .with_parquet_read_hooks(probe_hooks)
            .build()
            .read(probe_tasks)
            .expect("probe reader")
            .stream()
            .try_collect()
            .await
            .expect("probe physical rows");
    assert_eq!(probe_cache.stats().entries, 3);
    let two_file_budget = probe_cache.stats().bytes * 2;
    assert!(two_file_budget > 0);
    drop(probe_batches);
    drop(probe_cache);
    two_file_budget
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eligible_iceberg_stream_resumes_after_actual_decoded_column_eviction() {
    use datafusion::catalog::TableProvider;
    use futures::StreamExt as _;
    use rust_olap::column_cache::DecodedColumnCache;
    use rust_olap::iceberg_startree::scan_segment::IcebergScanProvider;
    use rust_olap::parquet_metadata_cache::ParquetMetadataCache;

    let tmp = tempfile::tempdir().expect("first fixture");
    let table = snapshot_with_deletes(tmp.path().to_str().expect("path"), false).await;
    let metadata = Arc::new(ParquetMetadataCache::new(64));
    let two_file_budget = decoded_two_file_budget(&table, &metadata).await;
    let decoded = Arc::new(DecodedColumnCache::new(two_file_budget));
    let (ctx, hooks) = worker_cache_context(&metadata, &decoded);
    let scan = table
        .scan()
        .snapshot_id(1)
        .select_all()
        .build()
        .expect("eligible snapshot");
    let tasks = scan.plan_files().await.expect("eligible task stream");
    let result = ArrowReaderBuilder::new(table.file_io().clone(), Runtime::current())
        .with_batch_size(2)
        .with_parquet_read_hooks(hooks)
        .build()
        .read(tasks)
        .expect("eligible physical reader");
    let scan_metrics = result.metrics().clone();
    let mut stream = result.stream();
    drop(scan);
    let first = stream
        .next()
        .await
        .expect("first batch")
        .expect("first rows");
    assert_eq!(first.num_rows(), 2, "stream remains batch bounded");
    assert_eq!(
        decoded.stats().entries,
        3,
        "three physical columns admitted"
    );
    let cold_decoded_rows = decoded.stats().decoded_rows;

    // Fill the very same bounded cache through other real Iceberg scans, rather
    // than injecting cache entries or retaining an entire-file result ourselves.
    let mut roots = Vec::new();
    for _ in 0..8 {
        let root = tempfile::tempdir().expect("competing fixture");
        let competing = snapshot_with_deletes(root.path().to_str().expect("path"), false).await;
        let competing =
            IcebergScanProvider::new(competing, SnapshotId(1)).expect("competing provider");
        let plan = competing
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("competing scan");
        let batches: Vec<RecordBatch> = plan
            .execute(0, ctx.task_ctx())
            .expect("competing stream")
            .try_collect()
            .await
            .expect("competing rows");
        assert_eq!(duration_values(&batches, 2), vec![10, 20, 30, 40, 50, 60]);
        roots.push(root);
    }
    assert!(
        decoded.stats().evictions >= 3,
        "actual bounded column cache evicts all oldest file columns"
    );
    let before_resume = decoded.stats().decoded_rows;
    let before_resume_io = scan_metrics.bytes_read();
    assert!(before_resume > cold_decoded_rows);
    let rest: Vec<RecordBatch> = stream.try_collect().await.expect("resume evicted stream");
    let mut values = duration_values(&[first], 2);
    values.extend(duration_values(&rest, 2));
    assert_eq!(
        values,
        vec![10, 20, 30, 40, 50, 60],
        "eviction and plan drop preserve streaming row positions"
    );
    assert!(
        scan_metrics.bytes_read() > before_resume_io,
        "original stream performs new physical range IO after decoded eviction"
    );
    drop(roots);
}

fn renamed_snapshot(table: &iceberg::table::Table) -> iceberg::table::Table {
    use iceberg::spec::{MAIN_BRANCH, Snapshot, TableMetadataBuilder};

    let schema = IcebergSchema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            NestedField::required(1, "territory", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(2, "device", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(3, "duration_ms", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .expect("renamed schema with unchanged field IDs");
    let previous = table.metadata().snapshot_by_id(1).expect("snapshot 1");
    let snapshot = Snapshot::builder()
        .with_snapshot_id(2)
        .with_parent_snapshot_id(Some(1))
        .with_sequence_number(2)
        .with_timestamp_ms(
            chrono::Utc::now()
                .timestamp_millis()
                .max(previous.timestamp_ms() + 1),
        )
        .with_schema_id(1)
        .with_manifest_list(previous.manifest_list().to_owned())
        .with_summary(previous.summary().clone())
        .build();
    let metadata = TableMetadataBuilder::new_from_metadata(table.metadata().clone(), None)
        .add_current_schema(schema)
        .expect("publish renamed current schema")
        .set_branch_snapshot(snapshot, MAIN_BRANCH)
        .expect("publish snapshot 2")
        .build()
        .expect("evolved metadata")
        .metadata;
    assert_eq!(metadata.current_schema().schema_id(), 1);
    iceberg::table::Table::builder()
        .runtime(Runtime::current())
        .file_io(table.file_io().clone())
        .metadata(metadata)
        .identifier(table.identifier().clone())
        .build()
        .expect("immutable evolved table metadata")
}

async fn collect_owned_snapshot(
    provider: &rust_olap::iceberg_startree::scan_segment::IcebergScanProvider,
    ctx: &datafusion::prelude::SessionContext,
    expected_name: &str,
) -> Vec<RecordBatch> {
    use datafusion::catalog::TableProvider;
    use rust_olap::iceberg_startree::scan_segment::IcebergScanExec;

    let plan = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("snapshot-bound scan");
    assert!(
        plan.downcast_ref::<IcebergScanExec>().is_some(),
        "actual owned Iceberg storage adapter"
    );
    let batches: Vec<RecordBatch> = plan
        .execute(0, ctx.task_ctx())
        .expect("snapshot stream")
        .try_collect()
        .await
        .expect("snapshot rows");
    assert_eq!(batches[0].schema().field(0).name(), expected_name);
    assert_eq!(duration_values(&batches, 2), vec![10, 20, 30, 40, 50, 60]);
    batches
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_physical_columns_preserve_renamed_field_ids_and_old_snapshot_schema() {
    use rust_olap::column_cache::DecodedColumnCache;
    use rust_olap::iceberg_startree::scan_segment::IcebergScanProvider;
    use rust_olap::parquet_metadata_cache::ParquetMetadataCache;

    let tmp = tempfile::tempdir().expect("fixture");
    let original = snapshot_with_deletes(tmp.path().to_str().expect("path"), false).await;
    let metadata = Arc::new(ParquetMetadataCache::new(64));
    let decoded = Arc::new(DecodedColumnCache::new(4 * 1024 * 1024));
    let (ctx, _) = worker_cache_context(&metadata, &decoded);
    let old_provider =
        IcebergScanProvider::new(original.clone(), SnapshotId(1)).expect("old provider");
    let old_rows = collect_owned_snapshot(&old_provider, &ctx, "country").await;
    let cold = decoded.stats();
    assert_eq!(cold.entries, 3);
    assert_eq!(cold.decoded_rows, 6);
    assert_eq!(metadata.miss_count(), 1);

    let evolved = renamed_snapshot(&original);
    assert_eq!(
        original.metadata().current_schema().schema_id(),
        0,
        "old metadata clone stays immutable"
    );
    let new_provider =
        IcebergScanProvider::new(evolved.clone(), SnapshotId(2)).expect("new provider");
    let new_rows = collect_owned_snapshot(&new_provider, &ctx, "territory").await;
    assert_eq!(
        new_rows[0].column(0),
        old_rows[0].column(0),
        "field-ID rename preserves physical country values"
    );
    assert!(
        decoded.stats().hits > cold.hits,
        "new logical snapshot reuses old physical columns"
    );
    assert_eq!(
        decoded.stats().entries,
        3,
        "logical names do not partition physical cache entries"
    );
    assert_eq!(decoded.stats().decoded_rows, cold.decoded_rows);
    assert_eq!(metadata.miss_count(), 1);

    let before_old = decoded.stats();
    let old_again = collect_owned_snapshot(&old_provider, &ctx, "country").await;
    assert_eq!(
        old_again[0].schema(),
        old_rows[0].schema(),
        "old provider remains bound to snapshot 1 schema"
    );
    assert!(decoded.stats().hits > before_old.hits);
    let before_foreign = decoded.stats();
    let foreign = catalog_backed_foreign_provider(&evolved, tmp.path()).await;
    ctx.register_table("renamed_events", foreign)
        .expect("current foreign snapshot");
    let foreign_rows = ctx
        .sql("SELECT territory, device, duration_ms FROM renamed_events")
        .await
        .expect("renamed foreign SQL")
        .collect()
        .await
        .expect("renamed foreign rows");
    assert_eq!(foreign_rows[0].schema(), new_rows[0].schema());
    assert_eq!(
        duration_values(&foreign_rows, 2),
        vec![10, 20, 30, 40, 50, 60]
    );
    assert_eq!(foreign_rows[0].column(0), new_rows[0].column(0));
    assert!(
        decoded.stats().hits > before_foreign.hits,
        "current foreign SQL uses the same physical entries"
    );
    assert_eq!(decoded.stats().entries, 3);
    assert_eq!(decoded.stats().decoded_rows, cold.decoded_rows);
    assert_eq!(metadata.miss_count(), 1);
}

#[cfg(target_os = "linux")]
struct RestoreDirectoryPermissions(Vec<(std::path::PathBuf, std::fs::Permissions)>);

#[cfg(target_os = "linux")]
impl RestoreDirectoryPermissions {
    fn readonly(paths: &[&std::path::Path]) -> Self {
        use std::os::unix::fs::PermissionsExt as _;

        let mut restore = Self(Vec::new());
        for path in paths {
            let permissions = std::fs::metadata(path)
                .expect("directory metadata")
                .permissions();
            restore.0.push((path.to_path_buf(), permissions));
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o555))
                .expect("make fixture readonly");
        }
        restore
    }
}

#[cfg(target_os = "linux")]
impl Drop for RestoreDirectoryPermissions {
    fn drop(&mut self) {
        for (path, permissions) in self.0.drain(..).rev() {
            let _ = std::fs::set_permissions(path, permissions);
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readonly_attached_warehouse_reuses_owned_and_catalog_foreign_decoded_cache() {
    use rust_olap::column_cache::DecodedColumnCache;
    use rust_olap::iceberg_startree::scan_segment::IcebergScanProvider;
    use rust_olap::parquet_metadata_cache::ParquetMetadataCache;

    let status = std::fs::read_to_string("/proc/self/status").expect("running UID");
    let effective_uid = status
        .lines()
        .find(|line| line.starts_with("Uid:"))
        .and_then(|line| line.split_whitespace().nth(2))
        .expect("effective UID");
    if effective_uid == "0" {
        eprintln!("skip chmod permission regression: effective UID 0 bypasses mode permissions");
        return;
    }
    let temporary = tempfile::tempdir().expect("fixture");
    let warehouse = temporary.path().join("warehouse");
    std::fs::create_dir(&warehouse).expect("warehouse");
    let table = snapshot_with_deletes(warehouse.to_str().expect("path"), false).await;
    let foreign = catalog_backed_foreign_provider(&table, &warehouse).await;
    let metadata = Arc::new(ParquetMetadataCache::new(64));
    let decoded = Arc::new(DecodedColumnCache::new(4 * 1024 * 1024));
    let (ctx, _) = worker_cache_context(&metadata, &decoded);
    let owned = IcebergScanProvider::new(table, SnapshotId(1)).expect("owned snapshot");
    ctx.register_table("readonly_events", foreign)
        .expect("foreign table");
    for path in [temporary.path(), warehouse.as_path()] {
        assert!(!path.join(".flaredb-scan-leases").exists());
    }
    let _restore = RestoreDirectoryPermissions::readonly(&[temporary.path(), &warehouse]);
    let denied = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(warehouse.join("permission-probe"))
        .expect_err("fixture must actually reject writes under the running UID");
    assert_eq!(denied.kind(), std::io::ErrorKind::PermissionDenied);

    collect_owned_snapshot(&owned, &ctx, "country").await;
    let warmed = decoded.stats();
    assert_eq!(warmed.entries, 3);
    collect_owned_snapshot(&owned, &ctx, "country").await;
    assert!(decoded.stats().hits > warmed.hits);
    let before_foreign = decoded.stats().hits;
    let rows = ctx
        .sql("SELECT country, device, duration_ms FROM readonly_events")
        .await
        .expect("readonly foreign SQL")
        .collect()
        .await
        .expect("readonly rows");
    assert_eq!(duration_values(&rows, 2), vec![10, 20, 30, 40, 50, 60]);
    assert!(decoded.stats().hits > before_foreign);
    assert_eq!(decoded.stats().entries, 3);
    assert_eq!(metadata.miss_count(), 1);
    for path in [temporary.path(), warehouse.as_path()] {
        assert!(!path.join(".flaredb-scan-leases").exists());
    }
}

async fn assert_remote_retirement(location: &str, expected: bool) {
    let location = location.to_owned();
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            rust_olap::file_lifetime::try_retire_remote(&location).expect("retire"),
            expected
        );
        if expected {
            rust_olap::file_lifetime::finish_remote_retirement(&location)
                .expect("finish retirement");
        }
    })
    .await
    .expect("retirement storage worker");
}

async fn verify_unpolled_remote_plan(
    provider: &dyn datafusion::catalog::TableProvider,
    ctx: &datafusion::prelude::SessionContext,
    location: &str,
    original: &iceberg::table::Table,
    cancel: bool,
) {
    let retirement_key = rust_olap::iceberg_startree::metadata_hooks::file_io_retirement_key(
        original.file_io(),
        location,
    )
    .expect("retirement key");
    let location = retirement_key.as_str();
    let plan = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("admitted plan");
    assert_remote_retirement(location, false).await;
    // Construct the new current snapshot while retaining the prepared old plan.
    let evolved = renamed_snapshot(original);
    assert_eq!(
        evolved
            .metadata()
            .current_schema()
            .field_by_id(1)
            .expect("preserved field ID")
            .name,
        "territory"
    );
    let mut stream = datafusion::physical_plan::execute_stream(Arc::clone(&plan), ctx.task_ctx())
        .expect("create unpolled execution stream");
    drop(plan);
    assert_remote_retirement(location, false).await;
    assert_eq!(stream.schema().field(0).name(), "country");
    if cancel {
        drop(stream);
        assert_remote_retirement(location, true).await;
        return;
    }
    let mut rows = Vec::new();
    while let Some(batch) = stream.try_next().await.expect("old snapshot rows") {
        rows.push(batch);
    }
    assert_eq!(duration_values(&rows, 2), vec![10, 20, 30, 40, 50, 60]);
    assert_eq!(rows[0].schema().field(0).name(), "country");
    // EOF must release admission even while the exhausted stream remains alive.
    assert_remote_retirement(location, true).await;
    assert!(stream.try_next().await.expect("repeat EOF").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_and_foreign_s3_memory_plans_admit_files_before_unpolled_execution() {
    use rust_olap::column_cache::DecodedColumnCache;
    use rust_olap::iceberg_startree::scan_segment::IcebergScanProvider;
    use rust_olap::parquet_metadata_cache::ParquetMetadataCache;

    let metadata = Arc::new(ParquetMetadataCache::new(64));
    let decoded = Arc::new(DecodedColumnCache::new(4 * 1024 * 1024));
    let (ctx, _) = worker_cache_context(&metadata, &decoded);
    for (use_foreign, cancel) in [(false, false), (true, false), (false, true), (true, true)] {
        // Every branch has a new immutable object identity, including cancellation.
        let identity = tempfile::tempdir().expect("unique object identity");
        let root = format!(
            "s3://admission-fixture/{}",
            identity
                .path()
                .file_name()
                .expect("unique name")
                .to_string_lossy()
        );
        let table = snapshot_with_file_io(&root, false, FileIO::new_with_memory()).await;
        let mut tasks = table
            .scan()
            .snapshot_id(1)
            .select_all()
            .build()
            .expect("table scan")
            .plan_files()
            .await
            .expect("real manifest tasks");
        let task = tasks
            .try_next()
            .await
            .expect("task")
            .expect("one physical file");
        let location = task.data_file_path().to_owned();
        assert!(location.starts_with("s3://"));
        assert!(tasks.try_next().await.expect("task stream").is_none());
        drop(tasks);
        let provider: Arc<dyn datafusion::catalog::TableProvider> = if use_foreign {
            Arc::new(
                iceberg_datafusion::IcebergStaticTableProvider::try_new_from_table_snapshot(
                    table.clone(),
                    1,
                )
                .await
                .expect("actual upstream foreign snapshot provider"),
            )
        } else {
            Arc::new(
                IcebergScanProvider::new(table.clone(), SnapshotId(1)).expect("owned snapshot"),
            )
        };
        verify_unpolled_remote_plan(provider.as_ref(), &ctx, &location, &table, cancel).await;
    }
}

#[derive(Debug)]
struct RetireAfterRawEof {
    worker: Arc<rust_olap::iceberg_startree::cache_hooks::WorkerIcebergReadHooks>,
    attempts: Arc<std::sync::atomic::AtomicUsize>,
    started: Arc<std::sync::atomic::AtomicUsize>,
}

impl iceberg::arrow::ParquetReadHooks for RetireAfterRawEof {
    fn admit_tasks<'a>(
        &'a self,
        tasks: &'a [FileScanTask],
        file_io: &'a FileIO,
    ) -> futures::future::BoxFuture<'a, iceberg::Result<Vec<Arc<dyn iceberg::arrow::ScanLease>>>>
    {
        iceberg::arrow::ParquetReadHooks::admit_tasks(self.worker.as_ref(), tasks, file_io)
    }

    fn wrap_reader(
        &self,
        context: iceberg::arrow::ParquetReadContext,
        reader: Box<dyn parquet::arrow::async_reader::AsyncFileReader>,
    ) -> iceberg::Result<Box<dyn parquet::arrow::async_reader::AsyncFileReader>> {
        iceberg::arrow::ParquetReadHooks::wrap_reader(self.worker.as_ref(), context, reader)
    }

    fn read_raw(
        &self,
        scan: iceberg::arrow::RawParquetScan,
    ) -> futures::future::BoxFuture<
        'static,
        iceberg::Result<Option<iceberg::scan::ArrowRecordBatchStream>>,
    > {
        let location = rust_olap::iceberg_startree::metadata_hooks::file_io_retirement_key(
            &scan.file_io,
            scan.task.data_file_path(),
        )
        .expect("retirement key");
        let future = iceberg::arrow::ParquetReadHooks::read_raw(self.worker.as_ref(), scan);
        let attempts = Arc::clone(&self.attempts);
        let started = Arc::clone(&self.started);
        Box::pin(async move {
            let Some(stream) = future.await? else {
                return Ok(None);
            };
            started.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let stream = futures::stream::try_unfold(
                (stream, location, attempts, started),
                |(mut stream, location, attempts, started)| async move {
                    if let Some(batch) = stream.try_next().await? {
                        return Ok(Some((batch, (stream, location, attempts, started))));
                    }
                    // Remove the raw-reader lease before probing the admission guard.
                    drop(stream);
                    tokio::task::spawn_blocking(move || {
                        assert!(
                            !rust_olap::file_lifetime::try_retire_remote(&location)
                                .expect("retirement between aggregate branches"),
                            "the prepared scan must protect the object after raw-reader EOF"
                        );
                        let ordinal = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if ordinal == 0 {
                            assert_eq!(
                                started.load(std::sync::atomic::Ordering::SeqCst),
                                1,
                                "ordinary SUM reaches EOF before the HLL raw reader is polled"
                            );
                        }
                    })
                    .await
                    .expect("retirement worker");
                    Ok(None)
                },
            );
            Ok(Some(
                Box::pin(stream) as iceberg::scan::ArrowRecordBatchStream
            ))
        })
    }
}

fn verify_mixed_hll_result(result: &RecordBatch, request: &AggregationRequest) {
    use datafusion::arrow::array::BinaryArray;

    let mut oracle = rust_olap::hll::HyperLogLog::new(rust_olap::hll::DEFAULT_LOG2M);
    for value in data_rows().1 {
        oracle.insert_value(value);
    }
    let sketches = result
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("HLL sketch");
    assert_eq!(sketches.value(0), oracle.serialize());
    let finalized =
        rust_olap::segment_query::finalize_hll_columns(result, request).expect("finalize sketch");
    assert_eq!(
        duration_values(std::slice::from_ref(&finalized), 0),
        vec![210]
    );
    assert_eq!(
        duration_values(std::slice::from_ref(&finalized), 1),
        vec![2]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_sum_and_hll_keep_remote_admission_between_real_raw_streams() {
    use datafusion::prelude::SessionContext;
    use rust_olap::column_cache::DecodedColumnCache;
    use rust_olap::iceberg_startree::scan_segment::IcebergScanProvider;
    use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let identity = tempfile::tempdir().expect("unique identity");
    let root = format!(
        "s3://mixed-hll-admission/{}",
        identity
            .path()
            .file_name()
            .expect("unique name")
            .to_string_lossy()
    );
    let table = snapshot_with_file_io(&root, false, FileIO::new_with_memory()).await;
    let mut tasks = table
        .scan()
        .snapshot_id(1)
        .select_all()
        .build()
        .expect("scan")
        .plan_files()
        .await
        .expect("manifest planning");
    let location = tasks
        .try_next()
        .await
        .expect("task")
        .expect("data task")
        .data_file_path()
        .to_owned();
    drop(tasks);
    let metadata = Arc::new(ParquetMetadataCache::new(64));
    let decoded = Arc::new(DecodedColumnCache::new(4 * 1024 * 1024));
    let (base, worker) = worker_cache_context(&metadata, &decoded);
    let attempts = Arc::new(AtomicUsize::new(0));
    let hooks = Arc::new(RetireAfterRawEof {
        worker,
        attempts: Arc::clone(&attempts),
        started: Arc::new(AtomicUsize::new(0)),
    });
    // Use the concrete extension so both branches invoke the observing worker hook.
    let config = rust_olap::default_session_config()
        .with_batch_size(2)
        .with_extension(Arc::new(iceberg_datafusion::IcebergParquetReadHooks(hooks)));
    let ctx = SessionContext::new_with_config_rt(config, base.runtime_env());
    let retirement_key = rust_olap::iceberg_startree::metadata_hooks::file_io_retirement_key(
        table.file_io(),
        &location,
    )
    .expect("retirement key");
    let provider = IcebergScanProvider::new(table, SnapshotId(1)).expect("owned snapshot");
    ctx.register_table("mixed_events", Arc::new(provider))
        .expect("register snapshot");
    let request = AggregationRequest {
        group_by: vec![],
        aggregates: vec![
            AggregateExpr {
                column: "duration_ms".to_owned(),
                function: AggFunction::Sum,
            },
            AggregateExpr {
                column: "device".to_owned(),
                function: AggFunction::DistinctCountHll,
            },
        ],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
        in_predicates: vec![],
    };
    let result = rust_olap::query_exec::execute_scan_query_public(&ctx, "mixed_events", &request)
        .await
        .expect("ordinary aggregate then HLL stream");
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "both physical streams reached EOF"
    );
    verify_mixed_hll_result(&result, &request);
    drop(ctx);
    drop(base);
    assert_remote_retirement(&retirement_key, true).await;
}
