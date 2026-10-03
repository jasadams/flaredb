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
    let location = DefaultLocationGenerator::with_data_location(dir.to_owned());
    let names = DefaultFileNameGenerator::new("data".to_owned(), None, DataFileFormat::Parquet);
    let parquet = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone());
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
