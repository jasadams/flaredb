// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Hermetic integration test for `ATTACH ICEBERG CATALOG` (Phase 0, Task 5).
//!
//! Brings up a private MinIO + `apache/iceberg-rest-fixture` stack
//! (`tests/integration/common/iceberg_rest_stack.rs`), seeds an *unpartitioned* table through
//! iceberg-rust's own writer, then proves `FlareDB` can `ATTACH ICEBERG CATALOG`
//! and `SELECT` the seeded rows back through the live `DataFusion`
//! `SessionContext`, alongside a native in-memory table (coexistence).
//!
//! ## Why `#[ignore]`
//!
//! The thing under test is attaching a **foreign** Iceberg REST catalog, so it needs a
//! real one: a container runtime and the pinned images. Run it explicitly:
//!
//! ```sh
//! cargo test --test integration iceberg_attach_e2e:: -- --ignored --nocapture
//! ```
//!
//! This project uses **podman**, not docker; the socket/Ryuk setup and the pinned
//! images are documented in `docs/ICEBERG.md`.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::prelude::SessionContext;
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;

use flaredb_engine::iceberg_attach::{attach_iceberg_catalog, parse_attach_iceberg_catalog};

use crate::common::iceberg_rest_stack;

use iceberg_rest_stack::IcebergRestStack;

/// Full hermetic round-trip: seed via iceberg-rust, read via `FlareDB` ATTACH.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            See module docs for DOCKER_HOST/Ryuk setup. Run with --ignored."]
async fn attach_iceberg_catalog_reads_seeded_unpartitioned_table() {
    // ── 1-2. Bring up the pinned REST catalog and MinIO stack ────────────────
    let stack = IcebergRestStack::start("attach")
        .await
        .expect("start the REST catalog and MinIO stack");

    // ── 3. Seed an unpartitioned table via iceberg-rust's own writer ─────────
    // The catalog (both for seeding and for FlareDB) uses the host-mapped MinIO
    // endpoint so the writer's data-file PUTs and FlareDB's GETs both land.
    let expected = seed_unpartitioned_table(&stack.catalog_props()).await;

    // ── 4. ATTACH the catalog into a FlareDB SessionContext + a native table ──
    let ctx = SessionContext::new();
    register_native_table(&ctx);
    let attach_sql = format!(
        "ATTACH ICEBERG CATALOG lake OPTIONS (uri='{}', warehouse='{}')",
        stack.rest_uri,
        stack.warehouse()
    );
    let request = parse_attach_iceberg_catalog(&attach_sql)
        .expect("attach parse should succeed")
        .expect("should be an attach statement");
    attach_iceberg_catalog(&ctx, &request, Some(&stack.object_store))
        .await
        .expect("attach should connect to the REST catalog and register it");

    // ── 5–7. Coexistence + correctness queries ───────────────────────────────
    assert_attached_catalog_queries(&ctx, expected.len()).await;
}

/// Steps 5–7: prove the native table still resolves (coexistence) and the
/// attached Iceberg table answers COUNT and a filtered projection correctly.
async fn assert_attached_catalog_queries(ctx: &SessionContext, expected_rows: usize) {
    // Coexistence: the native in-memory table resolves in the same context.
    let native = ctx
        .sql("SELECT COUNT(*) AS n FROM native_demo")
        .await
        .expect("native query plans")
        .collect()
        .await
        .expect("native query runs");
    assert_eq!(
        scalar_i64(&native),
        3,
        "native in-memory table must coexist"
    );

    // Correctness: COUNT(*) over the Iceberg table.
    let count = ctx
        .sql("SELECT COUNT(*) AS n FROM lake.demo.events")
        .await
        .expect("iceberg count plans")
        .collect()
        .await
        .expect("iceberg count runs");
    assert_eq!(
        scalar_i64(&count),
        i64::try_from(expected_rows).unwrap(),
        "Iceberg COUNT(*) must match seeded row count"
    );

    // Correctness: filtered projection.
    let filtered = ctx
        .sql("SELECT name FROM lake.demo.events WHERE id = 2")
        .await
        .expect("iceberg filter plans")
        .collect()
        .await
        .expect("iceberg filter runs");
    let names: Vec<String> = filtered
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("name column is Utf8");
            (0..col.len())
                .map(|i| col.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        names,
        vec!["beta".to_owned()],
        "filtered projection must return the row with id=2"
    );
}

/// Seed a 3-row unpartitioned `demo.events(id int, name string)` table and
/// return the seeded rows for assertions.
async fn seed_unpartitioned_table(props: &HashMap<String, String>) -> Vec<(i32, String)> {
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load("seed", props.clone())
        .await
        .expect("seed: load REST catalog");

    let ns = NamespaceIdent::new("demo".to_owned());
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("seed: create namespace");

    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("seed: build schema");

    let table_creation = TableCreation::builder()
        .name("events".to_owned())
        .schema(schema.clone())
        .build();
    let table = catalog
        .create_table(&ns, table_creation)
        .await
        .expect("seed: create table");

    let arrow_schema: Arc<ArrowSchema> = Arc::new(
        table
            .metadata()
            .current_schema()
            .as_ref()
            .try_into()
            .expect("seed: arrow schema"),
    );

    let location_generator =
        DefaultLocationGenerator::new(table.metadata()).expect("seed: location gen");
    let file_name_generator =
        DefaultFileNameGenerator::new("seed".to_owned(), None, DataFileFormat::Parquet);
    let parquet_writer_builder = ParquetWriterBuilder::new(
        WriterProperties::default(),
        table.metadata().current_schema().clone(),
    );
    let rolling_file_writer_builder = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_writer_builder,
        table.file_io().clone(),
        location_generator,
        file_name_generator,
    );
    let data_file_writer_builder = DataFileWriterBuilder::new(rolling_file_writer_builder);
    let mut writer = data_file_writer_builder
        .build(None)
        .await
        .expect("seed: build writer");

    let rows = vec![
        (1, "alpha".to_owned()),
        (2, "beta".to_owned()),
        (3, "gamma".to_owned()),
    ];
    let ids = Int32Array::from(rows.iter().map(|(i, _)| *i).collect::<Vec<_>>());
    let names = StringArray::from(
        rows.iter()
            .map(|(_, n)| Some(n.as_str()))
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(ids) as ArrayRef, Arc::new(names) as ArrayRef],
    )
    .expect("seed: record batch");

    writer.write(batch).await.expect("seed: write batch");
    let data_files = writer.close().await.expect("seed: close writer");

    let tx = Transaction::new(&table);
    let append = tx.fast_append().add_data_files(data_files);
    let tx = append.apply(tx).expect("seed: apply append");
    tx.commit(&catalog).await.expect("seed: commit append");

    rows
}

/// Register a small native in-memory table to prove native + Iceberg coexist in
/// one `SessionContext`.
fn register_native_table(ctx: &SessionContext) {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "v",
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef],
    )
    .expect("native batch");
    ctx.register_batch("native_demo", batch)
        .expect("register native table");
}

/// Extract a single i64 scalar from a one-cell `COUNT(*)` result.
fn scalar_i64(batches: &[RecordBatch]) -> i64 {
    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count column is Int64");
    col.value(0)
}
