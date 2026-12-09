// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Shared test utilities for unit tests across modules.
//!
//! This module is only compiled when `cfg(test)` is enabled, so it is
//! available to `src/` unit tests but NOT to integration tests in
//! `tests/` (which must inline their own helpers).

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;

/// Write a minimal valid Parquet file at the given path.
///
/// Creates parent directories if they don't exist. The file contains a
/// single column `x: Int64` with three rows `[1, 2, 3]`.
pub fn write_valid_parquet(path: &Path) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("should create segment dir");
    }

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .expect("should create record batch");

    let file = std::fs::File::create(path).expect("should create parquet file");
    let mut writer =
        ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("should create writer");
    writer.write(&batch).expect("should write batch");
    writer.close().expect("should close writer");
}

/// An [`IcebergSink`](crate::iceberg_sink::IcebergSink) over a
/// [`FileCatalog`](crate::iceberg_file_catalog::FileCatalog) in a fresh temp
/// directory, with a local warehouse and no services running.
///
/// The returned [`tempfile::TempDir`] holds the catalog directory
/// (`<dir>/catalog`) and the warehouse (`<dir>/warehouse`); keep it alive for
/// the test. To reopen after a restart, drop the sink and call
/// [`IcebergSink::open_file_catalog`](crate::iceberg_sink::IcebergSink::open_file_catalog)
/// with the same paths.
///
/// # Panics
/// If the temp directory or the catalog cannot be created.
pub async fn file_catalog_sink(
    namespace: &str,
) -> (tempfile::TempDir, crate::iceberg_sink::IcebergSink) {
    let dir = tempfile::tempdir().expect("temp dir");
    let file_io =
        iceberg::io::FileIOBuilder::new(Arc::new(iceberg::io::LocalFsStorageFactory)).build();
    let sink = crate::iceberg_sink::IcebergSink::open_file_catalog(
        &dir.path().join("catalog"),
        dir.path().join("warehouse").to_str().expect("utf8 path"),
        file_io,
        namespace,
    )
    .await
    .expect("open file catalog sink");
    (dir, sink)
}

/// One segment to seal through [`seal_with`]: where it goes, its rows, and
/// optionally its sidecar indexes and Parquet write options.
pub struct SealSpec<'a> {
    data_dir: &'a Path,
    table: &'a str,
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches: Vec<RecordBatch>,
    partition: i32,
    offset: i64,
    indexes: crate::ingestion::flush::SealIndexConfig<'a>,
    write_config: crate::iceberg_sink::SegmentWriteConfig<'a>,
}

impl<'a> SealSpec<'a> {
    /// A segment of `table` at (`partition`, `offset`) with no indexes and the
    /// default write options.
    pub fn new(
        data_dir: &'a Path,
        table: &'a str,
        schema: datafusion::arrow::datatypes::SchemaRef,
        batches: Vec<RecordBatch>,
        partition: i32,
        offset: i64,
    ) -> Self {
        Self {
            data_dir,
            table,
            schema,
            batches,
            partition,
            offset,
            indexes: crate::ingestion::flush::SealIndexConfig::default(),
            write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
        }
    }

    /// The sidecar indexes to build.
    #[must_use]
    pub const fn indexes(mut self, indexes: crate::ingestion::flush::SealIndexConfig<'a>) -> Self {
        self.indexes = indexes;
        self
    }

    /// The Parquet write options (bloom, sorted and no-dictionary columns).
    #[must_use]
    pub const fn write_config(
        mut self,
        write_config: crate::iceberg_sink::SegmentWriteConfig<'a>,
    ) -> Self {
        self.write_config = write_config;
        self
    }
}

/// Seal `spec` through the production
/// [`seal_segment`](crate::ingestion::flush::seal_segment).
///
/// # Panics
/// If the seal fails or the batches hold no rows.
pub async fn seal_with(
    sink: &crate::iceberg_sink::IcebergSink,
    spec: SealSpec<'_>,
) -> crate::catalog::SegmentMetadata {
    let watermark =
        crate::iceberg_sink::OffsetWatermark::new(spec.table, vec![(spec.partition, spec.offset)]);
    crate::ingestion::flush::seal_segment(
        sink,
        crate::ingestion::flush::SealInput {
            batches: spec.batches,
            table_name: spec.table,
            data_dir: spec.data_dir,
            schema: spec.schema,
            indexes: spec.indexes,
            segment_id: crate::ingestion::flush::streaming_segment_id(
                spec.table,
                spec.partition,
                spec.offset,
            ),
            watermark: &watermark,
            native_uuid: None,
            write_config: spec.write_config,
        },
    )
    .await
    .expect("seal_segment should succeed")
    .expect("non-empty batches yield a segment")
}

/// [`seal_with`] with no sidecar indexes and default write options.
///
/// # Panics
/// If the seal fails or the batches hold no rows.
pub async fn seal_plain(
    sink: &crate::iceberg_sink::IcebergSink,
    data_dir: &Path,
    table: &str,
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches: Vec<RecordBatch>,
    partition: i32,
    offset: i64,
) -> crate::catalog::SegmentMetadata {
    seal_with(
        sink,
        SealSpec::new(data_dir, table, schema, batches, partition, offset),
    )
    .await
}

/// Seal a CSV or Parquet file as one segment through the production
/// [`seal_loaded`](crate::file_load::seal_loaded), exactly as `.load` does: one
/// Iceberg commit into `sink`, a ULID segment id, and the sidecar indexes built
/// from the file's rows. Returns the schema (derived columns included) and the
/// segment's metadata; registering it in a catalog is the caller's.
///
/// # Panics
/// If the file cannot be read or has no rows, or the seal fails.
pub async fn seal_test_segment(
    sink: &crate::iceberg_sink::IcebergSink,
    data_dir: &Path,
    table_name: &str,
    source: &Path,
    transforms: Option<&[crate::ingestion::transform::TransformConfig]>,
    indexes: crate::ingestion::flush::SealIndexConfig<'_>,
    write_config: crate::iceberg_sink::SegmentWriteConfig<'_>,
) -> (
    datafusion::arrow::datatypes::SchemaRef,
    crate::catalog::SegmentMetadata,
) {
    let (schema, batches) = crate::segment::read_source_batches(source, transforms)
        .await
        .expect("read the source file");
    let metadata = crate::file_load::seal_loaded(
        sink,
        crate::file_load::LoadedSegment {
            batches,
            table_name,
            data_dir,
            schema: Arc::clone(&schema),
            indexes,
            native_uuid: None,
            write_config,
        },
    )
    .await
    .expect("seal_loaded should succeed")
    .expect("the source file has rows");
    (schema, metadata)
}
