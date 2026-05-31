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
