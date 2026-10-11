// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information regarding
// copyright ownership. Licensed under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

//! Optional storage cache seams; Iceberg retains projection and delete semantics.

use std::fmt::Debug;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use parquet::arrow::ProjectionMask;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::ParquetMetaData;

use crate::Result;
use crate::io::FileIO;
use crate::scan::{ArrowRecordBatchStream, FileScanTask};

/// Context for a configured reader, including its metadata loading policy.
///
/// Cache keys must include the authority, immutable file identity and policy.
/// Encrypted readers must bypass caches unless their encryption identity is supported.
#[derive(Clone)]
pub struct ParquetReadContext {
    /// Storage authority and configuration, shared across clones.
    pub file_io: FileIO,
    /// File path within this authority.
    pub path: String,
    /// Expected immutable file size.
    pub file_size: u64,
    /// Whether encryption key metadata is present.
    pub encrypted: bool,
    /// Configured footer prefetch hint.
    pub metadata_size_hint: Option<usize>,
    /// Whether column indexes are loaded.
    pub preload_column_index: bool,
    /// Whether offset indexes are loaded.
    pub preload_offset_index: bool,
    /// Whether page indexes are loaded.
    pub preload_page_index: bool,
}

/// Physical scan planned by Iceberg, before row-ID synthesis and schema evolution.
///
/// A replacement must produce physical batches matching the projection of
/// `resolved_schema`. A false `cache_eligible` requires the default reader: filters,
/// deletes, splits, virtual columns, nested schemas, encryption and INT96 coercion
/// remain owned by Iceberg.
#[derive(Clone)]
pub struct RawParquetScan {
    /// Existing scan IO accounting, shared by replacement range readers.
    pub bytes_read: Arc<std::sync::atomic::AtomicU64>,
    /// Immutable data file task and Iceberg snapshot semantics.
    pub task: FileScanTask,
    /// Field-ID resolved physical Arrow schema.
    pub resolved_schema: SchemaRef,
    /// Already loaded immutable Parquet footer.
    pub metadata: Arc<ParquetMetaData>,
    /// Physical leaf projection selected by Iceberg.
    pub projection: ProjectionMask,
    /// Requested batch size, or the upstream default.
    pub batch_size: Option<usize>,
    /// Storage authority for range reads.
    pub file_io: FileIO,
    /// Whether this is an unfiltered, undeleted, plain full flat physical file.
    pub cache_eligible: bool,
}

/// Embedding storage hooks. The default reader remains fully configured.
///
/// Wrappers must forward metadata options (including decryption) unchanged.
/// `read_raw` may decline by returning `None`; Iceberg then builds its original
/// configured stream. Hooks do not replace Iceberg's schema transformer.
pub trait ParquetReadHooks: Debug + Send + Sync {
    /// Admit immutable data/delete tasks before exposing a physical scan plan.
    /// Guards stay with the prepared plan and every resulting stream.
    fn admit_tasks<'a>(
        &'a self,
        _tasks: &'a [FileScanTask],
        _file_io: &'a FileIO,
    ) -> BoxFuture<'a, Result<Vec<Arc<dyn ScanLease>>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Wrap the configured range reader before footer loading, including delete files.
    fn wrap_reader(
        &self,
        _context: ParquetReadContext,
        reader: Box<dyn AsyncFileReader>,
    ) -> Result<Box<dyn AsyncFileReader>> {
        Ok(reader)
    }

    /// Additional immutable row visibility in original physical file positions.
    /// Intersected with Iceberg deletes/predicates before decoding output rows.
    fn row_selection(
        &self,
        _task: &FileScanTask,
        _row_groups: &[parquet::file::metadata::RowGroupMetaData],
        _selected_row_groups: &Option<Vec<usize>>,
    ) -> Result<Option<parquet::arrow::arrow_reader::RowSelection>> {
        Ok(None)
    }

    /// Optionally supply an eligible physical stream before schema transformation.
    fn read_raw(
        &self,
        _scan: RawParquetScan,
    ) -> BoxFuture<'static, Result<Option<ArrowRecordBatchStream>>> {
        Box::pin(async { Ok(None) })
    }
}

/// Opaque storage ownership retained by an admitted scan.
pub trait ScanLease: Debug + Send + Sync {}
impl<T: Debug + Send + Sync> ScanLease for T {}

impl Debug for ParquetReadContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetReadContext")
            .field("authority", &self.file_io.cache_identity())
            .field("file_size", &self.file_size)
            .field("encrypted", &self.encrypted)
            .field("preload_column_index", &self.preload_column_index)
            .field("preload_offset_index", &self.preload_offset_index)
            .field("preload_page_index", &self.preload_page_index)
            .finish_non_exhaustive()
    }
}

impl Debug for RawParquetScan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawParquetScan")
            .field("authority", &self.file_io.cache_identity())
            .field("projection", &self.projection)
            .field("batch_size", &self.batch_size)
            .field("cache_eligible", &self.cache_eligible)
            .finish_non_exhaustive()
    }
}
