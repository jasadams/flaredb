// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::{ObjectStore, ObjectStoreExt as _};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};

/// Storage-owned Parquet byte-range access used by data, metadata, and blooms.
/// Callers loading metadata must supply the live file size; readers constructed
/// with cached metadata need no HEAD or footer reads.
/// Metadata policy remains owned by the caller; reads never consult the catalog
/// for object sizes or hide storage errors.
#[derive(Debug)]
pub struct ObjectStoreParquetReader {
    store: Arc<dyn ObjectStore>,
    path: object_store::path::Path,
    file_size: u64,
    metadata_size_hint: Option<usize>,
}

impl ObjectStoreParquetReader {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, path: object_store::path::Path) -> Self {
        Self {
            store,
            path,
            file_size: 0,
            metadata_size_hint: None,
        }
    }

    pub(crate) const fn with_file_size(mut self, file_size: u64) -> Self {
        self.file_size = file_size;
        self
    }

    pub(crate) const fn with_footer_size_hint(mut self, hint: usize) -> Self {
        self.metadata_size_hint = Some(hint);
        self
    }
}

impl AsyncFileReader for ObjectStoreParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            self.store
                .get_range(&self.path, range)
                .await
                .map_err(ParquetError::from)
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        async move {
            self.store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(ParquetError::from)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let mut reader = ParquetMetaDataReader::new()
                .with_metadata_options(options.map(|options| options.metadata_options().clone()))
                .with_prefetch_hint(self.metadata_size_hint);
            reader = reader.with_decryption_properties(
                options
                    .and_then(ArrowReaderOptions::file_decryption_properties)
                    .cloned(),
            );
            if let Some(options) = options {
                reader = reader
                    .with_column_index_policy(options.column_index_policy())
                    .with_offset_index_policy(options.offset_index_policy());
            }
            let file_size = self.file_size;
            Ok(Arc::new(reader.load_and_finish(self, file_size).await?))
        }
        .boxed()
    }
}
