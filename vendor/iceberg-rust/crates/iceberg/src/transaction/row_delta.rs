// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Row delta transaction action: add data files and delete files in one snapshot.
//!
//! This is the smallest commit-side complement of a merge-on-read writer. The
//! pinned iceberg-rust has a position delete reader and delete-file writers, but
//! `fast_append` rejects every non-`Data` content type, so an authored position
//! delete file could not reach a snapshot. A row delta writes the data files as a
//! `data` manifest and the delete files as a `deletes` manifest and commits both
//! under one snapshot, with Iceberg's operation recorded as `overwrite` (as
//! iceberg-java's `RowDelta` does).
//!
//! Iceberg v2 only: v3 replaces position deletes with deletion vectors, whose
//! Puffin writer is not implemented here, so a v3 table is refused rather than
//! committing a file other engines will not apply.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::{Error, ErrorKind, Result};
use crate::spec::{DataFile, FormatVersion, ManifestContentType, Operation};
use crate::table::Table;
use crate::transaction::append::FastAppendOperation;
use crate::transaction::snapshot::{DefaultManifestProcess, SnapshotProducer};
use crate::transaction::{ActionCommit, TransactionAction};

/// Add data files and delete files to a table in one snapshot.
pub struct RowDeltaAction {
    added_data_files: Vec<DataFile>,
    added_delete_files: Vec<DataFile>,
    snapshot_properties: HashMap<String, String>,
}

impl RowDeltaAction {
    pub(crate) fn new() -> Self {
        Self {
            added_data_files: vec![],
            added_delete_files: vec![],
            snapshot_properties: HashMap::default(),
        }
    }

    /// Add data files to the snapshot.
    pub fn add_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.added_data_files.extend(data_files);
        self
    }

    /// Add position or equality delete files to the same snapshot.
    pub fn add_delete_files(mut self, delete_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.added_delete_files.extend(delete_files);
        self
    }

    /// Set snapshot summary properties.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }
}

#[async_trait]
impl TransactionAction for RowDeltaAction {
    async fn commit(self: Arc<Self>, table: &Table) -> Result<ActionCommit> {
        if !self.added_delete_files.is_empty()
            && table.metadata().format_version() != FormatVersion::V2
        {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "Delete files can only be committed to a format version 2 table; \
                 v3 deletion vectors are not implemented",
            ));
        }

        let snapshot_producer = SnapshotProducer::new(
            table,
            Uuid::now_v7(),
            self.snapshot_properties.clone(),
            self.added_data_files.clone(),
            self.added_delete_files.clone(),
        );
        snapshot_producer.validate_added_data_files()?;
        if !self.added_data_files.is_empty() {
            snapshot_producer.validate_duplicate_files().await?;
        }
        self.validate_delete_references(table).await?;

        snapshot_producer
            .commit(
                FastAppendOperation::new(Operation::Overwrite),
                DefaultManifestProcess,
            )
            .await
    }
}

impl RowDeltaAction {
    /// Check that every delete file which names a `referenced_data_file` still
    /// points at a live data file. Iceberg-java's row delta does this; without it
    /// a retried delta could delete rows of a file that an external rewrite or
    /// expiry already removed, silently resurrecting old rows for other engines.
    ///
    /// A position delete file that names several data files sets no
    /// `referenced_data_file`; its paths must be validated by the writer before
    /// commit (the follow-up ticket's job), because the manifest does not carry
    /// them.
    async fn validate_delete_references(&self, table: &Table) -> Result<()> {
        let referenced: std::collections::HashSet<String> = self
            .added_delete_files
            .iter()
            .filter_map(|file| file.referenced_data_file())
            .collect();
        if referenced.is_empty() {
            return Ok(());
        }
        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Cannot add a delete file that references a data file to an empty table",
            ));
        };
        let manifest_list = table.manifest_list_reader(snapshot).load().await?;
        let mut live = std::collections::HashSet::new();
        for manifest_file in manifest_list.entries() {
            if manifest_file.content != ManifestContentType::Data {
                continue;
            }
            let manifest = table.manifest_reader().read(manifest_file).await?;
            for entry in manifest.entries() {
                if entry.is_alive() {
                    live.insert(entry.file_path().to_owned());
                }
            }
        }
        for path in &referenced {
            if !live.contains(path) {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Delete file references data file '{path}', which is not live in the current snapshot"
                    ),
                ));
            }
        }
        Ok(())
    }
}
