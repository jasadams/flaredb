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

//! Row delta transaction action: add data files and delete files in one snapshot.
//!
//! The commit-side complement of a merge-on-read writer, which upstream's public
//! actions do not offer yet (apache/iceberg-rust#2203). Upstream's merging
//! snapshot producer writes the manifests, the summary and the commit
//! requirements; this action only states the intent, with Iceberg's operation
//! recorded as `overwrite` (as iceberg-java's `RowDelta` does), and checks the
//! references of the files it adds.
//!
//! A position delete file should name exactly one data file and set
//! `referenced_data_file`. The action re-checks that file is live inside every
//! commit attempt (including retries after a conflict), so a concurrent
//! `rewrite_data_files` cannot leave a delete pointed at a dead file. A
//! multi-file position delete carries no manifest-level reference and cannot be
//! checked this way; the writer must emit one delete file per referenced data
//! file (also better for reader pruning and matching a v3 file's one DV per
//! data file).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use futures::TryStreamExt;
use futures::stream::FuturesUnordered;

use crate::error::{Error, ErrorKind, Result, invalid_data};
use crate::spec::{DataContentType, DataFile, ManifestContentType, Operation};
use crate::table::Table;
use crate::transaction::action::CommitStatus;
use crate::transaction::snapshot::merging::{MergingIntent, MergingSnapshotProducer};
use crate::transaction::{ActionCommit, TransactionAction};

/// Add data files and delete files to a table in one snapshot.
#[derive(Clone)]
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

    /// Checks the parts of this action that do not depend on the table.
    fn validate(&self) -> Result<()> {
        if self.added_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.snapshot_properties.is_empty()
        {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added files or added snapshot properties found for a row delta",
            ));
        }
        if self
            .added_data_files
            .iter()
            .any(|file| file.content_type() != DataContentType::Data)
        {
            return Err(invalid_data!(
                "Only data content type is allowed for a data file"
            ));
        }
        if self
            .added_delete_files
            .iter()
            .any(|file| file.content_type() == DataContentType::Data)
        {
            return Err(invalid_data!(
                "Only position or equality delete content is allowed for a delete file"
            ));
        }
        Ok(())
    }

    /// Validate the added data files and delete references in one concurrent
    /// manifest walk. Only paths in `wanted` (the new data files and the delete
    /// files' referenced data files) are collected, so memory is bounded by the
    /// wanted set. Every data manifest is still read per commit attempt. A
    /// delete may reference a data file added in the same row delta; that path
    /// is treated as live.
    async fn validate_references(&self, table: &Table) -> Result<()> {
        let mut referenced = Vec::with_capacity(self.added_delete_files.len());
        for delete_file in &self.added_delete_files {
            let Some(path) = delete_file.referenced_data_file() else {
                return Err(invalid_data!(
                    "Delete file '{}' does not set referenced_data_file; write one position delete file per data file so the reference can be checked at commit",
                    delete_file.file_path()
                ));
            };
            referenced.push(path);
        }
        let added: HashSet<&str> = self
            .added_data_files
            .iter()
            .map(DataFile::file_path)
            .collect();
        let wanted: HashSet<&str> = added
            .iter()
            .copied()
            .chain(referenced.iter().map(String::as_str))
            .collect();

        let mut live = HashSet::new();
        if let Some(current_snapshot) = table.metadata().current_snapshot() {
            let runtime = table.runtime();
            let manifest_list = table.manifest_list_reader(current_snapshot).load().await?;
            let manifest_reader = Arc::new(table.manifest_reader());
            let wanted_ref = &wanted;
            live = manifest_list
                .entries()
                .iter()
                .filter(|entry| entry.content == ManifestContentType::Data)
                .cloned()
                .map(|entry| {
                    let manifest_reader = Arc::clone(&manifest_reader);
                    runtime
                        .io()
                        .spawn(async move { manifest_reader.read(&entry).await })
                })
                .collect::<FuturesUnordered<_>>()
                .try_fold(HashSet::new(), |mut acc, manifest| async move {
                    acc.extend(
                        manifest?
                            .entries()
                            .iter()
                            .filter(|entry| {
                                wanted_ref.contains(entry.file_path())
                                    && entry.is_alive()
                                    && entry.data_file().content_type() == DataContentType::Data
                            })
                            .map(|entry| entry.file_path().to_owned()),
                    );
                    Ok(acc)
                })
                .await?;
        }

        let duplicated: Vec<&str> = added
            .iter()
            .copied()
            .filter(|path| live.contains(*path))
            .collect();
        if !duplicated.is_empty() {
            return Err(invalid_data!(
                "Cannot add files that are already referenced by table, files: {}",
                duplicated.join(", ")
            ));
        }
        for path in &referenced {
            if !live.contains(path) && !added.contains(path.as_str()) {
                return Err(invalid_data!(
                    "Delete file references data file '{path}', which is not live in the current snapshot"
                ));
            }
        }
        Ok(())
    }
}

#[async_trait]
impl TransactionAction for RowDeltaAction {
    type State = MergingSnapshotProducer;

    fn new_state(&self) -> MergingSnapshotProducer {
        MergingSnapshotProducer::new(
            MergingIntent::builder()
                .operation(Operation::Overwrite)
                .snapshot_properties(self.snapshot_properties.clone())
                .added_data_files(self.added_data_files.clone())
                .added_delete_files(self.added_delete_files.clone())
                .build(),
        )
    }

    async fn commit(
        &self,
        state: &mut MergingSnapshotProducer,
        table: &Table,
    ) -> Result<ActionCommit> {
        self.validate()?;
        self.validate_references(table).await?;
        state.apply(table).await
    }

    async fn cleanup(self, _state: MergingSnapshotProducer, _table: &Table, _status: CommitStatus) {
        // TODO(apache/iceberg-rust#3417): as for fast append, remove uncommitted
        // artifacts once upstream wires up terminal cleanup.
    }
}
