// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! The directory index builds work in, `{data_dir}/.index-builds/`.
//!
//! Each build owns one private subdirectory, removed when the build ends,
//! successfully or not. Nothing in it is ever visible to readers, so startup
//! removes the whole directory: a killed server leaves nothing behind.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

/// Staging directory for index builds that are not yet visible to readers.
pub const INDEX_BUILD_DIR: &str = ".index-builds";

/// One build's private directory. Dropping it removes it.
#[derive(Debug)]
pub struct IndexStaging(PathBuf);

impl IndexStaging {
    /// Create a new private directory under `parent`, creating `parent` too.
    ///
    /// # Errors
    /// The directory cannot be created.
    pub fn new_in(parent: &Path) -> Result<Self> {
        let path = parent.join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&path)
            .with_context(|| format!("create index build directory {}", path.display()))?;
        Ok(Self(path))
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for IndexStaging {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!("index staging cleanup failed: {error}");
        }
    }
}

/// Remove what builds interrupted by a killed server left behind. Only startup
/// may call this, before any build can be running.
pub(crate) fn cleanup_interrupted_index_builds(data_dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(data_dir.join(INDEX_BUILD_DIR)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}
