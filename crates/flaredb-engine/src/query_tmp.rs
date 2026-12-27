//! The folder `DataFusion` writes temporary query files into,
//! `{data_dir}/.query-tmp/`.
//!
//! A sort, join or aggregate that does not fit the memory pool spills to disk.
//! `DataFusion` removes its files when it is done with them, but a killed
//! server cannot, so startup removes what was left.

use std::path::Path;

use anyhow::{Context, Result};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};

/// The temporary query folder inside the data directory.
pub const QUERY_TMP_DIR: &str = ".query-tmp";

/// The prefix of the directory each `DataFusion` disk manager creates in a
/// configured folder. Only these are removed.
const DATAFUSION_DIR_PREFIX: &str = "datafusion-";

/// Create the temporary query folder, remove what a killed server left in it,
/// and return the disk manager configuration that uses it.
///
/// Only startup may call this, and only once it holds the data directory's
/// lock: no other process can then be using the folder.
///
/// # Errors
/// The folder is a symbolic link or not a directory (a link could point at a
/// folder another server is using), or it cannot be created, listed or emptied.
pub fn prepare(data_dir: &Path) -> Result<DiskManagerBuilder> {
    let dir = data_dir.join(QUERY_TMP_DIR);
    match std::fs::symlink_metadata(&dir) {
        Ok(metadata) => anyhow::ensure!(
            metadata.is_dir(),
            "'{}' must be a directory, not a symbolic link or a file: \
             FlareDB removes the temporary query files in it at every start",
            dir.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => std::fs::create_dir(&dir)
            .with_context(|| format!("create temporary query folder '{}'", dir.display()))?,
        Err(error) => {
            return Err(error)
                .with_context(|| format!("inspect temporary query folder '{}'", dir.display()));
        }
    }
    for entry in std::fs::read_dir(&dir)
        .with_context(|| format!("list temporary query folder '{}'", dir.display()))?
    {
        let entry = entry.with_context(|| format!("list '{}'", dir.display()))?;
        let is_datafusion_dir = entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(DATAFUSION_DIR_PREFIX))
            && entry
                .file_type()
                .with_context(|| format!("inspect '{}'", entry.path().display()))?
                .is_dir();
        if is_datafusion_dir {
            std::fs::remove_dir_all(entry.path())
                .with_context(|| format!("remove '{}'", entry.path().display()))?;
        }
    }
    Ok(DiskManagerBuilder::default().with_mode(DiskManagerMode::Directories(vec![dir])))
}

#[cfg(test)]
mod tests {
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    use super::*;

    #[test]
    fn spill_files_are_written_inside_the_data_directory() {
        let data_dir = tempfile::tempdir().unwrap();
        let runtime = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(prepare(data_dir.path()).unwrap())
            .build()
            .unwrap();
        let file = runtime.disk_manager.create_tmp_file("test").unwrap();
        let path = file.path().expect("a local file");
        assert!(
            path.starts_with(data_dir.path().join(QUERY_TMP_DIR)),
            "{}",
            path.display()
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_linked_folder_is_refused_and_its_content_kept() {
        let data_dir = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let other = elsewhere.path().join("datafusion-of-another-server");
        std::fs::create_dir(&other).unwrap();
        std::os::unix::fs::symlink(elsewhere.path(), data_dir.path().join(QUERY_TMP_DIR)).unwrap();

        let error = prepare(data_dir.path()).err().expect("refused").to_string();

        assert!(error.contains("symbolic link"), "{error}");
        assert!(other.is_dir());
    }
}
