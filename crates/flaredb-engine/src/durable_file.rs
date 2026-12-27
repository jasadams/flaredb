//! Durable file writes shared by the local stores.

use std::fs::File;
use std::path::Path;

/// Write `bytes` to `path` so that readers see either the old file or the new
/// one: temp file in the same directory, fsync, rename over, fsync directory.
pub fn write_file_atomically(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "record path has no parent",
        )
    })?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "bad record name"))?;
    let temp = parent.join(format!(".{name}.{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| {
        let mut file = File::create(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&temp, path)?;
        sync_directory(parent)
    })();
    if result.is_err() {
        // Best effort: the temp file is unreferenced either way.
        let _ = std::fs::remove_file(&temp);
    }
    result
}

pub fn sync_directory(dir: &Path) -> std::io::Result<()> {
    File::open(dir)?.sync_all()
}
