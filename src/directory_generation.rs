//! Persistent local directory identities without resident file descriptors.
//!
//! A legacy writable directory is enrolled once using an atomic, no-overwrite
//! marker publication. Read-only directories must already have a marker. Whole
//! directory replacements carry a fresh marker (or enroll on first capture);
//! existing immutable sidecar rebuilds do not change the directory generation.
//! Replacement directories must never copy a retired directory's marker. This
//! is storage identity metadata, not a user index artifact. Corrupt markers are
//! rejected rather than recreated. Legacy read-only directories require their
//! owner to enroll them once before read-only index serving.

use std::fs::{File, Metadata, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use uuid::Uuid;

pub const MARKER_FILENAME: &str = ".flaredb-index-generation";
const MAGIC: &[u8; 8] = b"FLIDXG01";
const MARKER_BYTES: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DirectoryIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(not(unix))]
    created: std::time::SystemTime,
}

impl DirectoryIdentity {
    fn from_metadata(metadata: &Metadata) -> Result<Self> {
        anyhow::ensure!(
            metadata.is_dir(),
            "index generation path is not a directory"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Ok(Self {
                device: metadata.dev(),
                inode: metadata.ino(),
            })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {
                created: metadata
                    .created()
                    .context("index directory creation identity")?,
            })
        }
    }
}

/// Fixed-size identity. Directory descriptors are held only during acquisition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectoryGeneration {
    directory: DirectoryIdentity,
    token: Uuid,
}

impl DirectoryGeneration {
    pub fn is_current(self, directory: &Path) -> Result<bool> {
        let current = capture_with(directory, |_| {
            anyhow::bail!("immutable index generation marker is missing")
        })?;
        Ok(current == Some(self))
    }
}

pub fn capture(directory: &Path) -> Result<Option<DirectoryGeneration>> {
    capture_with(directory, publish_marker)
}

fn capture_with(
    directory: &Path,
    publish: impl FnOnce(&Path) -> Result<()>,
) -> Result<Option<DirectoryGeneration>> {
    // Pin only during enrollment/read so a removed directory cannot recycle its
    // inode between the two identity checks. No descriptor enters the result.
    let handle = match File::open(directory) {
        Ok(handle) => handle,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("open index directory for generation capture"),
    };
    let identity = DirectoryIdentity::from_metadata(&handle.metadata()?)?;
    let token = if let Some(token) = read_marker(directory)? {
        token
    } else {
        publish(directory)?;
        read_marker(directory)?.context("published index generation marker is missing")?
    };
    anyhow::ensure!(
        DirectoryIdentity::from_metadata(&std::fs::metadata(directory)?)? == identity,
        "index directory changed during generation capture"
    );
    Ok(Some(DirectoryGeneration {
        directory: identity,
        token,
    }))
}

fn read_marker(directory: &Path) -> Result<Option<Uuid>> {
    let marker = directory.join(MARKER_FILENAME);
    let metadata = match std::fs::symlink_metadata(&marker) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("inspect immutable index generation marker"),
    };
    anyhow::ensure!(
        metadata.is_file() && metadata.len() == MARKER_BYTES as u64,
        "invalid immutable index generation marker type or length"
    );
    let mut file = File::open(marker).context("read immutable index generation marker")?;
    let mut bytes = [0; MARKER_BYTES];
    file.read_exact(&mut bytes)?;
    let mut extra = [0; 1];
    anyhow::ensure!(
        file.read(&mut extra)? == 0 && &bytes[..MAGIC.len()] == MAGIC,
        "invalid immutable index generation marker contents"
    );
    let token = Uuid::from_slice(&bytes[MAGIC.len()..])?;
    anyhow::ensure!(!token.is_nil(), "nil immutable index generation token");
    Ok(Some(token))
}

struct TemporaryMarker(PathBuf);

impl Drop for TemporaryMarker {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_file(&self.0)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::error!(path = %self.0.display(), %error, "remove generation enrollment temporary file");
        }
    }
}

fn publish_marker(directory: &Path) -> Result<()> {
    let token = Uuid::new_v4();
    let temporary = TemporaryMarker(directory.join(format!("{MARKER_FILENAME}.{token}.tmp")));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary.0)
        .context("enroll legacy index directory: writable local storage is required")?;
    file.write_all(MAGIC)?;
    file.write_all(token.as_bytes())?;
    file.sync_all()
        .context("persist index directory generation token")?;
    // A hard link publishes complete bytes without replacing another enrollment.
    // Unsupported filesystems fail explicitly; no inode-only identity fallback.
    match std::fs::hard_link(&temporary.0, directory.join(MARKER_FILENAME)) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(error).context(
                "atomically publish index generation marker; local storage must support hard links",
            );
        }
    }
    File::open(directory)?
        .sync_all()
        .context("persist index generation marker publication")?;
    Ok(())
}

#[cfg(test)]
mod tests;
