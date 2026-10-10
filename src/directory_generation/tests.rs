use std::sync::{Arc, Barrier};

use super::{MARKER_FILENAME, capture, capture_with, publish_marker};

#[test]
fn legacy_enrollment_is_durable_and_read_only_capture_requires_no_publication() {
    let temporary = tempfile::tempdir().unwrap();
    let expected = capture(temporary.path()).unwrap().unwrap();
    assert!(temporary.path().join(MARKER_FILENAME).is_file());
    let current = capture_with(temporary.path(), |_| {
        anyhow::bail!("read-only storage cannot publish")
    })
    .unwrap()
    .unwrap();
    assert_eq!(current, expected);
    assert!(expected.is_current(temporary.path()).unwrap());
}

#[test]
fn read_only_legacy_enrollment_rejects_without_an_inode_identity_fallback() {
    let temporary = tempfile::tempdir().unwrap();
    let result = capture_with(temporary.path(), |_| {
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into())
    });
    assert!(result.is_err());
    assert!(!temporary.path().join(MARKER_FILENAME).exists());
}

#[cfg(unix)]
#[test]
fn already_enrolled_read_only_directory_keeps_its_identity() {
    use std::os::unix::fs::PermissionsExt as _;
    let temporary = tempfile::tempdir().unwrap();
    let expected = capture(temporary.path()).unwrap().unwrap();
    std::fs::set_permissions(temporary.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
    let actual = capture(temporary.path());
    std::fs::set_permissions(temporary.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(actual.unwrap(), Some(expected));
}

#[test]
fn missing_corrupt_and_replaced_tokens_reject_original_generation() {
    let temporary = tempfile::tempdir().unwrap();
    let expected = capture(temporary.path()).unwrap().unwrap();
    let marker = temporary.path().join(MARKER_FILENAME);
    std::fs::remove_file(&marker).unwrap();
    assert!(expected.is_current(temporary.path()).is_err());
    // The same directory inode is intentionally retained: its new token alone
    // must reject the previous identity, including a would-be inode ABA.
    let replacement = capture(temporary.path()).unwrap().unwrap();
    assert_ne!(replacement, expected);
    assert!(!expected.is_current(temporary.path()).unwrap());
    std::fs::write(&marker, vec![0; 24]).unwrap();
    assert!(capture(temporary.path()).is_err());
    assert!(replacement.is_current(temporary.path()).is_err());
    assert_eq!(std::fs::read(&marker).unwrap(), vec![0; 24]);
    std::fs::write(&marker, vec![0; 25]).unwrap();
    assert!(capture(temporary.path()).is_err());
}

#[test]
fn concurrent_legacy_enrollment_selects_one_complete_token() {
    let temporary = tempfile::tempdir().unwrap();
    let barrier = Arc::new(Barrier::new(8));
    let owners: Vec<_> = (0..8)
        .map(|_| {
            let directory = temporary.path().to_path_buf();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                capture_with(&directory, |path| {
                    barrier.wait();
                    publish_marker(path)
                })
                .unwrap()
                .unwrap()
            })
        })
        .collect();
    let owners: Vec<_> = owners
        .into_iter()
        .map(|owner| owner.join().unwrap())
        .collect();
    assert!(owners.iter().all(|owner| *owner == owners[0]));
    assert_eq!(std::fs::read_dir(temporary.path()).unwrap().count(), 1);
}

#[test]
fn directory_replacement_during_enrollment_cannot_select_the_old_identity() {
    let temporary = tempfile::tempdir().unwrap();
    let directory = temporary.path().join("segment");
    let retired = temporary.path().join("retired");
    std::fs::create_dir(&directory).unwrap();
    let result = capture_with(&directory, |path| {
        std::fs::rename(path, &retired)?;
        std::fs::create_dir(path)?;
        publish_marker(path)
    });
    assert!(result.is_err());
    let replacement = capture(&directory).unwrap().unwrap();
    assert!(replacement.is_current(&directory).unwrap());
    assert!(!replacement.is_current(&retired).unwrap_or(false));
}

#[test]
fn same_directory_immutable_sidecar_rebuild_keeps_directory_generation() {
    let temporary = tempfile::tempdir().unwrap();
    let generation = capture(temporary.path()).unwrap().unwrap();
    std::fs::write(temporary.path().join("startree.idx"), b"first").unwrap();
    std::fs::write(temporary.path().join("startree.idx.tmp"), b"second").unwrap();
    std::fs::rename(
        temporary.path().join("startree.idx.tmp"),
        temporary.path().join("startree.idx"),
    )
    .unwrap();
    assert!(generation.is_current(temporary.path()).unwrap());
}
