//! FLA-244: invalid ingestion environment overrides fail startup, not a table.

use std::process::Command;

use tempfile::TempDir;

fn run_with(env: &[(&str, &str)]) -> std::process::Output {
    let data = TempDir::new().expect("temp data dir");
    let mut command = Command::new(env!("CARGO_BIN_EXE_rust-olap"));
    command
        .arg("--data-dir")
        .arg(data.path())
        .arg("--http")
        .arg("127.0.0.1:0")
        .env_remove("FLAREDB_MAX_SEGMENT_BYTES")
        .env_remove("FLAREDB_MAX_ROWS_PER_SEGMENT");
    for (key, value) in env {
        command.env(key, value);
    }
    command.output().expect("run the server binary")
}

#[test]
fn invalid_max_segment_bytes_fails_startup() {
    let output = run_with(&[("FLAREDB_MAX_SEGMENT_BYTES", "not-a-size")]);
    assert!(!output.status.success(), "server started with a bad value");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("FLAREDB_MAX_SEGMENT_BYTES"), "{stderr}");
    assert!(stderr.contains("not-a-size"), "{stderr}");
}

#[test]
fn below_minimum_max_segment_bytes_fails_startup() {
    let output = run_with(&[("FLAREDB_MAX_SEGMENT_BYTES", "100")]);
    assert!(!output.status.success(), "server started with 100 bytes");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("FLAREDB_MAX_SEGMENT_BYTES"), "{stderr}");
    assert!(stderr.contains("1,048,576"), "{stderr}");
}

#[test]
fn invalid_max_rows_per_segment_fails_startup() {
    let output = run_with(&[("FLAREDB_MAX_ROWS_PER_SEGMENT", "not-a-count")]);
    assert!(!output.status.success(), "server started with a bad value");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("FLAREDB_MAX_ROWS_PER_SEGMENT"), "{stderr}");
    assert!(stderr.contains("not-a-count"), "{stderr}");
}
