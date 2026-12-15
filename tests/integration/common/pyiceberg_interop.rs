//! Shared PyIceberg tooling for the container-backed Iceberg interoperability
//! tests (`iceberg_interop_e2e` and `iceberg_position_delete_spike`).
//!
//! Include it with
//! `#[path = "common/pyiceberg_interop.rs"] mod pyiceberg_interop;` **after**
//! declaring `iceberg_rest_stack` (this module uses
//! `crate::common::iceberg_rest_stack::IcebergRestStack`). Do not include it from
//! `tests/integration/common/mod.rs`: every non-container test crate compiles that module
//! and must not pull testcontainers or the interpreter gate in.
//!
//! The pinned versions are the single gate for every test that reads through
//! PyIceberg; keep them in step with
//! `scripts/iceberg-interop/{requirements,constraints}.txt`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use tokio::io::AsyncReadExt as _;

use crate::common::iceberg_rest_stack::IcebergRestStack;

/// The exact interpreter versions the tests require.
pub const PYICEBERG_VERSION: &str = "0.12.0";
pub const PYARROW_VERSION: &str = "26.0.1";
/// A stalled catalog must fail the test, not hang CI.
pub const PYICEBERG_TIMEOUT: Duration = Duration::from_secs(120);
/// The setup command every tooling failure names.
pub const SETUP_COMMAND: &str = "run scripts/iceberg-interop/setup-venv.sh";

/// The pinned PyIceberg interpreter, from `FLAREDB_ICEBERG_INTEROP_PYTHON`, the
/// venv named by `FLAREDB_ICEBERG_INTEROP_VENV`, or the venv
/// `scripts/iceberg-interop/setup-venv.sh` creates.
pub fn interop_python() -> PathBuf {
    if let Some(python) = std::env::var_os("FLAREDB_ICEBERG_INTEROP_PYTHON") {
        return PathBuf::from(python);
    }
    if let Some(venv) = std::env::var_os("FLAREDB_ICEBERG_INTEROP_VENV") {
        return PathBuf::from(venv).join("bin/python");
    }
    let cache = std::env::var_os("XDG_CACHE_HOME").map_or_else(
        || PathBuf::from(std::env::var_os("HOME").expect("HOME is set")).join(".cache"),
        PathBuf::from,
    );
    cache.join("flaredb/iceberg-interop-venv/bin/python")
}

/// Fail the test, never skip: a missing test tool must not hide the interop
/// check from a local full-suite run or a review.
fn fail_missing_tool(message: &str) -> ! {
    panic!("Iceberg interop test cannot run: {message}");
}

/// The pinned PyIceberg interpreter with the exact pinned versions; fails the
/// test otherwise.
pub fn require_pyiceberg() -> PathBuf {
    let python = interop_python();
    let output = std::process::Command::new(&python)
        .args([
            "-c",
            "import pyiceberg, pyarrow; \
             print(pyiceberg.__version__); print(pyarrow.__version__)",
        ])
        .output();
    let Ok(output) = output else {
        fail_missing_tool(&format!(
            "PyIceberg is not installed for `{}`; {SETUP_COMMAND} (or set \
             FLAREDB_ICEBERG_INTEROP_PYTHON)",
            python.display()
        ));
    };
    let versions = String::from_utf8_lossy(&output.stdout);
    let mut lines = versions.lines();
    let pyiceberg = lines.next().unwrap_or("<missing>").trim();
    let pyarrow = lines.next().unwrap_or("<missing>").trim();
    if !output.status.success() || pyiceberg != PYICEBERG_VERSION || pyarrow != PYARROW_VERSION {
        fail_missing_tool(&format!(
            "`{}` has PyIceberg {pyiceberg} / pyarrow {pyarrow}, but the tests require \
             PyIceberg {PYICEBERG_VERSION} / pyarrow {PYARROW_VERSION}; {SETUP_COMMAND}",
            python.display()
        ));
    }
    python
}

pub async fn require_stack(test: &str) -> IcebergRestStack {
    IcebergRestStack::start(test).await.unwrap_or_else(|error| {
        fail_missing_tool(&format!(
            "could not start the REST catalog and MinIO (container runtime or image pull \
             failure): {error:#}. Start Docker or podman; docs/ICEBERG.md has the podman settings"
        ))
    })
}

#[derive(Debug, Deserialize)]
#[allow(dead_code, reason = "only some interop tests read the schema fields")]
pub struct PyIcebergRead {
    pub schema: Vec<PyIcebergField>,
    pub arrow_schema: Vec<PyArrowField>,
    pub rows: Vec<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code, reason = "only some interop tests read the schema fields")]
pub struct PyArrowField {
    pub name: String,
    #[serde(rename = "type")]
    pub field_type: String,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code, reason = "only some interop tests read the schema fields")]
pub struct PyIcebergField {
    pub name: String,
    #[serde(rename = "type")]
    pub field_type: String,
    pub required: bool,
}

/// `scripts/iceberg-interop/pyiceberg_interop.py <subcommand> ...` through the
/// pinned interpreter, parsed as JSON. The child is killed after
/// [`PYICEBERG_TIMEOUT`]; a failure or timeout names the subcommand.
pub async fn run_pyiceberg(python: &Path, subcommand: &str, args: &[String]) -> serde_json::Value {
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/iceberg-interop/pyiceberg_interop.py");
    let mut child = tokio::process::Command::new(python)
        .arg(&script)
        .arg(subcommand)
        .args(args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap_or_else(|error| panic!("spawn {} {subcommand}: {error}", script.display()));
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let stdout_task = tokio::spawn(async move {
        let mut buffer = Vec::new();
        let _ = stdout.read_to_end(&mut buffer).await;
        buffer
    });
    let stderr_task = tokio::spawn(async move {
        let mut buffer = Vec::new();
        let _ = stderr.read_to_end(&mut buffer).await;
        buffer
    });
    let status = match tokio::time::timeout(PYICEBERG_TIMEOUT, child.wait()).await {
        Ok(status) => status.expect("wait for the PyIceberg child"),
        Err(_) => {
            let _ = child.start_kill();
            let _ = child.wait().await;
            let stderr = stderr_task.await.expect("stderr reader");
            panic!(
                "PyIceberg {subcommand} did not finish within {}s (child killed); stderr:\n{}",
                PYICEBERG_TIMEOUT.as_secs(),
                String::from_utf8_lossy(&stderr)
            );
        }
    };
    let stdout = stdout_task.await.expect("stdout reader");
    let stderr = stderr_task.await.expect("stderr reader");
    assert!(
        status.success(),
        "PyIceberg {subcommand} failed with {status}\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&stdout),
        String::from_utf8_lossy(&stderr),
    );
    serde_json::from_slice(&stdout).unwrap_or_else(|error| {
        panic!(
            "PyIceberg {subcommand} did not print JSON: {error}\nstdout:\n{}",
            String::from_utf8_lossy(&stdout)
        )
    })
}

pub async fn pyiceberg_read(python: &Path, stack: &IcebergRestStack, table: &str) -> PyIcebergRead {
    let value = run_pyiceberg(python, "read", &pyiceberg_args(stack, table)).await;
    serde_json::from_value(value).expect("PyIceberg read JSON shape")
}

/// `--` arguments for the PyIceberg helper; `table` is a full
/// `namespace.table` identifier.
pub fn pyiceberg_args(stack: &IcebergRestStack, table: &str) -> Vec<String> {
    vec![
        "--uri".to_owned(),
        stack.rest_uri.clone(),
        "--warehouse".to_owned(),
        stack.warehouse(),
        "--s3-endpoint".to_owned(),
        stack.object_store.endpoint.clone(),
        "--s3-access-key".to_owned(),
        stack.object_store.access_key_id.clone(),
        "--s3-secret-key".to_owned(),
        stack.object_store.secret_access_key.clone(),
        "--s3-region".to_owned(),
        stack.object_store.region.clone(),
        "--table".to_owned(),
        table.to_owned(),
    ]
}
