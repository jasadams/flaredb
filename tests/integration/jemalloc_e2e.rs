//! FLA-262: the Linux server binary allocates through jemalloc.

use std::process::Command;

/// jemalloc reads `MALLOC_CONF` when it initialises, and with `confirm_conf`
/// prints what it read. It is silent here if `malloc` is glibc's.
#[test]
fn server_binary_malloc_is_jemalloc() {
    let output = Command::new(env!("CARGO_BIN_EXE_rust-olap"))
        .arg("--help")
        .env("MALLOC_CONF", "confirm_conf:true")
        .output()
        .expect("run the server binary");
    assert!(output.status.success(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("<jemalloc>: malloc_conf"),
        "jemalloc did not report its configuration: {stderr}"
    );
}
