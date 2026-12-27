//! FLA-262: the Linux server binary allocates through jemalloc.

use std::process::Command;

/// jemalloc reads `MALLOC_CONF` when it initialises, and with `confirm_conf`
/// prints what it read. It is silent here if `malloc` is glibc's.
#[test]
fn server_binary_malloc_is_jemalloc() {
    let stderr = reported_configuration("confirm_conf:true");
    assert!(
        stderr.contains("<jemalloc>: malloc_conf"),
        "jemalloc did not report its configuration: {stderr}"
    );
}

/// The build compiles `narenas:2` in; `MALLOC_CONF` is read after it and wins.
#[test]
fn server_binary_has_two_arenas_unless_malloc_conf_says_otherwise() {
    let built_in = reported_configuration("confirm_conf:true");
    assert!(built_in.contains("Set conf value: narenas:2"), "{built_in}");

    let overridden = reported_configuration("confirm_conf:true,narenas:3");
    let last = overridden.rfind("Set conf value: narenas:");
    assert!(
        last.is_some_and(|at| overridden[at..].starts_with("Set conf value: narenas:3")),
        "{overridden}"
    );
}

/// What jemalloc prints as the server binary starts with `malloc_conf`.
fn reported_configuration(malloc_conf: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_rust-olap"))
        .arg("--help")
        .env("MALLOC_CONF", malloc_conf)
        .output()
        .expect("run the server binary");
    assert!(output.status.success(), "{output:?}");
    String::from_utf8_lossy(&output.stderr).into_owned()
}
