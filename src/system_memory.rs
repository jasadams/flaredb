//! The machine's memory as this process sees it, for the default memory limit.
//!
//! On Linux a cgroup limit wins over physical memory; on macOS it is physical
//! memory. Detection either succeeds or fails with an error: there is no run
//! without a limit.

use anyhow::{Context, Result};
#[cfg(any(target_os = "linux", test))]
use std::path::{Component, Path};

/// Detected memory in bytes, and where the figure came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DetectedMemory {
    pub bytes: usize,
    pub source: &'static str,
}

/// The smallest limit set on this process's cgroup or any of its ancestors
/// (a parent's limit binds too), otherwise physical memory.
#[cfg(target_os = "linux")]
pub fn detect() -> Result<DetectedMemory> {
    let meminfo = std::fs::read_to_string("/proc/meminfo")
        .context("cannot detect memory from /proc/meminfo; specify --memory-limit")?;
    let physical = DetectedMemory {
        bytes: meminfo_total(&meminfo)?,
        source: "physical memory (/proc/meminfo)",
    };
    // A kernel without cgroups has no such file.
    let membership = read_if_present(Path::new("/proc/self/cgroup"))?.unwrap_or_default();
    let cgroup = cgroup_limit(&membership, Path::new("/sys/fs/cgroup"))?;
    // A cgroup v1 group without a limit reports a huge number, above physical.
    Ok(match cgroup {
        Some(limit) if limit.bytes < physical.bytes => limit,
        _ => physical,
    })
}

/// Physical memory, from the `hw.memsize` sysctl. It is read with the system's
/// `sysctl` tool: calling the C function directly would need FFI.
#[cfg(target_os = "macos")]
pub fn detect() -> Result<DetectedMemory> {
    const FAILED: &str = "cannot detect memory with `/usr/sbin/sysctl -n hw.memsize`; \
                          specify --memory-limit";
    let output = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .context(FAILED)?;
    anyhow::ensure!(
        output.status.success(),
        "{FAILED} (it exited with {})",
        output.status
    );
    let bytes = String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .context(FAILED)?;
    Ok(DetectedMemory {
        bytes,
        source: "physical memory (sysctl hw.memsize)",
    })
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn detect() -> Result<DetectedMemory> {
    anyhow::bail!("cannot detect memory; specify --memory-limit")
}

#[cfg(any(target_os = "linux", test))]
fn meminfo_total(meminfo: &str) -> Result<usize> {
    let kib: usize = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:")?.trim().strip_suffix("kB"))
        .and_then(|kib| kib.trim().parse().ok())
        .context("cannot detect memory: no MemTotal in /proc/meminfo; specify --memory-limit")?;
    Ok(kib * 1024)
}

/// The smallest memory limit on the cgroups named by `membership`
/// (`/proc/self/cgroup`) and their ancestors, under the cgroup mount `mount`.
/// `None` when no limit is set.
#[cfg(any(target_os = "linux", test))]
fn cgroup_limit(membership: &str, mount: &Path) -> Result<Option<DetectedMemory>> {
    let mut smallest: Option<DetectedMemory> = None;
    for line in membership.lines() {
        // `hierarchy-id:controllers:path`; cgroup v2 is `0::path`.
        let mut fields = line.splitn(3, ':');
        let (Some(id), Some(controllers), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let (root, file, source) = if id == "0" && controllers.is_empty() {
            (mount.to_path_buf(), "memory.max", "cgroup v2 memory limit")
        } else if controllers.split(',').any(|name| name == "memory") {
            (
                mount.join("memory"),
                "memory.limit_in_bytes",
                "cgroup v1 memory limit",
            )
        } else {
            continue;
        };
        // A level absent under the mount (a container that sees only its own
        // subtree) or without the file (the v2 root) sets no limit.
        let mut group = root.clone();
        let mut levels = vec![root];
        for component in Path::new(path).components() {
            if let Component::Normal(name) = component {
                group.push(name);
                levels.push(group.clone());
            }
        }
        for level in levels {
            let limit_file = level.join(file);
            let Some(contents) = read_if_present(&limit_file)? else {
                continue;
            };
            let contents = contents.trim();
            if contents == "max" {
                continue;
            }
            let bytes = contents.parse().with_context(|| {
                format!(
                    "cannot detect memory: '{}' holds '{contents}'; specify --memory-limit",
                    limit_file.display()
                )
            })?;
            if smallest.is_none_or(|found| bytes < found.bytes) {
                smallest = Some(DetectedMemory { bytes, source });
            }
        }
    }
    Ok(smallest)
}

#[cfg(any(target_os = "linux", test))]
fn read_if_present(path: &Path) -> Result<Option<String>> {
    match std::fs::read_to_string(path) {
        Ok(contents) => Ok(Some(contents)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| {
            format!(
                "cannot detect memory: reading '{}' failed; specify --memory-limit",
                path.display()
            )
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(mount: &Path, file: &str, value: &str) {
        let path = mount.join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, value).unwrap();
    }

    fn limit(membership: &str, mount: &Path) -> Option<usize> {
        cgroup_limit(membership, mount)
            .unwrap()
            .map(|found| found.bytes)
    }

    #[test]
    fn a_parent_cgroups_limit_binds_in_v2() {
        let mount = tempfile::tempdir().unwrap();
        let mount = mount.path();
        set(mount, "system.slice/memory.max", "1000\n");
        set(mount, "system.slice/flaredb.service/memory.max", "max\n");
        let membership = "0::/system.slice/flaredb.service\n";
        assert_eq!(limit(membership, mount), Some(1000));
        set(mount, "system.slice/flaredb.service/memory.max", "500\n");
        assert_eq!(limit(membership, mount), Some(500));
        assert_eq!(limit("0::/elsewhere\n", mount), None);
    }

    #[test]
    fn the_v1_memory_hierarchy_is_walked() {
        let mount = tempfile::tempdir().unwrap();
        let mount = mount.path();
        let membership = "5:cpu,cpuacct:/docker/abc\n4:memory:/docker/abc\n0::/\n";
        // A container that sees only its own subtree: the limit is at the mount.
        set(mount, "memory/memory.limit_in_bytes", "2000\n");
        assert_eq!(limit(membership, mount), Some(2000));
        set(mount, "memory/docker/abc/memory.limit_in_bytes", "1500\n");
        assert_eq!(limit(membership, mount), Some(1500));
    }

    #[test]
    fn meminfo_total_is_read_in_bytes() {
        let meminfo = "MemTotal:       16 kB\nMemFree: 1 kB\n";
        assert_eq!(meminfo_total(meminfo).unwrap(), 16 * 1024);
        assert!(meminfo_total("MemFree: 1 kB\n").is_err());
    }
}
