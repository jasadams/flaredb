//! Bounded Linux memory discovery. Accessible ancestor ceilings are shared, not exclusive capacity.
use std::{
    fmt,
    fs::File,
    io::{self, Read},
    path::{Component, Path, PathBuf},
};

const PROC_BYTES: usize = 262_144;
const VALUE_BYTES: usize = 4096;
const MAX_ENTRIES: usize = 4096;
const MAX_DEPTH: usize = 256;

/// An injected read must return at most `max_bytes`, or report `Oversized`.
pub trait ObservationFs {
    fn read(&self, path: &Path, max_bytes: usize) -> Result<Vec<u8>, ObservationError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationError {
    Missing,
    Unreadable,
    Oversized,
}
impl fmt::Display for ObservationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for ObservationError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    Absent,
    Unlimited {
        path: PathBuf,
    },
    Finite {
        path: PathBuf,
        bytes: usize,
    },
    /// Ancestors outside this accessible mount cannot be inspected.
    /// `hidden_ancestors` is conservatively true: namespace identity is unknown,
    /// including when both visible membership and mount root are `/`.
    HierarchyScope {
        mount: PathBuf,
        root: PathBuf,
        hidden_ancestors: bool,
    },
    Unsupported,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Detection {
    pub host_bytes: Option<usize>,
    pub cgroup_bytes: Option<usize>,
    pub observations: Vec<Observation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DetectionError {
    Observation {
        path: PathBuf,
        kind: ObservationError,
    },
    Malformed {
        path: PathBuf,
    },
    Containment {
        membership: PathBuf,
        root: PathBuf,
    },
}
impl fmt::Display for DetectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "memory discovery: {self:?}")
    }
}
impl std::error::Error for DetectionError {}

struct SystemFs;
impl ObservationFs for SystemFs {
    fn read(&self, path: &Path, max_bytes: usize) -> Result<Vec<u8>, ObservationError> {
        let map = |error: io::Error| {
            if error.kind() == io::ErrorKind::NotFound {
                ObservationError::Missing
            } else {
                ObservationError::Unreadable
            }
        };
        let file = File::open(path).map_err(map)?;
        let mut bytes = Vec::new();
        file.take((max_bytes + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(map)?;
        if bytes.len() > max_bytes {
            Err(ObservationError::Oversized)
        } else {
            Ok(bytes)
        }
    }
}

/// Detects known ceilings; callers must supply an envelope if all sources are unknown.
pub fn detect_system() -> Result<Detection, DetectionError> {
    if cfg!(target_os = "linux") {
        detect_linux(&SystemFs)
    } else {
        Ok(unsupported())
    }
}

/// Unknown platforms have no discovered hard ceiling.
#[must_use]
pub fn unsupported() -> Detection {
    Detection {
        host_bytes: None,
        cgroup_bytes: None,
        observations: vec![Observation::Unsupported],
    }
}

fn read_text(fs: &impl ObservationFs, path: &Path, max: usize) -> Result<String, DetectionError> {
    let bytes = fs
        .read(path, max)
        .map_err(|kind| DetectionError::Observation {
            path: path.into(),
            kind,
        })?;
    if bytes.len() > max {
        return Err(DetectionError::Observation {
            path: path.into(),
            kind: ObservationError::Oversized,
        });
    }
    let text = String::from_utf8(bytes).map_err(|_| malformed(path))?;
    if text.lines().count() > MAX_ENTRIES {
        return Err(DetectionError::Observation {
            path: path.into(),
            kind: ObservationError::Oversized,
        });
    }
    Ok(text)
}
fn malformed(path: &Path) -> DetectionError {
    DetectionError::Malformed { path: path.into() }
}
fn valid_path(path: &Path) -> bool {
    path.is_absolute()
        && path
            .components()
            .all(|part| matches!(part, Component::RootDir | Component::Normal(_)))
}
fn unescape(value: &str, source: &Path) -> Result<PathBuf, DetectionError> {
    let mut bytes = Vec::with_capacity(value.len());
    let mut input = value.bytes();
    while let Some(byte) = input.next() {
        if byte == b'\\' {
            let digits: Vec<_> = input.by_ref().take(3).collect();
            let decoded = match digits.as_slice() {
                b"040" => b' ',
                b"011" => b'\t',
                b"012" => b'\n',
                b"134" => b'\\',
                _ => return Err(malformed(source)),
            };
            bytes.push(decoded);
        } else {
            bytes.push(byte);
        }
    }
    let path = PathBuf::from(String::from_utf8(bytes).map_err(|_| malformed(source))?);
    if !valid_path(&path) {
        return Err(malformed(source));
    }
    Ok(path)
}

#[derive(Clone)]
struct Mount {
    root: PathBuf,
    point: PathBuf,
    v2: bool,
}
fn mounts(text: &str, source: &Path) -> Result<Vec<Mount>, DetectionError> {
    let mut result = Vec::new();
    for line in text.lines() {
        let (before, after) = line.split_once(" - ").ok_or_else(|| malformed(source))?;
        let fields: Vec<_> = before.split_whitespace().collect();
        let tail: Vec<_> = after.split_whitespace().collect();
        if fields.len() < 6 || tail.len() < 3 {
            return Err(malformed(source));
        }
        let v2 = tail[0] == "cgroup2";
        let memory = tail[0] == "cgroup" && tail[2].split(',').any(|part| part == "memory");
        if v2 || memory {
            result.push(Mount {
                root: unescape(fields[3], source)?,
                point: unescape(fields[4], source)?,
                v2,
            });
        }
    }
    Ok(result)
}
fn memberships(text: &str, source: &Path) -> Result<Vec<(bool, PathBuf)>, DetectionError> {
    let mut result = Vec::new();
    for line in text.lines() {
        let mut fields = line.splitn(3, ':');
        let id = fields.next().ok_or_else(|| malformed(source))?;
        let controllers = fields.next().ok_or_else(|| malformed(source))?;
        let path = PathBuf::from(fields.next().ok_or_else(|| malformed(source))?);
        if id.parse::<usize>().is_err() || !valid_path(&path) {
            return Err(malformed(source));
        }
        let v2 = id == "0" && controllers.is_empty();
        if v2 || controllers.split(',').any(|part| part == "memory") {
            result.push((v2, path));
        }
    }
    Ok(result)
}
fn host(text: &str, source: &Path) -> Result<Option<usize>, DetectionError> {
    for line in text.lines() {
        if let Some(value) = line.strip_prefix("MemTotal:") {
            let mut parts = value.split_whitespace();
            let value = parts
                .next()
                .and_then(|v| v.parse::<usize>().ok())
                .ok_or_else(|| malformed(source))?;
            if parts.next() != Some("kB") || parts.next().is_some() {
                return Err(malformed(source));
            }
            return value
                .checked_mul(1024)
                .filter(|v| *v > 0)
                .map(Some)
                .ok_or_else(|| malformed(source));
        }
    }
    Ok(None)
}

// Missing limit files are legitimate only when bounded kernel controller metadata
// proves memory was not enabled. Missing or unreadable metadata cannot prove absence.
fn memory_controller(fs: &impl ObservationFs, path: &Path) -> Result<bool, DetectionError> {
    let text = read_text(fs, path, VALUE_BYTES)?;
    let mut memory = false;
    for controller in text.split_whitespace() {
        if !controller
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        {
            return Err(malformed(path));
        }
        memory |= controller == "memory";
    }
    Ok(memory)
}

fn v2_memory_absent(fs: &impl ObservationFs, current: &Path) -> Result<bool, DetectionError> {
    let available = memory_controller(fs, &current.join("cgroup.controllers"))?;
    if available {
        return Ok(false);
    }
    let parent = current.parent().ok_or_else(|| malformed(current))?;
    let enabled = memory_controller(fs, &parent.join("cgroup.subtree_control"))?;
    Ok(!enabled)
}

fn hierarchy(
    fs: &impl ObservationFs,
    mount: &Mount,
    membership: &Path,
    detection: &mut Detection,
) -> Result<bool, DetectionError> {
    let relative =
        membership
            .strip_prefix(&mount.root)
            .map_err(|_| DetectionError::Containment {
                membership: membership.into(),
                root: mount.root.clone(),
            })?;
    let mut current = mount.point.join(relative);
    if current.components().count() > MAX_DEPTH {
        return Err(DetectionError::Observation {
            path: current,
            kind: ObservationError::Oversized,
        });
    }
    let filename = if mount.v2 {
        "memory.max"
    } else {
        "memory.limit_in_bytes"
    };
    let mut found = false;
    loop {
        let path = current.join(filename);
        match read_text(fs, &path, VALUE_BYTES) {
            Ok(text) => {
                found = true;
                let value = text.trim();
                let limit = if mount.v2 && value == "max" {
                    None
                } else {
                    let number = value.parse::<u64>().map_err(|_| malformed(&path))?;
                    if !mount.v2 && number >= 0x7fff_ffff_ffff_f000 {
                        None
                    } else {
                        Some(usize::try_from(number).map_err(|_| malformed(&path))?)
                    }
                };
                if let Some(bytes) = limit {
                    detection.cgroup_bytes = Some(
                        detection
                            .cgroup_bytes
                            .map_or(bytes, |previous| previous.min(bytes)),
                    );
                    detection
                        .observations
                        .push(Observation::Finite { path, bytes });
                } else {
                    detection.observations.push(Observation::Unlimited { path });
                }
            }
            Err(DetectionError::Observation {
                kind: ObservationError::Missing,
                ..
            }) if current == mount.point => {}
            Err(DetectionError::Observation {
                kind: ObservationError::Missing,
                ..
            }) if mount.v2 && v2_memory_absent(fs, &current)? => {}
            Err(error) => return Err(error),
        }
        if current == mount.point {
            break;
        }
        if !current.pop() || !current.starts_with(&mount.point) {
            return Err(DetectionError::Containment {
                membership: membership.into(),
                root: mount.root.clone(),
            });
        }
    }
    detection.observations.push(Observation::HierarchyScope {
        mount: mount.point.clone(),
        root: mount.root.clone(),
        hidden_ancestors: true,
    });
    Ok(found)
}

/// Reads bounded proc observations and every accessible memory-controller ancestor.
/// Relevant unreadable or malformed controller files are errors, even if host RAM is known.
pub fn detect_linux(fs: &impl ObservationFs) -> Result<Detection, DetectionError> {
    let cgroup = Path::new("/proc/self/cgroup");
    let mountinfo = Path::new("/proc/self/mountinfo");
    let meminfo = Path::new("/proc/meminfo");
    let members = memberships(&read_text(fs, cgroup, PROC_BYTES)?, cgroup)?;
    let mounts = mounts(&read_text(fs, mountinfo, PROC_BYTES)?, mountinfo)?;
    let mut result = Detection {
        host_bytes: host(&read_text(fs, meminfo, PROC_BYTES)?, meminfo)?,
        cgroup_bytes: None,
        observations: Vec::new(),
    };
    let mut found = false;
    // A controller attached to v1 is unavailable in the unified hierarchy.
    let memory_on_v1 = members.iter().any(|(v2, _)| !v2);
    for (v2, member) in &members {
        if *v2 && memory_on_v1 {
            continue;
        }
        let matching: Vec<_> = mounts.iter().filter(|mount| mount.v2 == *v2).collect();
        let applicable: Vec<_> = matching
            .iter()
            .filter(|mount| member.starts_with(&mount.root))
            .collect();
        if applicable.is_empty() && !matching.is_empty() {
            return Err(DetectionError::Containment {
                membership: member.clone(),
                root: matching[0].root.clone(),
            });
        }
        for mount in applicable {
            found |= hierarchy(fs, mount, member, &mut result)?;
        }
    }
    if !found {
        result.observations.push(Observation::Absent);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    struct Fixture(BTreeMap<PathBuf, Result<Vec<u8>, ObservationError>>);
    impl ObservationFs for Fixture {
        fn read(&self, path: &Path, max: usize) -> Result<Vec<u8>, ObservationError> {
            let value = self
                .0
                .get(path)
                .cloned()
                .unwrap_or(Err(ObservationError::Missing))?;
            if value.len() > max {
                Err(ObservationError::Oversized)
            } else {
                Ok(value)
            }
        }
    }
    impl Fixture {
        fn new(member: &str, mounts: &str) -> Self {
            let mut fixture = Self(BTreeMap::new());
            fixture.set("/proc/self/cgroup", member);
            fixture.set("/proc/self/mountinfo", mounts);
            fixture.set("/proc/meminfo", "MemTotal: 1 kB\n");
            fixture
        }
        fn set(&mut self, path: &str, value: &str) {
            self.0.insert(path.into(), Ok(value.as_bytes().to_vec()));
        }
    }
    const V2: &str = "1 0 0:1 / /cg rw - cgroup2 cgroup rw\n";
    #[test]
    fn nested_and_unlimited_v2() {
        let mut fs = Fixture::new("0::/parent/child\n", V2);
        fs.set("/cg/parent/child/memory.max", "900");
        fs.set("/cg/parent/memory.max", "512");
        assert_eq!(detect_linux(&fs).unwrap().cgroup_bytes, Some(512));
        fs.set("/cg/parent/child/memory.max", "max");
        let result = detect_linux(&fs).unwrap();
        assert_eq!(result.cgroup_bytes, Some(512));
        assert_eq!(result.host_bytes, Some(1024));
        assert!(
            result
                .observations
                .iter()
                .any(|value| matches!(value, Observation::Unlimited { .. }))
        );
    }
    #[test]
    fn escaped_and_namespaced_mount() {
        let mut fs = Fixture::new(
            "0::/tenant/child\n",
            "1 0 0:1 /tenant /cg\\040space rw - cgroup2 cgroup rw\n",
        );
        fs.set("/cg space/child/memory.max", "128");
        fs.set("/cg space/memory.max", "64");
        let result = detect_linux(&fs).unwrap();
        assert_eq!(result.cgroup_bytes, Some(64));
        assert!(result.observations.iter().any(|value| matches!(
            value,
            Observation::HierarchyScope {
                hidden_ancestors: true,
                ..
            }
        )));
        fs.set("/proc/self/cgroup", "0::/\n");
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Containment { .. })
        ));
        let mut namespace = Fixture::new("0::/\n", V2);
        namespace.set("/cg/memory.max", "64");
        let detection = detect_linux(&namespace).unwrap();
        assert_eq!(detection.cgroup_bytes, Some(64));
        assert!(detection.observations.iter().any(|value| matches!(
            value,
            Observation::HierarchyScope {
                hidden_ancestors: true,
                ..
            }
        )));
    }
    #[test]
    fn v1_and_hybrid_memory_controller() {
        let mounts =
            "1 0 0:1 / /v1 rw - cgroup cgroup rw,memory\n2 0 0:2 / /v2 rw - cgroup2 cgroup rw\n";
        let mut fs = Fixture::new("3:cpu,memory:/child\n0::/unrelated\n", mounts);
        fs.set("/v1/child/memory.limit_in_bytes", "9223372036854771712");
        fs.set("/v1/memory.limit_in_bytes", "256");
        assert_eq!(detect_linux(&fs).unwrap().cgroup_bytes, Some(256));
        fs.set("/v1/memory.limit_in_bytes", "9223372036854771712");
        assert_eq!(detect_linux(&fs).unwrap().cgroup_bytes, None);
    }
    #[test]
    fn controller_absent_and_relevant_missing() {
        let fs = Fixture::new("0::/\n", V2);
        assert_eq!(
            detect_linux(&fs).unwrap().observations,
            vec![
                Observation::HierarchyScope {
                    mount: "/cg".into(),
                    root: "/".into(),
                    hidden_ancestors: true
                },
                Observation::Absent
            ]
        );
        let mut fs = Fixture::new("0::/child\n", V2);
        fs.set("/cg/child/cgroup.controllers", "cpu io");
        fs.set("/cg/cgroup.subtree_control", "cpu");
        assert_eq!(detect_linux(&fs).unwrap().cgroup_bytes, None);
        assert!(
            detect_linux(&fs)
                .unwrap()
                .observations
                .contains(&Observation::Absent)
        );
        fs.set("/cg/cgroup.subtree_control", "cpu memory");
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Observation {
                kind: ObservationError::Missing,
                ..
            })
        ));
    }
    #[test]
    fn absent_child_retains_ancestor_ceiling_and_metadata_errors() {
        let mut fs = Fixture::new("0::/parent/child\n", V2);
        fs.set("/cg/parent/child/cgroup.controllers", "cpu");
        fs.set("/cg/parent/cgroup.subtree_control", "cpu");
        fs.set("/cg/parent/memory.max", "128");
        assert_eq!(detect_linux(&fs).unwrap().cgroup_bytes, Some(128));
        fs.set("/cg/parent/child/cgroup.controllers", "memory");
        assert!(
            matches!(detect_linux(&fs), Err(DetectionError::Observation { path, kind: ObservationError::Missing })
            if path == Path::new("/cg/parent/child/memory.max"))
        );
        fs.set("/cg/parent/child/cgroup.controllers", "cpu");
        fs.0.insert(
            "/cg/parent/cgroup.subtree_control".into(),
            Err(ObservationError::Unreadable),
        );
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Observation {
                kind: ObservationError::Unreadable,
                ..
            })
        ));
        fs.set("/cg/parent/cgroup.subtree_control", "memory!");
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Malformed { .. })
        ));
        fs.set(
            "/cg/parent/cgroup.subtree_control",
            &"x".repeat(VALUE_BYTES + 1),
        );
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Observation {
                kind: ObservationError::Oversized,
                ..
            })
        ));
    }
    #[test]
    fn unreadable_and_malformed_limits_are_errors() {
        let mut fs = Fixture::new("0::/child\n", V2);
        fs.0.insert(
            "/cg/child/memory.max".into(),
            Err(ObservationError::Unreadable),
        );
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Observation {
                kind: ObservationError::Unreadable,
                ..
            })
        ));
        fs.set("/cg/child/memory.max", "garbage");
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Malformed { .. })
        ));
    }
    #[test]
    fn bounded_proc_and_containment() {
        let mut fs = Fixture::new("bad", V2);
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Malformed { .. })
        ));
        fs.set("/proc/self/cgroup", &"x".repeat(PROC_BYTES + 1));
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Observation {
                kind: ObservationError::Oversized,
                ..
            })
        ));
        let fs = Fixture::new(
            "0::/outside\n",
            "1 0 0:1 /tenant /cg rw - cgroup2 cgroup rw\n",
        );
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Containment { .. })
        ));
        let fs = Fixture::new("0::/../outside\n", V2);
        assert!(matches!(
            detect_linux(&fs),
            Err(DetectionError::Malformed { .. })
        ));
    }
    #[test]
    fn host_ceiling_and_unsupported_are_explicit() {
        let mut fs = Fixture::new("0::/\n", V2);
        fs.set("/cg/memory.max", "2048");
        let detection = detect_linux(&fs).unwrap();
        assert_eq!(detection.host_bytes, Some(1024));
        assert_eq!(detection.cgroup_bytes, Some(2048));
        assert_eq!(unsupported().observations, vec![Observation::Unsupported]);
    }
}
