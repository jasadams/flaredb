// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-250 spike: measure `fjall` as the store for the upsert primary-key map.
//!
//! Open decision 4 of `docs/plans/2026-12-05-back-to-basics-design.md` moves
//! the upsert primary-key map from an in-memory `HashMap` into `fjall`, a
//! pure-Rust LSM store. FLA-251 makes the switch; this spike puts numbers on
//! what it costs first.
//!
//! # Arms, one per process
//!
//! Peak RSS is only meaningful in a fresh process: freed heap from an earlier
//! arm is not returned to the OS, so every arm (and every size) runs as its
//! own process, selected by `FLA250_ARM`:
//!
//! - **memory** — today's map exactly as `src/upsert/manager.rs` keeps it:
//!   `HashMap<u64, RecordLocation>` keyed by the manager's own
//!   [`hash_pk_bytes`] (xxh64 over the PK's LE bytes). The value is the real
//!   [`RecordLocation`] for a rebuilt map (`SegmentRef::Immutable` with an
//!   owned, per-entry `segment_id: String`, plus `doc_id`), built the way
//!   `stage_segment_index` builds it during a rebuild. Live ingestion stores
//!   `SegmentRef::Mutable(Arc)` and is cheaper per entry; this baseline is the
//!   rebuilt-from-Iceberg state that FLA-251 replaces. `HashMap::new` starts
//!   empty, like `PartitionUpsertManager::new`.
//! - **fjall-whole** — a fjall keyspace with a budget that holds the whole
//!   map: 3× the measured whole-map memtable footprint, 70% memtable (2.1× the
//!   map, enough for the map plus the update versions the workloads add) and
//!   30% block cache.
//! - **fjall-tenth** — one tenth of the whole-map budget total, split 50/50,
//!   so the workload runs in the spilled regime. `FLA250_BUDGET_TOTAL_BYTES`
//!   overrides the total with a fixed absolute budget.
//! - **fjall-tenth-manual-journal** — `fjall-tenth` opened with
//!   `manual_journal_persist(true)`: the journal is never persisted per insert,
//!   only when its buffer fills or the database closes (a disposable cache
//!   would choose this). Insert and uniform-update workloads only.
//! - **rebuild-row-by-row**, **rebuild-bulk** — rebuild of the largest size
//!   from scratch, through the normal `insert` API and through fjall's sorted
//!   bulk ingestion. The bulk path sorts the real `(key, value)` pairs itself;
//!   prepare, sort and ingest are timed separately and the memory they need is
//!   inside the sampled window. `FLA250_REBUILD_BUDGET` selects `whole` or
//!   `tenth` (default `tenth`).
//! - **`FLA250_SETTINGS`** (any fjall arm) — `no-pinning` (index and filter blocks read
//!   through the block cache instead of pinned) or `one-worker`
//!   (`worker_threads(1)`), to attribute the memory outside fjall's accounting.
//! - **sweep-25**, **sweep-50**, **sweep-75** — the spilled budget total with
//!   different memtable shares, to compare split strategies. Sweep 50/50 is the
//!   same configuration as `fjall-tenth`, which gives a run-to-run variance
//!   check.
//! - **calibrate** — measures the whole-map memtable bytes per key, so later
//!   arms can be given the same budget through
//!   `FLA250_MEMTABLE_BYTES_PER_KEY`.
//!
//! # The fjall value
//!
//! fjall cannot hold `Arc<MutableSegment>`, and this spike models the map
//! state a rebuild from Iceberg produces: every location is a sealed segment.
//! The fjall value is a fixed 40-byte encoding of the same fields as
//! [`RecordLocation`]: a length-prefixed UTF-8 `segment_id` (padded to
//! [`MAX_SEGMENT_ID_BYTES`]) and the little-endian `doc_id`. The test decodes
//! it and asserts it equals the real `RecordLocation` before measuring, and
//! reports `size_of::<RecordLocation>()` next to the encoded size, so the PR
//! can show the value is the real one and not a narrower stand-in.
//!
//! # What is measured
//!
//! Three workloads over one key space, every row a lookup plus a write (what
//! the manager does per record):
//!
//! 1. **insert** — insert of new keys, so every lookup is a pure miss.
//! 2. **update-uniform** — updates of existing keys spread uniformly over the
//!    whole key space.
//! 3. **update-recent** — 90% of updates on the newest 10% of inserted keys,
//!    the rest uniform.
//!
//! Per-row wall cost and per-row process CPU cost (from `ps -o time`, which
//! includes fjall's background flush/compaction threads) are medians over
//! batches; batch size is 100k rows at 1M keys and 1M rows at 10M/100M. Disk
//! is read from fjall after the memtable is rotated and `major_compact`
//! settles; journals are reported separately because fjall preallocates 64 MiB
//! per journal. Peak RSS is sampled from the OS (`ps -o rss`) every 250 ms as
//! growth over the arm's baseline, and fjall's own accounting (`cache_size`,
//! `write_buffer_size`) is reported next to it. Room the two do not explain is
//! reported as one "unattributed" number, not split by guess.
//!
//! # fjall configuration (what FLA-251 would use)
//!
//! One database per process (one directory), one keyspace per upsert table,
//! write-ahead log not fsynced (fjall's default per-write
//! `PersistMode::Buffer`: flush to OS buffers, no `fsync`; the
//! `fjall-tenth-manual-journal` arm compares the manual variant), memory budget split
//! between the keyspace's memtable (`max_memtable_size`) and the shared block
//! cache (`cache_size`), default block/filter/compaction policies, `lz4` data
//! block compression (fjall's default features).
//!
//! # Running it
//!
//! One process per arm, from the built test binary:
//!
//! ```text
//! FLA250_ARM=memory FLA250_SIZES=1m <test-binary> upsert_key_store_spike --ignored --nocapture
//! FLA250_ARM=fjall-whole FLA250_SIZES=1m \
//!     FLA250_MEMTABLE_BYTES_PER_KEY=<n> <test-binary> upsert_key_store_spike --ignored --nocapture
//! ```
//!
//! Build it with:
//!
//! ```text
//! lockf -k ~/.cache/build-locks/flaredb.lock scripts/dev-build cargo test \
//!     --locked --release --test integration --no-run
//! ```
//!
//! The test refuses to run without `--release`, because none of these numbers
//! are meaningful in a debug build.

use std::collections::HashMap;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use fjall::config::PinningPolicy;
use fjall::{Database, Keyspace, KeyspaceCreateOptions};
use flaredb_engine::upsert::manager::{RecordLocation, SegmentRef, hash_pk_bytes};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// fjall's resolved version, from `Cargo.lock` (lsm-tree 3.1.10 underneath).
/// Asserted against the lock file at run time so a recorded result cannot
/// silently refer to a different store.
const FJALL_VERSION: &str = "3.1.13";

/// `FLA250_SETTINGS` selects an fjall settings variant for the fjall arms, to find out which
/// setting accounts for the memory outside `cache_size` and `write_buffer_size`: `none`
/// (default), `no-pinning` or `one-worker`. (`max_write_buffer_size` is not a variant: it is
/// deprecated in fjall 3.1.13 and its value is never read.)
fn settings_variant() -> String {
    std::env::var("FLA250_SETTINGS").unwrap_or_else(|_| "none".to_owned())
}

const ARMS: [&str; 11] = [
    "calibrate",
    "memory",
    "fjall-whole",
    "fjall-tenth",
    "fjall-tenth-manual-journal",
    "rebuild-row-by-row",
    "rebuild-bulk",
    "bulk-then-workloads",
    "sweep-25",
    "sweep-50",
    "sweep-75",
];

/// Rows per sealed segment in production. Only shapes the `(segment, row)`
/// value; it has no effect on the measurement.
const SEGMENT_ROWS: u32 = 1_000_000;

/// Longest fixture segment id. Production ids are the streaming
/// `{table}__p{partition}__o{offset}` form (29 bytes in this fixture) or a
/// 26-character ULID, so 32 bytes is a realistic ceiling.
const MAX_SEGMENT_ID_BYTES: usize = 32;

/// Encoded `RecordLocation`: u32 length + id bytes + u32 doc_id.
const RECORD_VALUE_BYTES: usize = 4 + MAX_SEGMENT_ID_BYTES + 4;

/// Target number of batches for insert and each update workload. Batches are
/// clamped to [`MIN_BATCH_ROWS`]..=[`MAX_BATCH_ROWS`] so a batch is long
/// enough to time and the median has enough samples.
const PRELOAD_BATCHES: usize = 10;
const MIN_BATCH_ROWS: usize = 100_000;
const MAX_BATCH_ROWS: usize = 1_000_000;

/// Update batches per update workload.
const UPDATE_BATCHES: usize = 5;

/// Recent-key fraction for `update-recent` (90% of updates on the newest 10%).
const RECENT_UPDATE_FRACTION: f64 = 0.9;
const RECENT_KEY_FRACTION: usize = 10;

/// Keys used by the memtable-footprint calibration when it is not overridden.
const CALIBRATION_KEYS: usize = 1_000_000;

const RSS_SAMPLE_INTERVAL: Duration = Duration::from_millis(250);
const MIB: u64 = 1024 * 1024;

// ─── Key space and value ────────────────────────────────────────────────

/// Today's PK hash for row `row`: the manager hashes an `Int64` PK as its
/// little-endian bytes, so this is the identical 64-bit key.
fn pk_hash(row: u64) -> u64 {
    hash_pk_bytes(&[&(row as i64).to_le_bytes()])
}

fn pk_hashes(count: usize) -> Vec<u64> {
    (0..count as u64).map(pk_hash).collect()
}

/// Fixture segment ids, one per sealed segment, shaped like production's
/// streaming ids. The map holds one cloned `String` per entry, exactly as
/// `stage_segment_index` builds it.
fn fixture_segment_ids(count: usize) -> Vec<String> {
    let segments = count.div_ceil(SEGMENT_ROWS as usize);
    (0..segments)
        .map(|segment| format!("events__p0__o{segment:016}"))
        .collect()
}

/// The real `RecordLocation` for key index `index`, as a rebuild stages it.
fn fixture_location(segment_ids: &[String], index: usize) -> RecordLocation {
    RecordLocation {
        segment_ref: SegmentRef::Immutable {
            segment_id: segment_ids[index / SEGMENT_ROWS as usize].clone(),
        },
        doc_id: (index % SEGMENT_ROWS as usize) as u32,
    }
}

/// Encode the same fields as `RecordLocation` for the fjall value.
fn encode_record_location(location: &RecordLocation) -> [u8; RECORD_VALUE_BYTES] {
    let SegmentRef::Immutable { segment_id } = &location.segment_ref else {
        panic!("the spike models sealed locations; a mutable Arc is not persistable");
    };
    encode_record_fields(segment_id.as_bytes(), location.doc_id)
}

/// Encode `(segment_id, doc_id)` without allocating, so the fjall arm is only
/// charged for what the store does, not for building a throwaway `String` that
/// only today's struct needs.
fn encode_record_fields(segment_id: &[u8], doc_id: u32) -> [u8; RECORD_VALUE_BYTES] {
    assert!(
        segment_id.len() <= MAX_SEGMENT_ID_BYTES,
        "segment id is {MAX_SEGMENT_ID_BYTES}-byte bounded in the fjall value"
    );
    let mut value = [0_u8; RECORD_VALUE_BYTES];
    value[..4].copy_from_slice(&(segment_id.len() as u32).to_le_bytes());
    value[4..4 + segment_id.len()].copy_from_slice(segment_id);
    value[4 + MAX_SEGMENT_ID_BYTES..].copy_from_slice(&doc_id.to_le_bytes());
    value
}

/// The fjall value for key index `index`, from the fixture segment ids.
fn encode_fixture_value(segment_ids: &[String], index: usize) -> [u8; RECORD_VALUE_BYTES] {
    encode_record_fields(
        segment_ids[index / SEGMENT_ROWS as usize].as_bytes(),
        (index % SEGMENT_ROWS as usize) as u32,
    )
}

/// Decode the fjall value back into the `RecordLocation` fields.
fn decode_record_location(value: &[u8; RECORD_VALUE_BYTES]) -> (String, u32) {
    let id_len = u32::from_le_bytes(value[..4].try_into().expect("4-byte length"));
    let id_len = usize::try_from(id_len).expect("segment id length fits usize");
    assert!(id_len <= MAX_SEGMENT_ID_BYTES, "encoded id must fit");
    let segment_id = String::from_utf8(value[4..4 + id_len].to_vec()).expect("utf8 segment id");
    let doc_id = u32::from_le_bytes(
        value[4 + MAX_SEGMENT_ID_BYTES..]
            .try_into()
            .expect("4-byte doc id"),
    );
    (segment_id, doc_id)
}

/// Proves, in the process that measures, that the fjall value is the real
/// `RecordLocation` and not a narrower stand-in.
fn verify_value_matches_record_location(segment_ids: &[String], keys: usize) {
    let checks = [
        0,
        1,
        (SEGMENT_ROWS as usize - 1).min(keys - 1),
        (SEGMENT_ROWS as usize).min(keys - 1),
        keys - 1,
    ];
    for index in checks {
        let expected = fixture_location(segment_ids, index);
        let (segment_id, doc_id) = decode_record_location(&encode_record_location(&expected));
        let SegmentRef::Immutable {
            segment_id: expected_id,
        } = &expected.segment_ref
        else {
            unreachable!("fixture locations are sealed");
        };
        assert_eq!(&segment_id, expected_id, "encoded segment id must match");
        assert_eq!(doc_id, expected.doc_id, "encoded doc id must match");
    }
    report_line(&[
        ("value_check", "matches RecordLocation".to_owned()),
        (
            "today_record_location_bytes",
            std::mem::size_of::<RecordLocation>().to_string(),
        ),
        ("fjall_value_bytes", RECORD_VALUE_BYTES.to_string()),
        ("fjall_key_bytes", std::mem::size_of::<u64>().to_string()),
        (
            "fixture_segment_id_bytes",
            segment_ids
                .first()
                .map_or(0, |id| id.as_bytes().len())
                .to_string(),
        ),
    ]);
}

/// Position of the newest tenth of the key space, by insertion order.
fn recent_key_start(count: usize) -> usize {
    count - (count / RECENT_KEY_FRACTION).max(1)
}

// ─── Sizes and arm selection ──────────────────────────────────────────

/// Parses `FLA250_SIZES` (default `10m,100m`). Suffixes `k`, `m`, `g`.
fn sizes_from_env() -> Vec<usize> {
    let raw = std::env::var("FLA250_SIZES").unwrap_or_else(|_| "10m,100m".to_owned());
    let mut sizes: Vec<usize> = raw
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(|part| {
            parse_size(part).expect("FLA250_SIZES entries must be sizes like 1m or 1000000")
        })
        .collect();
    assert!(
        !sizes.is_empty(),
        "FLA250_SIZES must name at least one size"
    );
    sizes.sort_unstable();
    sizes.dedup();
    sizes
}

/// The arm this process measures. Each arm and size is measured in its own
/// process because freed heap from one arm is not returned to the OS.
fn arm_from_env() -> String {
    let arm = std::env::var("FLA250_ARM").unwrap_or_else(|_| {
        panic!("set FLA250_ARM to one of: {}", ARMS.join(", "));
    });
    assert!(
        ARMS.contains(&arm.as_str()),
        "FLA250_ARM={arm} is unknown; use one of: {}",
        ARMS.join(", ")
    );
    arm
}

fn parse_size(text: &str) -> Option<usize> {
    let lower = text.to_ascii_lowercase();
    let (digits, multiplier) = match lower.chars().last() {
        Some('k') => (&lower[..lower.len() - 1], 1_000_usize),
        Some('m') => (&lower[..lower.len() - 1], 1_000_000),
        Some('g') => (&lower[..lower.len() - 1], 1_000_000_000),
        _ => (lower.as_str(), 1),
    };
    digits.parse::<usize>().ok().map(|n| n * multiplier)
}

// ─── Peak RSS sampling ────────────────────────────────────────────────

/// Current resident set size in bytes, read from `ps` (macOS and Linux both
/// report KB).
fn current_rss_bytes() -> Option<u64> {
    let pid = std::process::id().to_string();
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let kb: u64 = String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .ok()?;
    Some(kb * 1024)
}

/// `FLA250_PROBE=1`: at a checkpoint, print what the OS says this process holds, to split
/// live allocator bytes from free-but-resident bytes. macOS: `footprint`, `vmmap -summary`
/// and `heap -s` run as subprocesses on this pid; Linux: `/proc/self/smaps_rollup` and
/// `/proc/self/status`. Lines are prefixed `probe`; output is capped.
fn probe_process(arm: &str, checkpoint: &str) {
    if std::env::var("FLA250_PROBE").is_err() {
        return;
    }
    let pid = std::process::id().to_string();
    let dump = |tool: &str, text: String, cap: usize| {
        for line in text.lines().take(cap) {
            println!("probe arm={arm} checkpoint={checkpoint} tool={tool} | {line}");
        }
    };
    if cfg!(target_os = "linux") {
        // glibc `malloc_info` (arena count, free bytes per arena), written by calling it inside
        // this process through gdb, because a Rust test cannot call it without `unsafe`.
        let xml = format!("/tmp/fla250-malloc-info-{pid}.xml");
        let call = |expr: String| ["-ex".to_owned(), expr];
        let mut args = vec!["-batch".to_owned(), "-p".to_owned(), pid.clone()];
        args.extend(call(format!("set $f = (void*)fopen(\"{xml}\", \"w\")")));
        args.extend(call("call (int)malloc_info(0, $f)".to_owned()));
        args.extend(call("call (int)fclose($f)".to_owned()));
        match std::process::Command::new("gdb").args(&args).output() {
            Ok(out) if out.status.success() => {
                let text = std::fs::read_to_string(&xml).unwrap_or_default();
                dump("malloc_info", text, 400);
                let _ = std::fs::remove_file(&xml);
            }
            Ok(out) => println!(
                "probe tool=malloc_info gdb failed: {}",
                String::from_utf8_lossy(&out.stderr)
            ),
            Err(error) => println!("probe tool=malloc_info gdb not runnable: {error}"),
        }
        for file in ["/proc/self/smaps_rollup", "/proc/self/status"] {
            if let Ok(text) = std::fs::read_to_string(file) {
                let keep: String = text
                    .lines()
                    .filter(|line| {
                        file.ends_with("rollup")
                            || line.starts_with("Vm")
                            || line.starts_with("Rss")
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                dump(file, keep, 60);
            }
        }
    } else {
        for (tool, args, cap) in [
            ("footprint", vec![pid.as_str()], 60),
            ("vmmap-summary", vec!["-summary", pid.as_str()], 80),
            ("heap-s", vec!["-s", pid.as_str()], 90),
        ] {
            let binary = tool.split('-').next().unwrap_or(tool);
            match std::process::Command::new(binary).args(&args).output() {
                Ok(out) => dump(
                    tool,
                    format!(
                        "{}{}",
                        String::from_utf8_lossy(&out.stdout),
                        String::from_utf8_lossy(&out.stderr)
                    ),
                    cap,
                ),
                Err(error) => println!("probe tool={tool} failed: {error}"),
            }
        }
    }
}

/// Cumulative process CPU seconds (user + system, all threads) from
/// `ps -o time`. Unlike a per-row wall clock this includes fjall's background
/// flush and compaction threads, so it is the figure to compare with an
/// existing ingest CPU-per-row baseline.
fn process_cpu_secs() -> Option<f64> {
    let pid = std::process::id().to_string();
    let output = std::process::Command::new("ps")
        .args(["-o", "time=", "-p", &pid])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    parse_cpu_time(String::from_utf8_lossy(&output.stdout).trim())
}

/// Parse `[[dd-]hh:]mm:ss.cc` as printed by `ps -o time`.
fn parse_cpu_time(text: &str) -> Option<f64> {
    let (days, rest) = match text.split_once('-') {
        Some((days, rest)) => (days.parse::<f64>().ok()?, rest),
        None => (0.0, text),
    };
    let parts: Vec<&str> = rest.split(':').collect();
    let (secs, rest) = match parts.split_last() {
        Some((secs, rest)) => (secs.parse::<f64>().ok()?, rest),
        None => return None,
    };
    let mins = match rest.last() {
        Some(v) => v.parse::<f64>().ok()?,
        None => 0.0,
    };
    let hours = match rest.first() {
        Some(v) if rest.len() == 2 => v.parse::<f64>().ok()?,
        _ => 0.0,
    };
    Some(days * 86_400.0 + hours * 3_600.0 + mins * 60.0 + secs)
}

/// CPU consumed since `since`, if both probes worked.
fn cpu_delta(since: Option<f64>) -> Option<f64> {
    match (since, process_cpu_secs()) {
        (Some(before), Some(after)) => Some((after - before).max(0.0)),
        _ => None,
    }
}

/// Samples process RSS on a background thread while an arm runs.
struct RssSampler {
    stop: Arc<AtomicBool>,
    peak: Arc<AtomicU64>,
    baseline: u64,
    handle: Option<thread::JoinHandle<()>>,
}

impl RssSampler {
    fn start(label: &str) -> Self {
        let baseline = current_rss_bytes().unwrap_or_else(|| {
            panic!("{label}: cannot read process RSS from ps");
        });
        let stop = Arc::new(AtomicBool::new(false));
        let peak = Arc::new(AtomicU64::new(baseline));
        let handle = thread::spawn({
            let stop = Arc::clone(&stop);
            let peak = Arc::clone(&peak);
            move || {
                while !stop.load(Ordering::Relaxed) {
                    if let Some(rss) = current_rss_bytes() {
                        peak.fetch_max(rss, Ordering::Relaxed);
                    }
                    thread::sleep(RSS_SAMPLE_INTERVAL);
                }
            }
        });
        Self {
            stop,
            peak,
            baseline,
            handle: Some(handle),
        }
    }

    fn baseline(&self) -> u64 {
        self.baseline
    }

    fn peak(&self) -> u64 {
        let sampled = self.peak.load(Ordering::Relaxed);
        current_rss_bytes().map_or(sampled, |now| sampled.max(now))
    }

    /// Growth over the arm's baseline, which is what the arm allocated.
    fn growth(&self) -> u64 {
        self.peak().saturating_sub(self.baseline)
    }

    fn stop(mut self) -> (u64, u64) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            handle.join().expect("RSS sampler thread must finish");
        }
        (self.baseline, self.peak())
    }
}

// ─── Workload timing ──────────────────────────────────────────────────

/// Per-batch timings for one workload on one arm.
#[derive(Debug, Default)]
struct Workload {
    rows: usize,
    hit_rows: usize,
    miss_rows: usize,
    batch_secs: Vec<f64>,
    per_row_ns: Vec<f64>,
    cpu_per_row_ns: Vec<f64>,
    /// Largest `Database::write_buffer_size()` seen at a batch boundary.
    write_buffer_bytes: u64,
}

impl Workload {
    fn record(&mut self, rows: usize, elapsed: Duration) {
        self.rows += rows;
        self.batch_secs.push(elapsed.as_secs_f64());
        self.per_row_ns
            .push(elapsed.as_secs_f64() * 1e9 / rows as f64);
    }

    /// Process CPU for the batch, including background flush/compaction.
    fn record_cpu(&mut self, rows: usize, cpu_secs: Option<f64>) {
        if let Some(cpu_secs) = cpu_secs {
            self.cpu_per_row_ns.push(cpu_secs * 1e9 / rows as f64);
        }
    }

    fn median_cpu_per_row_ns(&self) -> f64 {
        let mut sorted = self.cpu_per_row_ns.clone();
        sorted.sort_unstable_by(f64::total_cmp);
        let mid = sorted.len() / 2;
        if sorted.len() % 2 == 0 {
            (sorted[mid - 1] + sorted[mid]) / 2.0
        } else {
            sorted[mid]
        }
    }

    fn total_secs(&self) -> f64 {
        self.batch_secs.iter().sum()
    }

    fn median_per_row_ns(&self) -> f64 {
        let mut sorted = self.per_row_ns.clone();
        sorted.sort_unstable_by(f64::total_cmp);
        let mid = sorted.len() / 2;
        if sorted.len() % 2 == 0 {
            (sorted[mid - 1] + sorted[mid]) / 2.0
        } else {
            sorted[mid]
        }
    }

    fn p95_per_row_ns(&self) -> f64 {
        let mut sorted = self.per_row_ns.clone();
        sorted.sort_unstable_by(f64::total_cmp);
        let index = ((sorted.len() as f64) * 0.95).ceil() as usize;
        sorted[index.min(sorted.len() - 1)]
    }

    fn throughput_rows_per_sec(&self) -> f64 {
        self.rows as f64 / self.total_secs()
    }

    fn assert_clean(&self, context: &str) {
        assert!(
            self.rows > 0,
            "{context}: timed no rows, the measurement is invalid"
        );
        assert!(
            self.per_row_ns.iter().all(|ns| ns.is_finite() && *ns > 0.0),
            "{context}: every batch must take measurable time"
        );
        assert!(
            !self.cpu_per_row_ns.is_empty()
                && self
                    .cpu_per_row_ns
                    .iter()
                    .all(|ns| ns.is_finite() && *ns >= 0.0),
            "{context}: ps -o time must provide a CPU sample per batch"
        );
    }
}

// ─── Reporting ────────────────────────────────────────────────────────

fn report_line(fields: &[(&str, String)]) {
    let rendered: Vec<String> = fields
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect();
    println!("{}", rendered.join(" "));
}

fn bytes_per_key(bytes: u64, keys: usize) -> String {
    format!("{:.2}", bytes as f64 / keys as f64)
}

fn report_workload(arm: &str, keys: usize, name: &str, workload: &Workload) {
    workload.assert_clean(&format!("{arm}/{name}"));
    report_line(&[
        ("arm", arm.to_owned()),
        ("keys", keys.to_string()),
        ("workload", name.to_owned()),
        ("rows", workload.rows.to_string()),
        ("batches", workload.per_row_ns.len().to_string()),
        (
            "median_ns_per_row",
            format!("{:.0}", workload.median_per_row_ns()),
        ),
        (
            "p95_ns_per_row",
            format!("{:.0}", workload.p95_per_row_ns()),
        ),
        (
            "throughput_rows_per_sec",
            format!("{:.0}", workload.throughput_rows_per_sec()),
        ),
        (
            "median_cpu_ns_per_row",
            format!("{:.0}", workload.median_cpu_per_row_ns()),
        ),
        ("hit_rows", workload.hit_rows.to_string()),
        ("miss_rows", workload.miss_rows.to_string()),
        (
            "write_buffer_peak_bytes",
            workload.write_buffer_bytes.to_string(),
        ),
    ]);
}

fn report_rss(arm: &str, keys: usize, sampler: &RssSampler, budget_bytes: Option<u64>) {
    let mut fields: Vec<(&str, String)> = vec![
        ("arm", arm.to_owned()),
        ("keys", keys.to_string()),
        ("rss_baseline_bytes", sampler.baseline().to_string()),
        ("rss_peak_bytes", sampler.peak().to_string()),
        ("rss_growth_bytes", sampler.growth().to_string()),
        (
            "rss_growth_bytes_per_key",
            bytes_per_key(sampler.growth(), keys),
        ),
    ];
    if let Some(budget) = budget_bytes {
        fields.push(("configured_budget_bytes", budget.to_string()));
        fields.push((
            "within_configured_budget",
            (sampler.growth() <= budget).to_string(),
        ));
        fields.push((
            "outside_configured_budget_bytes",
            sampler.growth().saturating_sub(budget).to_string(),
        ));
    }
    report_line(&fields);
}

fn report_environment(base: &Path, arm: &str, sizes: &[usize]) {
    let cpu = command_output("sysctl", &["-n", "machdep.cpu.brand_string"]);
    let mem_bytes =
        command_output("sysctl", &["-n", "hw.memsize"]).and_then(|v| v.parse::<u64>().ok());
    let os_version = command_output("sw_vers", &["-productVersion"]);
    let free_bytes = command_output("df", &["-k", base.to_str().expect("utf8 base path")])
        .and_then(|out| {
            let last = out.lines().last()?.split_whitespace().collect::<Vec<_>>();
            last.get(3)?.parse::<u64>().ok().map(|kb| kb * 1024)
        });
    report_line(&[
        ("machine", cpu.unwrap_or_else(|| "unknown".to_owned())),
        (
            "memory_bytes",
            mem_bytes.map_or_else(|| "unknown".to_owned(), |v| v.to_string()),
        ),
        (
            "os",
            format!(
                "{} {}",
                std::env::consts::OS,
                os_version.unwrap_or_else(|| "unknown".to_owned())
            ),
        ),
        (
            "free_disk_bytes",
            free_bytes.map_or_else(|| "unknown".to_owned(), |v| v.to_string()),
        ),
        ("rustc", rustc_version()),
        (
            "profile",
            if cfg!(debug_assertions) {
                "debug".to_owned()
            } else {
                "release".to_owned()
            },
        ),
        ("fjall", lockfile_package_version("fjall")),
        ("lsm_tree", lockfile_package_version("lsm-tree")),
        (
            "fjall_settings",
            "default-features(lz4);wal=persist(Buffer,no-fsync);worker_threads=default".to_owned(),
        ),
        ("arm", arm.to_owned()),
        (
            "sizes",
            sizes
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(","),
        ),
        ("pid", std::process::id().to_string()),
    ]);
}

/// Resolved version of `name` from this package's `Cargo.lock`.
fn lockfile_package_version(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
    let lock = std::fs::read_to_string(&path).expect("read Cargo.lock");
    let version = lock
        .split("[[package]]")
        .find(|block| {
            block
                .lines()
                .any(|line| line.trim() == format!("name = \"{name}\""))
        })
        .and_then(|block| {
            block.lines().find_map(|line| {
                line.trim()
                    .strip_prefix("version = \"")
                    .and_then(|rest| rest.strip_suffix('"'))
            })
        });
    version.expect("package must be in Cargo.lock").to_owned()
}

fn assert_recorded_fjall_version() {
    assert_eq!(
        lockfile_package_version("fjall"),
        FJALL_VERSION,
        "the recorded measurements are for fjall {FJALL_VERSION}; Cargo.lock resolved another version"
    );
}

fn command_output(command: &str, args: &[&str]) -> Option<String> {
    let output = std::process::Command::new(command)
        .args(args)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn rustc_version() -> String {
    command_output("rustc", &["--version"]).unwrap_or_else(|| "unknown".to_owned())
}

// ─── Directories ──────────────────────────────────────────────────────

fn spike_base() -> PathBuf {
    std::env::var("FLA250_BASE").map_or_else(
        |_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/fla250-spike"),
        PathBuf::from,
    )
}

fn fresh_dir(base: &Path, name: &str) -> PathBuf {
    let dir = base.join(name);
    if dir.exists() {
        std::fs::remove_dir_all(&dir).expect("remove stale spike directory");
    }
    std::fs::create_dir_all(&dir).expect("create spike directory");
    dir
}

fn remove_dir(dir: &Path) {
    std::fs::remove_dir_all(dir).expect("remove spike directory");
}

// ─── Budgets ─────────────────────────────────────────────────────────

/// Memory budget for one fjall arm, split as the design requires.
#[derive(Debug, Clone, Copy)]
struct ArmBudget {
    memtable_bytes: u64,
    cache_bytes: u64,
}

impl ArmBudget {
    fn total_bytes(&self) -> u64 {
        self.memtable_bytes + self.cache_bytes
    }

    fn split(total_bytes: u64, memtable_share_percent: u64) -> Self {
        let memtable_bytes = round_up_mib(total_bytes.saturating_mul(memtable_share_percent) / 100);
        Self {
            memtable_bytes,
            cache_bytes: round_up_mib(total_bytes.saturating_sub(memtable_bytes).max(1)),
        }
    }
}

fn round_up_mib(bytes: u64) -> u64 {
    bytes.div_ceil(MIB).max(1) * MIB
}

/// Budget that holds the whole map. `memtable_bytes_per_key` is the fjall
/// `write_buffer_size` one key needs (measured by the rotation threshold: fjall
/// rotates at that same accounting). The total is 3× that footprint: 70% to
/// the memtable (2.1× the map, enough for the map plus the update versions
/// the workloads add, which is at most one tenth of the map per update
/// workload) and 30% to the block cache.
fn whole_budget(memtable_bytes_per_key: u64, keys: usize) -> ArmBudget {
    let need = memtable_bytes_per_key.saturating_mul(keys as u64);
    ArmBudget::split(need.saturating_mul(3), 70)
}

/// The spilled case: one tenth of the whole-map budget total, split 50/50.
/// `FLA250_BUDGET_TOTAL_BYTES` replaces the total with a fixed absolute
/// budget, which is how a fixed FLA-251 budget is tested across key counts.
fn tenth_budget(whole: ArmBudget) -> ArmBudget {
    let total = std::env::var("FLA250_BUDGET_TOTAL_BYTES")
        .ok()
        .map(|value| {
            value
                .parse::<u64>()
                .expect("FLA250_BUDGET_TOTAL_BYTES must be bytes")
        })
        .unwrap_or_else(|| whole.total_bytes() / 10);
    ArmBudget::split(total, 50)
}

fn budget_total_override() -> Option<u64> {
    std::env::var("FLA250_BUDGET_TOTAL_BYTES")
        .ok()
        .map(|value| {
            value
                .parse::<u64>()
                .expect("FLA250_BUDGET_TOTAL_BYTES must be bytes")
        })
}

/// Bytes of memtable a whole map of [`CALIBRATION_KEYS`] keys needs, measured
/// by inserting into an unbounded memtable with the real 40-byte fjall value.
fn measure_memtable_bytes_per_key(base: &Path) -> u64 {
    let dir = fresh_dir(base, "calibration");
    let db = Database::builder(&dir)
        .cache_size(MIB)
        .open()
        .expect("open calibration fjall database");
    let keyspace = db
        .keyspace(KEYSPACE_NAME, || {
            KeyspaceCreateOptions::default().max_memtable_size(u64::MAX / 2)
        })
        .expect("open calibration fjall keyspace");
    let segment_ids = fixture_segment_ids(CALIBRATION_KEYS);
    for index in 0..CALIBRATION_KEYS {
        keyspace
            .insert(
                pk_hash(index as u64).to_be_bytes(),
                encode_fixture_value(&segment_ids, index),
            )
            .expect("calibration insert");
    }
    let bytes = db.write_buffer_size();
    let sealed = keyspace.sealed_memtable_count();
    let tables = keyspace.table_count();
    drop(db);
    remove_dir(&dir);
    assert_eq!(
        (sealed, tables),
        (0, 0),
        "calibration must hold the whole map in the memtable"
    );
    let mbpk = bytes / CALIBRATION_KEYS as u64;
    report_line(&[
        ("calibration_keys", CALIBRATION_KEYS.to_string()),
        ("calibration_memtable_bytes_per_key", mbpk.to_string()),
        (
            "calibration_fjall_value_bytes",
            RECORD_VALUE_BYTES.to_string(),
        ),
    ]);
    mbpk
}

/// `FLA250_MEMTABLE_BYTES_PER_KEY`, or a fresh calibration when absent.
fn memtable_bytes_per_key(base: &Path) -> u64 {
    std::env::var("FLA250_MEMTABLE_BYTES_PER_KEY")
        .ok()
        .map(|v| {
            v.parse::<u64>()
                .expect("FLA250_MEMTABLE_BYTES_PER_KEY must be bytes per key")
        })
        .unwrap_or_else(|| {
            report_line(&[("calibration", "in-process".to_owned())]);
            measure_memtable_bytes_per_key(base)
        })
}

// ─── Today's map ────────────────────────────────────────────────────

/// The in-memory arm: today's `PartitionUpsertManager` map, with the real
/// `RecordLocation` including its owned segment-id string.
struct MemoryArm {
    map: HashMap<u64, RecordLocation>,
    segment_ids: Vec<String>,
}

impl MemoryArm {
    fn new(segment_ids: Vec<String>) -> Self {
        // `PartitionUpsertManager::new` starts empty, so this arm must too.
        Self {
            map: HashMap::new(),
            segment_ids,
        }
    }

    /// Insert of new keys: every lookup is a pure miss, then a write.
    fn preload(&mut self, keys: &[u64], batches: &[usize], workload: &mut Workload) {
        let mut offset = 0;
        for &rows in batches {
            let cpu_start = process_cpu_secs();
            let start = Instant::now();
            for index in offset..offset + rows {
                let key = keys[index];
                let existing = self.map.get(&key);
                if existing.is_some() {
                    workload.hit_rows += 1;
                } else {
                    workload.miss_rows += 1;
                }
                black_box(existing);
                self.map
                    .insert(key, fixture_location(&self.segment_ids, index));
            }
            workload.record(rows, start.elapsed());
            workload.record_cpu(rows, cpu_delta(cpu_start));
            offset += rows;
        }
        assert_eq!(
            workload.hit_rows, 0,
            "insert workload must be pure misses, so its keys must be new"
        );
    }

    /// Updates: lookup must find the key, then the write replaces it.
    fn update(&mut self, keys: &[u64], targets: &[Vec<usize>], workload: &mut Workload) {
        for batch in targets {
            let cpu_start = process_cpu_secs();
            let start = Instant::now();
            for &index in batch {
                let key = keys[index];
                let existing = self.map.get(&key);
                if existing.is_some() {
                    workload.hit_rows += 1;
                } else {
                    workload.miss_rows += 1;
                }
                black_box(existing);
                self.map
                    .insert(key, fixture_location(&self.segment_ids, index));
            }
            workload.record(batch.len(), start.elapsed());
            workload.record_cpu(batch.len(), cpu_delta(cpu_start));
        }
        assert_eq!(
            workload.miss_rows, 0,
            "update workload must only touch keys the preload inserted"
        );
    }
}

// ─── fjall arm ──────────────────────────────────────────────────────

const KEYSPACE_NAME: &str = "upsert_pk";

/// One fjall database with the upsert keyspace open.
struct FjallArm {
    dir: PathBuf,
    db: Database,
    keyspace: Keyspace,
    segment_ids: Vec<String>,
    write_buffer_peak: u64,
}

impl FjallArm {
    fn open(
        dir: PathBuf,
        budget: ArmBudget,
        segment_ids: Vec<String>,
        manual_journal: bool,
    ) -> Self {
        let variant = settings_variant();
        let mut builder = Database::builder(&dir).cache_size(budget.cache_bytes);
        match variant.as_str() {
            "none" | "no-pinning" => {}
            "one-worker" => builder = builder.worker_threads(1),
            other => panic!("FLA250_SETTINGS={other} must be none, no-pinning or one-worker"),
        }
        report_line(&[("fjall_settings_variant", variant.clone())]);
        let db = builder.open().expect("open fjall database");
        let keyspace = db
            .keyspace(KEYSPACE_NAME, || {
                let mut options =
                    KeyspaceCreateOptions::default().max_memtable_size(budget.memtable_bytes);
                if variant == "no-pinning" {
                    // Index and filter blocks are then read through the block cache, inside
                    // `cache_size`, instead of staying resident per table.
                    options = options
                        .filter_block_pinning_policy(PinningPolicy::disabled())
                        .index_block_pinning_policy(PinningPolicy::disabled());
                }
                if manual_journal {
                    options.manual_journal_persist(true)
                } else {
                    options
                }
            })
            .expect("open fjall keyspace");
        Self {
            dir,
            db,
            keyspace,
            segment_ids,
            write_buffer_peak: 0,
        }
    }

    fn note_write_buffer(&mut self, workload: &mut Workload) {
        let size = self.db.write_buffer_size();
        self.write_buffer_peak = self.write_buffer_peak.max(size);
        workload.write_buffer_bytes = workload.write_buffer_bytes.max(size);
    }

    /// Insert of new keys: lookup is a pure miss, then the write.
    fn preload(&mut self, keys: &[u64], batches: &[usize], workload: &mut Workload) {
        let mut offset = 0;
        for &rows in batches {
            let cpu_start = process_cpu_secs();
            let start = Instant::now();
            for index in offset..offset + rows {
                let key = keys[index].to_be_bytes();
                let existing = self.keyspace.get(key).expect("fjall lookup");
                if existing.is_some() {
                    workload.hit_rows += 1;
                } else {
                    workload.miss_rows += 1;
                }
                black_box(existing);
                let value = encode_fixture_value(&self.segment_ids, index);
                self.keyspace.insert(key, value).expect("fjall insert");
            }
            workload.record(rows, start.elapsed());
            workload.record_cpu(rows, cpu_delta(cpu_start));
            self.note_write_buffer(workload);
            offset += rows;
        }
        assert_eq!(
            workload.hit_rows, 0,
            "insert workload must be pure misses, so its keys must be new"
        );
    }

    /// Updates: lookup must find the key, then the write replaces it.
    fn update(&mut self, keys: &[u64], targets: &[Vec<usize>], workload: &mut Workload) {
        for batch in targets {
            let cpu_start = process_cpu_secs();
            let start = Instant::now();
            for &index in batch {
                let key = keys[index].to_be_bytes();
                let existing = self.keyspace.get(key).expect("fjall lookup");
                if existing.is_some() {
                    workload.hit_rows += 1;
                } else {
                    workload.miss_rows += 1;
                }
                black_box(existing);
                let value = encode_fixture_value(&self.segment_ids, index);
                self.keyspace.insert(key, value).expect("fjall insert");
            }
            workload.record(batch.len(), start.elapsed());
            workload.record_cpu(batch.len(), cpu_delta(cpu_start));
            self.note_write_buffer(workload);
        }
        assert_eq!(
            workload.miss_rows, 0,
            "update workload must only touch keys the preload inserted"
        );
    }

    fn table_counts(&self) -> String {
        format!(
            "sealed_memtables={} tables={} l0={}",
            self.keyspace.sealed_memtable_count(),
            self.keyspace.table_count(),
            self.keyspace.l0_table_count()
        )
    }

    /// Accounting and RSS are read at the same moment: `rss_growth_now` is the
    /// process RSS right now minus the arm's baseline, and the unattributed
    /// figure is that minus what fjall accounts for right now. The running peak
    /// is reported next to it but never subtracted from a checkpoint's
    /// accounting.
    fn report_accounting(&self, arm: &str, keys: usize, checkpoint: &str, sampler: &RssSampler) {
        let rss_growth = current_rss_bytes()
            .unwrap_or_else(|| sampler.peak())
            .saturating_sub(sampler.baseline());
        let memtable_bytes = self.db.write_buffer_size();
        let cache_bytes = self.db.cache_size();
        let cache_capacity_bytes = self.db.cache_capacity();
        let accounted = memtable_bytes.saturating_add(cache_bytes);
        report_line(&[
            ("arm", arm.to_owned()),
            ("keys", keys.to_string()),
            ("checkpoint", checkpoint.to_owned()),
            ("fjall_memtable_bytes", memtable_bytes.to_string()),
            ("fjall_cache_bytes", cache_bytes.to_string()),
            (
                "fjall_cache_capacity_bytes",
                cache_capacity_bytes.to_string(),
            ),
            ("fjall_accounted_bytes", accounted.to_string()),
            ("rss_growth_now_bytes", rss_growth.to_string()),
            ("rss_growth_peak_so_far_bytes", sampler.growth().to_string()),
            (
                "rss_outside_fjall_accounting_now_bytes",
                rss_growth.saturating_sub(accounted).to_string(),
            ),
            (
                "pinned_index_filter_note",
                "L0/L1 index+filter blocks are pinned outside cache_size and write_buffer_size"
                    .to_owned(),
            ),
        ]);
    }

    /// Rotate the memtable, wait for it to flush, run a major compaction and
    /// read the settled disk usage.
    fn settle_and_measure_disk(&self) -> (u64, u64) {
        self.keyspace
            .rotate_memtable_and_wait()
            .expect("rotate fjall memtable");
        self.keyspace
            .major_compact()
            .expect("compact fjall keyspace");
        let keyspace_bytes = self.keyspace.disk_space();
        let journal_bytes = self
            .db
            .journal_disk_space()
            .expect("read fjall journal disk space");
        (keyspace_bytes, journal_bytes)
    }

    fn take_dir(self) -> PathBuf {
        // Release the keyspace handle before the database, then the caller may
        // delete the directory.
        let FjallArm {
            dir,
            db,
            keyspace,
            segment_ids: _,
            write_buffer_peak: _,
        } = self;
        drop(keyspace);
        drop(db);
        dir
    }
}

// ─── Update targets ─────────────────────────────────────────────────

fn update_targets(
    keys: usize,
    rows_per_batch: usize,
    recent: bool,
    rng: &mut StdRng,
) -> (Vec<Vec<usize>>, usize, usize) {
    let recent_start = recent_key_start(keys);
    let mut batches = Vec::with_capacity(UPDATE_BATCHES);
    let mut recent_rows = 0;
    let mut uniform_rows = 0;
    for _ in 0..UPDATE_BATCHES {
        let mut batch = Vec::with_capacity(rows_per_batch);
        for _ in 0..rows_per_batch {
            if recent && rng.random::<f64>() < RECENT_UPDATE_FRACTION {
                recent_rows += 1;
                batch.push(rng.random_range(recent_start..keys));
            } else {
                uniform_rows += 1;
                batch.push(rng.random_range(0..keys));
            }
        }
        batches.push(batch);
    }
    (batches, recent_rows, uniform_rows)
}

fn batch_rows(count: usize) -> usize {
    (count / PRELOAD_BATCHES).clamp(MIN_BATCH_ROWS, MAX_BATCH_ROWS)
}

fn preload_batches(count: usize) -> Vec<usize> {
    let per_batch = batch_rows(count);
    let mut batches = Vec::new();
    let mut remaining = count;
    while remaining > 0 {
        let rows = remaining.min(per_batch);
        batches.push(rows);
        remaining -= rows;
    }
    batches
}

/// Update targets for the arms that update. Generated before the RSS sampler
/// starts so the harness's own vectors are not attributed to the store.
fn pregenerated_targets(count: usize) -> (Vec<Vec<usize>>, Vec<Vec<usize>>) {
    // `FLA250_UPDATE_BATCH_ROWS` shortens the update phases for profiling (default: the
    // preload batch size); a per-row median needs far fewer rows than the full phase.
    let rows_per_batch = std::env::var("FLA250_UPDATE_BATCH_ROWS").map_or_else(
        |_| batch_rows(count),
        |text| {
            text.parse()
                .expect("FLA250_UPDATE_BATCH_ROWS must be a row count")
        },
    );
    let mut rng = StdRng::seed_from_u64(0xF1A_250);
    let (uniform, _, _) = update_targets(count, rows_per_batch, false, &mut rng);
    let (recent, recent_rows, uniform_rows) = update_targets(count, rows_per_batch, true, &mut rng);
    report_line(&[
        ("update_batch_rows", rows_per_batch.to_string()),
        ("update_targets_recent", recent_rows.to_string()),
        ("update_targets_uniform", uniform_rows.to_string()),
    ]);
    (uniform, recent)
}

// ─── Arms ───────────────────────────────────────────────────────────

fn run_memory_arm(keys: &[u64], segment_ids: Vec<String>) {
    let count = keys.len();
    let (uniform, recent) = pregenerated_targets(count);
    let sampler = RssSampler::start("memory");
    let mut arm = MemoryArm::new(segment_ids);
    let batches = preload_batches(count);
    let mut insert = Workload::default();
    arm.preload(keys, &batches, &mut insert);
    report_workload("memory", count, "insert", &insert);
    report_rss("memory", count, &sampler, None);

    let mut update_uniform = Workload::default();
    arm.update(keys, &uniform, &mut update_uniform);
    report_workload("memory", count, "update-uniform", &update_uniform);
    let mut update_recent = Workload::default();
    arm.update(keys, &recent, &mut update_recent);
    report_workload("memory", count, "update-recent", &update_recent);
    let (baseline, peak) = sampler.stop();
    report_line(&[
        ("arm", "memory".to_owned()),
        ("keys", count.to_string()),
        ("rss_baseline_bytes", baseline.to_string()),
        ("rss_peak_bytes", peak.to_string()),
        (
            "rss_growth_bytes",
            peak.saturating_sub(baseline).to_string(),
        ),
        (
            "rss_growth_bytes_per_key",
            bytes_per_key(peak.saturating_sub(baseline), count),
        ),
    ]);
}

fn run_fjall_arm(
    base: &Path,
    arm_name: &str,
    keys: &[u64],
    budget: ArmBudget,
    segment_ids: Vec<String>,
    manual_journal: bool,
    include_recent_workload: bool,
) {
    let count = keys.len();
    let dir = fresh_dir(base, arm_name);
    let (uniform, recent) = pregenerated_targets(count);
    let sampler = RssSampler::start(arm_name);
    let mut arm = FjallArm::open(dir, budget, segment_ids, manual_journal);
    report_line(&[
        ("arm", arm_name.to_owned()),
        ("keys", count.to_string()),
        (
            "journal_mode",
            if manual_journal {
                "manual (persist only on buffer fill or close)".to_owned()
            } else {
                "per-write PersistMode::Buffer (no fsync)".to_owned()
            },
        ),
    ]);
    let batches = preload_batches(count);
    let mut insert = Workload::default();
    arm.preload(keys, &batches, &mut insert);
    report_workload(arm_name, count, "insert", &insert);
    report_line(&[
        ("arm", arm_name.to_owned()),
        ("keys", count.to_string()),
        ("after_preload", arm.table_counts()),
        ("memtable_peak_bytes", arm.write_buffer_peak.to_string()),
    ]);
    report_rss(arm_name, count, &sampler, Some(budget.total_bytes()));
    arm.report_accounting(arm_name, count, "after_preload", &sampler);
    probe_process(arm_name, "after_preload");

    let mut update_uniform = Workload::default();
    arm.update(keys, &uniform, &mut update_uniform);
    report_workload(arm_name, count, "update-uniform", &update_uniform);
    if include_recent_workload {
        let mut update_recent = Workload::default();
        arm.update(keys, &recent, &mut update_recent);
        report_workload(arm_name, count, "update-recent", &update_recent);
    }
    report_rss(arm_name, count, &sampler, Some(budget.total_bytes()));
    arm.report_accounting(arm_name, count, "after_updates", &sampler);
    probe_process(arm_name, "after_updates");

    let (keyspace_bytes, journal_bytes) = arm.settle_and_measure_disk();
    arm.report_accounting(arm_name, count, "after_compaction", &sampler);
    let (baseline, peak) = sampler.stop();
    let dir = arm.take_dir();
    remove_dir(&dir);
    report_line(&[
        ("arm", arm_name.to_owned()),
        ("keys", count.to_string()),
        ("rss_baseline_bytes", baseline.to_string()),
        ("rss_peak_bytes", peak.to_string()),
        (
            "rss_growth_bytes",
            peak.saturating_sub(baseline).to_string(),
        ),
        (
            "rss_growth_bytes_per_key",
            bytes_per_key(peak.saturating_sub(baseline), count),
        ),
        ("configured_budget_bytes", budget.total_bytes().to_string()),
        (
            "configured_memtable_bytes",
            budget.memtable_bytes.to_string(),
        ),
        ("configured_cache_bytes", budget.cache_bytes.to_string()),
        (
            "within_configured_budget",
            (peak.saturating_sub(baseline) <= budget.total_bytes()).to_string(),
        ),
        (
            "outside_configured_budget_bytes",
            peak.saturating_sub(baseline)
                .saturating_sub(budget.total_bytes())
                .to_string(),
        ),
        ("keyspace_disk_bytes", keyspace_bytes.to_string()),
        (
            "keyspace_disk_bytes_per_key",
            bytes_per_key(keyspace_bytes, count),
        ),
        ("journal_disk_bytes", journal_bytes.to_string()),
        (
            "journal_note",
            "logical; fjall preallocates 64 MiB per journal".to_owned(),
        ),
    ]);
}

fn run_memory_arm_entry(base: &Path, keys: &[u64]) {
    report_line(&[
        ("arm", "memory".to_owned()),
        ("keys", keys.len().to_string()),
        (
            "memory_map_raw_bytes_per_key",
            format!(
                "{}",
                std::mem::size_of::<u64>() + std::mem::size_of::<RecordLocation>()
            ),
        ),
        ("base", base.display().to_string()),
    ]);
    run_memory_arm(keys, fixture_segment_ids(keys.len()));
}

fn run_fjall_whole(base: &Path, keys: &[u64]) {
    let budget = whole_budget(memtable_bytes_per_key(base), keys.len());
    report_budgets("fjall-whole", keys.len(), budget, budget);
    run_fjall_arm(
        base,
        "fjall-whole",
        keys,
        budget,
        fixture_segment_ids(keys.len()),
        false,
        true,
    );
}

fn run_fjall_tenth(base: &Path, keys: &[u64], manual_journal: bool) {
    let whole = whole_budget(memtable_bytes_per_key(base), keys.len());
    let budget = tenth_budget(whole);
    let arm = if manual_journal {
        "fjall-tenth-manual-journal"
    } else {
        "fjall-tenth"
    };
    report_budgets(arm, keys.len(), whole, budget);
    run_fjall_arm(
        base,
        arm,
        keys,
        budget,
        fixture_segment_ids(keys.len()),
        manual_journal,
        !manual_journal,
    );
}

fn report_budgets(arm: &str, keys: usize, whole: ArmBudget, budget: ArmBudget) {
    report_line(&[
        ("arm", arm.to_owned()),
        ("keys", keys.to_string()),
        (
            "whole_budget_memtable_bytes",
            whole.memtable_bytes.to_string(),
        ),
        ("whole_budget_cache_bytes", whole.cache_bytes.to_string()),
        (
            "arm_budget_memtable_bytes",
            budget.memtable_bytes.to_string(),
        ),
        ("arm_budget_cache_bytes", budget.cache_bytes.to_string()),
        ("arm_budget_bytes", budget.total_bytes().to_string()),
        (
            "budget_total_override_bytes",
            budget_total_override().map_or_else(|| "none".to_owned(), |v| v.to_string()),
        ),
        (
            "arm_budget_percent_of_whole",
            format!(
                "{:.1}",
                100.0 * budget.total_bytes() as f64 / whole.total_bytes() as f64
            ),
        ),
    ]);
}

/// The budget a rebuild arm uses: `FLA250_REBUILD_BUDGET` is `tenth` (the
/// spilled, realistic FLA-251 budget) or `whole`, and
/// `FLA250_BUDGET_TOTAL_BYTES` overrides the total.
fn rebuild_arm_budget(base: &Path, keys: usize) -> (ArmBudget, ArmBudget, String) {
    let kind = std::env::var("FLA250_REBUILD_BUDGET").unwrap_or_else(|_| "tenth".to_owned());
    let whole = whole_budget(memtable_bytes_per_key(base), keys);
    let budget = match kind.as_str() {
        "whole" => whole,
        "tenth" => tenth_budget(whole),
        other => panic!("FLA250_REBUILD_BUDGET={other} must be `whole` or `tenth`"),
    };
    (whole, budget, kind)
}

fn run_rebuild_row_by_row(base: &Path, keys: &[u64]) {
    let (whole, budget, budget_kind) = rebuild_arm_budget(base, keys.len());
    report_budgets("rebuild-row-by-row", keys.len(), whole, budget);
    let dir = fresh_dir(base, "rebuild-row-by-row");
    let segment_ids = fixture_segment_ids(keys.len());
    let sampler = RssSampler::start("rebuild-row-by-row");
    let arm = FjallArm::open(dir, budget, segment_ids, false);
    let start = Instant::now();
    for (index, key) in keys.iter().enumerate() {
        let value = encode_fixture_value(&arm.segment_ids, index);
        arm.keyspace
            .insert(key.to_be_bytes(), value)
            .expect("rebuild insert");
    }
    let elapsed = start.elapsed();
    let memtable_peak = arm.db.write_buffer_size();
    let tables_after_insert = arm.table_counts();
    let rss_growth = sampler.growth();
    let (baseline, peak) = sampler.stop();
    let (keyspace_bytes, journal_bytes) = arm.settle_and_measure_disk();
    let dir = arm.take_dir();
    remove_dir(&dir);
    report_line(&[
        ("rebuild", "row-by-row".to_owned()),
        ("rebuild_budget", budget_kind),
        ("keys", keys.len().to_string()),
        ("seconds", format!("{:.3}", elapsed.as_secs_f64())),
        (
            "throughput_rows_per_sec",
            format!("{:.0}", keys.len() as f64 / elapsed.as_secs_f64()),
        ),
        ("memtable_peak_bytes", memtable_peak.to_string()),
        ("after_insert", tables_after_insert),
        ("rss_baseline_bytes", baseline.to_string()),
        ("rss_peak_bytes", peak.to_string()),
        ("rss_growth_bytes", rss_growth.to_string()),
        ("keyspace_disk_bytes", keyspace_bytes.to_string()),
        (
            "keyspace_disk_bytes_per_key",
            bytes_per_key(keyspace_bytes, keys.len()),
        ),
        ("journal_disk_bytes", journal_bytes.to_string()),
    ]);
}

fn run_rebuild_bulk(base: &Path, keys: &[u64]) {
    let (whole, budget, budget_kind) = rebuild_arm_budget(base, keys.len());
    report_budgets("rebuild-bulk", keys.len(), whole, budget);
    let dir = fresh_dir(base, "rebuild-bulk");
    let segment_ids = fixture_segment_ids(keys.len());
    // The sorted ingestion needs the (key, value) pairs themselves: the key
    // carries the real location, so a bare key sort would ingest the wrong
    // values. That pair vector is the rebuild's memory bound and is inside
    // the sampled window.
    let pair_bytes = std::mem::size_of::<(u64, [u8; RECORD_VALUE_BYTES])>();
    report_line(&[
        ("rebuild", "sorted-bulk-ingest".to_owned()),
        ("rebuild_budget", budget_kind.clone()),
        ("keys", keys.len().to_string()),
        ("pair_bytes", pair_bytes.to_string()),
        (
            "pairs_bytes",
            pair_bytes.saturating_mul(keys.len()).to_string(),
        ),
    ]);
    let sampler = RssSampler::start("rebuild-bulk");
    let prepare_start = Instant::now();
    let mut pairs: Vec<(u64, [u8; RECORD_VALUE_BYTES])> = keys
        .iter()
        .enumerate()
        .map(|(index, key)| (*key, encode_fixture_value(&segment_ids, index)))
        .collect();
    let prepare_elapsed = prepare_start.elapsed();
    let sort_start = Instant::now();
    pairs.sort_unstable_by_key(|(key, _)| *key);
    let sort_elapsed = sort_start.elapsed();
    let rss_after_sort = sampler.growth();
    let arm = FjallArm::open(dir, budget, segment_ids, false);
    let start = Instant::now();
    let mut ingestion = arm
        .keyspace
        .start_ingestion()
        .expect("start fjall bulk ingestion");
    for (key, value) in &pairs {
        ingestion
            .write(key.to_be_bytes(), *value)
            .expect("bulk ingest row");
    }
    ingestion.finish().expect("finish fjall bulk ingestion");
    let elapsed = start.elapsed();
    let rss_growth = sampler.growth();
    let (baseline, peak) = sampler.stop();
    drop(pairs);
    let (keyspace_bytes, journal_bytes) = arm.settle_and_measure_disk();
    let dir = arm.take_dir();
    remove_dir(&dir);
    report_line(&[
        ("rebuild", "sorted-bulk-ingest".to_owned()),
        ("rebuild_budget", budget_kind),
        ("keys", keys.len().to_string()),
        (
            "prepare_seconds",
            format!("{:.3}", prepare_elapsed.as_secs_f64()),
        ),
        ("sort_seconds", format!("{:.3}", sort_elapsed.as_secs_f64())),
        ("ingest_seconds", format!("{:.3}", elapsed.as_secs_f64())),
        (
            "throughput_rows_per_sec",
            format!("{:.0}", keys.len() as f64 / elapsed.as_secs_f64()),
        ),
        ("rss_baseline_bytes", baseline.to_string()),
        ("rss_peak_bytes", peak.to_string()),
        ("rss_after_sort_bytes", rss_after_sort.to_string()),
        ("rss_growth_bytes", rss_growth.to_string()),
        ("keyspace_disk_bytes", keyspace_bytes.to_string()),
        (
            "keyspace_disk_bytes_per_key",
            bytes_per_key(keyspace_bytes, keys.len()),
        ),
        ("journal_disk_bytes", journal_bytes.to_string()),
    ]);
}

/// The store as production finds it right after a rebuild from Iceberg: the first 90% of the
/// keys are bulk-ingested (sorted, real `(key, value)` pairs) as L0 runs with pinning off,
/// and the three workloads then run on it — insert of the remaining 10% as new keys,
/// update-uniform and update-recent over all keys. `FLA250_AFTER_BULK` is `none` (no
/// compaction, the point of this arm) or `compact` (a timed `major_compact` first, with the
/// RSS it needs sampled).
fn run_bulk_then_workloads(base: &Path, keys: &[u64]) {
    let arm_name = "bulk-then-workloads";
    let after = std::env::var("FLA250_AFTER_BULK").unwrap_or_else(|_| "none".to_owned());
    assert!(
        after == "none" || after == "compact",
        "FLA250_AFTER_BULK={after} must be `none` or `compact`"
    );
    let (whole, budget, budget_kind) = rebuild_arm_budget(base, keys.len());
    report_budgets(arm_name, keys.len(), whole, budget);
    let count = keys.len();
    let ingested = count / 10 * 9;
    let dir = fresh_dir(base, arm_name);
    let segment_ids = fixture_segment_ids(count);
    let (uniform, recent) = pregenerated_targets(count);
    report_line(&[
        ("arm", arm_name.to_owned()),
        ("keys", count.to_string()),
        ("rebuild_budget", budget_kind),
        ("after_bulk", after.clone()),
        ("bulk_ingested_keys", ingested.to_string()),
        ("insert_workload_new_keys", (count - ingested).to_string()),
    ]);
    let sampler = RssSampler::start(arm_name);
    let mut pairs: Vec<(u64, [u8; RECORD_VALUE_BYTES])> = keys[..ingested]
        .iter()
        .enumerate()
        .map(|(index, key)| (*key, encode_fixture_value(&segment_ids, index)))
        .collect();
    pairs.sort_unstable_by_key(|(key, _)| *key);
    let mut arm = FjallArm::open(dir, budget, segment_ids, false);
    let start = Instant::now();
    let mut ingestion = arm
        .keyspace
        .start_ingestion()
        .expect("start fjall bulk ingestion");
    for (key, value) in &pairs {
        ingestion
            .write(key.to_be_bytes(), *value)
            .expect("bulk ingest row");
    }
    ingestion.finish().expect("finish fjall bulk ingestion");
    let ingest_secs = start.elapsed().as_secs_f64();
    drop(pairs);
    report_line(&[
        ("arm", arm_name.to_owned()),
        ("keys", count.to_string()),
        ("bulk_ingest_seconds", format!("{ingest_secs:.3}")),
        ("after_bulk_ingest", arm.table_counts()),
    ]);
    arm.report_accounting(arm_name, count, "after_bulk_ingest", &sampler);
    probe_process(arm_name, "after_bulk_ingest");
    if after == "compact" {
        let rss_before = sampler.growth();
        let start = Instant::now();
        arm.keyspace.major_compact().expect("compact after bulk");
        report_line(&[
            ("arm", arm_name.to_owned()),
            ("keys", count.to_string()),
            (
                "compact_after_bulk_seconds",
                format!("{:.3}", start.elapsed().as_secs_f64()),
            ),
            (
                "rss_growth_peak_before_compact_bytes",
                rss_before.to_string(),
            ),
            ("after_compact", arm.table_counts()),
        ]);
        arm.report_accounting(arm_name, count, "after_compact", &sampler);
    }

    let new_keys = &keys[ingested..];
    let batches = preload_batches(new_keys.len());
    let mut insert = Workload::default();
    arm.preload(new_keys, &batches, &mut insert);
    report_workload(arm_name, count, "insert", &insert);
    let mut update_uniform = Workload::default();
    arm.update(keys, &uniform, &mut update_uniform);
    report_workload(arm_name, count, "update-uniform", &update_uniform);
    let mut update_recent = Workload::default();
    arm.update(keys, &recent, &mut update_recent);
    report_workload(arm_name, count, "update-recent", &update_recent);
    report_line(&[
        ("arm", arm_name.to_owned()),
        ("keys", count.to_string()),
        ("after_workloads", arm.table_counts()),
    ]);
    arm.report_accounting(arm_name, count, "after_workloads", &sampler);
    report_rss(arm_name, count, &sampler, Some(budget.total_bytes()));
    let (_, _) = sampler.stop();
    let dir = arm.take_dir();
    remove_dir(&dir);
}

/// One memtable/block-cache split at the spilled (tenth) budget total. Every
/// split runs in its own process, as does every other arm.
fn run_split_sweep(base: &Path, keys: &[u64], memtable_share: u64) {
    let whole = whole_budget(memtable_bytes_per_key(base), keys.len());
    let budget_total = tenth_budget(whole).total_bytes();
    let budget = ArmBudget::split(budget_total, memtable_share);
    let arm_name = format!("fjall-split-{memtable_share}-{}", 100 - memtable_share);
    report_line(&[
        ("arm", arm_name.clone()),
        ("keys", keys.len().to_string()),
        ("memtable_share_percent", memtable_share.to_string()),
        ("budget_total_bytes", budget.total_bytes().to_string()),
        ("memtable_bytes", budget.memtable_bytes.to_string()),
        ("cache_bytes", budget.cache_bytes.to_string()),
    ]);
    let dir = fresh_dir(base, &arm_name);
    let segment_ids = fixture_segment_ids(keys.len());
    let mut arm = FjallArm::open(dir, budget, segment_ids, false);
    let batches = preload_batches(keys.len());
    let mut insert = Workload::default();
    arm.preload(keys, &batches, &mut insert);
    let (uniform, _) = pregenerated_targets(keys.len());
    let mut update = Workload::default();
    arm.update(keys, &uniform, &mut update);
    report_line(&[
        ("arm", arm_name.clone()),
        ("keys", keys.len().to_string()),
        ("checkpoint", "after_updates".to_owned()),
        (
            "fjall_memtable_bytes",
            arm.db.write_buffer_size().to_string(),
        ),
        ("fjall_cache_bytes", arm.db.cache_size().to_string()),
        (
            "fjall_cache_capacity_bytes",
            arm.db.cache_capacity().to_string(),
        ),
    ]);
    report_line(&[
        ("arm", arm_name),
        ("keys", keys.len().to_string()),
        (
            "insert_median_ns_per_row",
            format!("{:.0}", insert.median_per_row_ns()),
        ),
        (
            "update_uniform_median_ns_per_row",
            format!("{:.0}", update.median_per_row_ns()),
        ),
        (
            "update_uniform_throughput_rows_per_sec",
            format!("{:.0}", update.throughput_rows_per_sec()),
        ),
        ("after_preload", arm.table_counts()),
    ]);
    let dir = arm.take_dir();
    remove_dir(&dir);
}

fn run_calibration(base: &Path) {
    // Always measure here: this is the arm that produces the number later
    // arms receive through FLA250_MEMTABLE_BYTES_PER_KEY.
    let _ = measure_memtable_bytes_per_key(base);
}

// ─── Test ───────────────────────────────────────────────────────────

#[test]
#[ignore = "measurement; run with --release --ignored --nocapture, one FLA250_ARM per process"]
fn upsert_key_store_costs() {
    assert!(
        !cfg!(debug_assertions),
        "these are release measurements; build and run with \
         `scripts/dev-build cargo test --locked --release --test integration --no-run`"
    );
    assert_recorded_fjall_version();
    let arm = arm_from_env();
    let sizes = sizes_from_env();
    assert!(
        arm == "calibrate" || sizes.len() == 1,
        "run one size per process: FLA250_SIZES has {} entries, and RSS from an earlier size is not returned to the OS",
        sizes.len()
    );
    let size = sizes[0];
    let base = spike_base();
    if base.exists() {
        std::fs::remove_dir_all(&base).expect("remove stale spike base");
    }
    std::fs::create_dir_all(&base).expect("create spike base");

    report_environment(&base, &arm, &sizes);
    if arm == "calibrate" {
        run_calibration(&base);
    } else {
        let keys = pk_hashes(size);
        report_line(&[
            ("arm", arm.clone()),
            ("keys", keys.len().to_string()),
            (
                "memory_map_raw_bytes_per_key",
                format!(
                    "{}",
                    std::mem::size_of::<u64>() + std::mem::size_of::<RecordLocation>()
                ),
            ),
        ]);
        verify_value_matches_record_location(&fixture_segment_ids(keys.len()), keys.len());
        match arm.as_str() {
            "memory" => run_memory_arm_entry(&base, &keys),
            "fjall-whole" => run_fjall_whole(&base, &keys),
            "fjall-tenth" => run_fjall_tenth(&base, &keys, false),
            "fjall-tenth-manual-journal" => run_fjall_tenth(&base, &keys, true),
            "rebuild-row-by-row" => run_rebuild_row_by_row(&base, &keys),
            "rebuild-bulk" => run_rebuild_bulk(&base, &keys),
            "bulk-then-workloads" => run_bulk_then_workloads(&base, &keys),
            "sweep-25" => run_split_sweep(&base, &keys, 25),
            "sweep-50" => run_split_sweep(&base, &keys, 50),
            "sweep-75" => run_split_sweep(&base, &keys, 75),
            other => panic!("unhandled FLA250_ARM={other}"),
        }
    }

    std::fs::remove_dir_all(&base).expect("clean spike directories");
    println!("cleanup=ok");
}
