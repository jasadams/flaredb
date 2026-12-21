use anyhow::{Context, Result, bail};
use clap::Parser;
use std::fmt;
use std::path::PathBuf;

/// How often an ingestion source asks the brokers about its topic.
pub const DEFAULT_INGESTION_METADATA_REFRESH_SECS: u64 = 10;

/// rust-olap — a single-binary columnar OLAP database
#[derive(Debug, Parser)]
#[command(version, about)]
pub struct Cli {
    /// Directory for persistent data storage (catalog, segments)
    #[arg(long, default_value = "./data")]
    pub data_dir: PathBuf,

    /// Start HTTP query server on the given address (e.g. 0.0.0.0:8099)
    #[arg(long)]
    pub http: Option<String>,

    /// Start Arrow Flight SQL server on the given address (e.g. 0.0.0.0:8815)
    #[arg(long)]
    pub flight: Option<String>,

    /// Bearer token for Flight SQL authentication (env: `FLARE_FLIGHT_TOKEN`)
    #[arg(long, env = "FLARE_FLIGHT_TOKEN")]
    pub flight_token: Option<String>,

    /// Directory of JSON table configs to load on startup
    #[arg(long)]
    pub load_tables: Option<PathBuf>,

    /// How often, in seconds, each ingestion source asks the Kafka brokers
    /// whether its topic now exists or has gained partitions. A table whose
    /// topic is missing starts ingesting within this interval of the topic
    /// appearing; `FlareDB` never creates the topic itself.
    #[arg(
        long,
        default_value_t = DEFAULT_INGESTION_METADATA_REFRESH_SECS,
        env = "FLAREDB_INGESTION_METADATA_REFRESH_SECS",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub ingestion_metadata_refresh_secs: u64,

    /// Per-partition Kafka read-ahead size (e.g. 4M, 512K). librdkafka may hold
    /// at most this much for a partition and fetches more only as ingestion
    /// consumes it; its memory is outside the shared pool, in the headroom
    /// `--memory-limit` leaves. A table's `kafkaReadAheadBytes` setting overrides
    /// it. Environment: `FLAREDB_KAFKA_READ_AHEAD`.
    #[arg(long, default_value = "4M", env = "FLAREDB_KAFKA_READ_AHEAD")]
    pub kafka_read_ahead: String,

    /// Query timeout in seconds for every query (default: 30)
    #[arg(long, default_value = "30", env = "FLARE_QUERY_TIMEOUT_SECS")]
    pub query_timeout_secs: u64,

    /// Shared memory limit for queries, decoded columns and ingestion's segment
    /// memory (e.g. 3G, 512M). Kafka client buffers (each partition's read-ahead
    /// and any compressed batch librdkafka unpacks whole) are outside the pool
    /// and covered by the headroom this leaves. Defaults to 75% of available
    /// system memory on Linux; elsewhere there is no limit unless this is set.
    #[arg(long, env = "FLAREDB_MEMORY_LIMIT")]
    pub memory_limit: Option<String>,

    /// Memory for the upsert primary-key store (e.g. 512M, 2G). An upsert table's
    /// map from each primary key to its latest row lives in an on-disk store
    /// (under the data directory) whose memtables and block cache use this much,
    /// reserved once from the shared `--memory-limit` pool at startup; the rest of
    /// the keys stay on local disk. Startup refuses if the pool cannot cover it.
    /// Default: 10% of `--memory-limit`, but at least what fjall's block cache needs
    /// plus 32M for memtables (about 402M on 10 CPUs, 79M on 2), so a smaller pool
    /// refuses to start unless a lower value is given. Each further upsert table
    /// also reserves its own memtable memory from the pool. Environment:
    /// `FLAREDB_UPSERT_KEY_MEMORY`.
    #[arg(long, env = "FLAREDB_UPSERT_KEY_MEMORY")]
    pub upsert_key_memory: Option<String>,

    /// Maximum memory for the star-tree index LRU cache (e.g. 512M, 1G).
    /// Default: 256M. Indexes are loaded lazily on first query and evicted
    /// under memory pressure.
    #[arg(long, default_value = "256M", env = "FLAREDB_INDEX_CACHE_SIZE")]
    pub index_cache_size: String,

    /// Decoded column cache size within the shared memory limit.
    /// Default: auto, which caps the cache at 20% of `--memory-limit` (as
    /// `StarRocks` limits its data cache). Queries can still reclaim idle
    /// entries when they need the room.
    /// Set 0 to disable retention, or specify a size such as 512M or 2G.
    #[arg(long, default_value = "auto", env = "FLAREDB_COLUMN_CACHE_SIZE")]
    pub column_cache_size: String,

    /// Maximum memory for the inverted index LRU cache (e.g. 256M, 1G).
    /// Default: 256M. Inverted indexes are loaded lazily on first query and
    /// evicted under memory pressure.
    #[arg(
        long,
        default_value = "256M",
        env = "FLAREDB_INVERTED_INDEX_CACHE_SIZE"
    )]
    pub inverted_index_cache_size: String,

    /// Maximum memory for the bloom filter LRU cache (e.g. 64M, 256M).
    /// Default: 64M. Bloom filters are loaded lazily on first query and
    /// evicted under memory pressure.
    #[arg(long, default_value = "64M", env = "FLAREDB_BLOOM_FILTER_CACHE_SIZE")]
    pub bloom_filter_cache_size: String,

    /// Override the Kafka broker address for all tables loaded via --load-tables.
    /// Lets the same JSON config files work across environments (e.g. Docker
    /// Compose vs k8s) without duplication.
    #[arg(long, env = "FLAREDB_BROKERS")]
    pub brokers: Option<String>,

    /// S3/`MinIO` endpoint URL (e.g. `<http://192.168.1.100:9000>`).
    /// When set together with --s3-bucket, S3 mode is active: flushed Parquet
    /// files are uploaded to S3 and the local copy is removed. Index files
    /// always remain on local disk.
    #[arg(long, env = "FLAREDB_S3_ENDPOINT")]
    pub s3_endpoint: Option<String>,

    /// S3 bucket name for segment Parquet files.
    /// Required when --s3-endpoint is set.
    #[arg(long, env = "FLAREDB_S3_BUCKET")]
    pub s3_bucket: Option<String>,

    /// S3 / `MinIO` access key ID.
    #[arg(long, env = "FLAREDB_S3_ACCESS_KEY_ID")]
    pub s3_access_key_id: Option<String>,

    /// S3 / `MinIO` secret access key.
    #[arg(long, env = "FLAREDB_S3_SECRET_ACCESS_KEY")]
    pub s3_secret_access_key: Option<String>,

    /// S3 region (default: us-east-1). For `MinIO` the value is ignored by the
    /// server but must be a non-empty string.
    #[arg(long, env = "FLAREDB_S3_REGION", default_value = "us-east-1")]
    pub s3_region: String,

    /// Allow plain HTTP connections to the S3 endpoint. Required for local
    /// `MinIO` without TLS. Do NOT set in production.
    #[arg(long, env = "FLAREDB_S3_ALLOW_HTTP")]
    pub s3_allow_http: bool,

    /// Where the file-catalog Iceberg warehouse lives: a local directory or
    /// `s3://bucket/prefix`. Every sealed segment is one Iceberg commit into it.
    /// Defaults to `<data-dir>/warehouse`. An `s3://` warehouse needs the S3
    /// options and the bucket must be the configured one; the catalog's pointers
    /// and lock stay on local disk under the data directory.
    #[arg(
        long,
        env = "FLAREDB_ICEBERG_WAREHOUSE",
        conflicts_with = "iceberg_sink_uri"
    )]
    pub iceberg_warehouse: Option<String>,

    /// Iceberg REST catalog URI for the owned-table sink. When set, every sealed
    /// segment is committed through this catalog instead of the file catalog.
    /// Requires the S3 object store to be configured.
    #[arg(long, env = "FLAREDB_ICEBERG_SINK_URI")]
    pub iceberg_sink_uri: Option<String>,

    /// Warehouse location for the owned Iceberg sink (e.g. `s3://bucket/wh`).
    /// Required when `--iceberg-sink-uri` is set.
    #[arg(long, env = "FLAREDB_ICEBERG_SINK_WAREHOUSE")]
    pub iceberg_sink_warehouse: Option<String>,

    /// Namespace under which owned tables are created in the Iceberg sink.
    #[arg(
        long,
        env = "FLAREDB_ICEBERG_SINK_NAMESPACE",
        default_value = "flaredb"
    )]
    pub iceberg_sink_namespace: String,
}

/// A rejected memory-size value, such as an invalid `--memory-limit` or
/// `--*-cache-size` flag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SizeError {
    Empty,
    InvalidNumber,
    UnknownSuffix,
    Overflow,
}
impl fmt::Display for SizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "empty memory size string",
            Self::InvalidNumber => "invalid memory size number",
            Self::UnknownSuffix => "unknown memory size suffix: expected K, M, G, or T",
            Self::Overflow => "memory size arithmetic overflow or value too large",
        })
    }
}
impl std::error::Error for SizeError {}

/// Parse binary K/M/G/T sizes. Decimal fractions require a suffix and truncate
/// to whole bytes. The numeric component is bounded to 39 characters; all arithmetic is checked.
pub fn parse_memory_size(input: &str) -> Result<usize, SizeError> {
    let input = input.trim();
    let last = *input.as_bytes().last().ok_or(SizeError::Empty)?;
    let (number, multiplier, has_suffix) = if last.is_ascii_digit() {
        (input, 1_u128, false)
    } else {
        let multiplier = match last.to_ascii_uppercase() {
            b'K' => 1_u128 << 10,
            b'M' => 1_u128 << 20,
            b'G' => 1_u128 << 30,
            b'T' => 1_u128 << 40,
            _ => return Err(SizeError::UnknownSuffix),
        };
        (&input[..input.len() - 1], multiplier, true)
    };
    if number.len() > 39 {
        return Err(SizeError::Overflow);
    }
    let bytes = if let Some((whole, fraction)) = number.split_once('.') {
        if !has_suffix || fraction.is_empty() {
            return Err(SizeError::InvalidNumber);
        }
        let whole = if whole.is_empty() { 0 } else { decimal(whole)? };
        let fraction_value = decimal(fraction)?;
        let digits = u32::try_from(fraction.len()).map_err(|_| SizeError::Overflow)?;
        let divisor = 10_u128.checked_pow(digits).ok_or(SizeError::Overflow)?;
        whole
            .checked_mul(multiplier)
            .and_then(|n| {
                fraction_value
                    .checked_mul(multiplier)
                    .and_then(|v| n.checked_add(v / divisor))
            })
            .ok_or(SizeError::Overflow)?
    } else {
        decimal(number)?
            .checked_mul(multiplier)
            .ok_or(SizeError::Overflow)?
    };
    usize::try_from(bytes).map_err(|_| SizeError::Overflow)
}

fn decimal(input: &str) -> Result<u128, SizeError> {
    if input.is_empty() {
        return Err(SizeError::InvalidNumber);
    }
    input.bytes().try_fold(0_u128, |value, digit| {
        if !digit.is_ascii_digit() {
            return Err(SizeError::InvalidNumber);
        }
        value
            .checked_mul(10)
            .and_then(|v| v.checked_add(u128::from(digit - b'0')))
            .ok_or(SizeError::Overflow)
    })
}

/// The cgroup v1 sentinel value for "no limit" (`LONG_MAX` page-aligned down to 4096 bytes).
#[cfg(target_os = "linux")]
const CGROUP_V1_NO_LIMIT: usize = 9_223_372_036_854_771_712;

/// Detect the available memory on the current system.
///
/// On Linux, tries cgroup limits first (v2, then v1), then falls back to
/// `/proc/meminfo`. This correctly handles containers where cgroup limits
/// are lower than the host's physical memory.
///
/// Returns `None` on non-Linux platforms or if detection fails.
#[cfg(target_os = "linux")]
fn detect_available_memory() -> Option<usize> {
    // Cgroup v2: /sys/fs/cgroup/memory.max
    if let Ok(contents) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
        let trimmed = contents.trim();
        if trimmed != "max"
            && let Ok(bytes) = trimmed.parse::<usize>()
        {
            return Some(bytes);
        }
    }

    // Cgroup v1: /sys/fs/cgroup/memory/memory.limit_in_bytes
    if let Ok(contents) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
        && let Ok(bytes) = contents.trim().parse::<usize>()
        && bytes < CGROUP_V1_NO_LIMIT
    {
        return Some(bytes);
    }

    // /proc/meminfo: MemTotal line (value is in kB).
    if let Ok(contents) = std::fs::read_to_string("/proc/meminfo") {
        for line in contents.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let rest = rest.trim();
                // Format is "12345 kB"
                if let Some(kb_str) = rest.strip_suffix("kB").or_else(|| rest.strip_suffix("KB"))
                    && let Ok(kb) = kb_str.trim().parse::<usize>()
                {
                    return Some(kb * 1024);
                }
            }
        }
    }

    None
}

/// No cgroup or `/proc/meminfo` source on this platform.
#[cfg(not(target_os = "linux"))]
const fn detect_available_memory() -> Option<usize> {
    None
}

/// Compute the `DataFusion` memory pool limit based on CLI flag, env var,
/// or auto-detection. Returns 0 if no limit could be determined.
pub fn resolve_memory_limit(cli_memory_limit: Option<&str>) -> Result<usize> {
    if let Some(limit_str) = cli_memory_limit {
        let bytes = parse_memory_size(limit_str)
            .with_context(|| format!("invalid --memory-limit value: '{limit_str}'"))?;
        if bytes == 0 {
            bail!("--memory-limit must be greater than zero");
        }
        return Ok(bytes);
    }

    // Auto-detect: 75% of available memory (integer math: total - total/4).
    if let Some(total) = detect_available_memory() {
        let limit = total - total / 4;
        tracing::info!(
            detected_mb = total / (1024 * 1024),
            limit_mb = limit / (1024 * 1024),
            "Auto-detected system memory, using 75% for queries, decoded columns and ingestion reservations"
        );
        return Ok(limit);
    }

    tracing::warn!(
        "Could not detect system memory. DataFusion will run without a memory pool limit."
    );
    Ok(0)
}

/// Resolve `--kafka-read-ahead`: the node's default per-partition read-ahead,
/// validated by the same derivation every table's setting goes through.
pub fn resolve_kafka_read_ahead(
    value: &str,
) -> Result<rust_olap::ingestion::read_ahead::KafkaReadAhead> {
    let bytes = parse_memory_size(value)
        .with_context(|| format!("invalid --kafka-read-ahead value: '{value}'"))?;
    rust_olap::ingestion::read_ahead::KafkaReadAhead::new(bytes)
        .with_context(|| format!("invalid --kafka-read-ahead value: '{value}'"))
}

/// Resolve the cache size: `auto` is 20% of the shared memory limit; an explicit
/// size may not exceed the limit.
pub fn resolve_column_cache_size(value: &str, memory_limit: usize) -> Result<usize> {
    if value.eq_ignore_ascii_case("auto") {
        if memory_limit == 0 {
            bail!(
                "cannot size the decoded column cache without a memory limit; specify --memory-limit"
            );
        }
        return Ok(memory_limit / 5);
    }
    let bytes = parse_memory_size(value)
        .with_context(|| format!("invalid --column-cache-size value: '{value}'"))?;
    if bytes > 0 && memory_limit == 0 {
        bail!("decoded column caching requires a shared memory limit; specify --memory-limit");
    }
    if bytes > memory_limit {
        bail!("--column-cache-size must not exceed the shared --memory-limit");
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_kafka_read_ahead_flag_drives_the_derived_librdkafka_settings() {
        let resolve = |args: &[&str]| {
            let cli = Cli::try_parse_from(args).unwrap();
            resolve_kafka_read_ahead(&cli.kafka_read_ahead)
        };
        let default = resolve(&["flaredb"]).unwrap();
        assert_eq!(
            default.bytes(),
            rust_olap::ingestion::read_ahead::DEFAULT_KAFKA_READ_AHEAD_BYTES
        );
        let one_mib = resolve(&["flaredb", "--kafka-read-ahead", "1M"]).unwrap();
        assert_eq!(one_mib.bytes(), 1024 * 1024);
        assert_ne!(one_mib.settings(), default.settings());
        assert!(resolve(&["flaredb", "--kafka-read-ahead", "1K"]).is_err());
        assert!(resolve(&["flaredb", "--kafka-read-ahead", "nope"]).is_err());
    }

    #[test]
    fn automatic_column_cache_is_a_fifth_of_the_shared_budget() {
        assert_eq!(resolve_column_cache_size("auto", 5 << 30).unwrap(), 1 << 30);
        assert_eq!(
            resolve_column_cache_size("auto", 20 << 30).unwrap(),
            4 << 30
        );
        assert_eq!(resolve_column_cache_size("0", 0).unwrap(), 0);
        assert!(resolve_column_cache_size("auto", 0).is_err());
        assert!(resolve_column_cache_size("1G", 0).is_err());
        assert!(resolve_column_cache_size("2G", 1 << 30).is_err());
    }

    #[test]
    fn parse_memory_size_gigabytes() {
        let bytes = parse_memory_size("3G").expect("should parse 3G");
        assert_eq!(
            bytes,
            3 * 1024 * 1024 * 1024,
            "3G should be 3 * 1024^3 bytes"
        );
    }

    #[test]
    fn parse_memory_size_megabytes() {
        let bytes = parse_memory_size("512M").expect("should parse 512M");
        assert_eq!(
            bytes,
            512 * 1024 * 1024,
            "512M should be 512 * 1024^2 bytes"
        );
    }

    #[test]
    fn parse_memory_size_bare_bytes() {
        let bytes = parse_memory_size("1024").expect("should parse bare number");
        assert_eq!(bytes, 1024, "bare 1024 should be 1024 bytes");
    }

    #[test]
    fn parse_memory_size_decimal() {
        let bytes = parse_memory_size("1.5G").expect("should parse 1.5G");
        let expected = (1.5 * 1024.0 * 1024.0 * 1024.0) as usize;
        assert_eq!(bytes, expected, "1.5G should be 1.5 * 1024^3 bytes");
    }

    #[test]
    fn parse_memory_size_kilobytes() {
        let bytes = parse_memory_size("100k").expect("should parse 100k (lowercase)");
        assert_eq!(bytes, 100 * 1024, "100k should be 100 * 1024 bytes");
    }

    #[test]
    fn parse_memory_size_terabytes() {
        let bytes = parse_memory_size("1T").expect("should parse 1T");
        assert_eq!(
            bytes,
            1024 * 1024 * 1024 * 1024,
            "1T should be 1024^4 bytes"
        );
    }

    /// Carried over from the deleted startup-profile grammar test: the parser still
    /// sizes every cache flag, so its accepted and rejected grammar stays covered.
    #[test]
    fn parse_memory_size_checked_grammar() {
        for (text, bytes) in [
            ("512M", 512 << 20),
            ("1.5G", 3 << 29),
            (" .5g ", 1 << 29),
            ("0", 0),
            ("1.1K", 1126),
        ] {
            assert_eq!(parse_memory_size(text), Ok(bytes));
        }
        for text in [
            "",
            "+1",
            "-1K",
            "1e3",
            "1..2G",
            "1.G",
            ".5",
            "1.5",
            "9999999999999999999999999999999999999999999T",
            "340282366920938463463374607431768211455T",
        ] {
            assert!(parse_memory_size(text).is_err(), "{text}");
        }
        assert_eq!(
            parse_memory_size(&format!("{}0", usize::MAX)),
            Err(SizeError::Overflow)
        );
    }

    #[test]
    fn parse_memory_size_rejects_invalid_suffix() {
        let result = parse_memory_size("100X");
        assert!(result.is_err(), "unknown suffix X should be rejected");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("unknown memory size suffix"),
            "error should mention unknown suffix, got: {err}"
        );
    }

    #[test]
    fn parse_memory_size_rejects_empty() {
        let result = parse_memory_size("");
        assert!(result.is_err(), "empty string should be rejected");
    }

    #[test]
    fn parse_memory_size_rejects_non_numeric() {
        let result = parse_memory_size("abcG");
        assert!(result.is_err(), "non-numeric value should be rejected");
    }
}
