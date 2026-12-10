use anyhow::{Context, Result, bail};
use clap::Parser;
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

    /// Query timeout in seconds for every managed execution (default: 30)
    #[arg(long, default_value = "30", env = "FLARE_QUERY_TIMEOUT_SECS")]
    pub query_timeout_secs: u64,

    /// Writer-owned maximum bounded reader lifetime.
    #[arg(long, default_value = "30", env = "FLARE_READER_LIFETIME_MAX_SECS")]
    pub reader_lifetime_max_secs: u64,

    /// Minimum hold after authoritative immutable-root retirement.
    #[arg(
        long,
        default_value = "3600",
        env = "FLARE_READER_RETIREMENT_HOLD_SECS"
    )]
    pub reader_retirement_hold_secs: u64,

    /// Assert bounded/drained readers, consistent catalog, and exclusive ownership
    /// of ALL metadata/ref/schema/property/manual-maintenance mutations.
    #[arg(long, env = "FLARE_READER_SAFE_GC")]
    pub reader_safe_gc: bool,

    /// Shared memory limit for queries and decoded columns (e.g. 3G, 512M).
    /// Defaults to 75% of available system memory.
    #[arg(long, env = "FLAREDB_MEMORY_LIMIT")]
    pub memory_limit: Option<String>,

    /// Effective node envelope; cannot raise detected host/cgroup ceilings.
    /// Environment: `FLAREDB_MEMORY_ENVELOPE`.
    #[arg(long)]
    pub memory_envelope: Option<String>,

    /// Runtime/allocator headroom; defaults to max(64 MiB, 10% of envelope).
    /// Environment: `FLAREDB_MEMORY_HEADROOM`.
    #[arg(long)]
    pub memory_headroom: Option<String>,

    /// Retained ingestion backing cap; writer default 25% of node envelope.
    /// Environment: `FLAREDB_MEMORY_INGESTION`.
    /// Minimum 64 MiB. Native Kafka/decoder workspace remains unmanaged, except
    /// that each ingested partition admits a fixed 256 KiB native receive queue
    /// against min(64 MiB, a quarter of this cap): 64 partitions per node at the
    /// 64 MiB minimum, rising with the cap to 256 at 256 MiB or more.
    #[arg(long)]
    pub memory_ingestion: Option<String>,

    /// Maximum memory for the star-tree index LRU cache (e.g. 512M, 1G).
    /// Default: 256M. Indexes are loaded lazily on first query and evicted
    /// under memory pressure.
    #[arg(long, default_value = "256M", env = "FLAREDB_INDEX_CACHE_SIZE")]
    pub index_cache_size: String,

    /// Decoded column retention ceiling within the shared memory limit.
    /// Default: auto (borrow unused shared memory). Queries reclaim idle entries.
    /// Set 0 to disable retention, or specify a ceiling such as 512M or 2G.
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

/// Resolve startup sources explicitly so CLI/environment provenance is retained.
pub fn resolve_ingestion_memory(cli: &Cli) -> Result<rust_olap::memory_config::ResolvedProfile> {
    use rust_olap::memory_config::{
        NodeEnvelope, RuntimeRole, ValueSources, resolve_ingestion_profile,
    };
    let detected = rust_olap::memory_config::detector::detect_system()?;
    tracing::info!(observations = ?detected.observations, "Node memory discovery (shared ceilings, hidden ancestors may be unknown)");
    let sources = |cli: &Option<String>, variable: &str| -> Result<ValueSources> {
        if cli.is_some() {
            return Ok(ValueSources {
                cli: cli.clone(),
                environment: None,
                default: None,
            });
        }
        let environment = match std::env::var(variable) {
            Ok(value) => Some(value),
            Err(std::env::VarError::NotPresent) => None,
            Err(error) => return Err(error).with_context(|| format!("invalid {variable}")),
        };
        Ok(ValueSources {
            cli: cli.clone(),
            environment,
            default: None,
        })
    };
    let profile = resolve_ingestion_profile(
        NodeEnvelope {
            host_bytes: detected.host_bytes,
            cgroup_bytes: detected.cgroup_bytes,
            explicit: sources(&cli.memory_envelope, "FLAREDB_MEMORY_ENVELOPE")?,
        },
        sources(&cli.memory_headroom, "FLAREDB_MEMORY_HEADROOM")?,
        RuntimeRole::Writer,
        sources(&cli.memory_ingestion, "FLAREDB_MEMORY_INGESTION")?,
    )?;
    tracing::info!(envelope = profile.envelope(), terms = ?profile.terms(), groups = ?profile.groups(), "Retained ingestion memory profile");
    tracing::info!(
        "Unmanaged memory: Kafka native fetch/receive/decompression and metadata; decoder/transform transient workspace; authoritative PK maps and validity bitmaps; query computation; caches; sealing/index/upload workspace; background tasks. Retained backing credit is not an RSS ceiling."
    );
    Ok(profile)
}

/// Parse a human-readable memory size string into bytes.
///
/// Supports bare numbers (interpreted as bytes) and suffixes K/M/G/T
/// (case-insensitive, powers of 1024). Decimal values are supported
/// (e.g. "1.5G"). All arithmetic uses integer math (u128) to avoid
/// floating-point precision loss.
pub fn parse_memory_size(s: &str) -> Result<usize> {
    rust_olap::memory_config::parse_memory_size(s).map_err(anyhow::Error::from)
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
            "Auto-detected system memory, using 75% for queries and decoded columns"
        );
        return Ok(limit);
    }

    tracing::warn!(
        "Could not detect system memory. DataFusion will run without a memory pool limit."
    );
    Ok(0)
}

/// Resolve the retention ceiling; cached columns share the query memory budget.
pub fn resolve_column_cache_size(value: &str, memory_limit: usize) -> Result<usize> {
    if value.eq_ignore_ascii_case("auto") {
        if memory_limit == 0 {
            bail!(
                "cannot size the decoded column cache without a memory limit; specify --memory-limit"
            );
        }
        return Ok(memory_limit);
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
    fn automatic_column_cache_uses_shared_budget() {
        assert_eq!(resolve_column_cache_size("auto", 1 << 30).unwrap(), 1 << 30);
        assert_eq!(
            resolve_column_cache_size("auto", 16 << 30).unwrap(),
            16 << 30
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
