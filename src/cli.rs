use anyhow::{Context, Result, bail};
use clap::Parser;
use std::path::PathBuf;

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

    /// Query timeout in seconds for the HTTP API (default: 30)
    #[arg(long, default_value = "30", env = "FLARE_QUERY_TIMEOUT_SECS")]
    pub query_timeout_secs: u64,

    /// Bytes excluded from managed admissions for runtime/allocator headroom.
    /// This quota does not cap unaccounted allocations or RSS.
    #[arg(long, env = "FLAREDB_MEMORY_HEADROOM")]
    pub memory_headroom: Option<String>,

    /// Bytes within managed memory reserved for checked seal scratch admission.
    #[arg(long, env = "FLAREDB_SEAL_HEADROOM")]
    pub seal_headroom: Option<String>,

    /// Maximum complete ingestion seals running concurrently across tables/partitions.
    #[arg(long, default_value = "1", env = "FLAREDB_MAX_CONCURRENT_SEALS")]
    pub max_concurrent_seals: usize,

    /// Shared memory limit for queries and decoded columns (e.g. 3G, 512M).
    /// Defaults to 75% of available system memory.
    #[arg(long, env = "FLAREDB_MEMORY_LIMIT")]
    pub memory_limit: Option<String>,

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

    /// Iceberg REST catalog URI for the owned-table sink (Phase 3). When set,
    /// each sealed segment is also committed as an Iceberg snapshot (best-effort,
    /// never blocking the seal). Requires the S3 object store to be configured.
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

    /// Run as a stateless cold READ replica (Phase 5a). The node serves owned
    /// tables' committed cold data purely from the shared Iceberg catalog + the
    /// shared index store — it hydrates its catalog from Iceberg (NO local
    /// `catalog.json`), does NOT ingest, and has no mutable/hot tier. Requires
    /// the Iceberg sink (`--iceberg-sink-uri`/`-warehouse`) + the S3 object store,
    /// and `--http` and/or `--flight`. Incompatible with `--load-tables`.
    #[arg(long, env = "FLAREDB_READ_REPLICA")]
    pub read_replica: bool,
}

/// Parse a human-readable memory size string into bytes.
///
/// Supports bare numbers (interpreted as bytes) and suffixes K/M/G/T
/// (case-insensitive, powers of 1024). Decimal values are supported
/// (e.g. "1.5G"). All arithmetic uses integer math (u128) to avoid
/// floating-point precision loss.
pub fn parse_memory_size(s: &str) -> Result<usize> {
    let s = s.trim();
    if s.is_empty() {
        bail!("empty memory size string");
    }

    let last = s.as_bytes()[s.len() - 1];
    let (num_str, multiplier) = if last.is_ascii_digit() {
        (s, 1_u128)
    } else {
        let suffix = last.to_ascii_uppercase();
        let mult: u128 = match suffix {
            b'K' => 1024,
            b'M' => 1024 * 1024,
            b'G' => 1024 * 1024 * 1024,
            b'T' => 1024 * 1024 * 1024 * 1024,
            _ => bail!(
                "unknown memory size suffix '{}': expected K, M, G, or T",
                last as char
            ),
        };
        (&s[..s.len() - 1], mult)
    };

    let bytes_u128 = if let Some((int_part, frac_part)) = num_str.split_once('.') {
        let whole: u128 = if int_part.is_empty() {
            0
        } else {
            int_part
                .parse()
                .with_context(|| format!("invalid memory size number: '{num_str}'"))?
        };
        let frac_val: u128 = frac_part
            .parse()
            .with_context(|| format!("invalid memory size number: '{num_str}'"))?;
        let frac_digits: u32 = frac_part
            .len()
            .try_into()
            .context("fractional part too long")?;
        let divisor: u128 = 10_u128.pow(frac_digits);
        whole * multiplier + (frac_val * multiplier) / divisor
    } else {
        let value: u128 = num_str
            .parse()
            .with_context(|| format!("invalid memory size number: '{num_str}'"))?;
        value * multiplier
    };

    usize::try_from(bytes_u128).with_context(|| format!("memory size too large: '{s}'"))
}

/// The cgroup v1 sentinel value for "no limit" (`LONG_MAX` page-aligned down to 4096 bytes).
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

#[cfg(not(target_os = "linux"))]
fn detect_available_memory() -> Option<usize> {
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
