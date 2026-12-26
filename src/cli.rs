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

    /// Start HTTP query server on the given address (e.g. 0.0.0.0:8099).
    /// Default: no HTTP listener, unless the environment variable
    /// `FLAREDB_DEFAULT_HTTP` names the HTTP address used when neither --http nor
    /// --flight is given (the container image sets it to 0.0.0.0:8099).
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
    /// and covered by the headroom this leaves. Default: 75% of the machine's
    /// memory: on Linux the cgroup limit when one is set, otherwise physical
    /// memory; on macOS physical memory. Other platforms must set it.
    /// Environment: `FLAREDB_MEMORY_LIMIT`.
    #[arg(long, env = "FLAREDB_MEMORY_LIMIT")]
    pub memory_limit: Option<String>,

    /// Memory limit shared by all upsert tables' primary-key maps (e.g. 512M,
    /// 2G). Each map lives in an on-disk store under the data directory; its
    /// memtables and block cache grow with use up to this limit, and nothing is
    /// reserved per table or at startup. A table's memtable is flushed early when
    /// the limit is nearly reached, and writes wait while flushing is behind.
    /// What is used counts in the shared `--memory-limit` pool; filter and index
    /// blocks kept in memory (up to about 2.5 bytes per key) are on top of this
    /// limit. Default: 10% of `--memory-limit`, but at least what fjall's block
    /// cache needs plus 32M (about 402M on 10 CPUs, 79M on 2), and never more
    /// than 60% of `--memory-limit`. An explicit value may not exceed
    /// `--memory-limit`.
    /// Environment: `FLAREDB_UPSERT_KEY_MEMORY`.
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

/// The environment variable naming the HTTP address used when neither `--http`
/// nor `--flight` is given.
pub const DEFAULT_HTTP_ENV: &str = "FLAREDB_DEFAULT_HTTP";

/// The address the HTTP server listens on: `--http`, or `default_http` when no
/// listener was asked for. A run with only `--flight` gets no HTTP listener, which
/// has no authentication.
pub fn http_address<'a>(
    http: Option<&'a str>,
    flight: Option<&str>,
    default_http: Option<&'a str>,
) -> Option<&'a str> {
    http.or_else(|| default_http.filter(|_| flight.is_none()))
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

/// The shared memory limit and how it was chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryBudget {
    pub bytes: usize,
    pub source: &'static str,
}

/// The shared memory pool's size: `--memory-limit` (or its environment
/// variable), otherwise 75% of the detected memory.
pub fn resolve_memory_limit(cli_memory_limit: Option<&str>) -> Result<MemoryBudget> {
    if let Some(limit_str) = cli_memory_limit {
        let bytes = parse_memory_size(limit_str)
            .with_context(|| format!("invalid --memory-limit value: '{limit_str}'"))?;
        if bytes == 0 {
            bail!("--memory-limit must be greater than zero");
        }
        return Ok(MemoryBudget {
            bytes,
            source: "--memory-limit / FLAREDB_MEMORY_LIMIT",
        });
    }
    let detected = crate::system_memory::detect()?;
    // 75%, in integer math.
    Ok(MemoryBudget {
        bytes: detected.bytes - detected.bytes / 4,
        source: detected.source,
    })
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
        return Ok(memory_limit / 5);
    }
    let bytes = parse_memory_size(value)
        .with_context(|| format!("invalid --column-cache-size value: '{value}'"))?;
    if bytes > memory_limit {
        bail!("--column-cache-size must not exceed the shared --memory-limit");
    }
    Ok(bytes)
}

/// The most the Parquet footer cache starts with.
const MAX_FOOTER_CACHE_BYTES: usize = 512 * 1024 * 1024;

/// The size the server starts `DataFusion`'s file metadata cache (Parquet
/// footers and page indexes) with: 5% of the shared memory limit, at most
/// 512 MiB. It is a ceiling outside the shared pool, in the headroom the limit
/// leaves. `SET datafusion.runtime.metadata_cache_limit` changes it.
#[must_use]
pub fn footer_cache_bytes(memory_limit: usize) -> usize {
    (memory_limit / 20).min(MAX_FOOTER_CACHE_BYTES)
}

/// Resolve `--upsert-key-memory`, the limit all upsert tables share. An
/// explicit limit may not exceed the shared memory limit.
pub fn resolve_upsert_key_memory(
    value: Option<&str>,
    memory_limit: usize,
    cpus: usize,
) -> Result<usize> {
    let Some(value) = value else {
        return Ok(rust_olap::upsert::key_store::default_budget_bytes(
            memory_limit,
            cpus,
        ));
    };
    let bytes = parse_memory_size(value)
        .with_context(|| format!("invalid --upsert-key-memory value: '{value}'"))?;
    if bytes > memory_limit {
        bail!("--upsert-key-memory must not exceed the shared --memory-limit");
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_footer_cache_starts_at_five_percent_of_the_memory_limit_up_to_512_mib() {
        const MIB: usize = 1024 * 1024;
        assert_eq!(super::footer_cache_bytes(256 * MIB), 256 * MIB / 20);
        assert_eq!(super::footer_cache_bytes(64 * 1024 * MIB), 512 * MIB);
    }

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
    fn the_default_http_address_applies_only_without_listener_flags() {
        assert_eq!(http_address(None, None, Some("image")), Some("image"));
        assert_eq!(http_address(None, Some("flight"), Some("image")), None);
        assert_eq!(http_address(Some("set"), None, Some("image")), Some("set"));
        assert_eq!(
            http_address(Some("set"), Some("flight"), Some("image")),
            Some("set")
        );
        assert_eq!(http_address(None, None, None), None);
    }

    #[test]
    fn help_states_the_memory_limit_default() {
        let help = <Cli as clap::CommandFactory>::command()
            .render_long_help()
            .to_string();
        assert!(help.contains("Default: 75% of the machine's"), "{help}");
        assert!(!help.contains("there is no limit"), "{help}");
    }

    #[test]
    fn an_explicit_memory_limit_overrides_detection() {
        let budget = resolve_memory_limit(Some("3G")).unwrap();
        assert_eq!(budget.bytes, 3 << 30);
        assert!(resolve_memory_limit(Some("0")).is_err());
    }

    #[test]
    fn automatic_column_cache_is_a_fifth_of_the_shared_budget() {
        assert_eq!(resolve_column_cache_size("auto", 5 << 30).unwrap(), 1 << 30);
        assert_eq!(
            resolve_column_cache_size("auto", 20 << 30).unwrap(),
            4 << 30
        );
        assert_eq!(resolve_column_cache_size("0", 5 << 30).unwrap(), 0);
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
