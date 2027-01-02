//! The size a merged file stops at: a table's `mergeConfig`.

use std::num::NonZeroU64;

use serde::{Deserialize, Deserializer, Serialize};

use crate::byte_size::parse_memory_size;

/// Rows of a merged file when the table sets none: the default of Pinot's merge
/// task and Druid's recommendation.
pub const DEFAULT_MAX_FILE_ROWS: u64 = 5_000_000;
/// Bytes of a merged file on disk when the table sets none: Iceberg's default
/// target file size.
pub const DEFAULT_MAX_FILE_BYTES: u64 = 512 * 1024 * 1024;

/// A table's limits for a merged file, whichever is reached first. An absent
/// limit is the default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MergeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_file_rows: Option<NonZeroU64>,
    /// Written as a number of bytes, or as a size such as `"512MB"`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "size"
    )]
    pub max_file_bytes: Option<NonZeroU64>,
}

impl MergeConfig {
    #[must_use]
    pub fn max_file_rows(&self) -> u64 {
        self.max_file_rows
            .map_or(DEFAULT_MAX_FILE_ROWS, NonZeroU64::get)
    }

    #[must_use]
    pub fn max_file_bytes(&self) -> u64 {
        self.max_file_bytes
            .map_or(DEFAULT_MAX_FILE_BYTES, NonZeroU64::get)
    }
}

/// A number of bytes, or a size with a unit: `K`, `M`, `G` or `T`, each with
/// an optional `B`, in powers of 1024.
fn size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<NonZeroU64>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Written {
        Bytes(u64),
        Text(String),
    }
    let bytes = match Option::<Written>::deserialize(deserializer)? {
        None => return Ok(None),
        Some(Written::Bytes(bytes)) => bytes,
        Some(Written::Text(text)) => {
            let trimmed = text.trim();
            let size = trimmed
                .strip_suffix(['B', 'b'])
                .filter(|rest| rest.ends_with(|c: char| c.is_ascii_alphabetic()))
                .unwrap_or(trimmed);
            let bytes = parse_memory_size(size).map_err(|error| {
                serde::de::Error::custom(format!("invalid size '{text}': {error}"))
            })?;
            u64::try_from(bytes).map_err(serde::de::Error::custom)?
        }
    };
    NonZeroU64::new(bytes)
        .map(Some)
        .ok_or_else(|| serde::de::Error::custom("a size of a merged file cannot be zero"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: &str) -> Result<MergeConfig, serde_json::Error> {
        serde_json::from_str(json)
    }

    #[test]
    fn absent_limits_are_the_defaults() {
        let config = parse("{}").unwrap();
        assert_eq!(config.max_file_rows(), 5_000_000);
        assert_eq!(config.max_file_bytes(), 512 << 20);
    }

    #[test]
    fn a_size_is_a_number_of_bytes_or_has_a_unit() {
        for (written, bytes) in [
            (r#""512MB""#, 512 << 20),
            (r#""512M""#, 512 << 20),
            (r#""1.5gb""#, 3 << 29),
            ("1000", 1000),
            (r#""1000""#, 1000),
        ] {
            let config = parse(&format!(r#"{{"maxFileBytes":{written}}}"#)).unwrap();
            assert_eq!(config.max_file_bytes(), bytes, "{written}");
        }
        assert_eq!(parse(r#"{"maxFileRows":7}"#).unwrap().max_file_rows(), 7);
    }

    #[test]
    fn a_limit_that_is_zero_unknown_or_not_a_size_is_refused() {
        for json in [
            r#"{"maxFileRows":0}"#,
            r#"{"maxFileBytes":0}"#,
            r#"{"maxFileBytes":"0MB"}"#,
            r#"{"maxFileBytes":"5B"}"#,
            r#"{"maxFileBytes":"big"}"#,
            r#"{"maxFileSize":"1GB"}"#,
        ] {
            assert!(parse(json).is_err(), "{json}");
        }
    }
}
