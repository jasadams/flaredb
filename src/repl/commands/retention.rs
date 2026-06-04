use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};

use rust_olap::catalog::Catalog;

pub fn handle_retention(catalog: &Arc<RwLock<Catalog>>, rest: &str) -> Result<()> {
    if rest.is_empty() {
        println!("Usage: .retention <table> <duration>  (e.g. 90d, 24h, 30m)");
        println!("       .retention <table> off         (clear retention)");
        println!("       .retention <table>             (show current)");
        return Ok(());
    }

    let parts: Vec<&str> = rest.split_whitespace().collect();
    let table_name = parts[0];

    if parts.len() > 2 {
        bail!("unexpected extra arguments: {}", parts[2..].join(" "));
    }

    if parts.len() == 1 {
        handle_retention_show(catalog, table_name)?;
    } else if parts[1].eq_ignore_ascii_case("off") {
        handle_retention_clear(catalog, table_name)?;
    } else {
        handle_retention_set(catalog, table_name, parts[1])?;
    }

    Ok(())
}

fn handle_retention_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?;
    let retention = table.retention_period().copied();
    drop(cat);

    match retention {
        Some(period) => {
            println!(
                "Retention period for '{table_name}': {}",
                format_duration(&period)
            );
        }
        None => {
            println!("No retention period set for '{table_name}'.");
        }
    }

    Ok(())
}

fn handle_retention_set(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    duration_str: &str,
) -> Result<()> {
    let period = parse_duration(duration_str)?;

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.set_retention_period(table_name, period)?;
        cat.save()
            .context("failed to save catalog after setting retention period")?;
    }

    println!(
        "Retention period set for '{table_name}': {}",
        format_duration(&period)
    );

    Ok(())
}

fn handle_retention_clear(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.clear_retention_period(table_name)?;
        cat.save()
            .context("failed to save catalog after clearing retention period")?;
    }

    println!("Retention period cleared for '{table_name}'");
    Ok(())
}

/// Parse a human-friendly duration string like `90d`, `24h`, or `30m`.
///
/// Supported suffixes:
/// - `d` — days
/// - `h` — hours
/// - `m` — minutes
pub fn parse_duration(s: &str) -> Result<chrono::Duration> {
    let s = s.trim();
    if s.len() < 2 {
        bail!("invalid duration '{s}': expected a number followed by d, h, or m");
    }

    let (num_str, suffix) = s.split_at(s.len() - 1);
    let value: i64 = num_str
        .parse()
        .with_context(|| format!("invalid duration number: '{num_str}'"))?;

    if value <= 0 {
        bail!("duration must be positive, got '{s}'");
    }

    let duration = match suffix {
        "d" => chrono::Duration::try_days(value),
        "h" => chrono::Duration::try_hours(value),
        "m" => chrono::Duration::try_minutes(value),
        _ => bail!("unknown duration suffix '{suffix}': expected d, h, or m"),
    };

    duration.with_context(|| format!("duration overflow for '{s}'"))
}

/// Format a `chrono::Duration` for display (e.g. "90 days", "24 hours").
pub fn format_duration(d: &chrono::Duration) -> String {
    let total_secs = d.num_seconds();
    if total_secs % (24 * 3600) == 0 {
        let days = total_secs / (24 * 3600);
        if days == 1 {
            "1 day".to_owned()
        } else {
            format!("{days} days")
        }
    } else if total_secs % 3600 == 0 {
        let hours = total_secs / 3600;
        if hours == 1 {
            "1 hour".to_owned()
        } else {
            format!("{hours} hours")
        }
    } else if total_secs % 60 == 0 {
        let minutes = total_secs / 60;
        if minutes == 1 {
            "1 minute".to_owned()
        } else {
            format!("{minutes} minutes")
        }
    } else {
        format!("{total_secs} seconds")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_duration_days() {
        let d = parse_duration("90d").expect("should parse 90d");
        assert_eq!(
            d.num_seconds(),
            90 * 86400,
            "90d should be 90*86400 seconds"
        );
    }

    #[test]
    fn parse_duration_hours() {
        let d = parse_duration("24h").expect("should parse 24h");
        assert_eq!(d.num_seconds(), 24 * 3600, "24h should be 24*3600 seconds");
    }

    #[test]
    fn parse_duration_minutes() {
        let d = parse_duration("30m").expect("should parse 30m");
        assert_eq!(d.num_seconds(), 1800, "30m should be 1800 seconds");
    }

    #[test]
    fn parse_duration_rejects_zero() {
        let result = parse_duration("0d");
        assert!(result.is_err(), "0d should be rejected");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("positive"),
            "error should mention 'positive', got: {err}"
        );
    }

    #[test]
    fn parse_duration_rejects_unknown_suffix() {
        let result = parse_duration("10s");
        assert!(result.is_err(), "10s should be rejected (unknown suffix)");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("unknown duration suffix"),
            "error should mention unknown suffix, got: {err}"
        );
    }

    #[test]
    fn parse_duration_rejects_too_short() {
        let result = parse_duration("d");
        assert!(result.is_err(), "'d' alone should be rejected");
    }

    #[test]
    fn format_duration_days() {
        let d = chrono::Duration::try_days(2).expect("valid duration");
        assert_eq!(format_duration(&d), "2 days");
    }

    #[test]
    fn format_duration_singular() {
        let d = chrono::Duration::try_days(1).expect("valid duration");
        assert_eq!(format_duration(&d), "1 day");
    }
}
