// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Clickstream event generator for testing rust-olap real-time ingestion.
//!
//! Produces JSON events to a Kafka topic at a configurable rate.
//!
//! # Usage
//!
//! ```sh
//! cargo run --bin clickgen -- --eps 1000 --topic clickstream
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Parser;
use rand::Rng;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use tokio::time::sleep;

/// Clickstream event generator — produce synthetic click events to Kafka.
#[derive(Debug, Parser)]
#[command(name = "clickgen", version, about)]
struct Cli {
    /// Events per second to generate.
    #[arg(long)]
    eps: u64,

    /// Kafka topic to publish to.
    #[arg(long, default_value = "clickstream")]
    topic: String,

    /// Kafka broker addresses (comma-separated).
    #[arg(long, default_value = "localhost:9092")]
    brokers: String,

    /// Number of distinct simulated users.
    #[arg(long, default_value_t = 1000)]
    users: u32,

    /// Duration to run in seconds (0 = run until Ctrl+C).
    #[arg(long, default_value_t = 0)]
    duration: u64,

    /// Write a seed CSV with sample rows then exit — bootstrap the table
    /// schema in rust-olap before starting ingestion.
    #[arg(long)]
    seed: Option<PathBuf>,
}

const EVENT_TYPES: &[&str] = &[
    "page_view",
    "click",
    "scroll",
    "form_submit",
    "add_to_cart",
    "purchase",
    "search",
    "video_play",
];

const PAGES: &[&str] = &[
    "/",
    "/products",
    "/products/detail",
    "/cart",
    "/checkout",
    "/account",
    "/search",
    "/blog",
    "/blog/post",
    "/about",
    "/contact",
    "/pricing",
    "/docs",
    "/docs/getting-started",
    "/docs/api-reference",
];

const REFERRERS: &[&str] = &[
    "https://google.com",
    "https://bing.com",
    "https://twitter.com",
    "https://reddit.com",
    "https://hackernews.com",
    "https://linkedin.com",
    "direct",
    "direct",
    "direct",
];

const DEVICES: &[&str] = &["desktop", "mobile", "tablet"];

const BROWSERS: &[&str] = &["Chrome", "Firefox", "Safari", "Edge"];

const COUNTRIES: &[&str] = &["US", "GB", "DE", "FR", "JP", "AU", "CA", "BR", "IN", "KR"];

const CITIES: &[&str] = &[
    "New York",
    "London",
    "Berlin",
    "Paris",
    "Tokyo",
    "Sydney",
    "Toronto",
    "Sao Paulo",
    "Mumbai",
    "Seoul",
];

fn pick<'a>(rng: &mut impl Rng, choices: &'a [&str]) -> &'a str {
    choices[rng.random_range(0..choices.len())]
}

fn generate_event(rng: &mut impl Rng, user_count: u32) -> String {
    let user_id = rng.random_range(1..=user_count);
    let session_id = rng.random_range(1..=user_count * 3);
    let event_type = pick(rng, EVENT_TYPES);
    let page_url = pick(rng, PAGES);
    let referrer = pick(rng, REFERRERS);
    let device = pick(rng, DEVICES);
    let browser = pick(rng, BROWSERS);
    let country = pick(rng, COUNTRIES);
    let city = pick(rng, CITIES);
    let duration_ms = rng.random_range(100..30_000);
    let timestamp = chrono::Utc::now().timestamp_millis();

    format!(
        r#"{{"user_id":{user_id},"session_id":{session_id},"event_type":"{event_type}","page_url":"{page_url}","referrer":"{referrer}","device":"{device}","browser":"{browser}","country":"{country}","city":"{city}","duration_ms":{duration_ms},"timestamp":{timestamp}}}"#
    )
}

const SEED_ROW_COUNT: usize = 100;

fn write_seed_csv(path: &PathBuf, user_count: u32) -> Result<()> {
    use std::io::Write;

    if path.exists() {
        bail!("seed file already exists: {}", path.display());
    }

    let mut rng = rand::rng();
    let mut file = std::fs::File::create(path)
        .with_context(|| format!("failed to create {}", path.display()))?;

    writeln!(
        file,
        "user_id,session_id,event_type,page_url,referrer,device,browser,country,city,duration_ms,timestamp"
    )?;

    for _ in 0..SEED_ROW_COUNT {
        let user_id = rng.random_range(1..=user_count);
        let session_id = rng.random_range(1..=user_count * 3);
        let event_type = pick(&mut rng, EVENT_TYPES);
        let page_url = pick(&mut rng, PAGES);
        let referrer = pick(&mut rng, REFERRERS);
        let device = pick(&mut rng, DEVICES);
        let browser = pick(&mut rng, BROWSERS);
        let country = pick(&mut rng, COUNTRIES);
        let city = pick(&mut rng, CITIES);
        let duration_ms = rng.random_range(100..30_000);
        let timestamp = chrono::Utc::now().timestamp_millis();

        writeln!(
            file,
            "{user_id},{session_id},{event_type},{page_url},{referrer},{device},{browser},{country},{city},{duration_ms},{timestamp}"
        )?;
    }

    println!("Wrote {SEED_ROW_COUNT} rows to {}", path.display());
    println!("\nBootstrap the table in rust-olap:");
    println!("  sql> .load {} clickstream", path.display());
    println!("  sql> .ingest clickstream clickstream");

    Ok(())
}

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    if let Some(ref seed_path) = cli.seed {
        return write_seed_csv(seed_path, cli.users);
    }

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &cli.brokers)
        .set("message.timeout.ms", "5000")
        .set("queue.buffering.max.messages", "100000")
        .set("batch.num.messages", "1000")
        .set("linger.ms", "5")
        .create()
        .context("failed to create Kafka producer")?;

    let shutdown = Arc::new(AtomicBool::new(false));
    let sent = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));

    // Handle Ctrl+C.
    {
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            tokio::signal::ctrl_c()
                .await
                .expect("failed to listen for ctrl+c");
            shutdown.store(true, Ordering::Relaxed);
        });
    }

    println!(
        "clickgen: sending {} events/sec to {} (topic: {})",
        cli.eps, cli.brokers, cli.topic
    );
    println!(
        "  users: {}  duration: {}",
        cli.users,
        if cli.duration == 0 {
            "unlimited".to_owned()
        } else {
            format!("{}s", cli.duration)
        }
    );
    println!("  Ctrl+C to stop\n");

    // Stats reporter.
    {
        let sent = Arc::clone(&sent);
        let errors = Arc::clone(&errors);
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            let mut last_sent: u64 = 0;
            let start = Instant::now();
            loop {
                sleep(Duration::from_secs(1)).await;
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }
                let current = sent.load(Ordering::Relaxed);
                let err = errors.load(Ordering::Relaxed);
                let rate = current - last_sent;
                let elapsed = start.elapsed().as_secs();
                last_sent = current;
                eprintln!("[{elapsed:>5}s] sent: {current:>10}  rate: {rate:>6}/s  errors: {err}");
            }
        });
    }

    let start = Instant::now();
    let interval =
        Duration::from_secs_f64(1.0 / f64::from(u32::try_from(cli.eps).unwrap_or(u32::MAX)));
    let mut rng = rand::rng();
    let mut next_send = Instant::now();

    loop {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        if cli.duration > 0 && start.elapsed().as_secs() >= cli.duration {
            break;
        }

        let event = generate_event(&mut rng, cli.users);

        let record = FutureRecord::<(), _>::to(&cli.topic).payload(&event);

        // Use send_result to queue the message synchronously into rdkafka's
        // internal buffer. This lets rdkafka batch messages (linger.ms +
        // batch.num.messages) instead of round-tripping to the broker per send.
        match producer.send_result(record) {
            Ok(fut) => {
                let sent_clone = Arc::clone(&sent);
                let errors_clone = Arc::clone(&errors);
                tokio::spawn(async move {
                    if fut.await.is_err() {
                        errors_clone.fetch_add(1, Ordering::Relaxed);
                    } else {
                        sent_clone.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
            Err((e, _)) => {
                errors.fetch_add(1, Ordering::Relaxed);
                if errors.load(Ordering::Relaxed) <= 5 {
                    eprintln!("Kafka queue error: {e}");
                }
            }
        }

        next_send += interval;
        let now = Instant::now();
        if next_send > now {
            sleep(next_send - now).await;
        }
    }

    // Flush remaining messages.
    eprintln!("\nShutting down, flushing pending messages...");
    producer
        .flush(Duration::from_secs(5))
        .context("flush timed out")?;

    let total = sent.load(Ordering::Relaxed);
    let err = errors.load(Ordering::Relaxed);
    let elapsed = start.elapsed();
    #[expect(clippy::cast_precision_loss, reason = "display-only rate calculation")]
    let rate = total as f64 / elapsed.as_secs_f64();
    eprintln!(
        "Done. Sent {total} events in {:.1}s ({rate:.0} events/sec), {err} errors",
        elapsed.as_secs_f64(),
    );

    Ok(())
}
