// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Profile update generator for testing upsert ingestion.
//!
//! Produces JSON profile updates to a Kafka topic. Each update carries a
//! `(tenant_id, canonical_id)` primary key with incrementing activity
//! counters, simulating the Flink Profile Updater that aggregates user
//! activity into rolling profile snapshots.
//!
//! The generator maintains a pool of canonical IDs per tenant. On each
//! tick it picks a random user, increments their stats, and publishes
//! the full profile. The upsert table should dedup these by PK so that
//! `SELECT COUNT(*) FROM profiles` returns the number of distinct users,
//! not the number of updates sent.
//!
//! # Usage
//!
//! ```sh
//! cargo run --bin profilegen -- --ups 50 --users 500
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use rand::Rng;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use tokio::time::sleep;
use uuid::Uuid;

/// Profile update generator — produce synthetic profile snapshots to Kafka.
#[derive(Debug, Parser)]
#[command(name = "profilegen", version, about)]
struct Cli {
    /// Updates per second to generate.
    #[arg(long, default_value_t = 50)]
    ups: u64,

    /// Kafka topic to publish to.
    #[arg(long, default_value = "profile-updates")]
    topic: String,

    /// Kafka broker addresses.
    #[arg(long, default_value = "localhost:19092")]
    brokers: String,

    /// Number of distinct users per tenant.
    #[arg(long, default_value_t = 500)]
    users: usize,

    /// Duration to run in seconds (0 = run until Ctrl+C).
    #[arg(long, default_value_t = 0)]
    duration: u64,
}

const TENANTS: &[&str] = &["acme-corp", "globex-inc"];

const COUNTRIES: &[&str] = &["US", "GB", "DE", "FR", "JP", "AU", "CA", "BR"];
const DEVICES: &[&str] = &["desktop", "mobile", "tablet"];
const BROWSERS: &[&str] = &["Chrome", "Firefox", "Safari", "Edge"];
const PAGES: &[&str] = &[
    "/dashboard",
    "/settings",
    "/docs",
    "/pricing",
    "/blog",
    "/api",
];

fn pick<'a>(rng: &mut impl Rng, choices: &'a [&str]) -> &'a str {
    choices[rng.random_range(0..choices.len())]
}

struct UserProfile {
    canonical_id: String,
    tenant_id: String,
    user_id: Option<String>,
    first_seen: i64,
    last_seen: i64,
    total_events: i64,
    total_sessions: i64,
    page_views: i64,
    clicks: i64,
    logins: i64,
    feature_uses: i64,
    last_page: String,
    last_country: String,
    last_device: String,
    last_browser: String,
}

impl UserProfile {
    fn to_json(&self, now: i64) -> String {
        let user_id = self
            .user_id
            .as_deref()
            .map_or(String::new(), str::to_owned);
        format!(
            r#"{{"canonical_id":"{}","tenant_id":"{}","user_id":"{}","first_seen":{},"last_seen":{},"updated_at":{},"total_events":{},"total_sessions":{},"events_1d":{},"events_7d":{},"events_30d":{},"events_90d":{},"sessions_1d":{},"sessions_7d":{},"sessions_30d":{},"sessions_90d":{},"avg_session_duration_sec":{},"page_views":{},"clicks":{},"logins":{},"feature_uses":{},"last_page":"{}","last_country":"{}","last_device":"{}","last_browser":"{}","action":"update","timestamp":"{}","trigger":"periodic"}}"#,
            self.canonical_id,
            self.tenant_id,
            user_id,
            self.first_seen,
            self.last_seen,
            now,
            self.total_events,
            self.total_sessions,
            self.total_events / 4,  // events_1d approximation
            self.total_events / 2,  // events_7d
            self.total_events,      // events_30d
            self.total_events,      // events_90d
            self.total_sessions / 4,
            self.total_sessions / 2,
            self.total_sessions,
            self.total_sessions,
            180 + (self.total_sessions % 300),
            self.page_views,
            self.clicks,
            self.logins,
            self.feature_uses,
            self.last_page,
            self.last_country,
            self.last_device,
            self.last_browser,
            chrono::Utc::now().format("%Y-%m-%d %H:%M:%S%.3f"),
        )
    }
}

fn build_user_pool(
    rng: &mut impl Rng,
    users_per_tenant: usize,
) -> HashMap<String, Vec<UserProfile>> {
    let now = chrono::Utc::now().timestamp_millis();
    let mut pool = HashMap::new();

    for tenant in TENANTS {
        let mut users = Vec::with_capacity(users_per_tenant);
        for _ in 0..users_per_tenant {
            let canonical_id = Uuid::new_v4().to_string();
            let has_user_id = rng.random_bool(0.6);
            users.push(UserProfile {
                canonical_id,
                tenant_id: (*tenant).to_owned(),
                user_id: if has_user_id {
                    Some(format!("user-{}", rng.random_range(1000..9999)))
                } else {
                    None
                },
                first_seen: now - rng.random_range(86_400_000..2_592_000_000),
                last_seen: now,
                total_events: rng.random_range(1..50),
                total_sessions: rng.random_range(1..20),
                page_views: rng.random_range(0..30),
                clicks: rng.random_range(0..15),
                logins: rng.random_range(0..5),
                feature_uses: rng.random_range(0..10),
                last_page: pick(rng, PAGES).to_owned(),
                last_country: pick(rng, COUNTRIES).to_owned(),
                last_device: pick(rng, DEVICES).to_owned(),
                last_browser: pick(rng, BROWSERS).to_owned(),
            });
        }
        pool.insert((*tenant).to_owned(), users);
    }

    pool
}

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &cli.brokers)
        .set("message.timeout.ms", "5000")
        .set("queue.buffering.max.messages", "100000")
        .set("batch.num.messages", "500")
        .set("linger.ms", "5")
        .create()
        .context("failed to create Kafka producer")?;

    let shutdown = Arc::new(AtomicBool::new(false));
    let sent = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));

    {
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            tokio::signal::ctrl_c()
                .await
                .expect("failed to listen for ctrl+c");
            shutdown.store(true, Ordering::Relaxed);
        });
    }

    let mut rng = rand::rng();
    let mut pool = build_user_pool(&mut rng, cli.users);
    let total_users = TENANTS.len() * cli.users;

    println!(
        "profilegen: sending {} updates/sec to {} (topic: {})",
        cli.ups, cli.brokers, cli.topic
    );
    println!(
        "  {} users across {} tenants ({} per tenant)",
        total_users,
        TENANTS.len(),
        cli.users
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
                eprintln!(
                    "[{elapsed:>5}s] sent: {current:>10}  rate: {rate:>6}/s  errors: {err}  (unique users: {total_users})"
                );
            }
        });
    }

    let start = Instant::now();
    let interval =
        Duration::from_secs_f64(1.0 / f64::from(u32::try_from(cli.ups).unwrap_or(u32::MAX)));
    let mut next_send = Instant::now();

    loop {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        if cli.duration > 0 && start.elapsed().as_secs() >= cli.duration {
            break;
        }

        let tenant = TENANTS[rng.random_range(0..TENANTS.len())];
        let users = pool.get_mut(tenant).unwrap();
        let user_idx = rng.random_range(0..users.len());
        let user = &mut users[user_idx];

        // Increment activity — simulates a profile update from new events.
        let now = chrono::Utc::now().timestamp_millis();
        user.last_seen = now;
        user.total_events += rng.random_range(1..5);
        user.total_sessions += i64::from(rng.random_bool(0.3));
        user.page_views += rng.random_range(0..3);
        user.clicks += i64::from(rng.random_bool(0.4));
        user.logins += i64::from(rng.random_bool(0.1));
        user.feature_uses += i64::from(rng.random_bool(0.2));
        user.last_page = pick(&mut rng, PAGES).to_owned();
        user.last_country = pick(&mut rng, COUNTRIES).to_owned();
        user.last_device = pick(&mut rng, DEVICES).to_owned();
        user.last_browser = pick(&mut rng, BROWSERS).to_owned();

        let json = user.to_json(now);
        let record = FutureRecord::<(), _>::to(&cli.topic).payload(&json);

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
        let now_inst = Instant::now();
        if next_send > now_inst {
            sleep(next_send - now_inst).await;
        }
    }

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
        "Done. Sent {total} updates in {:.1}s ({rate:.0}/sec), {err} errors",
        elapsed.as_secs_f64(),
    );

    Ok(())
}
