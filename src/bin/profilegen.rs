// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Profile updater — consumes unified-events from Kafka, maintains
//! in-memory profile aggregates, and periodically flushes updated
//! profiles to the `profile-updates` topic.
//!
//! Replaces the Flink Profile Updater job for the `FlareDB` demo. Each
//! incoming event increments counters on the profile keyed by
//! `(tenant_id, canonical_id)`. Every `--flush-interval` seconds, all
//! dirty profiles are published as JSON to the output topic. The
//! profiles table uses upsert with PK `(tenant_id, canonical_id)`, so
//! repeated flushes for the same user produce deduped rows.
//!
//! # Usage
//!
//! ```sh
//! cargo run --bin profilegen -- --flush-interval 10
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use serde::Deserialize;
use tokio::time::sleep;

#[derive(Debug, Parser)]
#[command(
    name = "profilegen",
    version,
    about = "Profile updater — events in, profile snapshots out"
)]
struct Cli {
    /// Kafka broker addresses.
    #[arg(long, default_value = "localhost:19092")]
    brokers: String,

    /// Input topic (unified events).
    #[arg(long, default_value = "unified-events")]
    input_topic: String,

    /// Output topic (profile updates).
    #[arg(long, default_value = "profile-updates")]
    output_topic: String,

    /// Consumer group ID.
    #[arg(long, default_value = "profilegen")]
    group_id: String,

    /// Seconds between profile flushes.
    #[arg(long, default_value_t = 10)]
    flush_interval: u64,
}

#[derive(Debug, Deserialize)]
#[allow(clippy::struct_field_names)]
struct Event {
    canonical_id: String,
    tenant_id: String,
    event_type: String,
    #[serde(default)]
    page_url: String,
    #[serde(default)]
    country: String,
    #[serde(default)]
    device_type: String,
    #[serde(default)]
    browser: String,
    #[serde(default)]
    session_id: String,
    #[serde(default)]
    user_id: String,
}

#[derive(Debug)]
struct Profile {
    canonical_id: String,
    tenant_id: String,
    user_id: String,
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
    seen_sessions: std::collections::HashSet<String>,
    dirty: bool,
}

impl Profile {
    fn new(event: &Event, now: i64) -> Self {
        let mut p = Self {
            canonical_id: event.canonical_id.clone(),
            tenant_id: event.tenant_id.clone(),
            user_id: event.user_id.clone(),
            first_seen: now,
            last_seen: now,
            total_events: 0,
            total_sessions: 0,
            page_views: 0,
            clicks: 0,
            logins: 0,
            feature_uses: 0,
            last_page: String::new(),
            last_country: String::new(),
            last_device: String::new(),
            last_browser: String::new(),
            seen_sessions: std::collections::HashSet::new(),
            dirty: false,
        };
        p.apply(event, now);
        p
    }

    fn apply(&mut self, event: &Event, now: i64) {
        self.last_seen = now;
        self.total_events += 1;
        if !event.user_id.is_empty() {
            self.user_id.clone_from(&event.user_id);
        }

        match event.event_type.as_str() {
            "page_view" => self.page_views += 1,
            "click" => self.clicks += 1,
            "login" | "signup" => self.logins += 1,
            "feature_used" => self.feature_uses += 1,
            _ => {}
        }

        if !event.session_id.is_empty() && self.seen_sessions.insert(event.session_id.clone()) {
            self.total_sessions += 1;
        }

        if !event.page_url.is_empty() {
            self.last_page.clone_from(&event.page_url);
        }
        if !event.country.is_empty() {
            self.last_country.clone_from(&event.country);
        }
        if !event.device_type.is_empty() {
            self.last_device.clone_from(&event.device_type);
        }
        if !event.browser.is_empty() {
            self.last_browser.clone_from(&event.browser);
        }
        self.dirty = true;
    }

    fn to_json(&self) -> String {
        let now_str = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S%.3f");
        format!(
            concat!(
                r#"{{"canonical_id":"{}","tenant_id":"{}","user_id":"{}","#,
                r#""first_seen":{},"last_seen":{},"updated_at":{},"#,
                r#""total_events":{},"total_sessions":{},"#,
                r#""events_1d":{},"events_7d":{},"events_30d":{},"events_90d":{},"#,
                r#""sessions_1d":{},"sessions_7d":{},"sessions_30d":{},"sessions_90d":{},"#,
                r#""avg_session_duration_sec":{},"#,
                r#""page_views":{},"clicks":{},"logins":{},"feature_uses":{},"#,
                r#""last_page":"{}","last_country":"{}","last_device":"{}","last_browser":"{}","#,
                r#""action":"update","timestamp":"{}","trigger":"periodic"}}"#,
            ),
            self.canonical_id,
            self.tenant_id,
            self.user_id,
            self.first_seen,
            self.last_seen,
            self.last_seen,
            self.total_events,
            self.total_sessions,
            self.total_events,
            self.total_events,
            self.total_events,
            self.total_events,
            self.total_sessions,
            self.total_sessions,
            self.total_sessions,
            self.total_sessions,
            if self.total_sessions > 0 { 180 } else { 0 },
            self.page_views,
            self.clicks,
            self.logins,
            self.feature_uses,
            self.last_page,
            self.last_country,
            self.last_device,
            self.last_browser,
            now_str,
        )
    }
}

type ProfileKey = (String, String);

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &cli.brokers)
        .set("group.id", &cli.group_id)
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "true")
        .create()
        .context("failed to create Kafka consumer")?;

    consumer
        .subscribe(&[&cli.input_topic])
        .context("failed to subscribe to input topic")?;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &cli.brokers)
        .set("message.timeout.ms", "5000")
        .set("queue.buffering.max.messages", "100000")
        .set("batch.num.messages", "500")
        .set("linger.ms", "10")
        .create()
        .context("failed to create Kafka producer")?;

    let shutdown = Arc::new(AtomicBool::new(false));
    let events_consumed = Arc::new(AtomicU64::new(0));
    let profiles_flushed = Arc::new(AtomicU64::new(0));

    {
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            tokio::signal::ctrl_c().await.expect("ctrl+c");
            shutdown.store(true, Ordering::Relaxed);
        });
    }

    let mut profiles: HashMap<ProfileKey, Profile> = HashMap::new();
    let flush_interval = Duration::from_secs(cli.flush_interval);
    let mut last_flush = Instant::now();

    println!(
        "profilegen: {} → aggregate → {} (flush every {}s)",
        cli.input_topic, cli.output_topic, cli.flush_interval
    );
    println!("  Ctrl+C to stop\n");

    // Stats reporter.
    {
        let events_consumed = Arc::clone(&events_consumed);
        let profiles_flushed = Arc::clone(&profiles_flushed);
        let shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            let start = Instant::now();
            loop {
                sleep(Duration::from_secs(5)).await;
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }
                let ev = events_consumed.load(Ordering::Relaxed);
                let pf = profiles_flushed.load(Ordering::Relaxed);
                let elapsed = start.elapsed().as_secs();
                eprintln!("[{elapsed:>5}s] events: {ev:>8}  profiles flushed: {pf:>8}");
            }
        });
    }

    loop {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }

        // Poll with a timeout so the flush timer is checked regularly
        // even when few messages arrive.
        match tokio::time::timeout(Duration::from_secs(1), consumer.recv()).await {
            Ok(Ok(msg)) => {
                if let Some(payload) = msg.payload()
                    && let Ok(event) = serde_json::from_slice::<Event>(payload)
                {
                    let now = chrono::Utc::now().timestamp_millis();
                    let key = (event.tenant_id.clone(), event.canonical_id.clone());
                    profiles
                        .entry(key)
                        .and_modify(|p| p.apply(&event, now))
                        .or_insert_with(|| Profile::new(&event, now));
                    events_consumed.fetch_add(1, Ordering::Relaxed);
                }
            }
            Ok(Err(e)) => {
                eprintln!("Consumer error: {e}");
                sleep(Duration::from_millis(100)).await;
            }
            Err(_) => {} // Timeout — proceed to flush check.
        }

        // Flush dirty profiles periodically.
        if last_flush.elapsed() >= flush_interval {
            let mut flushed = 0u64;
            for profile in profiles.values_mut() {
                if !profile.dirty {
                    continue;
                }
                let json = profile.to_json();
                let record = FutureRecord::<(), _>::to(&cli.output_topic).payload(&json);
                if let Ok(fut) = producer.send_result(record) {
                    let _ = fut.await;
                    flushed += 1;
                }
                profile.dirty = false;
            }
            if flushed > 0 {
                profiles_flushed.fetch_add(flushed, Ordering::Relaxed);
                eprintln!(
                    "  Flushed {flushed} profiles ({} unique users tracked)",
                    profiles.len()
                );
            }
            last_flush = Instant::now();
        }
    }

    // Final flush.
    let mut flushed = 0u64;
    for profile in profiles.values_mut() {
        if !profile.dirty {
            continue;
        }
        let json = profile.to_json();
        let record = FutureRecord::<(), _>::to(&cli.output_topic).payload(&json);
        if let Ok(fut) = producer.send_result(record) {
            let _ = fut.await;
            flushed += 1;
        }
    }
    if flushed > 0 {
        profiles_flushed.fetch_add(flushed, Ordering::Relaxed);
    }

    producer
        .flush(Duration::from_secs(5))
        .context("flush timed out")?;

    let ev = events_consumed.load(Ordering::Relaxed);
    let pf = profiles_flushed.load(Ordering::Relaxed);
    eprintln!(
        "Done. Consumed {ev} events, flushed {pf} profile updates, {} unique users",
        profiles.len()
    );
    Ok(())
}
