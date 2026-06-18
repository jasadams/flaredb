//! FLA-108 local load generator.
//!
//! Produces JSON messages to the `profile-updates` (upsert) and `unified-events`
//! (append) Kafka topics, matching `deploy/config/{profiles,events}.json`.
//! Profiles re-use a bounded pool of `canonical_id`s so later messages
//! supersede earlier rows (driving validity-bitmap invalidation on already-
//! flushed, S3-backed segments — the FLA-108 surface). Runs for a fixed
//! duration, then exits.
//!
//! Usage:
//!   cargo run --release --example fla108_load -- \
//!     --brokers localhost:19092 --duration-secs 60 --rate 4000

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};

const TENANTS: [&str; 4] = ["acme", "globex", "initech", "umbrella"];
const COUNTRIES: [&str; 5] = ["US", "DE", "JP", "BR", "GB"];
const DEVICES: [&str; 3] = ["mobile", "desktop", "tablet"];
const BROWSERS: [&str; 4] = ["Chrome", "Firefox", "Safari", "Edge"];
const EVENT_TYPES: [&str; 4] = ["pageview", "click", "login", "feature_use"];
const PAGES: [&str; 5] = ["/home", "/about", "/cart", "/pricing", "/docs"];
/// Default bounded canonical_id pool per tenant — small enough that re-upserts
/// collide and supersede earlier rows. Override with `--ids-per-tenant`: a
/// LARGER pool spreads invalidations across more segments, biasing toward
/// PARTIAL (not full) segment invalidation so segments COMPACT rather than
/// being fully dead-deleted.
const DEFAULT_IDS_PER_TENANT: u64 = 2_000;

fn now_millis() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_millis(),
    )
    .unwrap_or(i64::MAX)
}

/// Cheap deterministic PRNG (xorshift) — avoids pulling in rand's API surface
/// and keeps the load reproducible.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn pick<'a>(&mut self, opts: &[&'a str]) -> &'a str {
        opts[(self.next() as usize) % opts.len()]
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut brokers = "localhost:19092".to_owned();
    let mut duration_secs = 60u64;
    let mut rate = 4_000u64; // messages/sec across both topics
    let mut ids_per_tenant = DEFAULT_IDS_PER_TENANT;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--brokers" => brokers = args.next().expect("--brokers value"),
            "--duration-secs" => {
                duration_secs = args
                    .next()
                    .expect("--duration-secs value")
                    .parse()
                    .expect("duration-secs: u64");
            }
            "--rate" => {
                rate = args
                    .next()
                    .expect("--rate value")
                    .parse()
                    .expect("rate: u64");
            }
            "--ids-per-tenant" => {
                ids_per_tenant = args
                    .next()
                    .expect("--ids-per-tenant value")
                    .parse()
                    .expect("u64");
            }
            other => panic!("unknown arg: {other}"),
        }
    }
    assert!(ids_per_tenant > 0, "--ids-per-tenant must be > 0");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("queue.buffering.max.messages", "1000000")
        .set("linger.ms", "10")
        .create()?;

    println!(
        "fla108_load: brokers={brokers} duration={duration_secs}s rate={rate}/s \
         (profiles upsert pool={ids_per_tenant}/tenant)"
    );

    // Track delivery outcomes so failures aren't silently swallowed.
    let delivered = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let first_err: Arc<std::sync::Mutex<Option<String>>> = Arc::new(std::sync::Mutex::new(None));

    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let start = Instant::now();
    let deadline = start + Duration::from_secs(duration_secs);
    // Per-tick budget; ~2 ticks/sec.
    let per_tick = (rate / 2).max(1);
    let mut produced_profiles = 0u64;
    let mut produced_events = 0u64;
    let mut event_seq = 0u64;

    // Spawn a task per send that awaits the delivery report and tallies the
    // outcome, so a broker/connection failure is counted (and surfaced) rather
    // than silently dropped.
    let spawn_delivery = |fut: rdkafka::producer::DeliveryFuture| {
        let delivered = Arc::clone(&delivered);
        let failed = Arc::clone(&failed);
        let first_err = Arc::clone(&first_err);
        tokio::spawn(async move {
            match fut.await {
                Ok(Ok(_)) => {
                    delivered.fetch_add(1, Ordering::Relaxed);
                }
                Ok(Err((e, _))) => {
                    failed.fetch_add(1, Ordering::Relaxed);
                    let mut slot = first_err.lock().expect("first_err lock");
                    if slot.is_none() {
                        *slot = Some(e.to_string());
                    }
                }
                Err(_canceled) => {
                    failed.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    };

    while Instant::now() < deadline {
        let tick_start = Instant::now();
        for _ in 0..per_tick {
            let tenant = rng.pick(&TENANTS);
            let cid_num = rng.next() % ids_per_tenant;
            let canonical_id = format!("u{cid_num}");
            let ts = now_millis();

            // ~40% profile upserts, ~60% event appends.
            if rng.next() % 5 < 2 {
                let payload = serde_json::json!({
                    "tenant_id": tenant,
                    "canonical_id": canonical_id,
                    "last_country": rng.pick(&COUNTRIES),
                    "last_device": rng.pick(&DEVICES),
                    "last_browser": rng.pick(&BROWSERS),
                    "total_events": (cid_num as i64) % 500,
                    "events_1d": (rng.next() % 50) as i64,
                    "updated_at": ts,
                    "last_seen": ts,
                })
                .to_string();
                let key = format!("{tenant}:{canonical_id}");
                match producer.send_result(
                    FutureRecord::to("profile-updates")
                        .payload(&payload)
                        .key(&key),
                ) {
                    Ok(fut) => spawn_delivery(fut),
                    Err((e, _)) => {
                        failed.fetch_add(1, Ordering::Relaxed);
                        let mut slot = first_err.lock().expect("first_err lock");
                        if slot.is_none() {
                            *slot = Some(format!("enqueue: {e}"));
                        }
                    }
                }
                produced_profiles += 1;
            } else {
                event_seq += 1;
                let payload = serde_json::json!({
                    "event_id": format!("{tenant}-{event_seq}"),
                    "event_type": rng.pick(&EVENT_TYPES),
                    "tenant_id": tenant,
                    "event_time": ts,
                    "canonical_id": canonical_id,
                    "session_id": format!("s{}", rng.next() % 100_000),
                    "country": rng.pick(&COUNTRIES),
                    "device_type": rng.pick(&DEVICES),
                    "browser": rng.pick(&BROWSERS),
                    "page_url": rng.pick(&PAGES),
                })
                .to_string();
                match producer.send_result(
                    FutureRecord::to("unified-events")
                        .payload(&payload)
                        .key(&canonical_id),
                ) {
                    Ok(fut) => spawn_delivery(fut),
                    Err((e, _)) => {
                        failed.fetch_add(1, Ordering::Relaxed);
                        let mut slot = first_err.lock().expect("first_err lock");
                        if slot.is_none() {
                            *slot = Some(format!("enqueue: {e}"));
                        }
                    }
                }
                produced_events += 1;
            }
        }
        // Pace to ~2 ticks/sec.
        let elapsed = tick_start.elapsed();
        if elapsed < Duration::from_millis(500) {
            tokio::time::sleep(Duration::from_millis(500) - elapsed).await;
        }
    }

    // Flush outstanding messages, then give delivery-report tasks a moment.
    let flush_res = tokio::task::spawn_blocking(move || {
        use rdkafka::producer::Producer;
        producer.flush(Duration::from_secs(15))
    })
    .await
    .expect("flush task");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let err_note = first_err
        .lock()
        .expect("first_err lock")
        .clone()
        .map_or_else(|| "none".to_owned(), |e| e);
    println!(
        "fla108_load done: enqueued profiles={produced_profiles} events={produced_events} | \
         delivered={} failed={} | flush={flush_res:?} | first_err={err_note} | {:.1}s",
        delivered.load(Ordering::Relaxed),
        failed.load(Ordering::Relaxed),
        start.elapsed().as_secs_f64()
    );
    Ok(())
}
