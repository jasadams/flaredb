#![allow(clippy::cast_possible_wrap)]
use std::io::{BufWriter, Write};

use rand::Rng;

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
const EVENT_TYPES: &[&str] = &[
    "page_view",
    "click",
    "scroll",
    "form_submit",
    "video_play",
    "add_to_cart",
    "purchase",
    "signup",
    "login",
    "search",
];
const DEVICES: &[&str] = &["desktop", "mobile", "tablet"];
const BROWSERS: &[&str] = &["Chrome", "Firefox", "Safari", "Edge"];

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let total_rows: usize = args
        .get(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000_000);
    let output_path = args.get(2).map_or("/tmp/bench_events.csv", String::as_str);

    let file = std::fs::File::create(output_path).expect("failed to create output file");
    let mut w = BufWriter::new(file);

    writeln!(
        w,
        "user_id,session_id,event_type,page_url,device,browser,country,city,duration_ms,timestamp"
    )
    .unwrap();

    let mut rng = rand::rng();
    let ts_base = 1_700_000_000_000_i64;

    for i in 0..total_rows {
        let user_id = rng.random_range(1..=10_000);
        let session_id = rng.random_range(1..=30_000);
        let event_type = EVENT_TYPES[rng.random_range(0..EVENT_TYPES.len())];
        let device = DEVICES[rng.random_range(0..DEVICES.len())];
        let browser = BROWSERS[rng.random_range(0..BROWSERS.len())];
        let country = COUNTRIES[rng.random_range(0..COUNTRIES.len())];
        let city = CITIES[rng.random_range(0..CITIES.len())];
        let duration_ms = rng.random_range(100..30_000);
        let timestamp = ts_base + i as i64;

        writeln!(
            w,
            "{user_id},{session_id},{event_type},/home,{device},{browser},{country},{city},{duration_ms},{timestamp}"
        )
        .unwrap();

        if (i + 1) % 1_000_000 == 0 {
            eprintln!("Generated {} / {} rows", i + 1, total_rows);
        }
    }

    w.flush().unwrap();
    eprintln!("Wrote {total_rows} rows to {output_path}");
}
