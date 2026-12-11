#!/usr/bin/env python3
"""Print N deterministic FLA-200-shaped event JSON lines (one per line) to stdout.

The shape matches deploy/config/events.json: the same columns, string lengths and
null mix as the `unified-events` topic of the FLA-200 benchmark. Seeded, so every
run produces the same bytes.
"""
import json
import random
import sys

n = int(sys.argv[1])
rng = random.Random(42)
tenants = [f"tenant-{i}" for i in range(5)]
types = ["page_view", "click", "feature_used", "form_submit", "scroll", "identify"]
devices = ["desktop", "mobile", "tablet"]
browsers = ["chrome", "safari", "firefox", "edge"]
countries = ["US", "GB", "DE", "FR", "IN", "BR", "JP", "CA"]
oses = ["macos", "windows", "linux", "ios", "android"]
users = [f"canon-{i:08x}" for i in range(50_000)]
start_ms = 1_788_220_800_000  # 2026-09-01T00:00:00Z

out = sys.stdout
for i in range(n):
    canon = users[rng.randrange(len(users))]
    row = {
        "event_id": f"evt-{i:012d}-{rng.getrandbits(48):012x}",
        "event_type": types[rng.randrange(len(types))],
        "tenant_id": tenants[rng.randrange(len(tenants))],
        "event_time": start_ms + i * 300 + rng.randrange(300),
        "canonical_id": canon,
        "anonymous_id": f"anon-{rng.getrandbits(64):016x}",
        "session_id": f"sess-{rng.getrandbits(40):010x}" if rng.random() < 0.95 else None,
        "user_id": f"user-{canon[-8:]}" if rng.random() < 0.4 else None,
        "page_url": f"https://app.example.com/{rng.choice(['dashboard', 'reports', 'settings', 'billing'])}/{rng.randrange(500)}",
        "device_type": devices[rng.randrange(len(devices))],
        "browser": browsers[rng.randrange(len(browsers))],
        "country": countries[rng.randrange(len(countries))],
        "referrer": "https://www.example.com/search?q=" + str(rng.randrange(10_000)) if rng.random() < 0.5 else None,
        "element_id": f"el-{rng.randrange(2000)}" if rng.random() < 0.6 else None,
        "feature_name": f"feature-{rng.randrange(60)}" if rng.random() < 0.3 else None,
        "os": oses[rng.randrange(len(oses))],
        "properties": json.dumps({"plan": rng.choice(["free", "pro", "team"]), "seats": rng.randrange(1, 200), "ab": rng.choice(["a", "b"])}),
    }
    out.write(json.dumps(row, separators=(",", ":")))
    out.write("\n")
