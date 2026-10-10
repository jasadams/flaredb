#!/usr/bin/env python3
"""Generate frozen FLA-147 fixtures; this does not measure or claim results."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

TABLES = ("events", "profiles", "sessions")
ROWS_PER_SEGMENT = 4000
HISTORY_SEGMENTS = (156, 624)
PAYLOAD_BYTES = 2048
BASE_TIME = 1780272000000


def record(table, sequence):
    identity = f"{table}-{sequence:012d}"
    # Unique deterministic values defeat dictionary sharing across history.
    token = hashlib.sha256(identity.encode()).hexdigest()
    payload = (token * 32)[:PAYLOAD_BYTES]
    common = {"tenant_id": f"tenant-{sequence % 4}", "canonical_id": identity,
              "country": ("US", "DE", "JP", "BR")[sequence % 4],
              "device_type": ("mobile", "desktop")[sequence % 2],
              "browser": ("Chrome", "Firefox")[sequence % 2], "payload": payload}
    if table == "events":
        common.update(event_id=identity, event_type="pageview", event_time=BASE_TIME + sequence,
                      session_id=f"session-{sequence}", page_url="/home")
    elif table == "profiles":
        common.update(first_seen=BASE_TIME + sequence, updated_at=BASE_TIME + sequence,
                      total_events=sequence % 100, total_sessions=sequence % 20)
    else:
        common.update(session_id=identity, start_time=BASE_TIME + sequence,
                      end_time=BASE_TIME + sequence + 1000, duration_sec=1, event_count=2)
    return common


def configs(destination, prefix):
    root = Path(__file__).resolve().parents[2]
    destination.mkdir(parents=True, exist_ok=True)
    for table in TABLES:
        config = json.loads((root / "deploy" / "config" / f"{table}.json").read_text())
        config["schema"].append({"name": "payload", "type": "Utf8", "nullable": False})
        config["ingestionConfig"].update(topic=f"{prefix}-{table}", brokers="127.0.0.1:39192",
                                        maxRowsPerSegment=ROWS_PER_SEGMENT,
                                        maxSegmentDurationSecs=86400,
                                        maxSegmentBytes=64 * 1024 * 1024)
        (destination / f"{table}.json").write_text(json.dumps(config, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configs", type=Path)
    parser.add_argument("--prefix", default="fla147")
    parser.add_argument("--table", choices=TABLES)
    parser.add_argument("--segments", type=int, choices=HISTORY_SEGMENTS)
    parser.add_argument("--start", type=int, default=0)
    parser.add_argument("--rows", type=int)
    args = parser.parse_args()
    if args.configs:
        configs(args.configs, args.prefix)
        return
    if not args.table or (args.rows is None and args.segments is None):
        parser.error("record output requires --table and --segments or --rows")
    count = args.rows if args.rows is not None else args.segments // 3 * ROWS_PER_SEGMENT
    for sequence in range(args.start, args.start + count):
        sys.stdout.write(json.dumps(record(args.table, sequence), separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
