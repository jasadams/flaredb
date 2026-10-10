#!/usr/bin/env python3
"""Fixed-rate concurrent event/profile/session producer for the FLA-147 lab."""
import argparse
import json
import subprocess
import time

from fla147_fixture import BASE_TIME, TABLES, record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--history-rows-per-table", required=True, type=int)
    parser.add_argument("--rate", type=int, default=4000)
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--container", default="fla147-redpanda-20261005")
    args = parser.parse_args()
    producers = {}
    counts = {table: 0 for table in TABLES}
    started = time.monotonic()
    first_submit = None
    last_submit = None
    maximum_schedule_lag = 0.0
    schedule_samples = 0
    try:
        for table in TABLES:
            producers[table] = subprocess.Popen([
                "podman", "exec", "-i", args.container, "rpk", "topic", "produce",
                f"{args.prefix}-{table}", "-X", "brokers=127.0.0.1:39192",
                "--output-format", "", "--delivery-timeout", "30s",
            ], stdin=subprocess.PIPE, text=True)
        startup_done = time.monotonic()
        for index in range(args.rate * args.seconds):
            table = TABLES[index % len(TABLES)]
            sequence = counts[table]
            source = sequence % 8000 if table == "profiles" else args.history_rows_per_table + sequence
            value = record(table, source)
            if table == "profiles":
                value["updated_at"] = BASE_TIME + args.history_rows_per_table + sequence
            producers[table].stdin.write(json.dumps(value, separators=(",", ":")) + "\n")
            last_submit = time.monotonic()
            if first_submit is None:
                first_submit = last_submit
            counts[table] += 1
            if index % 100 == 99:
                for producer in producers.values():
                    producer.stdin.flush()
                last_submit = time.monotonic()
                target = started + (index + 1) / args.rate
                observed = time.monotonic()
                maximum_schedule_lag = max(maximum_schedule_lag, observed - target)
                schedule_samples += 1
                delay = target - observed
                if delay > 0:
                    time.sleep(delay)
        delay = started + args.seconds - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        submission_done = time.monotonic()
        for producer in producers.values():
            producer.stdin.close()
        outcomes = {table: producer.wait() for table, producer in producers.items()}
        failures = [table for table, returncode in outcomes.items() if returncode != 0]
        delivery_done = time.monotonic()
        submitted = sum(counts.values())
        interval = last_submit - first_submit if first_submit is not None else 0
        print(json.dumps({"requested_rate": args.rate, "requested_seconds": args.seconds,
                          "elapsed_seconds": delivery_done - started,
                          "startup_seconds": startup_done - started,
                          "submission_seconds": submission_done - startup_done,
                          "delivery_drain_seconds": delivery_done - submission_done,
                          "first_submission_elapsed_seconds": None if first_submit is None else first_submit - started,
                          "last_submission_elapsed_seconds": None if last_submit is None else last_submit - started,
                          "actual_submission_records_per_second": (submitted - 1) / interval if interval > 0 else None,
                          "scheduled_window_elapsed_seconds": submission_done - started,
                          "maximum_schedule_lag_seconds": maximum_schedule_lag,
                          "schedule_samples": schedule_samples,
                          "producer_returncodes": outcomes,
                          "submitted_records": counts, "failed_producers": failures}, sort_keys=True))
        if failures:
            raise RuntimeError(f"delivery failed for {failures}")
    except BaseException as error:
        print(json.dumps({"error": str(error), "submitted_records": counts,
                          "elapsed_seconds": time.monotonic() - started,
                          "producer_returncodes": {table: producer.poll() for table, producer in producers.items()}}, sort_keys=True))
        raise
    finally:
        for producer in producers.values():
            if producer.poll() is None:
                producer.terminate()
                producer.wait()


if __name__ == "__main__":
    main()
