# Kafka ingest throughput (FLA-214)

How fast one table ingests one single-partition Kafka topic, and where the time goes. The
benchmark runs in about a minute and is repeatable; run it again after any change to the
ingestion loop, the consumer settings or the mutable segment.

## Run it

```bash
scripts/dev-build cargo build --locked --release --bin rust-olap
benchmarks/ingest_throughput.sh                      # 300,000 events, segments of 100,000
benchmarks/ingest_throughput.sh --rows 1000000 --segment-rows 250000
```

The script starts its own memory-capped Redpanda container (`fla214bench-redpanda`, 1 GiB,
port 29192) and removes it on exit. It fills one topic with generated events
(`benchmarks/gen_events.py`: the 17 columns, string lengths and null mix of the FLA-200
`unified-events` topic, about 500 bytes each, seeded so every run is the same), starts the
release binary natively with the `events` table of `deploy/config/events.json` (the same star-tree,
inverted and bloom indexes and transforms), and prints rows per minute and CPU from the first
record to the last offset. `--bin PATH` compares another binary. CPU is the server's user plus
system time as a percentage of one core, so 100% is one core fully busy.

## Result

Machine: MacBook Pro (10 cores, 32 GiB), Docker Desktop 7.7 GiB VM, Redpanda v24.3.7 in
the container, FlareDB native. Release build. Memory flags
`--memory-envelope 4G --memory-ingestion 1G --memory-limit 3G`.

| Run | Before (main 19655cf) | After (FLA-214) | Speed-up |
|---|---|---|---|
| 300,000 events | 353,734 rows/min, 27% of one core | 1,651,329 rows/min, 106% | 4.7x |
| 1,000,000 events | 350,649 rows/min, 30% of one core | 1,425,916 rows/min, 106% | 4.1x |

Before: the process was idle about 70% of the time. After: it uses one full core, which is the
limit for a single partition (one lane decodes and appends).

## Where the time went

A sampling profile of the "before" binary on the 300,000-event topic showed the ingest task
spending 85% of its wall-clock waiting: 95% of its loop turns found a record ready, but about 1,750
times per 5 s the partition queue was empty and the loop slept 1 ms (2.4 ms in practice). Decode,
append and the health update were 0.7 s of every 5 s. The per-record scheduler yield, the
pause/resume calls and the health lock are small: in a profile of the "after" binary the
task spent its time in `process_record` (decode 40% of it, `prepare_append` 21%, append 18%,
transforms 6%), with the pause/resume calls at about 3% of that and the health update, queue
receive and per-record checks under 2% each. The loop is now limited by decode and append CPU.

The wait was not the broker. A bare librdkafka consumer (no FlareDB code) reading the same topic
with FlareDB's old settings (`queued.min.messages=1`, `queued.max.messages.kbytes=256`, 1 MiB
fetches) got 6.4k records/s, the same as FlareDB. The same consumer with a large queue read the
topic at over 1M records/s. Cause: librdkafka postpones the next fetch by `fetch.queue.backoff.ms`
(default 1000 ms) when a partition's queue is at its limit. With a 256 KiB queue and 1 MiB
fetch responses every fetch hit the limit, and `queued.min.messages=1` made the refetch wait for
an empty queue, so every fetch cycle left the ingest task idle.

| Bare consumer on the 590,000-record topic | Result |
|---|---|
| old settings (min 1, queue 256 KiB, fetch 1 MiB) | 6.4k records/s (measured over 18 s) |
| `fetch.queue.backoff.ms=1`, min 100000, queue 256 KiB, fetch 1 MiB | all 590,000 in 0.72 s (about 820k records/s) |
| the new settings (backoff 1 ms, min 100000, queue 128 KiB, fetch 128 KiB) | all 590,000 in 0.44 s (about 1.3M records/s) |

## The fix

The consumer settings in `native_queue_settings` (`src/ingestion/task.rs`) now keep the byte
limit as the only prefetch bound and shrink the fetch so the worst case per partition is
the 256 KiB the partition already admits (queue limit 128 KiB plus one 128 KiB response). Before,
one 1 MiB response could land in a queue admitted at 256 KiB. A record larger than a response
is still delivered whole by the broker (tested with 200 KB, 900 KB, 3 MiB and 9 MiB records).
