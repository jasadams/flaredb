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
`--memory-envelope 4G --memory-ingestion 1G --memory-limit 3G`. Other teams' jobs shared the
machine (load average 7-28 on 10 cores during the final runs), so rates vary by about 20%
between runs. CPU is the server's user plus system time as a percentage of one core.

| Run | Before (main 19655cf) | After (FLA-214) | Speed-up |
|---|---|---|---|
| 300,000 generated events | 353,734 rows/min, 27% of one core | 1,442,682 to 1,495,064 rows/min (3 runs), 98-103% | 4.1-4.2x |
| first 2,000,000 events of the FLA-200 `unified-events` topic | 391,820 rows/min, 18% of one core | 2,172,511 rows/min, 102% | 5.5x |

The real-topic row copied the first 2,000,000 records of the FLA-200 `unified-events` topic
(read-only, no consumer group, through a throwaway container on the FLA-202 stack's network) into
the benchmark's own Redpanda: `benchmarks/ingest_throughput.sh --rows 2000000 --segment-rows 500000
--copy-from fla202_default:redpanda:9092`. The FLA-200 re-ingest ran at about 125k rows/min; here
the broker holds the log in a container's cached filesystem, so absolute rates are higher than
against a 21 GB log, and the ratio is the result. Before, the process was idle 70-80% of the
time. After, it uses one full core, the limit for a single partition (one lane decodes and
appends): the benchmark is CPU-bound.

Timing: the run starts when the partition's `latest_offset` first appears in `/health` (the first record) and ends when the partition's
`latest_offset` reaches the last record, polled every 0.05 s plus the cost of one `curl`
(about 0.1 s in all, under 1% of a 12 s run).

Idle-queue wake-ups: 8 tables on 8 topics (400,000 events each, one ingest lane), so seven
queues sit full and unpaused while the lane serves one, ran 30 s at 104% of one core and
ingested about 890,000 rows in 38 s, 44 us of CPU per row against 40 us for one table: the 1 ms
backoff adds no measurable CPU.

With the intermediate (160-message, 5 ms backoff) settings the lane still ran dry about 15% of the time
(about 60 empty-queue sleeps per second, 0.7-0.8 s of every 5 s) and the real topic reached only
74% of a core. The 1 ms backoff and the 80-message queue brought the empty-queue sleeps to
100-150 per 5 s.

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
| first version (backoff 1 ms, min 100000, queue 128 KiB, fetch 128 KiB) | all 590,000 in 0.44 s (about 1.3M records/s) |

## The fix

`native_queue_settings` (`src/ingestion/task.rs`) sets `fetch.queue.backoff.ms=1`, a queue of at
most 80 messages and 47,000 value bytes, and 24 KiB fetch responses. For records of 300 B or more
a partition's librdkafka queue then holds at most 47,000 value bytes, plus 80 queued messages and
one response of up to 82 messages at 1 KiB of overhead each (the 320 B fetch op, the message's share of its response's
buffer and headers, and its framing and key up to about 500 B; librdkafka counts only value bytes
against its byte limit, and the figure is the review's), plus the response and one partly consumed response buffer that stays pinned by its
queued messages: 262,040 bytes, within the 256 KiB (262,144 bytes) the partition admits. Before, a
1 MiB response could land in a queue admitted at 256 KiB.

Not bounded by any consumer setting, existed before this change (the old 1 MiB fetch limit bounded them less; FLA-248 charges
them at real size on the pool): records under 300 B, large keys, compressed batches (decompressed
after the broker's limit) and a producer batch larger than the fetch limit, which the broker returns
whole. A record larger than a response is still delivered whole (tested with 200 KB, 900 KB, 3 MiB
and 9 MiB records).

Earlier versions of the fix (a 128 KiB queue and responses with no count cap; then a 160-message
cap with 5 ms backoff) admitted 256 KiB but could hold several times that once per-message
overhead and the in-flight response were counted, or ran the lane dry; they measured 1.65M rows/min
at 106% and 1.37M at 93% on 300,000 generated events.

## FLA-248: the read-ahead setting

FLA-248 replaced `native_queue_settings` with `KafkaReadAhead` (`src/ingestion/read_ahead.rs`),
which derives the same kind of limits from `--kafka-read-ahead` (default 4 MiB per partition).
The Kafka client's memory sits outside the memory pool, in the headroom `--memory-limit` leaves;
it is no longer part of the ingestion reservation.

`benchmarks/ingest_throughput.sh`, 300,000 events, one partition, release builds, Docker Desktop
on a loaded Mac (load average about 11, so rows/min is context and CPU seconds is the figure):

| Build | Read-ahead | CPU s | rows/min |
|---|---|---|---|
| main ef0941e | fixed FLA-214 settings | 10.8 and 10.6 | 1.36M and 1.40M |
| FLA-248 | 4 MiB (default) | 9.9 | 1.93M |
| FLA-248 | 1 MiB | 10.2 | 1.86M |
| FLA-248 | 16 MiB | 10.1 | 1.90M |
