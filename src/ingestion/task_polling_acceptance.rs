//! FLA-187 broker acceptance and the frozen one-arm capacity harness.
//!
//! The outer ignored test is the producer/observer. It spawns the same test
//! executable in a genuinely separate OS process for ingestion, then starts a
//! second fresh process against the persisted catalog/checkpoint. The external
//! maintained runner owns the broker, CPU/memory scope and matched arm ordering.
//! All production APIs used here exist at baseline bb819b0.
use super::*;
use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionConfig;
use futures::{StreamExt, stream};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

const ROWS: usize = 12_000;
const SUFFIX_ROWS: usize = 4;
const MIB: usize = 1024 * 1024;
const GIB: usize = 1024 * MIB;
const PROCESSING_LIMIT: Duration = Duration::from_millis(599_500);
const CHILD_TEST: &str = "ingestion::task::acceptance::polling::polling_capacity_child";
const MARKER: &str = "FLA187:";

fn required(name: &str) -> Result<String> {
    std::env::var(name).with_context(|| format!("required controlled-fixture setting {name}"))
}

fn literal(sequence: usize) -> Value {
    json!({
        "event_id": format!("fla187-{sequence:06}"), "tenant_id": "fixture",
        "canonical_id": format!("u-{}", sequence % 1000),
        "event_time": "2026-01-01T00:00:00Z",
        "payload": format!("{sequence:08x}{}", "x".repeat(2040)),
        "sequence": sequence
    })
}

fn input_lines() -> Result<Vec<String>> {
    let input = std::fs::read_to_string(required("FLA187_INPUT_JSONL")?)?;
    let rows: Vec<String> = input.lines().map(str::to_owned).collect();
    anyhow::ensure!(
        rows.len() == ROWS,
        "frozen input must have exactly12000 records"
    );
    for (index, row) in rows.iter().enumerate() {
        anyhow::ensure!(
            serde_json::from_str::<Value>(row)? == literal(index),
            "frozen input literal differs at sequence {index}"
        );
    }
    Ok(rows)
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new("tenant_id", DataType::Utf8, false),
        Field::new("canonical_id", DataType::Utf8, false),
        Field::new("event_time", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
        Field::new("sequence", DataType::Int64, false),
    ]))
}

fn capacity_budgets() -> Result<MemoryBudgets> {
    let profile = resolve_profile(&ResolveInput {
        envelope: NodeEnvelope {
            explicit: ValueSources::fixed(6 * GIB),
            ..NodeEnvelope::default()
        },
        headroom: ValueSources::fixed(GIB),
        role: RuntimeRole::Writer,
        registrations: [
            Some(Registration {
                group: Group::Ingestion,
                state: RegistrationState::Managed {
                    default: Some(DefaultCap::Fixed(GIB)),
                    minimum: 64 * MIB,
                },
            }),
            None,
            None,
            None,
            None,
            None,
        ],
        overrides: std::array::from_fn(|_| ValueSources::default()),
    })?;
    Ok(MemoryBudgets::new(&profile))
}

struct CapacitySource {
    task: IngestionTask,
    _provider: Arc<super::super::super::mutable_table_provider::MutableTableProvider>,
}

struct CapacityFixture {
    sources: Vec<CapacitySource>,
    runtime: Arc<IngestionRuntime>,
    budgets: MemoryBudgets,
    query: SessionContext,
    // The normal native provider does not consult star-tree; keep its separate
    // global configured cache, exactly as the production catalog/query setup.
    _star_tree: Arc<crate::index_cache::StarTreeIndexCache>,
    state: PathBuf,
    topic: String,
}

impl CapacityFixture {
    fn open(recovery: bool) -> Result<Self> {
        let state = PathBuf::from(required("FLA187_STATE_DIR")?);
        anyhow::ensure!(state.is_absolute(), "state path must be absolute");
        if recovery {
            anyhow::ensure!(
                state.join("catalog.json").is_file(),
                "restart cannot create a new catalog"
            );
        } else {
            anyhow::ensure!(
                !state.join("catalog.json").exists(),
                "measurement cannot reuse an existing catalog"
            );
        }
        std::fs::create_dir_all(&state)?;
        let catalog = Arc::new(RwLock::new(Catalog::load(&state)?));
        let schema = schema();
        let budgets = capacity_budgets()?;
        let runtime = Arc::new(IngestionRuntime::new(
            budgets
                .budget(Group::Ingestion)
                .context("managed ingestion budget")?,
            3,
            MutableSegment::managed_baseline_bytes(&schema)?
                .checked_mul(3)
                .context("three-source baseline overflow")?,
            MutableSegment::minimum_managed_input_capture(&schema)?,
        )?);
        let query_pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(
            2 * GIB,
        ));
        let columns = crate::column_cache::DecodedColumnCache::with_memory_pool(
            256 * MIB,
            Arc::clone(&query_pool),
            std::num::NonZeroUsize::new(16).context("fixed nonzero fill limit")?,
        );
        let parquet = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(
            1024,
        ));
        let star_tree = Arc::new(crate::index_cache::StarTreeIndexCache::new(128 * MIB));
        let inverted = Arc::new(crate::index_cache::InvertedIndexCache::new(128 * MIB));
        let bloom = Arc::new(crate::index_cache::BloomFilterCache::new(64 * MIB));
        let range = Arc::new(crate::index_cache::RangeIndexCache::new(256 * MIB));
        let query = SessionContext::new_with_state(
            SessionStateBuilder::new()
                .with_config(
                    SessionConfig::new()
                        .with_target_partitions(4)
                        .with_extension(columns),
                )
                .with_runtime_env(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(query_pool)
                        .build_arc()?,
                )
                .with_default_features()
                .build(),
        );
        let brokers = required("FLA187_BROKERS")?;
        let prefix = required("FLA187_TOPIC_PREFIX")?;
        anyhow::ensure!(
            prefix.starts_with("fla187-"),
            "fixture topics must use isolated fla187- prefix"
        );
        let mut sources = Vec::new();
        for table in ["events", "idle_a", "idle_b"] {
            let topic = format!("{prefix}-{table}");
            if !recovery {
                catalog
                    .write()
                    .map_err(|_| anyhow::anyhow!("catalog lock"))?
                    .create_table(table, Arc::clone(&schema))?;
            } else {
                let cat = catalog
                    .read()
                    .map_err(|_| anyhow::anyhow!("catalog lock"))?;
                let saved = cat.get_table(table).context("restart table missing")?;
                anyhow::ensure!(
                    saved.schema().as_ref() == schema.as_ref(),
                    "restart schema changed"
                );
            }
            let checkpoint = OffsetCheckpoint::load(
                &state.join("tables").join(table).join("offsets.json"),
                &topic,
            )?;
            if recovery && table == "events" {
                anyhow::ensure!(
                    checkpoint.get(0).is_some(),
                    "restart requires a durable input checkpoint"
                );
            }
            let segment = Arc::new(MutableSegment::new_managed(
                Arc::clone(&schema),
                0,
                checkpoint.get(0).map_or(0, |offset| offset + 1),
                runtime.budget(),
                false,
            )?);
            let immutable = Arc::new(crate::table_provider::SegmentTable::new(
                Arc::clone(&schema),
                Vec::new(),
                Arc::clone(&parquet),
            ));
            let bitmaps = crate::bitmap_registry::new_bitmap_registry();
            let provider = Arc::new(
                super::super::super::mutable_table_provider::MutableTableProvider::new(
                    Arc::clone(&schema),
                    immutable,
                    Arc::new(RwLock::new(vec![Arc::clone(&segment)])),
                    Arc::clone(&parquet),
                )?
                .with_index_caches(
                    Arc::new(crate::index_cache::StarTreeIndexCache::new(0)),
                    Some(Arc::clone(&inverted)),
                    Some(Arc::clone(&bloom)),
                    Some(Arc::clone(&range)),
                )
                .with_bitmap_registry(Arc::clone(&bitmaps)),
            );
            provider.refresh_immutable_from_catalog(&catalog, table)?;
            let mut config = IngestionConfig::new(
                brokers.clone(),
                topic,
                table.to_owned(),
                format!("{prefix}-{table}"),
            );
            config.max_rows_per_segment = 1_000_000;
            config.max_segment_duration = Some(Duration::from_secs(30));
            config.max_segment_bytes = None;
            config.validate()?;
            let task = IngestionTask::start(
                config,
                Arc::clone(&schema),
                segment,
                Arc::clone(&catalog),
                state.clone(),
                &checkpoint,
                0,
                Arc::clone(&provider),
                None,
                None,
                Arc::new(RwLock::new(HashMap::new())),
                Arc::new(AtomicU8::new(0)),
                Arc::new(RwLock::new(HashMap::new())),
                bitmaps,
                None,
                None,
                None,
                &runtime,
            )?;
            query.register_table(table, provider.clone())?;
            sources.push(CapacitySource {
                task,
                _provider: provider,
            });
        }
        catalog
            .write()
            .map_err(|_| anyhow::anyhow!("catalog lock"))?
            .save()?;
        Ok(Self {
            sources,
            runtime,
            budgets,
            query,
            _star_tree: star_tree,
            state,
            topic: format!("{prefix}-events"),
        })
    }

    async fn count(&self, table: &str) -> Result<i64> {
        let rows = self
            .query
            .sql(&format!("SELECT COUNT(*) FROM {table}"))
            .await?
            .collect()
            .await?;
        let count = rows
            .first()
            .and_then(|batch| batch.column(0).as_any().downcast_ref::<Int64Array>())
            .context("COUNT must return one Int64 row")?;
        anyhow::ensure!(count.len() == 1, "COUNT row cardinality");
        Ok(count.value(0))
    }

    async fn audit(&self, expected: usize) -> Result<Value> {
        let rows = self.query.sql("SELECT CAST(event_id AS VARCHAR) AS event_id, CAST(tenant_id AS VARCHAR) AS tenant_id, CAST(canonical_id AS VARCHAR) AS canonical_id, CAST(event_time AS VARCHAR) AS event_time, CAST(payload AS VARCHAR) AS payload, sequence FROM events ORDER BY sequence").await?.collect().await?;
        let mut index = 0;
        for batch in &rows {
            let strings = (0..5)
                .map(|column| {
                    batch
                        .column(column)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .context("audit string column")
                })
                .collect::<Result<Vec<_>>>()?;
            let sequences = batch
                .column(5)
                .as_any()
                .downcast_ref::<Int64Array>()
                .context("audit sequence column")?;
            for row in 0..batch.num_rows() {
                let wanted = literal(index);
                for (column, name) in [
                    "event_id",
                    "tenant_id",
                    "canonical_id",
                    "event_time",
                    "payload",
                ]
                .iter()
                .enumerate()
                {
                    anyhow::ensure!(
                        !strings[column].is_null(row)
                            && Some(strings[column].value(row)) == wanted[*name].as_str(),
                        "literal audit differs sequence={index} field={name}"
                    );
                }
                anyhow::ensure!(
                    !sequences.is_null(row) && sequences.value(row) == i64::try_from(index)?,
                    "ordered sequence differs"
                );
                index += 1;
            }
        }
        anyhow::ensure!(
            index == expected,
            "literal rows {index} != expected {expected}"
        );
        anyhow::ensure!(
            self.count("idle_a").await? == 0 && self.count("idle_b").await? == 0,
            "idle source received DATA"
        );
        Ok(json!({"literal_rows":index,"fields":6,"idle_counts":[0,0],"exact":true}))
    }

    fn stats(&self) -> Result<Value> {
        let snapshot = self.budgets.try_snapshot()?;
        let managed = snapshot.groups[Group::Ingestion.index()];
        anyhow::ensure!(managed.peak <= GIB, "ingestion cap exceeded");
        let counts = self.runtime.native_queue_counts();
        Ok(
            json!({"kind":"stats","rows":self.sources[0].task.stats().rows_ingested(),
            "errors":self.sources[0].task.stats().errors(),"source_offset":self.sources[0].task.stats().source_offset(),
            "durable_offset":self.sources[0].task.stats().durable_offset(),"flushes":self.sources[0].task.stats().flushes(),
            "managed_used":managed.used,"managed_peak":managed.peak,"managed_cap":GIB,
            "consumers":counts.0,"partition_queues":counts.1,"processing_lanes":1}),
        )
    }

    async fn stop(mut self) -> Result<Value> {
        for source in &self.sources {
            source.task.request_shutdown();
        }
        for source in &mut self.sources {
            source.task.shutdown().await?;
        }
        self.runtime.shutdown().await?;
        anyhow::ensure!(
            self.runtime.native_queue_counts() == (0, 0),
            "native owners remain after awaited shutdown"
        );
        Ok(json!({"kind":"stopped","native_counts":[0,0],"stats":self.stats()?}))
    }
}

fn process_snapshot() -> Result<Value> {
    let stat = std::fs::read_to_string("/proc/self/stat")?;
    let (_, tail) = stat
        .rsplit_once(')')
        .context("Linux proc stat command delimiter")?;
    let fields: Vec<_> = tail.split_whitespace().collect();
    Ok(json!({"pid":std::process::id(),
        "parent_pid":fields.get(1).context("proc ppid")?.parse::<u64>()?,
        "user_ticks":fields.get(11).context("proc utime")?.parse::<u64>()?,
        "system_ticks":fields.get(12).context("proc stime")?.parse::<u64>()?,
        "start_ticks":fields.get(19).context("proc starttime")?.parse::<u64>()?,
        "cgroup":std::fs::read_to_string("/proc/self/cgroup")?,
        "unix_nanos":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos().to_string()}))
}

async fn emit(writer: &mut tokio::io::Stdout, message: Value) -> Result<()> {
    writer
        .write_all(format!("\n{MARKER}{message}\n").as_bytes())
        .await?;
    writer.flush().await?;
    Ok(())
}

/// Executed only in a fresh child process, never as a direct rate test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "FLA-187 controlled external-broker child role; invoked by polling_capacity_arm"]
async fn polling_capacity_child() -> Result<()> {
    let role = required("FLA187_CHILD_ROLE")?;
    anyhow::ensure!(
        matches!(role.as_str(), "measure" | "recover"),
        "unknown child role"
    );
    let fixture = CapacityFixture::open(role == "recover")?;
    fixture.runtime.start()?;
    tokio::time::timeout(Duration::from_secs(90), async {
        while fixture.runtime.native_queue_counts() != (3, 3) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .context("native pool startup deadline")?;
    let mut writer = tokio::io::stdout();
    emit(&mut writer, json!({"kind":"ready","role":role,"identity":process_snapshot()?,
        "stats":fixture.stats()?,"resources":{"envelope":6*GIB,"ingestion":GIB,"query":2*GIB,"headroom":GIB,
        "column_cache":256*MIB,"global_star_tree_cache":128*MIB,"inverted_cache":128*MIB,"bloom_cache":64*MIB,
        "native_scan_star_tree_cache":0,"range_cache_production_fixed":256*MIB,"parquet_metadata_entries":1024,
        "segment_rows":1_000_000,"segment_duration_seconds":30,"tokio_workers":4},
        "scope":"production dispatcher/provider library fixture; no HTTP/bootstrap/optimizer-stack claim"})).await?;
    let mut commands = BufReader::new(tokio::io::stdin()).lines();
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = tick.tick() => { emit(&mut writer,fixture.stats()?).await?; }
            line = commands.next_line() => {
                let Some(line) = line? else { break; };
                let command: Value = serde_json::from_str(&line)?;
                match command["op"].as_str().context("child command op")? {
                    "start" => emit(&mut writer,json!({"kind":"started","identity":process_snapshot()?})).await?,
                    "visibility" => {
                        let rows = fixture.count("events").await?;
                        emit(&mut writer,json!({"kind":"visible","rows":rows,"identity":process_snapshot()?})).await?;
                    }
                    "audit" => {
                        let expected = usize::try_from(command["rows"].as_u64().context("audit row count")?)?;
                        let audit = fixture.audit(expected).await?;
                        emit(&mut writer,json!({"kind":"audited","audit":audit})).await?;
                    }
                    "flush" => {
                        for source in &fixture.sources { source.task.flush().await?; }
                        let saved = OffsetCheckpoint::load(&fixture.state.join("tables/events/offsets.json"), &fixture.topic)?;
                        emit(&mut writer,json!({"kind":"flushed","durable_offset":saved.get(0),"stats":fixture.stats()?})).await?;
                    }
                    "stop" => { break; }
                    _ => anyhow::bail!("unknown child command"),
                }
            }
        }
    }
    emit(&mut writer, fixture.stop().await?).await?;
    Ok(())
}

struct ChildProcess {
    child: Child,
    input: ChildStdin,
    lines: Lines<BufReader<ChildStdout>>,
    log: Vec<u8>,
    log_path: PathBuf,
    pid: u32,
    role: String,
}

impl ChildProcess {
    async fn spawn(role: &str, evidence: &Path) -> Result<Self> {
        let stderr = std::fs::File::create(evidence.join(format!("{role}-child.stderr")))?;
        let mut child = Command::new(std::env::current_exe()?)
            .args([
                "--ignored",
                "--exact",
                CHILD_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env("FLA187_CHILD_ROLE", role)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(stderr))
            .spawn()?;
        let pid = child.id().context("owned child PID")?;
        let input = child.stdin.take().context("child stdin")?;
        let output = child.stdout.take().context("child stdout")?;
        Ok(Self {
            child,
            input,
            lines: BufReader::new(output).lines(),
            log: Vec::new(),
            log_path: evidence.join(format!("{role}-child.stdout")),
            pid,
            role: role.to_owned(),
        })
    }

    async fn command(&mut self, command: Value) -> Result<()> {
        self.input
            .write_all(format!("{command}\n").as_bytes())
            .await?;
        self.input.flush().await?;
        Ok(())
    }

    async fn next(&mut self) -> Result<Value> {
        loop {
            let line = self
                .lines
                .next_line()
                .await?
                .context("child stdout closed before response")?;
            // No await after consuming a complete line: select cancellation
            // cannot discard a one-shot visible response while logging it.
            anyhow::ensure!(
                self.log.len() + line.len() + 1 <= 128 * MIB,
                "bounded observer log exhausted"
            );
            self.log.extend_from_slice(line.as_bytes());
            self.log.push(b'\n');
            if let Some(payload) = line.strip_prefix(MARKER) {
                return Ok(serde_json::from_str(payload)?);
            }
        }
    }

    async fn response(&mut self, kind: &str, seconds: u64) -> Result<Value> {
        tokio::time::timeout(Duration::from_secs(seconds), async {
            loop {
                let value = self.next().await?;
                if value["kind"] == kind {
                    return Ok(value);
                }
            }
        })
        .await
        .with_context(|| format!("{} child response deadline: {kind}", self.role))?
    }

    async fn terminate(&mut self) -> Result<Value> {
        if self.child.try_wait()?.is_none() {
            self.child.start_kill()?;
        }
        let status = tokio::time::timeout(Duration::from_secs(30), self.child.wait())
            .await
            .context("owned child destruction deadline")??;
        std::fs::write(&self.log_path, &self.log)?;
        Ok(json!({"role":self.role,"pid":self.pid,"status":status.code(),"awaited":true}))
    }

    async fn stop(&mut self) -> Result<Value> {
        self.command(json!({"op":"stop"})).await?;
        let stopped = self.response("stopped", 90).await?;
        let status = tokio::time::timeout(Duration::from_secs(30), self.child.wait())
            .await
            .context("graceful owned child exit deadline")??;
        std::fs::write(&self.log_path, &self.log)?;
        anyhow::ensure!(
            status.success(),
            "{} child did not exit successfully",
            self.role
        );
        Ok(stopped)
    }
}

fn save(path: &Path, value: &Value) -> Result<()> {
    let temporary = path.with_extension(format!("{}.tmp", std::process::id()));
    std::fs::write(
        &temporary,
        format!("{}\n", serde_json::to_string_pretty(value)?),
    )?;
    std::fs::rename(temporary, path)?;
    Ok(())
}

fn monotonic() -> Result<Duration> {
    Duration::try_from(rustix::time::clock_gettime(
        rustix::time::ClockId::Monotonic,
    ))
    .context("nonnegative kernel monotonic clock")
}

async fn create_topics(brokers: &str, prefix: &str) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()?;
    let names: Vec<String> = ["events", "idle_a", "idle_b"]
        .iter()
        .map(|name| format!("{prefix}-{name}"))
        .collect();
    let topics: Vec<_> = names
        .iter()
        .map(|name| NewTopic::new(name, 1, TopicReplication::Fixed(1)))
        .collect();
    for result in admin.create_topics(&topics, &AdminOptions::new()).await? {
        result.map_err(|error| anyhow::anyhow!("isolated topic creation refused: {error:?}"))?;
    }
    Ok(())
}

fn producer(brokers: &str) -> Result<FutureProducer> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "30000")
        .create()?)
}

async fn publish(producer: &FutureProducer, topic: &str, rows: &[String]) -> Result<Vec<i64>> {
    // Enqueue in literal order without per-record waits. All futures are client
    // delivery acknowledgements; no extra production ingestion lane is created.
    let mut deliveries = Vec::with_capacity(rows.len());
    for row in rows {
        deliveries.push(
            producer
                .send_result(
                    FutureRecord::to(topic)
                        .partition(0)
                        .key("fixture")
                        .payload(row),
                )
                .map_err(|(error, _)| anyhow::anyhow!("bulk producer enqueue failed: {error}"))?,
        );
    }
    let acknowledged = stream::iter(deliveries)
        .buffered(256)
        .map(|delivery| {
            let delivered = delivery
                .context("producer delivery cancelled")?
                .map_err(|(error, _)| anyhow::anyhow!("producer delivery failed: {error}"))?;
            anyhow::ensure!(delivered.partition == 0, "producer partition changed");
            Ok(delivered.offset)
        })
        .collect::<Vec<Result<i64>>>()
        .await;
    acknowledged.into_iter().collect()
}

async fn rate_window(
    child: &mut ChildProcess,
    producer: &FutureProducer,
    topic: &str,
    rows: &[String],
    result: &mut Value,
    evidence: &Path,
) -> Result<Vec<i64>> {
    child.command(json!({"op":"start"})).await?;
    let started = child.response("started", 30).await?;
    result["child_start"] = started;
    result["producer_start"] = process_snapshot()?;
    let start = monotonic()?;
    result["release_unix_nanos"] = json!(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
            .to_string()
    );
    let deadline = tokio::time::Instant::now()
        + PROCESSING_LIMIT
            .checked_sub(monotonic()? - start)
            .context("processing deadline elapsed before release")?;
    save(
        &evidence.join("timing-start.json"),
        &json!({"monotonic_seconds":start.as_secs_f64(),
        "unix_nanos":result["release_unix_nanos"],"processing_limit_seconds":599.5}),
    )?;
    let phase = async {
        let publication = publish(producer, topic, rows);
        tokio::pin!(publication);
        let mut offsets = None;
        let mut visibility_requested = false;
        let mut visible = false;
        loop {
            tokio::select! {
                acknowledgements = &mut publication, if offsets.is_none() => {
                    let delivered = acknowledgements?;
                    anyhow::ensure!(delivered.len() == ROWS && delivered.windows(2).all(|pair| pair[0] < pair[1]), "ordered producer acknowledgements differ");
                    result["producer"] = json!({"acknowledged":delivered.len(),"elapsed_seconds":(monotonic()? - start).as_secs_f64(),
                        "first_offset":delivered.first(),"last_offset":delivered.last(),"end":process_snapshot()?});
                    offsets = Some(delivered);
                }
                message = child.next() => {
                    let message = message?;
                    match message["kind"].as_str() {
                        Some("stats") => {
                            result["last_stats"] = message.clone();
                            anyhow::ensure!(message["errors"] == 0, "ingestion rejected fixture DATA");
                            let count = message["rows"].as_u64().context("successful rows")?;
                            anyhow::ensure!(count <= u64::try_from(ROWS)?, "unexpected extra append");
                            if count == u64::try_from(ROWS)? && !visibility_requested {
                                child.command(json!({"op":"visibility"})).await?;
                                visibility_requested = true;
                            }
                        }
                        Some("visible") => {
                            anyhow::ensure!(message["rows"] == ROWS, "normal provider COUNT differs");
                            anyhow::ensure!(monotonic()? - start <= PROCESSING_LIMIT,"COUNT proof exceeded processing bound");
                            result["visible"] = json!({"rows":ROWS,"elapsed_seconds":(monotonic()? - start).as_secs_f64(),"proof":message});
                            save(&evidence.join("timing-end.json"),&json!({"monotonic_seconds":monotonic()?.as_secs_f64(),
                                "rows":ROWS,"visible":result["visible"]}))?;
                            visible = true;
                        }
                        _ => anyhow::bail!("unexpected child rate-window response"),
                    }
                }
            }
            if visible && offsets.is_some() {
                return offsets.context("acknowledgements missing");
            }
        }
    };
    tokio::time::timeout_at(deadline, phase)
        .await
        .context("599.5second processing bound: INCONCLUSIVE")?
}

async fn audit(child: &mut ChildProcess, rows: usize) -> Result<Value> {
    child.command(json!({"op":"audit","rows":rows})).await?;
    child.response("audited", 90).await
}

async fn flush(child: &mut ChildProcess, expected_offset: i64) -> Result<Value> {
    child.command(json!({"op":"flush"})).await?;
    let saved = child.response("flushed", 90).await?;
    anyhow::ensure!(
        saved["durable_offset"] == expected_offset,
        "durable checkpoint does not match acknowledged DATA prefix"
    );
    Ok(saved)
}

/// One arm only. The maintained runner executes exactly one frozen baseline and
/// one candidate arm with separate topics/state and the same input bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "FLA-187 controlled release comparison; external owned broker and resource scope required"]
async fn polling_capacity_arm() -> Result<()> {
    use sha2::Digest;
    let evidence = PathBuf::from(required("FLA187_EVIDENCE_DIR")?);
    std::fs::create_dir_all(&evidence)?;
    let result_path = evidence.join("capacity-result.json");
    anyhow::ensure!(
        !result_path.exists(),
        "arm evidence cannot be overwritten/repeated"
    );
    save(
        &result_path,
        &json!({"status":"failed","stage":"preflight not completed; see captured test stderr"}),
    )?;
    let rows = input_lines()?;
    let input = std::fs::read(required("FLA187_INPUT_JSONL")?)?;
    let prefix = required("FLA187_TOPIC_PREFIX")?;
    anyhow::ensure!(
        prefix.starts_with("fla187-"),
        "refuse nonfixture topic prefix"
    );
    let brokers = required("FLA187_BROKERS")?;
    create_topics(&brokers, &prefix).await?;
    let producer = producer(&brokers)?;
    let mut result = json!({"status":"running","input_rows":ROWS,
        "input_sha256":format!("{:x}",sha2::Sha256::digest(&input)),
        "harness_parent":process_snapshot()?,"child_test":CHILD_TEST,
        "scope":"one bounded capacity arm; parent is producer/observer, child is production ingestion/provider library fixture"});
    save(&result_path, &result)?;
    let mut first = match ChildProcess::spawn("measure", &evidence).await {
        Ok(child) => child,
        Err(error) => {
            result["status"] = json!("failed");
            result["error"] = json!(format!("measure child spawn: {error:#}"));
            save(&result_path, &result)?;
            return Err(error);
        }
    };
    let measured = async {
        let ready = first.response("ready", 90).await?;
        anyhow::ensure!(
            ready["stats"]["rows"] == 0
                && ready["stats"]["consumers"] == 3
                && ready["stats"]["partition_queues"] == 3,
            "normal startup readiness differs"
        );
        anyhow::ensure!(
            ready["identity"]["parent_pid"] == std::process::id(),
            "child ownership differs"
        );
        save(&evidence.join("child-ready.json"), &ready)?;
        result["child_ready"] = ready;
        let offsets = rate_window(
            &mut first,
            &producer,
            &format!("{prefix}-events"),
            &rows,
            &mut result,
            &evidence,
        )
        .await?;
        // No flush/drain/new input is permitted between COUNT and this audit.
        result["visible_audit"] = audit(&mut first, ROWS).await?;
        let offset = *offsets.last().context("missing last delivery offset")?;
        result["durable_prefix"] = flush(&mut first, offset).await?;
        result["first_stop"] = first.stop().await?;
        Ok::<_, anyhow::Error>(offset)
    }
    .await;
    let offset = match measured {
        Ok(offset) => offset,
        Err(error) => {
            result["status"] = json!("INCONCLUSIVE");
            result["error"] = json!(format!("{error:#}"));
            result["first_cleanup"] = match first.terminate().await {
                Ok(cleanup) => cleanup,
                Err(cleanup) => json!({"error":format!("{cleanup:#}"),"awaited":false}),
            };
            save(&result_path, &result)?;
            return Err(error);
        }
    };
    // New child is a new OS process. It loads, never recreates, both catalog and
    // table offset file; all original DATA is still in Kafka and must not replay.
    let mut restarted = match ChildProcess::spawn("recover", &evidence).await {
        Ok(child) => child,
        Err(error) => {
            result["status"] = json!("failed");
            result["error"] = json!(format!("restart child spawn: {error:#}"));
            save(&result_path, &result)?;
            return Err(error);
        }
    };
    let recovery = async {
        let ready = restarted.response("ready", 90).await?;
        anyhow::ensure!(
            ready["identity"]["parent_pid"] == std::process::id(),
            "restart ownership differs"
        );
        anyhow::ensure!(
            ready["identity"]["pid"] != result["child_ready"]["identity"]["pid"]
                || ready["identity"]["start_ticks"]
                    != result["child_ready"]["identity"]["start_ticks"],
            "restart reused the previous OS process"
        );
        anyhow::ensure!(
            ready["stats"]["durable_offset"] == offset && ready["stats"]["rows"] == 0,
            "fresh process did not load the durable checkpoint"
        );
        result["restart_ready"] = ready;
        result["restart_prefix_audit"] = audit(&mut restarted, ROWS).await?;
        let suffix: Vec<String> = (ROWS..ROWS + SUFFIX_ROWS)
            .map(|sequence| serde_json::to_string(&literal(sequence)))
            .collect::<std::result::Result<_, _>>()?;
        let suffix_offsets = tokio::time::timeout(
            Duration::from_secs(30),
            publish(&producer, &format!("{prefix}-events"), &suffix),
        )
        .await??;
        let suffix_ready = tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                let stats = restarted.next().await?;
                anyhow::ensure!(stats["kind"] == "stats", "unexpected restart response");
                anyhow::ensure!(
                    stats["rows"].as_u64().context("restart rows")? <= u64::try_from(SUFFIX_ROWS)?,
                    "old durable records replayed"
                );
                if stats["rows"] == SUFFIX_ROWS {
                    return Ok::<_, anyhow::Error>(stats);
                }
            }
        })
        .await
        .context("fresh suffix deadline")??;
        result["suffix_stats"] = suffix_ready;
        result["suffix_audit"] = audit(&mut restarted, ROWS + SUFFIX_ROWS).await?;
        result["suffix_checkpoint"] = flush(
            &mut restarted,
            *suffix_offsets.last().context("suffix offset")?,
        )
        .await?;
        result["restart_stop"] = restarted.stop().await?;
        Ok::<_, anyhow::Error>(
            json!({"status":"passed","old_rows":ROWS,"fresh_rows":SUFFIX_ROWS,
            "exact_literal_rows":ROWS+SUFFIX_ROWS,"new_os_process":true,"old_durable_offset":offset,
            "fresh_offsets":suffix_offsets}),
        )
    }
    .await;
    match recovery {
        Ok(proof) => {
            result["recovery"] = proof;
            result["status"] = json!("passed");
        }
        Err(error) => {
            result["status"] = json!("failed");
            result["error"] = json!(format!("{error:#}"));
            result["restart_cleanup"] = match restarted.terminate().await {
                Ok(cleanup) => cleanup,
                Err(cleanup) => json!({"error":format!("{cleanup:#}"),"awaited":false}),
            };
            save(&result_path, &result)?;
            return Err(error);
        }
    }
    save(&result_path, &result)?;
    Ok(())
}

#[test]
fn polling_literal_contract() {
    for sequence in [0, ROWS - 1, ROWS + SUFFIX_ROWS - 1] {
        let row = literal(sequence);
        assert_eq!(row.as_object().unwrap().len(), 6);
        assert_eq!(row["payload"].as_str().unwrap().len(), 2048);
        assert_eq!(
            &row["payload"].as_str().unwrap()[..8],
            format!("{sequence:08x}")
        );
        assert_eq!(row["event_id"], format!("fla187-{sequence:06}"));
    }
}

async fn native_topic(brokers: &str, topic: &str, partitions: i32) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()?;
    for result in admin
        .create_topics(
            &[NewTopic::new(topic, partitions, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await?
    {
        result.map_err(|error| anyhow::anyhow!("native fixture topic creation: {error:?}"))?;
    }
    Ok(())
}

fn small_runtime(partitions: usize) -> Result<Arc<IngestionRuntime>> {
    let schema = fixture_schema(false);
    Ok(Arc::new(IngestionRuntime::new(
        budgets(64 * MIB)
            .budget(Group::Ingestion)
            .context("ingestion budget")?,
        partitions,
        MutableSegment::managed_baseline_bytes(&schema)?
            .checked_mul(partitions)
            .context("source baseline")?,
        MutableSegment::minimum_managed_input_capture(&schema)?,
    )?))
}

/// This is real native DATA buffering, not a synthetic consumed-control event.
/// Public recv primes old main input before the queue split. A split-only sentinel
/// proves older residual records stayed in main; it is deliberately not admitted
/// and creates a documented native offset gap. The actual dispatcher then owns
/// every remaining delivery and performs real upsert/publication/sealing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires external owned Kafka broker; native main/split ordering correctness gate"]
async fn polling_native_main_before_split() -> Result<()> {
    let brokers = required("FLA187_BROKERS")?;
    let topic = format!("{}-native-ordering", required("FLA187_TOPIC_PREFIX")?);
    native_topic(&brokers, &topic, 1).await?;
    let producer = producer(&brokers)?;
    let old: Vec<String> = (0..100)
        .map(|sequence| json!({"city":"one-key","country":"US","population":sequence}).to_string())
        .collect();
    let offsets = publish(&producer, &topic, &old).await?;
    let dir = tempfile::tempdir()?;
    let catalog = Arc::new(RwLock::new(Catalog::load(dir.path())?));
    let runtime = small_runtime(1)?;
    let mut source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        &brokers,
        &topic,
        "native_ordering",
        &[0],
        None,
        false,
        true,
    );
    let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let consumer: Arc<StreamConsumer> = Arc::new(
        ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", &source.tasks[0].config.group_id)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("queued.min.messages", "1")
            .set("queued.max.messages.kbytes", "1024")
            .set("fetch.message.max.bytes", "1048576")
            .set("fetch.max.bytes", "1048576")
            .set("fetch.wait.max.ms", "100")
            .create()?,
    );
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset(&topic, 0, Offset::Beginning)?;
    consumer.assign(&assignment)?;
    let mut stopped = vec![false];
    let first = tokio::time::timeout(Duration::from_secs(30), consumer.recv()).await??;
    anyhow::ensure!(first.offset() == offsets[0], "old main first offset");
    contexts[0]
        .stats
        .source_offset
        .store(first.offset(), Ordering::Relaxed);
    IngestionTask::process_delivered_record(
        &contexts,
        0,
        &consumer,
        &mut stopped,
        first.payload().context("old DATA")?,
        first.offset(),
    )
    .await;
    drop(first);
    let queue = consumer
        .split_partition_queue(&topic, 0)
        .context("native split")?;
    let second = tokio::time::timeout(Duration::from_secs(30), consumer.recv()).await??;
    anyhow::ensure!(
        second.offset() == offsets[1],
        "native old-main precondition was not established after splitting"
    );
    contexts[0]
        .stats
        .source_offset
        .store(second.offset(), Ordering::Relaxed);
    IngestionTask::process_delivered_record(
        &contexts,
        0,
        &consumer,
        &mut stopped,
        second.payload().context("old DATA")?,
        second.offset(),
    )
    .await;
    drop(second);
    let sentinel = json!({"city":"one-key","country":"US","population":100}).to_string();
    let gap = publish(&producer, &topic, &[sentinel]).await?[0];
    let split = tokio::time::timeout(Duration::from_secs(30), queue.recv()).await??;
    anyhow::ensure!(
        split.offset() == gap,
        "older records moved to split; native main-buffering precondition not proven"
    );
    drop(split);
    let fresh = json!({"city":"one-key","country":"US","population":101}).to_string();
    let final_offset = publish(&producer, &topic, &[fresh]).await?[0];
    let queues = vec![Some((Arc::clone(&consumer), queue))];
    let consumers = vec![Some(consumer)];
    runtime.started.store(true, Ordering::Release);
    runtime.per_queue_kib.store(1024, Ordering::Release);
    let anchor = Arc::clone(&runtime);
    *runtime.handle.lock().unwrap() = Some(tokio::spawn(async move {
        IngestionTask::dispatch(contexts, queues, consumers, &anchor).await;
    }));
    wait_until(|| source.tasks[0].stats().rows_ingested() == 101).await;
    anyhow::ensure!(
        source.tasks[0].stats().errors() == 0,
        "native fixture rejected DATA"
    );
    anyhow::ensure!(
        source.tasks[0].stats().source_offset() == final_offset,
        "older main DATA overtook final split DATA"
    );
    source.tasks[0].flush().await?;
    let query = SessionContext::new();
    query.register_table("native_ordering", source.provider.clone())?;
    let rows = query
        .sql("SELECT population FROM native_ordering")
        .await?
        .collect()
        .await?;
    let values: Vec<i64> = rows
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    anyhow::ensure!(
        values == [101],
        "late old main DATA overwrote newer split winner"
    );
    source.tasks[0].shutdown().await?;
    runtime.shutdown().await?;
    anyhow::ensure!(
        runtime.native_queue_counts() == (0, 0),
        "native ordering source not destroyed"
    );
    Ok(())
}

/// Real shared-consumer partitions, no DATA-dependent timer progress, and one
/// independent empty source that must remain serviceable after the shared source
/// shuts down. Existing FL168 broker acceptance separately covers hot/cold load,
/// independent replay checkpoints, actual capacity pauses and reader pins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires external owned Kafka broker; idle/manual/time flush and shared-source shutdown"]
async fn polling_idle_flush_and_shared_shutdown() -> Result<()> {
    let brokers = required("FLA187_BROKERS")?;
    let prefix = required("FLA187_TOPIC_PREFIX")?;
    let topic = format!("{prefix}-lifecycle");
    let idle_topic = format!("{prefix}-lifecycle-idle");
    native_topic(&brokers, &topic, 2).await?;
    native_topic(&brokers, &idle_topic, 1).await?;
    let producer = producer(&brokers)?;
    let dir = tempfile::tempdir()?;
    let catalog = Arc::new(RwLock::new(Catalog::load(dir.path())?));
    let runtime = small_runtime(3)?;
    let mut shared = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        &brokers,
        &topic,
        "lifecycle",
        &[0, 1],
        None,
        false,
        false,
    );
    let mut idle = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        &brokers,
        &idle_topic,
        "independent",
        &[0],
        None,
        false,
        false,
    );
    for context in runtime.pending.lock().unwrap().iter_mut() {
        if context.config.table_name == "lifecycle" && context.partition == 0 {
            context.config.max_segment_duration = Some(Duration::from_secs(10));
        }
    }
    runtime.start()?;
    wait_until(|| runtime.native_queue_counts() == (2, 3)).await;
    let first = json!({"city":"timed","country":"US","population":7}).to_string();
    let first_offset = producer
        .send(
            FutureRecord::to(&topic)
                .partition(0)
                .key("timer")
                .payload(&first),
            Duration::from_secs(30),
        )
        .await
        .map_err(|(error, _)| anyhow::anyhow!("timer fixture producer: {error}"))?
        .offset;
    wait_until(|| shared.tasks[0].stats().rows_ingested() == 1).await;
    // Publish no further DATA until the independent wall-time seal completes.
    wait_until(|| shared.tasks[0].stats().durable_offset() == first_offset).await;
    let cold = json!({"city":"manual","country":"CA","population":8}).to_string();
    let cold_offset = producer
        .send(
            FutureRecord::to(&topic)
                .partition(1)
                .key("manual")
                .payload(&cold),
            Duration::from_secs(30),
        )
        .await
        .map_err(|(error, _)| anyhow::anyhow!("manual fixture producer: {error}"))?
        .offset;
    wait_until(|| shared.tasks[1].stats().rows_ingested() == 1).await;
    anyhow::ensure!(
        shared.tasks[1].stats().durable_offset() < cold_offset,
        "manual-flush input must still be unsealed"
    );
    shared.tasks[0].flush().await?;
    anyhow::ensure!(
        shared.tasks[1].stats().durable_offset() == cold_offset,
        "manual flush did not drain sibling partition"
    );
    for task in &shared.tasks {
        task.request_shutdown();
    }
    for task in &mut shared.tasks {
        task.shutdown().await?;
    }
    wait_until(|| runtime.native_queue_counts() == (1, 1)).await;
    anyhow::ensure!(
        !idle.tasks[0].completed.load(Ordering::Acquire),
        "shared shutdown stopped independent source"
    );
    idle.tasks[0].flush().await?;
    anyhow::ensure!(
        idle.tasks[0].stats().rows_ingested() == 0,
        "idle source acquired DATA"
    );
    idle.tasks[0].shutdown().await?;
    runtime.shutdown().await?;
    anyhow::ensure!(
        runtime.native_queue_counts() == (0, 0),
        "native lifecycle source not destroyed"
    );
    Ok(())
}
