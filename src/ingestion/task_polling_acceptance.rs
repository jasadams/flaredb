//! FLA-187 broker acceptance: the literal oracle, child-failure reaping over a
//! control socket, and native main/split ordering and flush lifecycle.
//!
//! The broker tests need an external owned broker (`FLA187_BROKERS`,
//! `FLA187_TOPIC_PREFIX`); the rest run by default.
use super::*;
use datafusion::arrow::array::{
    Array, ArrayRef, Int64Array, LargeStringArray, StringArray, StringViewArray,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionConfig;
use futures::{StreamExt, stream};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{
    TcpListener, TcpStream,
    tcp::{OwnedReadHalf, OwnedWriteHalf},
};
use tokio::process::{Child, Command};

const ROWS: usize = 12_000;
const SUFFIX_ROWS: usize = 4;
const MIB: usize = 1024 * 1024;
const CHILD_TEST: &str = "ingestion::task::acceptance::polling::polling_capacity_child";
const MARKER: &str = "FLA187:";
const AUDIT_SQL: &str = "SELECT CAST(event_id AS VARCHAR) AS event_id, CAST(tenant_id AS VARCHAR) AS tenant_id, CAST(canonical_id AS VARCHAR) AS canonical_id, CAST(event_time AS VARCHAR) AS event_time, CAST(payload AS VARCHAR) AS payload, sequence FROM events ORDER BY sequence";
const TEXT_FIELDS: [&str; 5] = [
    "event_id",
    "tenant_id",
    "canonical_id",
    "event_time",
    "payload",
];
const FRAME_LIMIT: usize = 64 * 1024;
const CONTROL_LIMIT: Duration = Duration::from_secs(10);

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

// SQL VARCHAR is a logical string; Arrow may represent it with offsets or views.
// Read only these exact textual types. Do not cast or stringify unsupported data.
fn audit_text<'a>(array: &'a dyn Array, row: usize, field: &str) -> Result<&'a str> {
    anyhow::ensure!(
        !array.is_null(row),
        "literal audit null field={field} actual_type={:?} row={row}",
        array.data_type()
    );
    match array.data_type() {
        DataType::Utf8 => Ok(array
            .as_any()
            .downcast_ref::<StringArray>()
            .with_context(|| {
                format!(
                    "invalid Utf8 backing field={field} actual_type={:?}",
                    array.data_type()
                )
            })?
            .value(row)),
        DataType::LargeUtf8 => Ok(array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .with_context(|| {
                format!(
                    "invalid LargeUtf8 backing field={field} actual_type={:?}",
                    array.data_type()
                )
            })?
            .value(row)),
        DataType::Utf8View => Ok(array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .with_context(|| {
                format!(
                    "invalid Utf8View backing field={field} actual_type={:?}",
                    array.data_type()
                )
            })?
            .value(row)),
        actual => anyhow::bail!("unsupported literal text field={field} actual_type={actual:?}"),
    }
}

fn audit_batch_types(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    batches
        .iter()
        .map(|batch| {
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| format!("{}:{:?}", field.name(), field.data_type()))
                .collect()
        })
        .collect()
}

fn audit_literal_batches(batches: &[RecordBatch], expected: usize) -> Result<()> {
    let mut index = 0;
    for batch in batches {
        anyhow::ensure!(
            batch.num_columns() == 6,
            "literal audit expected6fields actual={}",
            batch.num_columns()
        );
        for (column, name) in TEXT_FIELDS.iter().enumerate() {
            anyhow::ensure!(
                matches!(
                    batch.column(column).data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ),
                "unsupported literal text field={name} actual_type={:?}",
                batch.column(column).data_type()
            );
            anyhow::ensure!(
                batch.schema().field(column).name() == name,
                "literal audit field order differs column={column} expected={name}"
            );
        }
        anyhow::ensure!(
            batch.schema().field(5).name() == "sequence",
            "literal audit sequence field differs"
        );
        let sequence_array = batch.column(5);
        let sequences = sequence_array
            .as_any()
            .downcast_ref::<Int64Array>()
            .with_context(|| {
                format!(
                    "literal audit sequence actual_type={:?}, required Int64",
                    sequence_array.data_type()
                )
            })?;
        for row in 0..batch.num_rows() {
            let wanted = literal(index);
            for (column, name) in TEXT_FIELDS.iter().enumerate() {
                let actual = audit_text(batch.column(column).as_ref(), row, name)?;
                anyhow::ensure!(
                    Some(actual) == wanted[*name].as_str(),
                    "literal audit differs sequence={index} field={name} actual_type={:?}",
                    batch.column(column).data_type()
                );
            }
            anyhow::ensure!(
                !sequences.is_null(row) && sequences.value(row) == i64::try_from(index)?,
                "ordered sequence differs row={index} field=sequence actual_type={:?}",
                sequence_array.data_type()
            );
            index += 1;
        }
    }
    anyhow::ensure!(
        index == expected,
        "literal rows {index} != expected {expected}"
    );
    Ok(())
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

// Stores partial frames across cancellation, with a hard allocation bound.
struct Frames {
    reader: BufReader<OwnedReadHalf>,
    partial: Vec<u8>,
}
impl Frames {
    fn new(reader: OwnedReadHalf) -> Self {
        Self {
            reader: BufReader::new(reader),
            partial: Vec::new(),
        }
    }
    async fn next(&mut self) -> Result<Value> {
        loop {
            let bytes = self.reader.fill_buf().await?;
            anyhow::ensure!(!bytes.is_empty(), "control socket closed before response");
            let count = bytes
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(bytes.len(), |n| n + 1);
            anyhow::ensure!(
                self.partial.len() + count <= FRAME_LIMIT,
                "control frame exceeds finite bound"
            );
            let complete = bytes[count - 1] == b'\n';
            self.partial.extend_from_slice(&bytes[..count]);
            self.reader.consume(count);
            if complete {
                let value = serde_json::from_slice(&self.partial);
                self.partial.clear();
                return value.context("control JSON frame");
            }
        }
    }
}

async fn emit(writer: &mut (impl AsyncWrite + Unpin), message: Value) -> Result<()> {
    let frame = format!("{message}\n");
    anyhow::ensure!(
        frame.len() <= FRAME_LIMIT,
        "outgoing frame exceeds finite bound"
    );
    tokio::time::timeout(CONTROL_LIMIT, async {
        writer.write_all(frame.as_bytes()).await?;
        writer.flush().await
    })
    .await
    .context("control write deadline")??;
    Ok(())
}

async fn child_loop(role: &str, writer: &mut OwnedWriteHalf, commands: &mut Frames) -> Result<()> {
    anyhow::ensure!(role == "failure_probe", "unknown child role");
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut armed = 0;
    loop {
        // The control read must really be pending while failure is armed.
        let read = commands.next();
        tokio::pin!(read);
        anyhow::ensure!(
            matches!(futures::poll!(read.as_mut()), std::task::Poll::Pending),
            "failure probe requires an actual pending control read"
        );
        emit(
            writer,
            json!({"kind":"failure_armed","control_read_pending":true}),
        )
        .await?;
        armed += 1;
        tick.tick().await;
        if armed == 1 {
            // A gap is progress, not a failure: the probe continues.
            emit(
                writer,
                json!({"kind":"observation_gap","reason":"control_contention",
                    "monotonic_seconds":monotonic()?.as_secs_f64()}),
            )
            .await?;
            continue;
        }
        anyhow::bail!("injected hard child failure after a pending control read");
    }
}

/// Executed only in a fresh child process. Control reads use cancellable TCP.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "FLA-187 controlled child role; invoked by parent acceptance tests"]
async fn polling_capacity_child() -> Result<()> {
    let role = required("FLA187_CHILD_ROLE")?;
    anyhow::ensure!(role == "failure_probe", "unknown child role");
    let evidence = PathBuf::from(required("FLA187_EVIDENCE_DIR")?);
    let result = async {
        let address: std::net::SocketAddr = required("FLA187_CONTROL_ADDRESS")?.parse()?;
        anyhow::ensure!(address.ip().is_loopback(), "control address must be loopback");
        let socket = tokio::time::timeout(CONTROL_LIMIT, TcpStream::connect(address)).await.context("control connect deadline")??;
        let (reader, mut writer) = socket.into_split();
        emit(&mut writer,json!({"kind":"authenticated","nonce":required("FLA187_CONTROL_NONCE")?,"role":role,"identity":process_snapshot()?})).await?;
        let mut commands = Frames::new(reader);
        let outcome = child_loop(&role, &mut writer, &mut commands).await;
        if let Err(error) = &outcome {
            let receipt = json!({"kind":"child_error","role":role,"identity":process_snapshot()?,
                "error":format!("{error:#}"),"monotonic_seconds":monotonic()?.as_secs_f64()});
            save(&evidence.join(format!("{role}-child-failure.json")), &receipt)?;
            // Retained error receipt precedes best-effort notification; retain send error separately.
            if let Err(send_error) = emit(&mut writer, receipt).await {
                save(&evidence.join(format!("{role}-child-notification-error.json")), &json!({"error":format!("{send_error:#}")}))?;
            }
        }
        outcome
    }.await;
    if let Err(error) = &result {
        save(
            &evidence.join(format!("{role}-child-return-error.json")),
            &json!({"role":role,"pid":std::process::id(),"error":format!("{error:#}")}),
        )?;
    }
    result
}

fn literal_test_batch(order: &[usize], text_type: &DataType) -> Result<RecordBatch> {
    let fields: Vec<_> = TEXT_FIELDS
        .iter()
        .map(|name| Field::new(*name, text_type.clone(), true))
        .chain(std::iter::once(Field::new(
            "sequence",
            DataType::Int64,
            true,
        )))
        .collect();
    let mut columns: Vec<ArrayRef> = TEXT_FIELDS
        .iter()
        .map(|name| {
            let values: Vec<String> = order
                .iter()
                .map(|n| literal(*n)[*name].as_str().unwrap().to_owned())
                .collect();
            let refs: Vec<&str> = values.iter().map(String::as_str).collect();
            match text_type {
                DataType::Utf8 => Arc::new(StringArray::from(refs)) as ArrayRef,
                DataType::LargeUtf8 => Arc::new(LargeStringArray::from(refs)) as ArrayRef,
                DataType::Utf8View => Arc::new(StringViewArray::from(refs)) as ArrayRef,
                _ => panic!("test requires an explicit supported string type"),
            }
        })
        .collect();
    columns.push(Arc::new(Int64Array::from(
        order
            .iter()
            .map(|n| i64::try_from(*n))
            .collect::<std::result::Result<Vec<_>, _>>()?,
    )));
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

fn replace_test_column(batch: &RecordBatch, column: usize, value: ArrayRef) -> Result<RecordBatch> {
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    fields[column] = Field::new(fields[column].name(), value.data_type().clone(), true);
    let mut columns = batch.columns().to_vec();
    columns[column] = value;
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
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

#[test]
fn polling_literal_oracle_accepts_native_text_representations() -> Result<()> {
    for datatype in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
        let first = literal_test_batch(&[0, 1], &datatype)?;
        let next = literal_test_batch(&[2, 3], &datatype)?;
        audit_literal_batches(&[first, next], 4)?;
    }
    Ok(())
}

#[test]
fn polling_literal_oracle_rejects_null_type_value_count_and_order() -> Result<()> {
    for datatype in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
        let batch = literal_test_batch(&[0, 1], &datatype)?;
        for column in 0..6 {
            let nulls =
                datafusion::arrow::array::new_null_array(batch.column(column).data_type(), 2);
            let invalid = replace_test_column(&batch, column, nulls)?;
            assert!(
                audit_literal_batches(&[invalid], 2).is_err(),
                "null field={column} accepted"
            );
        }
        for column in 0..5 {
            let invalid =
                replace_test_column(&batch, column, Arc::new(Int64Array::from(vec![0, 1])))?;
            assert!(
                audit_literal_batches(&[invalid], 2).is_err(),
                "nontext field={column} accepted"
            );
            let invalid = replace_test_column(
                &batch,
                column,
                Arc::new(StringViewArray::from(vec!["wrong0", "wrong1"])),
            )?;
            assert!(
                audit_literal_batches(&[invalid], 2).is_err(),
                "wrong literal field={column} accepted"
            );
        }
        let wrong_sequence_values =
            replace_test_column(&batch, 5, Arc::new(Int64Array::from(vec![1, 0])))?;
        assert!(audit_literal_batches(&[wrong_sequence_values], 2).is_err());
        let wrong_sequence =
            replace_test_column(&batch, 5, Arc::new(StringArray::from(vec!["0", "1"])))?;
        assert!(audit_literal_batches(&[wrong_sequence], 2).is_err());
        assert!(audit_literal_batches(&[batch], 3).is_err());
        assert!(audit_literal_batches(&[literal_test_batch(&[1, 0], &datatype)?], 2).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn polling_literal_oracle_reads_real_parquet_cast_order_views() -> Result<()> {
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::prelude::ParquetReadOptions;
    let directory = tempfile::tempdir()?;
    // Interleaved files and unsorted rows force the real ORDER BY path.
    for (file, order) in [("a.parquet", vec![4, 0, 2]), ("b.parquet", vec![3, 1])] {
        let batch = literal_test_batch(&order, &DataType::Utf8)?;
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(directory.path().join(file))?,
            batch.schema(),
            None,
        )?;
        writer.write(&batch)?;
        writer.close()?;
    }
    let context = SessionContext::new_with_config(
        SessionConfig::new().set_bool("datafusion.execution.parquet.schema_force_view_types", true),
    );
    context
        .register_parquet(
            "events",
            directory.path().to_str().context("UTF8 test path")?,
            ParquetReadOptions::default(),
        )
        .await?;
    let batches = context.sql(AUDIT_SQL).await?.collect().await?;
    anyhow::ensure!(!batches.is_empty(), "offline query produced no batches");
    for batch in &batches {
        for column in 0..5 {
            assert_eq!(
                batch.column(column).data_type(),
                &DataType::Utf8View,
                "offline SQL must exercise actual view output"
            );
        }
    }
    audit_literal_batches(&batches, 5)?;
    // Retain real output schema in the focused test log; not inferred from SQL VARCHAR.
    println!(
        "FLA187_OFFLINE_LITERAL_SCHEMA:{}",
        serde_json::to_string(&audit_batch_types(&batches))?
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn polling_child_failure_reaps_with_pending_control_read() -> Result<()> {
    let evidence = tempfile::tempdir()?;
    let mut child = ChildProcess::spawn("failure_probe", evidence.path()).await?;
    let probe = async {
        let armed = child.response("failure_armed", 5).await?;
        anyhow::ensure!(
            armed["control_read_pending"] == true,
            "probe did not poll real control read"
        );
        let gap = child.response("observation_gap", 5).await?;
        anyhow::ensure!(
            gap["reason"] == "control_contention" && gap.get("rows").is_none(),
            "gap synthesized data"
        );
        let continued = child.response("failure_armed", 5).await?;
        anyhow::ensure!(
            continued["control_read_pending"] == true,
            "observer did not continue after contention"
        );
        let failure = tokio::time::timeout(Duration::from_secs(5), child.next())
            .await
            .context("error notification deadline")?;
        anyhow::ensure!(
            failure.is_err(),
            "hard child error was accepted as progress"
        );
        let status = tokio::time::timeout(Duration::from_secs(5), child.child.wait())
            .await
            .context("failed child reap deadline")??;
        anyhow::ensure!(!status.success(), "failed child exited successfully");
        let receipt: Value = serde_json::from_slice(&std::fs::read(
            evidence.path().join("failure_probe-child-failure.json"),
        )?)?;
        anyhow::ensure!(
            receipt["identity"]["pid"] == child.pid
                && receipt["role"] == "failure_probe"
                && receipt["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("injected hard child failure")),
            "retained child error receipt differs"
        );
        anyhow::ensure!(
            evidence
                .path()
                .join("failure_probe-child-return-error.json")
                .is_file(),
            "return error receipt missing"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if probe.is_err() {
        child.terminate().await?;
    }
    probe
}

struct ChildProcess {
    child: Child,
    input: OwnedWriteHalf,
    lines: Frames,
    log: Vec<u8>,
    log_path: PathBuf,
    pid: u32,
    role: String,
}

impl ChildProcess {
    async fn spawn(role: &str, evidence: &Path) -> Result<Self> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let nonce = uuid::Uuid::new_v4().to_string();
        let stderr = std::fs::File::create(evidence.join(format!("{role}-child.stderr")))?;
        let stdout = std::fs::File::create(evidence.join(format!("{role}-child-test.stdout")))?;
        let mut child = Command::new(std::env::current_exe()?)
            .args([
                "--ignored",
                "--exact",
                CHILD_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env("FLA187_CHILD_ROLE", role)
            .env("FLA187_EVIDENCE_DIR", evidence)
            .env("FLA187_CONTROL_ADDRESS", listener.local_addr()?.to_string())
            .env("FLA187_CONTROL_NONCE", &nonce)
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr))
            .spawn()?;
        let pid = child.id().context("owned child PID")?;
        let connection = tokio::time::timeout(CONTROL_LIMIT, async {
            let (socket, address) = listener.accept().await?;
            anyhow::ensure!(address.ip().is_loopback(), "non-loopback control peer");
            let (reader, input) = socket.into_split();
            let mut lines = Frames::new(reader);
            let auth = lines.next().await?;
            anyhow::ensure!(
                auth["kind"] == "authenticated"
                    && auth["nonce"] == nonce
                    && auth["role"] == role
                    && auth["identity"]["pid"] == pid
                    && auth["identity"]["parent_pid"] == std::process::id(),
                "child control authentication differs"
            );
            Ok::<_, anyhow::Error>((input, lines))
        })
        .await
        .context("control accept/authentication deadline")
        .and_then(|x| x);
        let (input, lines) = match connection {
            Ok(value) => value,
            Err(error) => {
                if child.try_wait()?.is_none() {
                    child.start_kill()?;
                }
                tokio::time::timeout(Duration::from_secs(30), child.wait())
                    .await
                    .context("failed spawn child reap deadline")??;
                return Err(error);
            }
        };
        Ok(Self {
            child,
            input,
            lines,
            log: Vec::new(),
            log_path: evidence.join(format!("{role}-child.stdout")),
            pid,
            role: role.to_owned(),
        })
    }

    async fn command(&mut self, command: Value) -> Result<()> {
        emit(&mut self.input, command).await
    }

    async fn next(&mut self) -> Result<Value> {
        let value = self.lines.next().await?;
        // No await after consuming a complete frame: cancellation cannot discard responses.
        let line = format!("{MARKER}{value}\n");
        anyhow::ensure!(
            self.log.len() + line.len() <= 128 * MIB,
            "bounded observer log exhausted"
        );
        self.log.extend_from_slice(line.as_bytes());
        if value["kind"] == "child_error" {
            std::fs::write(&self.log_path, &self.log)?;
            anyhow::bail!("{} child reported error: {}", self.role, value["error"]);
        }
        Ok(value)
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

fn small_runtime() -> Result<Arc<IngestionRuntime>> {
    Ok(Arc::new(IngestionRuntime::new(Arc::new(
        GreedyMemoryPool::new(64 * MIB),
    ))))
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
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = small_runtime()?;
    let source = pipeline(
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
            .set("group.id", &contexts[0].config.group_id)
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
        &mut stopped,
        first.payload().context("old DATA")?,
        first.offset(),
    );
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
        &mut stopped,
        second.payload().context("old DATA")?,
        second.offset(),
    );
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
    let group = NativeGroup {
        contexts,
        queues: vec![Some((Arc::clone(&consumer), queue))],
        consumers: vec![consumer],
    };
    let anchor = Arc::clone(&runtime);
    let (_activation, incoming) = tokio::sync::mpsc::unbounded_channel();
    *runtime.handle.lock().unwrap() = Some(tokio::spawn(async move {
        let _activation = _activation;
        IngestionTask::dispatch(group, incoming, &anchor).await;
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
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = small_runtime()?;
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
