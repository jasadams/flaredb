//! Reading a source file in pieces that each fit in a load's share of memory.
//!
//! A scan is planned as byte ranges of the file. Up to one range per CPU is
//! read at a time, and their rows are handed out in file order: the range at
//! the front passes its batches straight on, and the ranges behind it read
//! ahead. Every batch is charged to the shared memory pool before it is kept.
//! When the front range cannot charge one, the rows gathered so far are a
//! piece. A file that fits in the share is one piece.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{Array, ArrayData, RecordBatch};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt as _;
use parquet::file::metadata::{ParquetMetaDataReader, RowGroupMetaData};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::ingestion::transform::{TransformConfig, apply_transforms, compute_full_schema};
use crate::segment::read_source_file;

/// A load holds at most this percentage of `--memory-limit`. Charged to it: the
/// decoded batches, the copy a seal encodes of them, and a Parquet row group for
/// each range being read. Not charged: a batch waiting for room, the page and
/// dictionaries being decoded, the footer, what the encoder holds beyond one
/// copy, and index builds.
const LOAD_SHARE_PERCENT: usize = 30;

/// The size of the byte ranges a file larger than the share is scanned in.
const SPLIT_RANGE_BYTES: u64 = 16 * 1024 * 1024;

/// The share of the pool a load may hold, or `None` for a pool with no limit.
fn load_share(pool: &dyn MemoryPool) -> Option<usize> {
    match pool.memory_limit() {
        MemoryLimit::Finite(limit) => Some(limit / 100 * LOAD_SHARE_PERCENT),
        MemoryLimit::Infinite | MemoryLimit::Unknown => None,
    }
}

/// The compressed size of the largest row group of a Parquet file, from its
/// footer.
fn largest_row_group(path: &Path) -> Result<usize> {
    let read = || -> Result<usize> {
        let file = std::fs::File::open(path)?;
        let metadata = ParquetMetaDataReader::new().parse_and_finish(&file)?;
        let largest = metadata
            .row_groups()
            .iter()
            .map(RowGroupMetaData::compressed_size)
            .max()
            .unwrap_or(0);
        Ok(usize::try_from(largest)?)
    };
    read().with_context(|| format!("failed to read {}", path.display()))
}

/// A row group is read whole, so one larger than the share is refused before
/// anything is read or saved.
fn check_row_group(path: &Path, bytes: usize, share: usize) -> Result<()> {
    if bytes > share {
        bail!(
            "{} has a row group of {bytes} bytes, more than the {share} bytes a load \
             may use ({LOAD_SHARE_PERCENT}% of --memory-limit); raise --memory-limit or \
             write the file with smaller row groups",
            path.display()
        );
    }
    Ok(())
}

/// What the load's batches have charged to the pool. An Arrow buffer that
/// several batches share is charged once.
struct Ledger {
    reservation: MemoryReservation,
    /// Buffer address to its size and the number of held batches using it.
    buffers: HashMap<usize, (usize, usize)>,
}

struct Budget {
    share: Option<usize>,
    /// Bytes charged for each row beyond its Arrow buffers.
    per_row: usize,
    /// The compressed size of the largest row group of a Parquet file, which a
    /// range holds while it reads; 0 for CSV.
    row_group: usize,
    ledger: Mutex<Ledger>,
    /// The index of the front range, and a count of releases.
    state: watch::Sender<(usize, u64)>,
}

/// The charge of one batch, or of one range's row group, released when dropped.
struct Hold {
    budget: Arc<Budget>,
    buffers: Vec<(usize, usize)>,
    row_bytes: usize,
}

/// A batch that has been charged to the pool.
struct Charged {
    batch: RecordBatch,
    _hold: Option<Hold>,
}

fn buffers_of(data: &ArrayData, out: &mut Vec<(usize, usize)>) {
    let nulls = data.nulls().map(NullBuffer::buffer);
    for buffer in data.buffers().iter().chain(nulls) {
        out.push((buffer.data_ptr().as_ptr() as usize, buffer.capacity()));
    }
    for child in data.child_data() {
        buffers_of(child, out);
    }
}

impl Budget {
    fn ledger(&self) -> std::sync::MutexGuard<'_, Ledger> {
        self.ledger.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Charge the row group a range holds while it reads, or `None` when there
    /// is no room. Every range is charged the largest of the file.
    fn charge_range(self: &Arc<Self>, front: bool) -> Option<Hold> {
        let (bytes, limit) = match self.share {
            Some(share) if front => (self.row_group, share),
            Some(share) => (self.row_group, share - share / 4),
            None => (0, 0),
        };
        if bytes > 0 {
            let ledger = self.ledger();
            if ledger.reservation.size() + bytes > limit
                || ledger.reservation.try_grow(bytes).is_err()
            {
                return None;
            }
        }
        Some(Hold {
            budget: Arc::clone(self),
            buffers: Vec::new(),
            row_bytes: bytes,
        })
    }

    /// Charge `batch`, or give it back when there is no room. A range behind
    /// the front leaves a quarter of the share free for the front.
    fn charge(
        self: &Arc<Self>,
        batch: RecordBatch,
        front: bool,
        cancelled: &AtomicBool,
    ) -> Result<Charged, RecordBatch> {
        let Some(share) = self.share else {
            return Ok(Charged { batch, _hold: None });
        };
        let mut buffers = Vec::new();
        for column in batch.columns() {
            buffers_of(&column.to_data(), &mut buffers);
        }
        let row_bytes = batch.num_rows() * self.per_row;
        let limit = if front { share } else { share - share / 4 };

        let mut ledger = self.ledger();
        if cancelled.load(Ordering::Relaxed) {
            return Err(batch);
        }
        let mut new = HashMap::new();
        for &(address, size) in &buffers {
            if !ledger.buffers.contains_key(&address) {
                new.insert(address, size);
            }
        }
        // Twice the buffers: sealing holds the batches and an encoded copy.
        let bytes = 2 * new.values().sum::<usize>() + row_bytes;
        if ledger.reservation.size() + bytes > limit || ledger.reservation.try_grow(bytes).is_err()
        {
            return Err(batch);
        }
        for &(address, size) in &buffers {
            ledger.buffers.entry(address).or_insert((size, 0)).1 += 1;
        }
        drop(ledger);
        Ok(Charged {
            batch,
            _hold: Some(Hold {
                budget: Arc::clone(self),
                buffers,
                row_bytes,
            }),
        })
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut ledger = self.budget.ledger();
        let mut freed = self.row_bytes;
        for &(address, _) in &self.buffers {
            if let Some((size, users)) = ledger.buffers.get_mut(&address) {
                *users -= 1;
                if *users == 0 {
                    freed += 2 * *size;
                    ledger.buffers.remove(&address);
                }
            }
        }
        ledger.reservation.shrink(freed);
        drop(ledger);
        self.budget.state.send_modify(|state| state.1 += 1);
    }
}

enum Message {
    Rows(Charged),
    /// The front range has no room for its next batch; it tries again when told.
    Blocked(oneshot::Sender<()>),
    Done,
    Failed(anyhow::Error),
}

struct Range {
    messages: mpsc::UnboundedReceiver<Message>,
    cancelled: Arc<AtomicBool>,
    task: JoinHandle<()>,
    /// The row group's charge, taken back by the task when it has read the range.
    row_group: Arc<Mutex<Option<Hold>>>,
}

impl Drop for Range {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
        self.task.abort();
        // The task only goes when it next yields, and the room is wanted now.
        release(&self.row_group);
    }
}

fn release(charge: &Mutex<Option<Hold>>) {
    charge.lock().unwrap_or_else(PoisonError::into_inner).take();
}

/// The rows of one piece, in file order. Their memory stays charged until the
/// piece is dropped.
pub struct Piece {
    rows: Vec<Charged>,
    last: bool,
}

impl Piece {
    /// How many rows of the file the piece holds.
    #[must_use]
    pub fn num_rows(&self) -> usize {
        self.rows
            .iter()
            .map(|charged| charged.batch.num_rows())
            .sum()
    }

    /// Whether the file ends with this piece.
    #[must_use]
    pub const fn is_last(&self) -> bool {
        self.last
    }

    /// The piece's batches. They share the piece's Arrow buffers.
    #[must_use]
    pub fn batches(&self) -> Vec<RecordBatch> {
        self.rows
            .iter()
            .map(|charged| charged.batch.clone())
            .collect()
    }
}

impl std::fmt::Debug for Piece {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Piece")
            .field("batches", &self.rows.len())
            .field("last", &self.last)
            .finish()
    }
}

/// A source file being read piece by piece.
pub struct LoadReader {
    path: PathBuf,
    table: Option<Schema>,
    schema: SchemaRef,
    transforms: Arc<[TransformConfig]>,
    plan: Arc<dyn ExecutionPlan>,
    context: SessionContext,
    budget: Arc<Budget>,
    concurrency: usize,
    /// The ranges being read, the front one first.
    reading: VecDeque<Range>,
    front: usize,
    /// No range is read behind the front: until the front has made progress, or
    /// for the rest of the first piece once it gave up what was read ahead.
    front_only: bool,
    /// A piece has been handed out that the file does not end with.
    split: bool,
    blocked: Option<oneshot::Sender<()>>,
}

impl std::fmt::Debug for LoadReader {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LoadReader")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl LoadReader {
    /// Plan the read of `path` into a table with schema `table`, charging what
    /// is read to `pool`. `per_row` is what the caller will hold for each row
    /// beyond the row itself.
    ///
    /// # Errors
    /// The file cannot be opened or its scan cannot be planned.
    pub async fn open(
        path: &Path,
        table: Option<&Schema>,
        transforms: Option<&[TransformConfig]>,
        pool: &Arc<dyn MemoryPool>,
        per_row: usize,
    ) -> Result<Self> {
        let share = load_share(pool.as_ref());
        let size = std::fs::metadata(path)
            .with_context(|| format!("failed to read {}", path.display()))?
            .len();
        // Without work stealing each partition keeps its own range, so the
        // partitions in order are the file's row order.
        let mut config = SessionConfig::new().set_bool(
            "datafusion.execution.enable_file_stream_work_stealing",
            false,
        );
        let concurrency = config.target_partitions();
        // A file larger than the share is split into more, smaller ranges, so
        // that reading ahead holds little and stays parallel.
        if share.is_some_and(|share| size > share as u64) {
            let ranges = usize::try_from(size.div_ceil(SPLIT_RANGE_BYTES))?;
            config = config.with_target_partitions(ranges.max(concurrency));
        }
        let context = SessionContext::new_with_config(config);
        let row_group = match share {
            Some(share) if path.extension().is_some_and(|ext| ext == "parquet") => {
                let largest = largest_row_group(path)?;
                check_row_group(path, largest, share)?;
                largest
            }
            _ => 0,
        };
        // Row groups read ahead take at most half the share, leaving the other
        // half for the rows of the piece.
        let concurrency = match share {
            Some(share) if row_group > 0 => concurrency.min((share / 2 / row_group).max(1)),
            _ => concurrency,
        };
        let frame = read_source_file(&context, path, table).await?;
        let base: SchemaRef = Arc::clone(frame.schema().inner());
        let transforms: Arc<[TransformConfig]> = transforms.unwrap_or_default().into();
        let schema = if transforms.is_empty() {
            base
        } else {
            Arc::new(compute_full_schema(&base, &transforms))
        };
        let plan = frame
            .create_physical_plan()
            .await
            .with_context(|| format!("failed to read {}", path.display()))?;
        let budget = Arc::new(Budget {
            share,
            per_row,
            row_group,
            ledger: Mutex::new(Ledger {
                reservation: MemoryConsumer::new("load").register(pool),
                buffers: HashMap::new(),
            }),
            state: watch::Sender::new((0, 0)),
        });
        Ok(Self {
            path: path.to_path_buf(),
            table: table.cloned(),
            schema,
            transforms,
            plan,
            context,
            budget,
            concurrency,
            reading: VecDeque::new(),
            front: 0,
            front_only: false,
            split: false,
            blocked: None,
        })
    }

    /// The schema of the batches, transforms applied.
    #[must_use]
    pub const fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The next piece of the file, or `None` when it has all been read. Drop
    /// each piece before asking for the next.
    ///
    /// # Errors
    /// The file cannot be read, or one batch of it does not fit in the share.
    pub async fn next_piece(&mut self) -> Result<Option<Piece>> {
        if let Some(retry) = self.blocked.take() {
            // The task waits for the reply for as long as its receiver lives.
            let _ = retry.send(());
        }
        let mut rows = Vec::new();
        loop {
            self.start_ranges()?;
            let Some(range) = self.reading.front_mut() else {
                if self.front == self.plan.output_partitioning().partition_count() {
                    break;
                }
                // The next range's row group does not fit beside these rows.
                if rows.is_empty() {
                    return Err(self.no_room());
                }
                return Ok(Some(self.cut(rows)));
            };
            match range.messages.recv().await {
                Some(Message::Rows(charged)) => {
                    self.front_only &= !self.split;
                    rows.push(charged);
                }
                Some(Message::Done) => {
                    self.reading.pop_front();
                    self.front += 1;
                    let front = self.front;
                    self.budget.state.send_modify(|state| state.0 = front);
                }
                Some(Message::Blocked(retry)) => {
                    // What is read ahead must not split a file that fits, so
                    // the first piece gives it up before it is closed.
                    let give_up = !self.split && self.reading.len() > 1;
                    if !rows.is_empty() && !give_up {
                        self.blocked = Some(retry);
                        return Ok(Some(self.cut(rows)));
                    }
                    if self.reading.len() == 1 {
                        return Err(self.no_room());
                    }
                    // What was read ahead is in the front's way. It is read
                    // again later.
                    self.reading.truncate(1);
                    self.front_only = true;
                    let _ = retry.send(());
                }
                Some(Message::Failed(error)) => return Err(self.explain(error).await),
                None => bail!("reading {} stopped unexpectedly", self.path.display()),
            }
        }
        Ok((!rows.is_empty()).then_some(Piece { rows, last: true }))
    }

    /// Close a piece that the file does not end with.
    const fn cut(&mut self, rows: Vec<Charged>) -> Piece {
        self.split = true;
        self.front_only = false;
        Piece { rows, last: false }
    }

    fn no_room(&self) -> anyhow::Error {
        anyhow::anyhow!(
            "one batch of {} does not fit in the memory a load may use (at most \
             {LOAD_SHARE_PERCENT}% of --memory-limit, less when the pool is busy); raise \
             --memory-limit (for a Parquet file, smaller row groups also help)",
            self.path.display()
        )
    }

    async fn explain(&self, error: anyhow::Error) -> anyhow::Error {
        let error = error.context(format!("failed to read {}", self.path.display()));
        match &self.table {
            Some(table) if self.path.extension().is_some_and(|ext| ext == "csv") => {
                crate::load_source::explain_csv_error(&self.path, table, error).await
            }
            _ => error,
        }
    }

    fn start_ranges(&mut self) -> Result<()> {
        let total = self.plan.output_partitioning().partition_count();
        while self.front + self.reading.len() < total {
            let behind_front = !self.reading.is_empty();
            if behind_front {
                let full = self.budget.share.is_some_and(|share| {
                    self.budget.ledger().reservation.size() >= share - share / 4
                });
                if self.front_only || full || self.reading.len() >= self.concurrency {
                    break;
                }
            }
            let Some(charge) = self.budget.charge_range(!behind_front) else {
                break;
            };
            let row_group = Arc::new(Mutex::new(Some(charge)));
            let held = Arc::clone(&row_group);
            let index = self.front + self.reading.len();
            let mut stream = self.plan.execute(index, self.context.task_ctx())?;
            let (sender, messages) = mpsc::unbounded_channel();
            let cancelled = Arc::new(AtomicBool::new(false));
            let budget = Arc::clone(&self.budget);
            let transforms = Arc::clone(&self.transforms);
            let stop = Arc::clone(&cancelled);
            let task = tokio::spawn(async move {
                let mut state = budget.state.subscribe();
                while let Some(next) = stream.next().await {
                    let next = next.map_err(anyhow::Error::from).and_then(|batch| {
                        if transforms.is_empty() {
                            Ok(batch)
                        } else {
                            apply_transforms(&batch, &transforms)
                                .context("failed to apply transforms to the source file")
                        }
                    });
                    let mut batch = match next {
                        Ok(batch) => batch,
                        Err(error) => {
                            let _ = sender.send(Message::Failed(error));
                            return;
                        }
                    };
                    loop {
                        let front = state.borrow_and_update().0 == index;
                        batch = match budget.charge(batch, front, &stop) {
                            Ok(charged) => {
                                if sender.send(Message::Rows(charged)).is_err() {
                                    return;
                                }
                                break;
                            }
                            Err(batch) => batch,
                        };
                        if front {
                            let (retry, told) = oneshot::channel();
                            if sender.send(Message::Blocked(retry)).is_err() || told.await.is_err()
                            {
                                return;
                            }
                        } else if state.changed().await.is_err() {
                            return;
                        }
                    }
                }
                drop(stream);
                release(&held);
                let _ = sender.send(Message::Done);
            });
            self.reading.push_back(Range {
                messages,
                cancelled,
                task,
                row_group,
            });
        }
        Ok(())
    }
}
