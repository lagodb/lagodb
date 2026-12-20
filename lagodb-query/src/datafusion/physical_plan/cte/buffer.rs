//! The buffered output of one serial CTE body, shared by all its scans.
//!
//! Each body partition is buffered in memory until its reservation fails,
//! and the rest of the partition goes to one spill file, so a partition is an
//! in-memory prefix followed by spill files. Replay memory pressure moves a
//! suffix of that prefix to a new spill file, read before the older ones.
//! Batches are never removed from the middle of the prefix and nothing is
//! appended once a partition spills.
//!
//! That order makes shared buffers cheap to account. An aggregate emits its
//! output as zero-copy slices of one batch, so consecutive batches hold the
//! same buffers. Each batch reserves only the buffers no earlier batch of its
//! partition holds (`RecordBatchMemoryCounter`). A buffer is charged to the
//! first batch holding it, and a suffix is removed before that batch, so the
//! increments of a removed suffix are exactly the memory its removal releases.
//! Arbitrary eviction would invalidate this; it would need
//! `RecordBatchMemoryTracker`, which releases a batch's buffers only once no
//! batch holds them.
//!
//! Adapted from DataFusion 56.0.0's `materialized_cte.rs`
//! (`datafusion-physical-plan`), Apache License 2.0, copyright The Apache
//! Software Foundation. DataFusion reserves `get_array_memory_size` for every
//! batch, which charges an aggregate's whole output once per slice
//! (apache/datafusion#22526), and keeps its buffer private. The
//! reservations differ from that file, and so does spilling: every spill
//! path writes pieces sized as Arrow IPC writes them and bounded by
//! `work_mem` (`spill.rs`), and the replay reservation measures what the pool
//! lacks before moving batches, cut to the replay memory the move can
//! afford (`replay.rs`). Compare the two when upgrading DataFusion,
//! and drop this copy once DataFusion accounts shared buffers and bounds its
//! spilled batches.

use std::fmt;
use std::pin::Pin;
use std::result::Result as StdResult;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use datafusion::common::runtime::JoinSet;
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, SpillFile, TaskContext};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, SpillMetrics,
};
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use futures::future::{BoxFuture, Shared};
use futures::stream::BoxStream;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};

use super::replay::{ReplayBudget, reserve_replay_memory};
use super::spill::{SpillPieces, spilled_size};

type SharedResult<T> = StdResult<T, Arc<DataFusionError>>;
type OutputFuture = Shared<BoxFuture<'static, SharedResult<Arc<MaterializedOutput>>>>;

/// One in-memory batch and the reservation it added: the bytes of the
/// buffers no earlier batch of its partition holds.
struct BufferedBatch {
    batch: RecordBatch,
    reserved_bytes: usize,
}

/// The buffered output of one body partition: an in-memory prefix followed by
/// spill files with the remaining batches, in order.
pub(super) struct BufferedPartition {
    batches: Vec<BufferedBatch>,
    spill_files: Vec<Arc<dyn SpillFile>>,
    /// The memory size of the largest batch in `spill_files` when decoded
    /// ([`SpillPieces`]).
    max_spilled_batch_size: usize,
    /// Holds `batches`. Released when the buffer is dropped.
    reservation: MemoryReservation,
}

/// A plan to move the in-memory batches `split..` of a [`BufferedPartition`]
/// to a spill file, made alone ([`BufferedPartition::plan_covering`]) or with
/// moves of other partitions (`replay.rs`).
pub(super) struct SpillPlan {
    split: usize,
    /// A batch larger than this is written in pieces of about this size.
    piece_size: usize,
    /// The bytes of the moved batches as written whole, which does not
    /// depend on how they are cut.
    spill_bytes: usize,
}

impl SpillPlan {
    pub(super) const fn new(
        split: usize,
        piece_size: usize,
        spill_bytes: usize,
    ) -> Self {
        Self {
            split,
            piece_size,
            spill_bytes,
        }
    }

    /// Whether this move writes less than `other`. Of two moves that cover
    /// what the pool lacks, the one that writes less is made, whatever their
    /// gain: a move's gain is not what it writes, because the replay memory
    /// it adds is deducted and a batch that first holds shared buffers
    /// releases them all.
    ///
    /// Only bytes are compared. A move of the later slices of an aggregate's
    /// output releases their array objects, whose buffers an earlier batch
    /// holds, so it can cover a small lack while writing much more than it
    /// releases, and it is cut into small pieces, each one IPC message and
    /// one decoded batch. Moving the batch that holds the buffers as well
    /// writes more in larger pieces. Weighing the pieces would need the size
    /// of a message, which nothing here measures, so the smaller write wins.
    pub(super) const fn writes_less_than(&self, other: &Self) -> bool {
        self.spill_bytes < other.spill_bytes
    }
}

impl BufferedPartition {
    /// The size of the largest batch in the spill files when decoded.
    pub(super) const fn max_spilled_batch_size(&self) -> usize {
        self.max_spilled_batch_size
    }

    /// Plan the shortest move of in-memory batches from the end of `batches`
    /// that gains at least `lacking`, or `None` if no move does.
    ///
    /// A move releases the suffix's reservation increments, less the replay
    /// memory its pieces add (`budget`). Its piece size is the largest that
    /// adds no more than what it releases beyond `lacking`
    /// ([`ReplayBudget::piece_size`]), so a longer suffix is cut into
    /// larger pieces.
    ///
    /// A suffix that releases less than `lacking` cannot cover it, and its
    /// batches are not cut. From the first suffix that releases `lacking`,
    /// the largest whole batch is tried first: what the pieces add is at most
    /// what it adds, so if that fits, the suffix covers. Only a bound that
    /// fits accepts a suffix; otherwise the suffix is cut at its piece size,
    /// and later batches at theirs. Cut at a larger size, a piece either fits
    /// that size or is a single row larger than it, which every cut writes in
    /// a piece no smaller than the row, so the largest measured piece decides
    /// exactly whether the suffix covers.
    pub(super) fn plan_covering(
        &self,
        lacking: usize,
        budget: &ReplayBudget,
    ) -> Result<Option<SpillPlan>> {
        let mut released = 0;
        let mut spill_bytes = 0;
        let mut whole = 0;
        // The largest measured piece, once the suffix is cut.
        let mut cut: Option<usize> = None;
        let mut pieces = SpillPieces::new(1);
        for (split, buffered) in self.batches.iter().enumerate().rev() {
            released += buffered.reserved_bytes;
            let Some(room) = released.checked_sub(lacking) else {
                let size = spilled_size(&buffered.batch)?;
                spill_bytes += size;
                whole = whole.max(size);
                continue;
            };
            let piece_size = budget.piece_size(room);
            pieces.set_piece_size(piece_size);
            let size = match cut.as_mut() {
                Some(largest) => {
                    let (piece, size) = pieces.measure(&buffered.batch)?;
                    *largest = (*largest).max(piece);
                    size
                }
                None => spilled_size(&buffered.batch)?,
            };
            spill_bytes += size;
            whole = whole.max(size);
            let bound = match cut {
                Some(largest) => largest,
                None if budget.added(piece_size.max(whole)) <= room => whole,
                None => {
                    let mut largest = 0;
                    for batch in &self.batches[split..] {
                        largest = largest.max(pieces.measure(&batch.batch)?.0);
                    }
                    *cut.insert(largest)
                }
            };
            let added = budget.added(piece_size.max(bound));
            if added <= room {
                return Ok(Some(SpillPlan::new(split, piece_size, spill_bytes)));
            }
        }
        Ok(None)
    }

    /// The suffixes of `batches`, shortest first: for each, the memory its
    /// move releases, the bytes it writes whole and its largest piece cut at
    /// `piece_size`. A piece larger than `piece_size` is a single row, which
    /// every cut writes in a piece no smaller, so the pieces of a suffix can
    /// fit a size of at least `piece_size` exactly when its largest piece
    /// does.
    pub(super) fn spill_profile(&self, piece_size: usize) -> Result<Vec<SuffixStep>> {
        let mut pieces = SpillPieces::new(piece_size);
        let mut steps = Vec::with_capacity(self.batches.len());
        let mut step = SuffixStep {
            split: self.batches.len(),
            released: 0,
            spill_bytes: 0,
            largest: 0,
        };
        for (split, buffered) in self.batches.iter().enumerate().rev() {
            let (piece, size) = pieces.measure(&buffered.batch)?;
            step = SuffixStep {
                split,
                released: step.released + buffered.reserved_bytes,
                spill_bytes: step.spill_bytes + size,
                largest: step.largest.max(piece),
            };
            steps.push(step);
        }
        Ok(steps)
    }

    /// Move the in-memory batches of `plan` to a new spill file. The new file
    /// is read before the existing spill files, so the order of the partition
    /// is kept. The suffix's batches are dropped before its increments are
    /// released. A batch is written in pieces of the plan's piece size.
    pub(super) fn spill(
        &mut self,
        plan: &SpillPlan,
        spill_manager: &SpillManager,
    ) -> Result<()> {
        let suffix = self.batches.split_off(plan.split);
        let mut file = spill_manager.create_in_progress_file("SerialCte")?;
        let mut released = 0;
        let mut pieces = SpillPieces::new(plan.piece_size);
        for buffered in suffix {
            released += buffered.reserved_bytes;
            pieces
                .write(&buffered.batch, |piece| file.append_batch(piece).map(drop))?;
        }
        self.max_spilled_batch_size =
            self.max_spilled_batch_size.max(pieces.max_size());
        if let Some(file) = file.finish()? {
            self.spill_files.insert(0, file);
        }
        self.reservation.shrink(released);
        Ok(())
    }
}

/// The in-memory batches `split..` of a [`BufferedPartition`], as
/// [`BufferedPartition::spill_profile`] measures them.
#[derive(Clone, Copy)]
pub(super) struct SuffixStep {
    pub(super) split: usize,
    /// The reservation increments of the suffix.
    pub(super) released: usize,
    /// The bytes of the suffix's batches as written whole.
    pub(super) spill_bytes: usize,
    /// The largest piece of the suffix.
    pub(super) largest: usize,
}

/// The materialized output of a CTE body.
struct MaterializedOutput {
    partitions: Vec<BufferedPartition>,
    spill_manager: SpillManager,
    /// Memory for the batches that the scans decode from the spill files.
    /// Released when the buffer is dropped.
    _replay_reservation: MemoryReservation,
}

/// State shared by one [`super::SerialCteExec`] and all its
/// [`super::SerialCteScanExec`]s.
pub(in crate::datafusion) struct SerialCteBuffer {
    name: String,
    /// The session's `work_mem`, the memory each body partition buffers in
    /// (`QueryExecutionLimits`), which also bounds the spilled pieces.
    work_mem_bytes: usize,
    /// The body to run. [`super::SerialCteExec`] updates it every time it is
    /// rebuilt, so it is the body of the final plan. A scan can run the body
    /// before the owning node executes, for example from a scalar subquery.
    body: Mutex<Option<Arc<dyn ExecutionPlan>>>,
    /// The run of the body, started by the first consumer to execute.
    output: Mutex<Option<SharedResult<OutputFuture>>>,
    /// The partitions of all scans bound to this buffer, which all read the
    /// body at once (`replay.rs`). A count that publishes no other data, so
    /// `Relaxed` suffices: every scan registers while the plan is built,
    /// before any partition executes and starts the body.
    readers: AtomicUsize,
    /// The metrics of the current run, replaced by [`Self::reset`].
    metrics: Mutex<ExecutionPlanMetricsSet>,
}

impl fmt::Debug for SerialCteBuffer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SerialCteBuffer")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl SerialCteBuffer {
    pub(super) fn new(name: String, work_mem_bytes: usize) -> Self {
        Self {
            name,
            work_mem_bytes,
            body: Mutex::new(None),
            output: Mutex::new(None),
            readers: AtomicUsize::new(0),
            metrics: Mutex::new(ExecutionPlanMetricsSet::new()),
        }
    }

    pub(super) fn name(&self) -> &str {
        &self.name
    }

    pub(super) fn set_body(&self, body: Arc<dyn ExecutionPlan>) {
        *self.body.lock().unwrap_or_else(PoisonError::into_inner) = Some(body);
    }

    /// The metrics of the current run.
    pub(super) fn metrics(&self) -> MetricsSet {
        self.metrics
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone_inner()
    }

    pub(super) fn add_scan(&self, partitions: usize) {
        self.readers.fetch_add(partitions, Ordering::Relaxed);
    }

    /// Forget the run and its metrics, so the next consumer runs the body
    /// again and reports that run alone, as DataFusion's operators replace
    /// their metrics in `reset_state`.
    pub(super) fn reset(&self) {
        *self.output.lock().unwrap_or_else(PoisonError::into_inner) = None;
        *self.metrics.lock().unwrap_or_else(PoisonError::into_inner) =
            ExecutionPlanMetricsSet::new();
    }

    /// A future that resolves once the body has been fully buffered. The body
    /// runs at most once per run, whichever consumer asks first; a failure to
    /// start it is shared the same way.
    fn materialize(&self, context: Arc<TaskContext>) -> Result<OutputFuture> {
        let mut output = self.output.lock().unwrap_or_else(PoisonError::into_inner);
        let started = output.get_or_insert_with(|| {
            let body = self
                .body
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
                .ok_or_else(|| {
                    Arc::new(DataFusionError::Internal(format!(
                        "SerialCte {} has no body",
                        self.name
                    )))
                })?;
            let name = self.name.clone();
            let work_mem_bytes = self.work_mem_bytes;
            let readers = self.readers.load(Ordering::Relaxed);
            let metrics = self
                .metrics
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let future = async move {
                buffer_body(name, body, work_mem_bytes, readers, context, metrics)
                    .await
                    .map(Arc::new)
                    .map_err(Arc::new)
            };
            Ok(future.boxed().shared())
        });
        started.clone().map_err(DataFusionError::Shared)
    }

    /// The batches of scan partition `partition` of `output_partitions`,
    /// once the body is buffered.
    pub(super) fn scan(
        &self,
        partition: usize,
        output_partitions: usize,
        context: Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let output = self.materialize(context)?;
        Ok(futures::stream::once(async move {
            let output = output.await.map_err(DataFusionError::Shared)?;
            replay(output, partition, output_partitions)
        })
        .try_flatten()
        .boxed())
    }
}

async fn buffer_body(
    name: String,
    body: Arc<dyn ExecutionPlan>,
    work_mem_bytes: usize,
    readers: usize,
    context: Arc<TaskContext>,
    metrics: ExecutionPlanMetricsSet,
) -> Result<MaterializedOutput> {
    let spill_manager = SpillManager::new(
        context.runtime_env(),
        SpillMetrics::new(&metrics, 0),
        body.schema(),
    )
    .with_compression_type(context.session_config().spill_compression());
    let buffered_rows = MetricBuilder::new(&metrics).global_counter("buffered_rows");
    let body_partitions = body.output_partitioning().partition_count();
    // The pool holds `work_mem` per body partition for the CTE. With pieces
    // of at most an equal share of it per scan partition, all of which read
    // at once, the replay of every spilled batch fits that budget, unless a
    // single row is larger than the share.
    let piece_limit =
        (work_mem_bytes.saturating_mul(body_partitions) / readers.max(1)).max(1);

    let mut join_set = JoinSet::new();
    for partition in 0..body_partitions {
        let stream = body.execute(partition, Arc::clone(&context))?;
        let reservation =
            MemoryConsumer::new(format!("SerialCte[{name}][{partition}]"))
                .with_can_spill(true)
                .register(context.memory_pool());
        let spill_manager = spill_manager.clone();
        let buffered_rows = buffered_rows.clone();
        join_set.spawn(async move {
            let result = buffer_partition(
                stream,
                reservation,
                &spill_manager,
                piece_limit,
                &buffered_rows,
            )
            .await;
            (partition, result)
        });
    }

    let mut partitions = Vec::with_capacity(join_set.len());
    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok((partition, result)) => partitions.push((partition, result?)),
            Err(error) if error.is_panic() => {
                std::panic::resume_unwind(error.into_panic())
            }
            Err(error) => {
                return Err(DataFusionError::Internal(format!(
                    "SerialCte task failed: {error}"
                )));
            }
        }
    }
    partitions.sort_by_key(|(partition, _)| *partition);
    let mut partitions: Vec<_> = partitions
        .into_iter()
        .map(|(_, partition)| partition)
        .collect();

    let mut replay_reservation =
        MemoryConsumer::new(format!("SerialCte[{name}] replay"))
            .register(context.memory_pool());
    reserve_replay_memory(
        &mut partitions,
        readers,
        piece_limit,
        &spill_manager,
        &mut replay_reservation,
    )?;
    Ok(MaterializedOutput {
        partitions,
        spill_manager,
        _replay_reservation: replay_reservation,
    })
}

/// Buffer one body partition. A batch reserves the buffers no earlier batch
/// of the partition holds; the first reservation that fails sends that batch
/// and every later one to the spill file, in pieces of at most `piece_limit`,
/// so the counter, which only sees the in-memory prefix, is no longer needed.
async fn buffer_partition(
    mut stream: SendableRecordBatchStream,
    reservation: MemoryReservation,
    spill_manager: &SpillManager,
    piece_limit: usize,
    buffered_rows: &Count,
) -> Result<BufferedPartition> {
    let mut batches = Vec::new();
    let mut counter = Some(RecordBatchMemoryCounter::new());
    let mut spill = None;
    let mut pieces = SpillPieces::new(piece_limit);
    while let Some(batch) = stream.next().await.transpose()? {
        buffered_rows.add(batch.num_rows());
        if let Some(retained) = counter.as_mut() {
            let reserved_bytes = retained.count_batch_with_array_overhead(&batch);
            if reservation.try_grow(reserved_bytes).is_ok() {
                batches.push(BufferedBatch {
                    batch,
                    reserved_bytes,
                });
                continue;
            }
            counter = None;
        }
        // Once a partition spills, every later batch goes to the same file,
        // so replay keeps the order of the partition.
        let file = match spill.as_mut() {
            Some(file) => file,
            None => spill.insert(spill_manager.create_in_progress_file("SerialCte")?),
        };
        pieces.write(&batch, |piece| file.append_batch(piece).map(drop))?;
    }
    let spill_file = match spill {
        Some(mut file) => file.finish()?,
        None => None,
    };
    Ok(BufferedPartition {
        batches,
        spill_files: spill_file.into_iter().collect(),
        max_spilled_batch_size: pieces.max_size(),
        reservation,
    })
}

/// Stream the buffered partitions `partition, partition + n, ...` of `output`,
/// where `n` is the number of output partitions of the scan.
fn replay(
    output: Arc<MaterializedOutput>,
    partition: usize,
    output_partitions: usize,
) -> Result<ReplayStream> {
    let mut streams = Vec::new();
    for buffered in output
        .partitions
        .iter()
        .skip(partition)
        .step_by(output_partitions)
    {
        let schema = Arc::clone(output.spill_manager.schema());
        let batches: Vec<_> = buffered
            .batches
            .iter()
            .map(|buffered| Ok(buffered.batch.clone()))
            .collect();
        streams.push(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        )) as SendableRecordBatchStream);
        // Read without read-ahead, so that the decoded batch fits in the
        // replay reservation.
        for file in &buffered.spill_files {
            streams.push(output.spill_manager.read_spill_as_stream_unbuffered(
                Arc::clone(file),
                Some(buffered.max_spilled_batch_size),
            )?);
        }
    }
    Ok(ReplayStream {
        stream: futures::stream::iter(streams).flatten().boxed(),
        _output: output,
    })
}

/// The replay of one scan partition.
///
/// Holds the [`MaterializedOutput`], and with it the memory reservations of
/// the buffered batches and of the spill reads, until the replay is dropped.
/// The scan can outlive its plan, for example when the plan is dropped after
/// `execute`, so the output must not be released earlier.
struct ReplayStream {
    stream: BoxStream<'static, Result<RecordBatch>>,
    _output: Arc<MaterializedOutput>,
}

impl Stream for ReplayStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        self.stream.poll_next_unpin(context)
    }
}
