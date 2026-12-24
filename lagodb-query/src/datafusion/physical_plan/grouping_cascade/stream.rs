//! Execution of a grouping cascade in one partition.

use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::Result;
use datafusion::execution::{
    RecordBatchStream, SendableRecordBatchStream, TaskContext,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::BaselineMetrics;
use futures::{Stream, StreamExt};

use super::levels::CascadeLevels;

/// Runs one partition of every level.
///
/// Levels run depth first: each batch a level returns goes to the coarser
/// levels reading it, which consume it before the level is polled again, so
/// at most one batch waits per level. A level starts with its first input
/// and is dropped with its last output. A level that returns its groups only
/// after its last input keeps the coarser ones from starting until then, so a
/// `ROLLUP` has two levels alive at a time, and a tree of sets also those
/// waiting beside the one being polled. A parallel task's partial levels return
/// groups early when memory runs out, which can start every level.
pub(super) struct GroupingCascadeStream {
    schema: SchemaRef,
    levels: Arc<CascadeLevels>,
    partition: usize,
    context: Arc<TaskContext>,
    /// The started levels, by level.
    running: Vec<Option<RunningLevel>>,
    /// The levels to poll, the last one first. A level above another reads,
    /// directly or not, what that one returned.
    pending: Vec<usize>,
    baseline: BaselineMetrics,
}

struct RunningLevel {
    output: SendableRecordBatchStream,
    /// `None` for the finest level, which reads the operator's input.
    input: Option<Arc<LevelInput>>,
}

impl RunningLevel {
    /// Whether the level waits for the finer level's next batch, and for
    /// nothing else.
    fn needs_input(&self) -> bool {
        self.input
            .as_ref()
            .is_some_and(|input| input.state().requested)
    }
}

impl GroupingCascadeStream {
    pub(super) fn try_new(
        schema: SchemaRef,
        levels: Arc<CascadeLevels>,
        partition: usize,
        context: Arc<TaskContext>,
        baseline: BaselineMetrics,
    ) -> Result<Self> {
        let finest = levels.finest();
        let mut running: Vec<Option<RunningLevel>> =
            (0..levels.len()).map(|_| None).collect();
        running[finest] = Some(RunningLevel {
            output: levels
                .get(finest)
                .aggregate
                .execute(partition, Arc::clone(&context))?,
            input: None,
        });
        Ok(Self {
            schema,
            levels,
            partition,
            context,
            running,
            pending: vec![finest],
            baseline,
        })
    }

    /// The input of `level`, a coarser one, which this starts if it has not.
    fn input_of(&mut self, level: usize, schema: &SchemaRef) -> Result<&LevelInput> {
        if self.running[level].is_none() {
            let plan = self.levels.get(level);
            let input = Arc::new(LevelInput::default());
            plan.input
                .as_ref()
                .expect("only the finest level reads the operator's input")
                .put(
                    self.partition,
                    Box::pin(LevelInputStream {
                        schema: Arc::clone(schema),
                        input: Arc::clone(&input),
                    }),
                )?;
            self.running[level] = Some(RunningLevel {
                output: plan
                    .aggregate
                    .execute(self.partition, Arc::clone(&self.context))?,
                input: Some(input),
            });
        }
        Ok(self.running[level]
            .as_ref()
            .and_then(|running| running.input.as_deref())
            .expect("a coarser level was started with an input"))
    }

    /// Hands `batch`, which `level` returned, to the levels reading it, or
    /// the end of its output without one, and polls them next.
    fn feed_coarser(
        &mut self,
        level: usize,
        batch: Option<&RecordBatch>,
    ) -> Result<()> {
        let levels = Arc::clone(&self.levels);
        let elapsed_compute = self.baseline.elapsed_compute().clone();
        for coarser in &levels.get(level).coarser {
            let input = self.input_of(coarser.level, &coarser.schema)?;
            match batch {
                Some(batch) => {
                    let _timer = elapsed_compute.timer();
                    input.put(coarser.select(batch)?);
                }
                None => input.close(),
            }
            self.pending.push(coarser.level);
        }
        Ok(())
    }

    fn poll_levels(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch>>> {
        while let Some(&level) = self.pending.last() {
            let running = self.running[level]
                .as_mut()
                .expect("a pending level has started and not ended");
            match running.output.poll_next_unpin(context) {
                Poll::Ready(Some(Ok(batch))) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    self.feed_coarser(level, Some(&batch))?;
                    // The levels time their own work.
                    let _timer = self.baseline.elapsed_compute().timer();
                    return Poll::Ready(Some(
                        self.levels
                            .get(level)
                            .grouping_set_rows(&self.schema, &batch),
                    ));
                }
                Poll::Ready(Some(Err(error))) => {
                    return Poll::Ready(Some(Err(error)));
                }
                Poll::Ready(None) => {
                    self.pending.pop();
                    self.running[level] = None;
                    self.feed_coarser(level, None)?;
                }
                // The finer level, next in line, has to return a batch first.
                Poll::Pending if running.needs_input() => {
                    self.pending.pop();
                }
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(None)
    }
}

impl Stream for GroupingCascadeStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let output = self.poll_levels(context);
        if matches!(output, Poll::Ready(Some(Err(_)))) {
            self.pending.clear();
        }
        self.baseline.record_poll(output)
    }
}

impl RecordBatchStream for GroupingCascadeStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// The batch a coarser level reads next. The stream of the cascade fills it
/// and the level's own stream takes from it, both in one task's poll.
#[derive(Default)]
struct LevelInput {
    state: Mutex<LevelInputState>,
}

#[derive(Default)]
struct LevelInputState {
    batch: Option<RecordBatch>,
    /// Whether the level asked for a batch that has not arrived.
    requested: bool,
    /// Whether no batch follows.
    closed: bool,
}

impl LevelInput {
    fn state(&self) -> MutexGuard<'_, LevelInputState> {
        self.state
            .lock()
            .expect("no code panics while holding a level's input")
    }

    fn put(&self, batch: RecordBatch) {
        let mut state = self.state();
        state.batch = Some(batch);
        state.requested = false;
    }

    fn close(&self) {
        let mut state = self.state();
        state.closed = true;
        state.requested = false;
    }
}

/// A level's input as the stream its aggregate reads.
struct LevelInputStream {
    schema: SchemaRef,
    input: Arc<LevelInput>,
}

impl Stream for LevelInputStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let mut state = self.input.state();
        if let Some(batch) = state.batch.take() {
            return Poll::Ready(Some(Ok(batch)));
        }
        if state.closed {
            return Poll::Ready(None);
        }
        // No waker: `GroupingCascadeStream` sees the request in this same poll
        // and polls the level again once it has put a batch.
        state.requested = true;
        Poll::Pending
    }
}

impl RecordBatchStream for LevelInputStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
