//! Build input held in memory while a hash join decides how to run.

use std::fmt::{self, Debug, Formatter};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::memory::{
    RecordBatchMemoryCounter, estimate_memory_size,
};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PlanProperties, ReplaceChildrenOptions,
};
use futures::{Stream, StreamExt, stream};

/// Build input read under a `hash_mem` budget.
pub(super) enum StagedInput {
    /// Every batch fit; ready for an in-memory hash table.
    Fits(SendableRecordBatchStream),
    /// The staged prefix followed by the unread remainder of the input.
    Overflows(SendableRecordBatchStream),
}

/// Build batches read so far, reserved as the hash table they would become.
pub(super) struct StagedBuild {
    /// Each batch with the bytes it holds in `reservation`.
    batches: Vec<(RecordBatch, usize)>,
    rows: usize,
    batch_bytes: usize,
    counter: RecordBatchMemoryCounter,
    reservation: MemoryReservation,
    limit_bytes: usize,
}

impl StagedBuild {
    pub(super) fn new(reservation: MemoryReservation, limit_bytes: usize) -> Self {
        Self {
            batches: Vec::new(),
            rows: 0,
            batch_bytes: 0,
            counter: RecordBatchMemoryCounter::new(),
            reservation,
            limit_bytes,
        }
    }

    /// Read `build` until it finishes within `limit_bytes` or overflows.
    pub(super) async fn stage(
        reservation: MemoryReservation,
        limit_bytes: usize,
        mut build: SendableRecordBatchStream,
    ) -> Result<StagedInput> {
        let mut staged = Self::new(reservation, limit_bytes);
        let schema = build.schema();
        while let Some(batch) = build.next().await.transpose()? {
            if !staged.push(batch)? {
                let input = staged.replay().chain(build);
                return Ok(StagedInput::Overflows(Box::pin(
                    RecordBatchStreamAdapter::new(schema, input),
                )));
            }
        }
        Ok(StagedInput::Fits(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            staged.replay(),
        ))))
    }

    /// Keep `batch`, returning whether a hash table can still hold the input.
    ///
    /// A batch that does not fit stays uncharged: the caller stops here and
    /// hands everything to a path that reserves for itself.
    pub(super) fn push(&mut self, batch: RecordBatch) -> Result<bool> {
        let batch_bytes = self.counter.count_batch(&batch);
        let total_rows = self.rows + batch.num_rows();
        let total_bytes = self.batch_bytes + batch_bytes;
        let needed =
            Self::table_bytes(total_bytes, total_rows, self.batches.len() + 1)?;
        if Self::try_resize_within(&self.reservation, needed, self.limit_bytes)? {
            self.rows = total_rows;
            self.batch_bytes = total_bytes;
            self.batches.push((batch, batch_bytes));
            return Ok(true);
        }
        self.reservation.resize(self.batch_bytes);
        self.batches.push((batch, 0));
        Ok(false)
    }

    /// Peak bytes of a hash table over `count` batches holding `bytes` and
    /// `rows`: the batches, the single batch they are concatenated into when
    /// there are several, and the index sized by the formula `HashJoinExec`
    /// reserves with. The inputs' bytes bound the concatenated copy.
    pub(super) fn table_bytes(
        bytes: usize,
        rows: usize,
        count: usize,
    ) -> Result<usize> {
        let copy = if count > 1 { bytes } else { 0 };
        Ok(bytes + copy + Self::index_bytes(rows)?)
    }

    fn index_bytes(rows: usize) -> Result<usize> {
        estimate_memory_size::<(u64, u64)>(rows, 0)
    }

    /// Resize `reservation` to `needed` bytes if they stay within `limit` and
    /// the pool grants them; a refusal is an answer, not an error.
    pub(super) fn try_resize_within(
        reservation: &MemoryReservation,
        needed: usize,
        limit: usize,
    ) -> Result<bool> {
        if needed > limit {
            return Ok(false);
        }
        match reservation.try_resize(needed) {
            Ok(()) => Ok(true),
            Err(error)
                if matches!(
                    error.find_root(),
                    DataFusionError::ResourcesExhausted(_)
                ) =>
            {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// Yield the kept batches, returning each one's bytes as its consumer
    /// takes over, so a batch is never charged twice. The copy and index that
    /// `push` also counted stay reserved until the stream is dropped, which
    /// `HashJoinExec` does before it reserves them itself.
    pub(super) fn replay(
        self,
    ) -> impl Stream<Item = Result<RecordBatch>> + Send + 'static {
        let Self {
            batches,
            reservation,
            ..
        } = self;
        stream::iter(batches).map(move |(batch, bytes)| {
            reservation.shrink(bytes);
            Ok(batch)
        })
    }
}

/// Indexed stream holder standing in for an input of a run-time join.
///
/// `AdaptiveHashJoinExec` opens its inputs before handing them to the shared
/// `HashJoinExec` or a fallback plan, and network inputs can be opened only
/// once. Each partition deposits its stream into `slots[partition]` right
/// before calling `execute(partition)` on the shared join.
pub(super) struct StagedInputExec {
    slots: Box<[Mutex<Option<SendableRecordBatchStream>>]>,
    properties: Arc<PlanProperties>,
}

impl StagedInputExec {
    /// Multi-partition slot holder matching `source`'s properties and partition
    /// count.
    pub(super) fn partitioned(source: &Arc<dyn ExecutionPlan>) -> Self {
        let count = source.output_partitioning().partition_count();
        let slots = (0..count)
            .map(|_| Mutex::new(None))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            slots,
            properties: Arc::clone(source.properties()),
        }
    }

    /// One unordered partition, for a plan private to a single join partition.
    pub(super) fn single_partition(stream: SendableRecordBatchStream) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(stream.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            slots: Box::new([Mutex::new(Some(stream))]),
            properties: Arc::new(properties),
        }
    }

    /// Deposit `stream` into `partition`'s slot before executing the consumer.
    pub(super) fn put(
        &self,
        partition: usize,
        stream: SendableRecordBatchStream,
    ) -> Result<()> {
        let slot = self.slots.get(partition).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "staged join input partition {partition} is outside {} slots",
                self.slots.len(),
            ))
        })?;
        let mut guard = slot
            .lock()
            .expect("no code panics while holding the staged stream");
        if guard.is_some() {
            return Err(DataFusionError::Internal(format!(
                "staged join input partition {partition} was populated twice",
            )));
        }
        *guard = Some(stream);
        Ok(())
    }
}

impl Debug for StagedInputExec {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("StagedInputExec")
    }
}

impl DisplayAs for StagedInputExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut Formatter<'_>,
    ) -> fmt::Result {
        formatter.write_str("StagedInputExec")
    }
}

impl ExecutionPlan for StagedInputExec {
    fn name(&self) -> &str {
        "StagedInputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Internal(
            "staged join input cannot be rewritten".to_owned(),
        ))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let slot = self.slots.get(partition).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "staged join input partition {partition} is outside {} slots",
                self.slots.len(),
            ))
        })?;
        slot.lock()
            .expect("no code panics while holding the staged stream")
            .take()
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "staged join input partition {partition} was executed without a stream",
                ))
            })
    }
}
