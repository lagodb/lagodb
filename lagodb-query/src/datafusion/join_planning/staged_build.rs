//! Build input held in memory while a hash join decides how to run.

use std::fmt::{self, Debug, Formatter};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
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
    Fits(Box<StagedBuild>),
    /// The staged prefix followed by the unread remainder of the input.
    Overflows(SendableRecordBatchStream),
}

/// Build batches read so far, reserved as the hash table they would become.
pub(super) struct StagedBuild {
    schema: SchemaRef,
    /// Each batch with the bytes it holds in `reservation`.
    batches: Vec<(RecordBatch, usize)>,
    rows: usize,
    /// Bytes the batches hold, a buffer they share counted once.
    batch_bytes: usize,
    /// Bytes of the single batch they are concatenated into. It copies every
    /// batch, so batches sharing buffers, as the references to one materialized
    /// CTE do, take more than `batch_bytes`.
    copy_bytes: usize,
    counter: RecordBatchMemoryCounter,
    reservation: MemoryReservation,
    limit_bytes: usize,
}

impl StagedBuild {
    /// Read `build` until it finishes within `limit_bytes` or overflows.
    pub(super) async fn stage(
        reservation: MemoryReservation,
        limit_bytes: usize,
        mut build: SendableRecordBatchStream,
    ) -> Result<StagedInput> {
        let schema = build.schema();
        let mut staged = Self {
            schema: Arc::clone(&schema),
            batches: Vec::new(),
            rows: 0,
            batch_bytes: 0,
            copy_bytes: 0,
            counter: RecordBatchMemoryCounter::new(),
            reservation,
            limit_bytes,
        };
        while let Some(batch) = build.next().await.transpose()? {
            if !staged.push(batch)? {
                let input = staged.replay().chain(build);
                return Ok(StagedInput::Overflows(Box::pin(
                    RecordBatchStreamAdapter::new(schema, input),
                )));
            }
        }
        Ok(StagedInput::Fits(Box::new(staged)))
    }

    /// The staged build as the input of the join that hashes it.
    pub(super) fn into_stream(self) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            self.replay(),
        ))
    }

    /// The values of the build's column `index`, batch by batch.
    pub(super) fn column(&self, index: usize) -> Vec<ArrayRef> {
        self.batches
            .iter()
            .map(|(batch, _)| Arc::clone(batch.column(index)))
            .collect()
    }

    /// Bytes of the index the join will hold over the build.
    pub(super) fn index_bytes(&self) -> Result<usize> {
        Self::hash_index_bytes(self.rows)
    }

    /// Bytes of the limit the build and its hash table leave.
    pub(super) fn spare_bytes(&self) -> usize {
        self.limit_bytes.saturating_sub(self.reservation.size())
    }

    /// Keep `batch`, returning whether a hash table can still hold the input.
    ///
    /// A batch that does not fit stays uncharged: the caller stops here and
    /// hands everything to a path that reserves for itself.
    fn push(&mut self, batch: RecordBatch) -> Result<bool> {
        let batch_bytes = self.counter.count_batch(&batch);
        let total_rows = self.rows + batch.num_rows();
        let total_bytes = self.batch_bytes + batch_bytes;
        let mut copy_bytes = self.copy_bytes;
        for column in batch.columns() {
            copy_bytes += column.to_data().get_slice_memory_size()?;
        }
        // A single batch is hashed as it is.
        let copied = if self.batches.is_empty() {
            0
        } else {
            copy_bytes
        };
        let needed = Self::table_bytes(total_bytes, copied, total_rows)?;
        if Self::try_resize_within(&self.reservation, needed, self.limit_bytes)? {
            self.rows = total_rows;
            self.batch_bytes = total_bytes;
            self.copy_bytes = copy_bytes;
            self.batches.push((batch, batch_bytes));
            return Ok(true);
        }
        self.reservation.resize(self.batch_bytes);
        self.batches.push((batch, 0));
        Ok(false)
    }

    /// Bytes a hash join over `rows` build rows is admitted by: its input, the
    /// single batch that is concatenated into, and the hash table.
    ///
    /// This is an estimate that decides whether to hash in memory, not the
    /// join's peak. It leaves out what stays within a constant factor of it:
    /// the chain of rows under one hash, an array over the key range in place
    /// of the hash table, float keys copied to rewrite `-0.0`, and validity and
    /// matched-row bitmaps. An admitted join that takes more overdraws its
    /// budget in `SpillAdmissionPool` instead of failing.
    pub(super) fn table_bytes(
        input_bytes: usize,
        copy_bytes: usize,
        rows: usize,
    ) -> Result<usize> {
        Ok(input_bytes + copy_bytes + Self::hash_index_bytes(rows)?)
    }

    fn hash_index_bytes(rows: usize) -> Result<usize> {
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
    fn replay(self) -> impl Stream<Item = Result<RecordBatch>> + Send + 'static {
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
