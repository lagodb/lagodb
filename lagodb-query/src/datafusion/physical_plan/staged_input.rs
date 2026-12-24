//! A leaf that hands a run-time operator an input stream opened elsewhere.

use std::fmt::{self, Debug, Formatter};
use std::sync::{Arc, Mutex};

use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PlanProperties, ReplaceChildrenOptions,
};

/// Indexed stream holder standing in for an input of a run-time operator.
///
/// `AdaptiveHashJoinExec` opens its inputs before handing them to the shared
/// `HashJoinExec` or a fallback plan, and network inputs can be opened only
/// once. `GroupingCascadeExec` feeds one aggregate's output to others. Each
/// partition deposits its stream into `slots[partition]` right before calling
/// `execute(partition)` on the operator that reads it.
pub(in crate::datafusion) struct StagedInputExec {
    slots: Box<[Mutex<Option<SendableRecordBatchStream>>]>,
    properties: Arc<PlanProperties>,
}

impl StagedInputExec {
    /// Multi-partition slot holder matching `source`'s properties and partition
    /// count.
    pub(in crate::datafusion) fn partitioned(
        source: &Arc<dyn ExecutionPlan>,
    ) -> Self {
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

    /// One empty slot per partition of unordered rows of `schema`.
    pub(in crate::datafusion) fn unordered(
        schema: SchemaRef,
        partitions: usize,
    ) -> Self {
        let slots = (0..partitions)
            .map(|_| Mutex::new(None))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            slots,
            properties: Self::unordered_properties(schema, partitions),
        }
    }

    /// One unordered partition, for a plan private to a single join partition.
    pub(in crate::datafusion) fn single_partition(
        stream: SendableRecordBatchStream,
    ) -> Self {
        let properties = Self::unordered_properties(stream.schema(), 1);
        Self {
            slots: Box::new([Mutex::new(Some(stream))]),
            properties,
        }
    }

    fn unordered_properties(
        schema: SchemaRef,
        partitions: usize,
    ) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ))
    }

    /// Deposit `stream` into `partition`'s slot before executing the consumer.
    pub(in crate::datafusion) fn put(
        &self,
        partition: usize,
        stream: SendableRecordBatchStream,
    ) -> Result<()> {
        let slot = self.slots.get(partition).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "staged input partition {partition} is outside {} slots",
                self.slots.len(),
            ))
        })?;
        let mut guard = slot
            .lock()
            .expect("no code panics while holding the staged stream");
        if guard.is_some() {
            return Err(DataFusionError::Internal(format!(
                "staged input partition {partition} was populated twice",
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
            "staged input cannot be rewritten".to_owned(),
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
                "staged input partition {partition} is outside {} slots",
                self.slots.len(),
            ))
        })?;
        slot.lock()
            .expect("no code panics while holding the staged stream")
            .take()
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "staged input partition {partition} was executed without a stream",
                ))
            })
    }
}
