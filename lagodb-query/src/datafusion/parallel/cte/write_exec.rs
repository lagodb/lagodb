//! A pre-stage's root over a CTE body: each partition's rows as one run.

use std::fmt::{self, Formatter};
use std::sync::{Arc, LazyLock};

use arrow_array::{RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    Partitioning, PlanProperties, ReplaceChildrenOptions,
};
use datafusion_distributed::DistributedTaskContext;
use futures::StreamExt;
use futures::stream;
use lagodb_core::query_contract::CteId;

use super::{CteSegment, CteStore};
use crate::datafusion::spill::{BucketRunFormat, BucketRunWriter, SharedFiles};

/// One row per non-empty run a partition wrote.
static SUMMARY_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new("task", DataType::UInt32, false),
        Field::new("partition", DataType::UInt32, false),
        Field::new("bytes", DataType::UInt64, false),
    ]))
});

/// Writes each partition of a CTE body as one run in the run's shared file
/// set, and emits the run's summary for the leader to commit
/// ([`CteStore::commit`]). Its partitions are its body's, one task each.
#[derive(Debug)]
pub(in crate::datafusion) struct CteWriteExec {
    cte: CteId,
    input: Arc<dyn ExecutionPlan>,
    store: Arc<CteStore>,
    properties: Arc<PlanProperties>,
}

impl CteWriteExec {
    pub(in crate::datafusion) fn new(
        cte: CteId,
        input: Arc<dyn ExecutionPlan>,
        store: Arc<CteStore>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Self::summary_schema()),
            Partitioning::UnknownPartitioning(
                input.properties().partitioning.partition_count(),
            ),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            cte,
            input,
            store,
            properties,
        }
    }

    pub(in crate::datafusion) fn summary_schema() -> SchemaRef {
        Arc::clone(&SUMMARY_SCHEMA)
    }

    pub(in crate::datafusion) const fn cte(&self) -> CteId {
        self.cte
    }

    /// The schema of the rows the pre-stage `plan` writes: its body's, as
    /// DataFusion planned it after analyzing and optimizing it. Its scans
    /// decode the runs with it.
    pub(in crate::datafusion) fn written_schema(
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<SchemaRef> {
        let mut written = None;
        plan.apply(|node| {
            Ok(match node.downcast_ref::<Self>() {
                Some(write) => {
                    written = Some(write.input.schema());
                    TreeNodeRecursion::Stop
                }
                None => TreeNodeRecursion::Continue,
            })
        })?;
        written.ok_or_else(|| {
            DataFusionError::Internal(
                "a CTE pre-stage has no CteWriteExec".to_owned(),
            )
        })
    }

    /// Write `input` to `segment`'s file, created at its first row, and
    /// summarize the run.
    async fn write(
        mut input: SendableRecordBatchStream,
        files: SharedFiles,
        cte: CteId,
        segment: CteSegment,
    ) -> Result<RecordBatch> {
        let format = BucketRunFormat::try_new(input.schema())?;
        let name = segment.file_name(cte);
        let mut writer = None;
        while let Some(batch) = input.next().await {
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            let writer = match &mut writer {
                Some(writer) => writer,
                None => writer
                    .insert(BucketRunWriter::create_shared(&format, files, &name)?),
            };
            writer.write(0, &batch)?;
        }
        let written = match writer {
            Some(writer) => Some(CteSegment {
                bytes: writer.finish(1)?.bytes(),
                ..segment
            }),
            None => None,
        };
        RecordBatch::try_new(
            Self::summary_schema(),
            vec![
                Arc::new(UInt32Array::from_iter_values(
                    written.iter().map(|segment| segment.task),
                )),
                Arc::new(UInt32Array::from_iter_values(
                    written.iter().map(|segment| segment.partition),
                )),
                Arc::new(UInt64Array::from_iter_values(
                    written.iter().map(|segment| segment.bytes),
                )),
            ],
        )
        .map_err(Into::into)
    }
}

impl DisplayAs for CteWriteExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut Formatter<'_>,
    ) -> fmt::Result {
        write!(formatter, "CteWriteExec: cte={}", self.cte.index())
    }
}

impl ExecutionPlan for CteWriteExec {
    fn name(&self) -> &str {
        "CteWriteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input =
            children
                .pop()
                .filter(|_| children.is_empty())
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "CteWriteExec takes one input".to_owned(),
                    )
                })?;
        Ok(Arc::new(Self::new(
            self.cte,
            input,
            Arc::clone(&self.store),
        )))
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
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let task = DistributedTaskContext::from_ctx(&context).task_index;
        let segment = CteSegment {
            task: u32::try_from(task).map_err(|_| {
                DataFusionError::Internal("CTE task index exceeds u32".to_owned())
            })?,
            partition: u32::try_from(partition).map_err(|_| {
                DataFusionError::Internal("CTE partition exceeds u32".to_owned())
            })?,
            bytes: 0,
        };
        let files = self.store.files()?;
        let input = self.input.execute(partition, context)?;
        let cte = self.cte;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Self::summary_schema(),
            stream::once(Self::write(input, files, cte, segment)),
        )))
    }
}
