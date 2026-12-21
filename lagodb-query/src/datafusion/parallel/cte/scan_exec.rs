//! A distributed leaf reading the runs a CTE's pre-stage committed.

use std::fmt::{self, Formatter};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, SchedulingType,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, EmptyRecordBatchStream,
    ExecutionPlan, Partitioning, PlanProperties, ReplaceChildrenOptions,
};
use datafusion_distributed::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedLeafExec,
    ScaleUpLeafNodeEvent, ScaleUpLeafNodeEventResponse,
};
use futures::stream;
use lagodb_core::query_contract::CteId;

use super::super::source_context::ParallelSourceContext;
use super::{CteSegment, CteStore};
use crate::datafusion::spill::{
    BucketChunks, BucketRun, BucketRunFormat, SharedFiles,
};

/// The runs one scan reads.
#[derive(Debug, Clone)]
enum ScanRuns {
    /// The leader's plan: share `task` of `task_count` of the manifest the
    /// store commits before the plan is dispatched.
    Committed { task: usize, task_count: usize },
    /// A dispatched task's runs.
    Listed(Arc<[CteSegment]>),
}

/// Reads its share of a committed CTE's runs in one partition. Every task
/// of its stage reads a disjoint share, and the leader reads them all when
/// the scan stays in its head stage.
#[derive(Debug)]
pub(in crate::datafusion) struct CteScanExec {
    cte: CteId,
    runs: ScanRuns,
    store: Arc<CteStore>,
    properties: Arc<PlanProperties>,
}

impl CteScanExec {
    pub(super) fn leader(
        cte: CteId,
        schema: SchemaRef,
        store: Arc<CteStore>,
    ) -> Self {
        Self::new(
            cte,
            schema,
            ScanRuns::Committed {
                task: 0,
                task_count: 1,
            },
            store,
        )
    }

    /// A dispatched task's scan of `runs`, decoded over `store`.
    pub(in crate::datafusion) fn dispatched(
        cte: CteId,
        schema: SchemaRef,
        runs: Arc<[CteSegment]>,
        store: Arc<CteStore>,
    ) -> Self {
        Self::new(cte, schema, ScanRuns::Listed(runs), store)
    }

    fn new(
        cte: CteId,
        schema: SchemaRef,
        runs: ScanRuns,
        store: Arc<CteStore>,
    ) -> Self {
        // The stream gives the thread back after every batch
        // (`ParallelSourceContext::schedule`).
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Self {
            cte,
            runs,
            store,
            properties,
        }
    }

    pub(in crate::datafusion) const fn cte(&self) -> CteId {
        self.cte
    }

    /// The runs this scan reads; a leader's share once its CTE is
    /// committed.
    pub(in crate::datafusion) fn runs(&self) -> Result<Arc<[CteSegment]>> {
        match &self.runs {
            ScanRuns::Listed(runs) => Ok(Arc::clone(runs)),
            &ScanRuns::Committed { task, task_count } => {
                let manifest = self.store.manifest(self.cte)?;
                if task_count == 1 {
                    return Ok(manifest);
                }
                Ok(manifest
                    .iter()
                    .skip(task)
                    .step_by(task_count)
                    .copied()
                    .collect())
            }
        }
    }

    /// One task per worker the run may launch: the manifest the tasks share
    /// is unknown until the pre-stage commits it.
    pub(in crate::datafusion) fn desired_task_count(
        event: DesiredTaskCountEvent<'_>,
        worker_cap: usize,
    ) -> Option<Result<DesiredTaskCountEventResponse>> {
        event.plan.downcast_ref::<Self>()?;
        Some(Ok(DesiredTaskCountEventResponse::soft(worker_cap)))
    }

    /// One task variant per task of the stage, as a table scan's.
    pub(in crate::datafusion) fn scale_up(
        event: ScaleUpLeafNodeEvent<'_>,
    ) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
        let scan = event.plan.downcast_ref::<Self>()?;
        let variants = (0..event.task_count).map(|task| {
            Arc::new(Self::new(
                scan.cte,
                scan.schema(),
                ScanRuns::Committed {
                    task,
                    task_count: event.task_count,
                },
                Arc::clone(&scan.store),
            )) as Arc<dyn ExecutionPlan>
        });
        Some(
            DistributedLeafExec::try_new(Arc::clone(event.plan), variants)
                .map(|leaf| ScaleUpLeafNodeEventResponse::new(Arc::new(leaf))),
        )
    }
}

impl DisplayAs for CteScanExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut Formatter<'_>,
    ) -> fmt::Result {
        match &self.runs {
            ScanRuns::Committed { task, task_count } => write!(
                formatter,
                "CteScanExec: cte={}, task={task}/{task_count}",
                self.cte.index()
            ),
            ScanRuns::Listed(runs) => write!(
                formatter,
                "CteScanExec: cte={}, runs={}",
                self.cte.index(),
                runs.len()
            ),
        }
    }
}

impl ExecutionPlan for CteScanExec {
    fn name(&self) -> &str {
        "CteScanExec"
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
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "CteScanExec is a leaf and cannot accept children".to_owned(),
            ))
        }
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
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "CteScanExec has one partition, not {partition}"
            )));
        }
        let schema = self.schema();
        let runs = self.runs()?;
        // A task without runs reads no file and decodes nothing.
        if runs.is_empty() {
            return Ok(Box::pin(EmptyRecordBatchStream::new(schema)));
        }
        let reader = CteRunReader {
            cte: self.cte,
            files: self.store.files()?,
            // The scan's own schema decodes the runs, so every batch carries
            // it whatever names the body's plan gave its columns.
            format: BucketRunFormat::try_new(Arc::clone(&schema))?,
            runs,
            next: 0,
            chunks: None,
        };
        Ok(ParallelSourceContext::of(&context)?
            .schedule(RecordBatchStreamAdapter::new(schema, stream::iter(reader))))
    }
}

/// The batches of a scan's runs, read one chunk at a time on the backend
/// thread, as spill files are.
struct CteRunReader {
    cte: CteId,
    files: SharedFiles,
    format: BucketRunFormat,
    runs: Arc<[CteSegment]>,
    next: usize,
    chunks: Option<BucketChunks>,
}

impl CteRunReader {
    fn open(&self, run: CteSegment) -> Result<Option<BucketChunks>> {
        BucketRun::open_shared(self.files, &run.file_name(self.cte), run.bytes, 1)?
            .chunks(&self.format, 0..1)
    }
}

impl Iterator for CteRunReader {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(chunks) = self.chunks.as_mut() {
                match chunks.next() {
                    Some(Ok(batch)) => return Some(Ok(batch)),
                    // A failed read ends the stream: the run's later bytes
                    // cannot be framed.
                    Some(Err(error)) => {
                        self.chunks = None;
                        self.next = self.runs.len();
                        return Some(Err(error));
                    }
                    None => self.chunks = None,
                }
            }
            let run = *self.runs.get(self.next)?;
            self.next += 1;
            match self.open(run) {
                Ok(chunks) => self.chunks = chunks,
                Err(error) => {
                    self.next = self.runs.len();
                    return Some(Err(error));
                }
            }
        }
    }
}
