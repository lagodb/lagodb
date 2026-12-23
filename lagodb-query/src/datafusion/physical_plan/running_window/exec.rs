//! The running window operator.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, Statistics};
use datafusion::execution::{
    RecordBatchStream, SendableRecordBatchStream, TaskContext,
};
use datafusion::physical_expr::{OrderingRequirements, PhysicalExpr};
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet,
};
use datafusion::physical_plan::windows::BoundedWindowAggExec;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    InputDistributionRequirements, InputOrderMode, LimitBehavior, PlanProperties,
    ReplaceChildrenOptions, StatisticsArgs,
};
use futures::{Stream, StreamExt};

use super::aggregate::{RunningCall, RunningFunction};
use super::partitions::PartitionSplitter;

/// Computes the window of a `BoundedWindowAggExec` whose functions are all
/// running aggregates.
///
/// It adds the functions' columns to each input batch, whose own columns it
/// passes on uncopied, and holds nothing of the input but the last partition
/// key. It is that window node in everything but execution, so the node
/// describes it to DataFusion: its properties and requirements are the node's,
/// and `downcast_delegate` makes a plan encoder write the node and a planner
/// recognize a window.
#[derive(Debug)]
pub(super) struct RunningWindowExec {
    /// The window computed, which is never executed. Its input is this
    /// operator's only child.
    window: BoundedWindowAggExec,
    calls: Vec<RunningCall>,
    metrics: ExecutionPlanMetricsSet,
}

impl RunningWindowExec {
    /// The operator that computes `window`, or `None` when it computes only
    /// some of its functions or the input does not arrive partition by
    /// partition.
    pub(super) fn try_new(window: &BoundedWindowAggExec) -> Result<Option<Self>> {
        if window.input_order_mode != InputOrderMode::Sorted {
            return Ok(None);
        }
        let schema = window.input().schema();
        let calls = window
            .window_expr()
            .iter()
            .map(|function| RunningCall::try_new(function, &schema))
            .collect::<Result<Option<Vec<_>>>>()?;
        Ok(calls.map(|calls| Self {
            window: window.clone(),
            calls,
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
}

impl DisplayAs for RunningWindowExec {
    fn fmt_as(
        &self,
        format: DisplayFormatType,
        formatter: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        let functions = self
            .window
            .window_expr()
            .iter()
            .zip(&self.calls)
            .map(|(function, call)| {
                format!("{}: {}", function.name(), call.result_type())
            })
            .collect::<Vec<_>>()
            .join(", ");
        match format {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(formatter, "RunningWindowExec: wdw=[{functions}]")
            }
            DisplayFormatType::TreeRender => {
                write!(formatter, "wdw=[{functions}]")
            }
        }
    }
}

impl ExecutionPlan for RunningWindowExec {
    fn name(&self) -> &str {
        "RunningWindowExec"
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(&self.window)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.window.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![self.window.input()]
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.window.input_distribution_requirements()
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.window.required_input_ordering()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.window.maintains_input_order()
    }

    fn apply_expressions(
        &self,
        visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.window.apply_expressions(visitor)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let window =
            Arc::new(self.window.clone()).replace_children(children, options)?;
        let window = window
            .downcast_ref::<BoundedWindowAggExec>()
            .expect("a window over another input is still a window")
            .clone();
        Ok(Arc::new(Self {
            window,
            calls: self.calls.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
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
        // The partitions are PARTITION BY's. `partition_keys` names the keys
        // the input is distributed by, none in a serial plan.
        let partition_by = self.window.partition_by_sort_keys()?;
        Ok(Box::pin(RunningWindowStream {
            schema: self.schema(),
            input: self.window.input().execute(partition, context)?,
            partitions: PartitionSplitter::new(partition_by),
            functions: self.calls.iter().map(RunningCall::start).collect(),
            baseline: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner().with_output_rows_skew())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.window.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.window.statistics_from_inputs(input_stats, args)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.window.cardinality_effect()
    }

    fn limit_behavior(&self) -> LimitBehavior {
        self.window.limit_behavior()
    }
}

/// One partition's output. All running state lives here, so each execution
/// starts without any.
struct RunningWindowStream {
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    partitions: PartitionSplitter,
    functions: Vec<RunningFunction>,
    baseline: BaselineMetrics,
}

impl RunningWindowStream {
    /// `batch`, which has rows, with the functions' columns after its own.
    fn append_results(&mut self, batch: &RecordBatch) -> Result<RecordBatch> {
        let elapsed_compute = self.baseline.elapsed_compute().clone();
        let _timer = elapsed_compute.timer();
        let partitions = self.partitions.split(batch)?;
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        columns.extend_from_slice(batch.columns());
        for function in &mut self.functions {
            columns.push(function.evaluate(batch, &partitions)?);
        }
        Ok(RecordBatch::try_new(Arc::clone(&self.schema), columns)?)
    }
}

impl Stream for RunningWindowStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let output = loop {
            match ready!(self.input.poll_next_unpin(context)) {
                Some(Ok(batch)) if batch.num_rows() == 0 => {}
                Some(Ok(batch)) => break Some(self.append_results(&batch)),
                end_or_error => break end_or_error,
            }
        };
        self.baseline.record_poll(Poll::Ready(output))
    }
}

impl RecordBatchStream for RunningWindowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
