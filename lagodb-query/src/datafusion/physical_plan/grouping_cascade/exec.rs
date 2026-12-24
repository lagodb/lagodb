//! The grouping cascade operator.

use std::fmt;
use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{OrderingRequirements, PhysicalExpr};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet,
};
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    InputDistributionRequirements, PlanProperties, ReplaceChildrenOptions,
    StatisticsArgs,
};

use super::levels::CascadeLevels;
use super::stream::GroupingCascadeStream;

/// Computes the grouping sets of an `AggregateExec` from each other.
///
/// It is that aggregate in everything but execution, so the node describes it
/// to DataFusion: its properties and requirements are the node's, and
/// `downcast_delegate` makes a plan encoder write the node and a planner
/// recognize an aggregate.
#[derive(Debug)]
pub(super) struct GroupingCascadeExec {
    /// The aggregate computed, which is never executed. Its input is this
    /// operator's only child.
    aggregate: AggregateExec,
    levels: Arc<CascadeLevels>,
    metrics: ExecutionPlanMetricsSet,
}

impl GroupingCascadeExec {
    /// The operator that computes `aggregate`, or `None` when its grouping sets
    /// cannot be computed from each other.
    pub(super) fn try_new(aggregate: &AggregateExec) -> Result<Option<Self>> {
        Ok(CascadeLevels::try_new(aggregate)?.map(|levels| Self {
            aggregate: aggregate.clone(),
            levels: Arc::new(levels),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
}

impl DisplayAs for GroupingCascadeExec {
    fn fmt_as(
        &self,
        format: DisplayFormatType,
        formatter: &mut fmt::Formatter<'_>,
    ) -> fmt::Result {
        let group_by = self.aggregate.group_expr();
        let sets = group_by
            .groups()
            .iter()
            .map(|nulls| {
                let keys = group_by
                    .expr()
                    .iter()
                    .zip(nulls)
                    .filter(|&(_, &null)| !null)
                    .map(|((_, name), _)| name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("({keys})")
            })
            .collect::<Vec<_>>()
            .join(", ");
        let functions = self
            .aggregate
            .aggr_expr()
            .iter()
            .map(|function| function.name())
            .collect::<Vec<_>>()
            .join(", ");
        match format {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                formatter,
                "GroupingCascadeExec: mode={:?}, sets=[{sets}], aggr=[{functions}]",
                self.aggregate.mode()
            ),
            DisplayFormatType::TreeRender => {
                writeln!(formatter, "sets=[{sets}]")?;
                write!(formatter, "aggr=[{functions}]")
            }
        }
    }
}

impl ExecutionPlan for GroupingCascadeExec {
    fn name(&self) -> &str {
        "GroupingCascadeExec"
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(&self.aggregate)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.aggregate.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![self.aggregate.input()]
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.aggregate.input_distribution_requirements()
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.aggregate.required_input_ordering()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.aggregate.maintains_input_order()
    }

    fn apply_expressions(
        &self,
        visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.aggregate.apply_expressions(visitor)
    }

    /// Also how a rescan gets levels whose inputs hold no stream
    /// (`reset_state`).
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let aggregate =
            Arc::new(self.aggregate.clone()).replace_children(children, options)?;
        let aggregate = aggregate
            .downcast_ref::<AggregateExec>()
            .expect("an aggregate over another input is still an aggregate");
        let cascade = Self::try_new(aggregate)?
            .expect("whether grouping sets cascade does not depend on the input");
        Ok(Arc::new(cascade))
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
        Ok(Box::pin(GroupingCascadeStream::try_new(
            self.schema(),
            Arc::clone(&self.levels),
            partition,
            context,
            BaselineMetrics::new(&self.metrics, partition),
        )?))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let mut metrics = self.metrics.clone_inner();
        self.levels.collect_metrics(&mut metrics);
        Some(metrics.with_output_rows_skew())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.aggregate.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.aggregate.statistics_from_inputs(input_stats, args)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.aggregate.cardinality_effect()
    }
}
