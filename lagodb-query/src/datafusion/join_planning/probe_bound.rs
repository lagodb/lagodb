//! Runtime bounds a hash join's inequality conditions put on its probe side.

use std::fmt::{self, Formatter};
use std::slice;
use std::sync::{Arc, Mutex, MutexGuard};

use arrow_schema::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion::common::{JoinSide, Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
use datafusion::logical_expr::{Accumulator, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, lit,
};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_expr::{PhysicalExpr, conjunction};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{
    CardinalityEffect, plan_contains_expression_id, replace_children_if_necessary,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription,
    FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    ExecutionPlanProperties, PlanProperties, ReplaceChildrenOptions, StatisticsArgs,
};

use super::adaptive::AdaptiveHashJoinExec;
use super::staged_build::StagedBuild;

/// Puts a [`ProbeBoundExec`] on the probe input of each adaptive hash join with
/// an inequality condition that bounds a probe column.
///
/// It runs right before `FilterPushdown(Post)`, which hands the node's filter to
/// the scans below it.
#[derive(Debug)]
pub(super) struct ProbeBoundRule;

impl ProbeBoundRule {
    /// `node` with a bounded probe input, if it is a join with such a condition.
    fn bound(
        node: Arc<dyn ExecutionPlan>,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let Some(adaptive) = node.downcast_ref::<AdaptiveHashJoinExec>() else {
            return Ok(Transformed::no(node));
        };
        let join = adaptive.join();
        // The same joins whose probe rows DataFusion drops by the build's keys.
        let (_, drops_probe_rows) = join.join_type().on_lr_is_preserved();
        if !drops_probe_rows || join.null_aware {
            return Ok(Transformed::no(node));
        }
        let bounds = join.filter().map(ProbeBound::of_filter).unwrap_or_default();
        if bounds.is_empty() {
            return Ok(Transformed::no(node));
        }
        let probe = ProbeBoundExec::new(Arc::clone(join.right()), bounds)?;
        let join = join
            .builder()
            .with_new_children(vec![Arc::clone(join.left()), Arc::new(probe)])?
            .build_exec()?;
        let bounded = AdaptiveHashJoinExec::try_new(join, adaptive.policy())?;
        Ok(Transformed::yes(Arc::new(bounded)))
    }
}

impl PhysicalOptimizerRule for ProbeBoundRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_join_dynamic_filter_pushdown {
            return Ok(plan);
        }
        plan.transform_up(Self::bound).data()
    }

    fn name(&self) -> &str {
        "lagodb_probe_bound"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// One condition `probe column <op> build column` of a join. A probe row that
/// fails it for the largest (`<`, `<=`) or smallest (`>`, `>=`) build value
/// fails it for every build row.
#[derive(Debug, Clone)]
pub(in crate::datafusion) struct ProbeBound {
    probe: Column,
    operator: Operator,
    build: usize,
}

impl ProbeBound {
    pub(in crate::datafusion) const fn new(
        probe: Column,
        operator: Operator,
        build: usize,
    ) -> Self {
        Self {
            probe,
            operator,
            build,
        }
    }

    pub(in crate::datafusion) const fn probe(&self) -> &Column {
        &self.probe
    }

    pub(in crate::datafusion) const fn operator(&self) -> Operator {
        self.operator
    }

    pub(in crate::datafusion) const fn build(&self) -> usize {
        self.build
    }

    fn of_filter(filter: &JoinFilter) -> Vec<Self> {
        split_conjunction(filter.expression())
            .into_iter()
            .filter_map(|condition| Self::of_condition(filter, condition))
            .collect()
    }

    /// Only plain columns: a computed build value would be evaluated for rows
    /// the join never pairs, and could raise an error the query does not.
    fn of_condition(
        filter: &JoinFilter,
        condition: &Arc<dyn PhysicalExpr>,
    ) -> Option<Self> {
        let comparison = condition.downcast_ref::<BinaryExpr>()?;
        if !matches!(
            comparison.op(),
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ) {
            return None;
        }
        let left = comparison.left().downcast_ref::<Column>()?;
        let right = comparison.right().downcast_ref::<Column>()?;
        let data_type = filter.schema().field(left.index()).data_type();
        if data_type != filter.schema().field(right.index()).data_type()
            || !Self::orders_alike(data_type)
        {
            return None;
        }
        let input = |column: &Column| &filter.column_indices()[column.index()];
        let (left_input, right_input) = (input(left), input(right));
        match (left_input.side, right_input.side) {
            (JoinSide::Right, JoinSide::Left) => Some(Self::new(
                Column::new(left.name(), left_input.index),
                *comparison.op(),
                right_input.index,
            )),
            (JoinSide::Left, JoinSide::Right) => Some(Self::new(
                Column::new(right.name(), right_input.index),
                comparison.op().swap()?,
                left_input.index,
            )),
            _ => None,
        }
    }

    /// Types whose MIN and MAX follow the order the comparison uses and that a
    /// scan compares with a constant: floats have NaN, strings a collation.
    const fn orders_alike(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date32
                | DataType::Timestamp(_, _)
                | DataType::Decimal128(_, _)
        )
    }

    fn accumulator(&self, data_type: &DataType) -> Result<Box<dyn Accumulator>> {
        Ok(match self.operator {
            Operator::Lt | Operator::LtEq => {
                Box::new(MaxAccumulator::try_new(data_type)?)
            }
            _ => Box::new(MinAccumulator::try_new(data_type)?),
        })
    }
}

/// The builds one execution has read so far.
#[derive(Debug)]
struct BuildReports {
    /// Partitions read whole.
    partitions: usize,
    /// One value per bound, or `None` once a partition is unknown.
    values: Option<Vec<Box<dyn Accumulator>>>,
}

/// Passes a hash join's probe rows through, and owns the dynamic filter that
/// drops those outside the build's bounds in the scans below.
///
/// [`AdaptiveHashJoinExec`] reports each build partition once. The node sits on
/// the probe input because the filter reads probe columns: the distributed
/// planner takes a producer's schema from its input, and merges the filters of
/// several tasks with OR once all are complete.
#[derive(Debug)]
pub(in crate::datafusion) struct ProbeBoundExec {
    input: Arc<dyn ExecutionPlan>,
    bounds: Arc<[ProbeBound]>,
    filter: Arc<DynamicFilterPhysicalExpr>,
    reports: Mutex<BuildReports>,
}

impl ProbeBoundExec {
    fn new(input: Arc<dyn ExecutionPlan>, bounds: Vec<ProbeBound>) -> Result<Self> {
        let columns = bounds
            .iter()
            .map(|bound| Arc::new(bound.probe.clone()) as Arc<dyn PhysicalExpr>)
            .collect();
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(columns, lit(true)));
        Self::with_filter(input, bounds.into(), filter)
    }

    pub(in crate::datafusion) fn with_filter(
        input: Arc<dyn ExecutionPlan>,
        bounds: Arc<[ProbeBound]>,
        filter: Arc<DynamicFilterPhysicalExpr>,
    ) -> Result<Self> {
        let schema = input.schema();
        let values = bounds
            .iter()
            .map(|bound| {
                bound.accumulator(schema.field(bound.probe.index()).data_type())
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            input,
            bounds,
            filter,
            reports: Mutex::new(BuildReports {
                partitions: 0,
                values: Some(values),
            }),
        })
    }

    /// `join` with this node back on its probe input, above a repartition put
    /// between them.
    ///
    /// The distributed planner repartitions both inputs of a `CollectLeft` join
    /// that emits build rows, then runs what is below the repartition in another
    /// stage, where no build is reported. Rows pass this node unchanged, so it
    /// takes the repartition as its input and keeps its filter.
    pub(super) fn above_repartition(
        join: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(hash_join) = join.downcast_ref::<HashJoinExec>() else {
            return Ok(join);
        };
        let Some(repartition) = hash_join.right().downcast_ref::<RepartitionExec>()
        else {
            return Ok(join);
        };
        let Some(bound) = repartition.input().downcast_ref::<Self>() else {
            return Ok(join);
        };
        let input = replace_children_if_necessary(
            Arc::clone(hash_join.right()),
            vec![Arc::clone(&bound.input)],
        )?;
        let probe = replace_children_if_necessary(
            Arc::clone(repartition.input()),
            vec![input],
        )?;
        let build = Arc::clone(hash_join.left());
        replace_children_if_necessary(join, vec![build, probe])
    }

    pub(in crate::datafusion) fn bounds(&self) -> &[ProbeBound] {
        &self.bounds
    }

    /// The dynamic filter, under the identity the scans below share.
    pub(in crate::datafusion) fn expression(&self) -> Arc<dyn PhysicalExpr> {
        Arc::<DynamicFilterPhysicalExpr>::clone(&self.filter)
    }

    /// Report a whole build partition of `join` to its probe bounds, if it has
    /// any. The last partition completes the filter.
    pub(super) fn report_build(
        join: &HashJoinExec,
        build: &StagedBuild,
    ) -> Result<()> {
        let Some(probe) = join.right().downcast_ref::<Self>() else {
            return Ok(());
        };
        let mut reports = probe.reports();
        if let Some(values) = &mut reports.values {
            for (bound, value) in probe.bounds.iter().zip(values) {
                for column in build.column(bound.build) {
                    value.update_batch(slice::from_ref(column))?;
                }
            }
        }
        reports.partitions += 1;
        if reports.partitions == Self::build_partitions(join) {
            if let Some(values) = &mut reports.values {
                probe.filter.update(probe.predicate(values)?)?;
            }
            probe.filter.mark_complete();
        }
        Ok(())
    }

    /// Report a build partition that `join` runs without having read to the end,
    /// or not at all. It may hold any value, so the filter completes as `true`.
    pub(super) fn report_unknown(join: &HashJoinExec) {
        if let Some(probe) = join.right().downcast_ref::<Self>() {
            probe.reports().values = None;
            probe.filter.mark_complete();
        }
    }

    fn reports(&self) -> MutexGuard<'_, BuildReports> {
        self.reports
            .lock()
            .expect("no code panics while holding the build reports")
    }

    fn build_partitions(join: &HashJoinExec) -> usize {
        match join.partition_mode() {
            PartitionMode::Partitioned => {
                join.left().output_partitioning().partition_count()
            }
            PartitionMode::CollectLeft | PartitionMode::Auto => 1,
        }
    }

    /// The bounds of `values`. A build with no value satisfies no comparison.
    fn predicate(
        &self,
        values: &mut [Box<dyn Accumulator>],
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let comparisons = self
            .bounds
            .iter()
            .zip(values)
            .map(|(bound, value)| {
                let value = value.evaluate()?;
                if value.is_null() {
                    return Ok(lit(false));
                }
                Ok(Arc::new(BinaryExpr::new(
                    Arc::new(bound.probe.clone()),
                    bound.operator,
                    lit(value),
                )) as Arc<dyn PhysicalExpr>)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(conjunction(comparisons))
    }
}

impl DisplayAs for ProbeBoundExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut Formatter<'_>,
    ) -> fmt::Result {
        formatter.write_str("ProbeBoundExec: ")?;
        for (position, bound) in self.bounds.iter().enumerate() {
            if position > 0 {
                formatter.write_str(", ")?;
            }
            write!(
                formatter,
                "{} {} build@{}",
                bound.probe, bound.operator, bound.build
            )?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ProbeBoundExec {
    fn name(&self) -> &str {
        "ProbeBoundExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    /// The join finds this node directly on its probe side, and the input's
    /// partitioning is the join's contract.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        visitor(&self.expression())
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        vec![self.expression()]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::with_filter(
            children.swap_remove(0),
            Arc::clone(&self.bounds),
            Arc::clone(&self.filter),
        )?))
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

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        self.filter.reset();
        Ok(Arc::new(Self::with_filter(
            Arc::clone(&self.input),
            Arc::clone(&self.bounds),
            Arc::clone(&self.filter),
        )?))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        let mut child =
            ChildFilterDescription::from_child(&parent_filters, &self.input)?;
        if phase == FilterPushdownPhase::Post {
            child = child.with_self_filter(self.expression());
        }
        Ok(FilterDescription::new().with_child(child))
    }

    /// A node whose filter no scan took has nothing to do.
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let result = FilterPushdownPropagation::if_all(child_pushdown_result);
        let has_consumer = self
            .filter
            .expression_id()
            .map(|id| plan_contains_expression_id(&self.input, id))
            .transpose()?
            .unwrap_or(false);
        Ok(if phase == FilterPushdownPhase::Post && !has_consumer {
            result.with_updated_node(Arc::clone(&self.input))
        } else {
            result
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}
