//! The first stage of aggregation below a join, run as a partial aggregate.
//!
//! DataFusion plans every grouped aggregate as a partial stage feeding a
//! final one, which leaves one row per group. The aggregate above the join
//! combines the first stage's rows whatever their number per group
//! ([`QueryFragment::eager_stage_keys`]), so the final stage is work it does
//! again. Without it, DataFusion's partial stage stops grouping once its input
//! proves not to reduce (`SkipAggregationProbe`), which PostgreSQL's estimate
//! admitting the stage cannot tell, and a parallel run needs no exchange
//! between the two.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::projection::ProjectionExec;

use crate::datafusion::compiler::DataFusionExpressionCompiler;
use crate::plan::QueryFragment;

/// Removes the final stage of each first stage of aggregation below a join,
/// renaming the partial stage's state columns to the outputs they stand for.
///
/// It runs after JoinSelection, which reads PostgreSQL's group estimate from
/// the final stage, and before the rules that merge the two stages or put an
/// exchange between them.
#[derive(Debug)]
pub(in crate::datafusion) struct EagerAggregateRule {
    /// The physical names of the first stages' grouping keys. DataFusion
    /// keeps them, while its common subexpression elimination renames an
    /// aggregate computed twice.
    keys: HashSet<String>,
}

impl EagerAggregateRule {
    /// The rule for `fragment`, or `None` when it aggregates below no join.
    pub(in crate::datafusion) fn for_fragment(
        fragment: &QueryFragment,
    ) -> Option<Self> {
        let keys = fragment
            .eager_stage_keys()
            .into_iter()
            .map(DataFusionExpressionCompiler::output_name)
            .collect::<HashSet<_>>();
        (!keys.is_empty()).then_some(Self { keys })
    }

    fn is_first_stage(&self, aggregate: &AggregateExec) -> bool {
        aggregate
            .group_expr()
            .expr()
            .iter()
            .any(|(_, name)| self.keys.contains(name))
    }

    fn keep_partial_stage(
        &self,
        node: Arc<dyn ExecutionPlan>,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let Some(final_stage) = node.downcast_ref::<AggregateExec>() else {
            return Ok(Transformed::no(node));
        };
        let partial_stage = final_stage.input();
        let over_partial_stage = partial_stage
            .downcast_ref::<AggregateExec>()
            .is_some_and(|partial| final_stage.matches_partial(partial));
        if !over_partial_stage || !self.is_first_stage(final_stage) {
            return Ok(Transformed::no(node));
        }
        let states = partial_stage.schema();
        let outputs = final_stage.schema();
        // The state of each aggregate planning splits
        // (`AggCall::decompose`) is its result. That is DataFusion's own
        // layout, which DataFusion may change; a divergence then keeps the
        // final stage.
        let same_types = states
            .fields()
            .iter()
            .map(|field| field.data_type())
            .eq(outputs.fields().iter().map(|field| field.data_type()));
        if !same_types {
            return Ok(Transformed::no(node));
        }
        let columns = states
            .fields()
            .iter()
            .zip(outputs.fields())
            .enumerate()
            .map(|(index, (state, output))| {
                let column: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(state.name(), index));
                (column, output.name().clone())
            });
        let renamed = ProjectionExec::try_new(columns, Arc::clone(partial_stage))?;
        Ok(Transformed::yes(Arc::new(renamed)))
    }
}

impl PhysicalOptimizerRule for EagerAggregateRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| self.keep_partial_stage(node))
            .data()
    }

    fn name(&self) -> &str {
        "EagerAggregateRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
