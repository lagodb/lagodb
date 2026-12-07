//! Statistics source that feeds PostgreSQL estimates to JoinSelection.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateOutputMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec,
};
use datafusion::physical_plan::operator_statistics::{
    ExtendedStatistics, StatisticsProvider, StatisticsResult,
};
use datafusion::physical_plan::union::UnionExec;

use super::estimates::PlanEstimates;
use super::null_sensitive::NullSensitiveAntiJoinExec;
use crate::datafusion::parallel::ParallelTableScanExec;
use crate::datafusion::physical_plan::CteScanInstanceExec;
use crate::datafusion::table_scan::ExternalTableScanExec;

/// Answers for the operators that correspond to a relation-tree node. Every
/// other operator derives its statistics from its inputs' walk results, so
/// these answers propagate through pass-through operators.
#[derive(Debug)]
pub(super) struct PlanStatisticsProvider {
    estimates: Arc<PlanEstimates>,
}

impl PlanStatisticsProvider {
    pub(super) const fn new(estimates: Arc<PlanEstimates>) -> Self {
        Self { estimates }
    }

    /// An aggregate stage that emits accumulator state, not the aggregate's
    /// rows, corresponds to no relation-tree node.
    fn is_relation_operator(plan: &dyn ExecutionPlan) -> bool {
        plan.is::<HashJoinExec>()
            || plan.is::<NullSensitiveAntiJoinExec>()
            || plan.is::<NestedLoopJoinExec>()
            || plan.is::<CrossJoinExec>()
            || plan.is::<FilterExec>()
            || plan.is::<UnionExec>()
            || plan
                .downcast_ref::<AggregateExec>()
                .is_some_and(|aggregate| {
                    aggregate.mode().output_mode() == AggregateOutputMode::Final
                })
            || plan.is::<ExternalTableScanExec>()
            || plan.is::<ParallelTableScanExec>()
            || plan.is::<CteScanInstanceExec>()
    }
}

impl StatisticsProvider for PlanStatisticsProvider {
    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        _child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        if !Self::is_relation_operator(plan) {
            return Ok(StatisticsResult::Delegate);
        }
        Ok(match self.estimates.relation(plan) {
            Some(relation) => StatisticsResult::Computed(ExtendedStatistics::new(
                relation.statistics(&plan.schema()),
            )),
            None => StatisticsResult::Delegate,
        })
    }
}
