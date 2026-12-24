//! Grouping sets computed from each other.
//!
//! DataFusion's `AggregateExec` groups every input row once by each set of a
//! `ROLLUP`, `CUBE` or `GROUPING SETS`, in one hash table keyed by all keys and
//! the set's id. [`GroupingCascadeExec`] groups the input once, by the finest
//! set, and each coarser set by combining the partial states of a finer one
//! ([`GroupingCascade`](crate::plan::GroupingCascade)). Each set is grouped by
//! DataFusion's own aggregate, over its own keys only, so spilling, early
//! emission and memory accounting stay DataFusion's.

mod exec;
mod levels;
mod stream;

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;

use self::exec::GroupingCascadeExec;

/// Replaces each grouping-set `AggregateExec` over raw input whose sets can be
/// computed from each other with [`GroupingCascadeExec`].
///
/// It runs after every rule that plans or inspects DataFusion's aggregate node.
/// A task's plan reaches a worker with DataFusion's node in it, so the worker
/// session applies [`Self::replace_aggregates`] to the plan it decodes.
#[derive(Debug, Clone, Copy)]
pub(in crate::datafusion) struct GroupingCascadeRule;

impl GroupingCascadeRule {
    pub(in crate::datafusion) fn replace_aggregates(
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(aggregate) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            Ok(match GroupingCascadeExec::try_new(aggregate)? {
                Some(cascade) => {
                    Transformed::yes(Arc::new(cascade) as Arc<dyn ExecutionPlan>)
                }
                None => Transformed::no(node),
            })
        })
        .data()
    }
}

impl PhysicalOptimizerRule for GroupingCascadeRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::replace_aggregates(plan)
    }

    fn name(&self) -> &str {
        "GroupingCascadeRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
