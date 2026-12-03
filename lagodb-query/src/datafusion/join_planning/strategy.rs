//! Join strategy fixed at planning time for each hash join.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};

use super::JoinMemoryPolicy;
use super::adaptive::AdaptiveHashJoinExec;

/// Puts hash joins under [`AdaptiveHashJoinExec`] once JoinSelection has chosen
/// each join's mode and build side, neither of which this rule changes.
///
/// Both `Partitioned` and `CollectLeft` joins run under [`AdaptiveHashJoinExec`].
/// `EnsureRequirements` and the distributed planner run afterwards, adding
/// repartitions, broadcasts, or normalizing non-broadcastable `CollectLeft`
/// joins to `Partitioned` directly on the wrapped `HashJoinExec` child.
#[derive(Debug)]
pub(super) struct JoinStrategyRule {
    policy: JoinMemoryPolicy,
}

impl JoinStrategyRule {
    pub(super) const fn new(policy: JoinMemoryPolicy) -> Self {
        Self { policy }
    }

    fn place(
        &self,
        node: Arc<dyn ExecutionPlan>,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            return Ok(Transformed::no(node));
        };
        match join.partition_mode() {
            PartitionMode::Partitioned | PartitionMode::CollectLeft => {
                let adaptive = AdaptiveHashJoinExec::try_new(node, self.policy)?;
                Ok(Transformed::yes(Arc::new(adaptive)))
            }
            PartitionMode::Auto => Ok(Transformed::no(node)),
        }
    }
}

impl PhysicalOptimizerRule for JoinStrategyRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| self.place(node)).data()
    }

    fn name(&self) -> &str {
        "lagodb_join_strategy"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
