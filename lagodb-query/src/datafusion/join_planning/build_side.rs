//! The hash join build inputs PostgreSQL chose.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::HashJoinExec;

use super::estimates::PlanEstimates;

/// Builds the input PostgreSQL chose where JoinSelection, which compares only
/// the inputs' bytes, builds the other one
/// ([`JoinNode::prefers_right_build`](crate::plan::JoinNode::prefers_right_build)).
///
/// PostgreSQL's choice stands only where its hash table fits `hash_mem`. A
/// cached plan can run with less memory than it was planned with, so the
/// estimate is sized again for this execution. A build that passes is also small
/// enough for JoinSelection to collect and a parallel plan to broadcast, so the
/// join keeps its partition mode.
#[derive(Debug)]
pub(super) struct PreferredBuildSideRule {
    estimates: Arc<PlanEstimates>,
}

impl PreferredBuildSideRule {
    pub(super) const fn new(estimates: Arc<PlanEstimates>) -> Self {
        Self { estimates }
    }

    fn swap(
        &self,
        node: Arc<dyn ExecutionPlan>,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let Some(join) = node.downcast_ref::<HashJoinExec>() else {
            return Ok(Transformed::no(node));
        };
        let builds_right = self
            .estimates
            .preferred_build(join.right().as_ref(), join.left().as_ref())
            .is_some_and(|build| build.fits_hash_memory());
        if !builds_right {
            return Ok(Transformed::no(node));
        }
        join.swap_inputs(*join.partition_mode())
            .map(Transformed::yes)
    }
}

impl PhysicalOptimizerRule for PreferredBuildSideRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| self.swap(node)).data()
    }

    fn name(&self) -> &str {
        "lagodb_preferred_build_side"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
