//! Running window aggregates (`ROWS UNBOUNDED PRECEDING`) computed a batch at
//! a time.
//!
//! PostgreSQL's WindowAgg keeps one transition value while the frame head
//! stays at the partition's first row (`eval_windowaggregates`). DataFusion's
//! `BoundedWindowAggExec` does the same, but calls the accumulator once per
//! row with a slice of one row, collects a `ScalarValue` per row, and keeps a
//! buffer and a state per partition. [`RunningWindowExec`] computes the same
//! values from the same sorted input in one pass over each batch.

mod aggregate;
mod exec;
mod partitions;

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::windows::BoundedWindowAggExec;

use self::exec::RunningWindowExec;
use crate::plan::{WindowFrame, WindowFunction, WindowNode};

/// Replaces each `BoundedWindowAggExec` whose functions are all running
/// aggregates with [`RunningWindowExec`].
///
/// It runs after every rule that plans or inspects DataFusion's window node.
/// A task's plan reaches a worker with DataFusion's node in it, so the worker
/// session applies [`Self::replace_windows`] to the plan it decodes.
#[derive(Debug, Clone, Copy)]
pub(in crate::datafusion) struct RunningWindowRule;

impl RunningWindowRule {
    /// The rule for a fragment with `windows`, or `None` when none of them has
    /// a running aggregate.
    pub(in crate::datafusion) fn for_windows(
        windows: &[&WindowNode],
    ) -> Option<Self> {
        windows
            .iter()
            .flat_map(|window| window.calls())
            .any(|call| {
                matches!(call.function(), WindowFunction::Aggregate(_))
                    && call.frame() == WindowFrame::ThroughRow
            })
            .then_some(Self)
    }

    pub(in crate::datafusion) fn replace_windows(
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(window) = node.downcast_ref::<BoundedWindowAggExec>() else {
                return Ok(Transformed::no(node));
            };
            Ok(match RunningWindowExec::try_new(window)? {
                Some(running) => {
                    Transformed::yes(Arc::new(running) as Arc<dyn ExecutionPlan>)
                }
                None => Transformed::no(node),
            })
        })
        .data()
    }
}

impl PhysicalOptimizerRule for RunningWindowRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::replace_windows(plan)
    }

    fn name(&self) -> &str {
        "RunningWindowRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
