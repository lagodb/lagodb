//! Post-pushdown placement metadata for join dynamic filters.
//!
//! Annotates each scan's dynamic filters with whether any blocking, shuffling,
//! or multi-child operator lies between the scan and the producing
//! `HashJoinExec`. The plan that runs decides it: a serial plan after
//! DataFusion's `FilterPushdown(Post)` rule, a parallel one after the
//! distributed planner has added its shuffles and cut it into stages.
//!
//! When no such barrier exists and early Parquet late materialization degrades
//! out of sparse selection (e.g. a narrow scan directly beneath `FilterExec ->
//! HashJoinExec`), the scan can safely bypass redundant post-decode hash
//! probing so cheap residual filters run first and `HashJoinExec` probes once.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};

use crate::datafusion::parallel::{CteWriteExec, ParallelTableScanExec};
use crate::datafusion::table_scan::ExternalTableScanExec;

/// Marks the dynamic filters of scans that feed the producing join directly.
///
/// A session of one target partition runs it as an optimizer rule. In a parallel
/// run the worker session applies [`Self::place_filters`] to the stage plan it
/// decodes: a scan whose join runs in another stage finds no producer there and
/// keeps its filters.
#[derive(Debug, Clone, Copy)]
pub(in crate::datafusion) struct DynamicFilterPlacementRule;

impl DynamicFilterPlacementRule {
    pub(in crate::datafusion) fn place_filters(
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut direct_ids = HashSet::new();
        Self::collect_direct_probe_filters(&plan, &mut direct_ids);
        if direct_ids.is_empty() {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let updated = if let Some(scan) =
                node.downcast_ref::<ExternalTableScanExec>()
            {
                scan.with_direct_probe_filters(&direct_ids)
            } else if let Some(scan) = node.downcast_ref::<ParallelTableScanExec>() {
                scan.with_direct_probe_filters(&direct_ids)
            } else {
                None
            };
            Ok(match updated {
                Some(scan) => Transformed::yes(scan),
                None => Transformed::no(node),
            })
        })
        .data()
    }

    /// Closed set of operators that multiply, shuffle, aggregate, or buffer
    /// rows between a scan and an ancestor `HashJoinExec`. Any other single-
    /// child operator (e.g. `FilterExec`, `ProjectionExec`, `CoalesceBatchesExec`,
    /// `CooperativeExec`) streams rows directly toward the join.
    fn is_barrier(plan: &Arc<dyn ExecutionPlan>) -> bool {
        plan.children().len() > 1
            || plan.is::<AggregateExec>()
            || plan.is::<SortExec>()
            || plan.is::<RepartitionExec>()
            || plan.is::<CoalescePartitionsExec>()
            || plan.is::<WindowAggExec>()
            || plan.is::<BoundedWindowAggExec>()
            || plan.is::<CteWriteExec>()
    }

    /// Collect dynamic filter expression IDs whose producing `HashJoinExec`
    /// reaches a descendant scan without crossing any barrier operator.
    fn collect_direct_probe_filters(
        plan: &Arc<dyn ExecutionPlan>,
        direct_ids: &mut HashSet<u64>,
    ) {
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            for df in join.dynamic_expressions_produced() {
                if let Some(expr_id) = df.expression_id()
                    && Self::subtree_has_direct_consumer(join.right(), expr_id)
                {
                    direct_ids.insert(expr_id);
                }
            }
        }
        for child in plan.children() {
            Self::collect_direct_probe_filters(child, direct_ids);
        }
    }

    /// Returns `true` if `subtree` reaches a scan consuming `expr_id` without
    /// crossing a barrier operator.
    fn subtree_has_direct_consumer(
        node: &Arc<dyn ExecutionPlan>,
        expr_id: u64,
    ) -> bool {
        if let Some(scan) = node.downcast_ref::<ExternalTableScanExec>() {
            return scan.has_runtime_filter_id(expr_id);
        }
        if let Some(scan) = node.downcast_ref::<ParallelTableScanExec>() {
            return scan.has_runtime_filter_id(expr_id);
        }
        if Self::is_barrier(node) {
            return false;
        }
        node.children()
            .into_iter()
            .any(|child| Self::subtree_has_direct_consumer(child, expr_id))
    }
}

impl PhysicalOptimizerRule for DynamicFilterPlacementRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::place_filters(plan)
    }

    fn name(&self) -> &str {
        "lagodb_dynamic_filter_placement"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
