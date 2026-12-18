//! Post-pushdown placement metadata for join dynamic filters.
//!
//! Runs after DataFusion's `FilterPushdown(Post)` rule and annotates each
//! scan's dynamic filters with whether any blocking, shuffling, or multi-child
//! operator lies between the scan and the producing `HashJoinExec`. When no
//! such barrier exists and early Parquet late materialization degrades out of
//! sparse selection (e.g. a narrow scan directly beneath `FilterExec ->
//! HashJoinExec`), the scan can safely bypass redundant post-decode hash
//! probing so cheap residual filters run first and `HashJoinExec` probes once.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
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

#[derive(Debug, Default)]
pub(super) struct DynamicFilterPlacementRule;

impl DynamicFilterPlacementRule {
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
        let mut direct_ids = HashSet::new();
        Self::collect_direct_probe_filters(&plan, &mut direct_ids);
        if direct_ids.is_empty() {
            return Ok(plan);
        }

        let transformed = plan.transform_up(|node| {
            if let Some(scan) = node.downcast_ref::<ExternalTableScanExec>()
                && let Some(updated) = scan.with_direct_probe_filters(&direct_ids)
            {
                return Ok(Transformed::yes(updated));
            }
            if let Some(scan) = node.downcast_ref::<ParallelTableScanExec>()
                && let Some(updated) = scan.with_direct_probe_filters(&direct_ids)
            {
                return Ok(Transformed::yes(updated));
            }
            Ok(Transformed::no(node))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &str {
        "lagodb_dynamic_filter_placement"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
