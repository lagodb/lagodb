//! The relation-tree identity of one reference to a materialized CTE.
//!
//! DataFusion's `MaterializedCteScanExec` names the CTE it reads, not the
//! reference: every reference to one CTE is the same plan. PostgreSQL's
//! estimates differ per reference (`plan::CteScanNode`), and the join
//! planner keys them by relation leaf, so each reference is wrapped in a
//! node that carries its [`RelationInstanceId`]. The node passes its scan's
//! batches and properties through unchanged, over a parallel plan's
//! `CteScanExec` as well.

use std::fmt::{self, Formatter};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNode};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    PlanProperties, ReplaceChildrenOptions, StatisticsArgs,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use lagodb_core::query_contract::RelationInstanceId;

use crate::datafusion::compiler::CteScanInstance;

#[derive(Debug)]
pub(in crate::datafusion) struct CteScanInstanceExec {
    instance: RelationInstanceId,
    scan: Arc<dyn ExecutionPlan>,
}

impl CteScanInstanceExec {
    pub(in crate::datafusion) const fn new(
        instance: RelationInstanceId,
        scan: Arc<dyn ExecutionPlan>,
    ) -> Self {
        Self { instance, scan }
    }

    pub(in crate::datafusion) const fn instance(&self) -> RelationInstanceId {
        self.instance
    }
}

impl DisplayAs for CteScanInstanceExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut Formatter<'_>,
    ) -> fmt::Result {
        write!(
            formatter,
            "CteScanInstanceExec: instance={}",
            self.instance.index()
        )
    }
}

impl ExecutionPlan for CteScanInstanceExec {
    fn name(&self) -> &str {
        "CteScanInstanceExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.scan.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.scan]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let scan =
            children
                .pop()
                .filter(|_| children.is_empty())
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "CteScanInstanceExec takes one input".to_owned(),
                    )
                })?;
        Ok(Arc::new(Self {
            instance: self.instance,
            scan,
        }))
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
        self.scan.execute(partition, context)
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        input_stats.first().cloned().ok_or_else(|| {
            DataFusionError::Internal(
                "CteScanInstanceExec takes one input".to_owned(),
            )
        })
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
}

/// Plans [`CteScanInstance`] over its planned `MaterializedCteScanExec`,
/// which DataFusion binds to its CTE after planning, through this node.
pub(in crate::datafusion) struct CteScanInstancePlanner;

#[async_trait]
impl ExtensionPlanner for CteScanInstancePlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(reference) = node.as_any().downcast_ref::<CteScanInstance>() else {
            return Ok(None);
        };
        let [scan] = physical_inputs else {
            return Err(DataFusionError::Internal(
                "CteScanInstance has one input".to_owned(),
            ));
        };
        Ok(Some(Arc::new(CteScanInstanceExec::new(
            reference.instance(),
            Arc::clone(scan),
        ))))
    }
}
