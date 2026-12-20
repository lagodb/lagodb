//! Serial CTEs, buffered with shared buffers counted once.
//!
//! DataFusion plans a serial CTE as `MaterializedCteExec` over scans bound to
//! its buffer, and every optimizer rule, including LagoDB's, works on that
//! plan. [`SerialCteRule`] runs last and replaces each CTE and its scans with
//! [`SerialCteExec`] and [`SerialCteScanExec`], which differ only in how the
//! buffer reserves memory (`buffer.rs`) and spills (`spill.rs`,
//! `replay.rs`). A parallel plan stages its CTEs in
//! files instead and never holds a `MaterializedCteExec`.

mod buffer;
mod exec;
mod replay;
mod spill;

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::materialized_cte::{
    MaterializedCteExec, MaterializedCteScanExec,
};
use datafusion::physical_plan::{
    ExecutionPlan, StatisticsArgs, StatisticsContext, displayable,
};

use self::buffer::SerialCteBuffer;
pub(in crate::datafusion) use self::exec::{SerialCteExec, SerialCteScanExec};

/// Replaces every `MaterializedCteExec` and the scans bound to it, including
/// scans in scalar subqueries outside the node, with the serial CTE nodes.
#[derive(Debug)]
pub(in crate::datafusion) struct SerialCteRule {
    /// The session's `work_mem`, which each buffer spills by.
    work_mem_bytes: usize,
}

impl SerialCteRule {
    pub(in crate::datafusion) const fn new(work_mem_bytes: usize) -> Self {
        Self { work_mem_bytes }
    }

    /// The name of `cte` as DataFusion displays it. Its buffer keeps the
    /// name private, so the display is its only public source.
    fn name(cte: &MaterializedCteExec, id: u64) -> String {
        let display = displayable(cte).one_line().to_string();
        display
            .trim_end()
            .strip_prefix("MaterializedCteExec: name=")
            .map_or_else(|| format!("cte#{id}"), str::to_owned)
    }
}

impl PhysicalOptimizerRule for SerialCteRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut buffers = HashMap::new();
        plan.apply(|node| {
            if let Some(cte) = node.downcast_ref::<MaterializedCteExec>() {
                let id = cte.buffer().id();
                buffers.insert(
                    id,
                    Arc::new(SerialCteBuffer::new(
                        Self::name(cte, id),
                        self.work_mem_bytes,
                    )),
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if buffers.is_empty() {
            return Ok(plan);
        }
        let buffer = |id: u64| {
            buffers.get(&id).cloned().ok_or_else(|| {
                DataFusionError::Internal(format!("CTE scan {id} has no CTE"))
            })
        };
        let statistics = StatisticsContext::new();
        plan.transform_up(|node| {
            if let Some(scan) = node.downcast_ref::<MaterializedCteScanExec>() {
                let body_statistics =
                    statistics.compute(scan, &StatisticsArgs::new())?;
                let replacement = SerialCteScanExec::new(
                    scan.schema(),
                    Arc::clone(scan.properties()),
                    body_statistics,
                    buffer(scan.id())?,
                );
                return Ok(Transformed::yes(
                    Arc::new(replacement) as Arc<dyn ExecutionPlan>
                ));
            }
            if let Some(cte) = node.downcast_ref::<MaterializedCteExec>() {
                let [body, continuation] = node.children()[..] else {
                    return Err(DataFusionError::Internal(
                        "MaterializedCteExec takes 2 children".to_owned(),
                    ));
                };
                let replacement = SerialCteExec::new(
                    Arc::clone(body),
                    Arc::clone(continuation),
                    buffer(cte.buffer().id())?,
                );
                return Ok(Transformed::yes(
                    Arc::new(replacement) as Arc<dyn ExecutionPlan>
                ));
            }
            Ok(Transformed::no(node))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "SerialCteRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
