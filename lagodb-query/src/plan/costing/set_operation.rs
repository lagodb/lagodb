//! UNION, INTERSECT and EXCEPT run cost.

use super::{CostingContext, PlanCost, PlanEstimate, QueryCostError};
use crate::plan::ir::SetOperationNode;

/// A UNION ALL streams its inputs one after another. A distinct operation
/// hashes every column of every input row before it emits a row, as
/// DataFusion's grouping aggregate and its semi or anti join do.
pub(super) struct SetOperationCostStrategy<'operation> {
    context: CostingContext,
    operation: &'operation SetOperationNode,
    inputs: Vec<PlanEstimate>,
}

impl<'operation> SetOperationCostStrategy<'operation> {
    pub(super) const fn new(
        context: CostingContext,
        operation: &'operation SetOperationNode,
        inputs: Vec<PlanEstimate>,
    ) -> Self {
        Self {
            context,
            operation,
            inputs,
        }
    }

    pub(super) fn estimate(self) -> Result<PlanEstimate, QueryCostError> {
        let input_rows = self.inputs.iter().map(|input| input.rows).sum::<f64>();
        let input_total = self
            .inputs
            .iter()
            .map(|input| input.cost.total)
            .sum::<f64>();
        let rows = self.operation.estimated_rows();
        let startup = if self.operation.kind().is_distinct() {
            input_total
                + self
                    .context
                    .expression_cost(input_rows, self.operation.outputs().len())
        } else {
            self.inputs.first().map_or(0.0, |input| input.cost.startup)
        };
        let total = startup.max(input_total) + rows * self.context.cpu_tuple_cost;
        PlanEstimate::try_new(
            rows,
            self.context.batches(rows),
            self.operation.estimated_width(),
            PlanCost::try_new(startup, total)?,
        )
    }
}
