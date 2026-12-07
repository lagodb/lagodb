//! Window run cost.

use super::{CostingContext, PlanCost, PlanEstimate, QueryCostError};
use crate::plan::ir::{ExecutionExpr, WindowFunction, WindowNode, WindowOrderExpr};

/// DataFusion sorts the input once per distinct window key list
/// (`LogicalPlanBuilder::window_plan` groups calls by their keys), then
/// evaluates each call over every row, as `cost_windowagg` charges.
///
/// The sort evaluates its key expressions once per row and compares the
/// evaluated columns (`sort_batch`), so only the comparisons grow with
/// N·log₂N. The window evaluates the keys again per row to find partition
/// and peer boundaries (`evaluate_partition_batches`), comparing each key
/// column per row, as `cost_windowagg` charges.
pub(super) struct WindowCostStrategy<'window> {
    context: CostingContext,
    window: &'window WindowNode,
    input: PlanEstimate,
}

impl<'window> WindowCostStrategy<'window> {
    pub(super) const fn new(
        context: CostingContext,
        window: &'window WindowNode,
        input: PlanEstimate,
    ) -> Self {
        Self {
            context,
            window,
            input,
        }
    }

    pub(super) fn estimate(self) -> Result<PlanEstimate, QueryCostError> {
        let Self {
            context,
            window,
            input,
        } = self;
        let mut windows: Vec<(&[ExecutionExpr], &[WindowOrderExpr])> = Vec::new();
        let mut call_units = 0;
        for call in window.calls() {
            let keys = (call.partition_by(), call.order_by());
            if !windows.contains(&keys) {
                windows.push(keys);
            }
            call_units += 1 + match call.function() {
                WindowFunction::Aggregate(aggregate) => {
                    aggregate.argument().map_or(0, ExecutionExpr::cost_units)
                }
                _ => 0,
            };
        }
        let mut sort_cost = 0.0;
        let mut boundary_cost = 0.0;
        for (partition_by, order_by) in windows {
            let keys = partition_by.len() + order_by.len();
            // `OVER ()` reads its one partition unsorted.
            if keys == 0 {
                continue;
            }
            let key_units = partition_by
                .iter()
                .map(ExecutionExpr::cost_units)
                .chain(order_by.iter().map(|order| order.expression().cost_units()))
                .sum::<usize>();
            sort_cost += context.expression_cost(input.rows, key_units)
                + context.spillable_sort_cost(input, keys);
            boundary_cost += context.expression_cost(input.rows, key_units + keys);
        }
        let startup = input.cost.total + sort_cost;
        let total = startup
            + boundary_cost
            + context.expression_cost(input.rows, call_units)
            + input.rows * context.cpu_tuple_cost;
        let rows = window.estimated_rows();
        PlanEstimate::try_new(
            rows,
            context.batches(rows),
            window.estimated_width(),
            PlanCost::try_new(startup, total)?,
        )
    }
}
