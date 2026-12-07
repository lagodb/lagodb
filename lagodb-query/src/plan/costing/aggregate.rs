//! Grouping aggregate run cost.

use super::{CostingContext, PlanCost, PlanEstimate, QueryCostError};
use crate::plan::ir::AggregateNode;

/// Every input row evaluates the group keys and arguments and updates one
/// group of every grouping set; ordered aggregates sort their input.
pub(super) struct AggregateCostStrategy<'aggregate> {
    context: CostingContext,
    aggregate: &'aggregate AggregateNode,
    input: PlanEstimate,
}

impl<'aggregate> AggregateCostStrategy<'aggregate> {
    pub(super) const fn new(
        context: CostingContext,
        aggregate: &'aggregate AggregateNode,
        input: PlanEstimate,
    ) -> Self {
        Self {
            context,
            aggregate,
            input,
        }
    }

    pub(super) fn estimate(self) -> Result<PlanEstimate, QueryCostError> {
        let Self {
            context,
            aggregate,
            input,
        } = self;
        let expression_units = aggregate
            .groups()
            .iter()
            .map(|group| group.expression().cost_units())
            .chain(aggregate.aggregates().iter().map(|call| {
                call.argument().map_or(0, |value| value.cost_units())
                    + call.filter().map_or(0, |filter| filter.cost_units())
                    + call
                        .order_by()
                        .iter()
                        .map(|order| order.expression().cost_units())
                        .sum::<usize>()
            }))
            .sum::<usize>();
        let distinct_states = aggregate
            .aggregates()
            .iter()
            .filter(|call| call.uses_distinct_state())
            .count();
        // Each input row updates one group of every grouping set.
        let set_count = aggregate
            .grouping_sets()
            .map_or(1, |grouping_sets| grouping_sets.sets().len());
        let transition_units = (aggregate.groups().len()
            + aggregate.aggregates().len()
            + distinct_states)
            * set_count;
        let aggregate_cost = self
            .context
            .expression_cost(input.rows, expression_units + transition_units);
        let ordered_states = aggregate
            .aggregates()
            .iter()
            .filter(|call| !call.order_by().is_empty())
            .count();
        let ordered_cost = context.sort_cost(input.rows, ordered_states);
        let rows = aggregate.estimated_rows();
        let startup = input.cost.total + aggregate_cost + ordered_cost;
        let total = startup + rows * context.cpu_tuple_cost;
        PlanEstimate::try_new(
            rows,
            context.batches(rows),
            aggregate.estimated_width(),
            PlanCost::try_new(startup, total)?,
        )
    }
}
