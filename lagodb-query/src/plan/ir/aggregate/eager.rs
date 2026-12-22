//! Aggregation below a join, as the fragment shows it: an aggregate without
//! grouping sets that combines partial results
//! ([`AggCall::is_combine`](super::AggCall::is_combine)), over the joins above
//! the first stage computing them. The two stages of a grouping-set aggregate
//! are the only other pair, and its combining stage has grouping sets.

use std::collections::HashSet;

use lagodb_core::query_contract::OutputId;

use super::super::{ExecutionExpr, QueryFragment, QueryNode};
use super::{AggCall, AggregateNode, GroupExpr};

/// The first stages found so far, each below the aggregate combining it.
#[derive(Default)]
struct EagerStages {
    /// The partial results the aggregates above combine.
    partials: HashSet<OutputId>,
    /// The first stages' grouping keys.
    keys: Vec<OutputId>,
}

impl QueryFragment {
    /// The grouping keys of every first stage of aggregation below a join.
    ///
    /// The aggregate above such a stage combines whatever partial results
    /// reach it, so the stage may emit a group in several rows. Every first
    /// stage has a key, and planning numbers outputs across the whole
    /// relation tree, so a key names its stage in the fragment.
    pub(crate) fn eager_stage_keys(&self) -> Vec<OutputId> {
        let mut stages = EagerStages::default();
        stages.collect(self.root());
        stages.keys
    }
}

impl EagerStages {
    fn collect(&mut self, node: &QueryNode) {
        match node {
            QueryNode::Aggregate(aggregate) => {
                self.aggregate(aggregate);
                self.collect(aggregate.input());
            }
            QueryNode::Join(join) => {
                self.collect(join.left());
                self.collect(join.right());
            }
            QueryNode::Filter(filter) => {
                for scalar in filter.scalars() {
                    self.collect(scalar.input());
                }
                self.collect(filter.input());
            }
            QueryNode::Project(project) => self.collect(project.input()),
            QueryNode::Window(window) => self.collect(window.input()),
            QueryNode::Sort(sort) => self.collect(sort.input()),
            QueryNode::Limit(limit) => self.collect(limit.input()),
            QueryNode::SetOperation(operation) => {
                for input in operation.inputs() {
                    self.collect(input);
                }
            }
            QueryNode::Cte(cte) => {
                for definition in cte.definitions() {
                    self.collect(definition.body());
                }
                self.collect(cte.input());
            }
            QueryNode::Scan(_) | QueryNode::CteScan(_) => {}
        }
    }

    fn aggregate(&mut self, aggregate: &AggregateNode) {
        let calls = aggregate.aggregates();
        if calls
            .iter()
            .any(|call| self.partials.contains(&call.output()))
        {
            self.keys
                .extend(aggregate.groups().iter().map(GroupExpr::output));
        }
        if aggregate.grouping_sets().is_none() {
            self.partials.extend(
                calls
                    .iter()
                    .filter(|call| call.is_combine())
                    .filter_map(AggCall::argument)
                    .filter_map(ExecutionExpr::output_id),
            );
        }
    }
}
