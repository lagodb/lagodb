//! PostgreSQL evaluator boundaries used by query-offload policy and EXPLAIN.

use super::{ExecutionExpr, QueryFragment, QueryNode, WindowFunction};

impl QueryFragment {
    /// Count PostgreSQL evaluator boundaries in the validated fragment.
    ///
    /// This deliberately follows every expression-bearing node. The same fact
    /// drives auto-mode admission and the non-zero EXPLAIN warning, so policy
    /// and diagnostics cannot drift apart.
    pub fn postgres_fallback_count(&self) -> usize {
        Self::node_postgres_fallback_count(self.root())
    }
}

impl QueryNode {
    /// [`QueryFragment::postgres_fallback_count`] of the fragment `self`
    /// would root, before any node is placed above it.
    pub fn postgres_fallback_count(&self) -> usize {
        QueryFragment::node_postgres_fallback_count(self)
    }
}

impl QueryFragment {
    fn node_postgres_fallback_count(node: &QueryNode) -> usize {
        match node {
            QueryNode::Scan(scan) => scan
                .filters()
                .map(ExecutionExpr::postgres_fallback_count)
                .sum(),
            QueryNode::Join(join) => {
                join.on_filter()
                    .map_or(0, |expression| expression.postgres_fallback_count())
                    + Self::node_postgres_fallback_count(join.left())
                    + Self::node_postgres_fallback_count(join.right())
            }
            QueryNode::Aggregate(aggregate) => {
                aggregate
                    .groups()
                    .iter()
                    .map(|group| group.expression().postgres_fallback_count())
                    .sum::<usize>()
                    + aggregate
                        .aggregates()
                        .iter()
                        .map(|aggregate| {
                            aggregate.argument().map_or(0, |argument| {
                                argument.postgres_fallback_count()
                            }) + aggregate
                                .filter()
                                .map_or(0, |filter| filter.postgres_fallback_count())
                                + aggregate
                                    .order_by()
                                    .iter()
                                    .map(|order| {
                                        order.expression().postgres_fallback_count()
                                    })
                                    .sum::<usize>()
                        })
                        .sum::<usize>()
                    + Self::node_postgres_fallback_count(aggregate.input())
            }
            QueryNode::Filter(filter) => {
                filter.predicate().postgres_fallback_count()
                    + filter
                        .scalars()
                        .iter()
                        .map(|scalar| {
                            Self::node_postgres_fallback_count(scalar.input())
                        })
                        .sum::<usize>()
                    + Self::node_postgres_fallback_count(filter.input())
            }
            QueryNode::Project(project) => {
                project
                    .expressions()
                    .iter()
                    .map(|expression| {
                        expression.expression().postgres_fallback_count()
                    })
                    .sum::<usize>()
                    + Self::node_postgres_fallback_count(project.input())
            }
            QueryNode::SetOperation(operation) => operation
                .inputs()
                .iter()
                .map(Self::node_postgres_fallback_count)
                .sum(),
            QueryNode::Window(window) => {
                window
                    .calls()
                    .iter()
                    .map(|call| {
                        let argument = match call.function() {
                            WindowFunction::Aggregate(aggregate) => aggregate
                                .argument()
                                .map_or(0, ExecutionExpr::postgres_fallback_count),
                            _ => 0,
                        };
                        argument
                            + call
                                .partition_by()
                                .iter()
                                .map(ExecutionExpr::postgres_fallback_count)
                                .sum::<usize>()
                            + call
                                .order_by()
                                .iter()
                                .map(|order| {
                                    order.expression().postgres_fallback_count()
                                })
                                .sum::<usize>()
                    })
                    .sum::<usize>()
                    + Self::node_postgres_fallback_count(window.input())
            }
            QueryNode::Cte(cte) => {
                cte.definitions()
                    .iter()
                    .map(|definition| {
                        Self::node_postgres_fallback_count(definition.body())
                    })
                    .sum::<usize>()
                    + Self::node_postgres_fallback_count(cte.input())
            }
            QueryNode::CteScan(_) => 0,
            QueryNode::Sort(sort) => Self::node_postgres_fallback_count(sort.input()),
            QueryNode::Limit(limit) => {
                Self::node_postgres_fallback_count(limit.input())
            }
        }
    }
}
