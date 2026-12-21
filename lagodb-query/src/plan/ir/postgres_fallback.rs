//! PostgreSQL evaluator boundaries used by query-offload policy and EXPLAIN,
//! and the volatile functions among them.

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
    /// Whether the fragment evaluates a volatile function in the engine: a
    /// PostgreSQL-evaluated expression the engine calls once per row or group
    /// it reaches ([`ExecutionExpr::is_volatile`]).
    pub(crate) fn has_volatile_expression(&self) -> bool {
        let mut volatile = false;
        Self::visit_node_expressions(self.root(), &mut |expression| {
            volatile |= expression.is_volatile();
        });
        volatile
    }

    fn node_postgres_fallback_count(node: &QueryNode) -> usize {
        let mut count = 0;
        Self::visit_node_expressions(node, &mut |expression| {
            count += expression.postgres_fallback_count();
        });
        count
    }

    /// Visit the root expression of every expression-bearing position below
    /// `node`, scalar subquery and CTE bodies included.
    fn visit_node_expressions(
        node: &QueryNode,
        visit: &mut dyn FnMut(&ExecutionExpr),
    ) {
        match node {
            QueryNode::Scan(scan) => scan.filters().for_each(&mut *visit),
            QueryNode::Join(join) => {
                if let Some(expression) = join.on_filter() {
                    visit(expression);
                }
                Self::visit_node_expressions(join.left(), visit);
                Self::visit_node_expressions(join.right(), visit);
            }
            QueryNode::Aggregate(aggregate) => {
                for group in aggregate.groups() {
                    visit(group.expression());
                }
                for aggregate in aggregate.aggregates() {
                    if let Some(argument) = aggregate.argument() {
                        visit(argument);
                    }
                    if let Some(filter) = aggregate.filter() {
                        visit(filter);
                    }
                    for order in aggregate.order_by() {
                        visit(order.expression());
                    }
                }
                Self::visit_node_expressions(aggregate.input(), visit);
            }
            QueryNode::Filter(filter) => {
                visit(filter.predicate());
                for scalar in filter.scalars() {
                    Self::visit_node_expressions(scalar.input(), visit);
                }
                Self::visit_node_expressions(filter.input(), visit);
            }
            QueryNode::Project(project) => {
                for expression in project.expressions() {
                    visit(expression.expression());
                }
                Self::visit_node_expressions(project.input(), visit);
            }
            QueryNode::SetOperation(operation) => {
                for input in operation.inputs() {
                    Self::visit_node_expressions(input, visit);
                }
            }
            QueryNode::Window(window) => {
                for call in window.calls() {
                    if let WindowFunction::Aggregate(aggregate) = call.function()
                        && let Some(argument) = aggregate.argument()
                    {
                        visit(argument);
                    }
                    for expression in call.partition_by() {
                        visit(expression);
                    }
                    for order in call.order_by() {
                        visit(order.expression());
                    }
                }
                Self::visit_node_expressions(window.input(), visit);
            }
            QueryNode::Cte(cte) => {
                for definition in cte.definitions() {
                    Self::visit_node_expressions(definition.body(), visit);
                }
                Self::visit_node_expressions(cte.input(), visit);
            }
            QueryNode::CteScan(_) => {}
            QueryNode::Sort(sort) => {
                Self::visit_node_expressions(sort.input(), visit)
            }
            QueryNode::Limit(limit) => {
                Self::visit_node_expressions(limit.input(), visit);
            }
        }
    }
}
