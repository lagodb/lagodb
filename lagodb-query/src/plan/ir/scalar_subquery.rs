//! Uncorrelated scalar subqueries a query level's HAVING reads.

use lagodb_core::query_contract::{CteId, OutputId, ScalarId};

use super::{CteDefinition, QueryFragment, QueryNode};

/// An uncorrelated scalar subquery a HAVING reads, such as an InitPlan
/// PostgreSQL would compute for it: a relation the engine executes once,
/// before the rows the HAVING filters, whose value is its one row's
/// `output`. The HAVING reads that output as a constant; it is no column of
/// the filtered rows. Planning admits only a relation whose shape returns
/// exactly one row: an aggregate without groups, or a plain read of one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScalarSubquery {
    id: ScalarId,
    input: Box<QueryNode>,
    output: OutputId,
}

impl ScalarSubquery {
    pub fn new(id: ScalarId, input: QueryNode, output: OutputId) -> Self {
        Self {
            id,
            input: Box::new(input),
            output,
        }
    }

    #[inline]
    pub const fn id(&self) -> ScalarId {
        self.id
    }

    #[inline]
    pub fn input(&self) -> &QueryNode {
        &self.input
    }

    /// The output of `input` holding the value.
    #[inline]
    pub const fn output(&self) -> OutputId {
        self.output
    }
}

/// A relation a fragment computes before the plans reading it.
#[derive(Debug, Clone, Copy)]
pub enum Precomputed<'a> {
    Scalar(&'a ScalarSubquery),
    Cte(CteId, &'a CteDefinition),
}

impl QueryFragment {
    /// The fragment's scalar subqueries and CTE definitions, each after
    /// every one it reads: a definition's scalar subqueries before the
    /// definition, and the relation tree's after every definition.
    pub fn precomputed(&self) -> Vec<Precomputed<'_>> {
        let mut order = Vec::new();
        Self::collect_precomputed(self.root(), &mut order);
        order
    }

    fn collect_precomputed<'a>(
        node: &'a QueryNode,
        order: &mut Vec<Precomputed<'a>>,
    ) {
        match node {
            QueryNode::Scan(_) | QueryNode::CteScan(_) => {}
            QueryNode::Join(join) => {
                Self::collect_precomputed(join.left(), order);
                Self::collect_precomputed(join.right(), order);
            }
            QueryNode::Aggregate(aggregate) => {
                Self::collect_precomputed(aggregate.input(), order);
            }
            QueryNode::Filter(filter) => {
                for scalar in filter.scalars() {
                    Self::collect_precomputed(scalar.input(), order);
                    order.push(Precomputed::Scalar(scalar));
                }
                Self::collect_precomputed(filter.input(), order);
            }
            QueryNode::Project(project) => {
                Self::collect_precomputed(project.input(), order)
            }
            QueryNode::Sort(sort) => Self::collect_precomputed(sort.input(), order),
            QueryNode::Limit(limit) => {
                Self::collect_precomputed(limit.input(), order)
            }
            QueryNode::Window(window) => {
                Self::collect_precomputed(window.input(), order)
            }
            QueryNode::SetOperation(operation) => {
                for input in operation.inputs() {
                    Self::collect_precomputed(input, order);
                }
            }
            QueryNode::Cte(cte) => {
                for (index, definition) in cte.definitions().iter().enumerate() {
                    Self::collect_precomputed(definition.body(), order);
                    order
                        .push(Precomputed::Cte(CteId::from_index(index), definition));
                }
                Self::collect_precomputed(cte.input(), order);
            }
        }
    }
}
