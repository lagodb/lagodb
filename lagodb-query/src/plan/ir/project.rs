//! Explicit query output identities and expressions.
//!
//! A projection is the fragment's output, or the exit of a derived relation
//! inside a relation tree: there it computes the values a subquery's outer
//! columns read over the subquery's outputs, so that an outer join
//! NULL-extends them together with the subquery's row.

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;

use super::{ExecutionExpr, QueryNode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectExpr {
    expression: ExecutionExpr,
    result_type: ExprType,
    output: OutputId,
    nullable: bool,
}

impl ProjectExpr {
    pub const fn new(
        expression: ExecutionExpr,
        result_type: ExprType,
        output: OutputId,
        nullable: bool,
    ) -> Self {
        Self {
            expression,
            result_type,
            output,
            nullable,
        }
    }

    #[inline]
    pub const fn expression(&self) -> &ExecutionExpr {
        &self.expression
    }

    #[inline]
    pub const fn result_type(&self) -> ExprType {
        self.result_type
    }

    #[inline]
    pub const fn output(&self) -> OutputId {
        self.output
    }

    #[inline]
    pub const fn nullable(&self) -> bool {
        self.nullable
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectNode {
    input: Box<QueryNode>,
    expressions: Box<[ProjectExpr]>,
    estimated_width: i32,
}

impl ProjectNode {
    pub fn new(
        input: QueryNode,
        expressions: Box<[ProjectExpr]>,
        estimated_width: i32,
    ) -> Self {
        Self {
            input: Box::new(input),
            expressions,
            estimated_width,
        }
    }

    #[inline]
    pub fn input(&self) -> &QueryNode {
        &self.input
    }

    #[inline]
    pub fn expressions(&self) -> &[ProjectExpr] {
        &self.expressions
    }

    /// PostgreSQL's estimate of the average projected row width in bytes.
    #[inline]
    pub const fn estimated_width(&self) -> i32 {
        self.estimated_width
    }

    /// Whether this node only forwards input outputs, adding no
    /// user-visible plan operation: each one under its own identity, the
    /// rest dropped. Over an aggregate, a set operation or a CTE scan, whose
    /// outputs are its whole row, it may instead forward each of them in
    /// order under an identity of its own. A filter, or the CTE
    /// materialization around a query, emits its input's row. A NUMERIC
    /// output read with its fixed decimal type is the same column.
    pub fn is_identity(&self) -> bool {
        if self.expressions.is_empty() {
            return false;
        }
        if self
            .forwarded()
            .zip(self.expressions.iter())
            .all(|(input, expression)| input == Some(expression.output()))
        {
            return true;
        }
        let forwarded = self.forwarded();
        match Self::row_source(&self.input) {
            QueryNode::Aggregate(aggregate) => {
                forwarded.eq(aggregate.outputs().map(Some))
            }
            QueryNode::SetOperation(operation) => {
                forwarded.eq(operation.outputs().iter().copied().map(Some))
            }
            QueryNode::CteScan(scan) => {
                forwarded.eq(scan.outputs().iter().copied().map(Some))
            }
            _ => false,
        }
    }

    /// The input output each expression forwards, or None for one it
    /// computes.
    fn forwarded(&self) -> impl Iterator<Item = Option<OutputId>> + '_ {
        self.expressions
            .iter()
            .map(|expression| match expression.expression() {
                ExecutionExpr::Output(input)
                | ExecutionExpr::DecimalOutput { output: input, .. } => Some(*input),
                _ => None,
            })
    }

    /// The node whose row `node` emits: a filter emits its input's, as the
    /// CTE materialization emits its query's.
    fn row_source(node: &QueryNode) -> &QueryNode {
        match node {
            QueryNode::Filter(filter) => Self::row_source(filter.input()),
            QueryNode::Cte(cte) => Self::row_source(cte.input()),
            node => node,
        }
    }
}
