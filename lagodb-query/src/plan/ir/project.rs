//! Explicit query output identities and expressions.
//!
//! A projection is the fragment's output, or the exit of a derived relation
//! inside a relation tree: there it computes the values a subquery's outer
//! columns read over the subquery's outputs, so that an outer join
//! NULL-extends them together with the subquery's row.

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;

use super::{CteNode, ExecutionExpr, QueryNode};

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

    #[inline]
    pub fn into_expression(self) -> ExecutionExpr {
        self.expression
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

    /// Construct a projection over `input`, composing it with an immediately
    /// underlying `ProjectNode` (including through a transparent `CteNode`)
    /// when every outer expression only forwards an inner output and
    /// evaluation counts, nullability and fixed decimal execution types are
    /// provably preserved.
    pub fn compose_forwarding(
        input: QueryNode,
        expressions: Box<[ProjectExpr]>,
        estimated_width: i32,
    ) -> Self {
        let inner_project = match &input {
            QueryNode::Project(inner) => Some(inner),
            QueryNode::Cte(cte) => match cte.input() {
                QueryNode::Project(inner) => Some(inner),
                _ => None,
            },
            _ => None,
        };
        let Some(inner) = inner_project else {
            return Self::new(input, expressions, estimated_width);
        };
        let Some((mapping, use_counts)) =
            Self::forwarding_plan(&expressions, &inner.expressions)
        else {
            return Self::new(input, expressions, estimated_width);
        };
        let (next_input, inner_exprs) = match input {
            QueryNode::Project(inner) => (*inner.input, inner.expressions),
            QueryNode::Cte(cte) => {
                let (definitions, cte_input) = cte.into_parts();
                let QueryNode::Project(inner) = cte_input else {
                    unreachable!("CTE input was just matched as Project")
                };
                (
                    QueryNode::Cte(CteNode::from_parts(definitions, *inner.input)),
                    inner.expressions,
                )
            }
            _ => unreachable!("input was just matched as Project or Cte(Project)"),
        };
        let composed =
            Self::apply_forwarding(expressions, inner_exprs, &mapping, use_counts);
        Self::new(next_input, composed, estimated_width)
    }

    fn forwarding_plan(
        outer: &[ProjectExpr],
        inner: &[ProjectExpr],
    ) -> Option<(Vec<usize>, Vec<usize>)> {
        if outer.is_empty() {
            return None;
        }
        let mut use_counts = vec![0_usize; inner.len()];
        let mut mapping = Vec::with_capacity(outer.len());
        for outer_expr in outer {
            let (target_id, expected_decimal) = match outer_expr.expression() {
                ExecutionExpr::Output(id) => (*id, None),
                ExecutionExpr::DecimalOutput {
                    output,
                    decimal_type,
                } => (*output, Some(*decimal_type)),
                _ => return None,
            };
            let inner_index = inner
                .iter()
                .position(|candidate| candidate.output() == target_id)?;
            let inner_expr = &inner[inner_index];
            if inner_expr.result_type() != outer_expr.result_type()
                || (!outer_expr.nullable() && inner_expr.nullable())
            {
                return None;
            }
            if let Some(expected) = expected_decimal
                && !inner_expr.expression().matches_fixed_decimal(expected)
            {
                return None;
            }
            use_counts[inner_index] += 1;
            mapping.push(inner_index);
        }
        if inner.iter().zip(&use_counts).any(|(inner_expr, &count)| {
            count != 1
                && !inner_expr.expression().is_simple_reference()
                && !matches!(inner_expr.expression(), ExecutionExpr::Null(_))
        }) {
            return None;
        }
        Some((mapping, use_counts))
    }

    fn apply_forwarding(
        outer: Box<[ProjectExpr]>,
        inner: Box<[ProjectExpr]>,
        mapping: &[usize],
        mut remaining: Vec<usize>,
    ) -> Box<[ProjectExpr]> {
        let mut inner_slots: Vec<Option<ExecutionExpr>> = inner
            .into_iter()
            .map(|expression| Some(expression.into_expression()))
            .collect();
        outer
            .into_iter()
            .zip(mapping.iter().copied())
            .map(|(outer_expr, inner_index)| {
                remaining[inner_index] -= 1;
                let source = if remaining[inner_index] == 0 {
                    inner_slots[inner_index]
                        .take()
                        .expect("forwarding count matches slot ownership")
                } else {
                    inner_slots[inner_index]
                        .as_ref()
                        .expect("remaining references keep slot populated")
                        .clone()
                };
                let expression = match outer_expr.expression() {
                    ExecutionExpr::Output(_) => source,
                    ExecutionExpr::DecimalOutput { decimal_type, .. } => source
                        .into_fixed_decimal(*decimal_type)
                        .expect("forwarding_plan verified fixed decimal type"),
                    _ => unreachable!("forwarding_plan verified forwarding expr"),
                };
                ProjectExpr::new(
                    expression,
                    outer_expr.result_type(),
                    outer_expr.output(),
                    outer_expr.nullable(),
                )
            })
            .collect::<Vec<_>>()
            .into_boxed_slice()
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
