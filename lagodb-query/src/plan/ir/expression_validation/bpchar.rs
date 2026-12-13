//! Proven `bpchar` width validation for decoded query plans.
//!
//! Mirrors `decimal.rs`: `PlanExpressionValidator` independently re-derives
//! each `bpchar` expression's [`BpcharWidth`] from columns, literals and
//! validated input `OutputFact`s so a decoded plan cannot forge a `character(n)`
//! execution width for an unconstrained or mixed-width value.

use lagodb_core::expr::{
    ExprType, PgBpcharSemantics, PgComparisonOp, PgTextComparisonSemantics,
};
use pgrx::pg_sys;

use super::{NodeFacts, OutputFact, PlanExpressionValidator};
use crate::plan::ir::{BpcharWidth, ExecutionExpr, QueryPlanError, ScalarSemantics};

impl PlanExpressionValidator<'_> {
    pub(super) fn bpchar_width(
        &self,
        expression: &ExecutionExpr,
        facts: &NodeFacts,
    ) -> BpcharWidth {
        expression.bpchar_width_with(&|output| {
            facts.output(output).ok().map(OutputFact::bpchar_width)
        })
    }

    /// Validate a typed SQL NULL literal. Currently only `bpchar` NULLs are
    /// represented directly in the IR.
    pub(super) fn validate_bpchar_null(
        value_type: ExprType,
    ) -> Result<ExprType, QueryPlanError> {
        if value_type.type_oid != pg_sys::BPCHAROID
            || (value_type.typmod != -1
                && PgBpcharSemantics::for_typmod(value_type.typmod).is_none())
        {
            return Err(QueryPlanError::UnsupportedRuntimeValueType);
        }
        Ok(value_type)
    }

    /// Validate `CASE` or `COALESCE` branches producing a `bpchar` result.
    /// Branches may differ in typmod (for example `character(n)` with
    /// `NULL::bpchar`, or mixed widths when `result_type.typmod == -1`) and in
    /// branch collation (for example a `COLLATE "C"` branch combined with
    /// PostgreSQL's implicit `DEFAULT_COLLATION_OID` `NULL::bpchar` `defresult`);
    /// PostgreSQL's resolved `result_type.collation` governs downstream
    /// comparisons and hashing, while any declared result width must still hold.
    pub(super) fn validate_bpchar_branches<'e>(
        &self,
        branches: impl Iterator<Item = &'e ExecutionExpr>,
        result_type: ExprType,
        facts: &NodeFacts,
        domain: ScalarSemantics,
    ) -> Result<(), QueryPlanError> {
        let declared = if result_type.typmod == -1 {
            None
        } else {
            Some(
                PgBpcharSemantics::for_type(result_type)
                    .ok_or(QueryPlanError::TupleLayoutTypeMismatch)?,
            )
        };
        for branch in branches {
            let branch_type = self.expression_type(branch, facts, domain)?;
            if branch_type.type_oid != pg_sys::BPCHAROID {
                return Err(QueryPlanError::TupleLayoutTypeMismatch);
            }
            if let Some(expected) = declared {
                let width = self.bpchar_width(branch, facts);
                if width != BpcharWidth::NullOnly
                    && width != BpcharWidth::Known(expected)
                {
                    return Err(QueryPlanError::TupleLayoutTypeMismatch);
                }
            }
        }
        Ok(())
    }

    /// Validate a `bpchar` `=` / `<>` comparison: either a proven
    /// `character(n)` expression against a constant padded to that width
    /// (`BpcharValue`), or two expressions proven to share one `character(n)`
    /// width under a deterministic collation.
    pub(super) fn validate_bpchar_comparison(
        &self,
        semantics: ScalarSemantics,
        operator: PgComparisonOp,
        left: (&ExecutionExpr, ExprType),
        right: (&ExecutionExpr, ExprType),
        facts: &NodeFacts,
    ) -> Result<(), QueryPlanError> {
        match (left.0, right.0) {
            (
                expr,
                ExecutionExpr::BpcharValue {
                    semantics: padded, ..
                },
            ) => {
                let expr_exec = self.bpchar_width(expr, facts).execution_type(left.1);
                match semantics.bpchar_comparison(operator, expr_exec, right.1) {
                    Some((_, proven)) if proven == *padded => Ok(()),
                    _ => Err(QueryPlanError::UnsupportedPredicate),
                }
            }
            (
                ExecutionExpr::BpcharValue {
                    semantics: padded, ..
                },
                expr,
            ) => {
                let expr_exec =
                    self.bpchar_width(expr, facts).execution_type(right.1);
                match semantics.bpchar_comparison(operator, expr_exec, left.1) {
                    Some((_, proven)) if proven == *padded => Ok(()),
                    _ => Err(QueryPlanError::UnsupportedPredicate),
                }
            }
            (left_expr, right_expr) => {
                let left_exec =
                    self.bpchar_width(left_expr, facts).execution_type(left.1);
                let right_exec =
                    self.bpchar_width(right_expr, facts).execution_type(right.1);
                semantics
                    .bpchar_equal_width_comparison(operator, left_exec, right_exec)
                    .map(|_| ())
                    .ok_or(QueryPlanError::UnsupportedPredicate)
            }
        }
    }

    /// Validate a `bpchar` `IN` / `NOT IN` membership over a proven
    /// `character(n)` expression under a deterministic collation and constants
    /// padded to that width.
    pub(super) fn validate_bpchar_in_list(
        &self,
        (value, value_type): (&ExecutionExpr, ExprType),
        list: &[ExecutionExpr],
        facts: &NodeFacts,
    ) -> Result<(), QueryPlanError> {
        let execution_type =
            self.bpchar_width(value, facts).execution_type(value_type);
        let width = PgBpcharSemantics::for_type(execution_type)
            .filter(|_| {
                unsafe {
                    PgTextComparisonSemantics::for_equality_collation(
                        execution_type.collation,
                    )
                }
                .is_some()
            })
            .ok_or(QueryPlanError::UnsupportedPredicate)?;
        if list.iter().all(|item| {
            matches!(
                item,
                ExecutionExpr::BpcharValue { semantics, .. } if *semantics == width
            )
        }) {
            Ok(())
        } else {
            Err(QueryPlanError::UnsupportedPredicate)
        }
    }
}
