//! Lowering of fixed-decimal comparisons against scalar InitPlan bounds.
//!
//! A bound is either an engine-computed HAVING scalar subquery output
//! ([`DecimalBound::Scalar`]) or a provably uncorrelated PostgreSQL InitPlan
//! parameter (or side-effect-free NUMERIC expression over uncorrelated InitPlan
//! parameters and constants) evaluated once at execution bind time and placed
//! into the operand's fixed decimal type ([`DecimalBound::Runtime`]).

use std::ffi::c_int;

use lagodb_core::expr::pg::PgExprRef;
use lagodb_core::expr::{PgComparisonOp, RuntimeValueSource, RuntimeValueSpec};
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{DecimalBound, ExecutionExpr};
use pgrx::pg_sys;

use super::{ExpressionScope, PredicateDomain, QueryExpressionPlanner};

enum DecimalBoundTarget {
    /// Evaluated once by PostgreSQL at execution bind time (`DecimalBound::Runtime`).
    Runtime,
    /// Computed by the engine as a HAVING scalar subquery (`DecimalBound::Scalar`).
    Scalar(OutputId),
}

impl QueryExpressionPlanner {
    /// `operand <op> bound` where `bound` is a NUMERIC result of an
    /// uncorrelated scalar InitPlan or a bounded PostgreSQL NUMERIC expression
    /// over uncorrelated InitPlan parameters and constants, compared exactly
    /// whatever the two types (`DecimalBound`). A bound PostgreSQL computes is
    /// placed in the operand's fixed type once when the plan is bound; an
    /// InitPlan the tree computes is a scalar subquery of the HAVING, read as
    /// its output in a fixed type and placed when it runs. Any other NUMERIC
    /// parameter (external, correlated, or indirectly correlated) stays on the
    /// scalar path. An operand without a fixed type leaves the comparison to
    /// the other comparison paths.
    pub(super) unsafe fn lower_decimal_bound_comparison(
        &mut self,
        operator: PgComparisonOp,
        left: PgExprRef<'_>,
        right: PgExprRef<'_>,
        scope: ExpressionScope<'_>,
        domain: PredicateDomain,
    ) -> Option<ExecutionExpr> {
        let kind = domain.numeric_comparison(operator)?;
        let root = scope.source_root();
        let (operand, bound, target, kind) = match (
            unsafe { self.classify_decimal_bound(left.as_ptr(), scope) },
            unsafe { self.classify_decimal_bound(right.as_ptr(), scope) },
        ) {
            (None, Some(target)) => (left, right, target, kind),
            (Some(target), None) => (right, left, target, kind.commuted()),
            _ => return None,
        };
        let operand = operand.as_ptr();
        // An output or bound CaseTestExpr in another representation, such as
        // an integer AVG, compares on the representation path.
        if let Some(value) = unsafe { self.resolve_output(operand, scope) }
            .or_else(|| unsafe { Self::resolve_case_test(operand, scope) })
        {
            value.decimal_type()?;
        }
        self.attempt(|planner| {
            let (operand, operand_type) =
                unsafe { planner.lower_decimal_value(operand, scope.as_scalar()) }?;
            let bound = match target {
                DecimalBoundTarget::Scalar(output) => DecimalBound::Scalar(output),
                DecimalBoundTarget::Runtime => {
                    let bound = bound.as_ptr();
                    DecimalBound::Runtime(planner.push_runtime(
                        root,
                        bound,
                        RuntimeValueSpec {
                            value_type: Self::expr_type(bound),
                            source_kind: RuntimeValueSource::ExecParam,
                        },
                    ))
                }
            };
            Ok(ExecutionExpr::DecimalBoundComparison {
                kind,
                operand: Box::new(operand),
                bound,
                operand_type,
            })
        })
        .ok()
    }

    unsafe fn classify_decimal_bound(
        &self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
    ) -> Option<DecimalBoundTarget> {
        let value_type = Self::expr_type(expression);
        if value_type.type_oid != pg_sys::NUMERICOID
            || value_type.collation != pg_sys::InvalidOid
        {
            return None;
        }
        let direct = unsafe { Self::unwrap_relabel(expression) };
        if unsafe { (*direct).type_ } == pg_sys::NodeTag::T_Param {
            let parameter = unsafe { &*direct.cast::<pg_sys::Param>() };
            if parameter.paramkind != pg_sys::ParamKind::PARAM_EXEC {
                return None;
            }
            // An InitPlan the tree computes is read as its output: only a
            // scalar of the HAVING resolves a parameter to one (including
            // inside a decorrelated scope whose PG InitPlans are disabled).
            return match unsafe { self.resolve_output(direct, scope) } {
                Some(&ExecutionExpr::DecimalOutput { output, .. }) => {
                    Some(DecimalBoundTarget::Scalar(output))
                }
                Some(_) => None,
                None if self
                    .is_live_uncorrelated_initplan_param(parameter.paramid) =>
                {
                    Some(DecimalBoundTarget::Runtime)
                }
                None => None,
            };
        }
        let mut has_initplan_param = false;
        let valid = unsafe {
            self.is_runtime_initplan_numeric(
                expression,
                scope,
                &mut has_initplan_param,
            )
        };
        (valid && has_initplan_param).then_some(DecimalBoundTarget::Runtime)
    }

    /// Whether `expression` is a side-effect-free PostgreSQL NUMERIC expression
    /// over live, provably uncorrelated InitPlan `PARAM_EXEC` parameters and
    /// constants that PostgreSQL can evaluate once during plan binding.
    ///
    /// Rejects any subexpression already resolved to an engine output, any
    /// parameter whose setter was consumed or dropped (`is_unset_parameter`),
    /// any non-InitPlan or indirectly correlated parameter, and any operation
    /// with conditional branching or runtime-divisor division semantics.
    unsafe fn is_runtime_initplan_numeric(
        &self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
        has_initplan_param: &mut bool,
    ) -> bool {
        let expression = unsafe { Self::unwrap_relabel(expression) };
        if unsafe { self.resolve_output(expression, scope) }.is_some() {
            return false;
        }
        match unsafe { (*expression).type_ } {
            pg_sys::NodeTag::T_Const => true,
            pg_sys::NodeTag::T_Param => {
                let parameter = unsafe { &*expression.cast::<pg_sys::Param>() };
                if parameter.paramkind == pg_sys::ParamKind::PARAM_EXEC
                    && self.is_live_uncorrelated_initplan_param(parameter.paramid)
                {
                    *has_initplan_param = true;
                    true
                } else {
                    false
                }
            }
            pg_sys::NodeTag::T_OpExpr => {
                let op = unsafe { &*expression.cast::<pg_sys::OpExpr>() };
                matches!(
                    op.opfuncid.to_u32(),
                    pg_sys::F_NUMERIC_ADD
                        | pg_sys::F_NUMERIC_SUB
                        | pg_sys::F_NUMERIC_MUL
                        | pg_sys::F_NUMERIC_UMINUS
                        | pg_sys::F_NUMERIC_UPLUS
                ) && unsafe {
                    self.all_runtime_initplan_args(op.args, scope, has_initplan_param)
                }
            }
            pg_sys::NodeTag::T_FuncExpr => {
                let func = unsafe { &*expression.cast::<pg_sys::FuncExpr>() };
                !func.funcretset
                    && matches!(
                        func.funcid.to_u32(),
                        pg_sys::F_NUMERIC_ABS
                            | pg_sys::F_ABS_NUMERIC
                            | pg_sys::F_NUMERIC_INT2
                            | pg_sys::F_NUMERIC_INT4
                            | pg_sys::F_NUMERIC_INT8
                    )
                    && unsafe {
                        self.all_runtime_initplan_args(
                            func.args,
                            scope,
                            has_initplan_param,
                        )
                    }
            }
            pg_sys::NodeTag::T_CoalesceExpr => {
                let coalesce = unsafe { &*expression.cast::<pg_sys::CoalesceExpr>() };
                unsafe {
                    self.all_runtime_initplan_args(
                        coalesce.args,
                        scope,
                        has_initplan_param,
                    )
                }
            }
            _ => false,
        }
    }

    unsafe fn all_runtime_initplan_args(
        &self,
        args: *mut pg_sys::List,
        scope: ExpressionScope<'_>,
        has_initplan_param: &mut bool,
    ) -> bool {
        let count = unsafe { pg_sys::list_length(args) };
        if count == 0 {
            return false;
        }
        for index in 0..count {
            let arg = unsafe { pg_sys::list_nth(args, index) }.cast::<pg_sys::Expr>();
            if !unsafe {
                self.is_runtime_initplan_numeric(arg, scope, has_initplan_param)
            } {
                return false;
            }
        }
        true
    }

    fn is_live_uncorrelated_initplan_param(&self, param_id: c_int) -> bool {
        !self.sources.is_unset_parameter(param_id)
            && self.sources.is_uncorrelated_initplan_parameter(param_id)
    }
}
