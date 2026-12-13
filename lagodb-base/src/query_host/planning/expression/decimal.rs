//! Fixed decimal lowering of PostgreSQL NUMERIC expressions.
//!
//! A NUMERIC expression lowered here has a fixed Arrow decimal execution type
//! proven from its operands ([`FixedDecimalType`]): a bounded column, a
//! constant in its own digits and display scale, an integer cast, an
//! aggregate output, `+ - * /` over such values, and CASE/COALESCE over them
//! in their common type. Leaves are Decimal128; only an aggregate DataFusion
//! computes beyond 38 digits, and values derived from it, are Decimal256. A
//! NUMERIC value the engine computes in another representation, such as
//! `extract(year ...)` or an integer AVG, compares on the representation
//! path (`numeric.rs`).

use lagodb_core::datum::{NumericRounding, NumericScaledDomain, NumericScaledValue};
use lagodb_core::expr::pg::PgExprRef;
use lagodb_core::expr::{
    ExprType, PgComparisonOp, RuntimeValueSource, RuntimeValueSpec,
};
use lagodb_query::plan::{
    CaseWhen, DecimalBound, DecimalOperator, ExecutionExpr, FixedDecimalType,
    ScalarFunctionKind,
};
use pgrx::pg_sys;

use super::{
    ExpressionDecline, ExpressionPlanResult, ExpressionScope, PredicateDomain,
    QueryExpressionPlanner,
};

impl QueryExpressionPlanner {
    /// Lower a NUMERIC comparison operand in its fixed type `decimal`. A
    /// direct Const is bound exactly in `decimal`, the other operand's type.
    pub(super) unsafe fn lower_decimal_operand(
        &mut self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
        decimal: FixedDecimalType,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        if let Some(value) = unsafe { self.resolve_output(expression, scope) }
            && value.decimal_type() == Some(decimal)
        {
            return Ok(value.clone());
        }
        let direct = unsafe { Self::unwrap_relabel(expression) };
        if unsafe { (*direct).type_ } == pg_sys::NodeTag::T_Const {
            let constant = direct.cast::<pg_sys::Const>();
            if unsafe { (*constant).consttype } != pg_sys::NUMERICOID {
                return Err(ExpressionDecline::UnsupportedType(unsafe {
                    (*constant).consttype
                }));
            }
            // SAFETY: a non-NULL PostgreSQL Const owns a live datum for the
            // duration of planning. Binding is a capability proof only; the
            // executor binds the plan-owned expression again.
            if !unsafe { (*constant).constisnull }
                && !matches!(
                    unsafe {
                        decimal.domain().bind_datum(
                            (*constant).constvalue,
                            NumericRounding::Floor,
                        )
                    },
                    NumericScaledValue::Finite { exact: true, .. }
                )
            {
                return Err(ExpressionDecline::UnsupportedSemantics);
            }
            return Ok(self.push_decimal_constant(expression, scope, decimal));
        }
        if FixedDecimalType::for_type(Self::expr_type(expression)) != Some(decimal) {
            return Err(ExpressionDecline::UnsupportedSemantics);
        }
        let value = unsafe { self.lower(expression.cast(), scope) }?;
        if value.decimal_type() != Some(decimal) {
            return Err(ExpressionDecline::UnsupportedRuntimeSource);
        }
        Ok(value)
    }

    /// The type a NUMERIC comparison operand contributes to the comparison's
    /// fixed types. A constant in its own type is a Decimal128 leaf
    /// ([`Self::lower_decimal_value`]), so a direct Const whose typmod needs
    /// Decimal256 counts as unbounded: it binds exactly in the other
    /// operand's type ([`Self::lower_decimal_operand`]) or declines, and that
    /// operand is never cast to a Decimal256 common type.
    pub(super) unsafe fn decimal_comparison_type(
        expression: *mut pg_sys::Expr,
        value_type: ExprType,
    ) -> ExprType {
        if unsafe { Self::is_direct_const(expression) }
            && FixedDecimalType::for_type(value_type)
                .is_some_and(FixedDecimalType::is_decimal256)
        {
            ExprType {
                typmod: -1,
                ..value_type
            }
        } else {
            value_type
        }
    }

    /// Lower a NUMERIC expression to an engine value and its proven fixed
    /// type, or decline.
    pub(super) unsafe fn lower_decimal_value(
        &mut self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<(ExecutionExpr, FixedDecimalType)> {
        // An expression an input already computes is read from that input.
        if let Some(value) = unsafe { self.resolve_output(expression, scope) } {
            let decimal = value
                .decimal_type()
                .ok_or(ExpressionDecline::UnsupportedSemantics)?;
            return Ok((value.clone(), decimal));
        }
        // A NUMERIC-to-NUMERIC RelabelType (a domain) keeps the value.
        let expression = unsafe { Self::unwrap_relabel(expression) };
        if Self::expr_type(expression).type_oid != pg_sys::NUMERICOID {
            return Err(ExpressionDecline::UnsupportedSemantics);
        }
        let value = match unsafe { (*expression).type_ } {
            pg_sys::NodeTag::T_Const => {
                let constant = expression.cast::<pg_sys::Const>();
                let decimal = if unsafe { (*constant).constisnull } {
                    FixedDecimalType::new(1, 0)
                } else {
                    // SAFETY: a non-NULL planner Const owns a live datum.
                    unsafe { NumericScaledDomain::of_datum((*constant).constvalue) }
                        .and_then(|domain| {
                            FixedDecimalType::new(domain.precision(), domain.scale())
                        })
                }
                // A constant in its own type is a Decimal128 leaf.
                .filter(|decimal| !decimal.is_decimal256())
                .ok_or(ExpressionDecline::UnsupportedSemantics)?;
                self.push_decimal_constant(expression, scope, decimal)
            }
            pg_sys::NodeTag::T_OpExpr => {
                unsafe { self.lower_decimal_arithmetic(expression.cast(), scope) }?
            }
            pg_sys::NodeTag::T_FuncExpr => {
                unsafe { self.lower_decimal_function(expression.cast(), scope) }?
            }
            pg_sys::NodeTag::T_CaseExpr => {
                unsafe { self.lower_decimal_case(expression.cast(), scope) }?
            }
            pg_sys::NodeTag::T_CoalesceExpr => {
                let coalesce = expression.cast::<pg_sys::CoalesceExpr>();
                let arguments = unsafe { Self::list_nodes((*coalesce).args) }
                    .into_iter()
                    .map(|argument| {
                        unsafe { self.lower_decimal_value(argument.cast(), scope) }
                            .map(|(value, _)| value)
                    })
                    .collect::<ExpressionPlanResult<Vec<_>>>()?;
                ExecutionExpr::Function {
                    kind: ScalarFunctionKind::Coalesce,
                    arguments: arguments.into_boxed_slice(),
                    input_collation: unsafe { (*coalesce).coalescecollid },
                    result_type: Self::expr_type(expression),
                }
            }
            _ => unsafe { self.lower_leaf(expression, scope) }?,
        };
        let decimal = value
            .decimal_type()
            .ok_or(ExpressionDecline::UnsupportedSemantics)?;
        Ok((value, decimal))
    }

    /// `operand <op> $initplan` over a NUMERIC result of a scalar InitPlan,
    /// compared exactly whatever the two types (`DecimalBound`). The value of
    /// one PostgreSQL computes is placed in the operand's fixed type when the
    /// plan is bound; one the tree computes is a scalar subquery of the
    /// HAVING, read as its output in a fixed type and placed when it runs.
    /// Any other NUMERIC parameter has no value during planning and stays on
    /// the scalar path. An operand without a fixed type leaves the comparison
    /// to the other comparison paths.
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
        // `Some(None)` for a value PostgreSQL computes, `Some(Some(output))`
        // for one the tree computes, `None` for no InitPlan's NUMERIC value.
        let bound_of = |expression: *mut pg_sys::Expr| unsafe {
            if !Self::is_initplan_numeric(root, expression) {
                return None;
            }
            // An InitPlan the tree computes is read as its output: only a
            // scalar of the HAVING resolves a parameter to one.
            match self.resolve_output(Self::unwrap_relabel(expression), scope) {
                None => Some(None),
                Some(&ExecutionExpr::DecimalOutput { output, .. }) => {
                    Some(Some(output))
                }
                Some(_) => None,
            }
        };
        let (operand, bound, scalar, kind) =
            match (bound_of(left.as_ptr()), bound_of(right.as_ptr())) {
                (None, Some(scalar)) => (left, right, scalar, kind),
                (Some(scalar), None) => (right, left, scalar, kind.commuted()),
                _ => return None,
            };
        let operand = operand.as_ptr();
        // An output in another representation, such as an integer AVG,
        // compares on the representation path.
        if let Some(value) = unsafe { self.resolve_output(operand, scope) } {
            value.decimal_type()?;
        }
        self.attempt(|planner| {
            let (operand, operand_type) =
                unsafe { planner.lower_decimal_value(operand, scope.as_scalar()) }?;
            let bound = match scalar {
                Some(output) => DecimalBound::Scalar(output),
                None => {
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

    /// `left <op> right` where an operand is NUMERIC arithmetic, an integer
    /// cast, or a conditional, whose PostgreSQL type has no typmod. The proof
    /// is every non-constant operand lowered in a fixed type; a direct Const
    /// is then bound exactly in the other operand's type, and the two types
    /// compare in their lossless common type, or the comparison declines.
    /// `None` leaves every other comparison to the typmod-driven paths,
    /// including one whose proof fails, such as `extract(year ...)`, which
    /// compares in its integer representation there.
    pub(super) unsafe fn lower_decimal_expression_comparison(
        &mut self,
        operator: PgComparisonOp,
        left: *mut pg_sys::Expr,
        right: *mut pg_sys::Expr,
        types: [ExprType; 2],
        scope: ExpressionScope<'_>,
        domain: PredicateDomain,
    ) -> Option<ExpressionPlanResult<ExecutionExpr>> {
        let is_constant = |expression| unsafe {
            (*Self::unwrap_relabel(expression)).type_ == pg_sys::NodeTag::T_Const
        };
        let is_expression = |expression, expression_type| {
            FixedDecimalType::for_type(expression_type).is_none()
                && !is_constant(expression)
        };
        if types.iter().any(|value_type| {
            value_type.type_oid != pg_sys::NUMERICOID
                || value_type.collation != pg_sys::InvalidOid
        }) || !(is_expression(left, types[0]) || is_expression(right, types[1]))
        {
            return None;
        }
        domain.numeric_comparison(operator)?;
        let scope = scope.as_scalar();
        let mut proven = false;
        let comparison = self.attempt(|planner| {
            let ((left, left_type), (right, right_type)) =
                match (is_constant(left), is_constant(right)) {
                    (false, true) => {
                        let (left, decimal) =
                            unsafe { planner.lower_decimal_value(left, scope) }?;
                        proven = true;
                        let right = unsafe {
                            planner.lower_decimal_operand(right, scope, decimal)
                        }?;
                        ((left, decimal), (right, decimal))
                    }
                    (true, false) => {
                        let (right, decimal) =
                            unsafe { planner.lower_decimal_value(right, scope) }?;
                        proven = true;
                        let left = unsafe {
                            planner.lower_decimal_operand(left, scope, decimal)
                        }?;
                        ((left, decimal), (right, decimal))
                    }
                    _ => {
                        let left =
                            unsafe { planner.lower_decimal_value(left, scope) }?;
                        let right =
                            unsafe { planner.lower_decimal_value(right, scope) }?;
                        proven = true;
                        (left, right)
                    }
                };
            domain
                .decimal_comparison(
                    operator,
                    left_type.value_type(),
                    right_type.value_type(),
                )
                .ok_or(ExpressionDecline::UnsupportedSemantics)?;
            Ok(ExecutionExpr::Comparison {
                operator,
                left: Box::new(left),
                right: Box::new(right),
            })
        });
        // `attempt` has rolled back an unproven operand's registrations.
        proven.then_some(comparison)
    }

    unsafe fn lower_decimal_arithmetic(
        &mut self,
        expression: *mut pg_sys::OpExpr,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        // eval_const_expressions has set opfuncid on every planned OpExpr.
        let operator =
            DecimalOperator::for_function(unsafe { (*expression).opfuncid }.to_u32())
                .ok_or(ExpressionDecline::UnsupportedSemantics)?;
        let [left, right] = unsafe { Self::list_nodes((*expression).args) }[..]
        else {
            return Err(ExpressionDecline::InvalidShape);
        };
        let (left, left_type) =
            unsafe { self.lower_decimal_value(left.cast(), scope) }?;
        let (right, right_type) =
            unsafe { self.lower_decimal_value(right.cast(), scope) }?;
        let result_type = left_type
            .arithmetic(operator, right_type)
            .ok_or(ExpressionDecline::UnsupportedSemantics)?;
        Ok(ExecutionExpr::DecimalArithmetic {
            operator,
            left: Box::new(left),
            right: Box::new(right),
            result_type,
        })
    }

    /// A searched CASE whose branches all have fixed types.
    unsafe fn lower_decimal_case(
        &mut self,
        expression: *mut pg_sys::CaseExpr,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        if !unsafe { (*expression).arg }.is_null() {
            return Err(ExpressionDecline::UnsupportedSemantics);
        }
        let branches = unsafe { Self::list_nodes((*expression).args) };
        if branches.is_empty() {
            return Err(ExpressionDecline::InvalidShape);
        }
        let mut when_then = Vec::with_capacity(branches.len());
        for branch in branches {
            let branch = branch.cast::<pg_sys::CaseWhen>();
            let when = unsafe {
                self.lower(
                    (*branch).expr.cast(),
                    scope.with_predicate(scope.scalar_domain()),
                )
            }?;
            let (then, _) =
                unsafe { self.lower_decimal_value((*branch).result, scope) }?;
            when_then.push(CaseWhen::new(when, then));
        }
        let else_node = unsafe { (*expression).defresult };
        let else_expr = if else_node.is_null() {
            None
        } else {
            Some(Box::new(
                unsafe { self.lower_decimal_value(else_node, scope) }?.0,
            ))
        };
        Ok(ExecutionExpr::Case {
            when_then: when_then.into_boxed_slice(),
            else_expr,
            result_type: Self::expr_type(expression.cast()),
        })
    }

    fn push_decimal_constant(
        &mut self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
        decimal_type: FixedDecimalType,
    ) -> ExecutionExpr {
        let value_type = Self::expr_type(expression);
        ExecutionExpr::DecimalValue {
            value: self.push_runtime(
                scope.source_root(),
                expression,
                RuntimeValueSpec {
                    value_type,
                    source_kind: RuntimeValueSource::Constant,
                },
            ),
            decimal_type,
        }
    }

    /// Whether `expression` is a NUMERIC PARAM_EXEC set by an InitPlan of
    /// this query level or an enclosing one. PostgreSQL has registered every
    /// InitPlan in `init_plans` while preprocessing expressions, before any
    /// path is generated, and evaluates it once per (re)scan of its level.
    unsafe fn is_initplan_numeric(
        mut root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Expr,
    ) -> bool {
        let expression = unsafe { Self::unwrap_relabel(expression) };
        if unsafe { (*expression).type_ } != pg_sys::NodeTag::T_Param {
            return false;
        }
        let parameter = unsafe { &*expression.cast::<pg_sys::Param>() };
        if parameter.paramkind != pg_sys::ParamKind::PARAM_EXEC
            || parameter.paramtype != pg_sys::NUMERICOID
        {
            return false;
        }
        while !root.is_null() {
            let init_plans = unsafe { (*root).init_plans };
            for subplan in unsafe { Self::list_nodes(init_plans) } {
                let subplan = subplan.cast::<pg_sys::SubPlan>();
                if unsafe {
                    pg_sys::list_member_int((*subplan).setParam, parameter.paramid)
                } {
                    return true;
                }
            }
            root = unsafe { (*root).parent_root };
        }
        false
    }
}
