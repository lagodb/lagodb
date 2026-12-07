//! Fixed decimal lowering of PostgreSQL's built-in NUMERIC functions.
//!
//! The integer casts into NUMERIC are exact images; a `numeric(p, s)` length
//! coercion and `round` round half away from zero as Arrow's decimal rescale
//! does; `abs` keeps its argument's type; and the integer casts out of NUMERIC
//! are exact over a value of scale 0, such as `round(value)`.

use lagodb_core::expr::pg::{PgConst, PgExprRef};
use lagodb_query::plan::{
    DecimalRounding, ExecutionExpr, FixedDecimalType, ScalarFunctionKind,
};
use pgrx::pg_sys;

use super::{
    ExpressionDecline, ExpressionPlanResult, ExpressionScope, QueryExpressionPlanner,
};

impl QueryExpressionPlanner {
    /// A NUMERIC-valued built-in function over fixed decimal or integer
    /// arguments.
    pub(super) unsafe fn lower_decimal_function(
        &mut self,
        expression: *mut pg_sys::FuncExpr,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        let arguments = unsafe { Self::list_nodes((*expression).args) };
        let function = unsafe { (*expression).funcid }.to_u32();
        match (function, &arguments[..]) {
            (
                pg_sys::F_NUMERIC_INT2
                | pg_sys::F_NUMERIC_INT4
                | pg_sys::F_NUMERIC_INT8,
                &[value],
            ) => {
                let input_type = match function {
                    pg_sys::F_NUMERIC_INT2 => pg_sys::INT2OID,
                    pg_sys::F_NUMERIC_INT4 => pg_sys::INT4OID,
                    _ => pg_sys::INT8OID,
                };
                let result_type = FixedDecimalType::for_integer(input_type)
                    .expect("PostgreSQL integer types have a decimal image");
                Ok(ExecutionExpr::IntegerToDecimal {
                    value: Box::new(unsafe { self.lower(value, scope.as_scalar()) }?),
                    result_type,
                })
            }
            (pg_sys::F_NUMERIC_NUMERIC_INT4, &[value, typmod]) => {
                // A typmod beyond Decimal128 would bring a Decimal256 leaf
                // into the plan, which only aggregates produce.
                let result_type = unsafe { Self::int4_constant(typmod) }
                    .and_then(FixedDecimalType::for_typmod_coercion)
                    .filter(|decimal| !decimal.is_decimal256())
                    .ok_or(ExpressionDecline::UnsupportedSemantics)?;
                let (value, input) =
                    unsafe { self.lower_decimal_value(value.cast(), scope) }?;
                // Arrow returns a cast to the same type unchanged, so a value
                // beyond the precision of a width-capped type would skip
                // PostgreSQL's overflow check.
                if input == result_type && input.holds_width_coefficients() {
                    return Err(ExpressionDecline::UnsupportedSemantics);
                }
                Ok(ExecutionExpr::DecimalRound {
                    value: Box::new(value),
                    rounding: DecimalRounding::Typmod,
                    result_type,
                })
            }
            (pg_sys::F_ROUND_NUMERIC, &[value]) => unsafe {
                self.lower_decimal_round(value, 0, scope)
            },
            (pg_sys::F_ROUND_NUMERIC_INT4, &[value, scale]) => {
                // A negative scale rounds integer digits, which no Arrow
                // scale of the result shows as PostgreSQL does.
                let scale = unsafe { Self::int4_constant(scale) }
                    .and_then(|scale| u8::try_from(scale).ok())
                    .ok_or(ExpressionDecline::UnsupportedSemantics)?;
                unsafe { self.lower_decimal_round(value, scale, scope) }
            }
            (pg_sys::F_NUMERIC_ABS | pg_sys::F_ABS_NUMERIC, &[value]) => {
                let (value, input) =
                    unsafe { self.lower_decimal_value(value.cast(), scope) }?;
                // DataFusion's decimal abs wraps, so the width's minimum
                // coefficient, which only a width-capped type holds, would
                // stay negative.
                if input.holds_width_coefficients() {
                    return Err(ExpressionDecline::UnsupportedSemantics);
                }
                Ok(ExecutionExpr::Function {
                    kind: ScalarFunctionKind::Abs,
                    arguments: Box::new([value]),
                    input_collation: pg_sys::InvalidOid,
                    result_type: Self::expr_type(expression.cast()),
                })
            }
            _ => Err(ExpressionDecline::UnsupportedSemantics),
        }
    }

    /// `int2`/`int4`/`int8(numeric)` over a fixed decimal value of scale 0.
    pub(super) unsafe fn lower_decimal_to_integer(
        &mut self,
        expression: *mut pg_sys::FuncExpr,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        if !matches!(
            unsafe { (*expression).funcid }.to_u32(),
            pg_sys::F_INT2_NUMERIC | pg_sys::F_INT4_NUMERIC | pg_sys::F_INT8_NUMERIC
        ) {
            return Err(ExpressionDecline::UnsupportedSemantics);
        }
        let [value] = unsafe { Self::list_nodes((*expression).args) }[..] else {
            return Err(ExpressionDecline::InvalidShape);
        };
        let (value, decimal) =
            unsafe { self.lower_decimal_value(value.cast(), scope) }?;
        if decimal.scale() != 0 {
            return Err(ExpressionDecline::UnsupportedSemantics);
        }
        Ok(ExecutionExpr::DecimalToInteger {
            value: Box::new(value),
            result_type: Self::expr_type(expression.cast()),
        })
    }

    unsafe fn lower_decimal_round(
        &mut self,
        value: *mut pg_sys::Node,
        scale: u8,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        let (value, decimal) =
            unsafe { self.lower_decimal_value(value.cast(), scope) }?;
        let result_type = decimal
            .rounded(scale)
            .ok_or(ExpressionDecline::UnsupportedSemantics)?;
        Ok(ExecutionExpr::DecimalRound {
            value: Box::new(value),
            rounding: DecimalRounding::Round,
            result_type,
        })
    }

    /// The value of a non-NULL `int4` Const, as `eval_const_expressions`
    /// leaves a typmod or scale argument.
    unsafe fn int4_constant(node: *mut pg_sys::Node) -> Option<i32> {
        PgConst::try_from_expr(unsafe { PgExprRef::from_raw(node.cast()) })?
            .int4_value()
    }
}
