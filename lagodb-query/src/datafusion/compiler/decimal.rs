//! Fixed decimal expressions lowered with explicit Arrow types.
//!
//! Planning proved one fixed decimal type for every NUMERIC engine value,
//! equal to the type DataFusion derives for it. Decimal128 `+ - *` compute in
//! LagoDB's kernel over those types (`decimal_arithmetic`); division and
//! Decimal256 operands take DataFusion's operators, whose results are still
//! fixed to their planned type: DataFusion's simplifier replaces a non-NULL
//! `A * 0` with the bare zero literal and its narrower type. A cast to the
//! type the expression already has is removed by physical planning.

use arrow_buffer::i256;
use arrow_schema::DataType;
use datafusion::logical_expr::expr_fn::cast;
use datafusion::logical_expr::{Expr, Operator, binary_expr};
use lagodb_core::datum::{NumericRounding, NumericScaledValue};
use lagodb_core::expr::{RuntimeValue, RuntimeValueId, RuntimeValueSource};
use pgrx::pg_sys;

use crate::datafusion::decimal_arithmetic::PgDecimalArithmeticUdf;
use crate::datafusion::decimal_bound::{
    DecimalBoundPlacement, PgDecimalBoundUdf, PlacedBound, decimal_scalar,
};
use crate::plan::{
    ComparisonKind, DecimalBound, DecimalOperator, ExecutionExpr, FixedDecimalType,
};

use super::DataFusionPlanError;
use super::expression::DataFusionExpressionCompiler;

impl DataFusionExpressionCompiler<'_> {
    /// A constant bound exactly in its planned type.
    pub(super) fn decimal_value(
        &self,
        value: RuntimeValueId,
        decimal_type: FixedDecimalType,
    ) -> Result<Expr, DataFusionPlanError> {
        let Some(value) = self.bound_value(value)? else {
            return Ok(Self::typed_value(value, decimal_type.data_type()));
        };
        let invalid = Self::invalid_numeric(value);
        let metadata = value.metadata();
        if metadata.value_type.type_oid != pg_sys::NUMERICOID
            || metadata.source_kind != RuntimeValueSource::Constant
        {
            return Err(invalid());
        }
        let coefficient = if value.is_null() {
            None
        } else {
            // SAFETY: RuntimeValueState evaluated this NUMERIC constant in the
            // current executor context and retains it for plan compilation.
            match unsafe {
                decimal_type
                    .domain()
                    .bind_datum(value.datum(), NumericRounding::Floor)
            } {
                NumericScaledValue::Finite {
                    coefficient,
                    exact: true,
                } => Some(i256::from_be_bytes(coefficient)),
                _ => return Err(invalid()),
            }
        };
        // A declared domain keeps its coefficients within its width.
        let literal = decimal_scalar(coefficient, decimal_type);
        Ok(Expr::Literal(literal, None))
    }

    pub(super) fn decimal_arithmetic(
        &self,
        operator: DecimalOperator,
        left: &ExecutionExpr,
        right: &ExecutionExpr,
        result_type: FixedDecimalType,
    ) -> Result<Expr, DataFusionPlanError> {
        let (left, left_type) = self.decimal_operand(left)?;
        let (right, right_type) = self.decimal_operand(right)?;
        if let Some(udf) =
            PgDecimalArithmeticUdf::for_operands(operator, left_type, right_type)
        {
            return Ok(udf.call(vec![left, right]));
        }
        let operator = match operator {
            DecimalOperator::Add => Operator::Plus,
            DecimalOperator::Subtract => Operator::Minus,
            DecimalOperator::Multiply => Operator::Multiply,
            DecimalOperator::Divide => Operator::Divide,
        };
        Ok(cast(
            binary_expr(left, operator, right),
            result_type.data_type(),
        ))
    }

    /// Cast a value to the fixed type `result_type`: an integer to its exact
    /// image, which Arrow's cast is for the integer's own digits, or a fixed
    /// decimal rounded half away from zero to the type's scale, raising when
    /// the result exceeds its precision.
    pub(super) fn decimal_cast(
        &self,
        value: &ExecutionExpr,
        result_type: FixedDecimalType,
    ) -> Result<Expr, DataFusionPlanError> {
        Ok(cast(self.compile(value)?, result_type.data_type()))
    }

    /// Compile one CASE/COALESCE branch in the conditional's common type,
    /// when it has one.
    pub(super) fn compile_branch(
        &self,
        branch: &ExecutionExpr,
        common: Option<FixedDecimalType>,
    ) -> Result<Expr, DataFusionPlanError> {
        let compiled = self.compile(branch)?;
        Ok(match (common, branch.decimal_type()) {
            (Some(common), Some(branch)) if branch != common => {
                cast(compiled, common.data_type())
            }
            _ => compiled,
        })
    }

    /// Compile the operands of a comparison. Fixed decimal operands of two
    /// types compare in their lossless comparison type
    /// (`FixedDecimalType::comparison_type`), so DataFusion's decimal
    /// comparison coercion never chooses the width or scale. A fixed decimal
    /// compared with an operand of no fixed type compares in Float64:
    /// validation admits that pair only against an approximate Float64 result
    /// (`ScalarSemantics::numeric_repr_comparison`).
    pub(super) fn comparison_operands(
        &self,
        left: &ExecutionExpr,
        right: &ExecutionExpr,
    ) -> Result<(Expr, Expr), DataFusionPlanError> {
        match (left.decimal_type(), right.decimal_type()) {
            (Some(left_type), Some(right_type)) if left_type != right_type => {
                let common = left_type
                    .comparison_type(right_type)
                    .expect("validated decimal comparison has a comparison type")
                    .data_type();
                Ok((
                    self.compile_cast(left, &common)?,
                    self.compile_cast(right, &common)?,
                ))
            }
            (Some(_), None) => Ok((
                self.compile_cast(left, &DataType::Float64)?,
                self.compile(right)?,
            )),
            (None, Some(_)) => Ok((
                self.compile(left)?,
                self.compile_cast(right, &DataType::Float64)?,
            )),
            _ => Ok((self.compile(left)?, self.compile(right)?)),
        }
    }

    /// Compile a fixed decimal value cast to `data_type`, a lossless wider
    /// decimal or Float64. An integer in its decimal image is cast from the
    /// integer itself, one cast as DataFusion's own coercion applies.
    fn compile_cast(
        &self,
        value: &ExecutionExpr,
        data_type: &DataType,
    ) -> Result<Expr, DataFusionPlanError> {
        let value = match value {
            ExecutionExpr::IntegerToDecimal { value, .. } => &**value,
            value => value,
        };
        Ok(cast(self.compile(value)?, data_type.clone()))
    }

    /// `operand <kind> bound` for a NUMERIC bound of another type, placed in
    /// the operand's value domain (`decimal_bound`): a PostgreSQL InitPlan's
    /// value once when the plan is compiled, an engine scalar's value when it
    /// runs.
    pub(super) fn decimal_bound_comparison(
        &self,
        kind: ComparisonKind,
        operand: &ExecutionExpr,
        bound: DecimalBound,
        operand_type: FixedDecimalType,
    ) -> Result<Expr, DataFusionPlanError> {
        let operand = self.compile(operand)?;
        match bound {
            DecimalBound::Runtime(value) => {
                self.runtime_bound_comparison(kind, operand, value, operand_type)
            }
            DecimalBound::Scalar(output) => {
                let bound = self.scalar_value(output)?;
                Ok(PgDecimalBoundUdf::udf(kind, operand_type)
                    .call(vec![operand, bound]))
            }
        }
    }

    fn runtime_bound_comparison(
        &self,
        kind: ComparisonKind,
        operand: Expr,
        bound: RuntimeValueId,
        operand_type: FixedDecimalType,
    ) -> Result<Expr, DataFusionPlanError> {
        let Some(value) = self.bound_value(bound)? else {
            let placeholder = Self::typed_value(bound, operand_type.data_type());
            return Ok(Self::comparison(kind, operand, placeholder));
        };
        let invalid = Self::invalid_numeric(value);
        let metadata = value.metadata();
        if metadata.value_type.type_oid != pg_sys::NUMERICOID
            || metadata.source_kind != RuntimeValueSource::ExecParam
        {
            return Err(invalid());
        }
        if value.is_null() {
            let null = decimal_scalar(None, operand_type);
            return Ok(Self::comparison(kind, operand, Expr::Literal(null, None)));
        }
        let placement = DecimalBoundPlacement::new(kind, operand_type);
        // SAFETY: RuntimeValueState evaluated this InitPlan parameter in the
        // current executor context and retains it for plan compilation.
        let bound = unsafe {
            operand_type
                .value_domain()
                .bind_datum(value.datum(), placement.rounding())
        };
        Ok(match placement.place(bound) {
            PlacedBound::Coefficient(coefficient) => {
                let literal = decimal_scalar(Some(coefficient), operand_type);
                Self::comparison(kind, operand, Expr::Literal(literal, None))
            }
            // The same reflexive comparisons as StrictTrue/StrictFalse: a
            // fixed result for every non-NULL operand, UNKNOWN for NULL.
            PlacedBound::Fixed(true) => operand.clone().eq(operand),
            PlacedBound::Fixed(false) => operand.clone().gt(operand),
        })
    }

    /// Compile an operand planning proved a fixed decimal, with its type.
    fn decimal_operand(
        &self,
        operand: &ExecutionExpr,
    ) -> Result<(Expr, FixedDecimalType), DataFusionPlanError> {
        let decimal_type = operand
            .decimal_type()
            .ok_or(DataFusionPlanError::UntypedDecimalOperand)?;
        Ok((self.compile(operand)?, decimal_type))
    }

    fn invalid_numeric(value: RuntimeValue) -> impl Fn() -> DataFusionPlanError {
        let oid = value.metadata().value_type.type_oid;
        move || DataFusionPlanError::InvalidRuntimeValue { oid }
    }
}
