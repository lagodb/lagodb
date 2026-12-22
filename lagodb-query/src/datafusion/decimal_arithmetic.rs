//! NUMERIC `+ - *` over Decimal128 operands.
//!
//! The result type is Arrow's ([`FixedDecimalType::arithmetic`]), and a
//! result outside i128 raises as it does there. Arrow's kernel knows only the
//! width of its operands: it branches on overflow for every value, and an
//! addition of two scales multiplies both sides for every row, the side
//! already in the result's scale by one. Planning proved the precision and
//! scale of both operands, so this kernel
//!
//! - scales only the operand of the smaller scale, a constant once per batch;
//! - multiplies operands of at most 18 digits, whose coefficients fit i64, as
//!   64-bit integers into the 128-bit product;
//! - checks no overflow where the types leave none
//!   ([`FixedDecimalType::arithmetic_fits`]), and otherwise one flag per
//!   batch, as the integer operators do (`pg_arithmetic`).
//!
//! `/` and operands of Decimal256 keep Arrow's kernels.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::{Array, ArrayRef, Datum, Decimal128Array, Scalar};
use arrow_schema::{ArrowError, DECIMAL64_MAX_PRECISION, DataType};
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::physical_expr_common::datum::apply;

use super::pg_arithmetic::flagged_kernel;
use crate::plan::{DecimalOperator, FixedDecimalType};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CheckedOperator {
    Add,
    Subtract,
    Multiply,
}

impl CheckedOperator {
    const ALL: [Self; 3] = [Self::Add, Self::Subtract, Self::Multiply];

    const fn new(operator: DecimalOperator) -> Option<Self> {
        match operator {
            DecimalOperator::Add => Some(Self::Add),
            DecimalOperator::Subtract => Some(Self::Subtract),
            DecimalOperator::Multiply => Some(Self::Multiply),
            DecimalOperator::Divide => None,
        }
    }

    const fn operator(self) -> DecimalOperator {
        match self {
            Self::Add => DecimalOperator::Add,
            Self::Subtract => DecimalOperator::Subtract,
            Self::Multiply => DecimalOperator::Multiply,
        }
    }

    /// The UDF name, which identifies the operator in the physical codec.
    const fn name(self) -> &'static str {
        match self {
            Self::Add => "lagodb_decimal_add",
            Self::Subtract => "lagodb_decimal_subtract",
            Self::Multiply => "lagodb_decimal_multiply",
        }
    }
}

/// A PostgreSQL NUMERIC operator over two Decimal128 types.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct PgDecimalArithmeticUdf {
    operator: CheckedOperator,
    left: FixedDecimalType,
    right: FixedDecimalType,
    result: FixedDecimalType,
    signature: Signature,
}

impl PgDecimalArithmeticUdf {
    /// The UDF of `left <operator> right`, or `None` for an operation Arrow
    /// computes.
    pub(super) fn for_operands(
        operator: DecimalOperator,
        left: FixedDecimalType,
        right: FixedDecimalType,
    ) -> Option<ScalarUDF> {
        if left.is_decimal256() || right.is_decimal256() {
            return None;
        }
        Some(ScalarUDF::from(Self {
            operator: CheckedOperator::new(operator)?,
            left,
            right,
            result: left.arithmetic(operator, right)?,
            signature: Signature::exact(
                vec![left.data_type(), right.data_type()],
                Volatility::Immutable,
            ),
        }))
    }

    /// The operand types, as the parallel codec carries them; the name
    /// carries the operator.
    pub(super) fn codec_payload(udf: &ScalarUDF) -> Option<[u8; 4]> {
        let Self { left, right, .. } = udf.inner().downcast_ref::<Self>()?;
        Some([
            left.precision(),
            left.scale(),
            right.precision(),
            right.scale(),
        ])
    }

    pub(super) fn from_codec_payload(
        name: &str,
        payload: &[u8],
    ) -> Option<ScalarUDF> {
        let &[left_precision, left_scale, right_precision, right_scale] = payload
        else {
            return None;
        };
        let operator = CheckedOperator::ALL
            .into_iter()
            .find(|operator| operator.name() == name)?;
        Self::for_operands(
            operator.operator(),
            FixedDecimalType::new(left_precision, left_scale)?,
            FixedDecimalType::new(right_precision, right_scale)?,
        )
    }

    /// The operation over operands of the planned types. The loop is chosen
    /// once, outside it, as Arrow's own kernels do.
    fn evaluate(
        &self,
        left: &dyn Datum,
        right: &dyn Datum,
    ) -> Result<ArrayRef, ArrowError> {
        let fits = self
            .left
            .arithmetic_fits(self.operator.operator(), self.right);
        match (self.operator, fits) {
            (CheckedOperator::Add, true) => {
                self.evaluate_aligned::<true>(left, right, |left, right| {
                    (left.wrapping_add(right), false)
                })
            }
            (CheckedOperator::Add, false) => {
                self.evaluate_aligned::<false>(left, right, i128::overflowing_add)
            }
            (CheckedOperator::Subtract, true) => {
                self.evaluate_aligned::<true>(left, right, |left, right| {
                    (left.wrapping_sub(right), false)
                })
            }
            (CheckedOperator::Subtract, false) => {
                self.evaluate_aligned::<false>(left, right, i128::overflowing_sub)
            }
            // A NULL slot may hold any coefficient, whose truncation is as
            // arbitrary.
            (CheckedOperator::Multiply, true) if self.has_narrow_operands() => {
                flagged_kernel::<Decimal128Type>(left, right, |left, right| {
                    (i128::from(left as i64) * i128::from(right as i64), false)
                })
            }
            (CheckedOperator::Multiply, true) => {
                flagged_kernel::<Decimal128Type>(left, right, |left, right| {
                    (left.wrapping_mul(right), false)
                })
            }
            (CheckedOperator::Multiply, false) => {
                flagged_kernel::<Decimal128Type>(left, right, i128::overflowing_mul)
            }
        }
    }

    /// Whether both operands' coefficients fit i64.
    const fn has_narrow_operands(&self) -> bool {
        self.left.precision() <= DECIMAL64_MAX_PRECISION
            && self.right.precision() <= DECIMAL64_MAX_PRECISION
    }

    /// `operation`, an addition or a subtraction, over both operands in the
    /// result's scale, at most one of which is in another one.
    fn evaluate_aligned<const FITS: bool>(
        &self,
        left: &dyn Datum,
        right: &dyn Datum,
        operation: impl Fn(i128, i128) -> (i128, bool),
    ) -> Result<ArrayRef, ArrowError> {
        let left_factor = self.scale_factor(self.left);
        let right_factor = self.scale_factor(self.right);
        if left_factor != 1 {
            if let Some(left) = Self::scale_constant(left, left_factor) {
                return flagged_kernel::<Decimal128Type>(&left, right, operation);
            }
            flagged_kernel::<Decimal128Type>(left, right, |left, right| {
                let (left, scale_overflowed) = scale::<FITS>(left, left_factor);
                let (value, overflowed) = operation(left, right);
                (value, scale_overflowed | overflowed)
            })
        } else if right_factor != 1 {
            if let Some(right) = Self::scale_constant(right, right_factor) {
                return flagged_kernel::<Decimal128Type>(left, &right, operation);
            }
            flagged_kernel::<Decimal128Type>(left, right, |left, right| {
                let (right, scale_overflowed) = scale::<FITS>(right, right_factor);
                let (value, overflowed) = operation(left, right);
                (value, scale_overflowed | overflowed)
            })
        } else {
            flagged_kernel::<Decimal128Type>(left, right, operation)
        }
    }

    /// The factor bringing `operand` to the result's scale, at most 10^38.
    const fn scale_factor(&self, operand: FixedDecimalType) -> i128 {
        10_i128.pow((self.result.scale() - operand.scale()) as u32)
    }

    /// A constant operand scaled for the whole batch, or `None` for a column,
    /// a NULL, or a constant whose scaling overflows, which raises only for a
    /// valid row.
    fn scale_constant(
        operand: &dyn Datum,
        factor: i128,
    ) -> Option<Scalar<Decimal128Array>> {
        let (values, true) = operand.get() else {
            return None;
        };
        let values = values.as_primitive::<Decimal128Type>();
        let value = values.is_valid(0).then(|| values.value(0))?;
        Some(Scalar::new(Decimal128Array::from_value(
            value.checked_mul(factor)?,
            1,
        )))
    }
}

/// `coefficient * factor` and whether it left i128, which the operands' types
/// rule out when `FITS`.
fn scale<const FITS: bool>(coefficient: i128, factor: i128) -> (i128, bool) {
    if FITS {
        (coefficient.wrapping_mul(factor), false)
    } else {
        coefficient.overflowing_mul(factor)
    }
}

impl ScalarUDFImpl for PgDecimalArithmeticUdf {
    fn name(&self) -> &str {
        self.operator.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Ok(self.result.data_type())
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(
        &self,
        arguments: ScalarFunctionArgs,
    ) -> Result<ColumnarValue> {
        // `Signature::exact` admits exactly two operands of the planned types.
        apply(&arguments.args[0], &arguments.args[1], |left, right| {
            let values = self.evaluate(left, right)?;
            // The kernel's values under the result's precision and scale.
            Ok(Arc::new(
                values
                    .as_primitive::<Decimal128Type>()
                    .clone()
                    .with_data_type(self.result.data_type()),
            ))
        })
    }
}
