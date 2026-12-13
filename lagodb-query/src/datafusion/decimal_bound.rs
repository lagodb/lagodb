//! A fixed decimal operand compared with a NUMERIC bound of another type.
//!
//! PostgreSQL compares two NUMERIC values exactly (`cmp_numerics`), whatever
//! their scales. A bound outside the operand's type is placed in the domain
//! of the operand's values ([`FixedDecimalType::value_domain`]), whose
//! coefficients all fit the operand's width. A value between two domain
//! values is rounded in the direction that keeps the ordering (`<` and `>=`
//! up, `<=` and `>` down) and decides equality outright; a value outside the
//! domain decides the comparison for every non-NULL operand. A bound known
//! when the plan is compiled is placed once into a literal; a bound the
//! engine computes is placed by [`PgDecimalBoundUdf`] when it runs.

use std::sync::Arc;

use arrow_array::{Array, BooleanArray, new_empty_array};
use arrow_buffer::{BooleanBuffer, i256};
use arrow_schema::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::physical_expr_common::datum::apply_cmp;
use lagodb_core::datum::{NumericRounding, NumericScaledValue};

use crate::plan::{ComparisonKind, FixedDecimalType};

/// How `operand <kind> bound` reads once the bound is placed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PlacedBound {
    /// The comparison holds exactly when `operand <kind> coefficient` does,
    /// for this coefficient of the operand's type.
    Coefficient(i256),
    /// Every non-NULL operand satisfies the comparison, or none does.
    Fixed(bool),
}

/// The placement of bounds compared by `kind` with operands of one type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct DecimalBoundPlacement {
    kind: ComparisonKind,
    operand_type: FixedDecimalType,
}

impl DecimalBoundPlacement {
    pub(super) const fn new(
        kind: ComparisonKind,
        operand_type: FixedDecimalType,
    ) -> Self {
        Self { kind, operand_type }
    }

    /// The direction a bound between two domain values rounds to.
    pub(super) const fn rounding(self) -> NumericRounding {
        match self.kind {
            ComparisonKind::Less | ComparisonKind::GreaterEqual => {
                NumericRounding::Ceiling
            }
            ComparisonKind::LessEqual
            | ComparisonKind::Greater
            | ComparisonKind::Equal
            | ComparisonKind::NotEqual => NumericRounding::Floor,
        }
    }

    /// Read a bound placed in the operand's value domain with
    /// [`Self::rounding`].
    pub(super) fn place(self, bound: NumericScaledValue) -> PlacedBound {
        match bound {
            NumericScaledValue::Finite { coefficient, exact }
                if exact
                    || !matches!(
                        self.kind,
                        ComparisonKind::Equal | ComparisonKind::NotEqual
                    ) =>
            {
                PlacedBound::Coefficient(i256::from_be_bytes(coefficient))
            }
            // No operand value equals a value between two domain values.
            NumericScaledValue::Finite { .. } => {
                PlacedBound::Fixed(self.kind == ComparisonKind::NotEqual)
            }
            NumericScaledValue::Above => PlacedBound::Fixed(matches!(
                self.kind,
                ComparisonKind::NotEqual
                    | ComparisonKind::Less
                    | ComparisonKind::LessEqual
            )),
            NumericScaledValue::Below => PlacedBound::Fixed(matches!(
                self.kind,
                ComparisonKind::NotEqual
                    | ComparisonKind::Greater
                    | ComparisonKind::GreaterEqual
            )),
        }
    }

    /// Place an engine value `coefficient * 10^-scale`.
    fn place_scaled(self, coefficient: i256, scale: i8) -> Result<PlacedBound> {
        let scale = u8::try_from(scale).map_err(|_| {
            DataFusionError::Internal(format!(
                "a NUMERIC bound has the negative scale {scale}"
            ))
        })?;
        let bound = self.operand_type.value_domain().bind_scaled(
            coefficient.to_be_bytes(),
            scale,
            self.rounding(),
        );
        Ok(self.place(bound))
    }
}

/// A literal of `decimal_type` with a coefficient of its width, which its
/// declared and value domains both keep.
pub(super) fn decimal_scalar(
    coefficient: Option<i256>,
    decimal_type: FixedDecimalType,
) -> ScalarValue {
    let precision = decimal_type.precision();
    let scale = decimal_type.arrow_scale();
    if decimal_type.is_decimal256() {
        return ScalarValue::Decimal256(coefficient, precision, scale);
    }
    let coefficient = coefficient.map(|coefficient| {
        coefficient
            .to_i128()
            .expect("a Decimal128 domain keeps its coefficients within i128")
    });
    ScalarValue::Decimal128(coefficient, precision, scale)
}

/// `operand <kind> bound` for a fixed decimal operand and a NUMERIC bound the
/// engine computes, of another fixed type. The bound is a scalar subquery's
/// value: one value for every row, placed once per batch.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct PgDecimalBoundUdf {
    placement: DecimalBoundPlacement,
    signature: Signature,
}

impl PgDecimalBoundUdf {
    const NAME: &str = "pg_numeric_bound_comparison";

    pub(super) fn udf(
        kind: ComparisonKind,
        operand_type: FixedDecimalType,
    ) -> ScalarUDF {
        ScalarUDF::from(Self {
            placement: DecimalBoundPlacement::new(kind, operand_type),
            signature: Signature::any(2, Volatility::Immutable),
        })
    }

    /// The comparison and the operand type, as the parallel codec carries
    /// them.
    pub(super) fn codec_payload(udf: &ScalarUDF) -> Option<[u8; 3]> {
        let placement = udf.inner().downcast_ref::<Self>()?.placement;
        Some([
            placement.kind.wire_id(),
            placement.operand_type.precision(),
            placement.operand_type.scale(),
        ])
    }

    pub(super) fn from_codec_payload(
        name: &str,
        payload: &[u8],
    ) -> Option<ScalarUDF> {
        let &[kind, precision, scale] = payload else {
            return None;
        };
        if name != Self::NAME {
            return None;
        }
        Some(Self::udf(
            ComparisonKind::from_wire_id(kind)?,
            FixedDecimalType::new(precision, scale)?,
        ))
    }

    fn operator(&self) -> Operator {
        match self.placement.kind {
            ComparisonKind::Equal => Operator::Eq,
            ComparisonKind::NotEqual => Operator::NotEq,
            ComparisonKind::Less => Operator::Lt,
            ComparisonKind::LessEqual => Operator::LtEq,
            ComparisonKind::Greater => Operator::Gt,
            ComparisonKind::GreaterEqual => Operator::GtEq,
        }
    }

    /// Every row compared with one bound: placed once, then compared by
    /// Arrow's kernel against a literal of the operand's type.
    fn compare_scalar(
        &self,
        operand: &ColumnarValue,
        bound: &ScalarValue,
    ) -> Result<ColumnarValue> {
        let Some((coefficient, scale)) = decimal_parts(bound)? else {
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)));
        };
        match self.placement.place_scaled(coefficient, scale)? {
            PlacedBound::Coefficient(coefficient) => {
                let literal =
                    decimal_scalar(Some(coefficient), self.placement.operand_type);
                apply_cmp(self.operator(), operand, &ColumnarValue::Scalar(literal))
            }
            PlacedBound::Fixed(matches) => Ok(match operand {
                ColumnarValue::Scalar(value) => ColumnarValue::Scalar(
                    ScalarValue::Boolean((!value.is_null()).then_some(matches)),
                ),
                ColumnarValue::Array(values) => {
                    let result = if matches {
                        BooleanBuffer::new_set(values.len())
                    } else {
                        BooleanBuffer::new_unset(values.len())
                    };
                    ColumnarValue::Array(Arc::new(BooleanArray::new(
                        result,
                        values.logical_nulls(),
                    )))
                }
            }),
        }
    }
}

/// The coefficient and scale of a fixed decimal value, or `None` for NULL.
fn decimal_parts(value: &ScalarValue) -> Result<Option<(i256, i8)>> {
    match value {
        ScalarValue::Decimal128(coefficient, _, scale) => {
            Ok(coefficient.map(|coefficient| (i256::from_i128(coefficient), *scale)))
        }
        ScalarValue::Decimal256(coefficient, _, scale) => {
            Ok(coefficient.map(|coefficient| (coefficient, *scale)))
        }
        value => Err(DataFusionError::Internal(format!(
            "a NUMERIC bound comparison received {}",
            value.data_type(),
        ))),
    }
}

impl ScalarUDFImpl for PgDecimalBoundUdf {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(
        &self,
        arguments: ScalarFunctionArgs,
    ) -> Result<ColumnarValue> {
        match arguments.args.as_slice() {
            [operand, ColumnarValue::Scalar(bound)] => {
                self.compare_scalar(operand, bound)
            }
            // An optimizer projection broadcasts the one value to every row.
            [_, ColumnarValue::Array(bounds)] if bounds.is_empty() => {
                Ok(ColumnarValue::Array(new_empty_array(&DataType::Boolean)))
            }
            [operand, ColumnarValue::Array(bounds)] => {
                self.compare_scalar(operand, &ScalarValue::try_from_array(bounds, 0)?)
            }
            _ => Err(DataFusionError::Internal(
                "a NUMERIC bound comparison takes an operand and a bound".to_owned(),
            )),
        }
    }
}
