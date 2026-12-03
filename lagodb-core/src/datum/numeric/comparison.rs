//! PostgreSQL NUMERIC values bound against finite Decimal128 columns.

use pgrx::pg_sys;

use super::layout::NumericValue;
use super::{Decimal128NumericCodec, DecimalCodecError};

/// A PostgreSQL NUMERIC comparison value relative to a finite Decimal128 column.
///
/// Decimal128 storage cannot contain PostgreSQL's special NUMERIC values, but
/// a parameter with the same declared typmod can. Keeping those cases typed
/// lets exact predicate binders simplify comparisons instead of failing after
/// planning accepted the predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decimal128ComparisonValue {
    /// An exactly scaled Decimal128 coefficient.
    Finite(i128),
    /// PostgreSQL numeric negative infinity, below every finite value.
    NegativeInfinity,
    /// PostgreSQL numeric positive infinity, above every finite value.
    PositiveInfinity,
    /// PostgreSQL numeric NaN, above every finite value and positive infinity.
    NaN,
}

impl Decimal128NumericCodec {
    /// Bind any PostgreSQL NUMERIC comparison value against this finite
    /// Decimal128 domain.
    ///
    /// # Safety
    ///
    /// The caller must run on the current PostgreSQL backend thread and pass a
    /// valid, non-NULL NUMERIC datum that remains live for this call.
    pub unsafe fn encode_comparison_datum(
        &self,
        datum: pg_sys::Datum,
    ) -> Result<Decimal128ComparisonValue, DecimalCodecError> {
        // SAFETY: forwarded caller contract.
        unsafe {
            NumericValue::read(datum, |value| match value {
                NumericValue::Finite(value) => self
                    .finite_to_i128(&value)
                    .map(Decimal128ComparisonValue::Finite),
                NumericValue::NegativeInfinity => {
                    Ok(Decimal128ComparisonValue::NegativeInfinity)
                }
                NumericValue::PositiveInfinity => {
                    Ok(Decimal128ComparisonValue::PositiveInfinity)
                }
                NumericValue::NaN => Ok(Decimal128ComparisonValue::NaN),
            })
        }
    }
}
