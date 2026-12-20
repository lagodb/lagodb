//! NUMERIC typmod encoding/decoding and the codecs between fixed-point
//! coefficients and PostgreSQL NUMERIC values, which `layout` builds and
//! reads directly.

mod coefficient;
mod comparison;
mod decimal128;
mod decimal256;
mod float;
mod layout;
mod scaled;

use pgrx::pg_sys;

pub use comparison::Decimal128ComparisonValue;
pub use decimal128::{Decimal128NumericCodec, Decimal128NumericDecoder};
pub use decimal256::Decimal256NumericCodec;
pub use float::numeric_from_float;
pub use scaled::{
    NumericCoefficientWidth, NumericRounding, NumericScaledDomain, NumericScaledValue,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NumericTypmod {
    pub precision: u32,
    pub scale: i32,
}

/// Encodes precision and scale into a PostgreSQL NUMERIC type modifier.
///
/// PostgreSQL stores scale as an 11-bit signed value.
pub fn numeric_typmod(precision: u32, scale: i32) -> i32 {
    (((precision as i32) << 16) | (scale & 0x7FF)) + pg_sys::VARHDRSZ
}

/// Decodes precision and scale from a PostgreSQL NUMERIC type modifier.
///
/// Returns `None` if the typmod is not a valid numeric typmod. PostgreSQL
/// supports negative NUMERIC scales, so the scale is sign-extended from the
/// lower 11 bits.
pub fn numeric_precision_scale(typmod: i32) -> Option<NumericTypmod> {
    if typmod < pg_sys::VARHDRSZ {
        return None;
    }

    let adjusted = typmod - pg_sys::VARHDRSZ;
    let precision = ((adjusted >> 16) & 0xFFFF) as u32;
    let scale = ((adjusted & 0x7FF) ^ 1024) - 1024;
    Some(NumericTypmod { precision, scale })
}

/// Whether the NUMERIC `datum` is a finite value other than zero, which a
/// division by it never rejects.
///
/// # Safety
///
/// Must run on a PostgreSQL backend thread with a valid, non-NULL NUMERIC
/// datum that remains live for this call.
pub unsafe fn numeric_is_nonzero_finite(datum: pg_sys::Datum) -> bool {
    // SAFETY: forwarded caller contract.
    unsafe {
        layout::NumericValue::read(datum, |value| match value {
            layout::NumericValue::Finite(value) => !value.is_zero(),
            _ => false,
        })
    }
}

/// `numeric.c` packs four decimal digits per base-10000 digit.
const DEC_DIGITS: u16 = 4;
const NBASE: u16 = 10_000;

/// Decimal128 columns can hold up to 38 decimal digits.
const MAX_DEC_DIGITS: usize = 38;

/// Errors raised by [`Decimal128NumericCodec`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DecimalCodecError {
    #[error(
        "decimal precision {precision} is not valid for Decimal128: must be 1..={MAX_DEC_DIGITS}"
    )]
    PrecisionOutOfRange { precision: u32 },

    #[error(
        "decimal scale {scale} is not valid for Decimal128(precision={precision}): \
         scale must satisfy 0 <= scale <= precision <= {MAX_DEC_DIGITS}"
    )]
    ScaleOutOfRange { precision: u32, scale: u32 },

    /// The value does not fit the codec's `(precision, scale)` contract.
    /// The codec detects this itself; PostgreSQL ERRORs are never mapped here.
    #[error(
        "Decimal128 value out of range for NUMERIC({precision}, {scale}): {message}"
    )]
    ValueOutOfRange {
        precision: u32,
        scale: u32,
        message: &'static str,
    },
}

/// How a fixed-scale coefficient becomes a NUMERIC of a target typmod,
/// decided once per column as PostgreSQL's `numeric()` decides per value
/// (`numeric.c`): a typmod whose scale keeps every source digit needs no
/// rounding, only `apply_typmod`'s range check, while a smaller scale
/// rounds.
#[derive(Debug, Clone, Copy)]
enum NumericTarget {
    /// Unconstrained NUMERIC keeps the source display scale.
    Unconstrained { dscale: u16 },
    /// The typmod's scale is at least the source scale: a value keeps its
    /// digits, displayed at that scale, and fits when its coefficient
    /// magnitude is at most `limit`. PostgreSQL reports a value beyond it.
    Bounded {
        dscale: u16,
        limit: u128,
        typmod: i32,
    },
    /// The typmod's scale is below the source scale: PostgreSQL rounds.
    Rounded { typmod: i32 },
}

impl NumericTarget {
    /// The target `typmod` (-1 for unconstrained NUMERIC) of coefficients
    /// at `scale`.
    fn bind(scale: u16, typmod: i32) -> Self {
        let Some(target) = numeric_precision_scale(typmod) else {
            return Self::Unconstrained { dscale: scale };
        };
        let Some(dscale) = u16::try_from(target.scale)
            .ok()
            .filter(|dscale| *dscale >= scale)
        else {
            return Self::Rounded { typmod };
        };
        // `apply_typmod` admits |value| < 10^(precision - target scale), so
        // a coefficient at the source scale fits below
        // 10^(precision - target scale + source scale). Every i128
        // magnitude is below 10^39.
        let exponent =
            i64::from(target.precision) - i64::from(dscale) + i64::from(scale);
        let limit = match u32::try_from(exponent) {
            Ok(exponent) if exponent > 0 => 10_u128
                .checked_pow(exponent)
                .map_or(u128::MAX, |bound| bound - 1),
            _ => 0,
        };
        Self::Bounded {
            dscale,
            limit,
            typmod,
        }
    }
}
