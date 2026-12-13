//! PostgreSQL NUMERIC values bound to fixed-point domains of up to 76 digits.
//!
//! This is the PostgreSQL side of a fixed-width decimal engine value: the
//! coefficient is exchanged as a signed big-endian 256-bit integer, so the
//! core layer stays independent of Arrow. A domain bounds its coefficients
//! either by its declared precision or by a signed integer width, the values
//! an engine column of that width can hold whatever precision it declares.

use pgrx::pg_sys;

use super::coefficient::{I256_BYTES, Unsigned256};
use super::layout::{FiniteNumeric, NumericValue};
use super::{DEC_DIGITS, NBASE, numeric_precision_scale};

/// A finite `NUMERIC(precision, scale)` domain whose coefficients fit a
/// signed 256-bit integer.
///
/// The coefficients are those below `10^precision` in magnitude, or with
/// [`Self::with_coefficient_width`] every integer of a signed width.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NumericScaledDomain {
    precision: u8,
    scale: u8,
    width: Option<NumericCoefficientWidth>,
}

/// A signed two's-complement coefficient width.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NumericCoefficientWidth {
    I128,
    I256,
}

impl NumericCoefficientWidth {
    const fn bits(self) -> u32 {
        match self {
            Self::I128 => 128,
            Self::I256 => 256,
        }
    }
}

/// Direction that selects a domain value for a value between two of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumericRounding {
    Floor,
    Ceiling,
}

/// One PostgreSQL NUMERIC value placed in a [`NumericScaledDomain`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumericScaledValue {
    /// The rounded coefficient as signed big-endian two's-complement bytes.
    /// `exact` is false when the value lies strictly between two domain
    /// values.
    Finite {
        coefficient: [u8; I256_BYTES],
        exact: bool,
    },
    /// Below every domain value: negative infinity, or a finite value whose
    /// rounded magnitude needs more than the domain precision.
    Below,
    /// Above every domain value: positive infinity, NaN (which PostgreSQL
    /// orders above every other value), or a finite value too large for the
    /// domain precision.
    Above,
}

/// A finite magnitude scaled to a domain, before its sign is applied.
enum ScaledMagnitude {
    Fits { magnitude: Unsigned256, exact: bool },
    TooLarge,
}

impl FiniteNumeric<'_> {
    /// Scale the absolute value by `10^scale`, truncating toward zero.
    fn scaled_magnitude(&self, scale: u8, limit: Unsigned256) -> ScaledMagnitude {
        let mut magnitude = Unsigned256::ZERO;
        let mut exact = true;
        // Decimal exponent of the last retained group in the coefficient.
        let mut trailing = 0i32;
        let weight = i32::from(self.weight());
        for (index, group) in self.digits().enumerate() {
            let group = u64::from(group);
            let exponent =
                (weight - index as i32) * i32::from(DEC_DIGITS) + i32::from(scale);
            if exponent <= -i32::from(DEC_DIGITS) {
                exact &= group == 0;
                continue;
            }
            let (multiplier, retained) = if exponent < 0 {
                let divisor = 10_u64.pow(exponent.unsigned_abs());
                exact &= group % divisor == 0;
                (u64::from(NBASE) / divisor, group / divisor)
            } else {
                (u64::from(NBASE), group)
            };
            match magnitude.checked_mul_add(multiplier, retained) {
                Some(next) if next < limit => magnitude = next,
                _ => return ScaledMagnitude::TooLarge,
            }
            trailing = exponent.max(0);
        }
        for _ in 0..trailing {
            match magnitude.checked_mul_add(10, 0) {
                Some(next) if next < limit => magnitude = next,
                _ => return ScaledMagnitude::TooLarge,
            }
        }
        ScaledMagnitude::Fits { magnitude, exact }
    }
}

impl NumericScaledDomain {
    /// Largest decimal precision of a signed 256-bit coefficient
    /// (10^76 < 2^255), matching Arrow `Decimal256`.
    pub const MAX_PRECISION: u8 = 76;

    #[must_use]
    pub const fn new(precision: u8, scale: u8) -> Option<Self> {
        if precision == 0 || precision > Self::MAX_PRECISION || scale > precision {
            None
        } else {
            Some(Self {
                precision,
                scale,
                width: None,
            })
        }
    }

    /// This domain with every coefficient of a signed `width` integer, at the
    /// same scale. An engine computing in that width holds such coefficients
    /// without validating the declared precision.
    #[must_use]
    pub const fn with_coefficient_width(
        self,
        width: NumericCoefficientWidth,
    ) -> Self {
        Self {
            width: Some(width),
            ..self
        }
    }

    /// The fixed decimal holding every value of a `numeric(p, s)` column.
    /// PostgreSQL keeps `p - s` integer digits and a display scale of
    /// `max(s, 0)` (`numeric.c` `apply_typmod`): a negative scale stores
    /// multiples of `10^-s` as `(p - s, 0)`, and a scale above the precision
    /// stores values below `10^(p - s)` within `(s, s)`. Both domains are the
    /// narrowest supersets of PostgreSQL's value set. `None` for an unbounded
    /// typmod or a domain beyond 76 digits.
    #[must_use]
    pub fn for_typmod(typmod: i32) -> Option<Self> {
        let typmod = numeric_precision_scale(typmod)?;
        let (precision, scale) = match u32::try_from(typmod.scale) {
            Ok(scale) => (typmod.precision.max(scale), scale),
            Err(_) => (
                typmod.precision.checked_add(typmod.scale.unsigned_abs())?,
                0,
            ),
        };
        Self::new(u8::try_from(precision).ok()?, u8::try_from(scale).ok()?)
    }

    #[inline]
    pub const fn precision(self) -> u8 {
        self.precision
    }

    #[inline]
    pub const fn scale(self) -> u8 {
        self.scale
    }

    /// The narrowest domain holding a finite NUMERIC value exactly at its own
    /// display scale. PostgreSQL arithmetic derives result scales from these
    /// display scales, so a constant keeps its written trailing zeros. `None`
    /// for NaN, an infinity, or a value needing more than 76 digits.
    ///
    /// # Safety
    ///
    /// Must run on a PostgreSQL backend thread with a valid, non-NULL NUMERIC
    /// datum that remains live for this call.
    #[must_use]
    pub unsafe fn of_datum(datum: pg_sys::Datum) -> Option<Self> {
        // SAFETY: forwarded caller contract.
        unsafe {
            NumericValue::read(datum, |value| {
                let NumericValue::Finite(value) = value else {
                    return None;
                };
                let scale = u8::try_from(value.dscale())
                    .ok()
                    .filter(|scale| *scale <= Self::MAX_PRECISION)?;
                let ScaledMagnitude::Fits { magnitude, exact } = value
                    .scaled_magnitude(
                        scale,
                        Unsigned256::pow10(u32::from(Self::MAX_PRECISION)),
                    )
                else {
                    return None;
                };
                // PostgreSQL rounds every NUMERIC to its display scale.
                debug_assert!(exact);
                let digits = if magnitude.is_zero() {
                    1
                } else {
                    u8::try_from(magnitude.decimal_digit_count()).ok()?
                };
                Self::new(digits.max(scale), scale)
            })
        }
    }

    /// Place a NUMERIC value in this domain, rounding a value between two
    /// domain values in the requested direction.
    ///
    /// # Safety
    ///
    /// Must run on a PostgreSQL backend thread with a valid, non-NULL NUMERIC
    /// datum that remains live for this call.
    pub unsafe fn bind_datum(
        self,
        datum: pg_sys::Datum,
        rounding: NumericRounding,
    ) -> NumericScaledValue {
        // SAFETY: forwarded caller contract.
        unsafe { NumericValue::read(datum, |value| self.bind(value, rounding)) }
    }

    /// Place the fixed-point value `coefficient * 10^-scale`, the
    /// coefficient as signed big-endian two's-complement bytes, in this
    /// domain, rounding as [`Self::bind_datum`] does. An engine computes its
    /// NUMERIC values in this form.
    #[must_use]
    pub fn bind_scaled(
        self,
        coefficient: [u8; I256_BYTES],
        scale: u8,
        rounding: NumericRounding,
    ) -> NumericScaledValue {
        let (negative, mut magnitude) =
            Unsigned256::from_signed_be_bytes(coefficient);
        // A finer scale truncates toward zero, as `scaled_magnitude` does.
        let mut exact = true;
        for _ in self.scale..scale {
            exact &= magnitude.div_rem(10) == 0;
        }
        let limit = self.magnitude_limit(negative);
        let mut fits = magnitude < limit;
        for _ in scale..self.scale {
            match magnitude.checked_mul_add(10, 0) {
                Some(next) if fits && next < limit => magnitude = next,
                _ => fits = false,
            }
        }
        let scaled = if fits {
            ScaledMagnitude::Fits { magnitude, exact }
        } else {
            ScaledMagnitude::TooLarge
        };
        self.place(negative, scaled, rounding)
    }

    fn bind(
        self,
        value: NumericValue<'_>,
        rounding: NumericRounding,
    ) -> NumericScaledValue {
        let value = match value {
            NumericValue::Finite(value) => value,
            NumericValue::PositiveInfinity | NumericValue::NaN => {
                return NumericScaledValue::Above;
            }
            NumericValue::NegativeInfinity => return NumericScaledValue::Below,
        };
        let negative = value.negative();
        let scaled =
            value.scaled_magnitude(self.scale, self.magnitude_limit(negative));
        self.place(negative, scaled, rounding)
    }

    /// Round a magnitude already at this domain's scale in the requested
    /// direction, and sign it, or place it outside the domain.
    fn place(
        self,
        negative: bool,
        scaled: ScaledMagnitude,
        rounding: NumericRounding,
    ) -> NumericScaledValue {
        let outside = if negative {
            NumericScaledValue::Below
        } else {
            NumericScaledValue::Above
        };
        let limit = self.magnitude_limit(negative);
        let ScaledMagnitude::Fits {
            mut magnitude,
            exact,
        } = scaled
        else {
            return outside;
        };
        let away_from_zero = match rounding {
            NumericRounding::Floor => negative,
            NumericRounding::Ceiling => !negative,
        };
        if !exact && away_from_zero {
            match magnitude.checked_mul_add(1, 1) {
                Some(next) if next < limit => magnitude = next,
                _ => return outside,
            }
        }
        NumericScaledValue::Finite {
            coefficient: magnitude.to_signed_be_bytes(negative),
            exact,
        }
    }

    /// The exclusive bound of a coefficient magnitude with this sign: a
    /// two's-complement width holds one more negative magnitude.
    fn magnitude_limit(self, negative: bool) -> Unsigned256 {
        let Some(width) = self.width else {
            return Unsigned256::pow10(u32::from(self.precision));
        };
        let limit = Unsigned256::pow2(width.bits() - 1);
        if negative {
            limit
                .checked_mul_add(1, 1)
                .expect("2^255 + 1 fits 256 bits")
        } else {
            limit
        }
    }
}
