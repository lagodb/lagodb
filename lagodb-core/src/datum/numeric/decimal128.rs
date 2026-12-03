//! Fixed-scale signed `i128` coefficients and PostgreSQL NUMERIC.

use pgrx::pg_sys;

use super::layout::{FiniteNumeric, NumericParts, NumericValue};
use super::{
    DEC_DIGITS, DecimalCodecError, MAX_DEC_DIGITS, NBASE, NumericTarget,
    numeric_typmod,
};

/// Schema-bound encoder/decoder between fixed-scale signed `i128` values and
/// PostgreSQL `NUMERIC`.
///
/// Encoding reads the NUMERIC in place and decoding builds it directly, with
/// neither a text nor a binary-protocol round trip.
#[derive(Debug, Clone, Copy)]
pub struct Decimal128NumericCodec {
    precision: u32,
    scale: u32,
    /// Largest unscaled magnitude with `precision` digits, `10^precision - 1`.
    max_unscaled: i128,
}

/// A [`Decimal128NumericCodec`]'s coefficients decoded into a NUMERIC of a
/// target typmod, which binding has already resolved: a value that needs no
/// rounding is built with one allocation, and PostgreSQL rounds or rejects
/// any other.
#[derive(Debug, Clone, Copy)]
pub struct Decimal128NumericDecoder {
    scale: u16,
    target: NumericTarget,
}

impl Decimal128NumericCodec {
    /// Builds a codec for `DECIMAL(precision, scale)` as understood by both
    /// Arrow `Decimal128` and PostgreSQL `NUMERIC`.
    ///
    /// Validation rules:
    /// - `1 <= precision <= 38` (Arrow `Decimal128` and PostgreSQL `NUMERIC`
    ///   share this upper bound for lossless `i128` representation).
    /// - `0 <= scale <= precision` (Arrow `Decimal128`'s validity rule;
    ///   `Decimal128Builder::with_precision_and_scale` enforces the same).
    ///
    /// Negative scales are not accepted: Iceberg decimals require
    /// `0 <= scale <= precision`.
    pub fn new(precision: u32, scale: u32) -> Result<Self, DecimalCodecError> {
        if precision == 0 || precision as usize > MAX_DEC_DIGITS {
            return Err(DecimalCodecError::PrecisionOutOfRange { precision });
        }
        if scale > precision {
            return Err(DecimalCodecError::ScaleOutOfRange { precision, scale });
        }
        Ok(Self {
            precision,
            scale,
            max_unscaled: 10_i128.pow(precision) - 1,
        })
    }

    pub fn precision(&self) -> u32 {
        self.precision
    }

    pub fn scale(&self) -> u32 {
        self.scale
    }

    /// PostgreSQL NUMERIC typmod (`numeric_typmod(precision, scale)`)
    /// suitable for `ALTER TABLE ... TYPE NUMERIC(p, s)`.
    pub fn typmod(&self) -> i32 {
        numeric_typmod(self.precision, self.scale as i32)
    }

    /// The display scale of this codec's coefficients; `new` bounds it by 38.
    fn dscale(&self) -> u16 {
        self.scale as u16
    }

    /// A decoder of this codec's coefficients into a NUMERIC of
    /// `target_typmod`, or of unconstrained NUMERIC for -1. Arrow never
    /// validates a decimal precision, so only the target typmod constrains
    /// the decoded value.
    #[must_use]
    pub fn decoder(&self, target_typmod: i32) -> Decimal128NumericDecoder {
        Decimal128NumericDecoder {
            scale: self.dscale(),
            target: NumericTarget::bind(self.dscale(), target_typmod),
        }
    }

    /// Decodes an Avro decimal's signed big-endian two's-complement integer
    /// into the current memory context.
    ///
    /// Avro decimals permit arbitrary-width byte arrays. This codec admits
    /// only values representable by this Decimal128 contract, so redundant
    /// sign-extension is accepted while a wider magnitude is rejected before
    /// reaching PostgreSQL.
    ///
    /// # Safety
    ///
    /// Must run on a PostgreSQL backend thread with the destination memory
    /// context selected.
    pub unsafe fn decode_signed_be_bytes(
        &self,
        bytes: &[u8],
    ) -> Result<pg_sys::Datum, DecimalCodecError> {
        let unscaled = self.signed_be_bytes_to_i128(bytes)?;
        self.check_precision(unscaled)?;
        let parts = NumericParts::from_u128(
            unscaled < 0,
            unscaled.unsigned_abs(),
            self.dscale(),
        );
        // SAFETY: the precision check admits the value at its own scale.
        Ok(unsafe { parts.palloc_datum(self.dscale()) })
    }

    /// Encodes a relation-bound PostgreSQL `NUMERIC` datum as the unscaled
    /// integer of this fixed-scale Decimal128 contract.
    ///
    /// # Safety
    ///
    /// The caller must run on the current PostgreSQL backend thread and pass a
    /// valid, non-NULL `NUMERIC` datum that remains live for this call.
    pub unsafe fn encode_bound_datum(
        &self,
        datum: pg_sys::Datum,
    ) -> Result<i128, DecimalCodecError> {
        // SAFETY: forwarded caller contract.
        unsafe {
            NumericValue::read(datum, |value| {
                match value {
                NumericValue::Finite(value) => self.finite_to_i128(&value),
                NumericValue::NaN
                | NumericValue::PositiveInfinity
                | NumericValue::NegativeInfinity => Err(self.value_out_of_range(
                    "PostgreSQL numeric value is not finite and cannot be represented as Decimal128",
                )),
            }
            })
        }
    }

    fn signed_be_bytes_to_i128(
        &self,
        bytes: &[u8],
    ) -> Result<i128, DecimalCodecError> {
        if bytes.is_empty() {
            return Ok(0);
        }

        let sign = bytes[0] & 0x80 != 0;
        let sign_extension = if sign { 0xFF } else { 0x00 };
        let retained = bytes.len().saturating_sub(std::mem::size_of::<i128>());
        if retained > 0
            && (!bytes[..retained].iter().all(|byte| *byte == sign_extension)
                || (bytes[retained] & 0x80 != 0) != sign)
        {
            return Err(self.value_out_of_range(
                "Avro decimal value cannot be represented as Decimal128",
            ));
        }

        let mut output = [sign_extension; std::mem::size_of::<i128>()];
        let source = &bytes[retained..];
        let output_start = output.len() - source.len();
        output[output_start..].copy_from_slice(source);
        Ok(i128::from_be_bytes(output))
    }

    /// The unscaled coefficient of a finite NUMERIC at this codec's scale.
    pub(super) fn finite_to_i128(
        &self,
        value: &FiniteNumeric<'_>,
    ) -> Result<i128, DecimalCodecError> {
        let ndigits = value.digits().len();
        // Zero has no digits, whatever its display scale.
        if ndigits == 0 {
            return Ok(0);
        }
        let exponent = (i32::from(value.weight()) + 1 - ndigits as i32)
            * i32::from(DEC_DIGITS)
            + self.scale as i32;
        let unscaled = if exponent >= 0 {
            let coefficient = self.accumulate_numeric_digits(value)?;
            let factor = 10_i128.checked_pow(exponent as u32).ok_or_else(|| {
                self.value_out_of_range("numeric value exceeds Decimal128")
            })?;
            coefficient.checked_mul(factor).ok_or_else(|| {
                self.value_out_of_range("numeric value exceeds Decimal128")
            })?
        } else {
            self.accumulate_scaled_numeric_digits(value, -exponent as u32)?
        };

        let unscaled = if value.negative() {
            unscaled.checked_neg().ok_or_else(|| {
                self.value_out_of_range("numeric value exceeds Decimal128")
            })?
        } else {
            unscaled
        };
        self.check_precision(unscaled)?;
        Ok(unscaled)
    }

    /// Rejects an unscaled coefficient with more than `precision` digits,
    /// which is exactly the value `apply_typmod` would reject for this
    /// codec's own typmod.
    fn check_precision(&self, unscaled: i128) -> Result<(), DecimalCodecError> {
        if (-self.max_unscaled..=self.max_unscaled).contains(&unscaled) {
            Ok(())
        } else {
            Err(self.value_out_of_range("numeric value exceeds decimal precision"))
        }
    }

    fn accumulate_numeric_digits(
        &self,
        value: &FiniteNumeric<'_>,
    ) -> Result<i128, DecimalCodecError> {
        value.digits().try_fold(0i128, |coefficient, digit| {
            coefficient
                .checked_mul(i128::from(NBASE))
                .and_then(|value| value.checked_add(i128::from(digit)))
                .ok_or_else(|| {
                    self.value_out_of_range("numeric value exceeds Decimal128")
                })
        })
    }

    /// Accumulates `digits / 10^decimal_places` without first materializing
    /// the wider base-10000 coefficient. PostgreSQL preserves trailing
    /// fractional groups according to dscale, so that intermediate
    /// coefficient can exceed i128 even when the schema-scaled result fits.
    fn accumulate_scaled_numeric_digits(
        &self,
        value: &FiniteNumeric<'_>,
        decimal_places: u32,
    ) -> Result<i128, DecimalCodecError> {
        let digits = value.digits();
        let group_places = decimal_places / u32::from(DEC_DIGITS);
        let digit_places = decimal_places % u32::from(DEC_DIGITS);
        let retained = digits
            .len()
            .checked_sub(group_places as usize)
            .filter(|retained| *retained != 0)
            .ok_or_else(|| {
                self.value_out_of_range(
                    "numeric value has more fractional digits than the decimal scale",
                )
            })?;

        let mut coefficient = 0i128;
        for (index, digit) in digits.enumerate() {
            let digit = i128::from(digit);
            if index >= retained {
                if digit != 0 {
                    return Err(self.value_out_of_range(
                        "numeric value has more fractional digits than the decimal scale",
                    ));
                }
                continue;
            }

            let (radix, digit) = if index + 1 == retained && digit_places != 0 {
                let divisor = 10_i128.pow(digit_places);
                if digit % divisor != 0 {
                    return Err(self.value_out_of_range(
                        "numeric value has more fractional digits than the decimal scale",
                    ));
                }
                (i128::from(NBASE) / divisor, digit / divisor)
            } else {
                (i128::from(NBASE), digit)
            };
            coefficient = coefficient
                .checked_mul(radix)
                .and_then(|value| value.checked_add(digit))
                .ok_or_else(|| {
                    self.value_out_of_range("numeric value exceeds Decimal128")
                })?;
        }
        Ok(coefficient)
    }

    fn value_out_of_range(&self, message: &'static str) -> DecimalCodecError {
        DecimalCodecError::ValueOutOfRange {
            precision: self.precision,
            scale: self.scale,
            message,
        }
    }
}

impl Decimal128NumericDecoder {
    /// Decode an unscaled coefficient into the current memory context.
    ///
    /// # Safety
    ///
    /// Must run on a PostgreSQL backend thread with the destination memory
    /// context selected. PostgreSQL's typmod errors unwind to the caller's
    /// enclosing provider/FFI boundary.
    #[inline]
    pub unsafe fn decode(&self, unscaled: i128) -> pg_sys::Datum {
        let magnitude = unscaled.unsigned_abs();
        let parts = NumericParts::from_u128(unscaled < 0, magnitude, self.scale);
        // SAFETY: a direct build keeps every source digit at a display scale
        // of at least the source scale; any other target goes through
        // PostgreSQL. The caller selected the memory context.
        unsafe {
            match self.target {
                NumericTarget::Unconstrained { dscale } => parts.palloc_datum(dscale),
                NumericTarget::Bounded { dscale, limit, .. }
                    if magnitude <= limit =>
                {
                    parts.palloc_datum(dscale)
                }
                NumericTarget::Bounded { typmod, .. }
                | NumericTarget::Rounded { typmod } => {
                    parts.receive(self.scale, typmod)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codec_rejects_invalid_decimal128_scale() {
        // Public codec API: scale must satisfy `scale <= precision`, which
        // matches Arrow `Decimal128Builder::with_precision_and_scale`.
        assert!(matches!(
            Decimal128NumericCodec::new(5, 6),
            Err(DecimalCodecError::ScaleOutOfRange {
                precision: 5,
                scale: 6
            })
        ));
        // scale > MAX_DEC_DIGITS implies scale > precision; covered.
        assert!(matches!(
            Decimal128NumericCodec::new(38, 39),
            Err(DecimalCodecError::ScaleOutOfRange {
                precision: 38,
                scale: 39
            })
        ));
    }

    #[test]
    fn codec_validates_precision() {
        assert!(Decimal128NumericCodec::new(38, 9).is_ok());
        assert!(Decimal128NumericCodec::new(38, 38).is_ok());
        assert!(Decimal128NumericCodec::new(1, 0).is_ok());
        assert!(matches!(
            Decimal128NumericCodec::new(0, 0),
            Err(DecimalCodecError::PrecisionOutOfRange { precision: 0 })
        ));
        assert!(matches!(
            Decimal128NumericCodec::new(40, 0),
            Err(DecimalCodecError::PrecisionOutOfRange { precision: 40 })
        ));
    }

    #[test]
    fn numeric_scaling_avoids_wider_intermediate_coefficient() {
        let codec = Decimal128NumericCodec::new(38, 18).unwrap();
        let digits = [
            1234u16, 5678, 9012, 3456, 7890, 1234, 5678, 9012, 3456, 7800,
        ];
        // A long-header NUMERIC payload: sign/dscale, weight, digits.
        let mut payload = Vec::with_capacity(4 + digits.len() * 2);
        payload.extend_from_slice(&18u16.to_ne_bytes());
        payload.extend_from_slice(&4i16.to_ne_bytes());
        for digit in digits {
            payload.extend_from_slice(&digit.to_ne_bytes());
        }

        let NumericValue::Finite(value) = NumericValue::parse(&payload) else {
            panic!("a positive long-header payload is finite");
        };
        assert_eq!(
            codec.finite_to_i128(&value).unwrap(),
            12_345_678_901_234_567_890_123_456_789_012_345_678i128
        );
    }
}
