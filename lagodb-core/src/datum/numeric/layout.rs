//! PostgreSQL's NUMERIC storage layout (`numeric.c`).
//!
//! The layout is PostgreSQL's on-disk format, which pg_upgrade keeps stable;
//! its definitions are identical in PostgreSQL 15 through 18. `numeric.c`
//! keeps them private, so this module is the only place that builds or reads
//! a NUMERIC directly: values are built in canonical form with one
//! allocation, and read in place from packed or aligned datums.

use std::ptr;

use pgrx::pg_sys;

use super::coefficient::Unsigned256;
use super::{DEC_DIGITS, NBASE};
use crate::datum::PackedDetoastedVarlena;

unsafe extern "C-unwind" {
    #[link_name = "numeric_recv"]
    fn pg_numeric_recv(fcinfo: pg_sys::FunctionCallInfo) -> pg_sys::Datum;
}

/// Decimal digits of the largest `i256` magnitude, 2^255. Arrow never
/// validates a decimal precision, so an engine result may use all of them.
const I256_DEC_DIGITS: usize = 77;
/// NBASE digits of any `i128` or `i256` coefficient. Groups align to the
/// decimal point, so both the integer and the fractional part may end in a
/// partial group: 38 digits at scale 1 need 10 integer groups and 1
/// fractional group.
const MAX_NDIGITS: usize = I256_DEC_DIGITS / DEC_DIGITS as usize + 2;
/// Bytes of the `numeric_recv` external form of any coefficient: ndigits,
/// weight, sign and dscale, then the digits.
const MAX_WIRE_BYTES: usize = 4 * size_of::<u16>() + MAX_NDIGITS * size_of::<i16>();

const VARHDRSZ: usize = pg_sys::VARHDRSZ as usize;
/// `NUMERIC_HDRSZ_SHORT`: the varlena header and one header word.
const SHORT_HEADER_LEN: usize = VARHDRSZ + size_of::<u16>();
/// `NUMERIC_HDRSZ`: the varlena header, sign/dscale and weight.
const LONG_HEADER_LEN: usize = VARHDRSZ + size_of::<u16>() + size_of::<i16>();

const NUMERIC_SIGN_MASK: u16 = 0xC000;
const NUMERIC_POS: u16 = 0x0000;
const NUMERIC_NEG: u16 = 0x4000;
const NUMERIC_SHORT: u16 = 0x8000;
const NUMERIC_SPECIAL: u16 = 0xC000;
const NUMERIC_NAN: u16 = 0xC000;
/// Set in negative infinity's header, clear in positive infinity's.
const NUMERIC_INF_SIGN_MASK: u16 = 0x2000;
const NUMERIC_SHORT_SIGN_MASK: u16 = 0x2000;
const NUMERIC_SHORT_DSCALE_MASK: u16 = 0x1F80;
const NUMERIC_SHORT_DSCALE_SHIFT: u16 = 7;
const NUMERIC_SHORT_DSCALE_MAX: u16 =
    NUMERIC_SHORT_DSCALE_MASK >> NUMERIC_SHORT_DSCALE_SHIFT;
const NUMERIC_SHORT_WEIGHT_SIGN_MASK: u16 = 0x0040;
const NUMERIC_SHORT_WEIGHT_MASK: u16 = 0x003F;
const NUMERIC_SHORT_WEIGHT_MAX: i16 = NUMERIC_SHORT_WEIGHT_MASK as i16;
const NUMERIC_SHORT_WEIGHT_MIN: i16 = -(NUMERIC_SHORT_WEIGHT_MASK as i16 + 1);
const NUMERIC_DSCALE_MASK: u16 = 0x3FFF;

/// The unsigned magnitude of a fixed-point coefficient, which
/// [`NumericParts`] splits into NBASE digits.
pub(super) trait NumericMagnitude {
    fn is_zero(&self) -> bool;

    /// Divide in place by `divisor`, at most `NBASE`, returning the remainder.
    fn div_rem(&mut self, divisor: u16) -> u16;
}

impl NumericMagnitude for u64 {
    #[inline]
    fn is_zero(&self) -> bool {
        *self == 0
    }

    #[inline]
    fn div_rem(&mut self, divisor: u16) -> u16 {
        let divisor = u64::from(divisor);
        let remainder = *self % divisor;
        *self /= divisor;
        // The remainder is below the u16 divisor.
        remainder as u16
    }
}

impl NumericMagnitude for u128 {
    #[inline]
    fn is_zero(&self) -> bool {
        *self == 0
    }

    #[inline]
    fn div_rem(&mut self, divisor: u16) -> u16 {
        let divisor = u128::from(divisor);
        let remainder = *self % divisor;
        *self /= divisor;
        // The remainder is below the u16 divisor.
        remainder as u16
    }
}

impl NumericMagnitude for Unsigned256 {
    fn is_zero(&self) -> bool {
        Self::is_zero(*self)
    }

    fn div_rem(&mut self, divisor: u16) -> u16 {
        // The remainder is below the u16 divisor.
        Self::div_rem(self, u64::from(divisor)) as u16
    }
}

/// A finite NUMERIC in the canonical form `make_result` stores: no leading
/// or trailing zero NBASE digits, and zero as a positive value of weight 0
/// without digits.
pub(super) struct NumericParts {
    negative: bool,
    /// The first digit represents `digit * NBASE^weight`.
    weight: i16,
    ndigits: usize,
    /// The last `ndigits` slots hold the digits, most significant first.
    digits: [i16; MAX_NDIGITS],
}

impl NumericParts {
    /// `±magnitude * 10^(-scale)` of a Decimal128 coefficient. A coefficient
    /// that fits 64 bits, such as every one of at most 18 digits, is split
    /// with 64-bit divisions.
    #[inline]
    pub(super) fn from_u128(negative: bool, magnitude: u128, scale: u16) -> Self {
        match u64::try_from(magnitude) {
            Ok(magnitude) => Self::from_magnitude(negative, magnitude, scale),
            Err(_) => Self::from_magnitude(negative, magnitude, scale),
        }
    }

    /// `±magnitude * 10^(-scale)`, for a `scale` of at most 76.
    ///
    /// Like `numeric.c`'s `int64_to_numericvar`, one pass of divisions by
    /// NBASE yields the digits, least significant first, and their count
    /// gives the weight.
    #[inline]
    pub(super) fn from_magnitude(
        negative: bool,
        mut magnitude: impl NumericMagnitude,
        scale: u16,
    ) -> Self {
        let mut parts = Self {
            negative: false,
            weight: 0,
            ndigits: 0,
            digits: [0; MAX_NDIGITS],
        };
        if magnitude.is_zero() {
            return parts;
        }

        // Groups align to the decimal point, so when `scale` is not a
        // multiple of DEC_DIGITS the lowest group holds the leftover
        // fractional digits, padded with zeros on the right.
        let mut groups = 0;
        let padding = scale % DEC_DIGITS;
        if padding != 0 {
            let digit = match padding {
                1 => magnitude.div_rem(10) * 1_000,
                2 => magnitude.div_rem(100) * 100,
                _ => magnitude.div_rem(1_000) * 10,
            };
            parts.push_more_significant(digit);
            groups = 1;
        }
        // The loop stops at the most significant nonzero group, so no
        // leading zero digit is produced.
        while !magnitude.is_zero() {
            parts.push_more_significant(magnitude.div_rem(NBASE));
            groups += 1;
        }

        parts.negative = negative;
        // At most MAX_NDIGITS groups and a scale of at most 76 keep the
        // weight within -20..=20.
        parts.weight = (groups - 1 - i32::from(scale.div_ceil(DEC_DIGITS))) as i16;
        parts
    }

    /// Prepend the next more significant digit. Zero digits below the first
    /// nonzero one are trailing zeros, which the canonical form drops; the
    /// weight still counts them.
    #[inline]
    fn push_more_significant(&mut self, digit: u16) {
        if digit != 0 || self.ndigits != 0 {
            self.ndigits += 1;
            // A digit is below NBASE.
            self.digits[MAX_NDIGITS - self.ndigits] = digit as i16;
        }
    }

    /// The digits, most significant first.
    #[inline]
    fn digits(&self) -> &[i16] {
        &self.digits[MAX_NDIGITS - self.ndigits..]
    }

    /// Allocate this value in the current memory context with display scale
    /// `dscale`, laid out as `make_result` lays it out: a 4-byte varlena
    /// header, then the short header when `NUMERIC_CAN_BE_SHORT` holds and
    /// the long one otherwise.
    ///
    /// # Safety
    ///
    /// Must run on a PostgreSQL backend thread. `dscale` must cover every
    /// fractional digit of this value and be at most `NUMERIC_DSCALE_MAX`.
    #[inline]
    pub(super) unsafe fn palloc_datum(&self, dscale: u16) -> pg_sys::Datum {
        let digits = self.digits();
        let short = dscale <= NUMERIC_SHORT_DSCALE_MAX
            && (NUMERIC_SHORT_WEIGHT_MIN..=NUMERIC_SHORT_WEIGHT_MAX)
                .contains(&self.weight);
        let header_len = if short {
            SHORT_HEADER_LEN
        } else {
            LONG_HEADER_LEN
        };
        let len = header_len + size_of_val(digits);
        // SAFETY: palloc returns MAXALIGN'd memory of `len` bytes. Every
        // write below stays within it at its field's natural alignment.
        unsafe {
            let pointer = pg_sys::palloc(len).cast::<u8>();
            pg_sys::SET_VARSIZE_4B!(pointer.cast::<pg_sys::varlena>(), len as i32)
                .get();
            let header = pointer.add(VARHDRSZ).cast::<u16>();
            if short {
                let sign = if self.negative {
                    NUMERIC_SHORT | NUMERIC_SHORT_SIGN_MASK
                } else {
                    NUMERIC_SHORT
                };
                let weight_sign = if self.weight < 0 {
                    NUMERIC_SHORT_WEIGHT_SIGN_MASK
                } else {
                    0
                };
                header.write(
                    sign | (dscale << NUMERIC_SHORT_DSCALE_SHIFT)
                        | weight_sign
                        | (self.weight as u16 & NUMERIC_SHORT_WEIGHT_MASK),
                );
            } else {
                let sign = if self.negative {
                    NUMERIC_NEG
                } else {
                    NUMERIC_POS
                };
                header.write(sign | (dscale & NUMERIC_DSCALE_MASK));
                header.add(1).cast::<i16>().write(self.weight);
            }
            ptr::copy_nonoverlapping(
                digits.as_ptr(),
                pointer.add(header_len).cast::<i16>(),
                digits.len(),
            );
            pg_sys::Datum::from(pointer)
        }
    }

    /// Build this value, displayed at `dscale`, through `numeric_recv`, whose
    /// `apply_typmod` rounds it to `typmod` and reports PostgreSQL's
    /// overflow error. Only a typmod that rounds or rejects the value needs
    /// this path.
    ///
    /// # Safety
    ///
    /// Must run on a PostgreSQL backend thread with the destination memory
    /// context selected. `dscale` must be at most `NUMERIC_DSCALE_MAX`. PG
    /// errors unwind to the caller's enclosing provider/FFI boundary.
    #[cold]
    #[inline(never)]
    pub(super) unsafe fn receive(&self, dscale: u16, typmod: i32) -> pg_sys::Datum {
        let digits = self.digits();
        let sign = if self.negative {
            NUMERIC_NEG
        } else {
            NUMERIC_POS
        };
        // `numeric_send` order: four big-endian header fields, then digits.
        let fields = [digits.len() as u16, self.weight as u16, sign, dscale];
        let mut wire = [0u8; MAX_WIRE_BYTES];
        let len = size_of_val(&fields) + size_of_val(digits);
        for (bytes, value) in wire.as_chunks_mut::<2>().0.iter_mut().zip(
            fields
                .into_iter()
                .chain(digits.iter().map(|digit| *digit as u16)),
        ) {
            *bytes = value.to_be_bytes();
        }
        let mut string_info = pg_sys::StringInfoData {
            data: wire.as_mut_ptr().cast(),
            len: len as i32,
            maxlen: len as i32,
            cursor: 0,
        };
        // SAFETY: numeric_recv reads this live StringInfo and needs no
        // FmgrInfo. PG builds the call frame on the stack and returns a
        // non-NULL Numeric in the current memory context.
        unsafe {
            pg_sys::DirectFunctionCall3Coll(
                Some(pg_numeric_recv),
                pg_sys::InvalidOid,
                pg_sys::Datum::from(&mut string_info as *mut _),
                pg_sys::Datum::from(pg_sys::InvalidOid),
                pg_sys::Datum::from(typmod),
            )
        }
    }
}

/// A NUMERIC read in place from a packed or aligned datum.
pub(super) enum NumericValue<'a> {
    Finite(FiniteNumeric<'a>),
    NaN,
    PositiveInfinity,
    NegativeInfinity,
}

/// The fields of a finite NUMERIC, borrowing its digits.
pub(super) struct FiniteNumeric<'a> {
    negative: bool,
    weight: i16,
    dscale: u16,
    /// Native-endian NBASE digits, most significant first. A packed datum
    /// has a 1-byte varlena header, so they are read without alignment.
    digits: &'a [[u8; 2]],
}

impl NumericValue<'_> {
    /// Read the NUMERIC `datum` in place for `read`. An inline value,
    /// including a short-header one from a heap tuple, is read without a
    /// copy; only compressed or external storage is detoasted.
    ///
    /// # Safety
    ///
    /// Must run on a PostgreSQL backend thread with a valid, non-NULL NUMERIC
    /// datum that remains live for this call.
    pub(super) unsafe fn read<R>(
        datum: pg_sys::Datum,
        read: impl FnOnce(NumericValue<'_>) -> R,
    ) -> R {
        // SAFETY: forwarded caller contract.
        let packed = unsafe { PackedDetoastedVarlena::from_datum(datum) };
        read(NumericValue::parse(packed.bytes()))
    }

    /// Interpret a NUMERIC payload, the bytes after its varlena header, with
    /// `numeric.c`'s `NUMERIC_SIGN`, `NUMERIC_DSCALE` and `NUMERIC_WEIGHT`.
    pub(super) fn parse(payload: &[u8]) -> NumericValue<'_> {
        let (fields, _) = payload.as_chunks::<2>();
        let header = u16::from_ne_bytes(fields[0]);
        if header & NUMERIC_SHORT == 0 {
            return NumericValue::Finite(FiniteNumeric {
                negative: header & NUMERIC_SIGN_MASK == NUMERIC_NEG,
                weight: i16::from_ne_bytes(fields[1]),
                dscale: header & NUMERIC_DSCALE_MASK,
                digits: &fields[2..],
            });
        }
        if header & NUMERIC_SIGN_MASK == NUMERIC_SPECIAL {
            return if header == NUMERIC_NAN {
                NumericValue::NaN
            } else if header & NUMERIC_INF_SIGN_MASK != 0 {
                NumericValue::NegativeInfinity
            } else {
                NumericValue::PositiveInfinity
            };
        }
        let weight = (header & NUMERIC_SHORT_WEIGHT_MASK) as i16;
        NumericValue::Finite(FiniteNumeric {
            negative: header & NUMERIC_SHORT_SIGN_MASK != 0,
            weight: if header & NUMERIC_SHORT_WEIGHT_SIGN_MASK != 0 {
                weight | !(NUMERIC_SHORT_WEIGHT_MASK as i16)
            } else {
                weight
            },
            dscale: (header & NUMERIC_SHORT_DSCALE_MASK)
                >> NUMERIC_SHORT_DSCALE_SHIFT,
            digits: &fields[1..],
        })
    }
}

impl<'a> FiniteNumeric<'a> {
    /// Whether every digit is zero; `numeric.c` stores zero with none.
    pub(super) fn is_zero(&self) -> bool {
        self.digits
            .iter()
            .all(|digit| u16::from_ne_bytes(*digit) == 0)
    }

    #[inline]
    pub(super) fn negative(&self) -> bool {
        self.negative
    }

    #[inline]
    pub(super) fn weight(&self) -> i16 {
        self.weight
    }

    #[inline]
    pub(super) fn dscale(&self) -> u16 {
        self.dscale
    }

    /// The NBASE digits, most significant first.
    #[inline]
    pub(super) fn digits(&self) -> impl ExactSizeIterator<Item = u16> + 'a {
        let digits: &'a [[u8; 2]] = self.digits;
        digits.iter().map(|digit| u16::from_ne_bytes(*digit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reconstructs the unscaled coefficient at `scale` implied by the
    /// parts, independent of the encoder, so failures isolate which side is
    /// wrong.
    fn reconstruct_unscaled(parts: &NumericParts, scale: u16) -> i128 {
        if parts.ndigits == 0 {
            return 0;
        }
        let mut value: i128 = 0;
        for &digit in parts.digits() {
            value = value * i128::from(NBASE) + i128::from(digit);
        }
        // The last digit represents NBASE^(weight - ndigits + 1).
        let last_exponent = (i32::from(parts.weight) + 1 - parts.ndigits as i32)
            * i32::from(DEC_DIGITS);
        let exponent = last_exponent + i32::from(scale);
        if exponent >= 0 {
            value *= 10i128.pow(exponent as u32);
        } else {
            value /= 10i128.pow((-exponent) as u32);
        }
        if parts.negative { -value } else { value }
    }

    fn parts(unscaled: i128, scale: u16) -> NumericParts {
        NumericParts::from_u128(unscaled < 0, unscaled.unsigned_abs(), scale)
    }

    #[test]
    fn zero_is_canonical() {
        let parts = parts(0, 4);
        assert_eq!(parts.ndigits, 0);
        assert_eq!(parts.weight, 0);
        assert!(!parts.negative);
    }

    #[test]
    fn positive_with_fraction_round_trips() {
        // 12345.6789 with scale=4 -> unscaled 123456789
        let parts = parts(123_456_789, 4);
        assert!(!parts.negative);
        assert_eq!(reconstruct_unscaled(&parts, 4), 123_456_789);
    }

    #[test]
    fn negative_round_trips() {
        let parts = parts(-123_456_789, 4);
        assert!(parts.negative);
        assert_eq!(reconstruct_unscaled(&parts, 4), -123_456_789);
    }

    #[test]
    fn integer_value_round_trips() {
        // 100, scale 0 -> unscaled 100
        assert_eq!(reconstruct_unscaled(&parts(100, 0), 0), 100);
    }

    #[test]
    fn small_fraction_round_trips() {
        // 0.0001 with scale=4 -> unscaled 1
        let parts = parts(1, 4);
        assert!(!parts.negative);
        assert_eq!(reconstruct_unscaled(&parts, 4), 1);
    }

    #[test]
    fn i128_min_does_not_panic() {
        // i128::MIN is the classic abs() overflow trap; codec uses
        // unsigned magnitude so this must succeed.
        assert!(parts(i128::MIN, 0).negative);
    }
}
