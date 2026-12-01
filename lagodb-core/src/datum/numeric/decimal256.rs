//! Binary Decimal256 decoding into PostgreSQL numeric values.

use pgrx::pg_sys;

use super::coefficient::{I256_BYTES, Unsigned256};
use super::{
    MAX_WIRE_BYTES, NUMERIC_NEG, NUMERIC_POS, NumericExternal, NumericScaledDomain,
    receive_numeric_wire_datum,
};

/// Decoder of Arrow `Decimal256(precision, scale)` values into PostgreSQL
/// NUMERIC.
///
/// Every signed 256-bit coefficient decodes, including one beyond the declared
/// precision: Arrow never validates a decimal precision, and a capped engine
/// result may carry any i256 coefficient. The coefficient is exchanged in
/// Arrow `i256`'s signed big-endian byte form, so this layer stays independent
/// of Arrow.
#[derive(Debug, Clone, Copy)]
pub struct Decimal256NumericCodec {
    scale: u8,
}

impl Decimal256NumericCodec {
    /// A codec for a valid Decimal256 shape: `1 <= precision <= 76` and
    /// `0 <= scale <= precision`.
    #[must_use]
    pub fn new(precision: u8, scale: i8) -> Option<Self> {
        let scale = u8::try_from(scale).ok()?;
        NumericScaledDomain::new(precision, scale).map(|_| Self { scale })
    }

    /// Decode one coefficient into the current memory context, with `scale`
    /// as its display scale, constrained by `target_typmod` (-1 for
    /// unconstrained numeric) through `numeric_recv`'s `apply_typmod`.
    ///
    /// # Safety
    /// The same backend, memory-context and error-boundary requirements as
    /// `Decimal128NumericCodec::decode_datum_with_typmod` apply.
    pub unsafe fn decode_datum_with_typmod(
        &self,
        coefficient: [u8; I256_BYTES],
        target_typmod: i32,
    ) -> pg_sys::Datum {
        let (negative, magnitude) = Unsigned256::from_signed_be_bytes(coefficient);
        let sign = if negative { NUMERIC_NEG } else { NUMERIC_POS };
        let external =
            NumericExternal::from_magnitude(magnitude, sign, u16::from(self.scale));
        let mut wire = [0u8; MAX_WIRE_BYTES];
        let len = external.wire_byte_len();
        external.write_be_bytes(&mut wire[..len]);
        // SAFETY: the wire is one complete numeric_recv value, and a scale of
        // at most 76 is below PostgreSQL's dscale limit.
        unsafe { receive_numeric_wire_datum(&mut wire[..len], target_typmod) }
    }
}
