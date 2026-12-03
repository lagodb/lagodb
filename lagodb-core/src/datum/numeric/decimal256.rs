//! Binary Decimal256 decoding into PostgreSQL numeric values.

use pgrx::pg_sys;

use super::coefficient::{I256_BYTES, Unsigned256};
use super::layout::NumericParts;
use super::{NumericScaledDomain, NumericTarget};

/// Decoder of Arrow `Decimal256(precision, scale)` values into a PostgreSQL
/// NUMERIC of a target typmod.
///
/// Every signed 256-bit coefficient decodes, including one beyond the declared
/// precision: Arrow never validates a decimal precision, and a capped engine
/// result may carry any i256 coefficient. The coefficient is exchanged in
/// Arrow `i256`'s signed big-endian byte form, so this layer stays independent
/// of Arrow.
#[derive(Debug, Clone, Copy)]
pub struct Decimal256NumericCodec {
    scale: u16,
    target: NumericTarget,
}

impl Decimal256NumericCodec {
    /// A codec for a valid Decimal256 shape, `1 <= precision <= 76` and
    /// `0 <= scale <= precision`, into a NUMERIC of `target_typmod` (-1 for
    /// unconstrained numeric).
    #[must_use]
    pub fn new(precision: u8, scale: i8, target_typmod: i32) -> Option<Self> {
        let scale = u8::try_from(scale).ok()?;
        NumericScaledDomain::new(precision, scale)?;
        let scale = u16::from(scale);
        Some(Self {
            scale,
            target: NumericTarget::bind(scale, target_typmod),
        })
    }

    /// Decode one coefficient into the current memory context.
    ///
    /// # Safety
    ///
    /// Must run on a PostgreSQL backend thread with the destination memory
    /// context selected. PostgreSQL's typmod errors unwind to the caller's
    /// enclosing provider/FFI boundary.
    pub unsafe fn decode_datum(
        &self,
        coefficient: [u8; I256_BYTES],
    ) -> pg_sys::Datum {
        let (negative, magnitude) = Unsigned256::from_signed_be_bytes(coefficient);
        let parts = NumericParts::from_magnitude(negative, magnitude, self.scale);
        // SAFETY: an unconstrained target keeps the source display scale, at
        // most 76; PostgreSQL applies any typmod. The caller selected the
        // memory context.
        unsafe {
            match self.target {
                NumericTarget::Unconstrained { dscale } => parts.palloc_datum(dscale),
                NumericTarget::Bounded { typmod, .. }
                | NumericTarget::Rounded { typmod } => {
                    parts.receive(self.scale, typmod)
                }
            }
        }
    }
}
