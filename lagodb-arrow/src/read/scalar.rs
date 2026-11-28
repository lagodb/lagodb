//! Shared leaf read codecs and null checks used by both scalar/container
//! readers (`reader.rs`) and flat 1D array readers (`list.rs`).

use std::ffi::c_char;
use std::rc::Rc;

use arrow_array::Array;
use lagodb_core::datum::{DatumConversionError, PgTextIo, PgType};
use pgrx::{IntoDatum, pg_sys};

use crate::error::{ArrowConversionError, ArrowConversionResult};

#[inline]
pub(super) unsafe fn is_null_unchecked(array: &impl Array, row_idx: usize) -> bool {
    array
        .nulls()
        .is_some_and(|nulls| !unsafe { nulls.inner().value_unchecked(row_idx) })
}

/// Bound JSON/JSONB text validator that reuses a column-scoped `PgTextIo`
/// buffer and cached PostgreSQL input function (`json_in` or `jsonb_in`)
/// without per-value `CString` allocation.
#[derive(Clone)]
pub(super) struct ValidatedJsonInput {
    oid: pg_sys::Oid,
    io: Rc<PgTextIo>,
}

impl ValidatedJsonInput {
    pub(super) fn bind(oid: pg_sys::Oid) -> Self {
        Self {
            oid,
            io: Rc::new(PgTextIo::bind(PgType::new(oid, -1))),
        }
    }

    /// Reject interior NUL bytes before delegating to PostgreSQL's cached JSON
    /// input function in the active row memory context.
    ///
    /// # Safety
    /// PostgreSQL must be active on the current thread with the destination
    /// memory context selected.
    #[inline]
    pub(super) unsafe fn decode(
        &self,
        text: &str,
    ) -> ArrowConversionResult<pg_sys::Datum> {
        if text.as_bytes().contains(&0) {
            return Err(
                DatumConversionError::InvalidInput { target: self.oid }.into()
            );
        }
        Ok(unsafe { self.io.input(text) })
    }
}

/// Copy already-validated, NUL-free JSON text directly into a PostgreSQL
/// `json` varlena.
///
/// # Safety
/// `text` must already be valid JSON without interior NUL bytes, and the
/// destination PostgreSQL memory context must be active.
#[inline]
pub(super) unsafe fn copy_prevalidated_json_text(
    text: &str,
) -> ArrowConversionResult<pg_sys::Datum> {
    let len = i32::try_from(text.len()).map_err(|_| {
        ArrowConversionError::data_exception(
            "JSON text is too large for PostgreSQL varlena input",
        )
    })?;
    let text_ptr = unsafe {
        pg_sys::cstring_to_text_with_len(text.as_ptr() as *const c_char, len)
    };
    Ok(pg_sys::Datum::from(text_ptr))
}

#[inline]
pub(super) unsafe fn bytea_datum_from_slice(
    bytes: &[u8],
    target_oid: pg_sys::Oid,
) -> ArrowConversionResult<pg_sys::Datum> {
    bytes.into_datum().ok_or_else(|| {
        DatumConversionError::InvalidInput { target: target_oid }.into()
    })
}
