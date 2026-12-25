//! Shared leaf read codecs and null checks used by both scalar/container
//! readers (`reader.rs`) and flat 1D array readers (`list.rs`).

use std::ffi::c_char;
use std::rc::Rc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, LargeStringArray, StringArray, StringViewArray};
use arrow_schema::DataType;
use lagodb_core::datum::{DatumConversionError, PgTextIo, PgType};
use pgrx::{IntoDatum, pg_sys};

use crate::error::{ArrowConversionError, ArrowConversionResult};

#[inline]
pub(super) unsafe fn is_null_unchecked(array: &impl Array, row_idx: usize) -> bool {
    array
        .nulls()
        .is_some_and(|nulls| !unsafe { nulls.inner().value_unchecked(row_idx) })
}

/// A string column in any of Arrow's string layouts.
pub(super) enum StringColumn {
    Utf8(StringArray),
    LargeUtf8(LargeStringArray),
    Utf8View(StringViewArray),
}

impl StringColumn {
    /// Whether the read bindings of string values accept `data_type`.
    pub(super) const fn supports(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    }

    /// `array` must have one of the types [`Self::supports`] accepts.
    pub(super) fn bind(array: &dyn Array) -> Self {
        match array.data_type() {
            DataType::LargeUtf8 => Self::LargeUtf8(array.as_string::<i64>().clone()),
            DataType::Utf8View => Self::Utf8View(array.as_string_view().clone()),
            _ => Self::Utf8(array.as_string::<i32>().clone()),
        }
    }

    /// The value of `row`, or `None` when it is NULL.
    ///
    /// # Safety
    /// `row` must be within the array.
    #[inline]
    pub(super) unsafe fn get_unchecked(&self, row: usize) -> Option<&str> {
        macro_rules! value {
            ($array:expr) => {
                (!unsafe { is_null_unchecked($array, row) })
                    .then(|| unsafe { $array.value_unchecked(row) })
            };
        }
        match self {
            Self::Utf8(array) => value!(array),
            Self::LargeUtf8(array) => value!(array),
            Self::Utf8View(array) => value!(array),
        }
    }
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
            return Err(DatumConversionError::invalid_input(self.oid).into());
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
    bytes
        .into_datum()
        .ok_or_else(|| DatumConversionError::invalid_input(target_oid).into())
}
