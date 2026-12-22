//! Arrow-independent C-ABI descriptor for caller-owned advisory vectorized row
//! filters (e.g. dynamic join hash-table membership checks).
//!
//! Because an upstream query operator always enforces exact semantics, a
//! provider may evaluate these filters early (Parquet `RowFilter`), pre-widening
//! on contiguously decoded batches, or bypass them when non-selective or when a
//! column is absent in an older schema-evolved file.
//!
//! The descriptor slice (`columns`, `input_schema`, and the `TableScanRowFilter`
//! array itself) is borrowed only for the synchronous `open_stream` callback,
//! which imports them once. Each filter's opaque `context` stays valid at a
//! stable address until the returned Arrow C Stream's `release` callback
//! completes, matching [`super::TableScanStreamRequest::evolving_predicate`].
//! A provider only passes it to `evaluate`, one call at a time on the backend
//! thread, because the engine may update the state behind it during a call.

use std::ffi::c_void;

use super::{AbiSlice, CallbackErrorReport};

/// Flag indicating post-decode filtering still reduces work for downstream
/// operators even if early late materialization cannot skip payload decoding.
pub const ROW_FILTER_KEEP_POST_FILTER: u32 = 1 << 0;

/// Synchronous cross-DSO batch filter callback.
///
/// `input_array` points to an initialized `FFI_ArrowArray` (a `StructArray`
/// matching the columns listed in [`TableScanRowFilter::columns`]). The
/// callback always takes ownership of and releases `input_array` before
/// returning, even on failure. On [`super::CALLBACK_OK`] it writes an
/// initialized Boolean `FFI_ArrowArray` into `output_array`; on
/// [`super::CALLBACK_FAILED`] it populates `error` and leaves `output_array`
/// empty.
pub type EvaluateTableScanRowFilter = unsafe extern "C-unwind" fn(
    context: *mut c_void,
    input_array: *mut c_void,
    output_array: *mut c_void,
    error: *mut CallbackErrorReport,
) -> u32;

/// Borrowed C-ABI descriptor of one stream-lifetime vectorized row filter.
///
/// Column indices are positions in the scan's projected output schema so both
/// serial and parallel worker streams share the same coordinate space.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct TableScanRowFilter<'a> {
    pub context: *mut c_void,
    /// Output-schema column positions in `input_schema` field order.
    pub columns: AbiSlice<'a, usize>,
    /// Opaque pointer to an immutable `FFI_ArrowSchema` describing the
    /// `StructArray` layout expected by `evaluate`.
    pub input_schema: *const c_void,
    pub flags: u32,
    pub evaluate: EvaluateTableScanRowFilter,
}

impl TableScanRowFilter<'_> {
    #[inline]
    #[must_use]
    pub const fn keep_post_filter(&self) -> bool {
        (self.flags & ROW_FILTER_KEEP_POST_FILTER) != 0
    }
}
