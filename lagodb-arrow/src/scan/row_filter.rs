//! Typed Arrow C Data Interface wrapper for stream-lifetime row filters and
//! shared 64-bit bitmap selection-density observation.

use std::ffi::c_void;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow_array::ffi::{FFI_ArrowArray, from_ffi_and_data_type};
use arrow_array::{Array, BooleanArray, RecordBatch, StructArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::ffi::FFI_ArrowSchema;
use arrow_schema::{DataType, Schema, SchemaRef};
use lagodb_core::diag::PgReportError;
use lagodb_core::runtime_api::{
    CALLBACK_FAILED, CALLBACK_OK, CallbackErrorReport, EvaluateTableScanRowFilter,
    TableScanRowFilter,
};
use pgrx::prelude::PgSqlErrorCode;

/// Selector density threshold matching `parquet::arrow::arrow_reader::RowSelectionPolicy::default()`.
const SPARSE_SELECTOR_RUN_LEN_THRESHOLD: u64 = 32;

/// Provider-facing handle to one engine-owned vectorized row filter.
///
/// Intentionally neither `Clone`, `Send`, nor `Sync`: the handle carries a
/// non-owning pointer to engine-owned callback state that is valid only on the
/// owning PostgreSQL backend thread until the enclosing Arrow C Stream's
/// `release` callback completes. Trusted provider adapters own the `unsafe`
/// proof when binding this handle into a stream-scoped reader and invoking
/// [`Self::evaluate`].
pub struct ScanRowFilter {
    columns: Box<[usize]>,
    expected_schema: SchemaRef,
    keep_post_filter: bool,
    context: *mut c_void,
    evaluate: EvaluateTableScanRowFilter,
}

impl ScanRowFilter {
    /// Import the borrowed C-ABI descriptors once during synchronous
    /// `open_stream`.
    ///
    /// # Safety
    ///
    /// Each entry's `input_schema` must point to an initialized
    /// `FFI_ArrowSchema` for this call, and its `context` must remain live at a
    /// stable address until the returned stream's Arrow `release` callback
    /// completes.
    pub(super) unsafe fn import_all(
        raw_filters: &[TableScanRowFilter<'_>],
    ) -> Result<Vec<Self>, PgReportError> {
        let mut imported = Vec::with_capacity(raw_filters.len());
        for raw in raw_filters {
            let columns: Box<[usize]> = raw.columns.as_slice().into();
            let ffi_schema = unsafe { &*raw.input_schema.cast::<FFI_ArrowSchema>() };
            let schema = Schema::try_from(ffi_schema).map_err(|error| {
                PgReportError::from_message(
                    PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                    format!(
                        "table scan row filter received invalid Arrow schema: {error}"
                    ),
                )
            })?;
            imported.push(Self {
                columns,
                expected_schema: Arc::new(schema),
                keep_post_filter: raw.keep_post_filter(),
                context: raw.context,
                evaluate: raw.evaluate,
            });
        }
        Ok(imported)
    }

    /// Output-schema column positions referenced by this filter, in
    /// [`Self::expected_schema`] order.
    #[inline]
    pub fn columns(&self) -> &[usize] {
        &self.columns
    }

    /// Arrow schema expected by [`Self::evaluate`].
    #[inline]
    pub fn expected_schema(&self) -> &SchemaRef {
        &self.expected_schema
    }

    /// True when post-decode filtering still benefits downstream operators.
    #[inline]
    pub const fn keep_post_filter(&self) -> bool {
        self.keep_post_filter
    }

    /// Evaluate this filter against a `RecordBatch` whose column count and
    /// Arrow `DataType`s match [`Self::expected_schema`].
    ///
    /// # Safety
    ///
    /// The caller must guarantee:
    /// - this call executes on the owning PostgreSQL backend thread, and no
    ///   other call of this filter is in progress: the engine may update the
    ///   state behind `context` during a call;
    /// - the `TableScanStream` that imported this filter via `open_stream` has
    ///   not yet been dropped or released, so the engine's callback `context`
    ///   is still live.
    pub unsafe fn evaluate(
        &self,
        batch: &RecordBatch,
    ) -> Result<BooleanArray, PgReportError> {
        if !Arc::ptr_eq(batch.schema_ref(), &self.expected_schema) {
            let expected_fields = self.expected_schema.fields();
            let actual_fields = batch.schema_ref().fields();
            if actual_fields.len() != expected_fields.len()
                || actual_fields.iter().zip(expected_fields.iter()).any(
                    |(actual, expected)| actual.data_type() != expected.data_type(),
                )
            {
                return Err(PgReportError::from_message(
                    PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                    "table scan row filter input batch does not match its expected Arrow schema",
                ));
            }
        }

        let mut input =
            FFI_ArrowArray::new(&StructArray::from(batch.clone()).to_data());
        let mut output = FFI_ArrowArray::empty();
        let mut error = CallbackErrorReport::default();
        // SAFETY: `context` stays live until stream release; `input` was
        // validated above to match `expected_schema`'s physical layout;
        // `output` is a valid stack slot and the callee unconditionally takes
        // ownership of `input`.
        let status = unsafe {
            (self.evaluate)(
                self.context,
                (&mut input as *mut FFI_ArrowArray).cast(),
                (&mut output as *mut FFI_ArrowArray).cast(),
                &mut error,
            )
        };
        match status {
            CALLBACK_OK => {
                let data = unsafe { from_ffi_and_data_type(output, DataType::Boolean) }
                    .map_err(|err| {
                        PgReportError::from_message(
                            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                            format!(
                                "table scan row filter returned invalid Boolean array: {err}"
                            ),
                        )
                    })?;
                Ok(BooleanArray::from(data))
            }
            CALLBACK_FAILED => {
                Err(unsafe { error.to_error("table scan row filter") })
            }
            other => Err(PgReportError::from_message(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("table scan row filter returned unknown status {other}"),
            )),
        }
    }
}

/// Where an advisory row filter runs for the row groups after its probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowFilterPlacement {
    /// Keep the filter as an early Parquet `RowFilter`: its selection skips
    /// payload decoding through `parquet-rs` `Selectors`.
    KeepEarly,
    /// Evaluate the filter on decoded batches before widening and output.
    PostDecode,
    /// Skip the filter; it removes too few rows to pay for its evaluation.
    Bypass,
}

/// Summary of a boolean filter mask's selection density across one row group.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct RowGroupSelectionStats {
    total_rows: u64,
    selected_rows: u64,
    run_count: u64,
}

impl RowGroupSelectionStats {
    /// True when the observed mask eliminates more than half of rows, making
    /// pre-transform batch filtering worthwhile before Decimal widening or a
    /// downstream pipeline barrier.
    #[inline]
    const fn is_selective(self) -> bool {
        self.total_rows > 0 && self.selected_rows.saturating_mul(2) < self.total_rows
    }

    /// True when the observed mask skips the majority of rows with contiguous
    /// run lengths wide enough for `parquet-rs` `Selectors` to avoid decoding
    /// unselected payload rows.
    #[inline]
    const fn is_sparse_selectors(self) -> bool {
        if self.total_rows == 0 {
            return false;
        }
        if self.selected_rows == 0 {
            return true;
        }
        self.is_selective()
            && (self.total_rows / self.run_count) >= SPARSE_SELECTOR_RUN_LEN_THRESHOLD
    }

    /// Placement for the remaining row groups, or `None` when the probe
    /// observed no rows (for example, an earlier filter rejected them all).
    const fn placement(self) -> Option<RowFilterPlacement> {
        if self.total_rows == 0 {
            None
        } else if self.is_sparse_selectors() {
            Some(RowFilterPlacement::KeepEarly)
        } else if self.is_selective() {
            Some(RowFilterPlacement::PostDecode)
        } else {
            Some(RowFilterPlacement::Bypass)
        }
    }
}

/// Lock-free 64-bit bitmap observer shared by Iceberg and Parquet connector
/// readers to measure early-filter selection density across one probe row group.
///
/// Observations must arrive in row order from one serial reader; the atomics
/// only satisfy the `Send + Sync` bounds of the readers' predicate traits and
/// do not make concurrent observation consistent.
pub struct SelectionDensityObserver {
    probing: AtomicBool,
    total_rows: AtomicU64,
    selected_rows: AtomicU64,
    transitions: AtomicU64,
    has_prev: AtomicBool,
    prev_bit: AtomicBool,
}

impl Default for SelectionDensityObserver {
    fn default() -> Self {
        Self::new()
    }
}

impl SelectionDensityObserver {
    pub const fn new() -> Self {
        Self {
            probing: AtomicBool::new(false),
            total_rows: AtomicU64::new(0),
            selected_rows: AtomicU64::new(0),
            transitions: AtomicU64::new(0),
            has_prev: AtomicBool::new(false),
            prev_bit: AtomicBool::new(false),
        }
    }

    /// Clear any previous counts and enable observation for the upcoming probe
    /// row group.
    pub fn begin_probe(&self) {
        self.total_rows.store(0, Ordering::Relaxed);
        self.selected_rows.store(0, Ordering::Relaxed);
        self.transitions.store(0, Ordering::Relaxed);
        self.has_prev.store(false, Ordering::Relaxed);
        self.prev_bit.store(false, Ordering::Relaxed);
        self.probing.store(true, Ordering::Relaxed);
    }

    /// Observe one evaluated boolean predicate mask using 64-bit word ops when
    /// a probe row group is active.
    pub fn observe_mask(&self, mask: &BooleanArray) {
        if !self.probing.load(Ordering::Relaxed) {
            return;
        }
        let len = mask.len();
        if len == 0 {
            return;
        }
        let effective: BooleanBuffer = match mask.nulls() {
            Some(nulls) if mask.null_count() > 0 => mask.values() & nulls.inner(),
            _ => mask.values().clone(),
        };

        let mut selected = 0_u64;
        let mut transitions = 0_u64;
        let mut has_prev = self.has_prev.load(Ordering::Relaxed);
        let mut prev_bit = u64::from(self.prev_bit.load(Ordering::Relaxed));

        let chunks = effective.bit_chunks();
        for word in chunks.iter() {
            selected += u64::from(word.count_ones());
            if has_prev && (word & 1) != prev_bit {
                transitions += 1;
            }
            transitions +=
                u64::from(((word ^ (word >> 1)) & !(1_u64 << 63)).count_ones());
            has_prev = true;
            prev_bit = word >> 63;
        }

        let rem_len = chunks.remainder_len();
        if rem_len > 0 {
            let rem = chunks.remainder_bits();
            selected += u64::from(rem.count_ones());
            if has_prev && (rem & 1) != prev_bit {
                transitions += 1;
            }
            if rem_len > 1 {
                let pair_mask = (1_u64 << (rem_len - 1)) - 1;
                transitions +=
                    u64::from(((rem ^ (rem >> 1)) & pair_mask).count_ones());
            }
            has_prev = true;
            prev_bit = (rem >> (rem_len - 1)) & 1;
        }

        self.total_rows.fetch_add(len as u64, Ordering::Relaxed);
        self.selected_rows.fetch_add(selected, Ordering::Relaxed);
        self.transitions.fetch_add(transitions, Ordering::Relaxed);
        self.has_prev.store(has_prev, Ordering::Relaxed);
        self.prev_bit.store(prev_bit != 0, Ordering::Relaxed);
    }

    /// Disable observation, reset counters, and decide where the filter runs
    /// for the remaining row groups (`None` when the probe saw no rows).
    pub fn finish_probe(&self) -> Option<RowFilterPlacement> {
        self.take_stats().placement()
    }

    fn take_stats(&self) -> RowGroupSelectionStats {
        self.probing.store(false, Ordering::Relaxed);
        let total_rows = self.total_rows.swap(0, Ordering::Relaxed);
        let selected_rows = self.selected_rows.swap(0, Ordering::Relaxed);
        let transitions = self.transitions.swap(0, Ordering::Relaxed);
        self.has_prev.store(false, Ordering::Relaxed);
        self.prev_bit.store(false, Ordering::Relaxed);
        RowGroupSelectionStats {
            total_rows,
            selected_rows,
            run_count: if total_rows == 0 {
                0
            } else {
                transitions.saturating_add(1)
            },
        }
    }
}
