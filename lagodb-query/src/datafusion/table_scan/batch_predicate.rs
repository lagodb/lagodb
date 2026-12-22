//! Stream-lifetime vectorized batch predicate exported across the table-scan
//! C-ABI for Parquet late materialization.
//!
//! Each [`BatchPredicateSlot`] binds one DataFusion `PhysicalExpr` (such as a
//! `HashTableLookupExpr` or `InListExpr` from a completed `HashJoinExec`) to
//! the minimal projected columns it references, remapping its column indices
//! once at stream open so per-batch evaluation performs zero expression
//! rewriting and zero data-buffer copies across the Arrow C Data Interface.

use std::ffi::c_void;
use std::ptr;
use std::result::Result as StdResult;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::ffi::{FFI_ArrowArray, from_ffi_and_data_type};
use arrow_array::{Array, RecordBatch, StructArray};
use arrow_schema::ffi::FFI_ArrowSchema;
use arrow_schema::{DataType, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder,
};
use lagodb_core::diag::PgReportError;
use lagodb_core::runtime_api::{
    AbiSlice, CallbackErrorReport, ROW_FILTER_KEEP_POST_FILTER, TableScanRowFilter,
};
use pgrx::prelude::PgSqlErrorCode;

use super::key_filter::KeyRangeFilter;
use crate::datafusion::error::QueryExecutionError;

/// Lock-free metric handles updated once per evaluated batch inside a
/// provider-side dynamic row-filter callback.
///
/// Kept separate from the engine-outer `dynamic_filter_{input,output}_rows`
/// counters because provider-side row filters may run across multiple narrowed
/// stages, mix with static post-decode filtering, or be bypassed by adaptive
/// placement. `evaluated_rows` counts cumulative row evaluations across
/// callbacks; `pruned_rows` counts disjoint rows eliminated by narrowed
/// callbacks.
#[derive(Clone)]
pub(in crate::datafusion) struct RowFilterCounters {
    evaluated_rows: Count,
    pruned_rows: Count,
    /// The scan's metrics, which gain `build_key_bitmaps` only once a filter
    /// tests a bitmap of the join's published build keys.
    scan_metrics: ExecutionPlanMetricsSet,
}

impl RowFilterCounters {
    pub(in crate::datafusion) fn new(
        evaluated_rows: Count,
        pruned_rows: Count,
        scan_metrics: ExecutionPlanMetricsSet,
    ) -> Self {
        Self {
            evaluated_rows,
            pruned_rows,
            scan_metrics,
        }
    }

    fn record(&self, evaluated: usize, pruned: usize) {
        self.evaluated_rows.add(evaluated);
        self.pruned_rows.add(pruned);
    }

    pub(super) fn record_build_key_bitmap(&self) {
        MetricBuilder::new(&self.scan_metrics)
            .counter("build_key_bitmaps", 0)
            .add(1);
    }
}

struct BatchPredicateState {
    expr: Arc<dyn PhysicalExpr>,
    /// Set when a bit per key replaces the test of `expr`
    /// ([`KeyRangeFilter`]).
    key_filter: Option<KeyRangeFilter>,
    input_schema: SchemaRef,
    counters: Option<RowFilterCounters>,
}

impl BatchPredicateState {
    fn evaluate_ffi_batch(
        &self,
        raw_input: FFI_ArrowArray,
    ) -> StdResult<FFI_ArrowArray, PgReportError> {
        let struct_type = DataType::Struct(self.input_schema.fields().clone());
        let data = unsafe { from_ffi_and_data_type(raw_input, struct_type) }
            .map_err(|err| {
                PgReportError::from_message(
                    PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                    format!(
                        "row filter callback received invalid Arrow batch: {err}"
                    ),
                )
            })?;
        let struct_array = StructArray::from(data);
        let batch = RecordBatch::from(&struct_array);
        let num_rows = batch.num_rows();
        let evaluated = match &self.key_filter {
            Some(filter) => filter.evaluate(&self.expr, &self.input_schema, &batch),
            None => self
                .expr
                .evaluate(&batch)
                .and_then(|value| value.into_array(num_rows)),
        }
        .map_err(|err| QueryExecutionError::DataFusion(err).into_report())?;
        let Some(mask) = evaluated.as_boolean_opt() else {
            return Err(PgReportError::from_message(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!(
                    "dynamic row filter returned non-boolean array of type {}",
                    evaluated.data_type()
                ),
            ));
        };
        if let Some(counters) = &self.counters {
            counters.record(num_rows, num_rows.saturating_sub(mask.true_count()));
        }
        Ok(FFI_ArrowArray::new(&mask.to_data()))
    }
}

/// Stable-address owner of one cross-DSO [`TableScanRowFilter`].
///
/// The owning stream drops its provider reader before dropping this slot,
/// guaranteeing `state`, `columns`, and `ffi_schema` stay valid at a stable
/// address until the Arrow stream's `release` callback completes. `columns` and
/// `ffi_schema` never change; `state` updates its key bits inside a callback.
pub(in crate::datafusion) struct BatchPredicateSlot {
    state: Box<BatchPredicateState>,
    columns: Box<[usize]>,
    ffi_schema: Box<FFI_ArrowSchema>,
    flags: u32,
}

// SAFETY: `state`, `columns`, and `ffi_schema` are heap allocations accessed
// only during serialized backend-thread Arrow stream polling, which also
// serializes the key bits `state` builds in place.
unsafe impl Send for BatchPredicateSlot {}

impl BatchPredicateSlot {
    /// Compile `expr` against the scan's projected `output_schema`. Returns
    /// `Ok(None)` when `expr` references no columns. `key_filter` replaces the
    /// test of `expr` over the range of its column.
    pub(in crate::datafusion) fn try_new(
        expr: &Arc<dyn PhysicalExpr>,
        output_schema: &Schema,
        key_filter: Option<KeyRangeFilter>,
        keep_post_filter: bool,
        counters: Option<RowFilterCounters>,
    ) -> Result<Option<Self>> {
        let mut columns: Vec<usize> = collect_columns(expr)
            .into_iter()
            .map(|col| col.index())
            .collect();
        if columns.is_empty() {
            return Ok(None);
        }
        columns.sort_unstable();
        columns.dedup();

        let input_schema = Arc::new(output_schema.project(&columns)?);
        let remapped = Arc::clone(expr)
            .transform_down(|node| {
                let Some(col) = node.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(node));
                };
                let new_index =
                    columns.binary_search(&col.index()).map_err(|_| {
                        DataFusionError::Internal(format!(
                            "column index {} missing from collected filter columns",
                            col.index()
                        ))
                    })?;
                Ok(Transformed::yes(
                    Arc::new(Column::new(col.name(), new_index))
                        as Arc<dyn PhysicalExpr>,
                ))
            })?
            .data;

        let ffi_schema = FFI_ArrowSchema::try_from(input_schema.as_ref())
            .map_err(|err| DataFusionError::ArrowError(Box::new(err), None))?;

        let flags = if keep_post_filter {
            ROW_FILTER_KEEP_POST_FILTER
        } else {
            0
        };

        Ok(Some(Self {
            state: Box::new(BatchPredicateState {
                expr: remapped,
                key_filter,
                input_schema,
                counters,
            }),
            columns: columns.into_boxed_slice(),
            ffi_schema: Box::new(ffi_schema),
            flags,
        }))
    }

    pub(in crate::datafusion) fn abi_descriptor(&self) -> TableScanRowFilter<'_> {
        TableScanRowFilter {
            context: ptr::from_ref(self.state.as_ref()).cast_mut().cast(),
            columns: AbiSlice::new(&self.columns),
            input_schema: ptr::from_ref(self.ffi_schema.as_ref()).cast(),
            flags: self.flags,
            evaluate: evaluate_batch_predicate,
        }
    }
}

/// Cross-DSO callback evaluating a `BatchPredicateState` on an Arrow C
/// `StructArray` batch and returning a Boolean `FFI_ArrowArray`.
///
/// Always takes ownership of and releases `input_array` before returning,
/// even if evaluation fails or panics.
unsafe extern "C-unwind" fn evaluate_batch_predicate(
    context: *mut c_void,
    input_array: *mut c_void,
    output_array: *mut c_void,
    error: *mut CallbackErrorReport,
) -> u32 {
    // Take ownership of `input_array` immediately so every exit path drops it
    // cleanly without double-free or leak.
    let raw_input = unsafe {
        ptr::replace(
            input_array.cast::<FFI_ArrowArray>(),
            FFI_ArrowArray::empty(),
        )
    };

    let operation = move || {
        let state = unsafe { &*context.cast::<BatchPredicateState>() };
        let ffi_mask = state.evaluate_ffi_batch(raw_input)?;
        unsafe {
            output_array.cast::<FFI_ArrowArray>().write(ffi_mask);
        }
        Ok(())
    };

    unsafe { (&mut *error).capture(operation) }
}
