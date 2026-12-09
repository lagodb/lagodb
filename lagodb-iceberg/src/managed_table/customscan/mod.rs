//! Iceberg CustomScan provider registration and path/lifecycle dispatch.

mod execution;
mod filter;
mod modify;
mod projection;
mod scan_state;

#[cfg(feature = "pg_test")]
mod pg_test;

use core::ffi::CStr;

use lagodb_core::customscan::modify::register_provider as register_modify_provider;
use lagodb_core::customscan::provider::{
    BeginContext, CustomPathBuilder, CustomPathPlan, CustomScanError, EndContext,
    LagodbCustomScanProvider, NextSlotContext, NextSlotResult, NoPrivateData,
    PathContext, PathVariant, ReScanContext, RelationContext, StartContext,
    TableAmSeqScan, register_provider as register_scan_provider,
};
use lagodb_core::runtime_api::TableScanTaskMetrics;
use pgrx::pg_sys;

use crate::error::IcebergError;
use crate::managed_table::ManagedTableError;
use crate::managed_table::catalog::IcebergAccessMethod;
use crate::managed_table::transaction::ManagedTransaction;
use crate::scan::{ReaderScanCost, ScanError, ScanVolume};

use scan_state::CustomScanState;

/// Zero-sized marker for the Iceberg [`LagodbCustomScanProvider`].
struct IcebergCustomScanProvider;

impl From<IcebergError> for CustomScanError {
    fn from(err: IcebergError) -> Self {
        CustomScanError::provider(err)
    }
}

impl From<ManagedTableError> for CustomScanError {
    fn from(err: ManagedTableError) -> Self {
        CustomScanError::provider(err)
    }
}

impl From<ScanError> for CustomScanError {
    fn from(err: ScanError) -> Self {
        CustomScanError::provider(err)
    }
}

impl LagodbCustomScanProvider for IcebergCustomScanProvider {
    const NAME: &'static CStr = c"lagodb-iceberg";
    const NATIVE_PARALLEL: bool = true;
    /// The table AM SeqScan reads through the same reader without the
    /// projection and pushed filters this path applies.
    const TABLE_AM_SEQ_SCAN: TableAmSeqScan = TableAmSeqScan::ReplaceWhenProvided;

    type PrivateData = NoPrivateData;
    type State = CustomScanState;

    /// True when the relation uses the Iceberg access method.
    fn supports_relation(ctx: &RelationContext<'_>) -> bool {
        IcebergAccessMethod::matches_oid(ctx.access_method_oid())
    }

    /// Query paths remain eligible without a pushed filter so PostgreSQL can
    /// build native-parallel partial scans for ordinary relation reads. Any
    /// unsupported predicate remains a PostgreSQL residual on the CustomScan.
    fn create_path(
        ctx: &PathContext<'_>,
        variant: &PathVariant<'_>,
        builder: CustomPathBuilder<Self>,
    ) -> Option<CustomPathPlan<Self>> {
        let volume = ScanVolume::managed(variant.filters.pruning());
        let reader =
            ReaderScanCost::new(volume, ctx.baserel_tuples(), &variant.filters);

        let worker_reconstructible =
            !ManagedTransaction::has_local_actions(ctx.rel_oid());
        let builder = builder
            .scanned_pages(ctx.baserel_pages() * volume.fraction())
            .provider_run_cost(reader.run)
            .returned_tuples(reader.returned_tuples)
            .extra_startup_cost(reader.startup)
            // A complete path has no DSM callback. It is safe in a PG worker
            // only when that worker can reconstruct the committed view without
            // losing this backend's transaction-local Iceberg actions.
            .parallel_safe_complete(worker_reconstructible)
            .native_parallel_partial(worker_reconstructible);
        Some(builder.build(NoPrivateData))
    }

    fn begin(ctx: BeginContext<'_, Self>) -> Result<Self::State, CustomScanError> {
        CustomScanState::begin(ctx)
    }

    fn start(
        state: Self::State,
        ctx: StartContext<'_, Self>,
    ) -> Result<Self::State, CustomScanError> {
        state.start(ctx)
    }

    fn next_slot<'a>(
        ctx: NextSlotContext<'a, Self>,
    ) -> Result<NextSlotResult<'a>, CustomScanError> {
        CustomScanState::next_slot(ctx)
    }

    fn rescan(ctx: ReScanContext<'_, Self>) -> Result<(), CustomScanError> {
        CustomScanState::rescan(ctx)
    }

    fn end(ctx: EndContext<'_, Self>) -> Result<(), CustomScanError> {
        CustomScanState::end(ctx)
    }

    fn scan_task_metrics(state: &Self::State) -> Option<TableScanTaskMetrics> {
        state.task_metrics()
    }

    fn estimate_dsm(
        state: &mut Self::State,
    ) -> Result<pg_sys::Size, CustomScanError> {
        state.estimate_dsm()
    }

    unsafe fn initialize_dsm(
        state: &mut Self::State,
        coordinate: *mut core::ffi::c_void,
    ) -> Result<(), CustomScanError> {
        unsafe { state.initialize_dsm(coordinate) }
    }

    unsafe fn reinitialize_dsm(
        state: &mut Self::State,
        _coordinate: *mut core::ffi::c_void,
    ) -> Result<(), CustomScanError> {
        state.reinitialize_dsm()
    }

    unsafe fn initialize_worker(
        state: &mut Self::State,
        _toc: *mut pg_sys::shm_toc,
        coordinate: *mut core::ffi::c_void,
    ) -> Result<(), CustomScanError> {
        unsafe { state.initialize_worker(coordinate) }
    }

    fn shutdown_parallel(state: &mut Self::State) -> Result<(), CustomScanError> {
        state.shutdown_parallel();
        Ok(())
    }
}

/// Register the Iceberg provider once from `_PG_init`.
pub(super) fn register() {
    register_scan_provider::<IcebergCustomScanProvider>();
    register_modify_provider::<IcebergCustomScanProvider>();
}

#[cfg(test)]
mod sqlstate_tests {
    use lagodb_core::customscan::provider::CustomScanError;
    use lagodb_core::diag::SqlStateError;
    use pgrx::prelude::PgSqlErrorCode;

    use crate::error::IcebergError;

    #[test]
    fn iceberg_error_sqlstate_preserved_through_custom_scan_error() {
        let err: CustomScanError =
            IcebergError::ColumnNotFound("missing_col".into()).into();
        assert_eq!(
            err.sql_error_code(),
            PgSqlErrorCode::ERRCODE_UNDEFINED_COLUMN
        );

        let err: CustomScanError =
            IcebergError::NotImplemented("scan feature").into();
        assert_eq!(
            err.sql_error_code(),
            PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED
        );
    }
}
