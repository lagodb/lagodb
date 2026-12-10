//! Top-level Iceberg table-provider descriptor assembly.

use std::ffi::CStr;

use lagodb_core::handles::RelationHandle;
use lagodb_core::hooks::HookError;
use lagodb_core::runtime_api::TableCopyCallbacks;
use lagodb_core::table_maintenance::{
    TableMaintenanceError, TableMaintenanceReport, TableMaintenanceRequest,
    TableMaintenanceStats,
};
use lagodb_core::table_provider::LagodbTableProvider;
use pgrx::pg_sys;

use super::access::IcebergTableAm;
use super::catalog::IcebergAccessMethod;
use super::constants::ICEBERG_AM_NAME;
use super::hooks::table_ddl::PartitionedInheritance;
use super::maintenance::IcebergTableMaintenance;

/// Runtime descriptor owner for all Iceberg table-provider facets.
pub(crate) struct IcebergTableProvider;

impl LagodbTableProvider for IcebergTableProvider {
    fn copy_callbacks() -> Option<&'static TableCopyCallbacks> {
        static CALLBACKS: TableCopyCallbacks =
            TableCopyCallbacks::for_am::<IcebergTableAm>();
        Some(&CALLBACKS)
    }

    const NAME: &'static CStr = ICEBERG_AM_NAME;
    const EXTENSION_NAME: &'static CStr = c"lagodb_iceberg";
    const LIBRARY_NAME: &'static CStr = c"lagodb_iceberg";
    const ACCESS_METHOD_NAME: &'static CStr = ICEBERG_AM_NAME;

    fn access_method_oid() -> Option<pg_sys::Oid> {
        IcebergAccessMethod::oid()
    }

    fn validate_inheritance_edge(
        child: pg_sys::Oid,
        parent: pg_sys::Oid,
    ) -> Result<(), HookError> {
        PartitionedInheritance::validate(child, parent)
    }

    fn execute_maintenance(
        request: TableMaintenanceRequest<'_>,
    ) -> Result<TableMaintenanceReport, TableMaintenanceError> {
        IcebergTableMaintenance::execute(request).map_err(TableMaintenanceError::from)
    }

    fn inspect_maintenance(
        relation: &RelationHandle<'_>,
    ) -> Result<TableMaintenanceStats, TableMaintenanceError> {
        IcebergTableMaintenance::inspect(relation)
            .map_err(TableMaintenanceError::from)
    }
}
