//! Foreign DDL admission.

mod alter;
mod create;
mod drop;
mod server;
mod vacuum;

use lagodb_core::hooks::{register_object_access_hook, register_utility_hook};
use pgrx::pg_sys;

use alter::{IcebergStagedOptionsGuard, IcebergStagedSchemaGuard};
use create::IcebergForeignTableDdl;
use drop::IcebergForeignTableDropHook;
use server::CatalogServerAlterGuard;
use vacuum::VacuumGuard;

pub(super) fn register() {
    register_object_access_hook(Box::new(IcebergForeignTableDdl));
    register_object_access_hook(Box::new(IcebergForeignTableDropHook));
    register_object_access_hook(Box::new(IcebergStagedSchemaGuard));
    register_object_access_hook(Box::new(IcebergStagedOptionsGuard));
    register_utility_hook(
        pg_sys::NodeTag::T_CreateForeignTableStmt,
        Box::new(IcebergForeignTableDdl),
    );
    register_utility_hook(
        pg_sys::NodeTag::T_AlterForeignServerStmt,
        Box::new(CatalogServerAlterGuard),
    );
    register_utility_hook(pg_sys::NodeTag::T_VacuumStmt, Box::new(VacuumGuard));
}
