//! Utility and object-access DDL hooks for managed Iceberg tables.

mod alter;
mod column_sources;
mod column_types;
mod create;
mod inheritance;
mod planning;

pub(in crate::managed_table) use self::inheritance::PartitionedInheritance;

use lagodb_core::hooks::{register_object_access_hook, register_utility_hook};
use pgrx::pg_sys;

use self::alter::{IcebergAlterTableGuard, IcebergRenameColumnHook};
use self::create::{IcebergCreateTableAsGuard, IcebergTableHook};

pub(super) fn init_hook() {
    register_object_access_hook(Box::new(IcebergTableHook));
    register_utility_hook(pg_sys::NodeTag::T_CreateStmt, Box::new(IcebergTableHook));
    register_utility_hook(
        pg_sys::NodeTag::T_CreateTableAsStmt,
        Box::new(IcebergCreateTableAsGuard),
    );
    register_utility_hook(
        pg_sys::NodeTag::T_AlterTableStmt,
        Box::new(IcebergAlterTableGuard),
    );
    register_utility_hook(
        pg_sys::NodeTag::T_RenameStmt,
        Box::new(IcebergRenameColumnHook),
    );
}
