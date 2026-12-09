//! Utility and object-access DDL hooks for managed Iceberg tables.

mod alter;
mod alter_analysis;
mod column_drop_guard;
mod column_sources;
mod column_types;
mod create;
mod drop;
mod inheritance;

pub(super) use self::drop::ManagedRelationDrop;
pub(in crate::managed_table) use self::inheritance::PartitionedInheritance;

use lagodb_core::hooks::{register_object_access_hook, register_utility_hook};
use pgrx::pg_sys;

use self::alter::{AlterTableHook, RenameColumnHook};
use self::create::{CreateTableAsGuard, CreateTableHook};

pub(super) fn init_hook() {
    register_object_access_hook(Box::new(CreateTableHook));
    register_utility_hook(pg_sys::NodeTag::T_CreateStmt, Box::new(CreateTableHook));
    register_utility_hook(
        pg_sys::NodeTag::T_CreateTableAsStmt,
        Box::new(CreateTableAsGuard),
    );
    register_utility_hook(
        pg_sys::NodeTag::T_AlterTableStmt,
        Box::new(AlterTableHook),
    );
    register_utility_hook(pg_sys::NodeTag::T_RenameStmt, Box::new(RenameColumnHook));
}
