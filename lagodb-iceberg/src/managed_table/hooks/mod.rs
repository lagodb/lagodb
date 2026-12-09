//! Iceberg DDL and object-access hooks.
//!
//! Files are organized by the DDL surface they cover, not by which option
//! parser they happen to call:
//!
//! - `table_ddl` — `CREATE TABLE` / `ALTER TABLE` / `RENAME COLUMN` / `DROP`
//!   table lifecycle, column-drop authorization, column-type normalization,
//!   and partitioned-table inheritance guards.
//! - `type_ddl` — prevents enum label renames and composite attribute changes
//!   while managed columns depend on those types.
//! - `tablespace_policy` — enforces that volume-backed tablespaces contain
//!   only managed Iceberg tables.
//! - `database_storage_policy` + `database_storage_inventory` — rejects
//!   database-template cloning and database-default tablespace moves that
//!   would duplicate or strand managed Iceberg storage.
//! - `object_access` — single `RelationRelationId` object-access router that
//!   dispatches into `type_ddl`, `tablespace_policy`, and `table_ddl::drop`.
//!
//! Storage-volume tablespace binding is runtime-owned because it is a
//! cluster-level facility and must remain available independently of this AM.
//!
//! Reloption schemas and `rd_amcache` layout live in `crate::managed_table::options`;
//! DDL execution lives in `crate::managed_table::ddl`.

mod database_storage_inventory;
mod database_storage_policy;
mod object_access;
pub(super) mod table_ddl;
mod tablespace_policy;
mod type_ddl;

pub(super) fn init_hooks() {
    database_storage_policy::init_hook();
    table_ddl::init_hook();
    type_ddl::init_hook();
    object_access::init_hook();
}
