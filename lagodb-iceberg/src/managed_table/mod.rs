//! Built-in Iceberg table access method adapter.
//!
//! This layer owns PostgreSQL TableAM callbacks, the local metadata catalog,
//! DDL orchestration, transaction tracking, maintenance, SQL introspection, and
//! AM-specific storage policy. It may depend on the shared scan, predicate,
//! schema, and write modules; those modules must not depend on this adapter.

mod access;
mod catalog;
mod constants;
mod customscan;
mod ddl;
mod error;
mod gucs;
mod hooks;
mod maintenance;
mod options;
mod provider;
mod read_view;
mod sql;
mod storage;
mod transaction;

pub(crate) use constants::ICEBERG_AM_NAME;
pub(crate) use error::{ManagedResult, ManagedTableError};
pub(crate) use read_view::ManagedTableReadView;
pub(crate) use storage::StorageContext;

pub use access::IcebergTableAm;
pub(crate) use provider::IcebergTableProvider;

use crate::storage::init_wal_rmgr;
use lagodb_core::table_provider::register_provider;

pub(crate) fn initialize_configuration_and_hooks() {
    gucs::init();
    hooks::init_hooks();
}

pub(crate) fn register_scan_provider() {
    init_wal_rmgr();
    customscan::register();
}

pub(crate) fn register_table_provider() {
    register_provider::<IcebergTableProvider>();
}
