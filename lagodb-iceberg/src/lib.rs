use lagodb_core::fdw;
use pgrx::prelude::*;

mod config;
mod create_command;
pub mod error;
pub mod foreign;
pub(crate) mod isolation;
mod managed;
mod offload;
pub(crate) mod predicate;
pub(crate) mod scan;
pub(crate) mod schema;
mod storage;
pub(crate) mod write;

pub use managed::IcebergTableAm;

pg_module_magic!();

extension_sql_file!("../sql/bootstrap.sql", bootstrap);
extension_sql_file!("../sql/finalize.sql", finalize);

#[pg_guard]
extern "C-unwind" fn _PG_init() {
    // Preserve the established initialization order: the REST TLS provider is
    // ready before any extension hooks, AM configuration/hooks precede the FDW
    // utility hook, and executor/table-provider facets are registered last.
    foreign::initialize_crypto_provider();
    config::init();
    // Iceberg foreign-table writes request the original COPY CID. Register
    // their command lifecycle before hooks are published; AM drivers own
    // their sessions and pass the executor CID explicitly.
    fdw::register_copy_command_lifecycle();
    managed::initialize_configuration_and_hooks();
    foreign::register();
    // Stage both PostgreSQL scan adapters and the shared query-offload facet
    // before table-provider registration atomically publishes this provider DSO.
    managed::register_scan_provider();
    offload::register();
    managed::register_table_provider();
}

#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {
        // noop
    }

    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![
            "shared_preload_libraries = 'lagodb_base'",
            "lagodb.provider_libraries = 'lagodb_iceberg'",
        ]
    }
}
