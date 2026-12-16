//! PostgreSQL-specific composition for the synchronous REST catalog.

mod http;
mod storage;

use std::collections::HashMap;
use std::sync::Arc;

use iceberg_lite::catalog::CatalogBuilder;
use iceberg_lite::catalog::rest::{RestCatalog, RestCatalogBuilder};
use iceberg_lite::{Error, ErrorKind, Result};
use lagodb_core::storage::service::StorageEndpoint;
use pgrx::pg_sys;

use super::key::CatalogAccessIdentity;
use http::PgRestHttpTransport;
use storage::PgStorageFactory;

/// Composes the generic REST catalog with PostgreSQL network and storage adapters.
pub(super) struct PgRestCatalogBuilder;

impl PgRestCatalogBuilder {
    pub(super) fn load(
        name: impl Into<String>,
        properties: HashMap<String, String>,
        identity: CatalogAccessIdentity,
        owner_fdw_oid: pg_sys::Oid,
    ) -> Result<RestCatalog> {
        let name = name.into();
        let endpoint = StorageEndpoint::from_pg_gucs().map_err(|error| {
            Error::new(
                ErrorKind::IoError,
                "REST catalog storage service is unavailable",
            )
            .with_source(error)
        })?;
        let storage_factory =
            PgStorageFactory::new(endpoint, identity, owner_fdw_oid);
        // Execution-time scans share the complete `RestCatalog` session within
        // one executor (`relation::executor_cache`), while standalone planning,
        // DDL, `IMPORT`, and distinct executors still resolve and connect
        // independently. Reusing only an `HttpClient` would omit the merged
        // runtime configuration, advertised endpoints, authentication session,
        // and storage factory that belong to the catalog session.
        RestCatalogBuilder::default()
            .with_http_transport(Arc::new(PgRestHttpTransport::new()?))
            .with_storage_factory(Arc::new(storage_factory))
            .load(name, properties)
    }
}
