use std::collections::HashMap;
use std::sync::Arc;

use iceberg_lite::catalog::CatalogBuilder;
use iceberg_lite::catalog::rest::{RestCatalog, RestCatalogBuilder};
use iceberg_lite::{Error, ErrorKind, Result};
use lagodb_core::storage::service::StorageEndpoint;
use pgrx::pg_sys;

use super::http::PgRestHttpTransport;
use super::storage::PgStorageFactory;
use crate::foreign::catalog::CatalogAccessIdentity;

/// Composes the generic REST catalog with PostgreSQL network and storage adapters.
pub(in crate::foreign::catalog) struct PgRestCatalogBuilder;

impl PgRestCatalogBuilder {
    pub(in crate::foreign::catalog) fn load(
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
        // TODO(rest-catalog-session-reuse): If repeated `/v1/config` requests
        // need to be removed, reuse the complete `RestCatalog` session. Reusing
        // only its `HttpClient` would omit the merged runtime configuration,
        // advertised endpoints, authentication session, and storage factory
        // that belong to the catalog session.
        RestCatalogBuilder::default()
            .with_http_transport(Arc::new(PgRestHttpTransport::new()?))
            .with_storage_factory(Arc::new(storage_factory))
            .load(name, properties)
    }
}
