//! Materialized single-bucket storage route backed by the backend service cache.

use iceberg_lite::{Error, ErrorKind, Result};
use lagodb_core::storage::profile::{ObjectScheme, ObjectUri, ObjectUriPrefix};
use lagodb_core::storage::service::StorageEndpoint;
use lagodb_storage::{StagingPathResolver, StoreConfig};
use pgrx::pg_sys;

use super::cache::{ConfiguredStorageCache, ConfiguredStorageRouteId};
use crate::error::storage_error_to_iceberg_lite;
use crate::foreign::catalog::CatalogAccessIdentity;
use crate::storage::ObjectBucket;

/// One configured bucket a REST credential route resolved to.
pub(super) struct CatalogRoute {
    bucket: ObjectBucket,
}

impl CatalogRoute {
    pub(super) fn new(
        prefix: Option<&ObjectUriPrefix>,
        profile_server_oid: Option<pg_sys::Oid>,
        object: &ObjectUri,
        store_config: StoreConfig,
        catalog_identity: CatalogAccessIdentity,
        endpoint: &StorageEndpoint,
        staging_resolver: &StagingPathResolver,
    ) -> Result<Self> {
        let scheme = object.scheme();
        let azure_account = match &store_config {
            StoreConfig::Azure(config) => config.account.as_deref(),
            _ => None,
        };
        if scheme == ObjectScheme::Azure
            && let Some(uri_account) = object.account()
            && azure_account != Some(uri_account)
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Azure account in object URI conflicts with storage configuration",
            ));
        }
        let route_id = ConfiguredStorageRouteId::new(
            catalog_identity,
            endpoint,
            scheme,
            object.bucket(),
            azure_account,
            prefix.and_then(ObjectUriPrefix::key_prefix),
            &store_config,
        )
        .with_profile_server(profile_server_oid);
        let service =
            ConfiguredStorageCache::acquire(route_id, endpoint, store_config)
                .map_err(storage_error_to_iceberg_lite)?;
        Ok(Self {
            bucket: ObjectBucket::new(
                object.bucket(),
                service,
                staging_resolver.clone(),
            ),
        })
    }

    pub(super) fn bucket(&self) -> &ObjectBucket {
        &self.bucket
    }
}
