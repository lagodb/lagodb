//! PostgreSQL configuration and connection state for an Iceberg catalog.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use lagodb_core::storage::foreign::{ForeignOptionView, ForeignUserMapping};
use pgrx::pg_sys;

use super::super::error::IcebergFdwError;
use super::super::options::{
    CatalogServerOptions, CatalogType, OptionLayer, ParsedOptions,
};
use super::rest::PgRestCatalogBuilder;
use super::session::{CatalogSession, ForeignCatalog};
use super::sqlite::PgSqliteCatalogBuilder;

/// Per-role credentials read only from the selected user mapping.
struct UserCredentials {
    mapping_oid: Option<pg_sys::Oid>,
    mapping_user: Option<pg_sys::Oid>,
    properties: HashMap<String, String>,
}

impl UserCredentials {
    fn resolve(
        server_oid: pg_sys::Oid,
        effective_user: pg_sys::Oid,
    ) -> Result<Self, IcebergFdwError> {
        let Some(mapping) = ForeignUserMapping::lookup(server_oid, effective_user)
        else {
            return Ok(Self {
                mapping_oid: None,
                mapping_user: None,
                properties: HashMap::new(),
            });
        };
        let options = mapping.options();
        let options = ParsedOptions::from_view(OptionLayer::Mapping, options)?;
        Ok(Self {
            mapping_oid: Some(mapping.oid()),
            mapping_user: Some(mapping.user_oid()),
            properties: options.values,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct CatalogAccessIdentity {
    pub(crate) server_oid: pg_sys::Oid,
    pub(crate) effective_user: pg_sys::Oid,
}

impl CatalogAccessIdentity {
    fn sort_key(self) -> (u32, u32) {
        (u32::from(self.server_oid), u32::from(self.effective_user))
    }
}

impl PartialOrd for CatalogAccessIdentity {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CatalogAccessIdentity {
    fn cmp(&self, other: &Self) -> Ordering {
        self.sort_key().cmp(&other.sort_key())
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct CatalogRuntimeConfig {
    catalog_type: CatalogType,
    owner_fdw_oid: pg_sys::Oid,
    mapping_oid: Option<pg_sys::Oid>,
    mapping_user: Option<pg_sys::Oid>,
    properties: HashMap<String, String>,
}

impl fmt::Debug for CatalogRuntimeConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogRuntimeConfig")
            .field("catalog_type", &self.catalog_type)
            .field("owner_fdw_oid", &self.owner_fdw_oid)
            .field("mapping_oid", &self.mapping_oid)
            .field("mapping_user", &self.mapping_user)
            .field("property_count", &self.properties.len())
            .finish()
    }
}

impl CatalogRuntimeConfig {
    pub(crate) const fn catalog_type(&self) -> CatalogType {
        self.catalog_type
    }

    pub(crate) const fn mapping_user(&self) -> Option<pg_sys::Oid> {
        self.mapping_user
    }

    fn connect(
        self,
        identity: CatalogAccessIdentity,
    ) -> Result<ForeignCatalog, IcebergFdwError> {
        Self::open_catalog(
            self.catalog_type,
            self.owner_fdw_oid,
            identity,
            self.properties,
        )
    }

    fn connect_cloned(
        &self,
        identity: CatalogAccessIdentity,
    ) -> Result<ForeignCatalog, IcebergFdwError> {
        Self::open_catalog(
            self.catalog_type,
            self.owner_fdw_oid,
            identity,
            self.properties.clone(),
        )
    }

    fn open_catalog(
        catalog_type: CatalogType,
        owner_fdw_oid: pg_sys::Oid,
        identity: CatalogAccessIdentity,
        mut properties: HashMap<String, String>,
    ) -> Result<ForeignCatalog, IcebergFdwError> {
        match catalog_type {
            CatalogType::Rest => {
                Ok(ForeignCatalog::Rest(Arc::new(PgRestCatalogBuilder::load(
                    format!("server:{}", u32::from(identity.server_oid)),
                    properties,
                    identity,
                    owner_fdw_oid,
                )?)))
            }
            CatalogType::Sqlite => {
                let name = properties
                    .remove("catalog_name")
                    .expect("SQLite configuration requires catalog_name");
                Ok(ForeignCatalog::Sqlite(PgSqliteCatalogBuilder::load(
                    name, properties,
                )?))
            }
        }
    }
}

/// PostgreSQL catalog configuration resolved for one server and effective user.
///
/// The connection remains disconnected until the caller checks transaction and
/// executor-local reuse, avoiding property cloning on cache hits while sharing
/// one configuration resolution path across DDL, planning, execution and import.
pub(crate) struct CatalogConnection {
    identity: CatalogAccessIdentity,
    runtime_config: CatalogRuntimeConfig,
}

impl CatalogConnection {
    pub(crate) fn resolve(
        server_oid: pg_sys::Oid,
        effective_user: pg_sys::Oid,
    ) -> Result<Self, IcebergFdwError> {
        // SAFETY: GetForeignServer returns the live server definition for this OID.
        let server = unsafe { &*pg_sys::GetForeignServer(server_oid) };
        let catalog_type = CatalogType::from_server(server)?;
        let owner_fdw_oid = server.fdwid;
        let options = unsafe { ForeignOptionView::from_raw(server.options) };
        let options = ParsedOptions::from_view(OptionLayer::Server, options)?;
        let options = CatalogServerOptions::from_options(options)?;
        options.validate_type(catalog_type)?;
        let mut properties = options.into_properties();
        let UserCredentials {
            mapping_oid,
            mapping_user,
            properties: credential_properties,
        } = UserCredentials::resolve(server_oid, effective_user)?;
        catalog_type.apply_credentials(&mut properties, credential_properties)?;
        Ok(Self {
            identity: CatalogAccessIdentity {
                server_oid,
                effective_user,
            },
            runtime_config: CatalogRuntimeConfig {
                catalog_type,
                owner_fdw_oid,
                mapping_oid,
                mapping_user,
                properties,
            },
        })
    }

    pub(crate) const fn identity(&self) -> CatalogAccessIdentity {
        self.identity
    }

    pub(crate) const fn runtime_config(&self) -> &CatalogRuntimeConfig {
        &self.runtime_config
    }

    pub(crate) fn connect(self) -> Result<ForeignCatalog, IcebergFdwError> {
        self.runtime_config.connect(self.identity)
    }

    pub(crate) fn into_session(
        self,
        reusable: Option<ForeignCatalog>,
    ) -> Result<CatalogSession, IcebergFdwError> {
        let catalog = match reusable {
            Some(catalog) => catalog,
            None => self.runtime_config.connect_cloned(self.identity)?,
        };
        Ok(CatalogSession::new(
            self.identity,
            Rc::new(self.runtime_config),
            catalog,
        ))
    }
}
