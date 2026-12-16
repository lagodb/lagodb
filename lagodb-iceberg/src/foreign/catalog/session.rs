//! PostgreSQL catalog configuration resolution, connected sessions, and bound
//! table snapshots.

use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;

use iceberg_lite::Catalog;
use iceberg_lite::table::Table;
use lagodb_core::storage::foreign::{ForeignOptionView, ForeignUserMapping};
use pgrx::pg_sys;

use super::backend::ForeignCatalog;
use super::key::{CatalogAccessIdentity, RemoteTableKey};
use crate::foreign::error::IcebergFdwError;
use crate::foreign::options::{CatalogServerOptions, CatalogType};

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
        let properties =
            CatalogServerOptions::parse_mapping_properties(mapping.options())?;
        Ok(Self {
            mapping_oid: Some(mapping.oid()),
            mapping_user: Some(mapping.user_oid()),
            properties,
        })
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(in crate::foreign) struct CatalogRuntimeConfig {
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
    pub(in crate::foreign) const fn mapping_user(&self) -> Option<pg_sys::Oid> {
        self.mapping_user
    }

    fn connect(
        self,
        identity: CatalogAccessIdentity,
    ) -> Result<ForeignCatalog, IcebergFdwError> {
        ForeignCatalog::open(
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
        ForeignCatalog::open(
            self.catalog_type,
            self.owner_fdw_oid,
            identity,
            self.properties.clone(),
        )
    }
}

/// PostgreSQL catalog configuration resolved for one server and effective user.
///
/// The configuration remains disconnected until the caller checks transaction
/// and executor-local reuse, avoiding property cloning on cache hits while
/// sharing one configuration resolution path across DDL, planning, execution,
/// and import.
pub(in crate::foreign) struct ResolvedCatalogConfig {
    identity: CatalogAccessIdentity,
    runtime_config: CatalogRuntimeConfig,
}

impl ResolvedCatalogConfig {
    pub(in crate::foreign) fn resolve(
        server_oid: pg_sys::Oid,
        effective_user: pg_sys::Oid,
    ) -> Result<Self, IcebergFdwError> {
        // SAFETY: GetForeignServer returns the live server definition for this OID.
        let server = unsafe { &*pg_sys::GetForeignServer(server_oid) };
        let catalog_type = CatalogType::from_server(server)?;
        let owner_fdw_oid = server.fdwid;
        let options = unsafe { ForeignOptionView::from_raw(server.options) };
        let options = CatalogServerOptions::from_view(options)?;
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

    pub(in crate::foreign) const fn identity(&self) -> CatalogAccessIdentity {
        self.identity
    }

    pub(in crate::foreign) const fn runtime_config(&self) -> &CatalogRuntimeConfig {
        &self.runtime_config
    }

    pub(in crate::foreign) fn connect(
        self,
    ) -> Result<ForeignCatalog, IcebergFdwError> {
        self.runtime_config.connect(self.identity)
    }

    pub(in crate::foreign) fn into_session(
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

/// One connected catalog together with the PostgreSQL configuration identity
/// that admitted it.
pub(in crate::foreign) struct CatalogSession {
    identity: CatalogAccessIdentity,
    runtime_config: Rc<CatalogRuntimeConfig>,
    catalog: ForeignCatalog,
}

impl CatalogSession {
    fn new(
        identity: CatalogAccessIdentity,
        runtime_config: Rc<CatalogRuntimeConfig>,
        catalog: ForeignCatalog,
    ) -> Self {
        Self {
            identity,
            runtime_config,
            catalog,
        }
    }

    pub(in crate::foreign) const fn identity(&self) -> CatalogAccessIdentity {
        self.identity
    }

    pub(in crate::foreign) fn runtime_config(&self) -> &CatalogRuntimeConfig {
        &self.runtime_config
    }

    pub(in crate::foreign) fn share_runtime_config(
        &self,
    ) -> Rc<CatalogRuntimeConfig> {
        Rc::clone(&self.runtime_config)
    }

    pub(in crate::foreign) fn catalog(&self) -> &ForeignCatalog {
        &self.catalog
    }

    pub(in crate::foreign) const fn reusable_in_executor(&self) -> bool {
        self.catalog.reusable_in_executor()
    }

    pub(in crate::foreign) fn as_catalog(&self) -> &dyn Catalog {
        self.catalog.as_catalog()
    }
}

/// One loaded table paired with the exact catalog session and remote identity
/// that selected it.
pub(in crate::foreign) struct BoundCatalogTable {
    key: RemoteTableKey,
    session: Rc<CatalogSession>,
    base: Table,
}

impl BoundCatalogTable {
    pub(in crate::foreign) fn new(
        key: RemoteTableKey,
        session: Rc<CatalogSession>,
        base: Table,
    ) -> Self {
        Self { key, session, base }
    }

    pub(in crate::foreign) fn key(&self) -> &RemoteTableKey {
        &self.key
    }

    pub(in crate::foreign) fn table(&self) -> &Table {
        &self.base
    }

    pub(in crate::foreign) fn into_parts(
        self,
    ) -> (RemoteTableKey, Rc<CatalogSession>, Table) {
        (self.key, self.session, self.base)
    }
}
