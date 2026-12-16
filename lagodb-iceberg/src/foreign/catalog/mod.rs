//! Catalog identities, sessions, adapters, and publication requests.

mod backend;
mod key;
mod rest;
mod session;
mod sqlite;

pub(in crate::foreign) use backend::{
    CatalogChange, ForeignCatalog, PreparedCatalogPublication,
};
pub(in crate::foreign) use key::{CatalogAccessIdentity, RemoteTableKey};
pub(in crate::foreign) use session::{
    BoundCatalogTable, CatalogRuntimeConfig, CatalogSession, ResolvedCatalogConfig,
};
