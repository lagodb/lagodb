//! Stable identities for remote Iceberg catalogs and tables under PostgreSQL
//! access rules.

use std::cmp::Ordering;

use iceberg_lite::catalog::TableIdent;
use pgrx::pg_sys;

use crate::foreign::options::ForeignIdentifier;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(in crate::foreign) struct CatalogAccessIdentity {
    pub(in crate::foreign) server_oid: pg_sys::Oid,
    pub(in crate::foreign) effective_user: pg_sys::Oid,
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::foreign) struct RemoteTableKey {
    catalog: CatalogAccessIdentity,
    table: TableIdent,
}

impl PartialOrd for RemoteTableKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RemoteTableKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.catalog
            .cmp(&other.catalog)
            .then_with(|| self.table.cmp(&other.table))
    }
}

impl RemoteTableKey {
    pub(in crate::foreign) fn new(
        catalog: CatalogAccessIdentity,
        table: TableIdent,
    ) -> Self {
        Self { catalog, table }
    }

    pub(in crate::foreign) fn catalog_identity(&self) -> &CatalogAccessIdentity {
        &self.catalog
    }

    pub(in crate::foreign) fn table(&self) -> &TableIdent {
        &self.table
    }

    pub(in crate::foreign) fn publication_name(&self) -> String {
        ForeignIdentifier::table_path(&self.table)
    }
}
