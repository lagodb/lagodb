//! PostgreSQL OID to Iceberg `TableIdent` identity conversion.
//!
//! PostgreSQL's authoritative identity for a table is `pg_sys::Oid`. Iceberg
//! requires a `TableIdent` (`NamespaceIdent` + table name). These are two
//! disjoint naming systems and must not be conflated:
//!
//! * Stuffing PG namespace OIDs into `NamespaceIdent::new(...)` and PG
//!   relfilenumbers into the table name forges Iceberg identity out of
//!   unrelated PG fields. It also spreads the conversion across every call
//!   site, which silently encodes the assumption that "ident shape" is part
//!   of the public contract.
//! * The right shape is a single converter, [`IcebergTableId`], that owns the
//!   one-way `Oid -> TableIdent` mapping used purely as an opaque, stable
//!   handle inside iceberg-lite. The Iceberg side never observes PG OIDs in
//!   the identifier surface; it sees a synthetic `pg.<oid>` ident and treats
//!   it as opaque, exactly as it would a real catalog identifier.
//!
//! The external JDBC catalog projects PostgreSQL names through SQL views.
//! That public naming contract does not change these opaque internal handles.

use iceberg_lite::catalog::{NamespaceIdent, TableIdent};
use pgrx::pg_sys;

/// Single namespace marker used for every PG-derived Iceberg `TableIdent`.
///
/// The marker is intentionally not a real PG schema name. `IcebergTableId`
/// is an opaque handle inside iceberg-lite, not a catalog mapping; using a
/// fixed marker prevents call sites from accidentally treating the namespace
/// segment as semantic data (e.g. a PG schema name or schema OID).
const PG_NAMESPACE_MARKER: &str = "pg";

/// Stable, opaque Iceberg `TableIdent` derived from a PostgreSQL relation
/// OID.
///
/// All construction of Iceberg identifiers from PostgreSQL state goes
/// through this type. Call sites pass a `pg_sys::Oid` and receive a handle
/// that knows how to project itself into iceberg-lite's APIs; they never
/// hand-build `NamespaceIdent` / `TableIdent` from unrelated PG fields such
/// as `namespace_oid` or `relfilenumber`.
#[derive(Debug, Clone)]
pub(in crate::managed_table) struct IcebergTableId(TableIdent);

impl IcebergTableId {
    /// Build the canonical Iceberg ident for a PostgreSQL relation OID.
    pub(in crate::managed_table) fn for_relation(relid: pg_sys::Oid) -> Self {
        let ident = TableIdent::new(
            NamespaceIdent::new(PG_NAMESPACE_MARKER.to_string()),
            u32::from(relid).to_string(),
        );
        Self(ident)
    }

    /// Borrow the underlying `TableIdent` for use with iceberg-lite APIs
    /// that take a reference (e.g. `Catalog::load_table`).
    pub(in crate::managed_table) fn as_table_ident(&self) -> &TableIdent {
        &self.0
    }

    /// Consume the wrapper and yield the owned `TableIdent` for APIs that
    /// take ownership (e.g. `Table::builder().identifier(...)`).
    pub(in crate::managed_table) fn into_table_ident(self) -> TableIdent {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iceberg_table_id_is_stable_for_same_oid() {
        let oid = pg_sys::Oid::from(42_u32);
        let a = IcebergTableId::for_relation(oid);
        let b = IcebergTableId::for_relation(oid);
        assert_eq!(a.as_table_ident(), b.as_table_ident());
    }

    #[test]
    fn iceberg_table_id_distinguishes_oids() {
        let a = IcebergTableId::for_relation(pg_sys::Oid::from(1_u32));
        let b = IcebergTableId::for_relation(pg_sys::Oid::from(2_u32));
        assert_ne!(a.as_table_ident(), b.as_table_ident());
    }
}
