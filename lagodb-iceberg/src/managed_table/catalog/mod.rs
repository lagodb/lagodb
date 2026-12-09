//! PostgreSQL and Iceberg catalog primitives for managed tables.
//!
//! This layer owns AM identity, the local `iceberg.iceberg_metadata` catalog
//! table, PostgreSQL-to-Iceberg table identity, and narrow `iceberg-lite`
//! catalog adapters. High-level DDL execution lives in `managed_table::ddl`.

mod access_method;
pub(super) mod adapter;
pub(super) mod identity;
pub(super) mod metadata_table;

// AM identity is the one cross-cutting concept every layer of this crate
// reaches for, so it is the only re-export hoisted to the `catalog` facade.
// All other items must be referenced through their owning submodule, so that
// the module hierarchy makes the domain boundaries explicit at call sites.
pub(super) use access_method::{IcebergAccessMethod, IcebergRelationExt};
