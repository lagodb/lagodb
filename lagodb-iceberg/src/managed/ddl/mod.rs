//! Managed-table DDL orchestration and PostgreSQL-to-Iceberg definition lowering.

pub(super) mod create;
pub(super) mod definition;
pub(super) mod drop;
pub(super) mod properties;
pub(super) mod schema_evolution;
pub(super) mod truncate;
