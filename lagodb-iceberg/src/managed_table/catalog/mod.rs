mod access_method;
pub(super) mod bridge;
pub(super) mod error;
mod introspection;
pub(super) mod local_storage;
pub(super) mod metadata_table;
pub(super) mod schema_evolution;
mod sql_api;
pub(super) mod table_creation;
pub(super) mod table_drop;
pub(super) mod table_location;
pub(super) mod table_properties;
pub(super) mod table_truncate;

// Managed type policy and schema construction remain provider-owned.
pub(super) mod numeric_type;
mod partition_lowering;
mod schema_builder;
mod table_definition;
mod type_mapping;

// AM identity is the one cross-cutting concept every layer of this crate
// reaches for, so it is the only re-export hoisted to the `catalog` facade.
// All other items must be referenced through their owning submodule, so that
// the module hierarchy makes the domain boundaries explicit at call sites.
pub(super) use access_method::{IcebergAccessMethod, IcebergRelationExt};
