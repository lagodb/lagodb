//! Shared PostgreSQL/Iceberg schema layout, projection, and read/write bindings.

mod iceberg;
mod projection;
mod read_binding;
mod relation;
mod write_binding;

pub(crate) use iceberg::IcebergTypeExt;
pub(crate) use projection::{ProjectedAttribute, SlotProjection, StorageProjection};
pub(crate) use read_binding::ReadSchemaBinding;
pub(crate) use relation::{LiveColumn, RelationLayout};
pub(crate) use write_binding::WriteSchemaBinding;

/// Distinguishes Managed Iceberg tables (which own widened `int2`/`OID`,
/// `interval` struct, `PgTextIo`, and JSON text representations) from Foreign
/// Iceberg tables (which map external schemas strictly through `Canonical`,
/// `TimestampNanosFloor` / `TimestampMicrosAsNanos`, and container JSONB).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IcebergTableKind {
    Managed,
    Foreign,
}
