//! PostgreSQL catalog definition to Iceberg table-definition lowering.

pub(in crate::managed_table) mod numeric_type;
mod partition_lowering;
pub(super) mod schema_builder;
pub(in crate::managed_table) mod type_mapping;

use iceberg_lite::spec::{Schema, UnboundPartitionSpec};
use lagodb_core::handles::{PartitionKey, RelationHandle};
use pgrx::pg_sys;

use crate::managed_table::ManagedResult;
use crate::schema::RelationLayout;

use self::partition_lowering::PgPartitionSpecAdapter;
use self::schema_builder::ManagedSchema;

/// Fully validated metadata needed to create one managed Iceberg table.
pub(super) struct ManagedTableDefinition {
    schema: Schema,
    partition_spec: UnboundPartitionSpec,
}

impl ManagedTableDefinition {
    pub(super) fn build(
        rel: &RelationHandle<'_>,
        partition_spec: Option<&pg_sys::PartitionSpec>,
    ) -> ManagedResult<Self> {
        let layout = RelationLayout::from_relation(rel)?;
        let schema = ManagedSchema::from_layout(&layout)?;
        let partition_spec = match partition_spec {
            Some(spec) => PartitionKey::analyze(rel, spec, |key| {
                PgPartitionSpecAdapter::new(rel, &layout, &schema, key).build()
            })?,
            None => UnboundPartitionSpec::default(),
        };
        Ok(Self {
            schema,
            partition_spec,
        })
    }

    pub(super) fn into_parts(self) -> (Schema, UnboundPartitionSpec) {
        (self.schema, self.partition_spec)
    }
}
