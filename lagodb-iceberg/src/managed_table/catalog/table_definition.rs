//! PostgreSQL catalog definition to Iceberg table-definition lowering.

use iceberg_lite::spec::{Schema, UnboundPartitionSpec};
use lagodb_core::handles::{PartitionKey, RelationHandle};
use pgrx::pg_sys;

use crate::managed_table::ManagedResult;
use crate::schema::RelationLayout;

use super::partition_lowering::PgPartitionSpecAdapter;
use super::schema_builder::ManagedSchema;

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
