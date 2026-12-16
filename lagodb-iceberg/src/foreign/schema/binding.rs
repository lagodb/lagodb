use iceberg_lite::spec::{
    NestedFieldRef, PrimitiveType, Schema as IcebergSchema, TableMetadata, Type,
};
use lagodb_core::handles::RelationHandle;
use pgrx::pg_sys;

use super::type_mapping::ForeignType;
use crate::foreign::error::IcebergFdwError;
use crate::foreign::options::ForeignTableIdentity;
use crate::schema::{LiveColumn, RelationLayout};

/// PostgreSQL columns admitted for the foreign definition and current scan.
pub(crate) struct ForeignSchemaBinding {
    layout: RelationLayout,
}

impl ForeignSchemaBinding {
    /// CREATE FOREIGN TABLE admits a column subset, and a local nullable
    /// column may map a required field for reads. Declared names and types are
    /// checked against the definition schema; later remote or local schema
    /// changes are detected when a scan or write binds the relation.
    ///
    /// A local NOT NULL is the exception: PostgreSQL's planner trusts a valid
    /// NOT NULL before any FDW callback runs (it folds `IS NULL` on such a
    /// column to constant false and drops `IS NOT NULL`), so execution-time
    /// binding cannot detect a wrong declaration. At creation it must name a
    /// required field in both the definition schema and the current schema.
    /// After creation, keeping planner-visible constraints synchronized with
    /// independently evolving remote metadata is the user's responsibility.
    pub(in crate::foreign) fn validate_definition(
        &self,
        metadata: &TableMetadata,
        identity: &ForeignTableIdentity,
    ) -> Result<(), IcebergFdwError> {
        let definition = identity.definition_schema(metadata)?;
        let current = metadata.current_schema();
        for local in self.layout.live_columns() {
            self.validate_column(local, definition, false)?;
            if local.is_required() && definition.schema_id() != current.schema_id() {
                let remote = Self::remote_field(local, current)?;
                Self::validate_required(local, remote)?;
            }
        }
        Ok(())
    }

    /// UPDATE rewrites the complete PG row, including columns absent from SET.
    /// Native timestamp values lose nanoseconds when materialized in PG;
    /// structs, maps and complex lists use JSONB and preserve that precision.
    pub(in crate::foreign) fn validate_update(
        schema: &IcebergSchema,
    ) -> Result<(), IcebergFdwError> {
        for field in schema.as_struct().fields() {
            let value_type = match field.field_type.as_ref() {
                Type::List(list) => list.element_field.field_type.as_ref(),
                value_type => value_type,
            };
            if matches!(
                value_type,
                Type::Primitive(
                    PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs
                )
            ) {
                return Err(IcebergFdwError::LossyTimestampUpdate {
                    column: field.name.clone(),
                });
            }
        }
        Ok(())
    }

    pub(crate) fn new(
        relation: &RelationHandle<'_>,
    ) -> Result<Self, IcebergFdwError> {
        Ok(Self {
            layout: RelationLayout::from_relation(relation)?,
        })
    }

    /// Validate only query dependencies, including predicate-only columns.
    pub(crate) fn validate_read(
        &self,
        metadata: &TableMetadata,
        identity: &ForeignTableIdentity,
        columns: impl Iterator<Item = pg_sys::AttrNumber>,
    ) -> Result<(), IcebergFdwError> {
        let definition = identity.definition_schema(metadata)?;
        let current = metadata.current_schema();
        for attno in columns {
            let local = self.layout.live_column(attno)?;
            self.validate_column(local, definition, false)?;
            if definition.schema_id() != current.schema_id() {
                self.validate_column(local, current, false)?;
            }
        }
        Ok(())
    }

    /// Writes retain the complete, canonical current-schema contract.
    pub(in crate::foreign) fn validate_write(
        &self,
        schema: &IcebergSchema,
    ) -> Result<(), IcebergFdwError> {
        if self.layout.live_columns().len() != schema.as_struct().fields().len() {
            return Err(IcebergFdwError::SchemaContractMismatch {
                detail: format!(
                    "local relation has {} live columns but Iceberg schema {} has {} fields",
                    self.layout.live_columns().len(),
                    schema.schema_id(),
                    schema.as_struct().fields().len(),
                ),
            });
        }
        for local in self.layout.live_columns() {
            self.validate_column(local, schema, true)?;
        }
        Ok(())
    }

    /// Validate query dependencies against the foreign schema contract and
    /// report whether every requested column can run on the columnar scan path
    /// (which has no PostgreSQL input conversion at the scan edge).
    pub(crate) fn validate_columnar_read(
        &self,
        metadata: &TableMetadata,
        identity: &ForeignTableIdentity,
        columns: impl Iterator<Item = pg_sys::AttrNumber>,
    ) -> Result<bool, IcebergFdwError> {
        let definition = identity.definition_schema(metadata)?;
        let current = metadata.current_schema();
        let evolved = definition.schema_id() != current.schema_id();
        let mut columnar_supported = true;
        for attno in columns {
            let local = self.layout.live_column(attno)?;
            let definition_field = self.validate_column(local, definition, false)?;
            let current_field = if evolved {
                self.validate_column(local, current, false)?
            } else {
                definition_field
            };
            if columnar_supported {
                let local_type = local.pg_type();
                columnar_supported = ForeignType::new(&current_field.field_type)
                    .accepts(local_type.oid, local_type.typmod);
            }
        }
        Ok(columnar_supported)
    }

    fn validate_column<'a>(
        &self,
        local: &LiveColumn,
        schema: &'a IcebergSchema,
        writable: bool,
    ) -> Result<&'a NestedFieldRef, IcebergFdwError> {
        let remote = Self::remote_field(local, schema)?;
        ForeignType::new(&remote.field_type).validate(
            local.name(),
            local.pg_type(),
            writable,
        )?;
        if writable {
            Self::validate_nullability(local, remote)?;
        } else {
            Self::validate_required(local, remote)?;
        }
        Ok(remote)
    }

    fn remote_field<'a>(
        local: &LiveColumn,
        schema: &'a IcebergSchema,
    ) -> Result<&'a NestedFieldRef, IcebergFdwError> {
        schema
            .as_struct()
            .field_by_name(local.name())
            .ok_or_else(|| IcebergFdwError::SchemaContractMismatch {
                detail: format!(
                    "local column {:?} is absent from Iceberg schema {}",
                    local.name(),
                    schema.schema_id()
                ),
            })
    }

    /// Reads accept a nullable local column over a required field.
    fn validate_required(
        local: &LiveColumn,
        remote: &NestedFieldRef,
    ) -> Result<(), IcebergFdwError> {
        if local.is_required() {
            Self::validate_nullability(local, remote)?;
        }
        Ok(())
    }

    fn validate_nullability(
        local: &LiveColumn,
        remote: &NestedFieldRef,
    ) -> Result<(), IcebergFdwError> {
        if local.is_required() != remote.required {
            return Err(IcebergFdwError::SchemaContractMismatch {
                detail: format!(
                    "column {:?} has local NOT NULL={} but Iceberg required={}",
                    local.name(),
                    local.is_required(),
                    remote.required,
                ),
            });
        }
        Ok(())
    }

    pub(crate) fn layout(&self) -> &RelationLayout {
        &self.layout
    }

    pub(crate) fn into_relation_layout(self) -> RelationLayout {
        self.layout
    }
}
