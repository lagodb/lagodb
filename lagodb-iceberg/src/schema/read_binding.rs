//! Relation-bound Iceberg → PostgreSQL schema read bindings.
//!
//! [`ReadSchemaBinding`] pairs an Iceberg storage projection with its compiled
//! PostgreSQL column decoder. Managed and Foreign Iceberg representation rules
//! are selected explicitly from [`IcebergTableKind`] during construction, never
//! guessed from `(DataType, Oid)` and never evaluated in the row loop.

use std::sync::Arc;

use arrow_schema::{DataType, FieldRef};
use iceberg_lite::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use lagodb_arrow::{
    ArrowColumnDecoder, JsonbReadBinding, ReadBinding, ReadColumnBinding,
    ReadRepresentation,
};
use lagodb_core::datum::PgType;
use pgrx::pg_sys;

use super::IcebergTableKind;
use super::iceberg::{IcebergFieldExt, IcebergSchemaExt, is_native_scalar};
use super::projection::{SlotProjection, StorageProjection};
use super::relation::RelationLayout;
use crate::error::{IcebergError, IcebergResult};

/// A storage projection paired with its compiled PostgreSQL decoder.
pub(crate) struct ReadSchemaBinding {
    read: StorageProjection,
    decoder: ArrowColumnDecoder,
}

impl ReadSchemaBinding {
    /// Bind all live relation columns to their relation-shaped slot positions.
    pub(crate) fn bind_full(
        kind: IcebergTableKind,
        schema: Arc<IcebergSchema>,
        layout: &RelationLayout,
    ) -> IcebergResult<Self> {
        let len = layout.live_count();
        let mut field_ids = Vec::with_capacity(len);
        let mut columns = Vec::with_capacity(len);
        for (source_column, col) in layout.live_columns().enumerate() {
            let field = schema.require_field_by_name(col.name())?;
            columns.push(Self::bind_column(
                kind,
                field,
                col.pg_type(),
                source_column,
                col.slot_index(),
            )?);
            field_ids.push(field.id);
        }
        Ok(Self {
            read: StorageProjection::from_field_ids(
                schema,
                field_ids.into_boxed_slice(),
            ),
            decoder: ArrowColumnDecoder::new(columns),
        })
    }

    /// Bind an already ordered, unique base-attribute subset to a relation-shaped slot.
    pub(crate) fn bind_relation_projection(
        kind: IcebergTableKind,
        schema: Arc<IcebergSchema>,
        layout: &RelationLayout,
        attnos: &[pg_sys::AttrNumber],
    ) -> IcebergResult<Self> {
        if attnos.is_empty() {
            return Ok(Self::empty(schema));
        }
        let mut field_ids = Vec::with_capacity(attnos.len());
        let mut columns = Vec::with_capacity(attnos.len());
        for (source_column, &attno) in attnos.iter().enumerate() {
            let col = layout.live_column(attno)?;
            let field = schema.require_field_by_name(col.name())?;
            columns.push(Self::bind_column(
                kind,
                field,
                col.pg_type(),
                source_column,
                col.slot_index(),
            )?);
            field_ids.push(field.id);
        }
        Ok(Self {
            read: StorageProjection::from_field_ids(
                schema,
                field_ids.into_boxed_slice(),
            ),
            decoder: ArrowColumnDecoder::new(columns),
        })
    }

    /// Bind selected attributes to the actual output scan-slot layout.
    pub(crate) fn bind_projection(
        kind: IcebergTableKind,
        schema: Arc<IcebergSchema>,
        layout: &RelationLayout,
        projection: &SlotProjection,
        slot_attr_types: &[(pg_sys::Oid, i32)],
    ) -> IcebergResult<Self> {
        let projected = projection.columns();
        if projected.is_empty() {
            return Ok(Self::empty(schema));
        }
        let mut field_ids = Vec::with_capacity(projected.len());
        let mut columns = Vec::with_capacity(projected.len());
        for (source_column, entry) in projected.iter().enumerate() {
            let col = layout.live_column(entry.attno())?;
            let field = schema.require_field_by_name(col.name())?;
            let destination = entry.destination();
            let &(target_oid, target_typmod) = slot_attr_types
                .get(destination)
                .ok_or(IcebergError::InvariantViolated(
                    "ReadSchemaBinding: projected destination is outside the slot width",
                ))?;
            columns.push(Self::bind_column(
                kind,
                field,
                PgType::new(target_oid, target_typmod),
                source_column,
                destination,
            )?);
            field_ids.push(field.id);
        }
        Ok(Self {
            read: StorageProjection::from_field_ids(
                schema,
                field_ids.into_boxed_slice(),
            ),
            decoder: ArrowColumnDecoder::new(columns),
        })
    }

    fn empty(schema: Arc<IcebergSchema>) -> Self {
        Self {
            read: StorageProjection::empty(schema),
            decoder: ArrowColumnDecoder::new(Vec::new()),
        }
    }

    fn bind_column(
        kind: IcebergTableKind,
        field: &NestedField,
        pg_type: PgType,
        source_column: usize,
        destination: usize,
    ) -> IcebergResult<ReadColumnBinding> {
        let arrow_field = Arc::new(field.to_projection_field()?);
        let binding = match kind {
            IcebergTableKind::Managed => {
                Self::bind_managed_field(arrow_field, pg_type)?
            }
            IcebergTableKind::Foreign => {
                Self::bind_foreign_field(field, arrow_field, pg_type)?
            }
        };
        // SAFETY: Only `IcebergTableKind::Managed` selects `Int32AsInt2`,
        // `Int64AsOid`, `IntervalStructI64`, `PrevalidatedJsonText`, or
        // `PgTextInput`, all of whose domains and NUL-free output invariants
        // are established by Managed Iceberg writers. `IcebergTableKind::Foreign`
        // binds exclusively through `Canonical`, `TimestampNanosFloor`, and
        // checked `JsonbReadBinding`.
        Ok(unsafe { ReadColumnBinding::bind(binding, source_column, destination) }?)
    }

    fn bind_managed_field(
        arrow_field: FieldRef,
        pg_type: PgType,
    ) -> IcebergResult<ReadBinding> {
        let base = pg_type.base();
        if let Some(element) = base.element() {
            let DataType::List(child) = arrow_field.data_type() else {
                return Ok(ReadBinding::bind(
                    arrow_field,
                    pg_type,
                    ReadRepresentation::Canonical,
                )?);
            };
            let child_binding = Self::bind_managed_field(Arc::clone(child), element)?;
            return Ok(ReadBinding::list(arrow_field, pg_type, child_binding)?);
        }
        if base.is_composite() {
            let DataType::Struct(children) = arrow_field.data_type() else {
                return Ok(ReadBinding::bind(
                    arrow_field,
                    pg_type,
                    ReadRepresentation::Canonical,
                )?);
            };
            let attributes = base.composite_fields();
            if children.len() != attributes.len() {
                return Ok(ReadBinding::composite(
                    arrow_field,
                    pg_type,
                    Box::new([]),
                )?);
            }
            let members = children
                .iter()
                .zip(attributes)
                .map(|(child, attr)| {
                    Ok((
                        attr.index,
                        Self::bind_managed_field(Arc::clone(child), attr.pg_type)?,
                    ))
                })
                .collect::<IcebergResult<Box<[_]>>>()?;
            return Ok(ReadBinding::composite(arrow_field, pg_type, members)?);
        }

        let repr = match base.oid {
            pg_sys::INTERVALOID => ReadRepresentation::IntervalStructI64,
            _ if base.is_object_id() => ReadRepresentation::Int64AsOid,
            pg_sys::INT2OID => ReadRepresentation::Int32AsInt2,
            pg_sys::JSONOID | pg_sys::JSONBOID => {
                ReadRepresentation::PrevalidatedJsonText
            }
            _ if !is_native_scalar(base) => ReadRepresentation::PgTextInput,
            _ => ReadRepresentation::Canonical,
        };
        Ok(ReadBinding::bind(arrow_field, pg_type, repr)?)
    }

    fn bind_foreign_field(
        field: &NestedField,
        arrow_field: FieldRef,
        pg_type: PgType,
    ) -> IcebergResult<ReadBinding> {
        match field.field_type.as_ref() {
            Type::Struct(_) | Type::Map(_) => {
                if pg_type.oid != pg_sys::JSONBOID {
                    return Ok(ReadBinding::bind(
                        arrow_field,
                        pg_type,
                        ReadRepresentation::Canonical,
                    )?);
                }
                Ok(ReadBinding::from_jsonb(JsonbReadBinding::from_field(
                    &arrow_field,
                )?))
            }
            Type::List(list)
                if !matches!(
                    list.element_field.field_type.as_ref(),
                    Type::Primitive(_)
                ) =>
            {
                if pg_type.oid != pg_sys::JSONBOID {
                    return Ok(ReadBinding::bind(
                        arrow_field,
                        pg_type,
                        ReadRepresentation::Canonical,
                    )?);
                }
                Ok(ReadBinding::from_jsonb(JsonbReadBinding::from_field(
                    &arrow_field,
                )?))
            }
            Type::List(list) => {
                let (Some(element), DataType::List(child)) =
                    (pg_type.element(), arrow_field.data_type())
                else {
                    return Ok(ReadBinding::bind(
                        arrow_field,
                        pg_type,
                        ReadRepresentation::Canonical,
                    )?);
                };
                let child_binding = Self::bind_foreign_field(
                    &list.element_field,
                    Arc::clone(child),
                    element,
                )?;
                Ok(ReadBinding::list(arrow_field, pg_type, child_binding)?)
            }
            Type::Primitive(
                PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs,
            ) => Ok(ReadBinding::bind(
                arrow_field,
                pg_type,
                ReadRepresentation::TimestampNanosFloor,
            )?),
            Type::Primitive(_) | Type::Variant(_) => Ok(ReadBinding::bind(
                arrow_field,
                pg_type,
                ReadRepresentation::Canonical,
            )?),
        }
    }

    pub(crate) fn into_parts(self) -> (StorageProjection, ArrowColumnDecoder) {
        (self.read, self.decoder)
    }
}
