//! Relation-bound PostgreSQL → Iceberg schema write bindings and nested JSONB
//! write defaults.
//!
//! [`WriteSchemaBinding`] covers every Iceberg output field in canonical schema
//! order and is consumed by the write layer's buffer. Managed and Foreign
//! Iceberg storage representations are selected explicitly from
//! [`IcebergTableKind`] during construction, never in the row loop.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, Schema as ArrowSchema};
use iceberg_lite::spec::{
    Literal, NestedField, PrimitiveLiteral, PrimitiveType, Schema as IcebergSchema,
    Type,
};
use lagodb_arrow::{
    JsonbWriteBinding, JsonbWriteDefault, JsonbWriteDefaults, SlotWriteColumnBinding,
    WriteBinding, WriteRepresentation,
};
use lagodb_core::datum::PgType;
use pgrx::pg_sys;

use super::IcebergTableKind;
use super::iceberg::{IcebergSchemaExt, is_native_scalar};
use super::relation::{LiveColumn, RelationLayout};
use crate::error::{IcebergError, IcebergResult};

/// Output schema and source-bound column bindings, without runtime builder state.
pub(crate) struct WriteSchemaBinding {
    schema: Arc<ArrowSchema>,
    columns: Box<[SlotWriteColumnBinding]>,
}

impl WriteSchemaBinding {
    /// Bind every Iceberg field in schema order before constructing the buffer.
    pub(crate) fn bind(
        kind: IcebergTableKind,
        schema: &IcebergSchema,
        layout: &RelationLayout,
    ) -> IcebergResult<Self> {
        let fields = schema.as_struct().fields();
        let mut sources_by_field_id: HashMap<i32, &LiveColumn> =
            HashMap::with_capacity(layout.live_count());
        for col in layout.live_columns() {
            let field = schema.require_field_by_name(col.name())?;
            sources_by_field_id.insert(field.id, col);
        }
        if fields.len() != sources_by_field_id.len() {
            return Err(IcebergError::InvariantViolated(
                "Iceberg writes require an exact relation-to-storage field mapping",
            ));
        }
        let arrow_schema = Arc::new(schema.to_arrow_schema()?);
        let slot_width = layout.slot_width();
        let columns = fields
            .iter()
            .zip(arrow_schema.fields())
            .map(|(field, arrow_field)| {
                let col = sources_by_field_id.get(&field.id).ok_or(
                    IcebergError::InvariantViolated(
                        "Iceberg writes require a relation source for every storage field",
                    ),
                )?;
                let binding =
                    WriteField::new(field).bind(kind, arrow_field, col.pg_type())?;
                Ok(SlotWriteColumnBinding::bind(
                    binding,
                    col.slot_index(),
                    slot_width,
                )?)
            })
            .collect::<IcebergResult<Box<[_]>>>()?;
        Ok(Self {
            schema: arrow_schema,
            columns,
        })
    }

    pub(crate) fn into_parts(
        self,
    ) -> (Arc<ArrowSchema>, Box<[SlotWriteColumnBinding]>) {
        (self.schema, self.columns)
    }
}

struct WriteField<'a>(&'a NestedField);

impl<'a> WriteField<'a> {
    const fn new(field: &'a NestedField) -> Self {
        Self(field)
    }

    fn bind(
        &self,
        kind: IcebergTableKind,
        arrow_field: &FieldRef,
        pg_type: PgType,
    ) -> IcebergResult<WriteBinding> {
        match kind {
            IcebergTableKind::Managed => self.bind_managed(arrow_field, pg_type),
            IcebergTableKind::Foreign => self.bind_foreign(arrow_field, pg_type),
        }
    }

    fn bind_managed(
        &self,
        arrow_field: &FieldRef,
        pg_type: PgType,
    ) -> IcebergResult<WriteBinding> {
        let base = pg_type.base();
        if let Some(element) = base.element() {
            let (Type::List(list), DataType::List(child_arrow)) =
                (self.0.field_type.as_ref(), arrow_field.data_type())
            else {
                return Ok(WriteBinding::bind(
                    Arc::clone(arrow_field),
                    pg_type,
                    WriteRepresentation::Canonical,
                )?);
            };
            let child_binding =
                Self::new(&list.element_field).bind_managed(child_arrow, element)?;
            return Ok(WriteBinding::list(
                Arc::clone(arrow_field),
                pg_type,
                child_binding,
            )?);
        }

        if base.is_composite() {
            let (Type::Struct(structure), DataType::Struct(children)) =
                (self.0.field_type.as_ref(), arrow_field.data_type())
            else {
                return Ok(WriteBinding::bind(
                    Arc::clone(arrow_field),
                    pg_type,
                    WriteRepresentation::Canonical,
                )?);
            };
            let attributes = base.composite_fields();
            if children.len() != attributes.len()
                || structure.fields().len() != attributes.len()
            {
                return Ok(WriteBinding::composite(
                    Arc::clone(arrow_field),
                    pg_type,
                    Box::new([]),
                )?);
            }
            let members = structure
                .fields()
                .iter()
                .zip(children.iter())
                .zip(attributes)
                .map(|((ice_child, arrow_child), attr)| {
                    Ok((
                        attr.index,
                        Self::new(ice_child)
                            .bind_managed(arrow_child, attr.pg_type)?,
                    ))
                })
                .collect::<IcebergResult<Box<[_]>>>()?;
            return Ok(WriteBinding::composite(
                Arc::clone(arrow_field),
                pg_type,
                members,
            )?);
        }

        let repr = match base.oid {
            pg_sys::INTERVALOID => WriteRepresentation::IntervalStructI64,
            _ if base.is_object_id() => WriteRepresentation::OidAsInt64,
            pg_sys::INT2OID => WriteRepresentation::Int2AsInt32,
            pg_sys::JSONOID | pg_sys::JSONBOID => WriteRepresentation::JsonText,
            _ if !is_native_scalar(base) => WriteRepresentation::PgTextOutput,
            _ => WriteRepresentation::Canonical,
        };
        Ok(WriteBinding::bind(Arc::clone(arrow_field), pg_type, repr)?)
    }

    fn bind_foreign(
        &self,
        arrow_field: &FieldRef,
        pg_type: PgType,
    ) -> IcebergResult<WriteBinding> {
        match self.0.field_type.as_ref() {
            Type::Struct(_) | Type::Map(_) => {
                if pg_type.oid != pg_sys::JSONBOID {
                    return Ok(WriteBinding::bind(
                        Arc::clone(arrow_field),
                        pg_type,
                        WriteRepresentation::Canonical,
                    )?);
                }
                let nested = JsonbWriteBinding::from_field(arrow_field)?
                    .with_defaults(self.defaults()?)?;
                Ok(WriteBinding::from_jsonb(nested))
            }
            Type::List(list)
                if !matches!(
                    list.element_field.field_type.as_ref(),
                    Type::Primitive(_)
                ) =>
            {
                if pg_type.oid != pg_sys::JSONBOID {
                    return Ok(WriteBinding::bind(
                        Arc::clone(arrow_field),
                        pg_type,
                        WriteRepresentation::Canonical,
                    )?);
                }
                let nested = JsonbWriteBinding::from_field(arrow_field)?
                    .with_defaults(self.defaults()?)?;
                Ok(WriteBinding::from_jsonb(nested))
            }
            Type::List(list) => {
                let (Some(element), DataType::List(child_arrow)) =
                    (pg_type.element(), arrow_field.data_type())
                else {
                    return Ok(WriteBinding::bind(
                        Arc::clone(arrow_field),
                        pg_type,
                        WriteRepresentation::Canonical,
                    )?);
                };
                let child_binding = Self::new(&list.element_field)
                    .bind_foreign(child_arrow, element)?;
                Ok(WriteBinding::list(
                    Arc::clone(arrow_field),
                    pg_type,
                    child_binding,
                )?)
            }
            Type::Primitive(
                PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs,
            ) => Ok(WriteBinding::bind(
                Arc::clone(arrow_field),
                pg_type,
                WriteRepresentation::TimestampMicrosAsNanos,
            )?),
            Type::Primitive(_) | Type::Variant(_) => Ok(WriteBinding::bind(
                Arc::clone(arrow_field),
                pg_type,
                WriteRepresentation::Canonical,
            )?),
        }
    }

    fn defaults(&self) -> IcebergResult<JsonbWriteDefaults> {
        let children = match self.0.field_type.as_ref() {
            Type::Struct(s) => s
                .fields()
                .iter()
                .map(|f| Self::new(f).defaults())
                .collect::<IcebergResult<Vec<_>>>()?,
            Type::List(l) => vec![Self::new(&l.element_field).defaults()?],
            Type::Map(m) => vec![
                Self::new(&m.key_field).defaults()?,
                Self::new(&m.value_field).defaults()?,
            ],
            _ => Vec::new(),
        };
        Ok(JsonbWriteDefaults {
            value: self
                .0
                .write_default
                .as_ref()
                .map(Self::literal)
                .transpose()?,
            children,
        })
    }

    fn literal(value: &Literal) -> IcebergResult<JsonbWriteDefault> {
        use JsonbWriteDefault as D;
        Ok(match value {
            Literal::Primitive(value) => match value {
                PrimitiveLiteral::Boolean(v) => D::Boolean(*v),
                PrimitiveLiteral::Int(v) => D::Int(*v),
                PrimitiveLiteral::Long(v) => D::Long(*v),
                PrimitiveLiteral::Float(v) => D::Float(v.0),
                PrimitiveLiteral::Double(v) => D::Double(v.0),
                PrimitiveLiteral::String(v) => D::String(v.as_str().into()),
                PrimitiveLiteral::Binary(v) => D::Binary(v.as_slice().into()),
                PrimitiveLiteral::Int128(v) => D::Decimal(*v),
                PrimitiveLiteral::UInt128(v) => D::Binary(v.to_be_bytes().into()),
                PrimitiveLiteral::AboveMax | PrimitiveLiteral::BelowMin => {
                    return Err(IcebergError::UnsupportedColumnType(
                        "out-of-range sentinel is not a write default".into(),
                    ));
                }
            },
            Literal::Struct(v) => D::Struct(
                v.iter()
                    .map(|v| v.map(Self::literal).transpose())
                    .collect::<IcebergResult<_>>()?,
            ),
            Literal::List(v) => D::List(
                v.iter()
                    .map(|v| v.as_ref().map(Self::literal).transpose())
                    .collect::<IcebergResult<_>>()?,
            ),
            Literal::Map(v) => D::Map(
                v.clone()
                    .into_iter()
                    .map(|(k, v)| {
                        Ok((
                            Self::literal(&k)?,
                            v.as_ref().map(Self::literal).transpose()?,
                        ))
                    })
                    .collect::<IcebergResult<_>>()?,
            ),
        })
    }
}
