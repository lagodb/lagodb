//! PostgreSQL → Arrow column/field bindings (`WriteBinding`) and explicit
//! storage representations (`WriteRepresentation`).
//!
//! `WriteBinding` retains the full target `FieldRef` (including the string
//! layout, `Binary` vs `LargeBinary`, and exact `Timestamp` timezone
//! strings) and binds explicit storage representations supplied by providers.

use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, TimeUnit};
use lagodb_core::datum::{Decimal128NumericCodec, PgType};
use pgrx::pg_sys;

use crate::error::{ArrowConversionError, ArrowConversionResult};
use crate::interval::is_interval_struct_i64;
use crate::jsonb::JsonbWriteBinding;

use super::scalar::StringLayout;

/// Explicit write-side storage representation selected by the owning provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteRepresentation {
    /// Direct canonical mapping between PostgreSQL and Arrow types (including
    /// canonical `List` and composite `Struct` recursion when bound through
    /// [`WriteBinding::bind`]).
    Canonical,
    /// Widens PostgreSQL `int2` into Arrow `Int32`.
    Int2AsInt32,
    /// Widens PostgreSQL object-ID types (`oid`, `regclass`, ...) into `Int64`.
    OidAsInt64,
    /// Encodes PostgreSQL `interval` into a 3-field `(months, days, microseconds)`
    /// non-null `Int64` Arrow `Struct`.
    IntervalStructI64,
    /// Formats a PostgreSQL datum via its type output function into any Arrow
    /// string layout.
    PgTextOutput,
    /// Writes PostgreSQL `json` or `jsonb` as JSON text into any Arrow
    /// string layout.
    JsonText,
    /// Scales PostgreSQL microsecond `timestamp` / `timestamptz` by 1000 into
    /// an external `Timestamp(Nanosecond, tz)` target field.
    TimestampMicrosAsNanos,
}

/// Validated PostgreSQL → Arrow conversion binding for one column or nested
/// field.
#[derive(Debug, Clone)]
pub struct WriteBinding {
    pub(super) pg_type: PgType,
    pub(super) base_type: PgType,
    pub(super) field: FieldRef,
    pub(super) node: WriteNodeKind,
}

#[derive(Debug, Clone)]
pub(super) enum WriteNodeKind {
    Scalar(ScalarWriteKind),
    NestedJsonb(Box<JsonbWriteBinding>),
    NativeList {
        element: NativeListElementKind,
        field: FieldRef,
        element_oid: pg_sys::Oid,
    },
    List {
        element_oid: pg_sys::Oid,
        element: Box<WriteBinding>,
    },
    Struct(Box<[(usize, WriteBinding)]>),
    Interval,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum ScalarWriteKind {
    Bool,
    Int16,
    Int2AsInt32,
    Int32,
    Int64,
    OidAsInt64,
    Float32,
    Float64,
    Text(StringLayout),
    Name(StringLayout),
    PgTextOutput(StringLayout),
    Binary { large: bool },
    FixedBinary { len: usize },
    Uuid,
    Decimal128(Decimal128NumericCodec),
    Date32,
    Time64Micros,
    Timestamp { nanos: bool },
}

#[derive(Debug, Clone, Copy)]
pub(super) enum NativeListElementKind {
    Bool,
    Int16,
    Int2AsInt32,
    Int32,
    Int64,
    Float32,
    Float64,
    VarlenaString { large: bool },
    NameString { large: bool },
}

impl WriteBinding {
    /// Bind a PostgreSQL source type to an Arrow target field under an explicit
    /// [`WriteRepresentation`].
    pub fn bind(
        field: FieldRef,
        pg_type: PgType,
        representation: WriteRepresentation,
    ) -> ArrowConversionResult<Self> {
        let base = pg_type.base();
        match representation {
            WriteRepresentation::Canonical => {
                if let Some(elem_pg) = base.element() {
                    let DataType::List(child_field) = field.data_type() else {
                        return Err(Self::incompatible(&field, pg_type));
                    };
                    let child_binding = Self::bind(
                        Arc::clone(child_field),
                        elem_pg,
                        WriteRepresentation::Canonical,
                    )?;
                    return Self::list(field, pg_type, child_binding);
                }
                if base.is_composite() {
                    let DataType::Struct(children) = field.data_type() else {
                        return Err(Self::incompatible(&field, pg_type));
                    };
                    let attributes = base.composite_fields();
                    if children.len() != attributes.len() {
                        return Err(Self::incompatible(&field, pg_type));
                    }
                    let members = children
                        .iter()
                        .zip(attributes)
                        .map(|(child, attr)| {
                            Ok((
                                attr.index,
                                Self::bind(
                                    Arc::clone(child),
                                    attr.pg_type,
                                    WriteRepresentation::Canonical,
                                )?,
                            ))
                        })
                        .collect::<ArrowConversionResult<Box<[_]>>>()?;
                    return Self::composite(field, pg_type, members);
                }
                let scalar = Self::bind_canonical_scalar(&field, base, pg_type)?;
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: WriteNodeKind::Scalar(scalar),
                })
            }
            WriteRepresentation::Int2AsInt32 => {
                if base.oid != pg_sys::INT2OID
                    || *field.data_type() != DataType::Int32
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: WriteNodeKind::Scalar(ScalarWriteKind::Int2AsInt32),
                })
            }
            WriteRepresentation::OidAsInt64 => {
                if !base.is_object_id() || *field.data_type() != DataType::Int64 {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: WriteNodeKind::Scalar(ScalarWriteKind::OidAsInt64),
                })
            }
            WriteRepresentation::IntervalStructI64 => {
                if base.oid != pg_sys::INTERVALOID
                    || !is_interval_struct_i64(field.data_type())
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: WriteNodeKind::Interval,
                })
            }
            WriteRepresentation::PgTextOutput => {
                let layout = StringLayout::of(field.data_type())
                    .ok_or_else(|| Self::incompatible(&field, pg_type))?;
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: WriteNodeKind::Scalar(ScalarWriteKind::PgTextOutput(
                        layout,
                    )),
                })
            }
            WriteRepresentation::JsonText => {
                let layout = StringLayout::of(field.data_type())
                    .ok_or_else(|| Self::incompatible(&field, pg_type))?;
                let scalar = match base.oid {
                    pg_sys::JSONOID => ScalarWriteKind::Text(layout),
                    pg_sys::JSONBOID => ScalarWriteKind::PgTextOutput(layout),
                    _ => return Err(Self::incompatible(&field, pg_type)),
                };
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: WriteNodeKind::Scalar(scalar),
                })
            }
            WriteRepresentation::TimestampMicrosAsNanos => {
                let DataType::Timestamp(TimeUnit::Nanosecond, tz) = field.data_type()
                else {
                    return Err(Self::incompatible(&field, pg_type));
                };
                let expected_oid = if tz.is_some() {
                    pg_sys::TIMESTAMPTZOID
                } else {
                    pg_sys::TIMESTAMPOID
                };
                if base.oid != expected_oid {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: WriteNodeKind::Scalar(ScalarWriteKind::Timestamp {
                        nanos: true,
                    }),
                })
            }
        }
    }

    /// Compose a PostgreSQL array write binding from an already-bound element
    /// [`WriteBinding`]. Automatically selects a flat monomorphized list writer
    /// when the element binding is a supported primitive or string leaf.
    pub fn list(
        field: FieldRef,
        pg_type: PgType,
        element: Self,
    ) -> ArrowConversionResult<Self> {
        let base = pg_type.base();
        let DataType::List(child_field) = field.data_type() else {
            return Err(Self::incompatible(&field, pg_type));
        };
        let Some(expected_elem) = base.element() else {
            return Err(Self::incompatible(&field, pg_type));
        };
        if expected_elem.oid != element.pg_type.oid
            || child_field.data_type() != element.field.data_type()
            || child_field.is_nullable() != element.field.is_nullable()
        {
            return Err(Self::incompatible(&field, pg_type));
        }

        let element_oid = element.pg_type.oid;
        let node = if let Some(native) = element.as_native_list_element() {
            WriteNodeKind::NativeList {
                element: native,
                field: Arc::clone(child_field),
                element_oid,
            }
        } else {
            let mut element = element;
            element.field = Arc::clone(child_field);
            WriteNodeKind::List {
                element_oid,
                element: Box::new(element),
            }
        };

        Ok(Self {
            pg_type,
            base_type: base,
            field,
            node,
        })
    }

    /// Compose a PostgreSQL composite (`Struct`) write binding from
    /// `(attribute_index, member_binding)` pairs.
    pub fn composite(
        field: FieldRef,
        pg_type: PgType,
        members: Box<[(usize, Self)]>,
    ) -> ArrowConversionResult<Self> {
        let base = pg_type.base();
        let DataType::Struct(children) = field.data_type() else {
            return Err(Self::incompatible(&field, pg_type));
        };
        if !base.is_composite() || children.len() != members.len() {
            return Err(Self::incompatible(&field, pg_type));
        }
        let members = children
            .iter()
            .zip(members.into_vec())
            .map(|(child_field, (attr_index, mut binding))| {
                if child_field.data_type() != binding.field.data_type()
                    || child_field.is_nullable() != binding.field.is_nullable()
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                binding.field = Arc::clone(child_field);
                Ok((attr_index, binding))
            })
            .collect::<ArrowConversionResult<Box<[_]>>>()?;
        Ok(Self {
            pg_type,
            base_type: base,
            field,
            node: WriteNodeKind::Struct(members),
        })
    }

    /// Wrap a precompiled container [`JsonbWriteBinding`] as a `jsonb` column
    /// write binding.
    pub fn from_jsonb(binding: JsonbWriteBinding) -> Self {
        let pg_type = PgType::new(pg_sys::JSONBOID, -1);
        let field = Arc::clone(binding.field());
        Self {
            pg_type,
            base_type: pg_type,
            field,
            node: WriteNodeKind::NestedJsonb(Box::new(binding)),
        }
    }

    pub fn field(&self) -> &FieldRef {
        &self.field
    }

    pub fn pg_type_oid(&self) -> pg_sys::Oid {
        self.pg_type.oid
    }

    pub(super) fn requires_utf8_server_encoding(&self) -> bool {
        match &self.node {
            WriteNodeKind::Scalar(scalar) => matches!(
                scalar,
                ScalarWriteKind::Text { .. }
                    | ScalarWriteKind::Name { .. }
                    | ScalarWriteKind::PgTextOutput { .. }
            ),
            WriteNodeKind::NestedJsonb(_) => true,
            WriteNodeKind::NativeList { element, .. } => matches!(
                element,
                NativeListElementKind::VarlenaString { .. }
                    | NativeListElementKind::NameString { .. }
            ),
            WriteNodeKind::List { element, .. } => {
                element.requires_utf8_server_encoding()
            }
            WriteNodeKind::Struct(members) => members
                .iter()
                .any(|(_, child)| child.requires_utf8_server_encoding()),
            WriteNodeKind::Interval => false,
        }
    }

    fn as_native_list_element(&self) -> Option<NativeListElementKind> {
        if self.pg_type.oid != self.base_type.oid {
            return None;
        }
        let WriteNodeKind::Scalar(scalar) = &self.node else {
            return None;
        };
        Some(match scalar {
            ScalarWriteKind::Bool => NativeListElementKind::Bool,
            ScalarWriteKind::Int16 => NativeListElementKind::Int16,
            ScalarWriteKind::Int2AsInt32 => NativeListElementKind::Int2AsInt32,
            ScalarWriteKind::Int32 => NativeListElementKind::Int32,
            ScalarWriteKind::Int64 => NativeListElementKind::Int64,
            ScalarWriteKind::Float32 => NativeListElementKind::Float32,
            ScalarWriteKind::Float64 => NativeListElementKind::Float64,
            // List writers build offset layouts only.
            ScalarWriteKind::Text(StringLayout::Utf8) => {
                NativeListElementKind::VarlenaString { large: false }
            }
            ScalarWriteKind::Text(StringLayout::LargeUtf8) => {
                NativeListElementKind::VarlenaString { large: true }
            }
            ScalarWriteKind::Name(StringLayout::Utf8) => {
                NativeListElementKind::NameString { large: false }
            }
            ScalarWriteKind::Name(StringLayout::LargeUtf8) => {
                NativeListElementKind::NameString { large: true }
            }
            _ => return None,
        })
    }

    fn bind_canonical_scalar(
        field: &FieldRef,
        base: PgType,
        declared: PgType,
    ) -> ArrowConversionResult<ScalarWriteKind> {
        let dt = field.data_type();
        let oid = base.oid;
        match dt {
            DataType::Boolean if oid == pg_sys::BOOLOID => Ok(ScalarWriteKind::Bool),
            DataType::Boolean => Err(Self::incompatible(field, declared)),
            DataType::Int16 if oid == pg_sys::INT2OID => Ok(ScalarWriteKind::Int16),
            DataType::Int16 => Err(Self::incompatible(field, declared)),
            DataType::Int32 if oid == pg_sys::INT4OID => Ok(ScalarWriteKind::Int32),
            DataType::Int32 => Err(Self::incompatible(field, declared)),
            DataType::Int64 if oid == pg_sys::INT8OID => Ok(ScalarWriteKind::Int64),
            DataType::Int64 => Err(Self::incompatible(field, declared)),
            DataType::Float32 if oid == pg_sys::FLOAT4OID => {
                Ok(ScalarWriteKind::Float32)
            }
            DataType::Float32 => Err(Self::incompatible(field, declared)),
            DataType::Float64 if oid == pg_sys::FLOAT8OID => {
                Ok(ScalarWriteKind::Float64)
            }
            DataType::Float64 => Err(Self::incompatible(field, declared)),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                let layout = StringLayout::of(dt)
                    .ok_or_else(|| Self::incompatible(field, declared))?;
                match oid {
                    pg_sys::TEXTOID | pg_sys::VARCHAROID | pg_sys::BPCHAROID => {
                        Ok(ScalarWriteKind::Text(layout))
                    }
                    pg_sys::NAMEOID => Ok(ScalarWriteKind::Name(layout)),
                    _ => Err(Self::incompatible(field, declared)),
                }
            }
            DataType::Binary | DataType::LargeBinary => {
                if oid != pg_sys::BYTEAOID {
                    return Err(Self::incompatible(field, declared));
                }
                Ok(ScalarWriteKind::Binary {
                    large: matches!(dt, DataType::LargeBinary),
                })
            }
            DataType::FixedSizeBinary(n) => {
                let n = *n;
                if n == 16 && oid == pg_sys::UUIDOID {
                    Ok(ScalarWriteKind::Uuid)
                } else if oid == pg_sys::BYTEAOID && (1..=i32::MAX).contains(&n) {
                    Ok(ScalarWriteKind::FixedBinary { len: n as usize })
                } else if n == 16 {
                    Err(ArrowConversionError::incompatible_column(
                        "FixedSizeBinary(16)",
                        format!(
                            "PostgreSQL type OID {} is neither uuid nor bytea",
                            u32::from(oid)
                        ),
                    ))
                } else if (1..=i32::MAX).contains(&n) {
                    Err(Self::incompatible(field, declared))
                } else {
                    Err(ArrowConversionError::unsupported_column(format!(
                        "FixedSizeBinary({n}) is not a valid binary width"
                    )))
                }
            }
            DataType::Decimal128(precision, scale) => {
                if oid != pg_sys::NUMERICOID {
                    return Err(Self::incompatible(field, declared));
                }
                if !(1..=38).contains(precision)
                    || !(0..=38).contains(scale)
                    || *scale as u32 > *precision as u32
                {
                    return Err(ArrowConversionError::incompatible_column(
                        format!("Decimal128({precision}, {scale})"),
                        "require 1 <= precision <= 38 and 0 <= scale <= precision",
                    ));
                }
                Ok(ScalarWriteKind::Decimal128(Decimal128NumericCodec::new(
                    u32::from(*precision),
                    *scale as u32,
                )?))
            }
            DataType::Date32 if oid == pg_sys::DATEOID => Ok(ScalarWriteKind::Date32),
            DataType::Date32 => Err(Self::incompatible(field, declared)),
            DataType::Time64(TimeUnit::Microsecond) if oid == pg_sys::TIMEOID => {
                Ok(ScalarWriteKind::Time64Micros)
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                Err(Self::incompatible(field, declared))
            }
            DataType::Time64(unit) => Err(ArrowConversionError::unsupported_column(
                format!("Time64 unit {unit:?} is not supported (only microsecond)"),
            )),
            DataType::Timestamp(unit, tz) => {
                match unit {
                    TimeUnit::Microsecond => {}
                    TimeUnit::Nanosecond => {
                        return Err(Self::incompatible(field, declared));
                    }
                    TimeUnit::Second | TimeUnit::Millisecond => {
                        return Err(ArrowConversionError::unsupported_column(
                            format!(
                                "Timestamp unit {unit:?} is not supported \
                             (only microsecond and nanosecond)"
                            ),
                        ));
                    }
                }
                let expected_oid = if tz.is_some() {
                    pg_sys::TIMESTAMPTZOID
                } else {
                    pg_sys::TIMESTAMPOID
                };
                if oid != expected_oid {
                    return Err(Self::incompatible(field, declared));
                }
                Ok(ScalarWriteKind::Timestamp { nanos: false })
            }
            other => Err(ArrowConversionError::unsupported_column(format!(
                "{other:?}"
            ))),
        }
    }

    fn incompatible(field: &FieldRef, pg_type: PgType) -> ArrowConversionError {
        ArrowConversionError::incompatible_column(
            format!("{:?}", field.data_type()),
            format!(
                "PostgreSQL type OID {} with typmod {}",
                u32::from(pg_type.oid),
                pg_type.typmod
            ),
        )
    }
}
