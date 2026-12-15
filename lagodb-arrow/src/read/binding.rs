//! Arrow → PostgreSQL column/field bindings (`ReadBinding`) and explicit
//! storage/execution representations (`ReadRepresentation`).

use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, TimeUnit};
use lagodb_core::datum::{
    ColumnDatumTarget, Decimal128NumericCodec, Decimal128NumericDecoder,
    Decimal256NumericCodec, PgType,
};
use pgrx::pg_sys;

use crate::error::{ArrowConversionError, ArrowConversionResult};
use crate::interval::is_interval_struct_i64;
use crate::jsonb::JsonbReadBinding;

/// Explicit read-side representation selected by the owning provider or
/// execution boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadRepresentation {
    /// Strict canonical Arrow → PostgreSQL mapping (including canonical `List`
    /// and composite `Struct` recursion when bound through
    /// [`ReadBinding::bind`]). Does not admit `Int32` for `int2`, `Int64` for
    /// `oid`, `Struct` for `interval`, or unvalidated text I/O.
    Canonical,
    /// Producer-widened `Int32` restored directly to PostgreSQL `int2`.
    Int32AsInt2,
    /// Producer-widened `Int64` restored to a PostgreSQL object-ID type.
    Int64AsOid,
    /// 3-field `(months, days, microseconds)` non-null `Int64` `Struct`
    /// restored to PostgreSQL `interval`.
    IntervalStructI64,
    /// Producer-guaranteed NUL-free PostgreSQL type-output string (`Utf8` or
    /// `LargeUtf8`) parsed through cached `PgTextIo::input`.
    PgTextInput,
    /// External UTF-8 JSON text (`Utf8` or `LargeUtf8`) targeting `json` or
    /// `jsonb`: rejects interior NUL bytes and parses via PostgreSQL's JSON
    /// input function while reusing a bound buffer.
    ValidatedJsonText,
    /// Producer-guaranteed valid, NUL-free JSON text (`Utf8` or `LargeUtf8`)
    /// targeting `json` or `jsonb`.
    PrevalidatedJsonText,
    /// External `Timestamp(Nanosecond, tz)` floored to PostgreSQL microsecond
    /// `timestamp` / `timestamptz`. Separated from [`Self::Canonical`] because
    /// sub-microsecond truncation is lossy rather than 1-to-1 isomorphic.
    TimestampNanosFloor,
    /// Query-engine `Float64` result materialized as PostgreSQL `numeric`
    /// from its shortest round-trip text, so distinct numbers stay distinct.
    NumericFromFloat64,
    /// Query-engine `Int32` result materialized as PostgreSQL `numeric`.
    NumericFromInt32,
    /// Query-engine `Decimal256` result materialized as PostgreSQL
    /// `numeric`. Separated from [`Self::Canonical`] because no storage
    /// column is Decimal256, and any i256 coefficient decodes, whatever the
    /// declared precision.
    NumericFromDecimal256,
}

/// Validated Arrow → PostgreSQL conversion binding for one column or nested
/// field.
#[derive(Debug, Clone)]
pub struct ReadBinding {
    pub(super) pg_type: PgType,
    pub(super) base_type: PgType,
    pub(super) field: FieldRef,
    pub(super) node: ReadNodeKind,
}

#[derive(Debug, Clone)]
pub(super) enum ReadNodeKind {
    Scalar(ScalarReadKind),
    NestedJsonb(Box<JsonbReadBinding>),
    NativeList {
        element: NativeListElementKind,
        element_oid: pg_sys::Oid,
    },
    List {
        element_oid: pg_sys::Oid,
        element: Box<ReadBinding>,
    },
    Struct(Box<[(usize, ReadBinding)]>),
    Interval,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum ScalarReadKind {
    Bool,
    Int16,
    Int32AsInt2,
    Int32,
    Int64,
    Int64AsOid,
    Float32,
    Float64,
    Date32,
    Time64Micros,
    Timestamp { nanos: bool },
    Uuid,
    Text,
    Name,
    ValidatedJsonText,
    PrevalidatedJsonText,
    PgTextInput,
    Bytea,
    Decimal128(Decimal128NumericDecoder),
    NumericFromFloat64,
    NumericFromInt32(Decimal128NumericDecoder),
    NumericFromDecimal256(Decimal256NumericCodec),
}

#[derive(Debug, Clone, Copy)]
pub(super) enum NativeListElementKind {
    Bool,
    Int16,
    Int32AsInt2,
    Int32,
    Int64,
    Float32,
    Float64,
    Text,
    Name,
    ValidatedJsonText,
    PrevalidatedJsonText,
}

impl ReadBinding {
    /// Bind an Arrow source field to a PostgreSQL target type under an explicit
    /// [`ReadRepresentation`].
    pub fn bind(
        field: FieldRef,
        pg_type: PgType,
        representation: ReadRepresentation,
    ) -> ArrowConversionResult<Self> {
        let base = pg_type.base();
        match representation {
            ReadRepresentation::Canonical => {
                if let Some(elem_pg) = base.element() {
                    let DataType::List(child_field) = field.data_type() else {
                        return Err(Self::incompatible(&field, pg_type));
                    };
                    let child_binding = Self::bind(
                        Arc::clone(child_field),
                        elem_pg,
                        ReadRepresentation::Canonical,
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
                                    ReadRepresentation::Canonical,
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
                    node: ReadNodeKind::Scalar(scalar),
                })
            }
            ReadRepresentation::Int32AsInt2 => {
                if base.oid != pg_sys::INT2OID
                    || *field.data_type() != DataType::Int32
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: ReadNodeKind::Scalar(ScalarReadKind::Int32AsInt2),
                })
            }
            ReadRepresentation::Int64AsOid => {
                if !base.is_object_id() || *field.data_type() != DataType::Int64 {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: ReadNodeKind::Scalar(ScalarReadKind::Int64AsOid),
                })
            }
            ReadRepresentation::IntervalStructI64 => {
                if base.oid != pg_sys::INTERVALOID
                    || !is_interval_struct_i64(field.data_type())
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: ReadNodeKind::Interval,
                })
            }
            ReadRepresentation::PgTextInput => {
                if !matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: ReadNodeKind::Scalar(ScalarReadKind::PgTextInput),
                })
            }
            ReadRepresentation::ValidatedJsonText => {
                if !matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
                    || !matches!(base.oid, pg_sys::JSONOID | pg_sys::JSONBOID)
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: ReadNodeKind::Scalar(ScalarReadKind::ValidatedJsonText),
                })
            }
            ReadRepresentation::PrevalidatedJsonText => {
                if !matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
                    || !matches!(base.oid, pg_sys::JSONOID | pg_sys::JSONBOID)
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: ReadNodeKind::Scalar(ScalarReadKind::PrevalidatedJsonText),
                })
            }
            ReadRepresentation::TimestampNanosFloor => {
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
                    node: ReadNodeKind::Scalar(ScalarReadKind::Timestamp {
                        nanos: true,
                    }),
                })
            }
            ReadRepresentation::NumericFromFloat64 => {
                if base.oid != pg_sys::NUMERICOID
                    || *field.data_type() != DataType::Float64
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: ReadNodeKind::Scalar(ScalarReadKind::NumericFromFloat64),
                })
            }
            ReadRepresentation::NumericFromInt32 => {
                if base.oid != pg_sys::NUMERICOID
                    || *field.data_type() != DataType::Int32
                {
                    return Err(Self::incompatible(&field, pg_type));
                }
                // Ten integer digits hold every int4 value.
                let decoder =
                    Decimal128NumericCodec::new(10, 0)?.decoder(base.typmod);
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: ReadNodeKind::Scalar(ScalarReadKind::NumericFromInt32(
                        decoder,
                    )),
                })
            }
            ReadRepresentation::NumericFromDecimal256 => {
                let DataType::Decimal256(precision, scale) = *field.data_type()
                else {
                    return Err(Self::incompatible(&field, pg_type));
                };
                if base.oid != pg_sys::NUMERICOID {
                    return Err(Self::incompatible(&field, pg_type));
                }
                let codec = Decimal256NumericCodec::new(
                    precision,
                    scale,
                    base.typmod,
                )
                .ok_or_else(|| {
                    ArrowConversionError::incompatible_column(
                        format!("Decimal256({precision}, {scale})"),
                        "require 1 <= precision <= 76 and 0 <= scale <= precision",
                    )
                })?;
                let kind = ScalarReadKind::NumericFromDecimal256(codec);
                Ok(Self {
                    pg_type,
                    base_type: base,
                    field,
                    node: ReadNodeKind::Scalar(kind),
                })
            }
        }
    }

    /// Compose a PostgreSQL array read binding from an already-bound element
    /// [`ReadBinding`]. Automatically selects a flat direct-`Datum` list reader
    /// when the element is a supported primitive or string leaf.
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
        {
            return Err(Self::incompatible(&field, pg_type));
        }

        let element_oid = element.pg_type.oid;
        let node = if let Some(native) = element.as_native_list_element() {
            ReadNodeKind::NativeList {
                element: native,
                element_oid,
            }
        } else {
            let mut element = element;
            element.field = Arc::clone(child_field);
            ReadNodeKind::List {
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

    /// Compose a PostgreSQL composite (`Struct`) read binding from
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
                if child_field.data_type() != binding.field.data_type() {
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
            node: ReadNodeKind::Struct(members),
        })
    }

    /// Wrap a precompiled container [`JsonbReadBinding`] as a `jsonb` column
    /// read binding.
    pub fn from_jsonb(binding: JsonbReadBinding) -> Self {
        let pg_type = PgType::new(pg_sys::JSONBOID, -1);
        let field = Arc::clone(binding.field());
        Self {
            pg_type,
            base_type: pg_type,
            field,
            node: ReadNodeKind::NestedJsonb(Box::new(binding)),
        }
    }

    pub fn field(&self) -> &FieldRef {
        &self.field
    }

    pub fn pg_type_oid(&self) -> pg_sys::Oid {
        self.pg_type.oid
    }

    pub(super) fn requires_datum_context(&self) -> bool {
        match &self.node {
            ReadNodeKind::Scalar(ScalarReadKind::Int64AsOid) => false,
            ReadNodeKind::Scalar(_) => unsafe {
                !pg_sys::get_typbyval(self.base_type.oid)
            },
            ReadNodeKind::NestedJsonb(_)
            | ReadNodeKind::NativeList { .. }
            | ReadNodeKind::List { .. }
            | ReadNodeKind::Struct(_)
            | ReadNodeKind::Interval => true,
        }
    }

    /// Fails when the server encoding is not UTF-8 and this binding reads
    /// text. Callers check it before building readers, so a plan can decline
    /// what its readers would reject.
    pub fn validate_server_encoding(&self) -> ArrowConversionResult<()> {
        if self.requires_utf8_server_encoding() {
            ColumnDatumTarget::validate_utf8_server_encoding()?;
        }
        Ok(())
    }

    pub(super) fn requires_utf8_server_encoding(&self) -> bool {
        match &self.node {
            ReadNodeKind::Scalar(scalar) => matches!(
                scalar,
                ScalarReadKind::Text
                    | ScalarReadKind::Name
                    | ScalarReadKind::ValidatedJsonText
                    | ScalarReadKind::PrevalidatedJsonText
                    | ScalarReadKind::PgTextInput
            ),
            ReadNodeKind::NestedJsonb(_) => true,
            ReadNodeKind::NativeList { element, .. } => matches!(
                element,
                NativeListElementKind::Text
                    | NativeListElementKind::Name
                    | NativeListElementKind::ValidatedJsonText
                    | NativeListElementKind::PrevalidatedJsonText
            ),
            ReadNodeKind::List { element, .. } => {
                element.requires_utf8_server_encoding()
            }
            ReadNodeKind::Struct(members) => members
                .iter()
                .any(|(_, child)| child.requires_utf8_server_encoding()),
            ReadNodeKind::Interval => false,
        }
    }

    fn as_native_list_element(&self) -> Option<NativeListElementKind> {
        if self.pg_type.oid != self.base_type.oid {
            return None;
        }
        let ReadNodeKind::Scalar(scalar) = &self.node else {
            return None;
        };
        Some(match scalar {
            ScalarReadKind::Bool => NativeListElementKind::Bool,
            ScalarReadKind::Int16 => NativeListElementKind::Int16,
            ScalarReadKind::Int32AsInt2 => NativeListElementKind::Int32AsInt2,
            ScalarReadKind::Int32 => NativeListElementKind::Int32,
            ScalarReadKind::Int64 => NativeListElementKind::Int64,
            ScalarReadKind::Float32 => NativeListElementKind::Float32,
            ScalarReadKind::Float64 => NativeListElementKind::Float64,
            ScalarReadKind::Text => NativeListElementKind::Text,
            ScalarReadKind::Name => NativeListElementKind::Name,
            ScalarReadKind::ValidatedJsonText
                if self.base_type.oid == pg_sys::JSONOID =>
            {
                NativeListElementKind::ValidatedJsonText
            }
            ScalarReadKind::PrevalidatedJsonText
                if self.base_type.oid == pg_sys::JSONOID =>
            {
                NativeListElementKind::PrevalidatedJsonText
            }
            _ => return None,
        })
    }

    fn bind_canonical_scalar(
        field: &FieldRef,
        base: PgType,
        declared: PgType,
    ) -> ArrowConversionResult<ScalarReadKind> {
        let dt = field.data_type();
        let oid = base.oid;
        match dt {
            DataType::Boolean if oid == pg_sys::BOOLOID => Ok(ScalarReadKind::Bool),
            DataType::Boolean => Err(Self::incompatible(field, declared)),
            DataType::Int16 if oid == pg_sys::INT2OID => Ok(ScalarReadKind::Int16),
            DataType::Int16 => Err(Self::incompatible(field, declared)),
            DataType::Int32 if oid == pg_sys::INT4OID => Ok(ScalarReadKind::Int32),
            DataType::Int32 => Err(Self::incompatible(field, declared)),
            DataType::Int64 if oid == pg_sys::INT8OID => Ok(ScalarReadKind::Int64),
            DataType::Int64 => Err(Self::incompatible(field, declared)),
            DataType::Float32 if oid == pg_sys::FLOAT4OID => {
                Ok(ScalarReadKind::Float32)
            }
            DataType::Float32 => Err(Self::incompatible(field, declared)),
            DataType::Float64 if oid == pg_sys::FLOAT8OID => {
                Ok(ScalarReadKind::Float64)
            }
            DataType::Float64 => Err(Self::incompatible(field, declared)),
            DataType::Utf8 | DataType::LargeUtf8 => match oid {
                pg_sys::TEXTOID | pg_sys::VARCHAROID | pg_sys::BPCHAROID => {
                    Ok(ScalarReadKind::Text)
                }
                pg_sys::NAMEOID => Ok(ScalarReadKind::Name),
                _ => Err(Self::incompatible(field, declared)),
            },
            DataType::Binary | DataType::LargeBinary => {
                if oid != pg_sys::BYTEAOID {
                    return Err(Self::incompatible(field, declared));
                }
                Ok(ScalarReadKind::Bytea)
            }
            DataType::FixedSizeBinary(n) => {
                let n = *n;
                if n == 16 && oid == pg_sys::UUIDOID {
                    Ok(ScalarReadKind::Uuid)
                } else if oid == pg_sys::BYTEAOID && (1..=i32::MAX).contains(&n) {
                    Ok(ScalarReadKind::Bytea)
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
                let codec = Decimal128NumericCodec::new(
                    u32::from(*precision),
                    *scale as u32,
                )?;
                Ok(ScalarReadKind::Decimal128(codec.decoder(base.typmod)))
            }
            DataType::Date32 if oid == pg_sys::DATEOID => Ok(ScalarReadKind::Date32),
            DataType::Date32 => Err(Self::incompatible(field, declared)),
            DataType::Time64(TimeUnit::Microsecond) if oid == pg_sys::TIMEOID => {
                Ok(ScalarReadKind::Time64Micros)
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
                Ok(ScalarReadKind::Timestamp { nanos: false })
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
