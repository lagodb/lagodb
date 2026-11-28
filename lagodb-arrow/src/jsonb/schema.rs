//! Compile recursive JSONB layout semantics from an Arrow `FieldRef`.

use std::sync::Arc;

use arrow_schema::extension::{ExtensionType, Uuid};
use arrow_schema::{DataType, FieldRef, TimeUnit};
use lagodb_core::datum::{Decimal128NumericCodec, JsonbBuilder};

use crate::error::{ArrowConversionError, ArrowConversionResult};

/// Format-neutral recursive layout for one JSONB container or leaf, compiled
/// once from a provider's Arrow `FieldRef`.
#[derive(Debug, Clone)]
pub(super) struct JsonbLayout {
    pub(super) node: JsonbLayoutNode,
    pub(super) field: FieldRef,
}

#[derive(Debug, Clone)]
pub(super) enum JsonbLayoutNode {
    Scalar(JsonbScalarKind),
    Struct(Box<[JsonbLayoutField]>),
    List(Box<JsonbLayout>),
    Map {
        key: Box<JsonbLayout>,
        value: Box<JsonbLayout>,
        object: bool,
    },
}

#[derive(Debug, Clone)]
pub(super) struct JsonbLayoutField {
    pub(super) name: Arc<str>,
    pub(super) value: JsonbLayout,
}

#[derive(Debug, Clone)]
pub(super) enum JsonbScalarKind {
    Bool,
    I32,
    I64,
    F32,
    F64,
    String,
    Binary,
    FixedBinary(usize),
    Uuid,
    Date,
    Time,
    Timestamp { nanos: bool, tz: bool },
    Decimal(Decimal128NumericCodec),
}

impl JsonbScalarKind {
    pub(super) fn uuid_from_type(dt: &DataType) -> ArrowConversionResult<Self> {
        match dt {
            DataType::FixedSizeBinary(16) => Ok(Self::Uuid),
            other => Err(ArrowConversionError::incompatible_column(
                format!("{other:?}"),
                "UUID extension requires FixedSizeBinary(16)",
            )),
        }
    }

    pub(super) fn from_data_type(dt: &DataType) -> ArrowConversionResult<Self> {
        Ok(match dt {
            DataType::Boolean => Self::Bool,
            DataType::Int32 => Self::I32,
            DataType::Int64 => Self::I64,
            DataType::Float32 => Self::F32,
            DataType::Float64 => Self::F64,
            DataType::Utf8 | DataType::LargeUtf8 => Self::String,
            DataType::Binary | DataType::LargeBinary => Self::Binary,
            DataType::FixedSizeBinary(len) if (1..=i32::MAX).contains(len) => {
                Self::FixedBinary(*len as usize)
            }
            DataType::FixedSizeBinary(len) => {
                return Err(ArrowConversionError::unsupported_column(format!(
                    "FixedSizeBinary({len}) is not a valid binary width"
                )));
            }
            DataType::Date32 => Self::Date,
            DataType::Time64(TimeUnit::Microsecond) => Self::Time,
            DataType::Timestamp(unit, zone) => {
                let nanos = match unit {
                    TimeUnit::Microsecond => false,
                    TimeUnit::Nanosecond => true,
                    TimeUnit::Second | TimeUnit::Millisecond => {
                        return Err(ArrowConversionError::unsupported_column(
                            format!(
                                "Timestamp unit {unit:?} is not supported \
                             (only microsecond and nanosecond)"
                            ),
                        ));
                    }
                };
                Self::Timestamp {
                    nanos,
                    tz: zone.is_some(),
                }
            }
            DataType::Decimal128(precision, scale) => {
                if !(1..=38).contains(precision)
                    || !(0..=38).contains(scale)
                    || *scale as u32 > *precision as u32
                {
                    return Err(ArrowConversionError::incompatible_column(
                        format!("Decimal128({precision}, {scale})"),
                        "require 1 <= precision <= 38 and 0 <= scale <= precision",
                    ));
                }
                Self::Decimal(Decimal128NumericCodec::new(
                    u32::from(*precision),
                    *scale as u32,
                )?)
            }
            other => {
                return Err(ArrowConversionError::unsupported_column(format!(
                    "{other:?} is not a semantic JSONB value"
                )));
            }
        })
    }
}

impl JsonbLayout {
    /// Compile shared recursive semantics from an Arrow field. UUID leaves
    /// carry `arrow.uuid`; unannotated fixed-binary leaves remain binary.
    /// Providers preserve these `FieldRef` handles through Arrow C Schema and
    /// projections without re-cloning underlying `Field` definitions.
    pub(super) fn from_field(field: &FieldRef) -> ArrowConversionResult<Self> {
        if let Some(extension) = field.extension_type_name() {
            if extension != Uuid::NAME {
                return Err(ArrowConversionError::unsupported_column(format!(
                    "JSONB conversion for extension {extension}"
                )));
            }
            field.try_extension_type::<Uuid>()?;
            return Ok(Self::scalar(
                field,
                JsonbScalarKind::uuid_from_type(field.data_type())?,
            ));
        }

        match field.data_type() {
            DataType::Struct(fields) => {
                // Current provider paths establish unique object keys at their
                // schema boundary; struct fields are compiled in declared order.
                let children = fields
                    .iter()
                    .map(|child| {
                        Ok((child.name().as_str(), Self::from_field(child)?))
                    })
                    .collect::<ArrowConversionResult<Vec<_>>>()?;
                Self::structure(field, children)
            }
            DataType::List(element) => {
                Ok(Self::list(field, Self::from_field(element)?))
            }
            DataType::Map(entries, _) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(ArrowConversionError::ArrowTypeMismatch(
                        "map entries must be a key/value struct".into(),
                    ));
                };
                let [key, value] = fields.as_ref() else {
                    return Err(ArrowConversionError::ArrowTypeMismatch(
                        "map entries must have two fields".into(),
                    ));
                };
                Ok(Self::map(
                    field,
                    Self::from_field(key)?,
                    Self::from_field(value)?,
                ))
            }
            dt => Ok(Self::scalar(field, JsonbScalarKind::from_data_type(dt)?)),
        }
    }

    fn scalar(field: &FieldRef, kind: JsonbScalarKind) -> Self {
        Self {
            node: JsonbLayoutNode::Scalar(kind),
            field: Arc::clone(field),
        }
    }

    /// Bind struct fields in schema order. Names are validated once here, then
    /// borrowed by each row's JSONB builder without allocation or lookup.
    fn structure<N>(
        field: &FieldRef,
        fields: impl IntoIterator<Item = (N, Self)>,
    ) -> ArrowConversionResult<Self>
    where
        N: Into<Arc<str>>,
    {
        let fields = fields
            .into_iter()
            .map(|(name, value)| {
                let name = name.into();
                JsonbBuilder::validate_string(&name)?;
                Ok(JsonbLayoutField { name, value })
            })
            .collect::<ArrowConversionResult<Box<[_]>>>()?;
        Ok(Self {
            node: JsonbLayoutNode::Struct(fields),
            field: Arc::clone(field),
        })
    }

    fn list(field: &FieldRef, element: Self) -> Self {
        Self {
            node: JsonbLayoutNode::List(Box::new(element)),
            field: Arc::clone(field),
        }
    }

    /// String-key maps become objects. All other key types use an array of
    /// `{"key": ..., "value": ...}` objects, preserving the key's original type.
    fn map(field: &FieldRef, key: Self, value: Self) -> Self {
        let object =
            matches!(&key.node, JsonbLayoutNode::Scalar(JsonbScalarKind::String));
        Self {
            field: Arc::clone(field),
            node: JsonbLayoutNode::Map {
                key: Box::new(key),
                value: Box::new(value),
                object,
            },
        }
    }

    pub(super) fn field(&self) -> &FieldRef {
        &self.field
    }

    pub(super) fn require_container(&self) -> ArrowConversionResult<()> {
        if matches!(self.node, JsonbLayoutNode::Scalar(_)) {
            Err(ArrowConversionError::incompatible_column(
                format!("{:?}", self.field.data_type()),
                "nested JSONB bindings require a container Arrow field",
            ))
        } else {
            Ok(())
        }
    }
}
