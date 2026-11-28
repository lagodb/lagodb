//! Format-neutral write defaults, supplied once by a schema-owning provider.

use super::schema::{JsonbLayout, JsonbLayoutNode, JsonbScalarKind};
use crate::{ArrowConversionError, ArrowConversionResult};

/// The native value of a declared write default. Dates/times use their Arrow
/// integer units; decimal uses its unscaled coefficient. An empty struct
/// default populates its children from their individual write defaults.
#[derive(Debug, Clone)]
pub enum JsonbWriteDefault {
    Struct(Box<[Option<Self>]>),
    List(Box<[Option<Self>]>),
    Map(Box<[(Self, Option<Self>)]>),
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(Box<str>),
    Binary(Box<[u8]>),
    Decimal(i128),
}

/// Children follow schema order (struct fields, list element, map key/value).
/// An absent value denotes the schema's null/absent write default; nullable
/// fields accept it, required fields report an error when actually omitted.
#[derive(Debug, Clone, Default)]
pub struct JsonbWriteDefaults {
    pub value: Option<JsonbWriteDefault>,
    pub children: Vec<Self>,
}

impl JsonbLayout {
    pub(super) fn validate_defaults(
        &self,
        defaults: &JsonbWriteDefaults,
    ) -> ArrowConversionResult<()> {
        let mut children = defaults.children.iter();
        let missing = || {
            ArrowConversionError::InvariantViolated(
                "write defaults must follow the nested layout",
            )
        };
        match &self.node {
            JsonbLayoutNode::Scalar(_) => {}
            JsonbLayoutNode::Struct(fields) => {
                for field in fields {
                    field
                        .value
                        .validate_defaults(children.next().ok_or_else(missing)?)?;
                }
            }
            JsonbLayoutNode::List(element) => {
                element.validate_defaults(children.next().ok_or_else(missing)?)?;
            }
            JsonbLayoutNode::Map { key, value, .. } => {
                key.validate_defaults(children.next().ok_or_else(missing)?)?;
                value.validate_defaults(children.next().ok_or_else(missing)?)?;
            }
        }
        if children.next().is_some() {
            return Err(missing());
        }
        if let Some(value) = &defaults.value {
            self.validate_default_value(value)?;
        }
        Ok(())
    }

    fn validate_default_value(
        &self,
        value: &JsonbWriteDefault,
    ) -> ArrowConversionResult<()> {
        use JsonbScalarKind as S;
        use JsonbWriteDefault as D;
        let compatible = match (&self.node, value) {
            (JsonbLayoutNode::Scalar(scalar), value) => matches!(
                (scalar, value),
                (S::Bool, D::Boolean(_))
                    | (S::I32 | S::Date, D::Int(_))
                    | (S::I64 | S::Time | S::Timestamp { .. }, D::Long(_))
                    | (S::F32, D::Float(_))
                    | (S::F64, D::Double(_))
                    | (S::String, D::String(_))
                    | (S::Binary | S::FixedBinary(_) | S::Uuid, D::Binary(_))
                    | (S::Decimal(_), D::Decimal(_))
            ),
            (JsonbLayoutNode::Struct(fields), D::Struct(values)) => {
                if !values.is_empty() {
                    if fields.len() != values.len() {
                        return Err(Self::default_mismatch());
                    }
                    for (field, value) in fields.iter().zip(values) {
                        if let Some(value) = value {
                            field.value.validate_default_value(value)?;
                        }
                    }
                }
                true
            }
            (JsonbLayoutNode::List(child), D::List(values)) => {
                for value in values.iter().flatten() {
                    child.validate_default_value(value)?;
                }
                true
            }
            (JsonbLayoutNode::Map { key, value, .. }, D::Map(entries)) => {
                for (k, v) in entries {
                    key.validate_default_value(k)?;
                    if let Some(v) = v {
                        value.validate_default_value(v)?;
                    }
                }
                true
            }
            _ => false,
        };
        if compatible {
            Ok(())
        } else {
            Err(Self::default_mismatch())
        }
    }

    fn default_mismatch() -> ArrowConversionError {
        ArrowConversionError::incompatible_column(
            "nested JSONB write default",
            "default shape does not match its field",
        )
    }
}
