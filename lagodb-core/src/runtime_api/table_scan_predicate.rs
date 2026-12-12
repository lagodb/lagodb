//! Provider-neutral concrete predicate specialization for table scans.
//!
//! PostgreSQL planning and DataFusion execution share the generic
//! [`PredicateExpr`] structure. This specialization owns source positions and
//! typed values produced by the DataFusion adapter. Decoding produces an owned
//! representation for provider adapters.
//! Only compact bytes cross the DSO boundary, so Rust enum layout and
//! DataFusion/Iceberg types are not part of the runtime ABI.
//!
//! The DataFusion adapters intentionally never construct
//! [`PredicateExpr::InSet`], and the Iceberg planner declines it here.
//! DataFusion's static filter is hash-based while the current Iceberg reader
//! expands `IN` into one full-batch equality and OR per literal, and scan tasks
//! use one predicate for both file pruning and row filtering.
//! Keeping `IN` in the engine also avoids crediting temporal-array pruning that
//! an Iceberg binder can later reject for unrepresentable values.

use std::borrow::Cow;
use std::{ptr, slice};

use crate::expr::pushdown::PredicateExpr;

mod codec;

/// Provider decision for one concrete, provider-neutral predicate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PredicateSupport {
    /// The provider applies a safe superset; the complete engine residual is
    /// still required.
    Conservative,
    /// Every provider reader applies the accepted predicate exactly.
    Exact,
}

impl PredicateSupport {
    const CONSERVATIVE_CODE: u32 = 1;
    const EXACT_CODE: u32 = 2;

    pub const fn code(self) -> u32 {
        match self {
            Self::Conservative => Self::CONSERVATIVE_CODE,
            Self::Exact => Self::EXACT_CODE,
        }
    }

    pub const fn from_code(code: u32) -> Option<Self> {
        match code {
            Self::CONSERVATIVE_CODE => Some(Self::Conservative),
            Self::EXACT_CODE => Some(Self::Exact),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeComparisonOperator {
    Equal,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
}

/// Target representation of a lossless integer widening already proved by
/// the query planner. Providers must still verify the source column's physical
/// type before rewriting the predicate to that column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeIntegerWidening {
    /// A source integer column widened to Arrow `Int32`.
    ToInt32,
    /// A source integer column widened to Arrow `Int64`.
    ToInt64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimePredicateValue<'a> {
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Date32(i32),
    TimestampMicrosecond(i64),
    TimestampTzMicrosecond(i64),
    Decimal128 {
        coefficient: i128,
        precision: u8,
        scale: i8,
    },
    String(Cow<'a, str>),
    Binary(Cow<'a, [u8]>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimePredicateScalar<'a> {
    Column(usize),
    WidenedIntegerColumn {
        column: usize,
        target: RuntimeIntegerWidening,
    },
    Value(RuntimePredicateValue<'a>),
}

pub type RuntimePruningPredicate<'a> =
    PredicateExpr<RuntimePredicateScalar<'a>, RuntimeComparisonOperator>;

impl RuntimePredicateValue<'_> {
    #[must_use]
    pub fn into_owned(self) -> RuntimePredicateValue<'static> {
        match self {
            Self::Boolean(value) => RuntimePredicateValue::Boolean(value),
            Self::Int32(value) => RuntimePredicateValue::Int32(value),
            Self::Int64(value) => RuntimePredicateValue::Int64(value),
            Self::Date32(value) => RuntimePredicateValue::Date32(value),
            Self::TimestampMicrosecond(value) => {
                RuntimePredicateValue::TimestampMicrosecond(value)
            }
            Self::TimestampTzMicrosecond(value) => {
                RuntimePredicateValue::TimestampTzMicrosecond(value)
            }
            Self::Decimal128 {
                coefficient,
                precision,
                scale,
            } => RuntimePredicateValue::Decimal128 {
                coefficient,
                precision,
                scale,
            },
            Self::String(value) => {
                RuntimePredicateValue::String(Cow::Owned(value.into_owned()))
            }
            Self::Binary(value) => {
                RuntimePredicateValue::Binary(Cow::Owned(value.into_owned()))
            }
        }
    }
}

impl RuntimePredicateScalar<'_> {
    #[must_use]
    pub fn into_owned(self) -> RuntimePredicateScalar<'static> {
        match self {
            Self::Column(column) => RuntimePredicateScalar::Column(column),
            Self::WidenedIntegerColumn { column, target } => {
                RuntimePredicateScalar::WidenedIntegerColumn { column, target }
            }
            Self::Value(value) => RuntimePredicateScalar::Value(value.into_owned()),
        }
    }
}

impl RuntimePruningPredicate<'_> {
    /// Detach the predicate from the expressions its values borrow, so a plan
    /// node can retain it past the lowering that produced it.
    #[must_use]
    pub fn into_owned(self) -> RuntimePruningPredicate<'static> {
        match self {
            Self::AlwaysTrue => PredicateExpr::AlwaysTrue,
            Self::AlwaysFalse => PredicateExpr::AlwaysFalse,
            Self::StrictTrue(value) => PredicateExpr::StrictTrue(value.into_owned()),
            Self::StrictFalse(value) => {
                PredicateExpr::StrictFalse(value.into_owned())
            }
            Self::Comparison {
                operator,
                left,
                right,
            } => PredicateExpr::Comparison {
                operator,
                left: left.into_owned(),
                right: right.into_owned(),
            },
            Self::BooleanTest { kind, value } => PredicateExpr::BooleanTest {
                kind,
                value: value.into_owned(),
            },
            Self::IsNull(value) => PredicateExpr::IsNull(value.into_owned()),
            Self::IsNotNull(value) => PredicateExpr::IsNotNull(value.into_owned()),
            Self::IsNan(value) => PredicateExpr::IsNan(value.into_owned()),
            Self::IsNotNan(value) => PredicateExpr::IsNotNan(value.into_owned()),
            Self::StartsWith { value, prefix } => PredicateExpr::StartsWith {
                value: value.into_owned(),
                prefix: prefix.into_owned(),
            },
            Self::InSet {
                operator,
                value,
                set,
            } => PredicateExpr::InSet {
                operator,
                value: value.into_owned(),
                set: set.into_owned(),
            },
            Self::And(predicates) => PredicateExpr::And(
                predicates
                    .into_vec()
                    .into_iter()
                    .map(|predicate| predicate.into_owned())
                    .collect(),
            ),
            Self::Or(predicates) => PredicateExpr::Or(
                predicates
                    .into_vec()
                    .into_iter()
                    .map(|predicate| predicate.into_owned())
                    .collect(),
            ),
            Self::Not(predicate) => {
                PredicateExpr::Not(Box::new((*predicate).into_owned()))
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RuntimePredicateCodecError {
    #[error("runtime pruning predicate payload is truncated")]
    Truncated,
    #[error("runtime pruning predicate payload has a null data pointer")]
    NullData,
    #[error("runtime pruning predicate update contains an unknown action")]
    UnknownUpdateAction,
    #[error("runtime pruning predicate clear update contains an unexpected payload")]
    InvalidClearPayload,
    #[error("runtime pruning predicate operation requires a replacement update")]
    ExpectedReplacement,
    #[error("runtime pruning predicate payload contains an unknown tag")]
    UnknownTag,
    #[error(
        "runtime pruning predicate payload contains a value outside this platform"
    )]
    ValueOutOfRange,
    #[error("runtime pruning predicate payload contains trailing bytes")]
    TrailingBytes,
    #[error("runtime pruning predicate text is not valid UTF-8")]
    InvalidUtf8,
}

/// Action published by an evolving runtime-predicate slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimePredicateUpdateAction {
    /// Replace the previously consumed supplemental predicate.
    Replace,
    /// Remove the previously consumed supplemental predicate.
    Clear,
}

impl RuntimePredicateUpdateAction {
    const REPLACE_CODE: u32 = 1;
    const CLEAR_CODE: u32 = 2;

    pub const fn code(self) -> u32 {
        match self {
            Self::Replace => Self::REPLACE_CODE,
            Self::Clear => Self::CLEAR_CODE,
        }
    }

    pub const fn from_code(code: u32) -> Option<Self> {
        match code {
            Self::REPLACE_CODE => Some(Self::Replace),
            Self::CLEAR_CODE => Some(Self::Clear),
            _ => None,
        }
    }
}

/// Borrowed runtime-predicate update state. The owner updates this only
/// between serialized Arrow stream callbacks.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct TableScanRuntimePredicate {
    pub action: u32,
    pub generation: u64,
    pub data: *const u8,
    pub data_len: usize,
}

impl TableScanRuntimePredicate {
    #[must_use]
    pub const fn clear(generation: u64) -> Self {
        Self {
            action: RuntimePredicateUpdateAction::Clear.code(),
            generation,
            data: ptr::null(),
            data_len: 0,
        }
    }

    #[must_use]
    pub fn replacement(generation: u64, encoded: &[u8]) -> Self {
        Self {
            action: RuntimePredicateUpdateAction::Replace.code(),
            generation,
            data: encoded.as_ptr(),
            data_len: encoded.len(),
        }
    }

    #[must_use]
    pub const fn action(self) -> Option<RuntimePredicateUpdateAction> {
        RuntimePredicateUpdateAction::from_code(self.action)
    }

    /// Decode the predicate published by a replacement update.
    ///
    /// # Safety
    ///
    /// A non-null `data` must point to `data_len` readable bytes for the
    /// duration of this call. The exact-build runtime ABI guarantees this for
    /// a slot observed inside its serialized callback.
    pub unsafe fn decode_replacement(
        &self,
    ) -> Result<RuntimePruningPredicate<'static>, RuntimePredicateCodecError> {
        match self
            .action()
            .ok_or(RuntimePredicateCodecError::UnknownUpdateAction)?
        {
            RuntimePredicateUpdateAction::Replace => {}
            RuntimePredicateUpdateAction::Clear => {
                return Err(RuntimePredicateCodecError::ExpectedReplacement);
            }
        }
        if self.data.is_null() {
            return Err(RuntimePredicateCodecError::NullData);
        }
        // SAFETY: upheld by this method's contract for the non-null pair.
        let data = unsafe { slice::from_raw_parts(self.data, self.data_len) };
        RuntimePruningPredicate::decode(data)
    }
}
