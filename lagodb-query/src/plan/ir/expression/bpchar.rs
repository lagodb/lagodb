//! Proven `character(n)` width lattice for exact execution expressions.
//!
//! PostgreSQL's `select_common_typmod` erases a `bpchar` typmod to `-1` when a
//! `CASE`, `COALESCE` or set operation combines a `character(n)` value with
//! `NULL::bpchar`. In the engine, every non-NULL stored value from a
//! `character(n)` source remains blank-padded to `n` characters, and `NULL`
//! carries no bytes to pad or strip. Tracking whether a `bpchar` expression is
//! provably NULL-only, padded to one declared width, or unknown lets equality,
//! `IN`, grouping, window partitioning, joins and distinct set operations
//! prove canonical byte equality at planning and validation time without
//! altering output bytes or adding batch passes.

use std::iter;

use lagodb_core::expr::{ExprType, PgBpcharSemantics};
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use super::{ExecutionExpr, ScalarFunctionKind};

/// Planning- and validation-time proof of the blank-padded width of a `bpchar`
/// expression's non-NULL values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BpcharWidth {
    /// Provably NULL for every row; contributes no non-NULL bytes when
    /// combined with another branch.
    NullOnly,
    /// Every non-NULL value is blank-padded to this `character(n)` width.
    Known(PgBpcharSemantics),
    /// Width is not proven uniform (unconstrained `bpchar` or mixed widths).
    Unknown,
}

impl BpcharWidth {
    /// The width proven by a PostgreSQL type alone.
    #[inline]
    pub fn for_type(value_type: ExprType) -> Self {
        PgBpcharSemantics::for_type(value_type).map_or(Self::Unknown, Self::Known)
    }

    /// Whether every row of this expression is provably NULL.
    #[inline]
    pub const fn is_null_only(self) -> bool {
        matches!(self, Self::NullOnly)
    }

    /// The proven `character(n)` semantics when a single width holds for all
    /// non-NULL values.
    #[inline]
    pub const fn semantics(self) -> Option<PgBpcharSemantics> {
        match self {
            Self::Known(semantics) => Some(semantics),
            Self::NullOnly | Self::Unknown => None,
        }
    }

    /// Combine the proven widths of two branches (`CASE`, `COALESCE`, or set
    /// operation inputs).
    #[inline]
    pub fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::NullOnly, width) | (width, Self::NullOnly) => width,
            (Self::Known(left), Self::Known(right)) if left == right => {
                Self::Known(left)
            }
            _ => Self::Unknown,
        }
    }

    /// Combine the proven widths of a non-empty sequence of branches.
    pub fn combine_all(mut widths: impl Iterator<Item = Self>) -> Self {
        let Some(first) = widths.next() else {
            return Self::Unknown;
        };
        widths.fold(first, Self::merge)
    }

    /// Refine a PostgreSQL `bpchar` value type to its proven execution type.
    ///
    /// An `Unknown` width never retains an unproven fixed `typmod` from
    /// `value_type`, so a fixed `character(n)` execution type is always backed
    /// by a width proof.
    #[inline]
    pub fn execution_type(self, value_type: ExprType) -> ExprType {
        if value_type.type_oid != pg_sys::BPCHAROID {
            return value_type;
        }
        match self {
            Self::Known(semantics) => ExprType {
                typmod: semantics.typmod(),
                ..value_type
            },
            Self::NullOnly => value_type,
            Self::Unknown => ExprType {
                typmod: -1,
                ..value_type
            },
        }
    }
}

impl ExecutionExpr {
    /// The proven `bpchar` width of this expression, resolving any referenced
    /// `Output` through `output_width`.
    pub fn bpchar_width_with(
        &self,
        output_width: &dyn Fn(OutputId) -> Option<BpcharWidth>,
    ) -> BpcharWidth {
        match self {
            Self::Column(column)
                if column.value_type.type_oid == pg_sys::BPCHAROID
                    && column.declared_type.type_oid == pg_sys::BPCHAROID
                    && (column.value_type.typmod == -1
                        || column.value_type.typmod
                            == column.declared_type.typmod) =>
            {
                BpcharWidth::for_type(column.declared_type)
            }
            Self::Column(_) => BpcharWidth::Unknown,
            Self::Output(output) => {
                output_width(*output).unwrap_or(BpcharWidth::Unknown)
            }
            Self::Null(value_type) if value_type.type_oid == pg_sys::BPCHAROID => {
                BpcharWidth::NullOnly
            }
            Self::BpcharValue { semantics, .. } => BpcharWidth::Known(*semantics),
            Self::Relabel { value, result_type }
                if result_type.type_oid == pg_sys::BPCHAROID =>
            {
                let inner = value.bpchar_width_with(output_width);
                if result_type.typmod == -1 {
                    inner
                } else {
                    match (PgBpcharSemantics::for_type(*result_type), inner) {
                        (Some(_), BpcharWidth::NullOnly) => BpcharWidth::NullOnly,
                        (Some(expected), BpcharWidth::Known(inner))
                            if inner == expected =>
                        {
                            BpcharWidth::Known(expected)
                        }
                        _ => BpcharWidth::Unknown,
                    }
                }
            }
            Self::Case {
                when_then,
                else_expr,
                result_type,
            } if result_type.type_oid == pg_sys::BPCHAROID => {
                let else_width = else_expr
                    .as_deref()
                    .map_or(BpcharWidth::NullOnly, |branch| {
                        branch.bpchar_width_with(output_width)
                    });
                BpcharWidth::combine_all(
                    when_then
                        .iter()
                        .map(|branch| branch.then().bpchar_width_with(output_width))
                        .chain(iter::once(else_width)),
                )
            }
            Self::Function {
                kind: ScalarFunctionKind::Coalesce,
                arguments,
                result_type,
                ..
            } if result_type.type_oid == pg_sys::BPCHAROID => {
                BpcharWidth::combine_all(
                    arguments
                        .iter()
                        .map(|arg| arg.bpchar_width_with(output_width)),
                )
            }
            _ => BpcharWidth::Unknown,
        }
    }

    /// The `bpchar` width provable from this expression's structure alone,
    /// without input output facts.
    #[inline]
    pub fn bpchar_width(&self) -> BpcharWidth {
        self.bpchar_width_with(&|_| None)
    }

    /// The engine execution type of this expression, resolving any `Output`'s
    /// `bpchar` width through `output_width`.
    pub fn execution_type_with(
        &self,
        output_width: &dyn Fn(OutputId) -> Option<BpcharWidth>,
    ) -> Option<ExprType> {
        if let Self::Function { kind, .. } = self
            && let Some(execution_type) = kind.execution_result_type()
        {
            return Some(execution_type);
        }
        if let Some(decimal_type) = self.decimal_type() {
            return Some(decimal_type.value_type());
        }
        let value_type = self.result_type_hint()?;
        if value_type.type_oid == pg_sys::BPCHAROID {
            Some(
                self.bpchar_width_with(output_width)
                    .execution_type(value_type),
            )
        } else {
            Some(value_type)
        }
    }
}
