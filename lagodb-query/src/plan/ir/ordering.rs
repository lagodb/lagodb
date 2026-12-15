//! Ordering semantics shared by query-level and aggregate-local sorts.

pub use lagodb_core::expr::PgOrderingDirection as SortDirection;
pub use lagodb_core::expr::PgOrderingFamily as SortFamily;
use lagodb_core::expr::{ExprType, PgOrderingFamily, PgTextComparisonSemantics};
use pgrx::pg_sys;

use super::FixedDecimalType;

/// How the engine compares the values of a query-level sort key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortComparison {
    /// Arrow's native order of the values.
    Value,
    /// Arrow's byte order of the values without their trailing blanks.
    /// `bpcharcmp` and `internal_bpchar_pattern_compare` strip only U+0020
    /// (`bcTruelen`) before `varstr_cmp` or `memcmp` compare the rest, which
    /// under a byte-ordered collation is `memcmp` followed by length
    /// (`varstr_cmp`); DataFusion's one-argument `rtrim` strips the same
    /// single byte.
    BlankTrimmed,
}

/// The PostgreSQL comparison a query-level sort key follows, as
/// `prepare_sort_from_pathkeys` selects it: the btree operators of `family`
/// for `type_oid` (the pathkey member's `em_datatype`) under `collation`
/// (`ec_collation`). Neither the type nor the collation need be the sorted
/// value's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortOperator {
    pub type_oid: pg_sys::Oid,
    pub family: PgOrderingFamily,
    pub collation: pg_sys::Oid,
}

impl SortOperator {
    /// Fast planning-time rejection for comparisons that can never be ordered
    /// by the engine regardless of the key's execution type (IEEE floats and
    /// non-byte-ordered character collations). Any operator not rejected here
    /// is still validated by [`OrderingSemantics::query_sort_comparison`] once
    /// execution types are known; [`OrderingSemantics::orders_by_value`]
    /// remains the single positive type allowlist.
    ///
    /// # Safety
    ///
    /// Must run in a PostgreSQL backend with live catalog state
    /// (`PgTextComparisonSemantics::is_byte_ordered`).
    pub unsafe fn may_order(self) -> bool {
        match self.type_oid {
            pg_sys::FLOAT4OID | pg_sys::FLOAT8OID => false,
            pg_sys::BPCHAROID | pg_sys::TEXTOID => {
                OrderingSemantics::compares_bytes(self.collation, self.family)
            }
            _ => true,
        }
    }
}

/// Exact PostgreSQL ordering capabilities implemented by Arrow-backed plans.
///
/// Every built-in btree ordering operator for an admitted type must agree with
/// the engine's order. This includes the non-default text pattern operators
/// (`~<~` and `~>~`) and their `character(n)` counterparts. Query-level,
/// window and ordered-aggregate sorts share one type list
/// ([`Self::orders_by_value`]); re-audit that operator set whenever it grows.
pub(super) struct OrderingSemantics;

impl OrderingSemantics {
    /// How the engine orders a query-level sort key whose values, of
    /// PostgreSQL type `result_type` executing as `execution_type`,
    /// PostgreSQL compares by `operator`, peers included; `None` when it
    /// cannot. `prepare_sort_from_pathkeys` sorts a target-list value by
    /// the operator of its pathkey member's type (`em_datatype`) and the
    /// class's collation (`ec_collation`), neither of which need be the
    /// value's own: the member match ignores a binary-compatible
    /// `RelabelType`, so `text` and `varchar` values may be ordered as
    /// `character(n)`, and any value under another collation.
    ///
    /// `character(n)` operators compare without trailing blanks, which the
    /// sort pays with an `rtrim` of the key values. Only a query-level
    /// ORDER BY pays it: its pathkeys are PostgreSQL's to rely on, so its
    /// order must be PostgreSQL's. Window and aggregate orderings keep
    /// their own contract ([`Self::supports_aggregate_order`]).
    pub(super) fn query_sort_comparison(
        result_type: ExprType,
        execution_type: ExprType,
        operator: SortOperator,
    ) -> Option<SortComparison> {
        let SortOperator {
            type_oid: comparison_type,
            family,
            collation,
        } = operator;
        let character = Self::is_character(result_type.type_oid)
            && Self::is_character(execution_type.type_oid);
        match comparison_type {
            pg_sys::BPCHAROID => (character
                && Self::compares_bytes(collation, family))
            .then_some(SortComparison::BlankTrimmed),
            // The text operators also order varchar, which has none of its
            // own; character(n) relabels to neither.
            pg_sys::TEXTOID => (character
                && result_type.type_oid != pg_sys::BPCHAROID
                && Self::compares_bytes(collation, family))
            .then_some(SortComparison::Value),
            _ => (comparison_type == result_type.type_oid
                && Self::orders_by_value(result_type, execution_type, collation))
            .then_some(SortComparison::Value),
        }
    }

    /// Whether values of `type_oid` are character strings the engine holds
    /// as UTF-8 text.
    const fn is_character(type_oid: pg_sys::Oid) -> bool {
        matches!(
            type_oid,
            pg_sys::TEXTOID | pg_sys::VARCHAROID | pg_sys::BPCHAROID
        )
    }

    /// Whether character values of `collation` compare by their bytes under
    /// `family`.
    fn compares_bytes(collation: pg_sys::Oid, family: PgOrderingFamily) -> bool {
        family == PgOrderingFamily::Pattern
            // SAFETY: IR construction and wire reconstruction run in the
            // PostgreSQL backend with live catalog state.
            || unsafe { PgTextComparisonSemantics::is_byte_ordered(collation) }
    }

    /// Whether the engine orders values of PostgreSQL type `result_type`,
    /// executing as `execution_type`, by Arrow's native order as
    /// PostgreSQL's built-in btree operators do under `collation`, peers
    /// included.
    ///
    /// Each type has one Arrow representation whose native order is the
    /// btree comparison's: `boolcmp` orders false first, `uuid_cmp` and
    /// `byteacmp` compare bytes (a shorter prefix first) as Arrow binary
    /// order does, and DATE (Date32), TIME (Time64 microseconds) and
    /// TIMESTAMP/TIMESTAMPTZ (microseconds since an epoch PostgreSQL's
    /// differs from by a constant) compare integers. No infinite date or
    /// timestamp reaches the engine: storage and constants reject it, and
    /// decoding reports a value equal to one out of range. A nanosecond
    /// timestamp source decodes floored to microseconds, so distinct source
    /// values may be PostgreSQL peers; DataFusion admission declines
    /// ordering or grouping by one.
    fn orders_by_value(
        result_type: ExprType,
        execution_type: ExprType,
        collation: pg_sys::Oid,
    ) -> bool {
        // Arrow orders floats with IEEE totalOrder. PostgreSQL instead treats
        // -0/+0 as equal and every NaN as equal and greater than non-NaNs, so
        // FLOAT4/FLOAT8 are intentionally absent from this contract.
        match result_type.type_oid {
            pg_sys::INT2OID
            | pg_sys::INT4OID
            | pg_sys::INT8OID
            | pg_sys::BOOLOID
            | pg_sys::DATEOID
            | pg_sys::UUIDOID
            | pg_sys::BYTEAOID => {
                result_type.typmod == -1
                    && result_type.collation == pg_sys::InvalidOid
            }
            pg_sys::TIMEOID | pg_sys::TIMESTAMPOID | pg_sys::TIMESTAMPTZOID => {
                result_type.typmod >= -1
                    && result_type.collation == pg_sys::InvalidOid
            }
            pg_sys::TEXTOID => {
                result_type.typmod == -1
                    // SAFETY: IR construction and wire reconstruction run in
                    // the PostgreSQL backend with live catalog state.
                    && unsafe { PgTextComparisonSemantics::is_byte_ordered(collation) }
            }
            pg_sys::VARCHAROID => {
                result_type.typmod >= -1
                    // SAFETY: IR construction and wire reconstruction run in
                    // the PostgreSQL backend with live catalog state.
                    && unsafe { PgTextComparisonSemantics::is_byte_ordered(collation) }
            }
            // A NUMERIC value orders by its representation, not by the
            // typmod PostgreSQL declares: SUM and AVG(numeric) erase theirs.
            // A fixed decimal orders by its coefficient at the type's one
            // scale, which is PostgreSQL's order by value (`cmp_numerics`
            // ignores display scale), and it holds no NaN or Infinity.
            pg_sys::NUMERICOID => {
                FixedDecimalType::for_type(execution_type).is_some()
            }
            _ => false,
        }
    }

    /// Whether a window or ordered aggregate may order values of
    /// `result_type`, executing as `execution_type`, under the value's own
    /// collation ([`Self::orders_by_value`]).
    pub(super) fn supports_aggregate_order(
        result_type: ExprType,
        execution_type: ExprType,
    ) -> bool {
        Self::orders_by_value(result_type, execution_type, result_type.collation)
    }
}
