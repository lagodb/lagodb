//! PostgreSQL-semantic join nodes for provider-neutral query plans.

use lagodb_core::expr::{ColumnRef, ExprType, PgComparisonKind, PgComparisonOp};
use lagodb_core::expr::{
    PgBpcharSemantics, PgComparisonSignature, PgTextComparisonSemantics,
};
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use super::{
    Decimal128Semantics, ExecutionExpr, QueryNode, QueryPlanError, RowEstimate,
};

/// Join semantics represented by the provider-neutral query plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    LeftSemi,
    LeftAnti,
    /// Every left row with a boolean mark: whether any right row matches.
    /// The mark is either consumed by the join's NULL-sensitive SubPlan
    /// filter or emitted as an output (`JoinNode::mark_output`).
    LeftMark,
}

impl JoinType {
    pub(crate) const fn wire_id(self) -> i32 {
        match self {
            Self::Inner => 1,
            Self::Left => 2,
            Self::Right => 3,
            Self::Full => 4,
            Self::LeftSemi => 5,
            Self::LeftAnti => 6,
            Self::LeftMark => 7,
        }
    }

    pub(crate) const fn from_wire_id(value: i32) -> Option<Self> {
        match value {
            1 => Some(Self::Inner),
            2 => Some(Self::Left),
            3 => Some(Self::Right),
            4 => Some(Self::Full),
            5 => Some(Self::LeftSemi),
            6 => Some(Self::LeftAnti),
            7 => Some(Self::LeftMark),
            _ => None,
        }
    }

    /// Whether a join of this type may have no key: a cross product, or an
    /// EXISTS / NOT EXISTS over an uncorrelated or filter-only subquery.
    #[inline]
    pub const fn allows_keyless(self) -> bool {
        matches!(self, Self::Inner | Self::LeftSemi | Self::LeftAnti)
    }

    #[inline]
    pub const fn emits_right(self) -> bool {
        !matches!(self, Self::LeftSemi | Self::LeftAnti | Self::LeftMark)
    }

    /// Whether the join NULL-extends rows of its left input.
    #[inline]
    pub const fn null_extends_left(self) -> bool {
        matches!(self, Self::Right | Self::Full)
    }

    /// Whether the join NULL-extends rows of its right input.
    #[inline]
    pub const fn null_extends_right(self) -> bool {
        matches!(self, Self::Left | Self::Full)
    }
}

/// The only supported Mark Join shape: test (or invert) the synthetic mark,
/// OR it with an outer-column IS NULL test, then discard the mark column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarkFilter {
    null_test: ColumnRef,
    anti: bool,
}

impl MarkFilter {
    pub(crate) fn new(null_test: ColumnRef, anti: bool) -> Self {
        Self { null_test, anti }
    }

    #[inline]
    pub const fn null_test(self) -> ColumnRef {
        self.null_test
    }

    #[inline]
    pub const fn anti(self) -> bool {
        self.anti
    }
}

/// The NULL-sensitive anti SubPlan a join implements. The subquery's rows
/// decide each outer row only together with whether the subquery returned any
/// row and any NULL key, which an ordinary anti join does not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum NullSensitiveAntiMode {
    /// `x NOT IN (subquery)`.
    NotIn,
    /// `x IS NULL OR x NOT IN (subquery)`.
    NullOrNotIn,
}

/// A value one join input emits: a storage column, or a grouping/derived output
/// of an input node. An output carries both its PostgreSQL value type and its
/// engine execution type (which may refine an unconstrained `bpchar` output to
/// a proven `character(n)` width), both validated against the input's facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationValueRef {
    Column(ColumnRef),
    Output {
        output: OutputId,
        value_type: ExprType,
        execution_type: ExprType,
    },
}

impl RelationValueRef {
    /// Resolve an output `RelationValueRef` read as `read_type` from a
    /// producer emitting `(producer_value, producer_execution)`: either an
    /// exact value-type match, or PostgreSQL's byte-preserving
    /// `varchar`/`text` -> unconstrained `text` relabel used by `texteq`.
    /// `BPCHAR` and `NUMERIC` never gain width or scale by relabeling.
    pub fn for_output(
        output: OutputId,
        producer_value: ExprType,
        producer_execution: ExprType,
        read_type: ExprType,
    ) -> Option<Self> {
        if producer_value == read_type {
            return Some(Self::Output {
                output,
                value_type: producer_value,
                execution_type: producer_execution,
            });
        }
        if producer_value == producer_execution
            && matches!(
                producer_value.type_oid,
                pg_sys::VARCHAROID | pg_sys::TEXTOID
            )
            && read_type.type_oid == pg_sys::TEXTOID
            && read_type.typmod == -1
        {
            return Some(Self::Output {
                output,
                value_type: read_type,
                execution_type: read_type,
            });
        }
        None
    }

    #[inline]
    pub const fn value_type(self) -> ExprType {
        match self {
            Self::Column(column) => column.value_type,
            Self::Output { value_type, .. } => value_type,
        }
    }

    #[inline]
    pub const fn execution_type(self) -> ExprType {
        match self {
            Self::Column(column) => column.value_type,
            Self::Output { execution_type, .. } => execution_type,
        }
    }

    fn has_valid_execution_type(self) -> bool {
        match self {
            Self::Column(_) => true,
            Self::Output {
                value_type,
                execution_type,
                ..
            } => {
                value_type == execution_type
                    || (value_type.type_oid == pg_sys::BPCHAROID
                        && value_type.typmod == -1
                        && execution_type.type_oid == pg_sys::BPCHAROID
                        && execution_type.collation == value_type.collation
                        && PgBpcharSemantics::for_type(execution_type).is_some())
            }
        }
    }

    #[inline]
    pub const fn column(self) -> Option<ColumnRef> {
        match self {
            Self::Column(column) => Some(column),
            Self::Output { .. } => None,
        }
    }

    /// The expression reading this value from its input.
    pub fn expression(self) -> ExecutionExpr {
        match self {
            Self::Column(column) => ExecutionExpr::Column(column),
            Self::Output { output, .. } => ExecutionExpr::Output(output),
        }
    }
}

/// One exact, hashable PostgreSQL equality key with explicit side identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinKey {
    left: RelationValueRef,
    right: RelationValueRef,
    operator: PgComparisonOp,
}

impl JoinKey {
    pub fn try_new(
        left: RelationValueRef,
        right: RelationValueRef,
        operator: PgComparisonOp,
    ) -> Result<Self, QueryPlanError> {
        let key = Self {
            left,
            right,
            operator,
        };
        key.validate_semantics()?;
        Ok(key)
    }

    #[inline]
    pub const fn left(self) -> RelationValueRef {
        self.left
    }

    #[inline]
    pub const fn right(self) -> RelationValueRef {
        self.right
    }

    #[inline]
    pub const fn operator(self) -> PgComparisonOp {
        self.operator
    }

    pub(crate) fn validate_semantics(self) -> Result<ExprType, QueryPlanError> {
        if !self.left.has_valid_execution_type()
            || !self.right.has_valid_execution_type()
        {
            return Err(QueryPlanError::UnsupportedJoinKey);
        }
        let left = self.left.execution_type();
        let right = self.right.execution_type();
        // Keep the complete execution type contract, including NUMERIC typmod
        // and proven character(n) width. Decimal coefficients use each column's
        // declared scale, so comparing differently scaled coefficients without
        // coercion is not PostgreSQL numeric equality.
        if left != right
            || !Self::supports_type(left)
            || !Self::supports_operator_semantics(left, self.operator)
            || PgComparisonSignature::for_operator(self.operator.opno)
                .filter(|signature| {
                    signature.left_type() == self.left.value_type().type_oid
                        && signature.right_type() == self.right.value_type().type_oid
                })
                .map(PgComparisonSignature::kind)
                != Some(PgComparisonKind::Equal)
        {
            return Err(QueryPlanError::UnsupportedJoinKey);
        }
        Ok(left)
    }

    fn supports_type(value_type: ExprType) -> bool {
        match value_type.type_oid {
            pg_sys::BOOLOID
            | pg_sys::INT2OID
            | pg_sys::INT4OID
            | pg_sys::INT8OID
            | pg_sys::DATEOID
            | pg_sys::UUIDOID
            // Equal values have equal bytes, as in a hash group key.
            | pg_sys::BYTEAOID
            // For floats, DataFusion's hash and key comparator fold -0 into
            // +0 and keep NaN payloads apart, an accepted engine difference
            // from PostgreSQL's float4eq/float8eq.
            | pg_sys::FLOAT4OID
            | pg_sys::FLOAT8OID => {
                value_type.typmod == -1 && value_type.collation == pg_sys::InvalidOid
            }
            // Both keys have one type, typmod included, and every precision
            // stores microseconds since the epoch, so equal values are equal
            // microseconds, as `OrderingSemantics` compares a sort key.
            pg_sys::TIMESTAMPOID | pg_sys::TIMESTAMPTZOID => {
                value_type.typmod >= -1 && value_type.collation == pg_sys::InvalidOid
            }
            pg_sys::TEXTOID => {
                value_type.typmod == -1
                    && value_type.collation != pg_sys::InvalidOid
                    // Hash keys use the stored UTF-8 bytes. Decline
                    // nondeterministic collations: PostgreSQL's texteq uses
                    // collation comparison there, so byte hashing is not an
                    // exact equality implementation.
                    && unsafe {
                        PgTextComparisonSemantics::for_equality_collation(
                            value_type.collation,
                        )
                    }
                    .is_some()
            }
            // Stored character(n) values are padded to the declared width,
            // and both keys share one type, so equal values have equal bytes;
            // the operator proof requires a deterministic collation.
            pg_sys::BPCHAROID => PgBpcharSemantics::for_type(value_type).is_some(),
            pg_sys::NUMERICOID => {
                // The managed Iceberg source exposes the finite Decimal128
                // domain and rejects NaN/Infinity at the provider boundary.
                // Equality and hashing are aligned for every value admitted by
                // this source ABI. Supporting the complete PostgreSQL NUMERIC
                // domain requires a separate provider representation change,
                // not join-local coercion or a weakened equality rule.
                Decimal128Semantics::for_type(value_type).is_some()
            }
            _ => false,
        }
    }

    fn supports_operator_semantics(
        value_type: ExprType,
        operator: PgComparisonOp,
    ) -> bool {
        if value_type.type_oid == pg_sys::TEXTOID {
            return operator.inputcollid == value_type.collation
                && unsafe {
                    PgTextComparisonSemantics::for_comparison(
                        operator.identity(),
                        PgComparisonKind::Equal,
                    )
                }
                .is_some();
        }
        if value_type.type_oid == pg_sys::BPCHAROID {
            return operator.inputcollid == value_type.collation
                && PgBpcharSemantics::for_type(value_type).and_then(
                    |semantics| unsafe { semantics.comparison(operator.identity()) },
                ) == Some(PgComparisonKind::Equal);
        }
        operator.opcollid == pg_sys::InvalidOid
            && operator.inputcollid == pg_sys::InvalidOid
    }
}

/// Binary join with equi keys and an optional residual evaluated as part of ON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinNode {
    join_type: JoinType,
    left: Box<QueryNode>,
    right: Box<QueryNode>,
    keys: Box<[JoinKey]>,
    on_filter: Option<ExecutionExpr>,
    null_aware: bool,
    mark_filter: Option<MarkFilter>,
    mark_output: Option<OutputId>,
    prefers_right_build: bool,
    estimated_key_rows: RowEstimate,
    estimated_rows: RowEstimate,
}

impl JoinNode {
    pub fn new(
        join_type: JoinType,
        left: QueryNode,
        right: QueryNode,
        keys: Box<[JoinKey]>,
        on_filter: Option<ExecutionExpr>,
        estimated_key_rows: f64,
        estimated_rows: f64,
    ) -> Result<Self, QueryPlanError> {
        // A keyless inner join is a cross product, filtered by `on_filter`
        // if any; keyless SEMI/ANTI joins are EXISTS and NOT EXISTS. An outer
        // join always has a key.
        if join_type == JoinType::LeftMark
            || (keys.is_empty() && !join_type.allows_keyless())
        {
            return Err(QueryPlanError::EmptyJoinKeys);
        }
        Ok(Self {
            join_type,
            left: Box::new(left),
            right: Box::new(right),
            keys,
            on_filter,
            null_aware: false,
            mark_filter: None,
            mark_output: None,
            prefers_right_build: false,
            estimated_key_rows: RowEstimate::try_new(estimated_key_rows)?,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
        })
    }

    pub fn new_null_aware_anti(
        left: QueryNode,
        right: QueryNode,
        key: JoinKey,
        estimated_key_rows: f64,
        estimated_rows: f64,
    ) -> Result<Self, QueryPlanError> {
        Ok(Self {
            join_type: JoinType::LeftAnti,
            left: Box::new(left),
            right: Box::new(right),
            keys: Box::new([key]),
            on_filter: None,
            null_aware: true,
            mark_filter: None,
            mark_output: None,
            prefers_right_build: false,
            estimated_key_rows: RowEstimate::try_new(estimated_key_rows)?,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
        })
    }

    /// Construct the closed SubPlan Mark shape. The synthetic mark is consumed
    /// by the compiler and can never be referenced by a Project expression.
    pub fn new_filtered_mark_subplan(
        left: QueryNode,
        right: QueryNode,
        key: JoinKey,
        null_test: ColumnRef,
        anti: bool,
        estimated_key_rows: f64,
        estimated_rows: f64,
    ) -> Result<Self, QueryPlanError> {
        let filter = MarkFilter::new(null_test, anti);
        if !matches!(
            key.left(),
            RelationValueRef::Column(column) if filter.null_test.same_storage_column(column)
        ) {
            return Err(QueryPlanError::UnsupportedTopology);
        }
        Ok(Self {
            join_type: JoinType::LeftMark,
            left: Box::new(left),
            right: Box::new(right),
            keys: Box::new([key]),
            on_filter: None,
            null_aware: false,
            mark_filter: Some(filter),
            mark_output: None,
            prefers_right_build: false,
            estimated_key_rows: RowEstimate::try_new(estimated_key_rows)?,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
        })
    }

    /// A boolean SubPlan as a join: every left row, with `mark_output`
    /// true when some right row matches the keys and `on_filter`, else
    /// false. It is EXISTS over the matching rows; `x IN (subquery)` only
    /// where neither side can be NULL.
    pub fn new_mark_output(
        left: QueryNode,
        right: QueryNode,
        keys: Box<[JoinKey]>,
        on_filter: Option<ExecutionExpr>,
        mark_output: OutputId,
        estimated_key_rows: f64,
        estimated_rows: f64,
    ) -> Result<Self, QueryPlanError> {
        if keys.is_empty() && on_filter.is_none() {
            return Err(QueryPlanError::EmptyJoinKeys);
        }
        Ok(Self {
            join_type: JoinType::LeftMark,
            left: Box::new(left),
            right: Box::new(right),
            keys,
            on_filter,
            null_aware: false,
            mark_filter: None,
            mark_output: Some(mark_output),
            prefers_right_build: false,
            estimated_key_rows: RowEstimate::try_new(estimated_key_rows)?,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
        })
    }

    /// This join with its right input as the preferred hash join build input.
    #[must_use]
    pub const fn with_right_build_preference(mut self, prefers: bool) -> Self {
        self.prefers_right_build = prefers;
        self
    }

    /// Whether a hash join should build the right input even where it is the
    /// larger one, because PostgreSQL chose to hash it. Without the preference
    /// the engine builds the smaller input.
    #[inline]
    pub const fn prefers_right_build(&self) -> bool {
        self.prefers_right_build
    }

    #[inline]
    pub const fn join_type(&self) -> JoinType {
        self.join_type
    }

    #[inline]
    pub fn left(&self) -> &QueryNode {
        &self.left
    }

    #[inline]
    pub fn right(&self) -> &QueryNode {
        &self.right
    }

    #[inline]
    pub fn keys(&self) -> &[JoinKey] {
        &self.keys
    }

    #[inline]
    pub const fn on_filter(&self) -> Option<&ExecutionExpr> {
        self.on_filter.as_ref()
    }

    #[inline]
    pub const fn null_aware(&self) -> bool {
        self.null_aware
    }

    #[inline]
    pub const fn mark_filter(&self) -> Option<MarkFilter> {
        self.mark_filter
    }

    /// The output a LeftMark join emits its non-null mark as.
    #[inline]
    pub const fn mark_output(&self) -> Option<OutputId> {
        self.mark_output
    }

    /// The type of a mark output.
    pub const fn mark_type() -> ExprType {
        ExprType {
            type_oid: pg_sys::BOOLOID,
            typmod: -1,
            collation: pg_sys::InvalidOid,
        }
    }

    /// The NULL-sensitive anti SubPlan this join implements, if any: a
    /// null-aware anti join, or an anti Mark join, whose validated filter ORs
    /// the inverted mark with the outer key's NULL test.
    #[inline]
    pub const fn null_sensitive_anti_mode(&self) -> Option<NullSensitiveAntiMode> {
        if self.null_aware {
            return Some(NullSensitiveAntiMode::NotIn);
        }
        match self.mark_filter {
            Some(filter) if filter.anti => Some(NullSensitiveAntiMode::NullOrNotIn),
            _ => None,
        }
    }

    /// Rows passing the equi keys before the join-level residual is applied.
    #[inline]
    pub const fn estimated_key_rows(&self) -> f64 {
        self.estimated_key_rows.get()
    }

    #[inline]
    pub const fn estimated_rows(&self) -> f64 {
        self.estimated_rows.get()
    }

    /// Output tuple width over inputs of the given widths.
    #[inline]
    pub const fn output_width(&self, left: i32, right: i32) -> i32 {
        if self.join_type.emits_right() {
            left.saturating_add(right)
        } else if self.mark_output.is_some() {
            left.saturating_add(1)
        } else {
            left
        }
    }
}
