//! Aggregate semantic IR nodes.

use std::ffi::CString;

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

mod combine;
mod eager;
mod grouping_sets;
mod row_count;
mod semantics;

pub use grouping_sets::{GroupingCall, GroupingCascade, GroupingSets};

use super::ordering::{OrderingSemantics, SortDirection};
use super::semantics::ScalarSemantics;
use super::{
    Decimal128Semantics, ExecutionExpr, FixedDecimalType, QueryNode, QueryPlanError,
    RowEstimate,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggregateKind {
    Count,
    Min,
    Max,
    Sum,
    Average,
    NumericSum,
    NumericAverage,
    VarianceSample,
    VariancePopulation,
    StddevSample,
    StddevPopulation,
    BoolAnd,
    BoolOr,
    ArrayAgg,
    StringAgg,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggregateArguments {
    None,
    Unary(ExecutionExpr),
    StringAgg {
        value: ExecutionExpr,
        delimiter: CString,
    },
    /// The partial results of the call over groups of a finer grouping
    /// ([`AggCall::decompose`]): `partial` its own partial result, and for
    /// AVG `count` the partial count of its non-NULL arguments, boxed so
    /// this rare variant does not grow every call past `StringAgg`.
    Combine {
        partial: ExecutionExpr,
        count: Option<Box<ExecutionExpr>>,
    },
}

impl AggregateArguments {
    #[inline]
    pub const fn primary(&self) -> Option<&ExecutionExpr> {
        match self {
            Self::None => None,
            Self::Unary(argument)
            | Self::StringAgg {
                value: argument, ..
            }
            | Self::Combine {
                partial: argument, ..
            } => Some(argument),
        }
    }

    /// The partial count a combined AVG reads beside its partial sum.
    #[inline]
    pub fn combined_count(&self) -> Option<&ExecutionExpr> {
        match self {
            Self::Combine { count, .. } => count.as_deref(),
            Self::None | Self::Unary(_) | Self::StringAgg { .. } => None,
        }
    }

    #[inline]
    pub const fn delimiter(&self) -> Option<&CString> {
        match self {
            Self::StringAgg { delimiter, .. } => Some(delimiter),
            Self::None | Self::Unary(_) | Self::Combine { .. } => None,
        }
    }

    #[inline]
    pub const fn semantic_len(&self) -> usize {
        match self {
            Self::None => 0,
            Self::Unary(_) => 1,
            Self::StringAgg { .. } => 2,
            Self::Combine { count, .. } => 1 + count.is_some() as usize,
        }
    }
}

/// A call split by [`AggCall::decompose`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregateDecomposition {
    /// The calls over the finer grouping, each a partial result.
    pub partials: Vec<AggCall>,
    /// The call over the coarser grouping reading the partial results.
    pub combine: AggCall,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregateOrderExpr {
    expression: ExecutionExpr,
    direction: SortDirection,
    nulls_first: bool,
}

impl AggregateOrderExpr {
    pub fn try_new(
        expression: ExecutionExpr,
        direction: SortDirection,
        nulls_first: bool,
    ) -> Result<Self, QueryPlanError> {
        let ExecutionExpr::Column(column) = &expression else {
            return Err(QueryPlanError::UnsupportedAggregate);
        };
        // A scan column executes in the type it declares.
        if !OrderingSemantics::supports_aggregate_order(
            column.value_type,
            column.value_type,
        ) {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        Ok(Self {
            expression,
            direction,
            nulls_first,
        })
    }

    #[inline]
    pub const fn expression(&self) -> &ExecutionExpr {
        &self.expression
    }

    #[inline]
    pub const fn direction(&self) -> SortDirection {
        self.direction
    }

    #[inline]
    pub const fn nulls_first(&self) -> bool {
        self.nulls_first
    }
}

/// Complete semantic gate for one PostgreSQL aggregate call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggCall {
    function_oid: pg_sys::Oid,
    kind: AggregateKind,
    arguments: AggregateArguments,
    argument_type: Option<ExprType>,
    distinct: bool,
    order_by: Box<[AggregateOrderExpr]>,
    filter: Option<ExecutionExpr>,
    result_type: ExprType,
    output: OutputId,
}

impl AggCall {
    /// A call over `arguments`, whose primary argument has `argument_type`:
    /// PostgreSQL's type, a NUMERIC one's fixed decimal type.
    ///
    /// An output of the aggregate's input carries no type, which only the
    /// input's facts hold, so the call carries it as a group key does
    /// ([`GroupExpr::try_new`]), and plan validation proves it against those
    /// facts.
    pub fn try_new(
        function_oid: pg_sys::Oid,
        arguments: AggregateArguments,
        argument_type: Option<ExprType>,
        distinct: bool,
        filter: Option<ExecutionExpr>,
        result_type: ExprType,
        output: OutputId,
    ) -> Result<Self, QueryPlanError> {
        if argument_type.is_some() != arguments.primary().is_some() {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        let aggregate = Self {
            function_oid,
            kind: AggregateKind::classify(function_oid, &arguments)?,
            arguments,
            argument_type,
            distinct,
            order_by: Box::new([]),
            filter,
            result_type,
            output,
        };
        // PostgreSQL evaluates an aggregate FILTER before its arguments. A
        // grouped DataFusion aggregate may evaluate argument expressions
        // first, so accepting an arbitrary expression here could expose an
        // error or volatile side effect on a row PostgreSQL would filter out.
        // An argument that cannot fail, such as a direct column or its cast
        // to `float8`, has no such evaluation behavior to reorder.
        if aggregate.filter.is_some()
            && aggregate
                .arguments
                .primary()
                .is_some_and(|argument| !argument.cannot_fail(&|_| false))
        {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        aggregate.validate_argument_type(argument_type)?;
        Ok(aggregate)
    }

    /// Whether the call combines partial results ([`Self::try_combine`]).
    #[inline]
    pub const fn is_combine(&self) -> bool {
        matches!(self.arguments, AggregateArguments::Combine { .. })
    }

    /// Attach validated aggregate ordering to an implementation that honors it.
    pub fn try_with_order_by(
        mut self,
        order_by: Box<[AggregateOrderExpr]>,
    ) -> Result<Self, QueryPlanError> {
        if !order_by.is_empty() && !self.kind.honors_order_by() {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        self.order_by = order_by;
        Ok(self)
    }

    #[inline]
    pub const fn function_oid(&self) -> pg_sys::Oid {
        self.function_oid
    }

    #[inline]
    pub const fn kind(&self) -> AggregateKind {
        self.kind
    }

    #[inline]
    pub const fn arguments(&self) -> &AggregateArguments {
        &self.arguments
    }

    #[inline]
    pub const fn argument(&self) -> Option<&ExecutionExpr> {
        self.arguments.primary()
    }

    /// The primary argument's type, as [`Self::try_new`] received it.
    #[inline]
    pub const fn argument_type(&self) -> Option<ExprType> {
        self.argument_type
    }

    #[inline]
    pub const fn is_distinct(&self) -> bool {
        self.distinct
    }

    #[inline]
    pub fn order_by(&self) -> &[AggregateOrderExpr] {
        &self.order_by
    }

    /// Whether physical execution needs a growing DISTINCT state.
    ///
    /// Duplicate elimination cannot change MIN/MAX or boolean idempotent
    /// aggregates, including their NULL and empty-set behavior. Those calls
    /// retain DISTINCT in the semantic IR while lowering to their ordinary
    /// constant-space aggregate.
    #[inline]
    pub const fn uses_distinct_state(&self) -> bool {
        self.distinct
            && !matches!(
                self.kind,
                AggregateKind::Min
                    | AggregateKind::Max
                    | AggregateKind::BoolAnd
                    | AggregateKind::BoolOr
            )
    }

    /// Whether the engine's partial state of this call is the result it
    /// computes over the same rows, so that a coarser grouping can combine the
    /// results of a finer one. An ARRAY_AGG or STRING_AGG state is one too, but
    /// holds every input value, which combining would only copy again.
    pub fn state_is_result(&self) -> bool {
        matches!(
            self.kind,
            AggregateKind::Count
                | AggregateKind::Min
                | AggregateKind::Max
                | AggregateKind::Sum
                | AggregateKind::NumericSum
                | AggregateKind::BoolAnd
                | AggregateKind::BoolOr
        ) && !self.uses_distinct_state()
            && self.order_by.is_empty()
    }

    #[inline]
    pub const fn filter(&self) -> Option<&ExecutionExpr> {
        self.filter.as_ref()
    }

    #[inline]
    pub const fn result_type(&self) -> ExprType {
        self.result_type
    }

    /// Physical type emitted by DataFusion before the PostgreSQL output codec.
    /// Decimal MIN/MAX preserve their input decimal type, and SUM(int8),
    /// SUM(numeric) and AVG(numeric) emit their fixed decimal result, even
    /// though PostgreSQL's Aggref result typmod is -1. AVG, variance and
    /// standard deviation with a NUMERIC result, over integers, compute in
    /// FLOAT8.
    pub fn execution_result_type(&self) -> ExprType {
        if let Some(decimal) = self.int8_sum_decimal() {
            return decimal.value_type();
        }
        if let Some(decimal) = self
            .numeric_sum_type()
            .or_else(|| self.numeric_average_type())
        {
            return decimal.value_type();
        }
        if matches!(
            self.kind,
            AggregateKind::Average
                | AggregateKind::VarianceSample
                | AggregateKind::VariancePopulation
                | AggregateKind::StddevSample
                | AggregateKind::StddevPopulation
        ) && self.result_type.type_oid == pg_sys::NUMERICOID
        {
            return ExprType {
                type_oid: pg_sys::FLOAT8OID,
                typmod: -1,
                collation: pg_sys::InvalidOid,
            };
        }
        if matches!(self.kind, AggregateKind::Min | AggregateKind::Max)
            && self.result_type.type_oid == pg_sys::NUMERICOID
        {
            return self
                .argument()
                .and_then(ExecutionExpr::execution_type_hint)
                .unwrap_or(self.result_type);
        }
        self.result_type
    }

    /// Result type of SUM(numeric) ([`FixedDecimalType::sum`]): the exact
    /// type of a native SUM whose wrapping accumulator holds every sum, or
    /// `(38, s)` or `(76, s)` from the checked SUM; a combined SUM's partial
    /// sums' type.
    pub fn numeric_sum_type(&self) -> Option<FixedDecimalType> {
        if self.kind != AggregateKind::NumericSum {
            return None;
        }
        let argument = self.argument()?.decimal_type()?;
        // A combined SUM keeps its partial sums' type, which holds every sum
        // of the original input ([`Self::decompose`]).
        if self.is_combine() {
            return Some(argument);
        }
        Some(FixedDecimalType::sum(argument))
    }

    /// Result type of AVG(numeric): DataFusion's AVG result for its input
    /// ([`FixedDecimalType::average`]), Decimal256 beyond 38 digits. Its
    /// scale is the input scale plus 4 and the division truncates, unlike
    /// PostgreSQL's value-dependent, rounded division scale.
    pub fn numeric_average_type(&self) -> Option<FixedDecimalType> {
        if self.kind != AggregateKind::NumericAverage {
            return None;
        }
        self.argument()?
            .decimal_type()
            .map(FixedDecimalType::average)
    }

    /// Result decimal of SUM(int8), whose PostgreSQL result is NUMERIC.
    /// DataFusion's native Int64 SUM wraps on overflow, so the int8 values
    /// accumulate in i128 like PostgreSQL's int128 state, which fewer than
    /// 2^64 rows below 2^63 in magnitude never leave.
    pub fn int8_sum_decimal(&self) -> Option<Decimal128Semantics> {
        (u32::from(self.function_oid) == pg_sys::F_SUM_INT8).then(|| {
            Decimal128Semantics::new(38, 0)
                .expect("NUMERIC(38,0) is a valid Decimal128 shape")
        })
    }

    #[inline]
    pub const fn output(&self) -> OutputId {
        self.output
    }

    /// COUNT is never NULL; every other aggregate is NULL at least on empty
    /// input.
    #[inline]
    pub const fn nullable(&self) -> bool {
        self.is_null_on_empty()
    }

    /// Whether the value over no input row is NULL: PostgreSQL's aggregates
    /// other than COUNT, whose initial state is 0, return NULL when no rows
    /// are selected.
    #[inline]
    pub const fn is_null_on_empty(&self) -> bool {
        !matches!(self.kind, AggregateKind::Count)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupExpr {
    expression: ExecutionExpr,
    result_type: ExprType,
    execution_type: ExprType,
    output: OutputId,
}

impl GroupExpr {
    /// A grouping key of PostgreSQL type `result_type` whose engine values,
    /// of `execution_type`, DataFusion hash grouping compares exactly.
    ///
    /// An output of the aggregate's input carries neither type, which only
    /// the input's facts hold, so the key carries them as a join key's output
    /// does ([`RelationValueRef::Output`](super::RelationValueRef::Output)),
    /// and plan validation proves them against those facts.
    pub fn try_new(
        expression: ExecutionExpr,
        result_type: ExprType,
        execution_type: ExprType,
        output: OutputId,
    ) -> Result<Self, QueryPlanError> {
        let typed = match &expression {
            ExecutionExpr::Output(_) => true,
            ExecutionExpr::DecimalOutput { decimal_type, .. } => {
                decimal_type.value_type() == execution_type
            }
            expression if result_type.type_oid == pg_sys::BPCHAROID => {
                expression.result_type_hint() == Some(result_type)
                    && execution_type.type_oid == pg_sys::BPCHAROID
                    && execution_type.collation == result_type.collation
                    && (result_type.typmod == -1
                        || result_type.typmod == execution_type.typmod)
                    && expression
                        .bpchar_width()
                        .semantics()
                        .is_none_or(|width| width.typmod() == execution_type.typmod)
            }
            expression
                if result_type.type_oid == pg_sys::NUMERICOID
                    && execution_type.type_oid == pg_sys::FLOAT8OID =>
            {
                expression.result_type_hint() == Some(result_type)
                    && result_type.typmod == -1
                    && result_type.collation == pg_sys::InvalidOid
                    && execution_type.typmod == -1
                    && execution_type.collation == pg_sys::InvalidOid
            }
            expression => {
                expression.result_type_hint() == Some(result_type)
                    && expression.execution_type_hint() == Some(execution_type)
            }
        };
        if !typed || !ScalarSemantics::Exact.supports_hash_group_key(execution_type) {
            return Err(QueryPlanError::UnsupportedGroupKey);
        }
        Ok(Self {
            expression,
            result_type,
            execution_type,
            output,
        })
    }

    #[inline]
    pub const fn expression(&self) -> &ExecutionExpr {
        &self.expression
    }

    #[inline]
    pub const fn result_type(&self) -> ExprType {
        self.result_type
    }

    /// The key's engine type, as for [`AggCall::execution_result_type`]: a
    /// NUMERIC key executes in its fixed decimal type, and
    /// `extract(year ...)` as Int32, while PostgreSQL types both `numeric`.
    #[inline]
    pub const fn execution_type(&self) -> ExprType {
        self.execution_type
    }

    #[inline]
    pub const fn output(&self) -> OutputId {
        self.output
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregateNode {
    input: Box<QueryNode>,
    groups: Box<[GroupExpr]>,
    aggregates: Box<[AggCall]>,
    /// Grouping sets, when the aggregate groups by more than its plain keys.
    grouping_sets: Option<GroupingSets>,
    estimated_rows: RowEstimate,
    estimated_width: i32,
}

impl AggregateNode {
    pub fn new(
        input: QueryNode,
        groups: Box<[GroupExpr]>,
        aggregates: Box<[AggCall]>,
        estimated_rows: f64,
        estimated_width: i32,
    ) -> Result<Self, QueryPlanError> {
        if groups.is_empty() && aggregates.is_empty() {
            return Err(QueryPlanError::EmptyAggregate);
        }
        Ok(Self {
            input: Box::new(input),
            groups,
            aggregates,
            grouping_sets: None,
            estimated_rows: RowEstimate::try_new(estimated_rows)?,
            estimated_width,
        })
    }

    /// The aggregate grouping by `grouping_sets` of its keys instead.
    pub fn with_grouping_sets(
        mut self,
        grouping_sets: GroupingSets,
    ) -> Result<Self, QueryPlanError> {
        if grouping_sets.group_count() != self.groups.len() {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        self.grouping_sets = Some(grouping_sets);
        Ok(self)
    }

    #[inline]
    pub const fn grouping_sets(&self) -> Option<&GroupingSets> {
        self.grouping_sets.as_ref()
    }

    /// Every output the node defines: its keys', its aggregates' and its
    /// `GROUPING` calls'.
    pub fn outputs(&self) -> impl Iterator<Item = OutputId> + '_ {
        self.groups
            .iter()
            .map(GroupExpr::output)
            .chain(self.aggregates.iter().map(AggCall::output))
            .chain(
                self.grouping_sets
                    .iter()
                    .flat_map(|sets| sets.calls().iter().map(GroupingCall::output)),
            )
    }

    #[inline]
    pub fn input(&self) -> &QueryNode {
        &self.input
    }

    #[inline]
    pub fn groups(&self) -> &[GroupExpr] {
        &self.groups
    }

    #[inline]
    pub fn aggregates(&self) -> &[AggCall] {
        &self.aggregates
    }

    #[inline]
    pub const fn estimated_rows(&self) -> f64 {
        self.estimated_rows.get()
    }

    /// PostgreSQL's average output tuple width, as `PathTarget.width`.
    #[inline]
    pub const fn estimated_width(&self) -> i32 {
        self.estimated_width
    }
}
