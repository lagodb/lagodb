//! Query-level ordering over materialized query outputs.

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;

use super::ordering::{
    OrderingSemantics, SortComparison, SortDirection, SortOperator,
};
use super::{QueryNode, QueryPlanError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortExpr {
    output: OutputId,
    result_type: ExprType,
    execution_type: ExprType,
    direction: SortDirection,
    nulls_first: bool,
    operator: SortOperator,
    comparison: SortComparison,
}

impl SortExpr {
    /// A key ordering `output`, of PostgreSQL type `result_type`, by its
    /// engine values of `execution_type`, compared as PostgreSQL's
    /// `operator` compares them. The
    /// output carries neither type, which only the input's facts hold, so
    /// the key carries them as a grouping key does
    /// ([`GroupExpr`](super::GroupExpr)), and plan validation proves them
    /// against those facts.
    pub fn try_new(
        output: OutputId,
        result_type: ExprType,
        execution_type: ExprType,
        direction: SortDirection,
        nulls_first: bool,
        operator: SortOperator,
    ) -> Result<Self, QueryPlanError> {
        let comparison = OrderingSemantics::query_sort_comparison(
            result_type,
            execution_type,
            operator,
        )
        .ok_or(QueryPlanError::UnsupportedSortKey)?;
        Ok(Self {
            output,
            result_type,
            execution_type,
            direction,
            nulls_first,
            operator,
            comparison,
        })
    }

    #[inline]
    pub const fn output(self) -> OutputId {
        self.output
    }

    #[inline]
    pub const fn result_type(self) -> ExprType {
        self.result_type
    }

    #[inline]
    pub const fn execution_type(self) -> ExprType {
        self.execution_type
    }

    #[inline]
    pub const fn direction(self) -> SortDirection {
        self.direction
    }

    #[inline]
    pub const fn nulls_first(self) -> bool {
        self.nulls_first
    }

    /// The PostgreSQL comparison the key follows.
    #[inline]
    pub const fn operator(self) -> SortOperator {
        self.operator
    }

    /// How the engine compares the key's values, which its types and
    /// operator determine.
    #[inline]
    pub const fn comparison(self) -> SortComparison {
        self.comparison
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortNode {
    input: Box<QueryNode>,
    keys: Box<[SortExpr]>,
}

impl SortNode {
    pub fn new(
        input: QueryNode,
        keys: Box<[SortExpr]>,
    ) -> Result<Self, QueryPlanError> {
        if keys.is_empty() {
            return Err(QueryPlanError::EmptySort);
        }
        Ok(Self {
            input: Box::new(input),
            keys,
        })
    }

    #[inline]
    pub fn input(&self) -> &QueryNode {
        &self.input
    }

    #[inline]
    pub fn keys(&self) -> &[SortExpr] {
        &self.keys
    }
}
