//! Two-stage aggregation: which calls split into partial calls over a finer
//! grouping and a call combining their results over the coarser one, how
//! they split, and the types the combining call reads.
//!
//! Planning splits calls ([`AggCall::decompose`]) and plan decoding rebuilds
//! the combining call ([`AggCall::try_combine`]), both by this module's
//! rules, each checking them on its own side of the plan contract.

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use super::super::{
    ExecutionExpr, FixedDecimalType, QueryPlanError, ScalarFunctionKind,
};
use super::{AggCall, AggregateArguments, AggregateDecomposition, AggregateKind};

/// How a call splits in two stages: COUNT, MIN, MAX, SUM, and AVG over
/// integers or `float8`, whose result is a function of partial results.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Split {
    /// One partial call, the call itself, whose results the same function
    /// combines.
    Same,
    /// `sum(real)`: a `float8` partial sum, rounded to `real` once, after
    /// combining.
    FloatSum,
    /// AVG: a `float8` partial sum and a partial count.
    Average,
}

impl Split {
    /// How the call `function_oid` of `kind` splits, `None` if it does not.
    fn of(kind: AggregateKind, function_oid: pg_sys::Oid) -> Option<Self> {
        match kind {
            AggregateKind::Count
            | AggregateKind::Min
            | AggregateKind::Max
            | AggregateKind::NumericSum => Some(Self::Same),
            AggregateKind::Sum if u32::from(function_oid) == pg_sys::F_SUM_FLOAT4 => {
                Some(Self::FloatSum)
            }
            AggregateKind::Sum => Some(Self::Same),
            AggregateKind::Average
                if u32::from(function_oid) != pg_sys::F_AVG_FLOAT4 =>
            {
                Some(Self::Average)
            }
            _ => None,
        }
    }
}

impl AggCall {
    /// The call combining, over groups of a coarser grouping, the partial
    /// results of the call `function_oid` returning `result_type` as
    /// `output`: `partial` of type `argument_type`, and for AVG `count`.
    /// [`Self::decompose`] builds it; plan decoding rebuilds it.
    pub fn try_combine(
        function_oid: pg_sys::Oid,
        partial: ExecutionExpr,
        count: Option<Box<ExecutionExpr>>,
        argument_type: ExprType,
        result_type: ExprType,
        output: OutputId,
    ) -> Result<Self, QueryPlanError> {
        let kind = AggregateKind::for_function(function_oid)
            .ok_or(QueryPlanError::UnsupportedAggregate)?;
        let split = Split::of(kind, function_oid)
            .ok_or(QueryPlanError::UnsupportedAggregate)?;
        if count.is_some() != (split == Split::Average) {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        let aggregate = Self {
            function_oid,
            kind,
            arguments: AggregateArguments::Combine { partial, count },
            argument_type: Some(argument_type),
            distinct: false,
            order_by: Box::new([]),
            filter: None,
            result_type,
            output,
        };
        aggregate.validate_combine_types()?;
        Ok(aggregate)
    }

    /// This call split in two stages: the calls computing its partial
    /// results over groups of a finer grouping, each with an output from
    /// `allocate`, and the call combining them over the coarser groups as
    /// this call's output. `None` for a call whose result is not a function
    /// of its partial results: DISTINCT, ordered, and every aggregate but
    /// COUNT, MIN, MAX, SUM and AVG over integers or `float8`.
    ///
    /// Each partial call has this call's FILTER and passes the checks this
    /// call passed. The partials accumulate as the one-stage call does, and
    /// the combining call has this call's result type and executes in its
    /// execution type ([`Self::execution_result_type`]):
    /// - COUNT, MIN, MAX and SUM but `sum(real)` have one partial call, this
    ///   call itself; a partial SUM's fixed decimal type holds every sum of
    ///   its input, so every sum of partial sums.
    /// - `sum(real)` sums its argument as `float8`, as the one-stage call
    ///   does, and rounds to `real` once, after combining.
    /// - AVG sums its argument as `float8`, as DataFusion's AVG does over
    ///   integers, and counts it; combined, the sum of the partial sums is
    ///   divided by the sum of the partial counts. Its argument and FILTER
    ///   are read by both partial calls, so a volatile one does not
    ///   decompose, nor a computed argument under a FILTER, which DataFusion
    ///   would evaluate twice.
    ///
    /// An argument cast to `float8` cannot fail, so the partial calls accept
    /// this call's FILTER ([`Self::try_new`]).
    pub fn decompose(
        &self,
        mut allocate: impl FnMut() -> OutputId,
    ) -> Option<AggregateDecomposition> {
        if self.distinct || !self.order_by.is_empty() || self.is_combine() {
            return None;
        }
        let split = Split::of(self.kind, self.function_oid)?;
        let float8 = ExprType {
            type_oid: pg_sys::FLOAT8OID,
            typmod: -1,
            collation: pg_sys::InvalidOid,
        };
        let partial_call =
            |function_oid: u32, arguments, argument_type, result_type, output| {
                Self::try_new(
                    function_oid.into(),
                    arguments,
                    argument_type,
                    false,
                    self.filter.clone(),
                    result_type,
                    output,
                )
                .ok()
            };
        // `float8` sum of the argument, the accumulator of the one-stage
        // `sum(real)` and of DataFusion's AVG over integers.
        let float_sum = |output| {
            let argument = self.argument()?.clone();
            let argument = if self.argument_type? == float8 {
                argument
            } else {
                ExecutionExpr::Function {
                    kind: ScalarFunctionKind::FloatCast,
                    arguments: Box::new([argument]),
                    input_collation: pg_sys::InvalidOid,
                    result_type: float8,
                }
            };
            partial_call(
                pg_sys::F_SUM_FLOAT8,
                AggregateArguments::Unary(argument),
                Some(float8),
                float8,
                output,
            )
        };
        let same_call = |output| {
            partial_call(
                u32::from(self.function_oid),
                self.arguments.clone(),
                self.argument_type,
                self.result_type,
                output,
            )
        };
        let (partials, count) = match split {
            Split::Same => (vec![same_call(allocate())?], None),
            Split::FloatSum => (vec![float_sum(allocate())?], None),
            Split::Average => {
                // DataFusion's common subexpression elimination computes an
                // argument both partial calls read once, below them, but not
                // under a FILTER, which reads its argument only on the rows
                // the FILTER keeps: a computed argument would then be
                // evaluated twice.
                if self.argument().is_some_and(ExecutionExpr::is_volatile)
                    || self.filter.as_ref().is_some_and(ExecutionExpr::is_volatile)
                    || (self.filter.is_some()
                        && !self
                            .argument()
                            .is_some_and(ExecutionExpr::is_simple_reference))
                {
                    return None;
                }
                let sum = float_sum(allocate())?;
                let count = partial_call(
                    pg_sys::F_COUNT_ANY,
                    self.arguments.clone(),
                    self.argument_type,
                    ExprType {
                        type_oid: pg_sys::INT8OID,
                        ..float8
                    },
                    allocate(),
                )?;
                (vec![sum, count], Some(1))
            }
        };
        let reference = |call: &Self| {
            ExecutionExpr::output_in(call.output, call.execution_result_type())
        };
        let partial = &partials[0];
        let combine = Self::try_combine(
            self.function_oid,
            reference(partial),
            count.map(|index| Box::new(reference(&partials[index]))),
            Self::partial_argument_type(partial),
            self.result_type,
            self.output,
        )
        .ok()?;
        Some(AggregateDecomposition { partials, combine })
    }

    /// The type a combining call reads `partial`'s output in, as plan
    /// validation types an aggregate argument: a NUMERIC result in its
    /// fixed decimal type.
    fn partial_argument_type(partial: &Self) -> ExprType {
        match FixedDecimalType::for_type(partial.execution_result_type()) {
            Some(decimal_type) => decimal_type.value_type(),
            None => partial.result_type,
        }
    }

    /// Check a combining call's partial result types: the type each partial
    /// call [`Self::decompose`] builds returns, as plan validation types an
    /// aggregate argument, and the original call's result type.
    fn validate_combine_types(&self) -> Result<(), QueryPlanError> {
        let exact = |type_oid| ExprType {
            type_oid,
            typmod: -1,
            collation: pg_sys::InvalidOid,
        };
        let int8_sum = FixedDecimalType::new(38, 0)
            .expect("NUMERIC(38,0) is a valid fixed decimal type")
            .value_type();
        let argument_type = self.argument_type();
        let valid = match u32::from(self.function_oid()) {
            pg_sys::F_COUNT_ | pg_sys::F_COUNT_ANY => {
                argument_type == Some(exact(pg_sys::INT8OID))
                    && self.result_type() == exact(pg_sys::INT8OID)
            }
            pg_sys::F_SUM_INT2 | pg_sys::F_SUM_INT4 => {
                argument_type == Some(exact(pg_sys::INT8OID))
                    && self.result_type() == exact(pg_sys::INT8OID)
            }
            pg_sys::F_SUM_INT8 => {
                argument_type == Some(int8_sum)
                    && self.result_type() == exact(pg_sys::NUMERICOID)
            }
            pg_sys::F_SUM_NUMERIC => {
                argument_type.and_then(FixedDecimalType::for_type).is_some()
                    && self.result_type() == exact(pg_sys::NUMERICOID)
            }
            // AVG and `sum(real)` read `float8` partial sums.
            pg_sys::F_AVG_INT2 | pg_sys::F_AVG_INT4 | pg_sys::F_AVG_INT8 => {
                argument_type == Some(exact(pg_sys::FLOAT8OID))
                    && self.result_type() == exact(pg_sys::NUMERICOID)
            }
            pg_sys::F_AVG_FLOAT8 => {
                argument_type == Some(exact(pg_sys::FLOAT8OID))
                    && self.result_type() == exact(pg_sys::FLOAT8OID)
            }
            pg_sys::F_SUM_FLOAT4 => {
                argument_type == Some(exact(pg_sys::FLOAT8OID))
                    && self.result_type() == exact(pg_sys::FLOAT4OID)
            }
            // MIN, MAX and `sum(float8)` read partial results of their own
            // argument and result type.
            _ => return self.validate_argument_type(argument_type),
        };
        if !valid {
            return Err(QueryPlanError::UnsupportedAggregate);
        }
        Ok(())
    }
}
