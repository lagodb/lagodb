//! Aggref lowering: each PostgreSQL aggregate call of a stage as the
//! engine's `AggCall`, with its arguments, FILTER and ORDER BY.

use std::ffi::{CStr, CString};

use lagodb_core::expr::{ExprType, PgOrderingDirection};
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{AggCall, AggregateArguments, AggregateOrderExpr};
use pgrx::pg_sys;

use super::AggregateStageBuilder;
use crate::query_host::planning::expression::{
    ExpressionScope, PredicateDomain, QueryExpressionPlanner,
};

impl AggregateStageBuilder<'_> {
    /// The call `aggregate` computes, defining `output`: a plain,
    /// non-variadic, unsplit Aggref of this level whose arguments, FILTER
    /// and ORDER BY the engine lowers.
    pub(super) unsafe fn build_aggregate(
        &mut self,
        aggregate: *mut pg_sys::Aggref,
        output: OutputId,
    ) -> Option<AggCall> {
        let aggregate = unsafe { &*aggregate };
        if !aggregate.aggdirectargs.is_null()
            || aggregate.aggvariadic
            || aggregate.agglevelsup != 0
            || aggregate.aggsplit != pg_sys::AggSplit::AGGSPLIT_SIMPLE
        {
            return None;
        }
        let semantic_arguments = unsafe { Self::semantic_arguments(aggregate.args) };
        let (arguments, argument_type) = if aggregate.aggstar {
            if !semantic_arguments.is_empty() {
                return None;
            }
            (AggregateArguments::None, None)
        } else if u32::from(aggregate.aggfnoid) == pg_sys::F_STRING_AGG_TEXT_TEXT {
            let &[value, delimiter] = semantic_arguments.as_slice() else {
                return None;
            };
            let expression = unsafe { (*value).expr };
            let scope = ExpressionScope::scalar(self.root);
            let value =
                unsafe { self.expressions.lower(expression.cast(), scope) }.ok()?;
            let argument_type = self
                .expressions
                .aggregate_argument_type(expression, &value, scope);
            let delimiter = unsafe { Self::string_agg_delimiter((*delimiter).expr) }?;
            (
                AggregateArguments::StringAgg { value, delimiter },
                Some(argument_type),
            )
        } else {
            let &[target] = semantic_arguments.as_slice() else {
                return None;
            };
            let expression = unsafe { (*target).expr };
            let scope = ExpressionScope::scalar(self.root);
            let value =
                unsafe { self.expressions.lower(expression.cast(), scope) }.ok()?;
            let argument_type = self
                .expressions
                .aggregate_argument_type(expression, &value, scope);
            (AggregateArguments::Unary(value), Some(argument_type))
        };
        let distinct = !aggregate.aggdistinct.is_null();
        let filter = if aggregate.aggfilter.is_null() {
            None
        } else {
            Some(
                unsafe {
                    self.expressions.lower(
                        aggregate.aggfilter.cast(),
                        ExpressionScope::predicate(self.root, PredicateDomain::Exact),
                    )
                }
                .ok()?,
            )
        };
        let call = AggCall::try_new(
            aggregate.aggfnoid,
            arguments,
            argument_type,
            distinct,
            filter,
            ExprType {
                type_oid: aggregate.aggtype,
                typmod: unsafe {
                    pg_sys::exprTypmod(aggregate as *const _ as *const pg_sys::Node)
                },
                collation: aggregate.aggcollid,
            },
            output,
        )
        .ok()?;
        let order_by = unsafe { self.build_aggregate_order_by(aggregate, &call) }?;
        call.try_with_order_by(order_by.into_boxed_slice()).ok()
    }

    unsafe fn semantic_arguments(
        arguments: *mut pg_sys::List,
    ) -> Vec<*mut pg_sys::TargetEntry> {
        let count = unsafe { pg_sys::list_length(arguments) };
        let mut semantic = Vec::with_capacity(count as usize);
        for index in 0..count {
            let target = unsafe { pg_sys::list_nth(arguments, index) }
                .cast::<pg_sys::TargetEntry>();
            if !unsafe { (*target).resjunk } {
                semantic.push(target);
            }
        }
        semantic
    }

    unsafe fn build_aggregate_order_by(
        &mut self,
        aggregate: &pg_sys::Aggref,
        call: &AggCall,
    ) -> Option<Vec<AggregateOrderExpr>> {
        let count = unsafe { pg_sys::list_length(aggregate.aggorder) };
        let honors_order_by = call.kind().honors_order_by();
        if count > 0 && call.result_depends_on_input_order() && !honors_order_by {
            return None;
        }
        let mut order_by = if honors_order_by {
            Vec::with_capacity(count as usize)
        } else {
            Vec::new()
        };
        // An order-insensitive transition can omit sorting only after proving
        // that the skipped expression is a direct column and the comparator is
        // a side-effect-free built-in operator. Implementations that honor
        // ORDER BY retain the same proof before lowering the key into the IR.
        for index in 0..count {
            let clause = unsafe { pg_sys::list_nth(aggregate.aggorder, index) }
                .cast::<pg_sys::SortGroupClause>();
            let target = unsafe {
                pg_sys::get_sortgroupref_tle(
                    (*clause).tleSortGroupRef,
                    aggregate.args,
                )
            };
            let target_expression = unsafe { (*target).expr };
            let direct =
                unsafe { QueryExpressionPlanner::unwrap_relabel(target_expression) };
            if unsafe { (*direct).type_ } != pg_sys::NodeTag::T_Var {
                return None;
            }
            let direction =
                PgOrderingDirection::from_builtin_sort_operator(unsafe {
                    (*clause).sortop
                })?;
            if !honors_order_by {
                continue;
            }
            let expression = unsafe {
                self.expressions.lower(
                    target_expression.cast(),
                    ExpressionScope::scalar(self.root),
                )
            }
            .ok()?;
            order_by.push(
                AggregateOrderExpr::try_new(expression, direction, unsafe {
                    (*clause).nulls_first
                })
                .ok()?,
            );
        }
        Some(order_by)
    }

    unsafe fn string_agg_delimiter(expression: *mut pg_sys::Expr) -> Option<CString> {
        let expression =
            unsafe { QueryExpressionPlanner::unwrap_relabel(expression) };
        if unsafe { (*expression).type_ } != pg_sys::NodeTag::T_Const {
            return None;
        }
        let constant = expression.cast::<pg_sys::Const>();
        if unsafe { (*constant).consttype != pg_sys::TEXTOID } {
            return None;
        }
        // PostgreSQL treats a NULL STRING_AGG delimiter as no separator.
        // DataFusion requires a non-null literal delimiter, so the empty
        // literal is the equivalent representation at this plan boundary.
        if unsafe { (*constant).constisnull } {
            return Some(c"".to_owned());
        }
        let text =
            unsafe { (*constant).constvalue.cast_mut_ptr::<pg_sys::varlena>() };
        // `text_to_cstring` returns a palloc'd copy, never NULL.
        Some(unsafe { CStr::from_ptr(pg_sys::text_to_cstring(text)) }.to_owned())
    }
}
