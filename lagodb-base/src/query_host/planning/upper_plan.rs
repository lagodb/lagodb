//! Continuation of a selected query-offload path through PostgreSQL upper rels.

use std::ffi::c_void;

use lagodb_core::expr::{
    ExprType, RuntimeValueId, RuntimeValueSource, RuntimeValueSpec,
};
use lagodb_query::plan::{
    LimitEstimate, LimitNode, PlanCost, QueryFragment, QueryNode, QueryPlanData,
    QueryPlanError,
};
use pgrx::pg_sys;

use super::candidate::SingleRelationCandidate;
use super::custom_path::{RelPathList, TransparentPath};
use super::path_private::QueryPathPrivate;
use crate::query_host::error::QueryHostError;

/// Absorb only a PostgreSQL wrapper whose direct child is the already selected
/// LagoDB query path. PostgreSQL remains the authority for pathkeys, rows and
/// wrapper cost; this adapter only translates the proven operator semantics.
/// ORDER BY needs no wrapper: the candidates offer a path already ordered by
/// the level's sort pathkeys (`QueryOrdering`), which PostgreSQL then uses
/// without a Sort.
pub(super) struct UpperPlanCandidate;

struct LimitBindings {
    specs: Vec<RuntimeValueSpec>,
    expressions: Vec<*mut pg_sys::Expr>,
    offset: Option<usize>,
    count: Option<usize>,
}

impl UpperPlanCandidate {
    pub(super) unsafe fn install(
        stage: pg_sys::UpperRelationKind::Type,
        output_rel: *mut pg_sys::RelOptInfo,
        extra: *mut c_void,
    ) -> Result<bool, QueryHostError> {
        if stage != pg_sys::UpperRelationKind::UPPERREL_FINAL {
            return Ok(false);
        }
        unsafe {
            Self::install_limit(
                output_rel,
                extra.cast::<pg_sys::FinalPathExtraData>(),
            )
        }
    }

    unsafe fn install_limit(
        output_rel: *mut pg_sys::RelOptInfo,
        extra: *mut pg_sys::FinalPathExtraData,
    ) -> Result<bool, QueryHostError> {
        let paths = unsafe { (*output_rel).pathlist };
        let count = unsafe { pg_sys::list_length(paths) };
        for index in 0..count {
            let exposed =
                unsafe { pg_sys::list_nth(paths, index) }.cast::<pg_sys::Path>();
            let Some(limit_path) = (unsafe {
                TransparentPath::inspect(exposed).and_then(|path| path.limit())
            }) else {
                continue;
            };
            if unsafe { (*limit_path).limitOption }
                != pg_sys::LimitOption::LIMIT_OPTION_COUNT
            {
                // FETCH WITH TIES needs the peer ordering contract owned by
                // PostgreSQL's Limit node; an ordinary DataFusion limit is not
                // semantically interchangeable.
                continue;
            }
            let child = unsafe { (*limit_path).subpath };
            let Some(custom) = (unsafe {
                TransparentPath::inspect(child).and_then(|path| path.query_custom())
            }) else {
                continue;
            };
            // The CustomScan projects the child's target over the engine's
            // rows, and PostgreSQL's Limit fetches each skipped row through
            // that projection too (`ExecLimit`). Absorbed, the skipped rows
            // never reach it, so a volatile target would run fewer times.
            // contain_volatile_functions does not look into SubPlans, whose
            // plans PostgreSQL alone executes, so a target with one keeps
            // PostgreSQL's Limit as well.
            let target = unsafe { (*(*child).pathtarget).exprs };
            if !unsafe { (*limit_path).limitOffset }.is_null()
                && (unsafe { pg_sys::contain_volatile_functions(target.cast()) }
                    || !unsafe {
                        SingleRelationCandidate::expression_list_is_safe(target)
                    })
            {
                continue;
            }
            let path =
                unsafe { QueryPathPrivate::decode(&*(*custom).custom_private) }?;
            let selected = path.selected_plan()?;
            let expressions = [
                unsafe { (*limit_path).limitOffset }.cast::<pg_sys::Expr>(),
                unsafe { (*limit_path).limitCount }.cast::<pg_sys::Expr>(),
            ];
            let Some(bindings) = (unsafe { Self::limit_bindings(expressions) })
            else {
                continue;
            };
            // The plan was decoded for this call alone, so the Limit takes
            // it over rather than copying it.
            let parallel_safe = selected.parallel_safe();
            let (mut query, execution, scans) = selected.into_parts();
            let start = query
                .try_append_runtime_values(&bindings.specs)
                .ok_or_else(|| {
                    QueryHostError::invalid_plan(
                        "LIMIT/OFFSET runtime layout exceeds addressable memory",
                    )
                })?;
            let offset = bindings
                .offset
                .map(|position| RuntimeValueId::from_index(start + position));
            let count_value = bindings
                .count
                .map(|position| RuntimeValueId::from_index(start + position));
            let (fragment, layout, runtime_values) = query.into_parts();
            let estimate = unsafe {
                Self::limit_estimate(extra, (*child).rows, (*exposed).rows)
            }
            .map_err(QueryHostError::invalid_plan)?;
            let limit =
                LimitNode::new(fragment.into_root(), offset, count_value, estimate)
                    .map_err(QueryHostError::invalid_plan)?;
            let query = QueryPlanData::new(
                QueryFragment::new(QueryNode::Limit(limit)),
                layout,
                runtime_values,
                scans.len(),
            )
            .map_err(QueryHostError::invalid_plan)?;
            let encoded = unsafe {
                path.encode_replacement(
                    &query,
                    execution,
                    parallel_safe,
                    &scans,
                    &bindings.expressions,
                )
            }?;
            let cost =
                PlanCost::try_new(unsafe { (*exposed).startup_cost }, unsafe {
                    (*exposed).total_cost
                })
                .map_err(QueryHostError::invalid_plan)?;
            unsafe {
                RelPathList::new(output_rel).replace_at(index, encoded, cost);
            }
            return Ok(true);
        }
        Ok(false)
    }

    unsafe fn limit_estimate(
        extra: *mut pg_sys::FinalPathExtraData,
        input_rows: f64,
        output_rows: f64,
    ) -> Result<LimitEstimate, QueryPlanError> {
        let offset_rows = match unsafe { (*extra).offset_est } {
            0 => 0.0,
            estimate if estimate > 0 => estimate as f64,
            _ => unsafe { pg_sys::clamp_row_est(input_rows * 0.10) },
        };
        let count_rows = match unsafe { (*extra).count_est } {
            0 => None,
            estimate if estimate > 0 => Some(estimate as f64),
            _ => Some(unsafe { pg_sys::clamp_row_est(input_rows * 0.10) }),
        };
        LimitEstimate::try_new(output_rows, offset_rows, count_rows)
    }

    unsafe fn limit_bindings(
        expressions: [*mut pg_sys::Expr; 2],
    ) -> Option<LimitBindings> {
        let mut specs = Vec::with_capacity(2);
        let mut additional = Vec::with_capacity(2);
        let mut positions = [None, None];
        for (slot, expression) in expressions.into_iter().enumerate() {
            if expression.is_null() {
                continue;
            }
            let source_kind = match unsafe { (*expression).type_ } {
                pg_sys::NodeTag::T_Const => RuntimeValueSource::Constant,
                pg_sys::NodeTag::T_Param => {
                    match unsafe { (*expression.cast::<pg_sys::Param>()).paramkind } {
                        pg_sys::ParamKind::PARAM_EXTERN => {
                            RuntimeValueSource::ExternalParam
                        }
                        pg_sys::ParamKind::PARAM_EXEC => {
                            RuntimeValueSource::ExecParam
                        }
                        _ => return None,
                    }
                }
                _ => return None,
            };
            if unsafe { pg_sys::exprType(expression.cast()) } != pg_sys::INT8OID
                || unsafe { pg_sys::exprTypmod(expression.cast()) } != -1
                || unsafe { pg_sys::exprCollation(expression.cast()) }
                    != pg_sys::InvalidOid
            {
                return None;
            }
            positions[slot] = Some(specs.len());
            specs.push(RuntimeValueSpec {
                value_type: ExprType {
                    type_oid: pg_sys::INT8OID,
                    typmod: -1,
                    collation: pg_sys::InvalidOid,
                },
                source_kind,
            });
            additional.push(expression);
        }
        (!specs.is_empty()).then_some(LimitBindings {
            specs,
            expressions: additional,
            offset: positions[0],
            count: positions[1],
        })
    }
}
