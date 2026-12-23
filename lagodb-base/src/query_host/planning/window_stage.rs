//! The window functions of one query level.
//!
//! PostgreSQL evaluates a level's WindowFuncs over its window input: the
//! grouped rows when the level aggregates, else its relation rows
//! (`make_window_input_target`, planner.c). Every partition and order key is
//! a window clause's SortGroupClause over the level's target list, read in
//! the same input. The calls of every window form one Window node, which
//! the engine evaluates with one sort per distinct key list.

use std::ffi::{c_int, c_void};

use lagodb_core::expr::{ExprType, PgOrderingDirection};
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{
    AggCall, AggregateArguments, ExecutionExpr, ScalarSemantics, WindowCall,
    WindowFrame, WindowFunction, WindowOrderExpr,
};
use pgrx::pg_sys;

use super::expression::{ExpressionScope, OutputValue, QueryExpressionPlanner};
use super::upper_catalog::UpperOutputCatalog;
use super::window_input::WindowInputEstimator;

pub(super) struct WindowStageBuilder<'a> {
    root: *mut pg_sys::PlannerInfo,
    /// The aggregate outputs the windows read, or `None` when they read the
    /// relation row.
    input: Option<&'a UpperOutputCatalog>,
    first_output: usize,
    calls: Vec<(*mut pg_sys::Expr, WindowCall)>,
}

impl<'a> WindowStageBuilder<'a> {
    pub(super) const fn new(
        root: *mut pg_sys::PlannerInfo,
        input: Option<&'a UpperOutputCatalog>,
        first_output: usize,
    ) -> Self {
        Self {
            root,
            input,
            first_output,
            calls: Vec::new(),
        }
    }

    /// Every partition and order key of `root`'s windows. Aggregates they
    /// read must have outputs before the windows over them are built.
    ///
    /// # Safety
    ///
    /// `root` must be a live planner whose window clauses are final.
    pub(super) unsafe fn key_expressions(
        root: *mut pg_sys::PlannerInfo,
    ) -> Vec<*mut pg_sys::Expr> {
        let parse = unsafe { &*(*root).parse };
        let mut keys = Vec::new();
        for clause in unsafe { Self::clauses(parse) } {
            for list in [clause.partitionClause, clause.orderClause] {
                for index in 0..unsafe { pg_sys::list_length(list) } {
                    let key = unsafe { pg_sys::list_nth(list, index) }
                        .cast::<pg_sys::SortGroupClause>();
                    keys.push(
                        unsafe {
                            pg_sys::get_sortgroupclause_expr(key, parse.targetList)
                        }
                        .cast(),
                    );
                }
            }
        }
        keys
    }

    /// Add a call for every WindowFunc `expression` reads.
    ///
    /// # Safety
    ///
    /// `expression` must be a live expression of `root`'s planner tree.
    pub(super) unsafe fn add_referenced_windows(
        &mut self,
        expressions: &mut QueryExpressionPlanner,
        expression: *mut pg_sys::Node,
    ) -> Option<()> {
        let pulled = unsafe {
            pg_sys::pull_var_clause(
                expression,
                (pg_sys::PVC_INCLUDE_WINDOWFUNCS
                    | pg_sys::PVC_INCLUDE_AGGREGATES
                    | pg_sys::PVC_INCLUDE_PLACEHOLDERS) as c_int,
            )
        };
        for index in 0..unsafe { pg_sys::list_length(pulled) } {
            let reference =
                unsafe { pg_sys::list_nth(pulled, index) }.cast::<pg_sys::Expr>();
            if unsafe { (*reference).type_ } == pg_sys::NodeTag::T_WindowFunc {
                unsafe { self.window_output(expressions, reference) }?;
            }
        }
        Some(())
    }

    /// The run conditions of the level's windows, with a call for each
    /// WindowFunc they compare. PostgreSQL derives them from quals above a
    /// subquery and may remove those quals there
    /// (`find_window_run_conditions`, allpaths.c), so the level's rows are
    /// only those every condition passes; a monotonic condition that stops a
    /// WindowAgg early filters exactly those rows. The ranking calls of a level
    /// with run conditions also get an estimate of the level's `input_rows`
    /// window input rows, by which execution decides whether to keep only
    /// those the conditions can pass.
    ///
    /// # Safety
    ///
    /// `root` must be a live planner whose window clauses are final.
    pub(super) unsafe fn add_run_conditions(
        &mut self,
        expressions: &mut QueryExpressionPlanner,
        input_rows: f64,
    ) -> Option<Vec<*mut pg_sys::Expr>> {
        let conditions = unsafe { Self::run_conditions(self.root) };
        for &condition in &conditions {
            unsafe { self.add_referenced_windows(expressions, condition.cast()) }?;
        }
        if !conditions.is_empty() {
            unsafe { self.estimate_ranking_inputs(input_rows) };
        }
        Some(conditions)
    }

    unsafe fn estimate_ranking_inputs(&mut self, input_rows: f64) {
        let parse = unsafe { &*(*self.root).parse };
        let estimator = WindowInputEstimator::new(self.root, input_rows);
        for (expression, call) in &mut self.calls {
            let winref = unsafe { (*expression.cast::<pg_sys::WindowFunc>()).winref };
            if let Some(estimate) = unsafe { Self::clauses(parse) }
                .find(|clause| clause.winref == winref)
                .and_then(|clause| unsafe {
                    estimator.estimate(clause, call.function())
                })
            {
                call.set_input_estimate(estimate);
            }
        }
    }

    /// PostgreSQL 15 and 16 keep each window clause's conditions as
    /// comparisons of its WindowFuncs.
    #[cfg(any(feature = "pg15", feature = "pg16"))]
    pub(super) unsafe fn run_conditions(
        root: *mut pg_sys::PlannerInfo,
    ) -> Vec<*mut pg_sys::Expr> {
        let parse = unsafe { &*(*root).parse };
        let mut conditions = Vec::new();
        for clause in unsafe { Self::clauses(parse) } {
            for index in 0..unsafe { pg_sys::list_length(clause.runCondition) } {
                conditions.push(
                    unsafe { pg_sys::list_nth(clause.runCondition, index) }.cast(),
                );
            }
        }
        conditions
    }

    /// PostgreSQL 17 and later keep the conditions on each target's
    /// WindowFunc; the comparison is built as `create_one_window_path`
    /// (planner.c) builds it.
    #[cfg(any(feature = "pg17", feature = "pg18"))]
    pub(super) unsafe fn run_conditions(
        root: *mut pg_sys::PlannerInfo,
    ) -> Vec<*mut pg_sys::Expr> {
        let parse = unsafe { &*(*root).parse };
        let pulled = unsafe {
            pg_sys::pull_var_clause(
                parse.targetList.cast(),
                (pg_sys::PVC_INCLUDE_WINDOWFUNCS
                    | pg_sys::PVC_INCLUDE_AGGREGATES
                    | pg_sys::PVC_INCLUDE_PLACEHOLDERS) as c_int,
            )
        };
        let mut conditions = Vec::new();
        for index in 0..unsafe { pg_sys::list_length(pulled) } {
            let reference =
                unsafe { pg_sys::list_nth(pulled, index) }.cast::<pg_sys::Expr>();
            if unsafe { (*reference).type_ } != pg_sys::NodeTag::T_WindowFunc {
                continue;
            }
            let run_condition =
                unsafe { (*reference.cast::<pg_sys::WindowFunc>()).runCondition };
            for position in 0..unsafe { pg_sys::list_length(run_condition) } {
                let condition = unsafe {
                    &*pg_sys::list_nth(run_condition, position)
                        .cast::<pg_sys::WindowFuncRunCondition>()
                };
                let (left, right) = if condition.wfunc_left {
                    (reference, condition.arg)
                } else {
                    (condition.arg, reference)
                };
                let clause = unsafe {
                    pg_sys::make_opclause(
                        condition.opno,
                        pg_sys::BOOLOID,
                        false,
                        left,
                        right,
                        pg_sys::InvalidOid,
                        condition.inputcollid,
                    )
                };
                // `make_opclause` leaves `opfuncid` as InvalidOid until
                // `set_plan_references`; resolve it so comparison signatures
                // match as on PG15/PG16 where `runCondition` is preprocessed.
                unsafe { pg_sys::set_opfuncid(clause.cast()) };
                conditions.push(clause);
            }
        }
        conditions
    }

    /// The number of outputs the stage defines.
    pub(super) fn output_count(&self) -> usize {
        self.calls.len()
    }

    /// The stage's calls, and its WindowFuncs read as their outputs.
    pub(super) fn into_parts(
        self,
    ) -> (Box<[WindowCall]>, Vec<(*mut pg_sys::Expr, OutputValue)>) {
        let entries = self
            .calls
            .iter()
            .map(|(expression, call)| {
                (
                    *expression,
                    OutputValue::new(
                        call.output(),
                        call.result_type(),
                        call.execution_type(),
                    ),
                )
            })
            .collect();
        (
            self.calls.into_iter().map(|(_, call)| call).collect(),
            entries,
        )
    }

    /// The output of a WindowFunc, built on first use. Equal WindowFuncs
    /// share one call.
    unsafe fn window_output(
        &mut self,
        expressions: &mut QueryExpressionPlanner,
        expression: *mut pg_sys::Expr,
    ) -> Option<OutputId> {
        if let Some((_, call)) = self.calls.iter().find(|(existing, _)| unsafe {
            pg_sys::equal(existing.cast::<c_void>(), expression.cast::<c_void>())
        }) {
            return Some(call.output());
        }
        let output = OutputId::from_index(self.first_output + self.calls.len());
        let call = unsafe {
            self.build_call(
                expressions,
                &*expression.cast::<pg_sys::WindowFunc>(),
                output,
            )
        }?;
        self.calls.push((expression, call));
        Some(output)
    }

    fn scope(&self) -> ExpressionScope<'a> {
        match self.input {
            Some(input) => input.scalar_scope(self.root),
            None => ExpressionScope::scalar(self.root),
        }
    }

    unsafe fn build_call(
        &self,
        expressions: &mut QueryExpressionPlanner,
        function: &pg_sys::WindowFunc,
        output: OutputId,
    ) -> Option<WindowCall> {
        if !function.aggfilter.is_null() {
            return None;
        }
        let scope = self.scope();
        let parse = unsafe { &*(*self.root).parse };
        let clause = unsafe { Self::clauses(parse) }
            .find(|clause| clause.winref == function.winref)?;
        let argument_count = unsafe { pg_sys::list_length(function.args) };
        let window_function = if function.winagg {
            let (arguments, argument_type) = match (function.winstar, argument_count)
            {
                (true, 0) => (AggregateArguments::None, None),
                (false, 1) => {
                    let expression =
                        unsafe { pg_sys::list_nth(function.args, 0) }.cast();
                    let value =
                        unsafe { expressions.lower(expression, scope) }.ok()?;
                    let argument_type = expressions.aggregate_argument_type(
                        expression.cast(),
                        &value,
                        scope,
                    );
                    (AggregateArguments::Unary(value), Some(argument_type))
                }
                _ => return None,
            };
            let result_type = ExprType {
                type_oid: function.wintype,
                typmod: unsafe {
                    pg_sys::exprTypmod(
                        (function as *const pg_sys::WindowFunc)
                            .cast::<pg_sys::Node>(),
                    )
                },
                collation: function.wincollid,
            };
            WindowFunction::Aggregate(
                AggCall::try_new(
                    function.winfnoid,
                    arguments,
                    argument_type,
                    false,
                    None,
                    result_type,
                    output,
                )
                .ok()?,
            )
        } else {
            if argument_count != 0 {
                return None;
            }
            match u32::from(function.winfnoid) {
                pg_sys::F_ROW_NUMBER => WindowFunction::RowNumber,
                pg_sys::F_RANK_ => WindowFunction::Rank,
                pg_sys::F_DENSE_RANK_ => WindowFunction::DenseRank,
                _ => return None,
            }
        };
        let frame = if window_function.uses_frame() {
            Self::frame(clause.frameOptions)?
        } else {
            // Ranking functions read peers, never the frame.
            WindowFrame::ThroughPeers
        };
        let mut partition_by = Vec::new();
        for index in 0..unsafe { pg_sys::list_length(clause.partitionClause) } {
            let key = unsafe {
                &*pg_sys::list_nth(clause.partitionClause, index)
                    .cast::<pg_sys::SortGroupClause>()
            };
            let expression = unsafe {
                pg_sys::get_sortgroupclause_expr(
                    (key as *const pg_sys::SortGroupClause).cast_mut(),
                    parse.targetList,
                )
            };
            let value_type = QueryExpressionPlanner::expr_type(expression.cast());
            if !ScalarSemantics::Exact.supports_group_equality(
                value_type,
                key.eqop,
                key.hashable,
            ) {
                return None;
            }
            let partition_expr =
                unsafe { expressions.lower(expression.cast(), scope) }.ok()?;
            let execution_type =
                expressions.execution_type(&partition_expr, scope)?;
            if !ScalarSemantics::Exact.supports_hash_group_key(execution_type) {
                return None;
            }
            partition_by.push(partition_expr);
        }
        let mut order_by = Vec::new();
        for index in 0..unsafe { pg_sys::list_length(clause.orderClause) } {
            let key = unsafe {
                &*pg_sys::list_nth(clause.orderClause, index)
                    .cast::<pg_sys::SortGroupClause>()
            };
            let direction =
                PgOrderingDirection::from_builtin_sort_operator(key.sortop)?;
            let expression = unsafe {
                pg_sys::get_sortgroupclause_expr(
                    (key as *const pg_sys::SortGroupClause).cast_mut(),
                    parse.targetList,
                )
            };
            let value_type = QueryExpressionPlanner::expr_type(expression.cast());
            let value =
                unsafe { expressions.lower(expression.cast(), scope) }.ok()?;
            let execution_type = expressions.execution_type(&value, scope)?;
            order_by.push(
                WindowOrderExpr::try_new(
                    value,
                    value_type,
                    execution_type,
                    direction,
                    key.nulls_first,
                )
                .ok()?,
            );
        }
        let call = WindowCall::try_new(
            window_function,
            partition_by.into_boxed_slice(),
            order_by.into_boxed_slice(),
            frame,
            output,
        )
        .ok()?;
        // PostgreSQL computes a window's keys once, below its sort
        // (`make_window_input_target`), and an argument once per row, in the
        // window's order, for each of equal calls (`ExecInitWindowAgg`). The
        // engine evaluates keys in the sort and again in the window, may
        // evaluate an argument again for a later batch, and shares equal
        // calls, so a window with a volatile one stays PostgreSQL's.
        if call.expressions().any(ExecutionExpr::is_volatile) {
            return None;
        }
        Some(call)
    }

    /// The admitted frame of `options`: from the partition's first row
    /// through the current row's peers, the current row, or the partition's
    /// last row, without exclusion.
    fn frame(options: c_int) -> Option<WindowFrame> {
        const TO_ROW: u32 = pg_sys::FRAMEOPTION_START_UNBOUNDED_PRECEDING
            | pg_sys::FRAMEOPTION_END_CURRENT_ROW;
        const TO_END: u32 = pg_sys::FRAMEOPTION_START_UNBOUNDED_PRECEDING
            | pg_sys::FRAMEOPTION_END_UNBOUNDED_FOLLOWING;
        const RANGE_TO_ROW: u32 = pg_sys::FRAMEOPTION_RANGE | TO_ROW;
        const GROUPS_TO_ROW: u32 = pg_sys::FRAMEOPTION_GROUPS | TO_ROW;
        const ROWS_TO_ROW: u32 = pg_sys::FRAMEOPTION_ROWS | TO_ROW;
        const RANGE_TO_END: u32 = pg_sys::FRAMEOPTION_RANGE | TO_END;
        const GROUPS_TO_END: u32 = pg_sys::FRAMEOPTION_GROUPS | TO_END;
        const ROWS_TO_END: u32 = pg_sys::FRAMEOPTION_ROWS | TO_END;
        match options as u32
            & !(pg_sys::FRAMEOPTION_NONDEFAULT | pg_sys::FRAMEOPTION_BETWEEN)
        {
            RANGE_TO_ROW | GROUPS_TO_ROW => Some(WindowFrame::ThroughPeers),
            ROWS_TO_ROW => Some(WindowFrame::ThroughRow),
            RANGE_TO_END | GROUPS_TO_END | ROWS_TO_END => {
                Some(WindowFrame::Partition)
            }
            _ => None,
        }
    }

    /// The window clauses of `parse`.
    unsafe fn clauses(
        parse: &pg_sys::Query,
    ) -> impl Iterator<Item = &pg_sys::WindowClause> {
        let list = parse.windowClause;
        (0..unsafe { pg_sys::list_length(list) }).map(move |index| unsafe {
            &*pg_sys::list_nth(list, index).cast::<pg_sys::WindowClause>()
        })
    }
}
