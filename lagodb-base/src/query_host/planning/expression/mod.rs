//! Statement-level exact-expression planning for query offload.

mod bpchar;
mod decimal;
mod decimal_bound;
mod decimal_function;
mod fallback;
mod join_key;
mod native;
mod numeric;
mod predicate;
mod runtime_value;
mod shape;
mod source;
mod state;

use std::ffi::c_int;
use std::ptr;

use lagodb_core::expr::pg::{PgExprRef, PgScalarExprRef};
use lagodb_core::expr::{
    ColumnRef, ExprType, PgBpcharSemantics, RuntimeValueSource, RuntimeValueSpec,
};
use lagodb_core::query_contract::{OutputId, ScanId};
use lagodb_query::plan::{
    BpcharWidth, ExecutionExpr, ExecutionScalarRepr, FixedDecimalType, NumericRepr,
    ScalarFunctionKind, ScalarSemantics,
};
use pgrx::pg_sys;

use fallback::PostgresExpressionBuilder;
use native::NativeScalarCall;
pub(super) use source::{ExpressionSourceCatalog, OutputValue};
use state::DivergentLowering;
pub(in crate::query_host::planning) use state::{
    ExpressionDecline, ExpressionPlanResult,
};
pub(super) use state::{ExpressionScope, OutputCatalog, ScopedRuntimeBinding};

pub(super) type PredicateDomain = ScalarSemantics;

pub(super) struct QueryExpressionPlanner {
    sources: ExpressionSourceCatalog,
    runtime_exprs: Vec<ScopedRuntimeBinding>,
    runtime_specs: Vec<RuntimeValueSpec>,
    columns_by_scan: Vec<Vec<Option<ColumnRef>>>,
    column_registrations: Vec<ColumnRegistration>,
    /// The expressions lowered with the engine's own semantics where they
    /// may differ from PostgreSQL's (`docs/query-offload-semantics.md`),
    /// with the planner scope of each.
    divergent: Vec<DivergentLowering>,
}

struct PlanCheckpoint {
    runtime_count: usize,
    column_registration_count: usize,
    divergent_count: usize,
}

#[derive(Clone, Copy)]
struct ColumnRegistration {
    scan: ScanId,
    index: usize,
}

impl QueryExpressionPlanner {
    pub(super) fn new(sources: ExpressionSourceCatalog) -> Self {
        Self {
            sources,
            runtime_exprs: Vec::new(),
            runtime_specs: Vec::new(),
            columns_by_scan: Vec::new(),
            column_registrations: Vec::new(),
            divergent: Vec::new(),
        }
    }

    pub(super) fn add_source_relations(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        relations: &[(pg_sys::Index, ScanId)],
    ) -> Option<()> {
        self.sources.add_relations(root, relations, ptr::null_mut())
    }

    /// Record the PARAM_EXEC ids a decorrelated SubPlan set: no expression of
    /// the plan may read them.
    pub(super) fn add_unset_parameters(&mut self, parameters: *mut pg_sys::List) {
        self.sources.add_unset_parameters(parameters);
    }

    /// Record a PARAM_EXEC id whose setter the plan drops: an expression of
    /// the plan reads its value only as the output that replaces it.
    pub(super) fn add_unset_parameter(&mut self, parameter: c_int) {
        self.sources.add_unset_parameter(parameter);
    }

    /// Record a PARAM_EXEC id set by a provably uncorrelated InitPlan.
    pub(super) fn add_uncorrelated_initplan_parameter(&mut self, parameter: c_int) {
        self.sources.add_uncorrelated_initplan_parameter(parameter);
    }

    /// The planner scope whose subquery column reads `output`.
    pub(super) fn output_root(
        &self,
        output: OutputId,
    ) -> Option<*mut pg_sys::PlannerInfo> {
        self.sources.output_root(output)
    }

    /// Bind a subquery RTI of `root`'s scope to the outputs its columns read.
    pub(super) fn add_relation_outputs(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        rti: pg_sys::Index,
        outputs: Vec<(pg_sys::AttrNumber, OutputValue)>,
    ) -> Option<()> {
        self.sources.add_relation_outputs(root, rti, outputs)
    }

    /// The engine expression reading `expression`'s value when an input
    /// already computes it: an output of the scope's catalog, or, over a
    /// relation-tree row, a column of a subquery the tree imported.
    ///
    /// # Safety
    ///
    /// `expression` must be a live planner-owned expression node.
    unsafe fn resolve_output<'s>(
        &'s self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'s>,
    ) -> Option<&'s ExecutionExpr> {
        scope
            .outputs()
            .and_then(|catalog| unsafe { catalog.resolve_output(expression) })
            .or_else(|| {
                scope.reads_relation().then_some(())?;
                unsafe {
                    self.sources
                        .expression_output(scope.source_root(), expression)
                }
                .map(OutputValue::value)
            })
    }

    /// Whether an input already computes `expression`'s value
    /// ([`Self::resolve_output`]), which its lowering then reads whole.
    ///
    /// # Safety
    ///
    /// `expression` must be a live planner-owned expression node.
    pub(in crate::query_host::planning) unsafe fn resolves_output(
        &self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
    ) -> bool {
        unsafe { self.resolve_output(expression, scope) }.is_some()
    }

    /// The proven `bpchar` width of `value`, lowered in `scope`.
    pub(in crate::query_host::planning) fn bpchar_width(
        &self,
        value: &ExecutionExpr,
        scope: ExpressionScope<'_>,
    ) -> BpcharWidth {
        value.bpchar_width_with(&|output| self.output_bpchar_width(output, scope))
    }

    /// The engine representation of a lowered NUMERIC `value` in `scope`.
    pub(super) fn numeric_repr(
        &self,
        value: &ExecutionExpr,
        scope: ExpressionScope<'_>,
    ) -> Option<NumericRepr> {
        value.numeric_repr(|leaf| match *leaf {
            ExecutionExpr::Output(output) => {
                self.output_execution_type(output, scope)
            }
            ExecutionExpr::Value(value) => self
                .runtime_specs
                .get(value.index())
                .map(|spec| spec.value_type),
            _ => None,
        })
    }

    /// The engine type `value`, lowered in `scope`, executes in. Delegates to
    /// [`ExecutionExpr::execution_type_with`] so planning and decoded-plan
    /// validation derive identical execution types.
    pub(super) fn execution_type(
        &self,
        value: &ExecutionExpr,
        scope: ExpressionScope<'_>,
    ) -> Option<ExprType> {
        value.execution_type_with(
            &|output| self.output_execution_type(output, scope),
            &|output| self.output_bpchar_width(output, scope),
            &|runtime| {
                self.runtime_specs
                    .get(runtime.index())
                    .map(|spec| spec.value_type)
            },
        )
    }

    /// The value of `expression`, lowered in `scope`, that an output column
    /// carries. A NUMERIC constant is its exact fixed decimal
    /// ([`Self::lower_decimal_value`]): the scalar path binds it as the
    /// Float64 that HAVING's float8 comparisons and arithmetic read.
    pub(super) unsafe fn lower_column_value(
        &mut self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        if Self::expr_type(expression).type_oid == pg_sys::NUMERICOID
            && unsafe { Self::is_direct_const(expression) }
        {
            return self
                .attempt(|planner| unsafe {
                    planner.lower_decimal_value(expression, scope)
                })
                .map(|(value, _)| value);
        }
        unsafe { self.lower(expression.cast(), scope) }
    }

    /// The engine type of an output a resolved value reads.
    fn output_execution_type(
        &self,
        output: OutputId,
        scope: ExpressionScope<'_>,
    ) -> Option<ExprType> {
        scope
            .outputs()
            .and_then(|catalog| catalog.output_execution_type(output))
            .or_else(|| {
                scope.reads_relation().then_some(())?;
                self.sources.output_execution_type(output)
            })
    }

    /// The proven `bpchar` width of an output a resolved value reads.
    fn output_bpchar_width(
        &self,
        output: OutputId,
        scope: ExpressionScope<'_>,
    ) -> Option<BpcharWidth> {
        scope
            .outputs()
            .and_then(|catalog| catalog.output_bpchar_width(output))
            .or_else(|| {
                scope.reads_relation().then_some(())?;
                self.sources.output_bpchar_width(output)
            })
    }

    /// The scan a column of `varno` reads, over a relation-tree row only.
    fn column_scan(
        &self,
        scope: ExpressionScope<'_>,
        varno: c_int,
    ) -> Option<ScanId> {
        scope.reads_relation().then_some(())?;
        self.sources.resolve(scope.source_root(), varno)
    }

    /// The PG-expression capability/lowering entry point. Physical representation
    /// checks follow provider scan planning, once its Arrow schema is available.
    ///
    /// Every failed alternative rolls back newly registered columns and
    /// runtime values before another native shape or PostgreSQL fallback is
    /// attempted. A final error is a planner decline and is never reported as
    /// a PostgreSQL ERROR at this layer.
    pub(super) unsafe fn lower(
        &mut self,
        expression: *mut pg_sys::Node,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        self.attempt(|planner| unsafe { planner.lower_inner(expression, scope) })
    }

    unsafe fn lower_inner(
        &mut self,
        expression: *mut pg_sys::Node,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        match scope.predicate_domain() {
            Some(domain) => unsafe { self.lower_exact(expression, scope, domain) },
            None => unsafe { self.lower_scalar(expression.cast(), scope) },
        }
    }

    unsafe fn lower_scalar(
        &mut self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        if let Ok(leaf) =
            self.attempt(|planner| unsafe { planner.lower_leaf(expression, scope) })
        {
            return Ok(leaf);
        }
        let type_oid = unsafe { pg_sys::exprType(expression.cast()) };
        if type_oid == pg_sys::BOOLOID {
            return unsafe {
                self.lower_exact(
                    expression.cast(),
                    scope.with_predicate(PredicateDomain::Exact),
                    PredicateDomain::Exact,
                )
            };
        }
        // NUMERIC leaves keep the scalar path above; NUMERIC arithmetic,
        // casts, rounding and conditionals execute in a fixed decimal type,
        // and an integer cast of an integral one in the integer type.
        if type_oid == pg_sys::NUMERICOID
            && matches!(
                unsafe { (*expression).type_ },
                pg_sys::NodeTag::T_OpExpr
                    | pg_sys::NodeTag::T_FuncExpr
                    | pg_sys::NodeTag::T_CaseExpr
                    | pg_sys::NodeTag::T_CoalesceExpr
            )
            && let Ok((decimal, _)) = self.attempt(|planner| unsafe {
                planner.lower_decimal_value(expression, scope)
            })
        {
            return Ok(decimal);
        }
        if unsafe { (*expression).type_ } == pg_sys::NodeTag::T_FuncExpr
            && let Ok(integer) = self.attempt(|planner| unsafe {
                planner.lower_decimal_to_integer(expression.cast(), scope)
            })
        {
            return Ok(integer);
        }
        // Arithmetic over an approximate integer AVG, variance or standard
        // deviation result executes in DataFusion's native IEEE Float64.
        if type_oid == pg_sys::NUMERICOID
            && unsafe { (*expression).type_ } == pg_sys::NodeTag::T_OpExpr
            && let Ok(float) = self.attempt(|planner| unsafe {
                planner.lower_float_numeric_arithmetic(expression.cast(), scope)
            })
        {
            return Ok(float);
        }
        if let Ok(native) = self.attempt(|planner| unsafe {
            planner.lower_native_shape(expression, scope, PredicateDomain::Exact)
        }) {
            return Ok(native);
        }
        if let Ok(native) = self.attempt(|planner| unsafe {
            planner.lower_native_call(expression.cast(), scope)
        }) {
            return Ok(native);
        }
        unsafe { self.lower_postgres(expression.cast(), scope) }
    }

    unsafe fn lower_exact(
        &mut self,
        expression: *mut pg_sys::Node,
        scope: ExpressionScope<'_>,
        domain: PredicateDomain,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        if unsafe { (*expression).type_ } == pg_sys::NodeTag::T_List {
            return unsafe {
                self.lower_implicit_and(expression.cast(), scope, domain)
            };
        }
        let type_oid = unsafe { pg_sys::exprType(expression) };
        if type_oid != pg_sys::BOOLOID {
            return Err(ExpressionDecline::UnsupportedType(type_oid));
        }
        if let Ok(leaf) = self.attempt(|planner| unsafe {
            planner.lower_leaf(expression.cast(), scope)
        }) {
            return Ok(leaf);
        }
        if unsafe { (*expression).type_ } == pg_sys::NodeTag::T_BoolExpr
            && let Ok(boolean) = self.attempt(|planner| unsafe {
                planner.lower_boolean(expression.cast(), scope, domain)
            })
        {
            return Ok(boolean);
        }
        if let Ok(predicate) = self.attempt(|planner| unsafe {
            planner.lower_predicate_leaf(expression, scope, domain)
        }) {
            return Ok(predicate);
        }
        if let Ok(native) = self.attempt(|planner| unsafe {
            planner.lower_native_shape(expression.cast(), scope, domain)
        }) {
            return Ok(native);
        }
        if let Ok(native) = self.attempt(|planner| unsafe {
            planner.lower_native_call(expression, scope)
        }) {
            return Ok(native);
        }
        unsafe { self.lower_postgres(expression, scope) }
    }

    unsafe fn lower_native_call(
        &mut self,
        expression: *mut pg_sys::Node,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        let call = unsafe { NativeScalarCall::classify(expression) }.ok_or(
            ExpressionDecline::UnsupportedNode(unsafe { (*expression).type_ }),
        )?;
        let arguments = call
            .arguments
            .iter()
            .map(|argument| unsafe {
                self.lower((*argument).cast(), scope.as_scalar())
            })
            .collect::<ExpressionPlanResult<Vec<_>>>()?;
        // PostgreSQL numbers BC years without a year 0 (-1 for 1 BC) and
        // accepts years above 262142, whereas DataFusion's `date_part` uses
        // astronomical numbering (0 for 1 BC) and returns NULL above 262142.
        if call.kind == ScalarFunctionKind::ExtractYear {
            self.record_divergence(scope.source_root(), expression.cast());
        }
        Ok(ExecutionExpr::Function {
            kind: call.kind,
            arguments: arguments.into_boxed_slice(),
            input_collation: call.input_collation,
            result_type: Self::expr_type(expression.cast()),
        })
    }

    unsafe fn lower_leaf(
        &mut self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        if let Some(value) = unsafe { self.resolve_output(expression, scope) } {
            return Ok(value.clone());
        }
        if unsafe { (*expression).type_ } == pg_sys::NodeTag::T_CaseTestExpr {
            return scope.case_test().cloned().ok_or(
                ExpressionDecline::UnsupportedNode(pg_sys::NodeTag::T_CaseTestExpr),
            );
        }
        let expression_ref = unsafe { PgExprRef::from_raw(expression) };
        match PgScalarExprRef::parse(expression_ref).map_err(|_| {
            ExpressionDecline::UnsupportedNode(expression_ref.node_tag())
        })? {
            PgScalarExprRef::Var {
                node: var,
                expression,
            } => {
                if var.varattno() <= 0 {
                    return Err(ExpressionDecline::UnsupportedSource);
                }
                let Some(scan) = self.column_scan(scope, var.varno()) else {
                    if var.varlevelsup() == 0
                        && self
                            .sources
                            .is_runtime_outer(scope.source_root(), var.varno())
                    {
                        return self.lower_runtime_value(
                            scope.source_root(),
                            expression.as_ptr(),
                            RuntimeValueSource::OuterValue,
                        );
                    }
                    return Err(ExpressionDecline::UnsupportedSource);
                };
                let column = ColumnRef {
                    scan,
                    attno: var.varattno(),
                    declared_type: ExprType {
                        type_oid: var.vartype(),
                        typmod: var.vartypmod(),
                        collation: var.varcollid(),
                    },
                    value_type: Self::expr_type(expression.as_ptr()),
                };
                self.record_column(column)?;
                Ok(ExecutionExpr::Column(column))
            }
            PgScalarExprRef::WidenedIntegerVar {
                node: var,
                expression,
            } => {
                if var.varattno() <= 0 {
                    return Err(ExpressionDecline::UnsupportedSource);
                }
                let Some(scan) = self.column_scan(scope, var.varno()) else {
                    return Err(ExpressionDecline::UnsupportedSource);
                };
                let declared_type = ExprType {
                    type_oid: var.vartype(),
                    typmod: var.vartypmod(),
                    collation: var.varcollid(),
                };
                let column = ColumnRef {
                    scan,
                    attno: var.varattno(),
                    declared_type,
                    value_type: declared_type,
                };
                self.record_column(column)?;
                Ok(ExecutionExpr::WidenInteger {
                    value: Box::new(ExecutionExpr::Column(column)),
                    result_type: Self::expr_type(expression.as_ptr()),
                })
            }
            PgScalarExprRef::Const { node, expression } => {
                let (type_oid, _, _, is_null) = node.parts();
                if is_null && type_oid == pg_sys::BPCHAROID {
                    let value_type = Self::expr_type(expression.as_ptr());
                    if value_type.type_oid == pg_sys::BPCHAROID
                        && (value_type.typmod == -1
                            || PgBpcharSemantics::for_typmod(value_type.typmod)
                                .is_some())
                    {
                        return Ok(ExecutionExpr::Null(value_type));
                    }
                }
                self.lower_runtime_value(
                    scope.source_root(),
                    expression.as_ptr(),
                    RuntimeValueSource::Constant,
                )
            }
            PgScalarExprRef::Param {
                node: parameter,
                expression,
            } => {
                let source = match parameter.paramkind() {
                    pg_sys::ParamKind::PARAM_EXTERN => {
                        RuntimeValueSource::ExternalParam
                    }
                    // A decorrelated SubPlan's parameter has no setter left.
                    pg_sys::ParamKind::PARAM_EXEC
                        if self.sources.is_unset_parameter(parameter.paramid()) =>
                    {
                        return Err(ExpressionDecline::UnsupportedRuntimeSource);
                    }
                    pg_sys::ParamKind::PARAM_EXEC => RuntimeValueSource::ExecParam,
                    _ => return Err(ExpressionDecline::UnsupportedRuntimeSource),
                };
                self.lower_runtime_value(
                    scope.source_root(),
                    expression.as_ptr(),
                    source,
                )
            }
        }
    }

    unsafe fn lower_postgres(
        &mut self,
        expression: *mut pg_sys::Node,
        scope: ExpressionScope<'_>,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        let result_type = Self::expr_type(expression.cast());
        ExecutionScalarRepr::for_postgres_eval(result_type)
            .ok_or(ExpressionDecline::UnsupportedType(result_type.type_oid))?;
        unsafe {
            PostgresExpressionBuilder::lower(expression, |dependency| {
                let value_type = Self::expr_type(dependency.cast());
                ExecutionScalarRepr::for_postgres_eval(value_type)?;
                // An evaluator input reads an output by identity in
                // PostgreSQL's value type; an expression over outputs, such
                // as a scalar subquery's target, is no evaluator input.
                let lowered = match self.resolve_output(dependency.cast(), scope) {
                    Some(
                        &ExecutionExpr::Output(output)
                        | &ExecutionExpr::DecimalOutput { output, .. },
                    ) => ExecutionExpr::Output(output),
                    Some(_) => return None,
                    None => self.lower_leaf(dependency.cast(), scope).ok()?,
                };
                Some((lowered, value_type))
            })
        }
        .ok_or(ExpressionDecline::UnsupportedPostgresFallback)
    }

    unsafe fn lower_implicit_and(
        &mut self,
        expressions: *mut pg_sys::List,
        scope: ExpressionScope<'_>,
        domain: PredicateDomain,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        let count = unsafe { pg_sys::list_length(expressions) };
        if count == 0 {
            return Err(ExpressionDecline::InvalidShape);
        }
        let mut children = Vec::with_capacity(count as usize);
        for index in 0..count {
            let child = unsafe { pg_sys::list_nth(expressions, index) };
            children.push(unsafe { self.lower_exact(child.cast(), scope, domain) }?);
        }
        Ok(ExecutionExpr::And(children.into_boxed_slice()))
    }

    unsafe fn lower_boolean(
        &mut self,
        expression: *mut pg_sys::BoolExpr,
        scope: ExpressionScope<'_>,
        domain: PredicateDomain,
    ) -> ExpressionPlanResult<ExecutionExpr> {
        let arguments = unsafe { (*expression).args };
        let count = unsafe { pg_sys::list_length(arguments) };
        if count == 0 {
            return Err(ExpressionDecline::InvalidShape);
        }
        let mut children = Vec::with_capacity(count as usize);
        for index in 0..count {
            let child = unsafe { pg_sys::list_nth(arguments, index) };
            children.push(unsafe { self.lower_exact(child.cast(), scope, domain) }?);
        }
        match unsafe { (*expression).boolop } {
            pg_sys::BoolExprType::AND_EXPR => {
                Ok(ExecutionExpr::And(children.into_boxed_slice()))
            }
            pg_sys::BoolExprType::OR_EXPR => {
                Ok(ExecutionExpr::Or(children.into_boxed_slice()))
            }
            pg_sys::BoolExprType::NOT_EXPR if children.len() == 1 => {
                Ok(ExecutionExpr::Not(Box::new(children.remove(0))))
            }
            _ => Err(ExpressionDecline::InvalidShape),
        }
    }

    pub(super) unsafe fn unwrap_relabel(
        mut expression: *mut pg_sys::Expr,
    ) -> *mut pg_sys::Expr {
        while unsafe { (*expression).type_ } == pg_sys::NodeTag::T_RelabelType {
            expression = unsafe { (*expression.cast::<pg_sys::RelabelType>()).arg };
        }
        expression
    }

    /// Unwrap `RelabelType` and scan/join-level no-op `PlaceHolderVar`
    /// wrappers only when the underlying node is a direct current-level user
    /// `Var`.
    ///
    /// PostgreSQL wraps pulled-up subquery outputs in a `PlaceHolderVar` when
    /// the enclosing query uses grouping sets (`pull_up_simple_subquery`,
    /// prepjointree.c). On PostgreSQL 16+, an empty `phnullingrels` proves no
    /// outer join nulls the placeholder at this scan/join level
    /// (`strip_noop_phvs`, placeholder.c); complex expressions under a
    /// `PlaceHolderVar` are never unwrapped here so placeholder identity above
    /// joins and grouping sets remains intact.
    pub(in crate::query_host::planning) unsafe fn direct_column_var(
        mut expression: *mut pg_sys::Expr,
    ) -> Option<*mut pg_sys::Var> {
        loop {
            if expression.is_null() {
                return None;
            }
            match unsafe { (*expression).type_ } {
                pg_sys::NodeTag::T_RelabelType => {
                    expression =
                        unsafe { (*expression.cast::<pg_sys::RelabelType>()).arg };
                }
                #[cfg(any(feature = "pg16", feature = "pg17", feature = "pg18"))]
                pg_sys::NodeTag::T_PlaceHolderVar => {
                    let placeholder =
                        unsafe { &*expression.cast::<pg_sys::PlaceHolderVar>() };
                    // PostgreSQL 16+ defines `bms_is_empty(a)` as a C macro
                    // `((a) == NULL)` (`bitmapset.h`), so NULL is the unique
                    // representation of an empty Bitmapset.
                    if placeholder.phlevelsup != 0
                        || !placeholder.phnullingrels.is_null()
                    {
                        return None;
                    }
                    expression = placeholder.phexpr;
                }
                pg_sys::NodeTag::T_Var => {
                    let var = expression.cast::<pg_sys::Var>();
                    return (unsafe {
                        (*var).varlevelsup == 0 && (*var).varattno > 0
                    })
                    .then_some(var);
                }
                _ => return None,
            }
        }
    }

    /// Resolve a `CaseTestExpr` (optionally wrapped in `RelabelType`) to the
    /// active simple-`CASE` test reference bound in `scope`.
    pub(super) unsafe fn resolve_case_test<'s>(
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'s>,
    ) -> Option<&'s ExecutionExpr> {
        (unsafe { (*Self::unwrap_relabel(expression)).type_ }
            == pg_sys::NodeTag::T_CaseTestExpr)
            .then(|| scope.case_test())
            .flatten()
    }

    /// Resolve the type used to select an exact predicate domain. PostgreSQL's
    /// declared type remains authoritative except when an input's output
    /// keeps a fixed decimal execution type that PostgreSQL's type erased: an
    /// aggregate result, or a scalar subquery's decimal target.
    unsafe fn predicate_type(
        &self,
        expression: *mut pg_sys::Expr,
        scope: ExpressionScope<'_>,
    ) -> ExprType {
        let resolved = unsafe { self.resolve_output(expression, scope) }
            .or_else(|| unsafe { Self::resolve_case_test(expression, scope) });
        resolved
            .and_then(ExecutionExpr::decimal_type)
            .map_or_else(|| Self::expr_type(expression), FixedDecimalType::value_type)
    }
}
