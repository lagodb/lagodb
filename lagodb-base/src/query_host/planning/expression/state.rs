//! Transactional expression-planning state, runtime bindings and expression
//! scopes.

use std::ffi::c_void;
use std::{mem, ptr};

use lagodb_core::datum::numeric_is_nonzero_finite;
use lagodb_core::expr::{
    ColumnRef, ExprType, RuntimeValueExpr, RuntimeValueId, RuntimeValueSource,
    RuntimeValueSpec,
};
use lagodb_core::query_contract::{OutputId, ScanId};
use lagodb_query::plan::{BpcharWidth, ExecutionExpr, FixedDecimalType};
use pgrx::{pg_guard, pg_sys};

use super::{
    ColumnRegistration, PlanCheckpoint, PredicateDomain, QueryExpressionPlanner,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::query_host::planning) enum ExpressionDecline {
    InvalidShape,
    UnsupportedNode(pg_sys::NodeTag),
    UnsupportedType(pg_sys::Oid),
    UnsupportedSemantics,
    UnsupportedSource,
    UnsupportedRuntimeSource,
    UnsupportedPostgresFallback,
}

pub(in crate::query_host::planning) type ExpressionPlanResult<T> =
    Result<T, ExpressionDecline>;

/// A complete runtime expression in its PostgreSQL planner namespace.
///
/// The record's position remains its query-global RuntimeValueId. The root is
/// planning-only provenance and is discarded when expressions are encoded.
pub(in crate::query_host::planning) struct ScopedRuntimeBinding {
    root: *mut pg_sys::PlannerInfo,
    value: RuntimeValueExpr,
}

impl ScopedRuntimeBinding {
    pub(in crate::query_host::planning) fn expr(&self) -> *mut pg_sys::Expr {
        self.value.expr()
    }

    /// # Safety
    ///
    /// `expression` and the registered expression must be live PostgreSQL
    /// expression trees. `root` identifies the expression's planner scope.
    pub(in crate::query_host::planning) unsafe fn matches_runtime_expression(
        &self,
        root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Node,
    ) -> bool {
        // PG equal() compares Var/Param fields, not their PlannerInfo owner.
        // Keep RelabelType boundaries intact and literals visible as literals.
        self.root == root
            && self.value.metadata().source_kind != RuntimeValueSource::Constant
            && unsafe { pg_sys::equal(self.value.expr().cast(), expression.cast()) }
    }
}

/// PostgreSQL expressions whose values an input node already computes.
pub(in crate::query_host::planning) trait OutputCatalog {
    /// The engine expression reading `expression`'s value: an aggregate
    /// output, typed when it has a fixed decimal execution type, or an
    /// expression over such outputs.
    ///
    /// # Safety
    ///
    /// `expression` must be a live planner-owned expression node.
    unsafe fn resolve_output(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> Option<&ExecutionExpr>;

    /// The engine type of an output a resolved value reads, from which the
    /// representation of a NUMERIC output follows
    /// ([`NumericRepr`](lagodb_query::plan::NumericRepr)). `None` leaves such
    /// an output without one, and its comparisons decline.
    fn output_execution_type(&self, output: OutputId) -> Option<ExprType>;

    /// The proven `bpchar` width of an output this catalog defines.
    fn output_bpchar_width(&self, output: OutputId) -> Option<BpcharWidth> {
        self.output_execution_type(output)
            .map(BpcharWidth::for_type)
    }
}

#[derive(Clone, Copy)]
pub(in crate::query_host::planning) struct ExpressionScope<'a> {
    source_root: *mut pg_sys::PlannerInfo,
    input: ExpressionInput<'a>,
    predicate: Option<PredicateDomain>,
    /// Active `CaseTestExpr` target while lowering a simple `CASE`'s `WHEN`
    /// condition; `None` outside simple-CASE `WHEN` clauses.
    case_test: Option<&'a ExecutionExpr>,
}

/// The row an expression reads.
#[derive(Clone, Copy)]
enum ExpressionInput<'a> {
    /// A relation-tree row: scan columns and the outputs of subqueries the
    /// tree imported, plus the values `extra` names, such as a joined scalar
    /// subquery's value.
    Relation {
        extra: Option<&'a dyn OutputCatalog>,
    },
    /// An aggregate's row, whose values the catalog alone defines. OutputIds
    /// are scoped by the node defining them, so the relation tree's outputs
    /// below the aggregate are not readable here.
    Outputs(&'a dyn OutputCatalog),
}

impl<'a> ExpressionScope<'a> {
    pub(in crate::query_host::planning) const fn scalar(
        source_root: *mut pg_sys::PlannerInfo,
    ) -> Self {
        Self {
            source_root,
            input: ExpressionInput::Relation { extra: None },
            predicate: None,
            case_test: None,
        }
    }

    pub(in crate::query_host::planning) const fn predicate(
        source_root: *mut pg_sys::PlannerInfo,
        domain: PredicateDomain,
    ) -> Self {
        Self {
            source_root,
            input: ExpressionInput::Relation { extra: None },
            predicate: Some(domain),
            case_test: None,
        }
    }

    /// A scalar over a relation-tree row that also reads `extra`'s values,
    /// such as a target over a window's input row and its calls.
    pub(in crate::query_host::planning) const fn relation_scalar(
        source_root: *mut pg_sys::PlannerInfo,
        extra: &'a dyn OutputCatalog,
    ) -> Self {
        Self {
            source_root,
            input: ExpressionInput::Relation { extra: Some(extra) },
            predicate: None,
            case_test: None,
        }
    }

    /// A predicate over a relation-tree row that also reads `extra`'s values.
    pub(in crate::query_host::planning) const fn relation_predicate(
        source_root: *mut pg_sys::PlannerInfo,
        extra: &'a dyn OutputCatalog,
        domain: PredicateDomain,
    ) -> Self {
        Self {
            source_root,
            input: ExpressionInput::Relation { extra: Some(extra) },
            predicate: Some(domain),
            case_test: None,
        }
    }

    /// A predicate over an aggregate's outputs, such as HAVING.
    pub(in crate::query_host::planning) const fn output_predicate(
        source_root: *mut pg_sys::PlannerInfo,
        outputs: &'a dyn OutputCatalog,
        domain: PredicateDomain,
    ) -> Self {
        Self {
            source_root,
            input: ExpressionInput::Outputs(outputs),
            predicate: Some(domain),
            case_test: None,
        }
    }

    /// A scalar expression over an input node's outputs, such as a scalar
    /// subquery's target over its aggregate.
    pub(in crate::query_host::planning) const fn output_scalar(
        source_root: *mut pg_sys::PlannerInfo,
        outputs: &'a dyn OutputCatalog,
    ) -> Self {
        Self {
            source_root,
            input: ExpressionInput::Outputs(outputs),
            predicate: None,
            case_test: None,
        }
    }

    pub(super) const fn as_scalar(self) -> Self {
        Self {
            source_root: self.source_root,
            input: self.input,
            predicate: None,
            case_test: self.case_test,
        }
    }

    pub(super) const fn with_predicate(self, domain: PredicateDomain) -> Self {
        Self {
            source_root: self.source_root,
            input: self.input,
            predicate: Some(domain),
            case_test: self.case_test,
        }
    }

    pub(super) fn with_case_test<'b>(
        self,
        case_test: &'b ExecutionExpr,
    ) -> ExpressionScope<'b>
    where
        'a: 'b,
    {
        ExpressionScope {
            source_root: self.source_root,
            input: self.input,
            predicate: self.predicate,
            case_test: Some(case_test),
        }
    }

    /// The catalog of values computed below the expression, if any.
    pub(super) const fn outputs(self) -> Option<&'a dyn OutputCatalog> {
        match self.input {
            ExpressionInput::Relation { extra } => extra,
            ExpressionInput::Outputs(outputs) => Some(outputs),
        }
    }

    /// Whether the expression reads a relation-tree row.
    pub(super) const fn reads_relation(self) -> bool {
        matches!(self.input, ExpressionInput::Relation { .. })
    }

    pub(super) const fn source_root(self) -> *mut pg_sys::PlannerInfo {
        self.source_root
    }

    pub(super) const fn predicate_domain(self) -> Option<PredicateDomain> {
        self.predicate
    }

    pub(super) const fn case_test(self) -> Option<&'a ExecutionExpr> {
        self.case_test
    }
}

impl QueryExpressionPlanner {
    pub(in crate::query_host::planning) fn attempt<T>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> ExpressionPlanResult<T>,
    ) -> ExpressionPlanResult<T> {
        let checkpoint = PlanCheckpoint {
            runtime_count: self.runtime_specs.len(),
            column_registration_count: self.column_registrations.len(),
            divergent_count: self.divergent.len(),
        };
        let result = operation(self);
        if result.is_err() {
            self.runtime_exprs.truncate(checkpoint.runtime_count);
            self.runtime_specs.truncate(checkpoint.runtime_count);
            self.divergent.truncate(checkpoint.divergent_count);
            while self.column_registrations.len()
                > checkpoint.column_registration_count
            {
                let registration = self
                    .column_registrations
                    .pop()
                    .expect("registration length was checked above");
                self.columns_by_scan[registration.scan.index()][registration.index] =
                    None;
            }
        }
        result
    }

    pub(in crate::query_host::planning) fn record_column(
        &mut self,
        column: ColumnRef,
    ) -> ExpressionPlanResult<()> {
        // Var lowering and join-key inspection decline attnos <= 0, so every
        // recorded column is a user attribute.
        let index = (column.attno - 1) as usize;
        if self.columns_by_scan.len() <= column.scan.index() {
            self.columns_by_scan
                .resize_with(column.scan.index() + 1, Vec::new);
        }
        let columns = &mut self.columns_by_scan[column.scan.index()];
        if columns.len() <= index {
            columns.resize(index + 1, None);
        }
        if let Some(existing) = columns[index] {
            if existing.declared_type != column.declared_type {
                return Err(ExpressionDecline::UnsupportedSemantics);
            }
        } else {
            columns[index] = Some(column);
            self.column_registrations.push(ColumnRegistration {
                scan: column.scan,
                index,
            });
        }
        Ok(())
    }

    pub(super) fn push_runtime(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Expr,
        spec: RuntimeValueSpec,
    ) -> RuntimeValueId {
        let id = RuntimeValueId::from_index(self.runtime_specs.len());
        self.runtime_specs.push(spec);
        self.runtime_exprs.push(ScopedRuntimeBinding {
            root,
            value: RuntimeValueExpr::new(expression, spec),
        });
        id
    }

    pub(in crate::query_host::planning) fn columns_for_scan(
        &self,
        scan: ScanId,
    ) -> Vec<ColumnRef> {
        self.columns_by_scan
            .get(scan.index())
            .into_iter()
            .flatten()
            .filter_map(|column| *column)
            .collect()
    }

    /// Record that `expression`, of `root`'s scope, was lowered with the
    /// engine's own semantics where they may differ from PostgreSQL's: a
    /// fixed-decimal quotient, Float64 NUMERIC arithmetic, a NUMERIC operand
    /// the engine compares in Float64
    /// ([`NumericRepr::Float64`](lagodb_query::plan::NumericRepr::Float64)
    /// or a runtime value read as one), `extract(year from date)` (astronomical
    /// BC numbering and NULL above year 262142), or a float comparison or `IN`
    /// list with the engine's own NaN order. A value computed from it may
    /// differ from the one PostgreSQL computes.
    pub(super) fn record_divergence(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Expr,
    ) {
        self.divergent.push(DivergentLowering { root, expression });
    }

    /// The position the next divergence recorded takes, for
    /// [`Self::attribute_divergence`].
    pub(super) fn divergence_mark(&self) -> usize {
        self.divergent.len()
    }

    /// Attribute the divergences recorded since `mark` to `expression`, of
    /// `root`'s scope, which contains them. A simple `CASE` binds its test
    /// value to the `CaseTestExpr` placeholders of its `WHEN` conditions, and
    /// `equal()` tells a placeholder only by its type, not by its `CASE`: a
    /// record of an expression reading one would match another `CASE`'s.
    pub(super) fn attribute_divergence(
        &mut self,
        mark: usize,
        root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Expr,
    ) {
        if self.divergent.len() > mark {
            self.divergent.truncate(mark);
            self.record_divergence(root, expression);
        }
    }

    /// Whether the engine evaluates any expression with semantics that may
    /// differ from PostgreSQL's.
    pub(in crate::query_host::planning) fn has_divergence(&self) -> bool {
        !self.divergent.is_empty()
    }

    /// Whether `expression`, of `root`'s scope, contains an expression the
    /// engine lowered with semantics that may differ from PostgreSQL's.
    ///
    /// # Safety
    ///
    /// `expression` must be a live planner-owned expression tree.
    pub(in crate::query_host::planning) unsafe fn lowers_divergently(
        &self,
        root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Expr,
    ) -> bool {
        let mut context = DivergenceSearch {
            divergent: &self.divergent,
            root,
        };
        unsafe {
            divergence_walker(expression.cast(), ptr::from_mut(&mut context).cast())
        }
    }

    /// The number of runtime values planned so far, each identified by its
    /// position.
    pub(in crate::query_host::planning) fn runtime_value_count(&self) -> usize {
        self.runtime_specs.len()
    }

    pub(in crate::query_host::planning) fn take_runtime_layout(
        &mut self,
    ) -> Box<[RuntimeValueSpec]> {
        mem::take(&mut self.runtime_specs).into_boxed_slice()
    }

    /// Whether runtime value `value` is a NUMERIC Const, possibly under a
    /// domain relabel, holding a finite value other than zero: a fixed
    /// decimal division by it never raises.
    pub(in crate::query_host::planning) fn is_nonzero_numeric_constant(
        &self,
        value: RuntimeValueId,
    ) -> bool {
        // Every runtime value has both its binding and its spec: the two
        // grow together and are taken together.
        if self.runtime_specs[value.index()].source_kind
            != RuntimeValueSource::Constant
        {
            return false;
        }
        let expression =
            unsafe { Self::unwrap_relabel(self.runtime_exprs[value.index()].expr()) };
        if unsafe { (*expression).type_ } != pg_sys::NodeTag::T_Const {
            return false;
        }
        let constant = expression.cast::<pg_sys::Const>();
        // SAFETY: a non-NULL planner Const owns a live datum for the
        // planning call.
        unsafe {
            (*constant).consttype == pg_sys::NUMERICOID
                && !(*constant).constisnull
                && numeric_is_nonzero_finite((*constant).constvalue)
        }
    }

    pub(in crate::query_host::planning) fn take_runtime_exprs(
        &mut self,
    ) -> Vec<ScopedRuntimeBinding> {
        mem::take(&mut self.runtime_exprs)
    }

    pub(in crate::query_host::planning) fn expr_type(
        expression: *mut pg_sys::Expr,
    ) -> ExprType {
        ExprType {
            type_oid: unsafe { pg_sys::exprType(expression.cast()) },
            typmod: unsafe { pg_sys::exprTypmod(expression.cast()) },
            collation: unsafe { pg_sys::exprCollation(expression.cast()) },
        }
    }

    /// The type an aggregate call carries for its primary argument
    /// `expression`, lowered to `value` in `scope`: PostgreSQL's, refined to
    /// a fixed decimal type for NUMERIC or proven `character(n)` width for
    /// BPCHAR, as plan validation proves it.
    pub(in crate::query_host::planning) fn aggregate_argument_type(
        &self,
        expression: *mut pg_sys::Expr,
        value: &ExecutionExpr,
        scope: ExpressionScope<'_>,
    ) -> ExprType {
        let value_type = Self::expr_type(expression);
        match value_type.type_oid {
            pg_sys::NUMERICOID => value
                .decimal_type()
                .map_or(value_type, FixedDecimalType::value_type),
            pg_sys::BPCHAROID => {
                self.bpchar_width(value, scope).execution_type(value_type)
            }
            _ => value_type,
        }
    }
}

/// One expression lowered with the engine's own semantics.
pub(super) struct DivergentLowering {
    root: *mut pg_sys::PlannerInfo,
    expression: *mut pg_sys::Expr,
}

struct DivergenceSearch<'a> {
    divergent: &'a [DivergentLowering],
    root: *mut pg_sys::PlannerInfo,
}

#[pg_guard]
unsafe extern "C-unwind" fn divergence_walker(
    node: *mut pg_sys::Node,
    context: *mut c_void,
) -> bool {
    // PostgreSQL calls expression walkers with null for absent expressions.
    if node.is_null() {
        return false;
    }
    // SAFETY: the synchronous walk `lowers_divergently` started lends its
    // search.
    let search = unsafe { &*context.cast::<DivergenceSearch<'_>>() };
    if search.divergent.iter().any(|lowering| {
        lowering.root == search.root
            && unsafe {
                pg_sys::equal(
                    lowering.expression.cast::<c_void>(),
                    node.cast::<c_void>(),
                )
            }
    }) {
        return true;
    }
    unsafe { pg_sys::expression_tree_walker(node, Some(divergence_walker), context) }
}
