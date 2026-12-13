//! The values a query level's upper stages compute, read by the expressions
//! above them by PostgreSQL expression.

use std::ffi::c_void;
use std::ptr;

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{BpcharWidth, ExecutionExpr};
use pgrx::pg_sys;

use super::expression::{
    ExpressionScope, OutputCatalog, OutputValue, PredicateDomain,
};

/// The expressions one upper stage computes, each read as its output, over
/// the catalog of the stage below whose outputs it passes through: a
/// window's calls over its aggregate's groups and Aggrefs. Above a stage
/// that hides its input's rows (grouping, DISTINCT) only the catalog is
/// readable; above windows alone the relation's columns are too.
pub(super) struct UpperOutputCatalog {
    entries: Vec<CatalogEntry>,
    input: Option<Box<UpperOutputCatalog>>,
    reads_relation: bool,
}

/// The state of one [`UpperOutputCatalog::reads`] walk.
struct ReadCollector<'catalog> {
    catalog: &'catalog UpperOutputCatalog,
    reads: Vec<*mut pg_sys::Expr>,
}

struct CatalogEntry {
    expression: *mut pg_sys::Expr,
    value: OutputValue,
}

impl UpperOutputCatalog {
    /// The outputs of a stage that hides its input's rows.
    pub(super) fn new(
        entries: impl IntoIterator<Item = (*mut pg_sys::Expr, OutputValue)>,
    ) -> Self {
        Self::collect(entries, None, false)
    }

    /// The outputs of a stage over `input`, whose rows it keeps: the input's
    /// outputs, or the relation's columns when there is no input catalog.
    pub(super) fn over(
        entries: impl IntoIterator<Item = (*mut pg_sys::Expr, OutputValue)>,
        input: Option<Self>,
    ) -> Self {
        let reads_relation = input.as_ref().is_none_or(|input| input.reads_relation);
        Self::collect(entries, input.map(Box::new), reads_relation)
    }

    fn collect(
        entries: impl IntoIterator<Item = (*mut pg_sys::Expr, OutputValue)>,
        input: Option<Box<Self>>,
        reads_relation: bool,
    ) -> Self {
        Self {
            entries: entries
                .into_iter()
                .map(|(expression, value)| CatalogEntry { expression, value })
                .collect(),
            input,
            reads_relation,
        }
    }

    /// The output `output` of this stage or of a stage below.
    pub(super) fn output_value(&self, output: OutputId) -> Option<&OutputValue> {
        self.entries
            .iter()
            .find(|entry| entry.value.output() == output)
            .map(|entry| &entry.value)
            .or_else(|| {
                self.input
                    .as_deref()
                    .and_then(|input| input.output_value(output))
            })
    }

    /// The subexpressions of `expression`, an expression above the stages,
    /// that a projection over the stages reads: each that resolves to an
    /// output, the outermost one, as `fix_upper_expr` (setrefs.c) matches a
    /// whole subexpression before its parts, and outside them the Vars,
    /// Aggrefs, GroupingFuncs, WindowFuncs and PlaceHolderVars
    /// `pull_var_clause` would return. A grouping key read through its
    /// parts would lose the NULL a grouping set gives it.
    ///
    /// # Safety
    ///
    /// `expression` must be a live expression of the level's tree.
    pub(super) unsafe fn reads(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> Vec<*mut pg_sys::Expr> {
        let mut collector = ReadCollector {
            catalog: self,
            reads: Vec::new(),
        };
        unsafe {
            Self::read_walker(expression.cast(), ptr::from_mut(&mut collector).cast())
        };
        collector.reads
    }

    unsafe extern "C-unwind" fn read_walker(
        node: *mut pg_sys::Node,
        context: *mut c_void,
    ) -> bool {
        // PostgreSQL calls expression walkers with null for absent expressions.
        if node.is_null() {
            return false;
        }
        // SAFETY: the synchronous walk `reads` started lends its collector.
        let collector = unsafe { &mut *context.cast::<ReadCollector<'_>>() };
        let leaf = matches!(
            unsafe { (*node).type_ },
            pg_sys::NodeTag::T_Var
                | pg_sys::NodeTag::T_Aggref
                | pg_sys::NodeTag::T_GroupingFunc
                | pg_sys::NodeTag::T_WindowFunc
                | pg_sys::NodeTag::T_PlaceHolderVar
        );
        if leaf || unsafe { collector.catalog.resolve_output(node.cast()) }.is_some()
        {
            collector.reads.push(node.cast());
            return false;
        }
        unsafe {
            pg_sys::expression_tree_walker(node, Some(Self::read_walker), context)
        }
    }

    /// The scope of a scalar over this stage's rows.
    pub(super) fn scalar_scope(
        &self,
        root: *mut pg_sys::PlannerInfo,
    ) -> ExpressionScope<'_> {
        if self.reads_relation {
            ExpressionScope::relation_scalar(root, self)
        } else {
            ExpressionScope::output_scalar(root, self)
        }
    }

    /// The scope of a predicate over this stage's rows.
    pub(super) fn predicate_scope(
        &self,
        root: *mut pg_sys::PlannerInfo,
        domain: PredicateDomain,
    ) -> ExpressionScope<'_> {
        if self.reads_relation {
            ExpressionScope::relation_predicate(root, self, domain)
        } else {
            ExpressionScope::output_predicate(root, self, domain)
        }
    }
}

impl OutputCatalog for UpperOutputCatalog {
    unsafe fn resolve_output(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> Option<&ExecutionExpr> {
        self.entries
            .iter()
            .find_map(|entry| {
                unsafe {
                    pg_sys::equal(
                        entry.expression.cast::<c_void>(),
                        expression.cast::<c_void>(),
                    )
                }
                .then_some(entry.value.value())
            })
            .or_else(|| {
                self.input
                    .as_deref()
                    .and_then(|input| unsafe { input.resolve_output(expression) })
            })
    }

    fn output_execution_type(&self, output: OutputId) -> Option<ExprType> {
        self.output_value(output).map(OutputValue::execution_type)
    }

    fn output_bpchar_width(&self, output: OutputId) -> Option<BpcharWidth> {
        self.output_value(output).map(OutputValue::bpchar_width)
    }
}
