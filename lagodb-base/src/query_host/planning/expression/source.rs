//! Query-local source catalog: what each RTI of each imported planner scope
//! reads, a scan or the aggregate outputs of a grouped subquery, and which
//! PARAM_EXEC ids no longer have a setter in the offloaded plan.

use core::ffi::c_int;
use std::ptr;

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::{OutputId, ScanId};
use lagodb_query::plan::{BpcharWidth, ExecutionExpr, FixedDecimalType};
use pgrx::pg_sys;

/// An aggregate or derived output and the engine expression reading it: the
/// output typed by its fixed decimal type when it has one, plus whether a
/// `bpchar` output is provably NULL-only.
pub(in crate::query_host::planning) struct OutputValue {
    output: OutputId,
    value_type: ExprType,
    execution_type: ExprType,
    bpchar_null_only: bool,
    value: ExecutionExpr,
}

impl OutputValue {
    pub(in crate::query_host::planning) fn new(
        output: OutputId,
        value_type: ExprType,
        execution_type: ExprType,
    ) -> Self {
        Self::with_null_only(output, value_type, execution_type, false)
    }

    pub(in crate::query_host::planning) fn with_bpchar_width(
        output: OutputId,
        value_type: ExprType,
        width: BpcharWidth,
    ) -> Self {
        Self::with_null_only(
            output,
            value_type,
            width.execution_type(value_type),
            value_type.type_oid == pg_sys::BPCHAROID && width.is_null_only(),
        )
    }

    /// Rebind this column's type and width metadata to a new `OutputId`.
    pub(in crate::query_host::planning) fn rebound(&self, output: OutputId) -> Self {
        Self::with_null_only(
            output,
            self.value_type,
            self.execution_type,
            self.bpchar_null_only,
        )
    }

    fn with_null_only(
        output: OutputId,
        value_type: ExprType,
        execution_type: ExprType,
        bpchar_null_only: bool,
    ) -> Self {
        let value = match FixedDecimalType::for_type(execution_type) {
            Some(decimal_type) => ExecutionExpr::DecimalOutput {
                output,
                decimal_type,
            },
            None => ExecutionExpr::Output(output),
        };
        Self {
            output,
            value_type,
            execution_type,
            bpchar_null_only,
            value,
        }
    }

    #[inline]
    pub(in crate::query_host::planning) const fn output(&self) -> OutputId {
        self.output
    }

    /// PostgreSQL's type of the output.
    #[inline]
    pub(in crate::query_host::planning) const fn value_type(&self) -> ExprType {
        self.value_type
    }

    #[inline]
    pub(in crate::query_host::planning) const fn execution_type(&self) -> ExprType {
        self.execution_type
    }

    #[inline]
    pub(in crate::query_host::planning) fn bpchar_width(&self) -> BpcharWidth {
        if self.value_type.type_oid != pg_sys::BPCHAROID {
            BpcharWidth::Unknown
        } else if self.bpchar_null_only {
            BpcharWidth::NullOnly
        } else {
            BpcharWidth::for_type(self.execution_type)
        }
    }

    #[inline]
    pub(in crate::query_host::planning) const fn value(&self) -> &ExecutionExpr {
        &self.value
    }
}

/// What an RTI of one planner scope reads: a scan, or a subquery whose
/// columns are aggregate outputs, indexed by attno - 1.
enum RelationSource {
    Scan(ScanId),
    Outputs(Box<[Option<OutputId>]>),
}

/// One PostgreSQL planner scope with its dense RTI-indexed sources.
struct ExpressionSourceScope {
    root: *mut pg_sys::PlannerInfo,
    sources: Vec<Option<RelationSource>>,
    runtime_outer_relids: *mut pg_sys::Bitmapset,
}

impl ExpressionSourceScope {
    fn source(&self, varno: c_int) -> Option<&RelationSource> {
        usize::try_from(varno)
            .ok()
            .and_then(|index| self.sources.get(index))
            .and_then(Option::as_ref)
    }
}

/// An output a subquery column reads, and the scope naming that column.
struct OutputBinding {
    root: *mut pg_sys::PlannerInfo,
    value: OutputValue,
}

/// Query-local source catalog. RTIs are only unique inside one PlannerInfo;
/// ScanIds and OutputIds remain unique across the complete offloaded
/// relation tree.
pub(in crate::query_host::planning) struct ExpressionSourceCatalog {
    scopes: Vec<ExpressionSourceScope>,
    /// Imported subquery outputs indexed by OutputId. A decorrelated scalar
    /// subquery's outputs are joined, never read as columns, so ids have holes.
    outputs: Vec<Option<OutputBinding>>,
    /// PARAM_EXEC ids whose setter, a decorrelated SubPlan, is gone. The ids
    /// are unique across the plan (`glob->paramExecTypes`) and visible to
    /// every scope nested below the SubPlan's own (`SS_identify_outer_params`,
    /// subselect.c), so the set is the catalog's, not a scope's.
    unset_parameters: *mut pg_sys::Bitmapset,
    /// PARAM_EXEC ids set by provably uncorrelated non-CTE InitPlans visible
    /// to the imported query levels, proved from PostgreSQL's `plan_params`
    /// and worktable state by `RelationTreePlanner`.
    uncorrelated_initplan_parameters: *mut pg_sys::Bitmapset,
}

impl ExpressionSourceCatalog {
    pub(in crate::query_host::planning) fn for_relations(
        root: *mut pg_sys::PlannerInfo,
        relations: &[(pg_sys::Index, ScanId)],
        runtime_outer_relids: *mut pg_sys::Bitmapset,
    ) -> Option<Self> {
        let mut catalog = Self {
            scopes: Vec::new(),
            outputs: Vec::new(),
            unset_parameters: ptr::null_mut(),
            uncorrelated_initplan_parameters: ptr::null_mut(),
        };
        catalog.add_relations(root, relations, runtime_outer_relids)?;
        Some(catalog)
    }

    pub(in crate::query_host::planning) fn add_relations(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        relations: &[(pg_sys::Index, ScanId)],
        runtime_outer_relids: *mut pg_sys::Bitmapset,
    ) -> Option<()> {
        if root.is_null() || self.scopes.iter().any(|scope| scope.root == root) {
            return None;
        }
        // A scope whose relations are all subqueries has no scan.
        let maximum = relations
            .iter()
            .map(|(rti, _)| *rti as usize)
            .max()
            .unwrap_or(0);
        let mut sources: Vec<Option<RelationSource>> = Vec::new();
        sources.resize_with(maximum + 1, || None);
        for &(rti, scan) in relations {
            if rti == 0 {
                return None;
            }
            let entry = &mut sources[rti as usize];
            if entry.replace(RelationSource::Scan(scan)).is_some() {
                return None;
            }
        }
        self.scopes.push(ExpressionSourceScope {
            root,
            sources,
            runtime_outer_relids,
        });
        Some(())
    }

    /// Record the PARAM_EXEC ids a decorrelated SubPlan set (its `parParam`).
    pub(in crate::query_host::planning) fn add_unset_parameters(
        &mut self,
        parameters: *mut pg_sys::List,
    ) {
        for index in 0..unsafe { pg_sys::list_length(parameters) } {
            self.add_unset_parameter(unsafe {
                pg_sys::list_nth_int(parameters, index)
            });
        }
    }

    /// Record a PARAM_EXEC id whose setter the plan drops.
    pub(in crate::query_host::planning) fn add_unset_parameter(
        &mut self,
        parameter: c_int,
    ) {
        self.unset_parameters =
            unsafe { pg_sys::bms_add_member(self.unset_parameters, parameter) };
    }

    /// Record a PARAM_EXEC id set by a provably uncorrelated InitPlan.
    pub(in crate::query_host::planning) fn add_uncorrelated_initplan_parameter(
        &mut self,
        parameter: c_int,
    ) {
        self.uncorrelated_initplan_parameters = unsafe {
            pg_sys::bms_add_member(self.uncorrelated_initplan_parameters, parameter)
        };
    }

    /// Bind subquery RTI `rti` of `root`'s scope to the aggregate outputs its
    /// columns read, by attno.
    pub(in crate::query_host::planning) fn add_relation_outputs(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        rti: pg_sys::Index,
        outputs: Vec<(pg_sys::AttrNumber, OutputValue)>,
    ) -> Option<()> {
        let scope = self.scopes.iter_mut().find(|scope| scope.root == root)?;
        let index = rti as usize;
        if scope.sources.len() <= index {
            scope.sources.resize_with(index + 1, || None);
        }
        if scope.sources[index].is_some() {
            return None;
        }
        let mut columns: Vec<Option<OutputId>> = Vec::new();
        for (attno, value) in outputs {
            let column = usize::try_from(attno).ok()?.checked_sub(1)?;
            if columns.len() <= column {
                columns.resize_with(column + 1, || None);
            }
            let output = value.output();
            columns[column] = Some(output);
            // Two columns may read one grouping output.
            let slot = output.index();
            if self.outputs.len() <= slot {
                self.outputs.resize_with(slot + 1, || None);
            }
            self.outputs[slot].get_or_insert(OutputBinding { root, value });
        }
        scope.sources[index] =
            Some(RelationSource::Outputs(columns.into_boxed_slice()));
        Some(())
    }

    pub(super) fn resolve(
        &self,
        root: *mut pg_sys::PlannerInfo,
        varno: c_int,
    ) -> Option<ScanId> {
        match self.scope(root)?.source(varno)? {
            RelationSource::Scan(scan) => Some(*scan),
            RelationSource::Outputs(_) => None,
        }
    }

    /// The output a subquery column reads.
    pub(super) fn relation_output(
        &self,
        root: *mut pg_sys::PlannerInfo,
        varno: c_int,
        attno: pg_sys::AttrNumber,
    ) -> Option<&OutputValue> {
        let RelationSource::Outputs(columns) = self.scope(root)?.source(varno)?
        else {
            return None;
        };
        let output = (*columns.get(usize::try_from(attno).ok()?.checked_sub(1)?)?)?;
        self.binding(output).map(|binding| &binding.value)
    }

    /// The output `expression` reads when it is a subquery column of `root`'s
    /// scope.
    ///
    /// # Safety
    ///
    /// `expression` must be a live planner-owned expression node.
    pub(super) unsafe fn expression_output(
        &self,
        root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Expr,
    ) -> Option<&OutputValue> {
        if unsafe { (*expression).type_ } != pg_sys::NodeTag::T_Var {
            return None;
        }
        let var = unsafe { &*expression.cast::<pg_sys::Var>() };
        if var.varlevelsup != 0 {
            return None;
        }
        self.relation_output(root, var.varno, var.varattno)
    }

    /// The engine type of a subquery column's output.
    pub(super) fn output_execution_type(&self, output: OutputId) -> Option<ExprType> {
        self.binding(output)
            .map(|binding| binding.value.execution_type())
    }

    /// The proven `bpchar` width of a subquery column's output.
    pub(super) fn output_bpchar_width(
        &self,
        output: OutputId,
    ) -> Option<BpcharWidth> {
        self.binding(output)
            .map(|binding| binding.value.bpchar_width())
    }

    /// The planner scope whose subquery column reads `output`.
    pub(super) fn output_root(
        &self,
        output: OutputId,
    ) -> Option<*mut pg_sys::PlannerInfo> {
        self.binding(output).map(|binding| binding.root)
    }

    pub(super) fn is_runtime_outer(
        &self,
        root: *mut pg_sys::PlannerInfo,
        varno: c_int,
    ) -> bool {
        varno > 0
            && self.scope(root).is_some_and(|scope| unsafe {
                pg_sys::bms_is_member(varno, scope.runtime_outer_relids)
            })
    }

    /// Whether PARAM_EXEC `parameter` has lost its setter.
    pub(super) fn is_unset_parameter(&self, parameter: c_int) -> bool {
        unsafe { pg_sys::bms_is_member(parameter, self.unset_parameters) }
    }

    /// Whether PARAM_EXEC `parameter` is set by a provably uncorrelated
    /// non-CTE InitPlan.
    pub(super) fn is_uncorrelated_initplan_parameter(
        &self,
        parameter: c_int,
    ) -> bool {
        unsafe {
            pg_sys::bms_is_member(parameter, self.uncorrelated_initplan_parameters)
        }
    }

    fn scope(
        &self,
        root: *mut pg_sys::PlannerInfo,
    ) -> Option<&ExpressionSourceScope> {
        self.scopes.iter().find(|scope| scope.root == root)
    }

    fn binding(&self, output: OutputId) -> Option<&OutputBinding> {
        self.outputs.get(output.index())?.as_ref()
    }
}
