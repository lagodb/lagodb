//! Dynamic filters installed on one physical table-scan node.

use std::collections::HashSet;
use std::ffi::c_void;
use std::ptr::{self, NonNull};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, DynamicFilterPhysicalExpr, Literal,
};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_expr::{
    DynamicFilterTracker, DynamicFilterTracking, PhysicalExpr, conjunction_opt,
};
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, PushedDown,
};
use lagodb_core::runtime_api::{
    PredicateSupport, RuntimePruningPredicate, TableScanRowFilter,
    TableScanRuntimePredicate,
};

use super::batch_predicate::{BatchPredicateSlot, RowFilterCounters};
use super::predicate::PhysicalPredicateAdapter;
use crate::datafusion::scan_callbacks::{
    BoundTableScanHandle, NegotiatedTableScanPredicate,
};

/// One DataFusion runtime filter installed on a scan.
#[derive(Debug, Clone)]
pub(in crate::datafusion) struct RuntimeFilterEntry {
    expression: Arc<dyn PhysicalExpr>,
    /// Whether post-decode evaluation still reduces downstream work when
    /// Parquet late materialization cannot skip payload decoding. `false`
    /// marks a direct-probe filter whose consumer repeats the same check.
    keep_post_filter: bool,
}

impl RuntimeFilterEntry {
    pub(in crate::datafusion) const fn new(
        expression: Arc<dyn PhysicalExpr>,
        keep_post_filter: bool,
    ) -> Self {
        Self {
            expression,
            keep_post_filter,
        }
    }

    pub(in crate::datafusion) fn expression(&self) -> &Arc<dyn PhysicalExpr> {
        &self.expression
    }

    pub(in crate::datafusion) const fn keep_post_filter(&self) -> bool {
        self.keep_post_filter
    }
}

/// Scan-local set of DataFusion runtime filters, deduplicated by logical
/// expression identity so repeated physical optimizer passes do not duplicate
/// work.
#[derive(Debug, Clone, Default)]
pub(in crate::datafusion) struct RuntimeFilterSet {
    filters: Box<[RuntimeFilterEntry]>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
}

impl RuntimeFilterSet {
    pub(in crate::datafusion) fn from_entries(
        entries: Vec<RuntimeFilterEntry>,
    ) -> Self {
        let predicate = conjunction_opt(
            entries.iter().map(|entry| Arc::clone(&entry.expression)),
        );
        Self {
            filters: entries.into_boxed_slice(),
            predicate,
        }
    }

    pub(in crate::datafusion) fn entries(&self) -> &[RuntimeFilterEntry] {
        &self.filters
    }

    pub(in crate::datafusion) fn len(&self) -> usize {
        self.filters.len()
    }

    pub(in crate::datafusion) fn has_expression_id(&self, expr_id: u64) -> bool {
        self.filters
            .iter()
            .any(|entry| entry.expression.expression_id() == Some(expr_id))
    }

    /// Marks dynamic filters whose IDs are in `direct_ids` as direct-probe
    /// (`keep_post_filter = false`). Returns `None` if nothing changed.
    pub(in crate::datafusion) fn with_direct_probe_filters(
        &self,
        direct_ids: &HashSet<u64>,
    ) -> Option<Self> {
        let mut entries = self.filters.to_vec();
        let mut changed = false;
        for entry in &mut entries {
            if entry.keep_post_filter
                && entry
                    .expression
                    .expression_id()
                    .is_some_and(|id| direct_ids.contains(&id))
            {
                entry.keep_post_filter = false;
                changed = true;
            }
        }
        changed.then(|| Self::from_entries(entries))
    }

    pub(in crate::datafusion) fn merge(
        &self,
        incoming: &[ChildFilterPushdownResult],
    ) -> (Self, Vec<PushedDown>, bool) {
        let mut entries = self.filters.to_vec();
        let mut results = Vec::with_capacity(incoming.len());
        let mut changed = false;
        for filter in incoming {
            if filter.filter.is::<DynamicFilterPhysicalExpr>() {
                let expression = &filter.filter;
                let id = expression.expression_id();
                match entries
                    .iter_mut()
                    .find(|current| current.expression.expression_id() == id)
                {
                    Some(current)
                        if !Arc::ptr_eq(&current.expression, expression) =>
                    {
                        current.expression = Arc::clone(expression);
                        changed = true;
                    }
                    Some(_) => {}
                    None => {
                        entries.push(RuntimeFilterEntry::new(
                            Arc::clone(expression),
                            true,
                        ));
                        changed = true;
                    }
                }
                results.push(PushedDown::Yes);
            } else {
                results.push(filter.any());
            }
        }
        (Self::from_entries(entries), results, changed)
    }

    pub(in crate::datafusion) fn visit(
        &self,
        visitor: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        if let Some(predicate) = &self.predicate
            && matches!(visitor(predicate)?, TreeNodeRecursion::Stop)
        {
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    }

    /// Activate worker-local runtime filters at first scan poll:
    /// - completed scalar bounds lower into a worker-local pruning predicate;
    /// - completed membership conjuncts (e.g. worker-local `HashTableLookupExpr`
    ///   or `InListExpr`) compile into cross-DSO [`BatchPredicateSlot`]s for
    ///   Parquet late materialization / compact post-filtering;
    /// - evolving filters remain in [`ActiveBatchRuntimeFilters`].
    pub(in crate::datafusion) fn activate_worker(
        &self,
        output_schema: &SchemaRef,
        counters: Option<RowFilterCounters>,
    ) -> Result<WorkerFilterActivation> {
        let ClassifiedFilters { fixed, evolving } = self.classify()?;
        let identity_positions: Vec<usize> =
            (0..output_schema.fields().len()).collect();
        let FixedPruningPlan::Planned {
            entries,
            pruning_outcome: pruning_slot,
        } = plan_fixed_filters(
            fixed,
            &identity_positions,
            output_schema.as_ref(),
            |combined| {
                let mut slot = Box::new(EncodedPredicateSlot::empty());
                slot.replace(1, combined);
                Ok(Some(slot))
            },
        )?
        else {
            return Ok(WorkerFilterActivation::Empty);
        };

        let CompiledResiduals {
            row_filter_slots,
            unpushed_fixed,
        } = compile_residual_slots(
            entries,
            PruningAbsorption::AdvisoryWorkerPruning,
            output_schema.as_ref(),
            &counters,
        )?;

        let batch = if unpushed_fixed.is_empty() && evolving.is_empty() {
            None
        } else {
            let mut active = ActiveBatchRuntimeFilters {
                fixed_residual: conjunction_opt(unpushed_fixed),
                evolving,
                current_evolving: None,
                batch_predicate: None,
            };
            match active.refresh_internal(true)? {
                BatchFilterRefresh::Empty => {
                    return Ok(WorkerFilterActivation::Empty);
                }
                BatchFilterRefresh::Retain => Some(active),
            }
        };

        Ok(WorkerFilterActivation::Active(ActiveWorkerRuntimeFilters {
            batch,
            pruning_slot,
            row_filter_slots,
        }))
    }

    /// Classify each filter at the first scan poll and negotiate provider
    /// pruning predicates alongside late-materialization row filters and
    /// evolving Arrow batch evaluation.
    pub(super) fn activate(
        &self,
        source_position_by_output: &[usize],
        output_schema: SchemaRef,
        bound: &BoundTableScanHandle,
        counters: Option<RowFilterCounters>,
    ) -> Result<ActiveRuntimeFilters> {
        let ClassifiedFilters { fixed, evolving } = self.classify()?;
        ActiveRuntimeFilters::new(
            fixed,
            evolving,
            source_position_by_output,
            output_schema,
            bound,
            counters,
        )
    }

    fn classify(&self) -> Result<ClassifiedFilters> {
        let mut fixed = Vec::new();
        let mut evolving = Vec::new();
        for entry in &self.filters {
            let filter = &entry.expression;
            let keep_post = entry.keep_post_filter;
            match DynamicFilterTracking::classify(filter) {
                DynamicFilterTracking::AllComplete => {
                    fixed.push((
                        filter.snapshot()?.unwrap_or_else(|| Arc::clone(filter)),
                        keep_post,
                    ));
                }
                DynamicFilterTracking::Watching(tracker) => {
                    evolving.push(EvolvingFilter {
                        expression: Arc::clone(filter),
                        tracker,
                    });
                }
                DynamicFilterTracking::Static => {
                    fixed.push((Arc::clone(filter), keep_post));
                }
            }
        }
        Ok(ClassifiedFilters { fixed, evolving })
    }
}

struct ClassifiedFilters {
    fixed: Vec<(Arc<dyn PhysicalExpr>, bool)>,
    evolving: Vec<EvolvingFilter>,
}

/// Where one top-level conjunct of a fixed runtime filter is applied.
#[derive(Clone, Copy)]
enum ConjunctRoute {
    /// A scalar bound the provider pruning predicate represents completely.
    ProviderBound,
    /// A column-literal bound the pruning IR cannot hold (for example a
    /// floating-point literal): a cheap engine-side batch comparison.
    EngineBound,
    /// Any other conjunct the provider cannot express, which only Arrow
    /// evaluation applies (a membership test, a mixed `OR`, or a comparison
    /// over an expression such as a cast); it may cross the provider
    /// row-filter callback.
    RowFilter,
}

/// One top-level conjunct of a fixed runtime filter.
struct PlannedConjunct {
    expr: Arc<dyn PhysicalExpr>,
    route: ConjunctRoute,
}

struct PlannedFixedEntry {
    conjuncts: Vec<PlannedConjunct>,
    keep_post: bool,
}

enum FixedPruningPlan<T> {
    Empty,
    Planned {
        entries: Vec<PlannedFixedEntry>,
        pruning_outcome: Option<T>,
    },
}

/// Lower fixed dynamic filters into a borrowed combined pruning IR, hand that
/// IR to `consume_pruning` while the expressions remain live, and then return
/// each filter's conjuncts classified for row-filter / batch compilation.
fn plan_fixed_filters<T, F>(
    fixed: Vec<(Arc<dyn PhysicalExpr>, bool)>,
    source_position_by_output: &[usize],
    output_schema: &Schema,
    consume_pruning: F,
) -> Result<FixedPruningPlan<T>>
where
    F: FnOnce(&RuntimePruningPredicate<'_>) -> Result<Option<T>>,
{
    let mut live = Vec::with_capacity(fixed.len());
    for entry in fixed {
        match PredicateTruth::of(&entry.0) {
            PredicateTruth::AlwaysFalse => return Ok(FixedPruningPlan::Empty),
            PredicateTruth::AlwaysTrue => continue,
            PredicateTruth::Dynamic => live.push(entry),
        }
    }

    let compiler =
        PhysicalPredicateAdapter::new(source_position_by_output, output_schema);
    let mut pruning_parts = Vec::new();
    let mut entries = Vec::with_capacity(live.len());

    for (expr, keep_post) in &live {
        let mut conjuncts = Vec::new();
        for conjunct in split_conjunction(expr) {
            if PredicateTruth::of(conjunct) == PredicateTruth::AlwaysTrue {
                continue;
            }
            let (pruning, exact_residual) = compiler.plan(conjunct).into_parts();
            if let Some(pruning) = pruning
                && !matches!(pruning, RuntimePruningPredicate::AlwaysTrue)
            {
                pruning_parts.push(pruning);
            }
            let route = if exact_residual.is_none() {
                ConjunctRoute::ProviderBound
            } else if PhysicalPredicateAdapter::is_column_comparison(conjunct) {
                ConjunctRoute::EngineBound
            } else {
                ConjunctRoute::RowFilter
            };
            conjuncts.push(PlannedConjunct {
                expr: Arc::clone(conjunct),
                route,
            });
        }
        entries.push(PlannedFixedEntry {
            conjuncts,
            keep_post: *keep_post,
        });
    }

    let pruning_outcome = pruning_parts
        .into_iter()
        .reduce(RuntimePruningPredicate::and)
        .filter(|predicate| !matches!(predicate, RuntimePruningPredicate::AlwaysTrue))
        .map(|combined| consume_pruning(&combined))
        .transpose()?
        .flatten();

    Ok(FixedPruningPlan::Planned {
        entries,
        pruning_outcome,
    })
}

enum PruningAbsorption {
    /// Serial scan negotiated scalar bounds against the statement-bound
    /// provider handle and knows whether the provider evaluates them exactly.
    Negotiated(Option<PredicateSupport>),
    /// Parallel worker scan attaches scalar bounds as an advisory provider
    /// pruning predicate without a separate negotiation round-trip. Because
    /// every `RuntimeFilterSet` entry comes from an advisory
    /// `DynamicFilterPhysicalExpr` (whose owning Join/TopK enforces exact
    /// semantics), the bounds need no further row-level evaluation.
    AdvisoryWorkerPruning,
}

impl PruningAbsorption {
    /// Whether conjuncts fully represented in the provider pruning predicate
    /// need no Arrow batch evaluation.
    const fn absorbs_represented_bounds(&self) -> bool {
        matches!(
            self,
            Self::Negotiated(Some(PredicateSupport::Exact))
                | Self::AdvisoryWorkerPruning
        )
    }
}

struct CompiledResiduals {
    row_filter_slots: Vec<BatchPredicateSlot>,
    unpushed_fixed: Vec<Arc<dyn PhysicalExpr>>,
}

fn compile_residual_slots(
    entries: Vec<PlannedFixedEntry>,
    absorption: PruningAbsorption,
    output_schema: &Schema,
    counters: &Option<RowFilterCounters>,
) -> Result<CompiledResiduals> {
    let absorbs_bounds = absorption.absorbs_represented_bounds();
    let mut row_filter_slots = Vec::new();
    let mut unpushed_fixed = Vec::new();
    for entry in entries {
        for conjunct in entry.conjuncts {
            // Column-literal bounds stay cheap engine-side comparisons; only
            // other conjuncts the provider cannot express cross the provider
            // row-filter callback.
            match conjunct.route {
                ConjunctRoute::ProviderBound => {
                    if !absorbs_bounds {
                        unpushed_fixed.push(conjunct.expr);
                    }
                }
                ConjunctRoute::EngineBound => unpushed_fixed.push(conjunct.expr),
                ConjunctRoute::RowFilter => match BatchPredicateSlot::try_new(
                    &conjunct.expr,
                    output_schema,
                    entry.keep_post,
                    counters.clone(),
                )? {
                    Some(slot) => row_filter_slots.push(slot),
                    None => unpushed_fixed.push(conjunct.expr),
                },
            }
        }
    }
    Ok(CompiledResiduals {
        row_filter_slots,
        unpushed_fixed,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PredicateTruth {
    AlwaysTrue,
    AlwaysFalse,
    Dynamic,
}

impl PredicateTruth {
    fn of(expression: &Arc<dyn PhysicalExpr>) -> Self {
        if let Some(literal) = expression.downcast_ref::<Literal>() {
            return match literal.value() {
                ScalarValue::Boolean(Some(true)) => Self::AlwaysTrue,
                ScalarValue::Boolean(Some(false) | None) | ScalarValue::Null => {
                    Self::AlwaysFalse
                }
                _ => Self::Dynamic,
            };
        }
        if let Some(binary) = expression.downcast_ref::<BinaryExpr>()
            && binary.op() == &Operator::And
        {
            return match (Self::of(binary.left()), Self::of(binary.right())) {
                (Self::AlwaysFalse, _) | (_, Self::AlwaysFalse) => Self::AlwaysFalse,
                (Self::AlwaysTrue, Self::AlwaysTrue) => Self::AlwaysTrue,
                _ => Self::Dynamic,
            };
        }
        Self::Dynamic
    }
}

struct EvolvingFilter {
    expression: Arc<dyn PhysicalExpr>,
    tracker: DynamicFilterTracker,
}

/// First-poll activation state for worker-local dynamic filters.
pub(in crate::datafusion) enum WorkerFilterActivation {
    /// A completed filter resolved to constant `false`/`null`: skip opening the
    /// worker stream altogether.
    Empty,
    /// Worker stream should open with the attached pruning predicate,
    /// late-materialization row filters, and/or evolving batch filters.
    Active(ActiveWorkerRuntimeFilters),
}

/// Active worker-local dynamic filter resources owned for the lifetime of one
/// `ParallelTableScanStream`.
pub(in crate::datafusion) struct ActiveWorkerRuntimeFilters {
    batch: Option<ActiveBatchRuntimeFilters>,
    pruning_slot: Option<Box<EncodedPredicateSlot>>,
    row_filter_slots: Vec<BatchPredicateSlot>,
}

impl ActiveWorkerRuntimeFilters {
    pub(in crate::datafusion) fn runtime_predicate(
        &self,
    ) -> *const TableScanRuntimePredicate {
        self.pruning_slot
            .as_deref()
            .map_or(ptr::null(), EncodedPredicateSlot::as_ptr)
    }

    pub(in crate::datafusion) fn collect_row_filter_abis(
        &self,
    ) -> Vec<TableScanRowFilter<'_>> {
        self.row_filter_slots
            .iter()
            .map(BatchPredicateSlot::abi_descriptor)
            .collect()
    }

    pub(in crate::datafusion) fn refresh(&mut self) -> Result<BatchFilterRefresh> {
        match &mut self.batch {
            Some(batch) => batch.refresh(),
            None => Ok(BatchFilterRefresh::Retain),
        }
    }

    pub(in crate::datafusion) fn apply(
        &self,
        batch: RecordBatch,
    ) -> Result<RecordBatch> {
        match &self.batch {
            Some(filters) => filters.apply(batch),
            None => Ok(batch),
        }
    }

    pub(in crate::datafusion) fn has_batch_filter(&self) -> bool {
        self.batch
            .as_ref()
            .is_some_and(|filters| !filters.is_empty())
    }
}

/// Outcome of refreshing watched dynamic filters before reading the next batch.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::datafusion) enum BatchFilterRefresh {
    /// Continue reading and filtering batches.
    Retain,
    /// An evolving filter resolved to constant `false`/`null`: stop the scan.
    Empty,
}

/// Arrow `RecordBatch` evaluator for active scan runtime filters.
///
/// Completed filters are snapshotted once; incomplete filters refresh their
/// snapshot only when their generation advances.
struct ActiveBatchRuntimeFilters {
    fixed_residual: Option<Arc<dyn PhysicalExpr>>,
    evolving: Vec<EvolvingFilter>,
    current_evolving: Option<Arc<dyn PhysicalExpr>>,
    batch_predicate: Option<Arc<dyn PhysicalExpr>>,
}

impl ActiveBatchRuntimeFilters {
    fn new(
        fixed_residual: Option<Arc<dyn PhysicalExpr>>,
        evolving: Vec<EvolvingFilter>,
    ) -> Result<Self> {
        let fixed_residual = fixed_residual.filter(|predicate| {
            PredicateTruth::of(predicate) != PredicateTruth::AlwaysTrue
        });
        let mut active = Self {
            fixed_residual,
            evolving,
            current_evolving: None,
            batch_predicate: None,
        };
        let _ = active.refresh_internal(true)?;
        Ok(active)
    }

    /// Refresh watched dynamic filters, reporting whether the scan remains live
    /// or became unsatisfiable (`Empty`).
    fn refresh(&mut self) -> Result<BatchFilterRefresh> {
        self.refresh_internal(false)
    }

    fn refresh_changed(&mut self) -> Result<bool> {
        let (changed, empty) = self.refresh_evolving(false)?;
        if changed {
            self.rebuild_batch_predicate(empty);
        }
        Ok(changed)
    }

    fn refresh_internal(&mut self, force: bool) -> Result<BatchFilterRefresh> {
        let (changed, empty) = self.refresh_evolving(force)?;
        if empty {
            self.rebuild_batch_predicate(true);
            return Ok(BatchFilterRefresh::Empty);
        }
        if changed || force {
            self.rebuild_batch_predicate(false);
        }
        Ok(BatchFilterRefresh::Retain)
    }

    fn apply(&self, batch: RecordBatch) -> Result<RecordBatch> {
        match &self.batch_predicate {
            Some(predicate) => batch_filter(&batch, predicate),
            None => Ok(batch),
        }
    }

    fn is_empty(&self) -> bool {
        self.batch_predicate.is_none()
    }

    fn current_evolving(&self) -> Option<&Arc<dyn PhysicalExpr>> {
        self.current_evolving.as_ref()
    }

    fn has_evolving(&self) -> bool {
        !self.evolving.is_empty()
    }

    fn refresh_evolving(&mut self, force: bool) -> Result<(bool, bool)> {
        if self.evolving.is_empty() {
            return Ok((false, false));
        }
        let changed = self
            .evolving
            .iter_mut()
            .fold(force, |changed, filter| filter.tracker.changed() || changed);
        if !changed {
            let empty = self.current_evolving.as_ref().is_some_and(|expr| {
                PredicateTruth::of(expr) == PredicateTruth::AlwaysFalse
            });
            return Ok((false, empty));
        }
        let mut active_snapshots = Vec::with_capacity(self.evolving.len());
        for filter in &self.evolving {
            let snapshot = filter
                .expression
                .snapshot()?
                .unwrap_or_else(|| Arc::clone(&filter.expression));
            match PredicateTruth::of(&snapshot) {
                PredicateTruth::AlwaysFalse => {
                    self.current_evolving = Some(snapshot);
                    return Ok((true, true));
                }
                PredicateTruth::AlwaysTrue => {}
                PredicateTruth::Dynamic => active_snapshots.push(snapshot),
            }
        }
        self.current_evolving = conjunction_opt(active_snapshots);
        Ok((true, false))
    }

    fn rebuild_batch_predicate(&mut self, force_false: bool) {
        if force_false {
            self.batch_predicate =
                Some(Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))));
            return;
        }
        self.batch_predicate = conjunction_opt(
            self.fixed_residual
                .iter()
                .chain(self.current_evolving.iter())
                .cloned(),
        );
    }
}

struct EncodedPredicateSlot {
    abi: TableScanRuntimePredicate,
    encoded: Vec<u8>,
}

// SAFETY: any non-null payload pointer targets this value's owned `Vec`
// allocation and is dereferenced only by the serialized provider callback
// while the owner is live.
unsafe impl Send for EncodedPredicateSlot {}

impl EncodedPredicateSlot {
    fn empty() -> Self {
        Self {
            abi: TableScanRuntimePredicate::clear(0),
            encoded: Vec::new(),
        }
    }

    fn replace(&mut self, generation: u64, predicate: &RuntimePruningPredicate<'_>) {
        predicate.encode_into(&mut self.encoded);
        self.abi = TableScanRuntimePredicate::replacement(generation, &self.encoded);
    }

    fn clear(&mut self, generation: u64) {
        self.encoded.clear();
        self.abi = TableScanRuntimePredicate::clear(generation);
    }

    const fn as_ptr(&self) -> *const TableScanRuntimePredicate {
        ptr::from_ref(&self.abi)
    }
}

pub(super) struct ActiveRuntimeFilters {
    batch: ActiveBatchRuntimeFilters,
    provider_fixed: Option<NegotiatedTableScanPredicate>,
    provider_evolving: Option<Box<EncodedPredicateSlot>>,
    row_filter_slots: Vec<BatchPredicateSlot>,
    known_empty: bool,
    source_position_by_output: Box<[usize]>,
    output_schema: SchemaRef,
    provider_generation: u64,
}

impl ActiveRuntimeFilters {
    fn new(
        fixed: Vec<(Arc<dyn PhysicalExpr>, bool)>,
        evolving: Vec<EvolvingFilter>,
        source_position_by_output: &[usize],
        output_schema: SchemaRef,
        bound: &BoundTableScanHandle,
        counters: Option<RowFilterCounters>,
    ) -> Result<Self> {
        let FixedPruningPlan::Planned {
            entries,
            pruning_outcome: provider_fixed,
        } = plan_fixed_filters(
            fixed,
            source_position_by_output,
            output_schema.as_ref(),
            |combined| {
                bound
                    .negotiate_predicate(combined)
                    .map_err(|error| DataFusionError::External(Box::new(error)))
            },
        )?
        else {
            let batch = ActiveBatchRuntimeFilters::new(None, Vec::new())?;
            return Ok(Self {
                batch,
                provider_fixed: None,
                provider_evolving: None,
                row_filter_slots: Vec::new(),
                known_empty: true,
                source_position_by_output: source_position_by_output.into(),
                output_schema,
                provider_generation: 0,
            });
        };

        let support = provider_fixed
            .as_ref()
            .map(NegotiatedTableScanPredicate::support);
        let CompiledResiduals {
            row_filter_slots,
            unpushed_fixed,
        } = compile_residual_slots(
            entries,
            PruningAbsorption::Negotiated(support),
            output_schema.as_ref(),
            &counters,
        )?;

        let has_evolving = !evolving.is_empty();
        let batch = ActiveBatchRuntimeFilters::new(
            conjunction_opt(unpushed_fixed),
            evolving,
        )?;
        let mut active = Self {
            batch,
            provider_fixed,
            provider_evolving: has_evolving
                .then(|| Box::new(EncodedPredicateSlot::empty())),
            row_filter_slots,
            known_empty: false,
            source_position_by_output: source_position_by_output.into(),
            output_schema,
            provider_generation: 0,
        };
        if active.batch.has_evolving() {
            active.sync_provider_evolving();
        }
        Ok(active)
    }

    pub(super) const fn is_known_empty(&self) -> bool {
        self.known_empty
    }

    pub(super) fn collect_row_filter_abis(&self) -> Vec<TableScanRowFilter<'_>> {
        self.row_filter_slots
            .iter()
            .map(BatchPredicateSlot::abi_descriptor)
            .collect()
    }

    pub(super) fn fixed_provider_predicate(&self) -> Option<NonNull<c_void>> {
        self.provider_fixed
            .as_ref()
            .map(NegotiatedTableScanPredicate::handle)
    }

    pub(super) fn evolving_provider_predicate(
        &self,
    ) -> *const TableScanRuntimePredicate {
        self.provider_evolving
            .as_deref()
            .map_or(ptr::null(), EncodedPredicateSlot::as_ptr)
    }

    pub(super) fn refresh(&mut self) -> Result<()> {
        if self.batch.refresh_changed()? {
            self.sync_provider_evolving();
        }
        Ok(())
    }

    pub(super) fn apply(&self, batch: RecordBatch) -> Result<RecordBatch> {
        self.batch.apply(batch)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.batch.is_empty()
    }

    fn sync_provider_evolving(&mut self) {
        let compiler = PhysicalPredicateAdapter::new(
            &self.source_position_by_output,
            self.output_schema.as_ref(),
        );
        // A producer can temporarily publish no representable leaf. Clear the
        // provider predicate rather than retaining an older threshold, which
        // could exclude valid rows. Provider capability negotiation happens
        // again when the stream consumes a replacement generation.
        let provider = self
            .batch
            .current_evolving()
            .and_then(|expression| compiler.plan(expression).into_parts().0)
            .filter(|predicate| {
                !matches!(predicate, RuntimePruningPredicate::AlwaysTrue)
            });
        self.provider_generation += 1;
        let slot = self
            .provider_evolving
            .as_mut()
            .expect("evolving filters own a provider predicate slot");
        match provider.as_ref() {
            Some(predicate) => slot.replace(self.provider_generation, predicate),
            None => slot.clear(self.provider_generation),
        }
    }
}
