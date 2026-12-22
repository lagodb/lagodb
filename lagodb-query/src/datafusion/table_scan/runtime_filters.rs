//! Dynamic filters installed on one physical table-scan node.

use std::cell::Cell;
use std::collections::HashSet;
use std::ffi::c_void;
use std::ptr::{self, NonNull};
use std::rc::Rc;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryPool;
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
use super::build_keys::{BuildKeys, PublishedBuildKeys};
use super::key_filter::KeyRangeFilter;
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
    /// - evolving filters remain in [`ActiveBatchRuntimeFilters`], and their
    ///   provider-representable part is republished to the worker stream as
    ///   it evolves, as in [`ActiveRuntimeFilters`].
    pub(in crate::datafusion) fn activate_worker(
        &self,
        output_schema: &SchemaRef,
        context: &TaskContext,
        counters: Option<RowFilterCounters>,
    ) -> Result<WorkerFilterActivation> {
        let build_keys = PublishedBuildKeys::of(context)?;
        let ClassifiedFilters { fixed, evolving } = self.classify(&build_keys)?;
        let identity_positions: Vec<usize> =
            (0..output_schema.fields().len()).collect();
        let FixedPruningPlan::Planned {
            entries,
            pruning_outcome: open_predicate,
        } = plan_fixed_filters(
            fixed,
            &identity_positions,
            output_schema.as_ref(),
            |combined| Ok(Some(combined.encode())),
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
            context.memory_pool(),
            &counters,
        )?;

        let batch = ActiveBatchRuntimeFilters::new(
            conjunction_opt(unpushed_fixed),
            evolving,
            &identity_positions,
            output_schema,
        )?;
        if batch.is_unsatisfiable() {
            return Ok(WorkerFilterActivation::Empty);
        }
        Ok(WorkerFilterActivation::Active {
            filters: ActiveWorkerRuntimeFilters {
                batch,
                row_filter_slots,
            },
            open_predicate,
        })
    }

    /// Classify each filter at the first scan poll and negotiate provider
    /// pruning predicates alongside late-materialization row filters and
    /// evolving Arrow batch evaluation.
    pub(super) fn activate(
        &self,
        source_position_by_output: &[usize],
        output_schema: SchemaRef,
        bound: &BoundTableScanHandle,
        context: &TaskContext,
        counters: Option<RowFilterCounters>,
    ) -> Result<ActiveRuntimeFilters> {
        let build_keys = PublishedBuildKeys::of(context)?;
        let ClassifiedFilters { fixed, evolving } = self.classify(&build_keys)?;
        ActiveRuntimeFilters::new(
            fixed,
            evolving,
            source_position_by_output,
            output_schema,
            bound,
            context.memory_pool(),
            counters,
        )
    }

    fn classify(&self, build_keys: &PublishedBuildKeys) -> Result<ClassifiedFilters> {
        let mut fixed = Vec::new();
        let mut evolving = Vec::new();
        for entry in &self.filters {
            let filter = &entry.expression;
            let keep_post = entry.keep_post_filter;
            match DynamicFilterTracking::classify(filter) {
                DynamicFilterTracking::AllComplete => {
                    fixed.push(FixedFilter {
                        expr: filter
                            .snapshot()?
                            .unwrap_or_else(|| Arc::clone(filter)),
                        keep_post,
                        build_keys: filter
                            .expression_id()
                            .and_then(|id| build_keys.get(id)),
                    });
                }
                DynamicFilterTracking::Watching(tracker) => {
                    evolving.push(EvolvingFilter {
                        expression: Arc::clone(filter),
                        tracker,
                    });
                }
                DynamicFilterTracking::Static => {
                    fixed.push(FixedFilter {
                        expr: Arc::clone(filter),
                        keep_post,
                        build_keys: None,
                    });
                }
            }
        }
        Ok(ClassifiedFilters { fixed, evolving })
    }
}

/// A filter that no longer changes.
struct FixedFilter {
    expr: Arc<dyn PhysicalExpr>,
    keep_post: bool,
    /// The build keys of the join that produced the filter, if it published
    /// them.
    build_keys: Option<Arc<BuildKeys>>,
}

struct ClassifiedFilters {
    fixed: Vec<FixedFilter>,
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
    build_keys: Option<Arc<BuildKeys>>,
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
    fixed: Vec<FixedFilter>,
    source_position_by_output: &[usize],
    output_schema: &Schema,
    consume_pruning: F,
) -> Result<FixedPruningPlan<T>>
where
    F: FnOnce(&RuntimePruningPredicate<'_>) -> Result<Option<T>>,
{
    let mut live = Vec::with_capacity(fixed.len());
    for filter in fixed {
        match PredicateTruth::of(&filter.expr) {
            PredicateTruth::AlwaysFalse => return Ok(FixedPruningPlan::Empty),
            PredicateTruth::AlwaysTrue => continue,
            PredicateTruth::Dynamic => live.push(filter),
        }
    }

    let compiler =
        PhysicalPredicateAdapter::new(source_position_by_output, output_schema);
    let mut pruning_parts = Vec::new();
    let mut entries = Vec::with_capacity(live.len());

    for filter in &live {
        let mut conjuncts = Vec::new();
        for conjunct in split_conjunction(&filter.expr) {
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
            keep_post: filter.keep_post,
            build_keys: filter.build_keys.clone(),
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
    memory_pool: &Arc<dyn MemoryPool>,
    counters: &Option<RowFilterCounters>,
) -> Result<CompiledResiduals> {
    let absorbs_bounds = absorption.absorbs_represented_bounds();
    let mut row_filter_slots = Vec::new();
    let mut unpushed_fixed = Vec::new();
    for entry in entries {
        for conjunct in &entry.conjuncts {
            // Column-literal bounds stay cheap engine-side comparisons; only
            // other conjuncts the provider cannot express cross the provider
            // row-filter callback.
            match conjunct.route {
                ConjunctRoute::ProviderBound => {
                    if !absorbs_bounds {
                        unpushed_fixed.push(Arc::clone(&conjunct.expr));
                    }
                }
                ConjunctRoute::EngineBound => {
                    unpushed_fixed.push(Arc::clone(&conjunct.expr));
                }
                ConjunctRoute::RowFilter => match BatchPredicateSlot::try_new(
                    &conjunct.expr,
                    output_schema,
                    KeyRangeFilter::of_conjunct(
                        &conjunct.expr,
                        entry.conjuncts.iter().map(|conjunct| &conjunct.expr),
                        entry.build_keys.as_ref(),
                        memory_pool,
                        counters.as_ref(),
                    ),
                    entry.keep_post,
                    counters.clone(),
                )? {
                    Some(slot) => row_filter_slots.push(slot),
                    None => unpushed_fixed.push(Arc::clone(&conjunct.expr)),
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
    /// A completed filter, or the first snapshot of an evolving one, resolved
    /// to constant `false`/`null`: skip opening the worker stream altogether.
    Empty,
    /// Worker stream should open with the attached pruning predicate,
    /// late-materialization row filters, and/or evolving batch filters.
    Active {
        /// Owned by the stream for its lifetime.
        filters: ActiveWorkerRuntimeFilters,
        /// The encoded predicate of the filters complete at open, which the
        /// provider decodes during `open_stream`: kept only until that call
        /// returns.
        open_predicate: Option<Vec<u8>>,
    },
}

/// Active worker-local dynamic filter resources owned for the lifetime of one
/// `ParallelTableScanStream`.
pub(in crate::datafusion) struct ActiveWorkerRuntimeFilters {
    batch: ActiveBatchRuntimeFilters,
    row_filter_slots: Vec<BatchPredicateSlot>,
}

impl ActiveWorkerRuntimeFilters {
    pub(in crate::datafusion) fn evolving_predicate(
        &self,
    ) -> *const TableScanRuntimePredicate {
        self.batch.provider_predicate()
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
        self.batch.refresh()
    }

    pub(in crate::datafusion) fn apply(
        &self,
        batch: RecordBatch,
    ) -> Result<RecordBatch> {
        self.batch.apply(batch)
    }

    pub(in crate::datafusion) fn has_batch_predicate(&self) -> bool {
        self.batch.has_batch_predicate()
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

/// Arrow `RecordBatch` evaluator for active scan runtime filters, and the
/// owner of the provider's view of the evolving ones.
///
/// Completed filters are snapshotted once; incomplete filters refresh their
/// snapshot only when their generation advances, and each new satisfiable
/// snapshot is published to the provider at that point.
struct ActiveBatchRuntimeFilters {
    fixed_residual: Option<Arc<dyn PhysicalExpr>>,
    evolving: Vec<EvolvingFilter>,
    /// Whether the current evolving snapshot is constant `false`/`null`,
    /// which ends the scan.
    unsatisfiable: bool,
    /// Present exactly when `evolving` is non-empty.
    provider: Option<ProviderEvolvingPredicate>,
    batch_predicate: Option<Arc<dyn PhysicalExpr>>,
}

impl ActiveBatchRuntimeFilters {
    /// Snapshot the evolving filters and publish the first snapshot. The
    /// provider's predicate binds to the output columns through
    /// `source_position_by_output`.
    fn new(
        fixed_residual: Option<Arc<dyn PhysicalExpr>>,
        evolving: Vec<EvolvingFilter>,
        source_position_by_output: &[usize],
        output_schema: &SchemaRef,
    ) -> Result<Self> {
        let fixed_residual = fixed_residual.filter(|predicate| {
            PredicateTruth::of(predicate) != PredicateTruth::AlwaysTrue
        });
        let provider = (!evolving.is_empty()).then(|| {
            ProviderEvolvingPredicate::new(
                source_position_by_output.into(),
                Arc::clone(output_schema),
            )
        });
        let mut active = Self {
            fixed_residual,
            evolving,
            unsatisfiable: false,
            provider,
            batch_predicate: None,
        };
        active.update(true)?;
        Ok(active)
    }

    /// Refresh watched dynamic filters before reading the next batch,
    /// reporting whether the scan remains live.
    fn refresh(&mut self) -> Result<BatchFilterRefresh> {
        self.update(false)?;
        Ok(if self.unsatisfiable {
            BatchFilterRefresh::Empty
        } else {
            BatchFilterRefresh::Retain
        })
    }

    const fn is_unsatisfiable(&self) -> bool {
        self.unsatisfiable
    }

    fn apply(&self, batch: RecordBatch) -> Result<RecordBatch> {
        match &self.batch_predicate {
            Some(predicate) => batch_filter(&batch, predicate),
            None => Ok(batch),
        }
    }

    const fn has_batch_predicate(&self) -> bool {
        self.batch_predicate.is_some()
    }

    fn provider_predicate(&self) -> *const TableScanRuntimePredicate {
        self.provider
            .as_ref()
            .map_or(ptr::null(), ProviderEvolvingPredicate::as_ptr)
    }

    /// Take a new evolving snapshot when `force` or any generation advanced:
    /// an unsatisfiable one ends the scan, so neither the batch predicate nor
    /// the provider sees it; a satisfiable one rebuilds the batch predicate
    /// and is published.
    fn update(&mut self, force: bool) -> Result<()> {
        // Poll every tracker, so each records the generation it has seen.
        let changed = self
            .evolving
            .iter_mut()
            .fold(force, |changed, filter| filter.tracker.changed() || changed);
        if !changed {
            return Ok(());
        }
        let Some(snapshots) = self.snapshot_evolving()? else {
            self.unsatisfiable = true;
            return Ok(());
        };
        self.unsatisfiable = false;
        let current = conjunction_opt(snapshots);
        self.batch_predicate = conjunction_opt(
            self.fixed_residual.iter().chain(current.iter()).cloned(),
        );
        if let Some(provider) = &mut self.provider {
            provider.publish(current.as_ref());
        }
        Ok(())
    }

    /// The evolving snapshots that are not constant `true`; `None` when one
    /// is constant `false`/`null`.
    fn snapshot_evolving(&self) -> Result<Option<Vec<Arc<dyn PhysicalExpr>>>> {
        let mut active_snapshots = Vec::with_capacity(self.evolving.len());
        for filter in &self.evolving {
            let snapshot = filter
                .expression
                .snapshot()?
                .unwrap_or_else(|| Arc::clone(&filter.expression));
            match PredicateTruth::of(&snapshot) {
                PredicateTruth::AlwaysFalse => return Ok(None),
                PredicateTruth::AlwaysTrue => {}
                PredicateTruth::Dynamic => active_snapshots.push(snapshot),
            }
        }
        Ok(Some(active_snapshots))
    }
}

/// Engine side of a provider stream's evolving predicate: the record the
/// stream reads at its task boundaries, the payload it points at, the
/// generation last published, and the mapping that lowers a filter snapshot
/// onto the provider's columns.
///
/// The provider keeps the record's address and reads it again after each
/// replacement, until the stream is released, so the record sits alone in a
/// `Cell` behind an `Rc` that is never cloned: the pointer handed out carries
/// the cell's shared-mutable provenance, a replacement writes through the
/// cell rather than an exclusive borrow of the pointee, and moving the owner,
/// as the stream does once the provider stream is open, moves only the `Rc`
/// (moving a `Box` would assert unique access to the pointee). The payload
/// stays outside that allocation; each replacement points the record at the
/// payload it just encoded.
struct ProviderEvolvingPredicate {
    slot: Rc<Cell<TableScanRuntimePredicate>>,
    encoded: Vec<u8>,
    generation: u64,
    source_position_by_output: Box<[usize]>,
    output_schema: SchemaRef,
}

// SAFETY: the `Rc` is never cloned, so moving this value moves the only
// handle and no reference count is shared across threads; the record's
// payload pointer targets this value's own `encoded` allocation; and the
// provider dereferences the record only on the backend thread, during the
// synchronous open of the stream that owns this value and its serialized
// Arrow callbacks.
unsafe impl Send for ProviderEvolvingPredicate {}

impl ProviderEvolvingPredicate {
    fn new(
        source_position_by_output: Box<[usize]>,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            slot: Rc::new(Cell::new(TableScanRuntimePredicate::clear(0))),
            encoded: Vec::new(),
            generation: 0,
            source_position_by_output,
            output_schema,
        }
    }

    /// Publish the provider-representable part of the current evolving
    /// snapshot as a new generation. Called at activation, before the
    /// provider stream opens, and then only between two serialized Arrow
    /// `get_next` calls, so the provider never reads the record or its
    /// payload while they change.
    fn publish(&mut self, current: Option<&Arc<dyn PhysicalExpr>>) {
        let compiler = PhysicalPredicateAdapter::new(
            &self.source_position_by_output,
            self.output_schema.as_ref(),
        );
        // A producer can temporarily publish no representable leaf. Clear the
        // provider predicate rather than retaining an older threshold, which
        // could exclude valid rows. Provider capability negotiation happens
        // again when the stream consumes a replacement generation.
        let provider = current
            .and_then(|expression| compiler.plan(expression).into_parts().0)
            .filter(|predicate| {
                !matches!(predicate, RuntimePruningPredicate::AlwaysTrue)
            });
        self.generation += 1;
        let record = match provider.as_ref() {
            Some(predicate) => {
                predicate.encode_into(&mut self.encoded);
                TableScanRuntimePredicate::replacement(self.generation, &self.encoded)
            }
            None => {
                self.encoded.clear();
                TableScanRuntimePredicate::clear(self.generation)
            }
        };
        self.slot.set(record);
    }

    fn as_ptr(&self) -> *const TableScanRuntimePredicate {
        self.slot.as_ptr().cast_const()
    }
}

pub(super) struct ActiveRuntimeFilters {
    batch: ActiveBatchRuntimeFilters,
    provider_fixed: Option<NegotiatedTableScanPredicate>,
    row_filter_slots: Vec<BatchPredicateSlot>,
    known_empty: bool,
}

impl ActiveRuntimeFilters {
    fn new(
        fixed: Vec<FixedFilter>,
        evolving: Vec<EvolvingFilter>,
        source_position_by_output: &[usize],
        output_schema: SchemaRef,
        bound: &BoundTableScanHandle,
        memory_pool: &Arc<dyn MemoryPool>,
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
            let batch = ActiveBatchRuntimeFilters::new(
                None,
                Vec::new(),
                source_position_by_output,
                &output_schema,
            )?;
            return Ok(Self {
                batch,
                provider_fixed: None,
                row_filter_slots: Vec::new(),
                known_empty: true,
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
            memory_pool,
            &counters,
        )?;

        let batch = ActiveBatchRuntimeFilters::new(
            conjunction_opt(unpushed_fixed),
            evolving,
            source_position_by_output,
            &output_schema,
        )?;
        // An evolving filter already unsatisfiable at open empties the scan
        // as a fixed one does.
        let known_empty = batch.is_unsatisfiable();
        Ok(Self {
            batch,
            provider_fixed,
            row_filter_slots,
            known_empty,
        })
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
        self.batch.provider_predicate()
    }

    pub(super) fn refresh(&mut self) -> Result<BatchFilterRefresh> {
        self.batch.refresh()
    }

    pub(super) fn apply(&self, batch: RecordBatch) -> Result<RecordBatch> {
        self.batch.apply(batch)
    }

    pub(super) const fn has_batch_predicate(&self) -> bool {
        self.batch.has_batch_predicate()
    }
}
