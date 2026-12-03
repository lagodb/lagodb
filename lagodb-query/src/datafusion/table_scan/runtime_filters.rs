//! Dynamic filters installed on one physical table-scan node.

use std::ffi::c_void;
use std::ptr::{self, NonNull};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, DynamicFilterPhysicalExpr, Literal,
};
use datafusion::physical_expr::{
    DynamicFilterTracker, DynamicFilterTracking, PhysicalExpr, conjunction_opt,
};
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, PushedDown,
};
use lagodb_core::runtime_api::{
    PredicateSupport, RuntimePruningPredicate, TableScanRuntimePredicate,
};

use super::predicate::PhysicalPredicateAdapter;
use crate::datafusion::scan_callbacks::{
    BoundTableScanHandle, NegotiatedTableScanPredicate,
};

/// Scan-local set of DataFusion runtime filters, deduplicated by logical
/// expression identity so repeated physical optimizer passes do not duplicate
/// work.
#[derive(Debug, Clone, Default)]
pub(in crate::datafusion) struct RuntimeFilterSet {
    filters: Box<[Arc<dyn PhysicalExpr>]>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
}

impl RuntimeFilterSet {
    pub(in crate::datafusion) fn from_expressions(
        expressions: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Self {
        let predicate = conjunction_opt(expressions.iter().cloned());
        Self {
            filters: expressions.into_boxed_slice(),
            predicate,
        }
    }

    pub(in crate::datafusion) fn expressions(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.filters
    }

    pub(in crate::datafusion) fn len(&self) -> usize {
        self.filters.len()
    }

    pub(in crate::datafusion) fn merge(
        &self,
        incoming: &[ChildFilterPushdownResult],
    ) -> (Self, Vec<PushedDown>, bool) {
        let mut filters = self.filters.to_vec();
        let mut results = Vec::with_capacity(incoming.len());
        let mut changed = false;
        for filter in incoming {
            if filter.filter.is::<DynamicFilterPhysicalExpr>() {
                let expression = &filter.filter;
                let id = expression.expression_id();
                match filters
                    .iter_mut()
                    .find(|current| current.expression_id() == id)
                {
                    Some(current) if !Arc::ptr_eq(current, expression) => {
                        *current = Arc::clone(expression);
                        changed = true;
                    }
                    Some(_) => {}
                    None => {
                        filters.push(Arc::clone(expression));
                        changed = true;
                    }
                }
                results.push(PushedDown::Yes);
            } else {
                results.push(filter.any());
            }
        }
        (Self::from_expressions(filters), results, changed)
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

    /// Activate pure Arrow `RecordBatch` evaluation at the first scan poll,
    /// used by worker-local parallel scans that hold no statement-bound
    /// provider handle.
    pub(in crate::datafusion) fn activate_batch(
        &self,
    ) -> Result<BatchFilterActivation> {
        let ClassifiedFilters { fixed, evolving } = self.classify()?;
        let mut active_fixed = Vec::with_capacity(fixed.len());
        for filter in fixed {
            match PredicateTruth::of(&filter) {
                PredicateTruth::AlwaysFalse => {
                    return Ok(BatchFilterActivation::Empty);
                }
                PredicateTruth::AlwaysTrue => {}
                PredicateTruth::Dynamic => active_fixed.push(filter),
            }
        }
        if active_fixed.is_empty() && evolving.is_empty() {
            return Ok(BatchFilterActivation::PassThrough);
        }
        let mut active = ActiveBatchRuntimeFilters {
            fixed_residual: conjunction_opt(active_fixed),
            evolving,
            current_evolving: None,
            batch_predicate: None,
        };
        match active.refresh_internal(true)? {
            BatchFilterRefresh::Empty => Ok(BatchFilterActivation::Empty),
            BatchFilterRefresh::Retain => {
                Ok(BatchFilterActivation::Filtering(active))
            }
        }
    }

    /// Classify each filter at the first scan poll and negotiate provider
    /// pruning predicates alongside Arrow batch evaluation.
    pub(super) fn activate(
        &self,
        source_position_by_output: &[usize],
        output_schema: SchemaRef,
        bound: &BoundTableScanHandle,
    ) -> Result<ActiveRuntimeFilters> {
        let ClassifiedFilters { fixed, evolving } = self.classify()?;
        ActiveRuntimeFilters::new(
            fixed,
            evolving,
            source_position_by_output,
            output_schema,
            bound,
        )
    }

    fn classify(&self) -> Result<ClassifiedFilters> {
        let mut fixed = Vec::new();
        let mut evolving = Vec::new();
        for filter in &self.filters {
            match DynamicFilterTracking::classify(filter) {
                DynamicFilterTracking::AllComplete => {
                    fixed.push(
                        filter.snapshot()?.unwrap_or_else(|| Arc::clone(filter)),
                    );
                }
                DynamicFilterTracking::Watching(tracker) => {
                    evolving.push(EvolvingFilter {
                        expression: Arc::clone(filter),
                        tracker,
                    });
                }
                DynamicFilterTracking::Static => fixed.push(Arc::clone(filter)),
            }
        }
        Ok(ClassifiedFilters { fixed, evolving })
    }
}

struct ClassifiedFilters {
    fixed: Vec<Arc<dyn PhysicalExpr>>,
    evolving: Vec<EvolvingFilter>,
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

/// First-poll activation state for pure Arrow `RecordBatch` dynamic filtering.
pub(in crate::datafusion) enum BatchFilterActivation {
    /// A completed filter is already constant `false`/`null`: the scan produces
    /// zero rows without opening any data-file stream.
    Empty,
    /// No runtime filters are attached, or every filter completed as `true`.
    PassThrough,
    /// One or more fixed or evolving dynamic filters are active.
    Filtering(ActiveBatchRuntimeFilters),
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
pub(in crate::datafusion) struct ActiveBatchRuntimeFilters {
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
    pub(in crate::datafusion) fn refresh(&mut self) -> Result<BatchFilterRefresh> {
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

    pub(in crate::datafusion) fn apply(
        &self,
        batch: RecordBatch,
    ) -> Result<RecordBatch> {
        match &self.batch_predicate {
            Some(predicate) => batch_filter(&batch, predicate),
            None => Ok(batch),
        }
    }

    pub(in crate::datafusion) fn is_empty(&self) -> bool {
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
    source_position_by_output: Box<[usize]>,
    output_schema: SchemaRef,
    provider_generation: u64,
}

impl ActiveRuntimeFilters {
    fn new(
        fixed: Vec<Arc<dyn PhysicalExpr>>,
        evolving: Vec<EvolvingFilter>,
        source_position_by_output: &[usize],
        output_schema: SchemaRef,
        bound: &BoundTableScanHandle,
    ) -> Result<Self> {
        let fixed = conjunction_opt(fixed);
        let compiler = PhysicalPredicateAdapter::new(
            source_position_by_output,
            output_schema.as_ref(),
        );
        let (provider_fixed_ir, exact_residual) = fixed
            .as_ref()
            .map(|predicate| compiler.plan(predicate).into_parts())
            .unwrap_or((None, None));
        let provider_fixed = provider_fixed_ir
            .as_ref()
            .filter(|predicate| {
                !matches!(predicate, RuntimePruningPredicate::AlwaysTrue)
            })
            .map(|predicate| {
                bound
                    .negotiate_predicate(predicate)
                    .map_err(|error| DataFusionError::External(Box::new(error)))
            })
            .transpose()?
            .flatten();
        let support = provider_fixed
            .as_ref()
            .map(NegotiatedTableScanPredicate::support);
        let fixed_batch_residual =
            Self::fixed_residual(fixed.as_ref(), exact_residual, support);
        let has_evolving = !evolving.is_empty();
        let batch = ActiveBatchRuntimeFilters::new(fixed_batch_residual, evolving)?;
        let mut active = Self {
            batch,
            provider_fixed,
            provider_evolving: has_evolving
                .then(|| Box::new(EncodedPredicateSlot::empty())),
            source_position_by_output: source_position_by_output.into(),
            output_schema,
            provider_generation: 0,
        };
        if active.batch.has_evolving() {
            active.sync_provider_evolving();
        }
        Ok(active)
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

    fn fixed_residual(
        fixed: Option<&Arc<dyn PhysicalExpr>>,
        exact_residual: Option<Arc<dyn PhysicalExpr>>,
        support: Option<PredicateSupport>,
    ) -> Option<Arc<dyn PhysicalExpr>> {
        match support {
            Some(PredicateSupport::Exact) => exact_residual,
            Some(PredicateSupport::Conservative) | None => fixed.cloned(),
        }
    }
}
