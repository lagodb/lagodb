use std::mem;
use std::ptr::NonNull;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use lagodb_core::diag::{PgReportError, SqlStateError};
use lagodb_core::expr::ExpressionCodecError;
use lagodb_core::expr::pushdown::{
    CostedConjunct, FilterPlanningContext, FilterPushdownPlanner,
    PredicateTranslation, PruningEstimate, RelationFilterEstimator,
};
use lagodb_core::handles::ExecutorHandle;
use lagodb_core::plan_data::{PlanDataError, PlanDataReader, PlanDataWriter};
use lagodb_core::query_contract::{ScanCost, ScanId};
use lagodb_core::runtime_api::{
    RuntimePredicateCodecError, RuntimePredicateUpdateAction,
    RuntimePruningPredicate, TableScanPlanningRequest, TableScanRoutes,
    TableScanRuntimePredicate, TableScanStreamRequest, TableScanTaskMetrics,
    TableScanTaskPlanningRequest,
};
use pgrx::pg_sys;
use pgrx::prelude::PgSqlErrorCode;

use super::row_filter::ScanRowFilter;

/// Projection requested from a provider table scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanProjection<'a> {
    RowCount,
    Columns(&'a [pg_sys::AttrNumber]),
}

/// Borrowed provider-facing view of one table-scan planning request.
pub struct ScanPlanningContext<'a> {
    request: &'a TableScanPlanningRequest<'a>,
    projection: ScanProjection<'a>,
    /// Provider-approved pruning conjuncts, each with the costing the
    /// provider gives it alone, and the provider's pruning units.
    pruning_conjuncts: Vec<CostedConjunct>,
    pruning_units: Option<f64>,
}

impl<'a> ScanPlanningContext<'a> {
    pub(super) fn new(request: &'a TableScanPlanningRequest<'a>) -> Self {
        // A nonempty projection lists planner-validated user attnos (>= 1).
        let attnos = request.projected_attnos.as_slice();
        let projection = if attnos.is_empty() {
            ScanProjection::RowCount
        } else {
            ScanProjection::Columns(attnos)
        };
        Self {
            request,
            projection,
            pruning_conjuncts: Vec::new(),
            pruning_units: None,
        }
    }

    /// Record the provider-approved pruning conjuncts and pruning units that
    /// [`Self::pruning`] and [`Self::layout_fraction`] estimate.
    ///
    /// # Safety
    ///
    /// Every conjunct is a planner-owned qual of this scan's relation that
    /// outlives this planning callback.
    pub(super) unsafe fn set_pruning_conjuncts(
        &mut self,
        conjuncts: Vec<CostedConjunct>,
        units: Option<f64>,
    ) {
        self.pruning_conjuncts = conjuncts;
        self.pruning_units = units;
    }

    /// Share of the relation the costed pruning conjuncts leave to scan,
    /// layout and statistics pruning together, computed on each call.
    /// [`PruningEstimate::NONE`] means that no pruning may reduce physical
    /// work.
    pub fn pruning(&self) -> PruningEstimate {
        self.filter_estimator()
            .pruning(self.pruning_conjuncts.iter().copied(), self.pruning_units)
    }

    /// Share of the relation the layout-pruned conjuncts alone leave to scan,
    /// for a relation whose statistics do not follow its physical order. It
    /// looks up no column correlation.
    pub fn layout_fraction(&self) -> f64 {
        self.filter_estimator()
            .layout_selectivity(self.pruning_conjuncts.iter().copied())
    }

    fn filter_estimator(&self) -> RelationFilterEstimator {
        // SAFETY: the request carries the live planner state that owns this
        // scan's range-table entry, and `set_pruning_conjuncts` admits only
        // its planner-owned quals.
        unsafe {
            RelationFilterEstimator::new(
                self.request.root,
                self.request.range_table_index,
            )
        }
    }

    #[inline]
    pub const fn projection(&self) -> ScanProjection<'a> {
        self.projection
    }

    pub(crate) const fn predicate_expression(&self) -> Option<*mut pg_sys::Node> {
        if self.request.predicate_expression.is_null() {
            None
        } else {
            Some(self.request.predicate_expression)
        }
    }

    #[inline]
    pub const fn range_table_index(&self) -> pg_sys::Index {
        self.request.range_table_index
    }

    #[inline]
    pub const fn check_as_user_id(&self) -> pg_sys::Oid {
        self.request.check_as_user_id
    }

    #[inline]
    pub fn effective_user_id(&self) -> pg_sys::Oid {
        let check_as_user_id = self.check_as_user_id();
        if check_as_user_id == pg_sys::InvalidOid {
            // SAFETY: planning callbacks run in a PostgreSQL backend with an
            // established effective user.
            unsafe { pg_sys::GetUserId() }
        } else {
            check_as_user_id
        }
    }

    #[inline]
    pub fn scan(&self) -> ScanId {
        ScanId::from_index(self.request.scan_index)
    }

    #[inline]
    pub fn relation_oid(&self) -> pg_sys::Oid {
        // SAFETY: request borrows PostgreSQL's live RangeTblEntry.
        unsafe { (*self.request.range_table_entry).relid }
    }

    #[inline]
    pub fn relation_kind(&self) -> u8 {
        // SAFETY: request borrows PostgreSQL's live RangeTblEntry.
        unsafe { (*self.request.range_table_entry).relkind as u8 }
    }

    #[inline]
    pub fn relation_rows(&self) -> f64 {
        // SAFETY: relation is the live RelOptInfo supplied for this callback.
        unsafe { (*self.request.relation).tuples }
    }

    #[inline]
    pub fn relation_physical_bytes(&self) -> f64 {
        // SAFETY: same live RelOptInfo invariant as relation_rows.
        let pages = unsafe { (*self.request.relation).pages } as f64;
        pages * pg_sys::BLCKSZ as f64
    }

    /// Live PostgreSQL relation-planning state for this synchronous callback.
    #[inline]
    pub fn relation(&self) -> &pg_sys::RelOptInfo {
        // SAFETY: the request borrows the live relation supplied by the
        // PostgreSQL planning hook for the duration of this callback.
        unsafe { &*self.request.relation }
    }
}

/// Provider-owned scan plan, projected output schema, and physical cost facts.
/// The schema follows the requested attribute order and uses the same mapping
/// as `bound_schema`; producing it must not bind a scan or plan file tasks.
pub struct PlannedScan<P> {
    plan: P,
    cost: ScanCost,
    schema: SchemaRef,
}

impl<P> PlannedScan<P> {
    #[inline]
    #[must_use]
    pub const fn new(plan: P, cost: ScanCost, schema: SchemaRef) -> Self {
        Self { plan, cost, schema }
    }

    #[inline]
    pub fn into_parts(self) -> (P, ScanCost, SchemaRef) {
        (self.plan, self.cost, self.schema)
    }
}

/// Provider decision for one relation scan.
pub enum ScanSupport<T> {
    Unsupported,
    Planned(T),
}

/// Run-local provider task plan and the facts derived from that exact task set.
pub struct PlannedScanTasks<P> {
    plan: P,
    metrics: TableScanTaskMetrics,
    exact_rows: Option<u64>,
}

/// Owned inputs for one run-local physical task-planning call.
pub struct ScanTaskPlanningOptions {
    projection: Box<[usize]>,
    request_exact_rows: bool,
}

impl ScanTaskPlanningOptions {
    pub(super) fn from_request(request: &TableScanTaskPlanningRequest<'_>) -> Self {
        Self {
            projection: request.projected_columns.as_slice().into(),
            request_exact_rows: request.request_exact_rows != 0,
        }
    }

    #[inline]
    pub fn projection(&self) -> &[usize] {
        &self.projection
    }

    /// Whether the caller needs exact output cardinality. A provider may still
    /// return no statistics when it cannot prove the count from its tasks.
    #[inline]
    pub const fn requests_exact_rows(&self) -> bool {
        self.request_exact_rows
    }
}

impl<P> PlannedScanTasks<P> {
    #[inline]
    #[must_use]
    pub const fn new(plan: P, metrics: TableScanTaskMetrics) -> Self {
        Self {
            plan,
            metrics,
            exact_rows: None,
        }
    }

    /// Exact output cardinality, including the effects of predicates and deletes.
    /// Providers must leave this unavailable when file metrics cannot prove it.
    #[must_use]
    pub const fn with_exact_rows(mut self, exact_rows: Option<u64>) -> Self {
        self.exact_rows = exact_rows;
        self
    }

    #[inline]
    pub fn into_parts(self) -> (P, TableScanTaskMetrics, Option<u64>) {
        (self.plan, self.metrics, self.exact_rows)
    }
}

/// Immutable batch shape for opening a run-local stream.
pub struct ScanStreamOptions {
    maximum_batch_rows: u64,
    evolving_predicate: Option<EvolvingPredicate>,
    row_filters: Vec<ScanRowFilter>,
}

impl ScanStreamOptions {
    pub(super) fn try_from_request(
        request: &TableScanStreamRequest<'_>,
    ) -> Result<Self, PgReportError> {
        if request.maximum_batch_rows == 0 {
            return Err(PgReportError::from_message(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                "table scan received invalid stream limits",
            ));
        }
        // SAFETY: `request.row_filters` is borrowed for this synchronous
        // `open_stream` call; each entry's `context` stays live until the
        // returned stream's Arrow release callback returns.
        let row_filters =
            unsafe { ScanRowFilter::import_all(request.row_filters.as_slice()) }?;
        Ok(Self {
            maximum_batch_rows: request.maximum_batch_rows,
            // SAFETY: the request's evolving slot follows the stream-lifetime
            // contract of `TableScanStreamRequest::evolving_predicate`.
            evolving_predicate: unsafe {
                EvolvingPredicate::from_request(request.evolving_predicate)
            },
            row_filters,
        })
    }

    #[inline]
    pub const fn maximum_batch_rows(&self) -> u64 {
        self.maximum_batch_rows
    }

    /// Take the engine's evolving predicate slot once during stream
    /// initialization; `None` when every runtime filter was complete at open.
    #[inline]
    pub fn take_evolving_predicate(&mut self) -> Option<EvolvingPredicate> {
        self.evolving_predicate.take()
    }

    /// Take ownership of the imported stream-lifetime row filters once during
    /// stream initialization.
    #[inline]
    pub fn take_row_filters(&mut self) -> Vec<ScanRowFilter> {
        mem::take(&mut self.row_filters)
    }
}

/// Provider-facing handle to the engine-owned evolving predicate slot of one
/// serial or worker stream.
///
/// The engine publishes a new generation only between serialized Arrow
/// `get_next` calls, so a provider reads it at its own task boundaries. The
/// engine evaluates every evolving filter on each batch itself: a provider
/// uses the predicate to skip data it can prove holds no matching row, and
/// need not remove the rows of the data it reads.
///
/// Intentionally neither `Clone`, `Send`, nor `Sync`, like
/// [`ScanRowFilter`](super::ScanRowFilter): the handle carries a non-owning
/// pointer valid only on the owning PostgreSQL backend thread, from the
/// synchronous `open_stream` call that received it until the returned Arrow C
/// Stream's `release` callback completes. Trusted provider
/// adapters own the `unsafe` proof when binding it into a stream-scoped reader
/// and calling [`Self::update`].
pub struct EvolvingPredicate {
    slot: NonNull<TableScanRuntimePredicate>,
}

impl EvolvingPredicate {
    /// # Safety
    ///
    /// A non-null `slot` must stay live, at a stable address, until the
    /// Arrow release callback of the stream opened with it returns.
    pub(super) unsafe fn from_request(
        slot: *const TableScanRuntimePredicate,
    ) -> Option<Self> {
        NonNull::new(slot.cast_mut()).map(|slot| Self { slot })
    }

    /// Read a new predicate snapshot at a provider task boundary.
    /// `last_generation` is the most recently consumed generation; unchanged
    /// state returns `None` without decoding or allocation.
    ///
    /// # Safety
    ///
    /// Call only on the owning PostgreSQL backend thread, during the
    /// synchronous `open_stream` call that received this slot or a callback
    /// of the Arrow C Stream it returned, before that stream's `release`
    /// callback returns.
    pub unsafe fn update(
        &self,
        last_generation: u64,
    ) -> Result<Option<RuntimePredicateUpdate>, RuntimePredicateCodecError> {
        // SAFETY: the caller is inside the stream's synchronous open or one of
        // its serialized callbacks, so the engine-owned slot is live and not
        // being replaced.
        let slot = unsafe { *self.slot.as_ptr() };
        if slot.generation == last_generation {
            return Ok(None);
        }
        let update = match slot
            .action()
            .ok_or(RuntimePredicateCodecError::UnknownUpdateAction)?
        {
            RuntimePredicateUpdateAction::Replace => {
                RuntimePredicateUpdate::Replace {
                    generation: slot.generation,
                    // SAFETY: the engine replaces the payload only between the
                    // provider's reads, so the bytes stay live for this read;
                    // the decoded predicate owns its data.
                    predicate: unsafe { slot.decode_replacement() }?,
                }
            }
            RuntimePredicateUpdateAction::Clear => {
                if !slot.data.is_null() || slot.data_len != 0 {
                    return Err(RuntimePredicateCodecError::InvalidClearPayload);
                }
                RuntimePredicateUpdate::Clear {
                    generation: slot.generation,
                }
            }
        };
        Ok(Some(update))
    }
}

/// One newly observed provider-neutral predicate generation.
pub enum RuntimePredicateUpdate {
    /// Replace the previously consumed evolving predicate.
    Replace {
        generation: u64,
        predicate: RuntimePruningPredicate<'static>,
    },
    /// Remove the previously consumed evolving predicate.
    Clear { generation: u64 },
}

impl RuntimePredicateUpdate {
    #[inline]
    pub const fn generation(&self) -> u64 {
        match self {
            Self::Replace { generation, .. } | Self::Clear { generation } => {
                *generation
            }
        }
    }
}

/// Run-local provider stream consumed by the Arrow C Stream exporter.
pub trait TableScanStream: Send + 'static {
    type Error: SqlStateError;

    fn schema(&self) -> SchemaRef;

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, Self::Error>;
}

/// Format-specific table-scan lifecycle implemented inside a provider DSO.
///
/// A bound scan is statement-owned and released exactly once after every
/// run-local task plan and stream has been dropped. It must not retain borrowed
/// PostgreSQL executor pointers, and its destructor must not panic. The
/// `Send + Sync` bounds satisfy DataFusion's plan traits; the query engine
/// still polls and drops these values only on the owning backend thread.
pub trait TableScanProvider: Send + Sync + 'static {
    /// PostgreSQL storage objects routed to this callback implementation.
    const ROUTES: TableScanRoutes;

    type FilterPlanner: FilterPushdownPlanner;
    type Predicate: 'static;
    type ScanPlan: 'static;
    type BoundScan: Send + Sync + 'static;
    type PlannedTasks: Send + Sync + 'static;
    type Stream: TableScanStream<Error = Self::Error>;
    type Error: SqlStateError
        + From<PlanDataError>
        + From<ExpressionCodecError>
        + From<RuntimePredicateCodecError>;

    /// Return whether this provider owns the supplied valid foreign server.
    /// The runtime calls this only during foreign-table path planning and only
    /// for providers that advertise a foreign-data-wrapper route. The server
    /// may belong to a different provider.
    fn owns_foreign_server(&self, _server_oid: pg_sys::Oid) -> bool {
        false
    }

    /// Construct the relation-scoped predicate planner for this table-scan
    /// planning attempt.
    fn begin_filter_planning(
        &self,
        scan: &ScanPlanningContext<'_>,
        context: &FilterPlanningContext,
    ) -> Result<Self::FilterPlanner, Self::Error>;

    /// Plan the requested source projection and expose its Arrow representation.
    /// The query engine owns expression admission against that schema; storage
    /// predicate negotiation remains independent of exact query execution.
    fn plan_scan(
        &self,
        context: &ScanPlanningContext<'_>,
    ) -> Result<ScanSupport<PlannedScan<Self::ScanPlan>>, Self::Error>;

    /// Encode the plan as self-contained plan data. PostgreSQL never walks it
    /// after PlanCustomPath (replace_nestloop_params, set_plan_references and
    /// finalize_plan visit only custom_exprs and custom_scan_tlist), so it must
    /// not embed expression nodes such as `Var` or `Param`.
    fn encode_scan_plan(
        &self,
        plan: &Self::ScanPlan,
        writer: &mut PlanDataWriter,
    ) -> Result<(), Self::Error>;

    fn decode_scan_plan(
        &self,
        reader: &mut PlanDataReader<'_>,
    ) -> Result<Self::ScanPlan, Self::Error>;

    /// Bind the complete source identity, schema and data visibility for this
    /// execution. Later task planning and rescans reuse this source; physical
    /// plan preparation may be deferred without refreshing its read view.
    fn bind_scan(
        &self,
        plan: &Self::ScanPlan,
        executor: &ExecutorHandle<'_>,
    ) -> Result<Self::BoundScan, Self::Error>;

    /// Return the immutable Arrow schema established by binding without
    /// opening a run-local stream. Fields must correspond positionally to the
    /// statement projection. A run-local stream emits the exact subprojection
    /// requested through [`ScanTaskPlanningOptions::projection`]. This is a
    /// provider invariant; the query engine does not repeat
    /// PostgreSQL-to-Arrow type validation on the batch or row path.
    ///
    /// Values must also lie in the domain of each column's declared
    /// PostgreSQL type and typmod. In particular, a provider exposes a
    /// `character(n)` column only when every value is blank-padded to `n`
    /// characters, as PostgreSQL's assignment coercion stores it. The provider
    /// owns only this value domain: the query engine compares such values
    /// bytewise only where it separately proves a deterministic collation.
    fn bound_schema(&self, bound: &Self::BoundScan) -> SchemaRef;

    /// Negotiate a concrete static or dynamic predicate against the immutable
    /// statement-bound schema and snapshot. This is the sole provider
    /// capability policy used by support probing and final task planning, so
    /// the same predicate must negotiate to the same result for one bound
    /// scan: final planning relies on a predicate accepted at probing being
    /// accepted again, with the same support.
    fn negotiate_predicate(
        &self,
        bound: &Self::BoundScan,
        predicate: &RuntimePruningPredicate<'_>,
    ) -> Result<PredicateTranslation<Self::Predicate>, Self::Error>;

    /// Plan physical tasks separately from [`Self::bind_scan`], so binding a
    /// schema does not enumerate files. Metadata COUNT candidates request tasks
    /// before optimization; ordinary scans request them during physical source
    /// preparation or when opening their stream. Repeated requests with the
    /// same projection and predicates can reuse the bound source's task cache.
    fn plan_scan_tasks(
        &self,
        bound: &Self::BoundScan,
        options: &ScanTaskPlanningOptions,
        static_predicates: &[&Self::Predicate],
        runtime_predicate: Option<&Self::Predicate>,
    ) -> Result<PlannedScanTasks<Self::PlannedTasks>, Self::Error>;

    fn open_stream(
        &self,
        bound: &Self::BoundScan,
        planned: &Self::PlannedTasks,
        options: ScanStreamOptions,
    ) -> Result<Self::Stream, Self::Error>;
}
