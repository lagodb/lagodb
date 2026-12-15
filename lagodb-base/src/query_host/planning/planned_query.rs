//! Planner-owned query tree and provider scan inputs before path encoding.

use lagodb_core::query_contract::ScanId;
use lagodb_query::plan::QueryPlanData;
use pgrx::pg_sys;

use super::expression::ScopedRuntimeBinding;
use super::relation_plan::OutputCandidates;
use super::table_scan_filter::TableScanFilter;

pub(super) struct PlannedScanInput {
    pub(super) scan: ScanId,
    pub(super) root: *mut pg_sys::PlannerInfo,
    pub(super) input_rel: *mut pg_sys::RelOptInfo,
    pub(super) range_table_index: pg_sys::Index,
    pub(super) range_table_entry: *mut pg_sys::RangeTblEntry,
    pub(super) projected_columns: Vec<pg_sys::AttrNumber>,
    pub(super) table_scan_filter: Option<TableScanFilter>,
    pub(super) estimated_rows: f64,
}

/// One planned output of a query-offload CustomPath.
pub(super) struct PlannedOutput {
    /// The target the CustomPath declares, which PostgreSQL projects over
    /// its slots.
    pub(super) path_target: *mut pg_sys::PathTarget,
    pub(super) query: QueryPlanData,
    /// How many of the query's runtime values, the first ones, it reads.
    pub(super) runtime_values: usize,
    pub(super) scan_target_exprs: Vec<*mut pg_sys::Expr>,
    /// PostgreSQL's cost of projecting the path target over the scan slots,
    /// in PostgreSQL's own cost units. Zero when the engine computes every
    /// target expression.
    pub(super) postgres_projection_cost: pg_sys::QualCost,
    /// Whether PostgreSQL charges the expressions the query's output
    /// Project computes, which its estimate then leaves out.
    pub(super) projection_charged_by_postgres: bool,
    /// The sort pathkeys its rows satisfy; NIL when unordered.
    pub(super) pathkeys: *mut pg_sys::List,
}

pub(super) struct PlannedQuery {
    /// The planner scope the CustomPath belongs to. Nested scopes the tree
    /// imported are part of its Query. Planning-only; never encoded.
    pub(super) root: *mut pg_sys::PlannerInfo,
    /// Every runtime value an output reads, in RuntimeValueId order.
    pub(super) runtime_exprs: Vec<ScopedRuntimeBinding>,
    /// The outputs of the unordered path and of the path sorted by the
    /// level's ORDER BY, when its CustomPath feeds PostgreSQL's ORDERED
    /// stage and the engine orders every key, planned when installation
    /// tries them. At least one output is present.
    pub(super) outputs: OutputCandidates,
    pub(super) scans: Box<[PlannedScanInput]>,
    /// PostgreSQL's plan ids of the plans the query consumes, its absorbed
    /// CTEs, the HAVING scalar subqueries it joins and the SubPlans it lifts,
    /// dropped from PostgreSQL's plan with the path's CustomScan.
    pub(super) consumed_plans: Box<[i32]>,
    pub(super) postgres_init_plans: PostgresInitPlans,
    /// PostgreSQL's plan ids of every CTE and InitPlan whose query the
    /// engine computes, whose safety its parallel workers need.
    pub(super) computed_plans: Box<[i32]>,
}

/// The InitPlans PostgreSQL still computes for query levels the CustomScan
/// omits (`RelationTreePlanner::postgres_init_plans`). Their SubPlans join
/// the InitPlans of the CustomScan's own level, as `set_plan_references`
/// hands a removed level's InitPlans to the plan replacing it
/// (`clean_up_removed_plan_level`).
pub(super) struct PostgresInitPlans {
    pub(super) subplans: Box<[*mut pg_sys::SubPlan]>,
    /// The part of their cost the paths the CustomScan replaces already
    /// carried, charged as `SS_charge_for_initplans` charges a level's.
    pub(super) cost: pg_sys::Cost,
}

impl PlannedQuery {
    /// No target expression is left to PostgreSQL's projection.
    pub(super) const NO_POSTGRES_PROJECTION: pg_sys::QualCost = pg_sys::QualCost {
        startup: 0.0,
        per_tuple: 0.0,
    };
}
