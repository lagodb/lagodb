//! PostgreSQL CustomPath construction, inspection and pathlist operations.

#[cfg(feature = "pg18")]
use std::ffi::c_int;
use std::mem::size_of;
use std::ptr;

use lagodb_query::plan::PlanCost;
use pgrx::pg_sys;

use super::super::methods;

/// PostgreSQL path-ranking fields that changed together in PG18.
#[derive(Clone, Copy)]
struct PathRankingCost {
    plan: PlanCost,
    #[cfg(feature = "pg18")]
    disabled_nodes: c_int,
}

impl PathRankingCost {
    fn new(plan: PlanCost) -> Self {
        Self {
            plan,
            #[cfg(feature = "pg18")]
            disabled_nodes: 0,
        }
    }

    #[cfg(any(feature = "pg15", feature = "pg16", feature = "pg17"))]
    fn replacing(plan: PlanCost, _old_path: &pg_sys::Path) -> Self {
        Self { plan }
    }

    #[cfg(feature = "pg18")]
    fn replacing(plan: PlanCost, old_path: &pg_sys::Path) -> Self {
        Self {
            plan,
            disabled_nodes: old_path.disabled_nodes,
        }
    }

    fn apply(self, path: &mut pg_sys::Path) {
        path.startup_cost = self.plan.startup();
        path.total_cost = self.plan.total();
        #[cfg(feature = "pg18")]
        {
            path.disabled_nodes = self.disabled_nodes;
        }
    }
}

/// Fields describing a query-offload `CustomPath` to add to a PostgreSQL
/// relation.
pub(super) struct QueryPathSpec {
    pub(super) target: *mut pg_sys::PathTarget,
    pub(super) private: *mut pg_sys::List,
    pub(super) cost: PlanCost,
    pub(super) rows: f64,
    pub(super) parameter_info: *mut pg_sys::ParamPathInfo,
    /// The sort pathkeys the engine's rows satisfy; NIL when unordered.
    pub(super) pathkeys: *mut pg_sys::List,
}

/// A PostgreSQL path viewed through at most one dummy projection that
/// PostgreSQL has already proven does not require a Result node.
/// `create_projection_path` strips any child `ProjectionPath` and asserts no
/// two `ProjectionPath`s stack across PG 15–18, so a single check suffices.
/// Semantic wrappers such as Sort, Limit and SubqueryScan are never skipped.
///
/// A dummy projection still evaluates its target, now in the CustomScan's
/// own projection: it proves no Result node is needed, not that an operator
/// above it may move below it. Absorbing such an operator must keep the
/// projection's evaluations, as `UpperPlanCandidate` does for OFFSET.
#[derive(Clone, Copy)]
pub(super) struct TransparentPath {
    path: *mut pg_sys::Path,
}

impl TransparentPath {
    pub(super) unsafe fn inspect(path: *mut pg_sys::Path) -> Option<Self> {
        if unsafe { (*path).type_ } != pg_sys::NodeTag::T_ProjectionPath {
            return Some(Self { path });
        }
        let projection = path.cast::<pg_sys::ProjectionPath>();
        if !unsafe { (*projection).dummypp } {
            return None;
        }
        Some(Self {
            path: unsafe { (*projection).subpath },
        })
    }

    pub(super) unsafe fn limit(self) -> Option<*mut pg_sys::LimitPath> {
        (unsafe { (*self.path).type_ } == pg_sys::NodeTag::T_LimitPath)
            .then_some(self.path.cast())
    }

    pub(super) unsafe fn query_custom(self) -> Option<*mut pg_sys::CustomPath> {
        if unsafe { (*self.path).type_ } != pg_sys::NodeTag::T_CustomPath {
            return None;
        }
        let custom = self.path.cast::<pg_sys::CustomPath>();
        (unsafe { (*custom).methods } == methods::tables().path()).then_some(custom)
    }
}

/// Operations on a single PostgreSQL `RelOptInfo`'s `pathlist`.
#[derive(Clone, Copy)]
pub(super) struct RelPathList {
    rel: *mut pg_sys::RelOptInfo,
}

impl RelPathList {
    pub(super) const fn new(rel: *mut pg_sys::RelOptInfo) -> Self {
        Self { rel }
    }

    /// Locate the unordered, unparameterized `SubqueryScanPath` wrapping
    /// LagoDB's own inner query-offload `CustomPath`, if one is present.
    ///
    /// Inside a subquery, at most one LagoDB query-offload `CustomPath`
    /// reaches `sub_final_rel->pathlist`, so at most one such wrapper exists.
    pub(super) unsafe fn find_unordered_subquery_wrapper(self) -> Option<i32> {
        let paths = unsafe { (*self.rel).pathlist };
        let count = unsafe { pg_sys::list_length(paths) };
        for index in 0..count {
            let path =
                unsafe { pg_sys::list_nth(paths, index) }.cast::<pg_sys::Path>();
            if unsafe { (*path).type_ } != pg_sys::NodeTag::T_SubqueryScanPath
                || !unsafe { (*path).pathkeys }.is_null()
                || !unsafe { (*path).param_info }.is_null()
            {
                continue;
            }
            let subquery = path.cast::<pg_sys::SubqueryScanPath>();
            let wraps_query_custom = unsafe {
                TransparentPath::inspect((*subquery).subpath)
                    .and_then(|inner| inner.query_custom())
            }
            .is_some();
            if wraps_query_custom {
                return Some(index);
            }
        }
        None
    }

    /// Add a new query-offload `CustomPath` through PostgreSQL's normal
    /// `add_path` dominance tournament.
    pub(super) unsafe fn add(self, spec: QueryPathSpec) {
        let custom_path = unsafe {
            Self::alloc(
                self.rel,
                spec.target,
                spec.private,
                PathRankingCost::new(spec.cost),
                spec.rows,
                spec.parameter_info,
                spec.pathkeys,
            )
        };
        unsafe { pg_sys::add_path(self.rel, custom_path.cast()) };
    }

    /// Add a new query-offload `CustomPath` (ordered or unordered), replacing
    /// the existing unordered path at `old_index` only when the new path is no
    /// worse on every PostgreSQL dominance axis (`disabled_nodes`, total cost,
    /// startup cost, rows, pathkeys, parameterization and parallel safety).
    ///
    /// On PostgreSQL 16+, `cost_subqueryscan` charges zero overhead for a
    /// trivial `SubqueryScan`, so an inner query-offload `CustomPath` ties an
    /// outer `DerivedRelationCandidate` in `add_path` and would otherwise win
    /// by insertion order. Because `old_path` already survived `add_path`
    /// against every competing path in `pathlist`, a `new_path` that is `<=`
    /// `old_path` on every axis cannot be dominated by any competing path;
    /// when `new_path` is strictly costlier (e.g. in `auto` mode), `old_path`
    /// stays untouched and `add_path` resolves competition normally.
    pub(super) unsafe fn add_or_replace_if_not_worse(
        self,
        old_index: i32,
        spec: QueryPathSpec,
    ) {
        let custom_path = unsafe {
            Self::alloc(
                self.rel,
                spec.target,
                spec.private,
                PathRankingCost::new(spec.cost),
                spec.rows,
                spec.parameter_info,
                spec.pathkeys,
            )
        };
        let new_path = custom_path.cast::<pg_sys::Path>();
        let old_path = unsafe { pg_sys::list_nth((*self.rel).pathlist, old_index) }
            .cast::<pg_sys::Path>();
        let no_worse = unsafe {
            (*old_path).pathkeys.is_null()
                && (*old_path).param_info.is_null()
                && spec.parameter_info.is_null()
                && !(*old_path).parallel_safe
                && (*new_path).rows <= (*old_path).rows
                && pg_sys::compare_path_costs(
                    new_path,
                    old_path,
                    pg_sys::CostSelector::TOTAL_COST,
                ) <= 0
                && pg_sys::compare_path_costs(
                    new_path,
                    old_path,
                    pg_sys::CostSelector::STARTUP_COST,
                ) <= 0
        };
        if no_worse {
            unsafe {
                (*self.rel).pathlist =
                    pg_sys::list_delete_nth_cell((*self.rel).pathlist, old_index);
                pg_sys::pfree(old_path.cast());
            }
        }
        unsafe { pg_sys::add_path(self.rel, new_path) };
    }

    /// Replace one PostgreSQL wrapper path whose semantics have been absorbed
    /// by the query IR, inheriting its target, rows, parameterization,
    /// pathkeys and PG18 `disabled_nodes`. Other competing paths remain
    /// untouched and `add_path` still performs PostgreSQL's normal dominance
    /// tournament.
    pub(super) unsafe fn replace_at(
        self,
        old_index: i32,
        path_private: *mut pg_sys::List,
        cost: PlanCost,
    ) {
        let old_path = unsafe { pg_sys::list_nth((*self.rel).pathlist, old_index) };
        let old_path_fields = unsafe { &*old_path.cast::<pg_sys::Path>() };
        let path_target = old_path_fields.pathtarget;
        let rows = old_path_fields.rows;
        let parameter_info = old_path_fields.param_info;
        let pathkeys = old_path_fields.pathkeys;
        let ranking_cost = PathRankingCost::replacing(cost, old_path_fields);
        unsafe {
            (*self.rel).pathlist =
                pg_sys::list_delete_nth_cell((*self.rel).pathlist, old_index);
            pg_sys::pfree(old_path);
            let custom_path = Self::alloc(
                self.rel,
                path_target,
                path_private,
                ranking_cost,
                rows,
                parameter_info,
                pathkeys,
            );
            pg_sys::add_path(self.rel, custom_path.cast());
        }
    }

    unsafe fn alloc(
        output_rel: *mut pg_sys::RelOptInfo,
        path_target: *mut pg_sys::PathTarget,
        path_private: *mut pg_sys::List,
        ranking_cost: PathRankingCost,
        rows: f64,
        parameter_info: *mut pg_sys::ParamPathInfo,
        pathkeys: *mut pg_sys::List,
    ) -> *mut pg_sys::CustomPath {
        let custom_path = unsafe {
            pg_sys::palloc0(size_of::<pg_sys::CustomPath>())
                .cast::<pg_sys::CustomPath>()
        };
        unsafe {
            let path = &mut (*custom_path).path;
            path.type_ = pg_sys::NodeTag::T_CustomPath;
            path.pathtype = pg_sys::NodeTag::T_CustomScan;
            path.parent = output_rel;
            path.pathtarget = path_target;
            path.param_info = parameter_info;
            path.parallel_aware = false;
            // This is part of the expression-safety contract: parallel-unsafe PG
            // fallback expressions execute only in the leader's serial plan.
            path.parallel_safe = false;
            path.parallel_workers = 0;
            path.rows = rows;
            ranking_cost.apply(path);
            path.pathkeys = pathkeys;

            // The scan tuple carries the encoded tuple-layout slots
            // (`custom_scan_tlist`) and the executor projects any target list
            // over them (`ExecScan`), so PostgreSQL may give the CustomScan
            // another target instead of a Result node. PlanCustomPath then
            // receives a NIL target list and PostgreSQL assigns the projection
            // afterwards (create_projection_plan).
            (*custom_path).flags = pg_sys::CUSTOMPATH_SUPPORT_PROJECTION;
            (*custom_path).custom_paths = ptr::null_mut();
            #[cfg(any(feature = "pg17", feature = "pg18"))]
            {
                (*custom_path).custom_restrictinfo = ptr::null_mut();
            }
            (*custom_path).custom_private = path_private;
            (*custom_path).methods = methods::tables().path();
        }
        custom_path
    }
}
