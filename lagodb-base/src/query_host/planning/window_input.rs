//! PostgreSQL's estimates of the rows a ranking window reads, for windows
//! whose rank the query limits.

use std::ptr;

use lagodb_query::plan::{WindowFunction, WindowInputEstimate};
use pgrx::pg_sys;

/// Estimates the input of the windows over `rows` rows of `root`'s level.
///
/// The formulas are PostgreSQL's (`get_windowclause_startup_tuples`,
/// costsize.c), which only adds up costs with them. Here they admit an
/// operator that cannot spill, so a number of partitions PostgreSQL has no
/// statistics for is no estimate.
pub(super) struct WindowInputEstimator {
    root: *mut pg_sys::PlannerInfo,
    rows: f64,
}

impl WindowInputEstimator {
    pub(super) const fn new(root: *mut pg_sys::PlannerInfo, rows: f64) -> Self {
        Self { root, rows }
    }

    /// The input of `clause` as a limit on `function` over it sees it. `None`
    /// for a function whose limit keeps all rows, for a window without keys
    /// of either kind, and when the number of partitions is unknown.
    ///
    /// # Safety
    ///
    /// `clause` must be a window clause of the estimator's planner, whose
    /// upper targets are set.
    pub(super) unsafe fn estimate(
        &self,
        clause: &pg_sys::WindowClause,
        function: &WindowFunction,
    ) -> Option<WindowInputEstimate> {
        let ranks_peers = match function {
            WindowFunction::RowNumber => false,
            WindowFunction::Rank => true,
            WindowFunction::DenseRank | WindowFunction::Aggregate(_) => return None,
        };
        let order_keys = unsafe { self.order_keys(clause) };
        if clause.partitionClause.is_null() || order_keys.is_null() {
            return None;
        }
        let partition_keys = unsafe { self.expressions(clause.partitionClause) };
        let partitions =
            unsafe { Self::count_groups(self.root, partition_keys, self.rows) }
                .or_else(|| unsafe { self.count_subquery_groups(partition_keys) })?;
        let peers = if ranks_peers {
            unsafe { self.count_peers(order_keys, self.rows / partitions) }
        } else {
            1.0
        };
        // The grouping step's target is the windows' input, with their keys
        // (`make_window_input_target`, planner.c).
        let stage = pg_sys::UpperRelationKind::UPPERREL_GROUP_AGG;
        let width = unsafe { (*(*self.root).upper_targets[stage as usize]).width };
        WindowInputEstimate::try_new(partitions, peers, width).ok()
    }

    /// The ORDER BY keys of `clause` that differ within a partition, those
    /// the engine orders a partition by. PostgreSQL keeps the others too
    /// (`make_pathkeys_for_window`, planner.c).
    unsafe fn order_keys(&self, clause: &pg_sys::WindowClause) -> *mut pg_sys::List {
        let mut keys = ptr::null_mut();
        for index in 0..unsafe { pg_sys::list_length(clause.orderClause) } {
            let key = unsafe { pg_sys::list_nth(clause.orderClause, index) }
                .cast::<pg_sys::SortGroupClause>();
            let partition_key = unsafe {
                pg_sys::get_sortgroupref_clause_noerr(
                    (*key).tleSortGroupRef,
                    clause.partitionClause,
                )
            };
            if partition_key.is_null() {
                keys = unsafe { pg_sys::lappend(keys, key.cast()) };
            }
        }
        unsafe { self.expressions(keys) }
    }

    unsafe fn expressions(&self, clauses: *mut pg_sys::List) -> *mut pg_sys::List {
        unsafe {
            pg_sys::get_sortgrouplist_exprs(clauses, (*(*self.root).parse).targetList)
        }
    }

    /// The rows sharing one value of `keys` in a partition of `rows` rows. A
    /// column without statistics, such as an aggregate of a subquery, has
    /// PostgreSQL's default of 200 values, which may be too high or too low:
    /// limits on the rank of a total could not be served without it, and more
    /// peers than estimated only take more memory.
    unsafe fn count_peers(&self, keys: *mut pg_sys::List, rows: f64) -> f64 {
        let rows = rows.max(1.0);
        let values = unsafe {
            pg_sys::estimate_num_groups(
                self.root,
                keys,
                rows,
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
        (rows / values).max(1.0)
    }

    /// The distinct values of `keys` in `rows` rows of `root`'s level, or
    /// `None` when PostgreSQL has no statistics for them. It then flags its
    /// default for a column, which `cost_memoize_rescan` does not trust
    /// either, but takes an aggregate or a window function for as many values
    /// as its arguments have, one without any (`estimate_num_groups`).
    unsafe fn count_groups(
        root: *mut pg_sys::PlannerInfo,
        keys: *mut pg_sys::List,
        rows: f64,
    ) -> Option<f64> {
        if unsafe {
            pg_sys::contain_agg_clause(keys.cast())
                || pg_sys::contain_window_function(keys.cast())
        } {
            return None;
        }
        let mut info = pg_sys::EstimationInfo::default();
        let groups = unsafe {
            pg_sys::estimate_num_groups(
                root,
                keys,
                rows,
                ptr::null_mut(),
                &raw mut info,
            )
        };
        if info.flags & pg_sys::SELFLAG_USED_DEFAULT != 0 {
            return None;
        }
        if unsafe { (*(*root).parse).groupingSets }.is_null() {
            return Some(groups);
        }
        // Grouping sets replace keys with NULL. Each choice of keys that
        // leaves one has at most as many values as all of them, and the
        // choice of all keys has one.
        let key_count = f64::from(unsafe { pg_sys::list_length(keys) });
        Some((groups * (key_count.exp2() - 1.0) + 1.0).min(rows))
    }

    /// [`Self::count_groups`] of `keys` that all read one FROM subquery, in
    /// the subquery's own level. PostgreSQL does not look for a column's
    /// statistics through a subquery with GROUP BY, grouping sets or DISTINCT
    /// (`examine_simple_variable`), as grouping changes how frequent a value
    /// is. It leaves which values there are.
    ///
    /// PostgreSQL also stops at a security_barrier view, lest an estimator
    /// calls an operator with values from the statistics.
    /// `estimate_num_groups` calls none, and PostgreSQL estimates the
    /// subquery's own groups with it.
    unsafe fn count_subquery_groups(&self, keys: *mut pg_sys::List) -> Option<f64> {
        let mut source: Option<(i32, *mut pg_sys::PlannerInfo)> = None;
        let mut targets = ptr::null_mut();
        for index in 0..unsafe { pg_sys::list_length(keys) } {
            let key = unsafe { pg_sys::list_nth(keys, index) }.cast::<pg_sys::Node>();
            if unsafe { (*key).type_ } != pg_sys::NodeTag::T_Var {
                return None;
            }
            let var = unsafe { &*key.cast::<pg_sys::Var>() };
            let subroot = match source {
                Some((varno, subroot)) if varno == var.varno => subroot,
                Some(_) => return None,
                None => {
                    let relation =
                        unsafe { pg_sys::find_base_rel(self.root, var.varno) };
                    let subroot = unsafe { (*relation).subroot };
                    // The targets of a set operation read its first input only.
                    if subroot.is_null()
                        || !unsafe { (*(*subroot).parse).setOperations }.is_null()
                    {
                        return None;
                    }
                    source = Some((var.varno, subroot));
                    subroot
                }
            };
            let target = unsafe {
                pg_sys::get_tle_by_resno((*(*subroot).parse).targetList, var.varattno)
            };
            if target.is_null() {
                return None;
            }
            targets = unsafe { pg_sys::lappend(targets, (*target).expr.cast()) };
        }
        let (_, subroot) = source?;
        unsafe { Self::count_groups(subroot, targets, self.rows) }
    }
}
