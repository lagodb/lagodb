//! Parameterized base-relation path candidate enumeration.

use core::ffi::{c_int, c_void};
use core::ptr;

use pgrx::{pg_guard, pg_sys};

/// Enumerates distinct `required_outer` relation sets for parameterized
/// base-relation paths from `joininfo` and equivalence-class implied equalities.
pub(crate) struct ParameterizedCandidates {
    rel: *mut pg_sys::RelOptInfo,
    relid: c_int,
    lateral_relids: pg_sys::Relids,
    candidates: Vec<pg_sys::Relids>,
}

impl ParameterizedCandidates {
    /// # Safety
    ///
    /// `rel` must be a live planner-owned base `RelOptInfo`.
    pub(crate) unsafe fn new(rel: *mut pg_sys::RelOptInfo) -> Self {
        Self {
            rel,
            relid: unsafe { (*rel).relid as c_int },
            lateral_relids: unsafe { (*rel).lateral_relids },
            candidates: Vec::new(),
        }
    }

    /// Collect candidate outer relation sets in PostgreSQL's planner memory
    /// context, mirroring `postgres_fdw`'s `joininfo` and equivalence-class scan.
    ///
    /// # Safety
    ///
    /// `self.rel`, `root`, and all planner lists reachable from them must remain
    /// live for this synchronous planner traversal.
    pub(crate) unsafe fn enumerate(
        mut self,
        root: *mut pg_sys::PlannerInfo,
    ) -> Vec<pg_sys::Relids> {
        unsafe { self.collect_clauses((*self.rel).joininfo) };
        if unsafe { (*self.rel).has_eclass_joins } {
            unsafe { self.collect_implied_equalities(root) };
        }
        self.candidates
    }

    unsafe fn collect_clauses(&mut self, clauses: *mut pg_sys::List) {
        let length = unsafe { pg_sys::list_length(clauses) };
        for index in 0..length {
            let rinfo = unsafe { pg_sys::list_nth(clauses, index) }
                .cast::<pg_sys::RestrictInfo>();
            unsafe { self.consider_clause(rinfo) };
        }
    }

    unsafe fn collect_implied_equalities(&mut self, root: *mut pg_sys::PlannerInfo) {
        let mut selection = EcMemberSelection {
            current: ptr::null_mut(),
            already_used: ptr::null_mut(),
        };
        loop {
            selection.current = ptr::null_mut();
            let implied = unsafe {
                pg_sys::generate_implied_equalities_for_column(
                    root,
                    self.rel,
                    Some(ec_member_is_scan_var),
                    ptr::from_mut(&mut selection).cast(),
                    (*self.rel).lateral_referencers,
                )
            };
            if selection.current.is_null() {
                break;
            }
            unsafe { self.collect_clauses(implied) };
            selection.already_used = unsafe {
                pg_sys::lappend(selection.already_used, selection.current.cast())
            };
        }
    }

    unsafe fn consider_clause(&mut self, rinfo: *mut pg_sys::RestrictInfo) {
        if unsafe { (*rinfo).pseudoconstant }
            || !unsafe { pg_sys::restriction_is_securely_promotable(rinfo, self.rel) }
            || !unsafe { pg_sys::join_clause_is_movable_to(rinfo, self.rel) }
        {
            return;
        }
        let required_outer =
            unsafe { pg_sys::bms_union((*rinfo).clause_relids, self.lateral_relids) };
        let candidate = unsafe { pg_sys::bms_del_member(required_outer, self.relid) };
        if unsafe { pg_sys::bms_equal(candidate, self.lateral_relids) }
            || self
                .candidates
                .iter()
                .any(|&existing| unsafe { pg_sys::bms_equal(existing, candidate) })
        {
            return;
        }
        self.candidates.push(candidate);
    }
}

/// Stateful callback context matching PostgreSQL's repeated EC enumeration.
struct EcMemberSelection {
    current: *mut pg_sys::Expr,
    already_used: *mut pg_sys::List,
}

/// # Safety
///
/// PostgreSQL invokes this callback only for `EquivalenceMember`s whose
/// `em_relids` matches `rel->relids`, with live `em` and caller-owned
/// `EcMemberSelection`. `em_expr` and any stripped `RelabelType.arg` remain
/// live for the callback.
#[pg_guard]
unsafe extern "C-unwind" fn ec_member_is_scan_var(
    _root: *mut pg_sys::PlannerInfo,
    _rel: *mut pg_sys::RelOptInfo,
    _ec: *mut pg_sys::EquivalenceClass,
    em: *mut pg_sys::EquivalenceMember,
    arg: *mut c_void,
) -> bool {
    let selection = unsafe { &mut *(arg.cast::<EcMemberSelection>()) };
    let expr = unsafe { (*em).em_expr };
    if !selection.current.is_null() {
        return unsafe { pg_sys::equal(expr.cast(), selection.current.cast()) };
    }
    if unsafe { pg_sys::list_member(selection.already_used, expr.cast()) } {
        return false;
    }
    let mut node = expr.cast::<pg_sys::Node>();
    while unsafe { (*node).type_ } == pg_sys::NodeTag::T_RelabelType {
        node = unsafe { (*node.cast::<pg_sys::RelabelType>()).arg }.cast();
    }
    if unsafe { (*node).type_ } != pg_sys::NodeTag::T_Var {
        return false;
    }
    let var = node.cast::<pg_sys::Var>();
    if unsafe { (*var).varattno } <= 0 {
        return false;
    }
    selection.current = expr;
    true
}
