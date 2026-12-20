//! The restrictions PostgreSQL leaves on a leaf relation of the tree.
//!
//! A base relation, a subquery in FROM and a CTE reference each carry their
//! restrictions in `baserestrictinfo`, and one classification serves them
//! all. In a scope read without its correlation, the correlation equalities
//! are taken out first ([`ScopeCorrelation`]). A restriction over SubPlans
//! the tree lifts becomes joins to their subqueries above the leaf
//! (`subplan`); PostgreSQL never pushes one into a subquery
//! (`qual_is_pushdown_safe`), so on a derived relation it stays on the
//! relation. The other restrictions filter the leaf's rows: a scan
//! evaluates them as its filter, and a derived relation in a Filter above
//! it, as its SubqueryScan or CteScan does.
//!
//! An appendrel parent is no leaf here: PostgreSQL gives each member a
//! translated copy of its restrictions (`set_append_rel_size`), and a
//! pulled-up member is a scan leaf. The scope admits the restrictions
//! themselves (`build_scope`).
//!
//! [`ScopeCorrelation`]: super::subplan::ScopeCorrelation

use std::ptr;

use pgrx::pg_sys;

use super::node::{RelationScan, RelationScanFilter};
use super::subplan::{
    LiftedMarkSubPlan, LiftedPredicate, LiftedRestriction, LiftedSubPlan,
};
use super::{RelationNode, RelationTreePlanner, ScanBinding};
use crate::query_host::planning::expression::{ExpressionScope, PredicateDomain};

/// A leaf's restrictions, classified.
struct LeafRestrictions {
    /// The restrictions filtering the leaf's rows: their clauses, and the
    /// RestrictInfos their selectivity is estimated from.
    ordinary_clauses: *mut pg_sys::List,
    ordinary_restrictions: *mut pg_sys::List,
    top_level: Vec<LiftedSubPlan>,
    mark: Vec<LiftedMarkSubPlan>,
    predicates: Vec<LiftedPredicate>,
    /// Whether the leaf is read without its scope's correlation.
    decorrelated: bool,
}

impl LeafRestrictions {
    /// Whether PostgreSQL's row estimate of the relation, which applies
    /// every restriction it left there, is the leaf's filtered rows.
    fn keeps_estimate(&self) -> bool {
        !self.decorrelated
            && self.top_level.is_empty()
            && self.mark.is_empty()
            && self.predicates.is_empty()
    }
}

impl RelationTreePlanner {
    /// The scan of `binding` under its restrictions.
    pub(super) unsafe fn build_scan_in_scope(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        binding: ScanBinding,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        let relation = binding.relation.input_rel;
        let restrictions =
            unsafe { self.classify_leaf_restrictions(root, relation, allow_mark) }?;
        let filter = if restrictions.ordinary_clauses.is_null() {
            None
        } else {
            let exact = unsafe {
                self.expressions.lower(
                    restrictions.ordinary_clauses.cast(),
                    ExpressionScope::predicate(root, PredicateDomain::Exact),
                )
            }
            .ok()?;
            if !unsafe {
                self.keeps_equivalences(root, restrictions.ordinary_clauses.cast())
            } {
                return None;
            }
            Some(RelationScanFilter {
                exact,
                source: restrictions.ordinary_clauses.cast(),
            })
        };
        let scan = RelationNode::Scan(RelationScan {
            root,
            scan: binding.scan,
            relation: binding.relation,
            filter,
            derived_filter: Vec::new(),
            estimated_rows: unsafe { Self::leaf_rows(root, relation, &restrictions) },
        });
        unsafe { self.wrap_leaf_restrictions(root, relation, scan, restrictions) }
    }

    /// `relation`, a subquery or CTE reference read as the derived relation
    /// `node`, under the restrictions PostgreSQL left on it: for a subquery
    /// those unsafe to push into it, such as a comparison of a window
    /// output or with a SubPlan; for a CTE reference all of them, as its
    /// CteScan applies them. They read its outer Vars, so its outputs must
    /// be registered.
    pub(super) unsafe fn restrict_relation(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        node: RelationNode,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        let restrictions =
            unsafe { self.classify_leaf_restrictions(root, relation, allow_mark) }?;
        let node = if restrictions.ordinary_clauses.is_null() {
            node
        } else {
            let count = unsafe { pg_sys::list_length(restrictions.ordinary_clauses) };
            let mut predicates = Vec::with_capacity(count as usize);
            for index in 0..count {
                let clause =
                    unsafe { pg_sys::list_nth(restrictions.ordinary_clauses, index) };
                predicates.push(
                    unsafe {
                        self.expressions.lower(
                            clause.cast(),
                            ExpressionScope::predicate(root, PredicateDomain::Exact),
                        )
                    }
                    .ok()?,
                );
                if !unsafe { self.keeps_equivalences(root, clause.cast()) } {
                    return None;
                }
            }
            RelationNode::Filter {
                input: Box::new(node),
                predicates,
                estimated_rows: unsafe {
                    Self::leaf_rows(root, relation, &restrictions)
                },
            }
        };
        unsafe { self.wrap_leaf_restrictions(root, relation, node, restrictions) }
    }

    /// `relation`'s restrictions in `root`'s scope, without its correlation
    /// equalities when the scope is decorrelated. A mark join is admitted
    /// only where `allow_mark` says so.
    unsafe fn classify_leaf_restrictions(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        allow_mark: bool,
    ) -> Option<LeafRestrictions> {
        let mut restrictions = unsafe { (*relation).baserestrictinfo };
        let decorrelated = self.is_decorrelated(root);
        if decorrelated {
            restrictions = unsafe { self.take_correlations(root, restrictions) }?;
        }
        let mut classified = LeafRestrictions {
            ordinary_clauses: ptr::null_mut(),
            ordinary_restrictions: ptr::null_mut(),
            top_level: Vec::new(),
            mark: Vec::new(),
            predicates: Vec::new(),
            decorrelated,
        };
        for index in 0..unsafe { pg_sys::list_length(restrictions) } {
            let restriction = unsafe { pg_sys::list_nth(restrictions, index) }
                .cast::<pg_sys::RestrictInfo>();
            match unsafe { LiftedRestriction::extract(root, restriction) } {
                Some(LiftedRestriction::TopLevel(lifted)) => {
                    classified.top_level.push(lifted);
                }
                Some(LiftedRestriction::Mark(lifted)) => classified.mark.push(lifted),
                Some(LiftedRestriction::Predicate(lifted)) => {
                    classified.predicates.push(lifted);
                }
                None => {
                    let clause = unsafe { (*restriction).clause };
                    // A SubPlan the tree does not lift would need PostgreSQL
                    // to evaluate it, but the CustomScan replaces the leaf.
                    if unsafe { pg_sys::contain_subplans(clause.cast()) } {
                        return None;
                    }
                    classified.ordinary_clauses = unsafe {
                        pg_sys::lappend(classified.ordinary_clauses, clause.cast())
                    };
                    classified.ordinary_restrictions = unsafe {
                        pg_sys::lappend(
                            classified.ordinary_restrictions,
                            restriction.cast(),
                        )
                    };
                }
            }
        }
        if !allow_mark && !classified.mark.is_empty() {
            return None;
        }
        Some(classified)
    }

    /// `node`, `relation`'s rows under its ordinary restrictions, under the
    /// restrictions the tree lifts too.
    unsafe fn wrap_leaf_restrictions(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        node: RelationNode,
        restrictions: LeafRestrictions,
    ) -> Option<RelationNode> {
        let mut current = node;
        for lifted in restrictions.top_level {
            current = unsafe { self.wrap_top_level_subplan(root, current, lifted) }?;
        }
        for lifted in restrictions.mark {
            current = unsafe { self.wrap_mark_subplan(root, current, lifted) }?;
        }
        for lifted in restrictions.predicates {
            let estimated_rows = unsafe {
                Self::estimate_restriction_rows(
                    root,
                    lifted.restriction(),
                    current.estimated_rows(),
                )
            };
            current = unsafe {
                self.wrap_lifted_predicate(root, current, lifted, estimated_rows)
            }?;
        }
        if restrictions.decorrelated {
            self.record_decorrelated_rows(root, relation, current.estimated_rows())?;
        }
        Some(current)
    }

    /// The rows of `relation` its ordinary restrictions pass: PostgreSQL's
    /// estimate when no restriction was taken out or lifted, otherwise its
    /// rows before any restriction under the ordinary ones' selectivity.
    unsafe fn leaf_rows(
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        restrictions: &LeafRestrictions,
    ) -> f64 {
        if restrictions.keeps_estimate() {
            return unsafe { (*relation).rows };
        }
        // A base relation's tuples are its table's, a derived relation's
        // its query's rows (`set_subquery_size_estimates`,
        // `set_cte_size_estimates`).
        let source_rows = unsafe { (*relation).tuples };
        if restrictions.ordinary_restrictions.is_null() {
            return unsafe { pg_sys::clamp_row_est(source_rows) };
        }
        let selectivity = unsafe {
            pg_sys::clauselist_selectivity(
                root,
                restrictions.ordinary_restrictions,
                (*relation).relid as i32,
                pg_sys::JoinType::JOIN_INNER,
                ptr::null_mut(),
            )
        };
        unsafe { pg_sys::clamp_row_est(source_rows * selectivity) }
    }
}
