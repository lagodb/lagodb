//! Recursive relation-tree reconstruction from PostgreSQL join paths.

use std::ptr;

use lagodb_query::plan::{ExecutionExpr, JoinKey, JoinType};
use pgrx::pg_sys;

use super::join_path::SelectedJoinPath;
use super::subplan::LiftedPredicate;
use super::{PlannedRelationTree, RelationNode, RelationTreePlanner};
use crate::query_host::planning::candidate::SingleRelationCandidate;
use crate::query_host::planning::expression::{ExpressionScope, PredicateDomain};

/// Identifies one join clause across a level's restriction lists.
/// PostgreSQL 16 gives clones and child copies of a clause the parent's
/// `rinfo_serial`; PostgreSQL 15 has no clones and compares RestrictInfos by
/// pointer (`list_append_unique_ptr`).
#[cfg(feature = "pg15")]
type RestrictionIdentity = *const pg_sys::RestrictInfo;
#[cfg(any(feature = "pg16", feature = "pg17", feature = "pg18"))]
type RestrictionIdentity = i32;

struct JoinLevelPredicates {
    applied: Vec<RestrictionIdentity>,
    keys: Vec<JoinKey>,
    key_restrictions: Vec<*mut pg_sys::RestrictInfo>,
    join_restrictions: Vec<*mut pg_sys::RestrictInfo>,
    on_filters: Vec<ExecutionExpr>,
    post_filters: Vec<ExecutionExpr>,
    /// Inner-join restrictions over SubPlans, applied above the join
    /// through joins to their subqueries.
    lifted: Vec<LiftedPredicate>,
}

struct JoinLevel {
    root: *mut pg_sys::PlannerInfo,
    relation: *mut pg_sys::RelOptInfo,
    left: RelationNode,
    right: RelationNode,
    join_type: JoinType,
    restrictions: *mut pg_sys::List,
    parameterized: *mut pg_sys::List,
    estimated_rows: Option<f64>,
    prefers_right_build: bool,
}

#[derive(Clone, Copy)]
struct JoinRestrictionScope<'a> {
    root: *mut pg_sys::PlannerInfo,
    relation: *mut pg_sys::RelOptInfo,
    left: &'a RelationNode,
    right: &'a RelationNode,
    join_type: JoinType,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum JoinRestrictionPlacement {
    Match,
    PostJoin,
}

impl JoinRestrictionScope<'_> {
    /// Classify a restriction using PostgreSQL's join-qual boundary.
    ///
    /// PostgreSQL treats SEMI like INNER because SQL cannot place a pushed-down
    /// qual above a semijoin that still references its hidden inner relation.
    /// ANTI is an outer join: pushed-down quals are post-join filters and must
    /// not decide whether the preserved row has a match.
    const fn restriction_placement(
        join_type: JoinType,
        pushed_down: bool,
    ) -> JoinRestrictionPlacement {
        if pushed_down && !matches!(join_type, JoinType::Inner | JoinType::LeftSemi) {
            JoinRestrictionPlacement::PostJoin
        } else {
            JoinRestrictionPlacement::Match
        }
    }
}

impl JoinLevelPredicates {
    fn new() -> Self {
        Self {
            applied: Vec::new(),
            keys: Vec::new(),
            key_restrictions: Vec::new(),
            join_restrictions: Vec::new(),
            on_filters: Vec::new(),
            post_filters: Vec::new(),
            lifted: Vec::new(),
        }
    }

    /// Record `restriction` as applied at this level; false if it already was.
    fn mark_applied(&mut self, restriction: &pg_sys::RestrictInfo) -> bool {
        #[cfg(feature = "pg15")]
        let identity = ptr::from_ref(restriction);
        #[cfg(any(feature = "pg16", feature = "pg17", feature = "pg18"))]
        let identity = restriction.rinfo_serial;
        if self.applied.contains(&identity) {
            return false;
        }
        self.applied.push(identity);
        true
    }
}

impl RelationTreePlanner {
    /// The tree of `root`'s final join relation `join_rel`, reconstructed from
    /// its cheapest standard PostgreSQL join path as each child JOINREL is, so
    /// ordinary Join offload and aggregate-over-join materialize the same
    /// provider-neutral relation-tree representation.
    pub(in crate::query_host::planning) unsafe fn build_final_join(
        root: *mut pg_sys::PlannerInfo,
        join_rel: *mut pg_sys::RelOptInfo,
    ) -> Option<PlannedRelationTree> {
        let relids = unsafe { (*join_rel).relids };
        let rtis = unsafe { Self::collect_base_relids(root, relids) }?;
        let mut planner =
            unsafe { Self::for_rtis(root, rtis, relids, ptr::null_mut()) }?;
        let relation_root =
            unsafe { planner.build_selected_subtree(root, join_rel, true) }?;
        planner.finish(relation_root)
    }

    /// Build the exact join alternative presented to `set_join_pathlist_hook`
    /// for a parameterized LATERAL relation, over its children as
    /// [`Self::build_final_join`] reconstructs them.
    pub(in crate::query_host::planning) unsafe fn build_join(
        root: *mut pg_sys::PlannerInfo,
        join_rel: *mut pg_sys::RelOptInfo,
        outer_rel: *mut pg_sys::RelOptInfo,
        inner_rel: *mut pg_sys::RelOptInfo,
        join_type: JoinType,
        restrictions: *mut pg_sys::List,
        estimated_rows: f64,
    ) -> Option<PlannedRelationTree> {
        let relation = unsafe { &*join_rel };
        if relation.reloptkind != pg_sys::RelOptKind::RELOPT_JOINREL {
            return None;
        }
        let rtis = unsafe { Self::collect_base_relids(root, relation.relids) }?;
        if rtis.len() < 2 {
            return None;
        }
        let mut planner = unsafe {
            Self::for_rtis(root, rtis, relation.relids, relation.lateral_relids)
        }?;
        let left = unsafe { planner.build_selected_subtree(root, outer_rel, true) }?;
        let right = unsafe { planner.build_selected_subtree(root, inner_rel, true) }?;
        let relation_root = unsafe {
            planner.build_join_level(JoinLevel {
                root,
                relation: join_rel,
                left,
                right,
                join_type,
                restrictions,
                parameterized: ptr::null_mut(),
                estimated_rows: Some(estimated_rows),
                prefers_right_build: false,
            })
        }?;
        planner.finish(relation_root)
    }

    /// Collect only scan-bearing base RTIs from a PostgreSQL relation identity.
    /// PostgreSQL joinrel identities also contain synthetic outer-join relids; those
    /// participate in join ordering and qual placement but have no scan RTE.
    ///
    /// # Safety
    ///
    /// `root` must be the live `PlannerInfo` for the current planning callback.
    /// A non-null `relids` must be a live PostgreSQL bitmapset owned by that
    /// planner context.
    pub(super) unsafe fn collect_base_relids(
        root: *mut pg_sys::PlannerInfo,
        relids: *mut pg_sys::Bitmapset,
    ) -> Option<Vec<pg_sys::Index>> {
        if relids.is_null() {
            return None;
        }
        let base_relids = unsafe { (*root).all_baserels };
        let mut rtis =
            Vec::with_capacity(
                unsafe { pg_sys::bms_num_members(base_relids) } as usize
            );
        let mut member = -1;
        loop {
            member = unsafe { pg_sys::bms_next_member(relids, member) };
            if member < 0 {
                break;
            }
            if member > 0 && unsafe { pg_sys::bms_is_member(member, base_relids) } {
                rtis.push(member as pg_sys::Index);
            }
        }
        (!rtis.is_empty()).then_some(rtis)
    }

    pub(super) unsafe fn build_selected_subtree(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        let relation_ref = unsafe { &*relation };
        if relation_ref.reloptkind == pg_sys::RelOptKind::RELOPT_BASEREL {
            return unsafe {
                self.build_base_subtree(
                    root,
                    relation,
                    relation_ref.relid,
                    allow_mark,
                )
            };
        }
        if relation_ref.reloptkind != pg_sys::RelOptKind::RELOPT_JOINREL {
            return None;
        }
        let selected = unsafe { SelectedJoinPath::select(relation) }?;
        let left =
            unsafe { self.build_selected_subtree(root, selected.left, allow_mark) }?;
        let right =
            unsafe { self.build_selected_subtree(root, selected.right, allow_mark) }?;
        unsafe {
            self.build_join_level(JoinLevel {
                root,
                relation,
                left,
                right,
                join_type: selected.join_type,
                restrictions: selected.restrictions,
                parameterized: selected.parameterized,
                estimated_rows: None,
                prefers_right_build: selected.prefers_right_build,
            })
        }
    }

    unsafe fn build_join_level(&mut self, level: JoinLevel) -> Option<RelationNode> {
        let JoinLevel {
            root,
            relation,
            left,
            right,
            join_type,
            restrictions,
            parameterized,
            estimated_rows,
            prefers_right_build,
        } = level;
        let scope = JoinRestrictionScope {
            root,
            relation,
            left: &left,
            right: &right,
            join_type,
        };
        // Grouping by a correlation column commutes only with inner joins:
        // an outer join would NULL-extend rows of other groups.
        let decorrelated = self.is_decorrelated(root);
        if decorrelated && join_type != JoinType::Inner {
            return None;
        }
        let mut predicates = JoinLevelPredicates::new();
        unsafe {
            self.classify_join_restrictions(scope, restrictions, &mut predicates)
        }?;
        unsafe {
            self.classify_join_restrictions(scope, parameterized, &mut predicates)
        }?;
        if predicates.keys.is_empty() && !join_type.allows_keyless() {
            return None;
        }
        // PostgreSQL's join rows of a decorrelated scope apply the correlation
        // equalities its scans no longer do; an inner join's rows follow from
        // the inputs and every join restriction instead.
        let final_rows = if decorrelated {
            unsafe {
                self.estimate_inner_join_rows(
                    root,
                    &left,
                    &right,
                    &predicates.join_restrictions,
                )
            }
        } else {
            estimated_rows.unwrap_or(unsafe { (*relation).rows })
        };
        let estimated_key_rows = unsafe {
            self.estimate_inner_join_rows(
                root,
                &left,
                &right,
                &predicates.key_restrictions,
            )
        };
        let join_rows = if predicates.post_filters.is_empty()
            && predicates.lifted.is_empty()
        {
            final_rows
        } else {
            let matched_rows = unsafe {
                self.estimate_inner_join_rows(
                    root,
                    &left,
                    &right,
                    &predicates.join_restrictions,
                )
            };
            Self::pre_filter_rows(join_type, &left, &right, matched_rows, final_rows)
        };
        let join = RelationNode::Join {
            join_type,
            left: Box::new(left),
            right: Box::new(right),
            keys: predicates.keys,
            on_filters: predicates.on_filters,
            null_aware: false,
            mark: None,
            // PostgreSQL chose the build input of a decorrelated scope for the
            // rows of one outer row.
            prefers_right_build: prefers_right_build && !decorrelated,
            estimated_key_rows,
            estimated_rows: join_rows,
        };
        let mut current = if predicates.post_filters.is_empty() {
            join
        } else {
            RelationNode::Filter {
                input: Box::new(join),
                predicates: predicates.post_filters,
                estimated_rows: final_rows,
            }
        };
        let lifted_count = predicates.lifted.len();
        for (index, lifted) in predicates.lifted.into_iter().enumerate() {
            // PostgreSQL's join rows already apply every restriction.
            let estimated_rows = if index + 1 == lifted_count {
                final_rows
            } else {
                unsafe {
                    Self::estimate_restriction_rows(
                        root,
                        lifted.restriction(),
                        current.estimated_rows(),
                    )
                }
            };
            current = unsafe {
                self.wrap_lifted_predicate(root, current, lifted, estimated_rows)
            }?;
        }
        Some(current)
    }

    unsafe fn classify_join_restrictions(
        &mut self,
        scope: JoinRestrictionScope<'_>,
        restrictions: *mut pg_sys::List,
        predicates: &mut JoinLevelPredicates,
    ) -> Option<()> {
        let JoinRestrictionScope {
            root,
            relation,
            left,
            right,
            join_type,
        } = scope;
        let count = unsafe { pg_sys::list_length(restrictions) };
        for index in 0..count {
            let restriction_ptr = unsafe { pg_sys::list_nth(restrictions, index) }
                .cast::<pg_sys::RestrictInfo>();
            let restriction = unsafe { &*restriction_ptr };
            if !predicates.mark_applied(restriction) {
                continue;
            }
            if let Some(lifted) =
                unsafe { LiftedPredicate::extract(root, restriction_ptr) }
            {
                // Above an inner join a restriction filters the joined rows
                // wherever it is placed. At any other join it decides
                // matches or runs above NULL extension.
                if join_type != JoinType::Inner || restriction.pseudoconstant {
                    return None;
                }
                predicates.lifted.push(lifted);
                continue;
            }
            if restriction.pseudoconstant
                || !unsafe {
                    SingleRelationCandidate::expression_is_safe(
                        restriction.clause.cast(),
                    )
                }
            {
                return None;
            }
            let pushed_down = restriction.is_pushed_down
                || !unsafe {
                    pg_sys::bms_is_subset(
                        restriction.required_relids,
                        (*relation).relids,
                    )
                };
            let placement =
                JoinRestrictionScope::restriction_placement(join_type, pushed_down);
            if placement == JoinRestrictionPlacement::Match
                && let Ok(key) = unsafe {
                    self.expressions
                        .lower_restrictinfo_join_key(root, restriction)
                }
                && let Some(key) = unsafe { self.orient_join_key(left, right, key) }
            {
                predicates.key_restrictions.push(restriction_ptr);
                predicates.join_restrictions.push(restriction_ptr);
                if !predicates.keys.contains(&key) {
                    predicates.keys.push(key);
                }
                continue;
            }
            let predicate = unsafe {
                self.expressions.lower(
                    restriction.clause.cast(),
                    ExpressionScope::predicate(root, PredicateDomain::Exact),
                )
            }
            .ok()?;
            if !unsafe { self.keeps_equivalences(root, restriction.clause.cast()) } {
                return None;
            }
            match placement {
                JoinRestrictionPlacement::Match => {
                    predicates.join_restrictions.push(restriction_ptr);
                    predicates.on_filters.push(predicate);
                }
                JoinRestrictionPlacement::PostJoin => {
                    predicates.post_filters.push(predicate);
                }
            }
        }
        Some(())
    }
}
