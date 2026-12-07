//! Base-restriction classification and exact SubPlan lifting.

mod boolean;
mod correlation;
mod extraction;
mod scalar;

use std::ptr;

use lagodb_query::plan::JoinType;
use pgrx::pg_sys;

use super::cte::ScopeRole;
use super::node::{RelationMark, RelationScan, RelationScanFilter};
use super::{RelationNode, RelationTreePlanner, ScanBinding};
use crate::query_host::planning::candidate::SingleRelationCandidate;
use crate::query_host::planning::expression::{ExpressionScope, PredicateDomain};
use boolean::LiftedBooleanSubPlans;
pub(super) use correlation::ScopeCorrelation;
use scalar::LiftedScalarSubPlan;

#[derive(Clone, Copy)]
struct LiftedSubPlan {
    restriction: *mut pg_sys::RestrictInfo,
    subplan: *mut pg_sys::SubPlan,
    inner_root: *mut pg_sys::PlannerInfo,
    anti: bool,
}

#[derive(Clone, Copy)]
struct LiftedMarkSubPlan {
    restriction: *mut pg_sys::RestrictInfo,
    subplan: *mut pg_sys::SubPlan,
    inner_root: *mut pg_sys::PlannerInfo,
    null_varno: pg_sys::Index,
    null_attno: pg_sys::AttrNumber,
    anti: bool,
}

/// A restriction over SubPlans the tree evaluates through joins to their
/// subqueries, then as a Filter over the joined values.
pub(super) enum LiftedPredicate {
    /// A comparison with a correlated scalar subquery.
    Scalar(LiftedScalarSubPlan),
    /// Boolean SubPlans in AND, OR and NOT.
    Boolean(LiftedBooleanSubPlans),
}

impl LiftedPredicate {
    /// The lifted form of `restriction`. A count comparison is boolean, so
    /// that form is tried first.
    pub(super) unsafe fn extract(
        root: *mut pg_sys::PlannerInfo,
        restriction: *mut pg_sys::RestrictInfo,
    ) -> Option<Self> {
        unsafe { RelationTreePlanner::extract_boolean_subplans(root, restriction) }
            .map(Self::Boolean)
            .or_else(|| {
                unsafe {
                    RelationTreePlanner::extract_scalar_subplan(root, restriction)
                }
                .map(Self::Scalar)
            })
    }

    pub(super) fn restriction(&self) -> *mut pg_sys::RestrictInfo {
        match self {
            Self::Scalar(lifted) => lifted.restriction(),
            Self::Boolean(lifted) => lifted.restriction(),
        }
    }
}

struct ClassifiedRestrictions {
    ordinary_clauses: *mut pg_sys::List,
    ordinary_restrictions: *mut pg_sys::List,
    top_level: Vec<LiftedSubPlan>,
    mark: Vec<LiftedMarkSubPlan>,
    predicates: Vec<LiftedPredicate>,
}

impl ClassifiedRestrictions {
    fn new() -> Self {
        Self {
            ordinary_clauses: ptr::null_mut(),
            ordinary_restrictions: ptr::null_mut(),
            top_level: Vec::new(),
            mark: Vec::new(),
            predicates: Vec::new(),
        }
    }
}

impl RelationTreePlanner {
    /// The SubPlan PostgreSQL evaluates per row for `node`: an
    /// AlternativeSubPlan's first alternative, the per-row plan beside its
    /// hashed one (`make_subplan`, subselect.c), whose value it shares;
    /// otherwise `node` itself.
    unsafe fn per_row_subplan(node: *mut pg_sys::Node) -> *mut pg_sys::Node {
        if unsafe { (*node).type_ } != pg_sys::NodeTag::T_AlternativeSubPlan {
            return node;
        }
        let alternatives =
            unsafe { (*node.cast::<pg_sys::AlternativeSubPlan>()).subplans };
        unsafe { pg_sys::list_nth(alternatives, 0) }.cast()
    }

    /// Build the scan of `binding` under its base restrictions. In a scope
    /// read without its correlation, the correlation equalities are taken
    /// out first.
    pub(super) unsafe fn build_scan_in_scope(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        binding: ScanBinding,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        let restrictions = unsafe { (*binding.relation.input_rel).baserestrictinfo };
        if !self.is_decorrelated(root) {
            return unsafe {
                self.build_scan_from_restrictions(
                    root,
                    binding,
                    restrictions,
                    allow_mark,
                    false,
                )
            };
        }
        let uncorrelated = unsafe { self.take_correlations(root, restrictions) }?;
        let node = unsafe {
            self.build_scan_from_restrictions(
                root,
                binding,
                uncorrelated,
                allow_mark,
                true,
            )
        }?;
        self.record_decorrelated_rows(
            root,
            binding.relation.input_rel,
            node.estimated_rows(),
        )?;
        Some(node)
    }

    /// Build the scan of `binding` under `restrictions`, a subset of its
    /// base restrictions; `partial` when some were taken out, so the
    /// relation's row estimate no longer applies.
    unsafe fn build_scan_from_restrictions(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        binding: ScanBinding,
        restrictions: *mut pg_sys::List,
        allow_mark: bool,
        partial: bool,
    ) -> Option<RelationNode> {
        let restrictions =
            unsafe { Self::classify_restrictions(root, restrictions) }?;
        if !allow_mark && !restrictions.mark.is_empty() {
            return None;
        }

        let has_lifted = !restrictions.top_level.is_empty()
            || !restrictions.mark.is_empty()
            || !restrictions.predicates.is_empty();
        let scan_rows = if has_lifted || partial {
            unsafe {
                Self::estimate_scan_rows(
                    root,
                    binding,
                    restrictions.ordinary_restrictions,
                )
            }
        } else {
            unsafe { (*binding.relation.input_rel).rows }
        };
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
            Some(RelationScanFilter {
                exact,
                source: restrictions.ordinary_clauses.cast(),
            })
        };
        let mut current = RelationNode::Scan(RelationScan {
            root,
            scan: binding.scan,
            relation: binding.relation,
            filter,
            estimated_rows: scan_rows,
        });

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
        Some(current)
    }

    /// Evaluate `lifted` over `left`'s rows, `estimated_rows` of which pass.
    pub(super) unsafe fn wrap_lifted_predicate(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        left: RelationNode,
        lifted: LiftedPredicate,
        estimated_rows: f64,
    ) -> Option<RelationNode> {
        match lifted {
            LiftedPredicate::Scalar(lifted) => unsafe {
                self.wrap_scalar_subplan(root, left, lifted, estimated_rows)
            },
            LiftedPredicate::Boolean(lifted) => unsafe {
                self.wrap_boolean_subplans(root, left, lifted, estimated_rows)
            },
        }
    }

    unsafe fn classify_restrictions(
        root: *mut pg_sys::PlannerInfo,
        restrictions: *mut pg_sys::List,
    ) -> Option<ClassifiedRestrictions> {
        let mut classified = ClassifiedRestrictions::new();
        let count = unsafe { pg_sys::list_length(restrictions) };
        for index in 0..count {
            let restriction = unsafe { pg_sys::list_nth(restrictions, index) }
                .cast::<pg_sys::RestrictInfo>();
            let clause = unsafe { (*restriction).clause.cast::<pg_sys::Node>() };
            // A correlated SubPlan is lifted as a boolean one below.
            if let Some((subplan, anti, inner_root)) =
                unsafe { Self::extract_subplan(root, clause) }
                && unsafe { (*subplan).parParam.is_null() }
            {
                classified.top_level.push(LiftedSubPlan {
                    restriction,
                    subplan,
                    inner_root,
                    anti,
                });
                continue;
            }
            let or_clause = if unsafe { (*restriction).orclause.is_null() } {
                clause
            } else {
                unsafe { (*restriction).orclause.cast() }
            };
            if let Some(mark) =
                unsafe { Self::extract_mark_subplan(root, restriction, or_clause) }
            {
                classified.mark.push(mark);
                continue;
            }
            if let Some(lifted) =
                unsafe { LiftedPredicate::extract(root, restriction) }
            {
                classified.predicates.push(lifted);
                continue;
            }
            // An unrecognized SubPlan cannot be left for PostgreSQL after the
            // containing base relation has been replaced by this CustomScan.
            if unsafe { pg_sys::contain_subplans(clause) } {
                return None;
            }
            if !unsafe { SingleRelationCandidate::expression_is_safe(clause) } {
                return None;
            }
            classified.ordinary_clauses = unsafe {
                pg_sys::lappend(classified.ordinary_clauses, clause.cast())
            };
            classified.ordinary_restrictions = unsafe {
                pg_sys::lappend(classified.ordinary_restrictions, restriction.cast())
            };
        }
        Some(classified)
    }

    unsafe fn wrap_top_level_subplan(
        &mut self,
        outer_root: *mut pg_sys::PlannerInfo,
        left: RelationNode,
        lifted: LiftedSubPlan,
    ) -> Option<RelationNode> {
        let (right, inner_output) = unsafe {
            self.build_subplan_input(lifted.subplan, lifted.inner_root, false)
        }?;
        let test_expression = unsafe { (*lifted.subplan).testexpr };
        let is_in = !test_expression.is_null();
        let mut keys = Vec::new();
        if is_in {
            let inner_output = inner_output?;
            let key = unsafe {
                self.expressions.lower_subplan_join_key(
                    outer_root,
                    lifted.inner_root,
                    lifted.subplan,
                    inner_output,
                )
            }
            .ok()?;
            let key = unsafe { self.orient_join_key(&left, &right, key) }?;
            keys.push(key);
        }
        let join_type = if lifted.anti {
            JoinType::LeftAnti
        } else {
            JoinType::LeftSemi
        };
        let null_aware = lifted.anti && is_in;
        // NOT IN hashes the subquery as PostgreSQL's hashed SubPlan does, and
        // its join spills like any other, whether or not PostgreSQL itself
        // would hash this SubPlan within hash_mem.
        if null_aware && keys.len() != 1 {
            return None;
        }
        let input_rows = left.estimated_rows();
        let estimated_rows = unsafe {
            Self::estimate_restriction_rows(
                outer_root,
                lifted.restriction,
                input_rows,
            )
        };
        let estimated_key_rows =
            unsafe { pg_sys::clamp_row_est(input_rows * right.estimated_rows()) };
        Some(RelationNode::Join {
            join_type,
            left: Box::new(left),
            right: Box::new(right),
            keys,
            on_filters: Vec::new(),
            null_aware,
            mark: None,
            estimated_key_rows,
            estimated_rows,
        })
    }

    unsafe fn wrap_mark_subplan(
        &mut self,
        outer_root: *mut pg_sys::PlannerInfo,
        left: RelationNode,
        lifted: LiftedMarkSubPlan,
    ) -> Option<RelationNode> {
        let (right, inner_output) = unsafe {
            self.build_subplan_input(lifted.subplan, lifted.inner_root, true)
        }?;
        let key = unsafe {
            self.expressions.lower_subplan_join_key(
                outer_root,
                lifted.inner_root,
                lifted.subplan,
                inner_output?,
            )
        }
        .ok()?;
        let key = unsafe { self.orient_join_key(&left, &right, key) }?;
        let null_test = key.left().column()?;
        if null_test.scan != self.scan_binding(outer_root, lifted.null_varno)?.scan
            || null_test.attno != lifted.null_attno
        {
            return None;
        }
        let input_rows = left.estimated_rows();
        let estimated_rows = unsafe {
            Self::estimate_restriction_rows(
                outer_root,
                lifted.restriction,
                input_rows,
            )
        };
        let estimated_key_rows =
            unsafe { pg_sys::clamp_row_est(input_rows * right.estimated_rows()) };
        Some(RelationNode::Join {
            join_type: JoinType::LeftMark,
            left: Box::new(left),
            right: Box::new(right),
            keys: vec![key],
            on_filters: Vec::new(),
            null_aware: false,
            mark: Some(RelationMark::Filter {
                null_test,
                anti: lifted.anti,
            }),
            estimated_key_rows,
            estimated_rows,
        })
    }

    /// The relation tree of an uncorrelated SubPlan's query. PostgreSQL may
    /// also evaluate the SubPlan where the tree does not, so a volatile
    /// query would run twice.
    pub(super) unsafe fn build_uncorrelated_subplan(
        &mut self,
        inner_root: *mut pg_sys::PlannerInfo,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        if unsafe { pg_sys::contain_volatile_functions((*inner_root).parse.cast()) } {
            return None;
        }
        let role = self.enter_role(ScopeRole::SubPlan);
        let input = unsafe { self.build_scope_subtree(inner_root, None, allow_mark) };
        self.role = role;
        input
    }

    unsafe fn build_subplan_input(
        &mut self,
        subplan: *mut pg_sys::SubPlan,
        inner_root: *mut pg_sys::PlannerInfo,
        allow_mark: bool,
    ) -> Option<(RelationNode, Option<*mut pg_sys::Expr>)> {
        if subplan.is_null()
            || inner_root.is_null()
            || unsafe { !(*subplan).parParam.is_null() }
            || !unsafe { Self::subquery_shape_is_supported(inner_root) }
        {
            return None;
        }
        let inner =
            unsafe { self.build_uncorrelated_subplan(inner_root, allow_mark) }?;
        let output = if unsafe { (*subplan).testexpr.is_null() } {
            None
        } else {
            Some(unsafe { Self::subplan_output(inner_root) }?)
        };
        Some((inner, output))
    }

    unsafe fn estimate_scan_rows(
        root: *mut pg_sys::PlannerInfo,
        binding: ScanBinding,
        ordinary: *mut pg_sys::List,
    ) -> f64 {
        let source_rows = unsafe { (*binding.relation.input_rel).tuples };
        if ordinary.is_null() {
            return unsafe { pg_sys::clamp_row_est(source_rows) };
        }
        let selectivity = unsafe {
            pg_sys::clauselist_selectivity(
                root,
                ordinary,
                binding.relation.range_table_index as i32,
                pg_sys::JoinType::JOIN_INNER,
                ptr::null_mut(),
            )
        };
        unsafe { pg_sys::clamp_row_est(source_rows * selectivity) }
    }

    pub(super) unsafe fn estimate_restriction_rows(
        root: *mut pg_sys::PlannerInfo,
        restriction: *mut pg_sys::RestrictInfo,
        input_rows: f64,
    ) -> f64 {
        let selectivity = unsafe {
            pg_sys::clause_selectivity(
                root,
                restriction.cast(),
                0,
                pg_sys::JoinType::JOIN_INNER,
                ptr::null_mut(),
            )
        };
        unsafe { pg_sys::clamp_row_est(input_rows * selectivity) }
    }
}
