//! Relation-level candidate for a query reading one derived relation.
//!
//! A query whose FROM is a single derived relation, a grouped or windowed
//! subquery, a set operation or a CTE PostgreSQL planned once, has no join
//! and, when it does not group itself, no aggregate, so neither the join nor
//! the upper candidates see it, and a nested level installs no join path of
//! its own. The relation is then the query's final relation: the CustomPath
//! installed on it carries the derived relation, with the path sorted by
//! the query's ORDER BY beside it (`QueryOrdering`), and a LIMIT above it
//! is absorbed at its upper stage like one above a join
//! (`UpperPlanCandidate`).

use pgrx::pg_sys;

use super::candidate::SingleRelationCandidate;
use super::custom_path::RelPathList;
use super::path_installation::QueryPathInstallation;
use super::planner_info::PlannerInfoExt;
use super::query_ordering::QueryOrdering;
use super::query_shape::QueryShape;
use super::relation_plan::RelationPlanBuilder;
use super::relation_tree::RelationTreePlanner;
use crate::query_host::error::QueryHostError;
use crate::query_host::gucs::QueryOffloadMode;

pub(super) struct DerivedRelationCandidate {
    root: *mut pg_sys::PlannerInfo,
    relation: *mut pg_sys::RelOptInfo,
    is_plain_subquery: bool,
}

impl DerivedRelationCandidate {
    pub(super) unsafe fn inspect(
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
        rte: *mut pg_sys::RangeTblEntry,
    ) -> Option<Self> {
        if QueryOffloadMode::current() == QueryOffloadMode::Off {
            return None;
        }
        let planner = unsafe { &*root };
        let relation_ref = unsafe { &*relation };
        let rte_ref = unsafe { &*rte };
        // A nested scope is imported into the outer relation tree, which
        // reconstructs it from its standard paths.
        if !planner.parent_root.is_null()
            || !matches!(
                rte_ref.rtekind,
                pg_sys::RTEKind::RTE_SUBQUERY | pg_sys::RTEKind::RTE_CTE
            )
            || relation_ref.reloptkind != pg_sys::RelOptKind::RELOPT_BASEREL
            || !unsafe {
                pg_sys::bms_equal(relation_ref.relids, planner.final_join_relids())
            }
            || !unsafe { QueryShape::of_level(planner) }.supports_relation_root()
            || !unsafe {
                SingleRelationCandidate::expression_list_is_safe(
                    (*relation_ref.reltarget).exprs,
                )
            }
        {
            return None;
        }
        Some(Self {
            root,
            relation,
            is_plain_subquery: rte_ref.rtekind == pg_sys::RTEKind::RTE_SUBQUERY
                && !rte_ref.inh,
        })
    }

    pub(super) unsafe fn plan(self) -> Result<(), QueryHostError> {
        let relation = unsafe { &*self.relation };
        // RelationTreePlanner admits the relation itself
        // (`SubqueryRelation::inspect`, `AppendRelation::inspect`,
        // `CteRelation::inspect`).
        let Some(relation_tree) = (unsafe {
            RelationTreePlanner::build_base(
                self.root,
                self.relation,
                relation.relid,
                false,
            )
        }) else {
            return Ok(());
        };
        let ordering =
            unsafe { QueryOrdering::for_final_relation(self.root, self.relation) };
        let builder =
            RelationPlanBuilder::new(self.root, self.relation, relation_tree)
                .with_ordering(ordering);
        let Some(planned) = (unsafe { builder.build() }) else {
            return Ok(());
        };
        let mut installation =
            QueryPathInstallation::new(self.relation, planned, relation.rows);
        if let Some(old_index) = unsafe { self.absorbed_wrapper_index() } {
            installation = installation.replacing_if_not_worse(old_index);
        }
        installation.install()
    }

    unsafe fn absorbed_wrapper_index(&self) -> Option<i32> {
        if !self.is_plain_subquery {
            return None;
        }
        unsafe { RelPathList::new(self.relation).find_unordered_subquery_wrapper() }
    }
}
