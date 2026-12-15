//! Central query-structure policy for query-offload candidates.

use pgrx::pg_sys;

use super::relation_tree::UpperStage;

/// A PostgreSQL query level viewed through the stage-specific offload
/// policy.
///
/// The common structural exclusions live here, while each candidate keeps a
/// distinct entry point for the features it owns. A query level's upper
/// stages (grouping, windows, DISTINCT) are assembled by one builder in
/// PostgreSQL's order; each upper hook admits the level through its own
/// stage, and a derived query is read through all of them.
pub(super) struct QueryShape<'query> {
    query: &'query pg_sys::Query,
    /// Whether the level has a HAVING clause (`hasHavingQual`).
    has_having_qual: bool,
}

impl<'query> QueryShape<'query> {
    /// A query as the parser left it, its HAVING not yet preprocessed.
    #[inline]
    pub(super) fn new(query: &'query pg_sys::Query) -> Self {
        Self {
            query,
            has_having_qual: !query.havingQual.is_null(),
        }
    }

    /// A planned query level, whose preprocessing reduces a constant-true
    /// HAVING to no qual; the level still groups (`hasHavingQual`,
    /// planner.c).
    ///
    /// # Safety
    ///
    /// `root` must be a live planner whose Query outlives the shape.
    #[inline]
    pub(super) unsafe fn of_level(root: &'query pg_sys::PlannerInfo) -> Self {
        Self {
            query: unsafe { &*root.parse },
            has_having_qual: root.hasHavingQual,
        }
    }

    /// A top-level query whose upper stages through `last` the CustomScan
    /// computes, the stage `last` among them. Grouping sets are expanded, a
    /// DISTINCT among them already applied (`expand_grouping_sets`), by the
    /// time any upper path is built; a HAVING above them reads the keys each
    /// set nulls, which the grouping outputs are. A later stage, such as a
    /// DISTINCT ON above an offloaded aggregate, PostgreSQL computes above
    /// the CustomScan.
    pub(super) fn supports_upper_stage(&self, last: UpperStage) -> bool {
        self.supports_query_level()
            && self.query.setOperations.is_null()
            && match last {
                UpperStage::GroupAgg => self.groups(),
                UpperStage::Window => self.query.hasWindowFuncs,
                UpperStage::Distinct => self.has_distinct(),
            }
    }

    /// The level's last upper stage, whose relation feeds PostgreSQL's
    /// ORDERED stage (`grouping_planner`); `None` without one, when the
    /// final scan/join relation does. A DISTINCT ON is that stage too,
    /// though no candidate computes it.
    pub(super) fn last_upper_stage(&self) -> Option<UpperStage> {
        if !self.query.distinctClause.is_null() {
            Some(UpperStage::Distinct)
        } else if self.query.hasWindowFuncs {
            Some(UpperStage::Window)
        } else if self.groups() {
            Some(UpperStage::GroupAgg)
        } else {
            None
        }
    }

    /// A query level read as a derived relation: a subquery in FROM, a CTE
    /// body, a set operation leaf or a scalar InitPlan, through every upper
    /// stage it has. A set operation is read over its leaves. LIMIT and
    /// OFFSET would choose its rows, DISTINCT ON a row per key by its ORDER
    /// BY. A SubPlan left in its expressions belongs to the omitted plan; a
    /// SubLink PostgreSQL pulled up into a join is part of its relation
    /// tree, and its InitPlans are computed by the tree or by PostgreSQL
    /// (`RelationTreePlanner::postgres_init_plans`). Its own ORDER BY orders
    /// no relation and is ignored. The tree computes only the targets read
    /// above it, while PostgreSQL evaluates a volatile target, its sort keys
    /// too, whether read or not (`remove_unused_subquery_outputs`).
    pub(super) fn supports_derived_query(&self) -> bool {
        if !self.query.setOperations.is_null() {
            return self.supports_set_operation_relation();
        }
        self.supports_query_level()
            && !unsafe {
                pg_sys::contain_volatile_functions(self.query.targetList.cast())
            }
            && !(self.query.hasSubLinks && self.contains_subplans())
            && !self.query.hasDistinctOn
            && self.query.limitOffset.is_null()
            && self.query.limitCount.is_null()
    }

    /// A query whose complete relation tree, a join or a derived relation,
    /// is planned as one relation-level path. The upper candidate owns the
    /// relation tree of a query with an upper stage it computes: a lower
    /// Force-cost relation path could otherwise hide the standard child
    /// paths it rebuilds the tree from.
    pub(super) fn supports_relation_root(&self) -> bool {
        self.supports_relational_base()
            && !self.groups()
            && self.query.distinctClause.is_null()
    }

    pub(super) fn supports_subplan_root(&self) -> bool {
        self.supports_relational_base() && self.query.hasSubLinks && !self.groups()
    }

    pub(super) fn supports_lifted_subquery(&self) -> bool {
        self.supports_relational_base()
            && !self.groups()
            && !self.query.hasDistinctOn
            && self.query.windowClause.is_null()
            && self.query.limitOffset.is_null()
            && self.query.limitCount.is_null()
    }

    /// A set operation read as a derived relation. Its own ORDER BY orders
    /// no relation and is ignored; LIMIT and OFFSET would choose its rows.
    pub(super) fn supports_set_operation_relation(&self) -> bool {
        self.query.commandType == pg_sys::CmdType::CMD_SELECT
            && !self.query.setOperations.is_null()
            && !self.query.hasRecursive
            && !self.query.hasModifyingCTE
            && !self.query.hasForUpdate
            && !self.query.hasRowSecurity
            && self.query.rowMarks.is_null()
            && self.query.limitOffset.is_null()
            && self.query.limitCount.is_null()
    }

    /// Whether the level groups, so its rows are its aggregate's
    /// (`have_grouping`, planner.c): a HAVING without aggregates groups the
    /// whole input into one row, and grouping sets without keys into one
    /// row each.
    pub(super) fn groups(&self) -> bool {
        self.query.hasAggs
            || !self.query.groupClause.is_null()
            || !self.query.groupingSets.is_null()
            || self.has_having_qual
    }

    /// Whether a SubLink or SubPlan remains in the level's expressions: its
    /// relation tree, targets or HAVING. PostgreSQL replaces each SubLink
    /// it plans, by a join, an InitPlan's PARAM_EXEC or a SubPlan, while
    /// preprocessing the level; one not yet planned is a SubLink still.
    fn contains_subplans(&self) -> bool {
        [
            self.query.jointree.cast::<pg_sys::Node>(),
            self.query.targetList.cast(),
            self.query.havingQual,
        ]
        .into_iter()
        .any(|expression| unsafe { pg_sys::contain_subplans(expression) })
    }

    /// Whether the level deduplicates its rows by all its targets.
    fn has_distinct(&self) -> bool {
        !self.query.distinctClause.is_null() && !self.query.hasDistinctOn
    }

    /// A correlated scalar subquery decorrelated into an aggregate grouped by
    /// its correlation columns: one ungrouped aggregate row per outer row,
    /// with nothing above the aggregate that could change that row.
    pub(super) fn supports_scalar_aggregate_subquery(&self) -> bool {
        self.supports_relational_base()
            && self.query.hasAggs
            && !self.query.hasSubLinks
            && self.query.groupClause.is_null()
            && !self.has_having_qual
            && !self.query.hasDistinctOn
            && self.query.distinctClause.is_null()
            && self.query.groupingSets.is_null()
            && self.query.windowClause.is_null()
            && self.query.limitOffset.is_null()
            && self.query.limitCount.is_null()
    }

    /// Structural exclusions shared by every relation-level candidate: a
    /// level without windows or a set operation.
    fn supports_relational_base(&self) -> bool {
        self.supports_query_level()
            && self.query.setOperations.is_null()
            && !self.query.hasWindowFuncs
    }

    /// The exclusions shared by every query level. A WITH clause is
    /// admitted: an inlined CTE is a subquery in FROM, and a reference to a
    /// planned one is a relation of its own (`CteRelation`).
    fn supports_query_level(&self) -> bool {
        self.query.commandType == pg_sys::CmdType::CMD_SELECT
            && !self.query.hasTargetSRFs
            && !self.query.hasRecursive
            && !self.query.hasModifyingCTE
            && !self.query.hasForUpdate
            && !self.query.hasRowSecurity
            && self.query.rowMarks.is_null()
    }
}
