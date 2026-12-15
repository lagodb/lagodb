//! The equivalence classes PostgreSQL plans a relation tree's level with,
//! and the predicates the engine may evaluate where PostgreSQL derives
//! clauses from them.

use std::ptr;

use lagodb_core::expr::pg::{PgConst, PgExprRef};
use pgrx::{PgList, pg_sys};

use super::RelationTreePlanner;
use crate::query_host::planning::expression::QueryExpressionPlanner;

impl RelationTreePlanner {
    /// Whether the engine may evaluate `predicate`, a relation predicate of
    /// `root`'s level lowered in its scope: one clause, or a list of them
    /// ANDed.
    ///
    /// PostgreSQL builds equivalence classes from top-level mergejoinable
    /// equalities ([`Self::may_equate`]) and evaluates clauses it derives
    /// from them instead: each member compared with a constant member
    /// (`generate_base_implied_equalities_const`), the members it picks for
    /// a join (`generate_join_implied_equalities`), an inner-side constant
    /// across an outer join (`reconsider_outer_join_clause`), and a subquery
    /// output's restriction pushed into the subquery, an aggregating one's
    /// HAVING (`subquery_push_qual`). It also drops the ORDER BY keys and
    /// clauses a class makes redundant, and computes any member where it
    /// needs one. All of this holds only when each member has one value, as
    /// btree.sgml's reason to keep float8 and numeric out of one operator
    /// family says. A member the engine computes otherwise than PostgreSQL
    /// ([`QueryExpressionPlanner::lowers_divergently`](crate::query_host::planning::expression::QueryExpressionPlanner::lowers_divergently))
    /// has two, so an equality over it declines
    /// ([`Self::equates_divergent_members`]) and PostgreSQL evaluates the
    /// clause. A join key of NUMERIC values in
    /// Float64 is no key (`JoinKey`), so it is such a predicate.
    ///
    /// A subquery may also receive a member as a clause of another form
    /// ([`Self::receives_folded_equalities`]): then any predicate of the
    /// level the engine computes otherwise declines, whatever its form.
    pub(super) unsafe fn keeps_equivalences(
        &self,
        root: *mut pg_sys::PlannerInfo,
        predicate: *mut pg_sys::Node,
    ) -> bool {
        if !self.expressions.has_divergence() {
            return true;
        }
        let holds = |clause: *mut pg_sys::Node| unsafe {
            if !self.expressions.lowers_divergently(root, clause.cast()) {
                return true;
            }
            !self.receives_folded_equalities(root)
                && !self.equates_divergent_members(root, clause)
        };
        if unsafe { (*predicate).type_ } == pg_sys::NodeTag::T_List {
            unsafe { PgList::<pg_sys::Node>::from_pg(predicate.cast()) }
                .iter_ptr()
                .all(holds)
        } else {
            holds(predicate)
        }
    }

    /// Whether `clause` is an equality PostgreSQL may build a class from
    /// whose members, its operands, have a value the engine computes
    /// otherwise. Its operator may follow the engine's semantics: a float
    /// equality is an equivalence relation of the engine's own (a class with
    /// a NaN constant declines the level, [`Self::plans_with_float_nan`]),
    /// and a NUMERIC operand the engine compares in Float64 is itself
    /// recorded.
    unsafe fn equates_divergent_members(
        &self,
        root: *mut pg_sys::PlannerInfo,
        clause: *mut pg_sys::Node,
    ) -> bool {
        if !unsafe { Self::may_equate(clause) } {
            return false;
        }
        let operator = unsafe { &*clause.cast::<pg_sys::OpExpr>() };
        unsafe { PgList::<pg_sys::Expr>::from_pg(operator.args) }
            .iter_ptr()
            .any(|operand| unsafe {
                self.expressions.lowers_divergently(root, operand)
            })
    }

    /// Whether PostgreSQL may build an equivalence class from `clause`
    /// (`check_mergejoinable`): an operator clause of two arguments whose
    /// operator is mergejoinable, without volatile functions.
    unsafe fn may_equate(clause: *mut pg_sys::Node) -> bool {
        if unsafe { (*clause).type_ } != pg_sys::NodeTag::T_OpExpr {
            return false;
        }
        let operator = unsafe { &*clause.cast::<pg_sys::OpExpr>() };
        if unsafe { pg_sys::list_length(operator.args) } != 2 {
            return false;
        }
        let left = unsafe { pg_sys::list_nth(operator.args, 0) };
        unsafe {
            pg_sys::op_mergejoinable(operator.opno, pg_sys::exprType(left.cast()))
                && !pg_sys::contain_volatile_functions(clause)
        }
    }

    /// Whether `root`'s level may receive a member of an ancestor's class as
    /// a clause that is no equality, found once per scope.
    ///
    /// A level plans with the restrictions its parent pushed into it
    /// (`subquery_push_qual`), each the parent's own clause or one derived
    /// from its classes, the subquery's outputs substituted, and its
    /// `eval_const_expressions` folds them. The one rewrite that turns a
    /// mergejoinable equality into another form is
    /// `simplify_boolean_equality`: `TRUE = x` becomes `x`, and `FALSE = x`
    /// becomes `NOT x`, when a subquery output turned out a constant. So a
    /// class of boolean values an ancestor formed over a subquery's outputs
    /// ([`Self::equates_subquery_booleans`]) may hand the level a member as a
    /// clause.
    ///
    /// Only `set_subquery_pathlist` pushes restrictions into a subquery, and
    /// it runs within `query_planner`, after the parent completed its
    /// classes; a CTE (`SS_process_ctes`) or a SubLink
    /// (`SS_process_sublinks`) is planned before then and receives none. A
    /// parent level may push a folded clause on in turn, so every ancestor
    /// counts. PostgreSQL does not tell a subquery which of the parent's
    /// relations it plans (`set_subquery_pathlist` plans a copy and sets
    /// `subroot` after), so the condition holds for every subquery below such
    /// a class, its siblings included.
    unsafe fn receives_folded_equalities(
        &self,
        root: *mut pg_sys::PlannerInfo,
    ) -> bool {
        let find = || unsafe { Self::ancestors_fold_equalities(root) };
        self.scope(root).map_or_else(find, |scope| {
            *scope.receives_folded_equalities.get_or_init(find)
        })
    }

    /// Whether an ancestor of `root` has a class
    /// [`Self::receives_folded_equalities`] looks for.
    unsafe fn ancestors_fold_equalities(root: *mut pg_sys::PlannerInfo) -> bool {
        let mut ancestor = unsafe { (*root).parent_root };
        while !ancestor.is_null() {
            if unsafe {
                Self::any_class(ancestor, |class| {
                    Self::equates_subquery_booleans(ancestor, &*class)
                })
            } {
                return true;
            }
            ancestor = unsafe { (*ancestor).parent_root };
        }
        false
    }

    /// Whether `root`'s level has a float class with a NaN constant, under
    /// which no relation tree of the level is planned.
    ///
    /// PostgreSQL then replaces the equalities between the members with each
    /// member's equality to the constant
    /// (`generate_base_implied_equalities_const`), and across an outer join
    /// derives one for the inner side, in a class of its own join domain
    /// (`reconsider_outer_join_clause`), the join's equality replaced by
    /// TRUE. Each holds for every NaN, as the engine's NaN test for it does
    /// (`lower_nan_comparison`), while the engine's own float comparisons
    /// tell NaNs apart by their bits wherever the query compares the members
    /// again: a predicate, an aggregate's FILTER or the projection. Without a
    /// NaN constant a class keeps one relation: its derived clauses are the
    /// engine's equalities between members, equalities to a constant both
    /// relations decide alike, or equalities to a parameter the engine
    /// compares as it does the members. A restriction an ancestor's class
    /// pushes into the level forms a class of the level, or stays in its
    /// HAVING as the one clause relating the value, while the ancestor
    /// declines here itself.
    pub(super) unsafe fn plans_with_float_nan(
        root: *mut pg_sys::PlannerInfo,
    ) -> bool {
        unsafe {
            Self::any_class(root, |class| Self::equates_floats_with_nan(&*class))
        }
    }

    /// Whether PostgreSQL may project a path's target over its slots, for
    /// a path of `relids`, the relation it covers, or of the level's final
    /// relation when null.
    ///
    /// Each value follows the semantics of the evaluator computing it, but
    /// PostgreSQL also plans with its equivalence classes: it may sort or
    /// group by any member of a class, drop a key a constant member makes
    /// redundant (`pathkey_is_redundant`), or join another relation to any
    /// member (`generate_join_implied_equalities`). When a member contains
    /// an expression the engine evaluates with semantics of its own, the
    /// value PostgreSQL computes for it may differ from the one the engine
    /// equated, so a sort, grouping or join relying on the class would not
    /// hold for the rows it returns. Such a class makes PostgreSQL's
    /// projection unsound when a sort, grouping, DISTINCT or window clause
    /// of the level reads a member, or the class reaches a relation beyond
    /// the path.
    pub(in crate::query_host::planning) unsafe fn postgres_projection_is_sound(
        root: *mut pg_sys::PlannerInfo,
        relids: pg_sys::Relids,
        expressions: &QueryExpressionPlanner,
    ) -> bool {
        if !expressions.has_divergence() {
            return true;
        }
        !unsafe {
            Self::any_class(root, |class| {
                let class_ref = &*class;
                if !Self::equates_divergently(root, class_ref, expressions) {
                    return false;
                }
                let within = relids.is_null()
                    || pg_sys::bms_is_subset(class_ref.ec_relids, relids);
                !within || Self::clause_reads(root, class)
            })
        }
    }

    /// Whether `test` holds for a class of `root`'s level, one no other class
    /// merged into.
    unsafe fn any_class(
        root: *mut pg_sys::PlannerInfo,
        test: impl Fn(*mut pg_sys::EquivalenceClass) -> bool,
    ) -> bool {
        unsafe { PgList::<pg_sys::EquivalenceClass>::from_pg((*root).eq_classes) }
            .iter_ptr()
            .any(|class| unsafe { (*class).ec_merged.is_null() } && test(class))
    }

    /// Whether `class` equates members one of which contains an expression
    /// the engine lowered with semantics that may differ from PostgreSQL's.
    unsafe fn equates_divergently(
        root: *mut pg_sys::PlannerInfo,
        class: &pg_sys::EquivalenceClass,
        expressions: &QueryExpressionPlanner,
    ) -> bool {
        let mut members = 0usize;
        let mut divergent = false;
        for member in
            unsafe { PgList::<pg_sys::EquivalenceMember>::from_pg(class.ec_members) }
                .iter_ptr()
        {
            let member = unsafe { &*member };
            if member.em_is_child {
                continue;
            }
            members += 1;
            divergent = divergent
                || unsafe { expressions.lowers_divergently(root, member.em_expr) };
        }
        members > 1 && divergent
    }

    /// Whether a sort, grouping, DISTINCT or window clause of `root`'s level
    /// reads a member of `class`, as PostgreSQL finds a clause's class
    /// (`get_eclass_for_sort_expr`).
    unsafe fn clause_reads(
        root: *mut pg_sys::PlannerInfo,
        class: *mut pg_sys::EquivalenceClass,
    ) -> bool {
        let parse = unsafe { &*(*root).parse };
        let targets = unsafe { (*root).processed_tlist };
        if [parse.sortClause, parse.groupClause, parse.distinctClause]
            .into_iter()
            .any(|clauses| unsafe {
                Self::clause_list_reads(class, targets, clauses)
            })
        {
            return true;
        }
        unsafe { PgList::<pg_sys::WindowClause>::from_pg(parse.windowClause) }
            .iter_ptr()
            .any(|window| {
                let window = unsafe { &*window };
                unsafe {
                    Self::clause_list_reads(class, targets, window.partitionClause)
                        || Self::clause_list_reads(class, targets, window.orderClause)
                }
            })
    }

    unsafe fn clause_list_reads(
        class: *mut pg_sys::EquivalenceClass,
        targets: *mut pg_sys::List,
        clauses: *mut pg_sys::List,
    ) -> bool {
        unsafe { PgList::<pg_sys::SortGroupClause>::from_pg(clauses) }
            .iter_ptr()
            .any(|clause| unsafe {
                // get_sortgroupclause_expr raises an ERROR rather than return
                // NULL; every clause has its entry.
                let target = pg_sys::get_sortgroupclause_expr(clause, targets);
                !pg_sys::find_ec_member_matching_expr(
                    class,
                    target.cast(),
                    ptr::null_mut(),
                )
                .is_null()
            })
    }

    /// Whether `class` has a float NaN constant member.
    unsafe fn equates_floats_with_nan(class: &pg_sys::EquivalenceClass) -> bool {
        class.ec_has_const
            && unsafe {
                PgList::<pg_sys::EquivalenceMember>::from_pg(class.ec_members)
            }
            .iter_ptr()
            .any(|member| {
                // SAFETY: a member and its expression are live planner
                // nodes of the class.
                let member = unsafe { &*member };
                member.em_is_const
                    && PgConst::try_from_expr(
                        unsafe { PgExprRef::from_raw(member.em_expr) }
                            .without_relabels(),
                    )
                    .is_some_and(|constant| unsafe { constant.is_float_nan() })
            })
    }

    /// Whether `class`, of `root`'s level, was formed by an equality of
    /// boolean values over the outputs of a subquery in FROM.
    unsafe fn equates_subquery_booleans(
        root: *mut pg_sys::PlannerInfo,
        class: &pg_sys::EquivalenceClass,
    ) -> bool {
        if class.ec_sources.is_null() {
            return false;
        }
        let member = unsafe {
            &*pg_sys::list_nth(class.ec_members, 0)
                .cast::<pg_sys::EquivalenceMember>()
        };
        if member.em_datatype != pg_sys::BOOLOID {
            return false;
        }
        let root = unsafe { &*root };
        let mut relid = -1;
        loop {
            relid = unsafe { pg_sys::bms_next_member(class.ec_relids, relid) };
            if relid < 0 {
                return false;
            }
            if relid >= root.simple_rel_array_size {
                continue;
            }
            // SAFETY: simple_rte_array has simple_rel_array_size entries.
            let entry = unsafe { *root.simple_rte_array.add(relid as usize) };
            if !entry.is_null()
                && unsafe { (*entry).rtekind } == pg_sys::RTEKind::RTE_SUBQUERY
            {
                return true;
            }
        }
    }
}
