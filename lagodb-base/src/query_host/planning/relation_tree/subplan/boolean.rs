//! Boolean SubPlans under AND, OR and NOT as mark joins.
//!
//! PostgreSQL pulls an EXISTS or IN up into a semi or anti join only where it
//! is a conjunct of WHERE (`pull_up_sublinks`); under OR or NOT it stays a
//! SubPlan evaluated per row. The tree joins the subquery of each such
//! SubPlan to the restricted rows with a LEFT MARK join, which emits every
//! row with a non-null mark, true when some subquery row matches it, and
//! evaluates the restriction over the marks in a Filter above. A mark is the
//! SubPlan's value exactly for
//!
//! - `EXISTS (subquery)`: the matching rows are the subquery's rows whose
//!   correlation columns equal the outer arguments, the subquery read
//!   without its correlation ([`ScopeCorrelation`]);
//! - `(SELECT count(*) ...) > 0` and `0 < (SELECT count(*) ...)`: the count
//!   of those rows is positive exactly when one exists;
//! - `x IN (subquery)`: the key matches as PostgreSQL's equality does, but
//!   IN is NULL rather than false when `x` or a subquery value is NULL. The
//!   mark is IN only when neither side can be NULL: a column PostgreSQL
//!   proves NOT NULL that no outer join in its tree NULL-extends.
//!
//! [`ScopeCorrelation`]: super::ScopeCorrelation

use std::ptr;

use lagodb_core::expr::{ExprType, PgComparisonKind, PgComparisonSignature};
#[cfg(any(feature = "pg15", feature = "pg16"))]
use lagodb_core::handles::search_syscache2;
use lagodb_query::plan::{
    ExecutionExpr, JoinKey, JoinNode, JoinType, OutputId, RelationValueRef,
};
use pgrx::pg_sys;

use super::super::node::RelationMark;
use super::super::{RelationNode, RelationTreePlanner};
use crate::query_host::planning::expression::{
    ExpressionScope, OutputCatalog, PredicateDomain, QueryExpressionPlanner,
};
use crate::query_host::planning::query_shape::QueryShape;

/// A restriction over boolean SubPlans, each in a position whose value its
/// mark replaces.
pub(in crate::query_host::planning::relation_tree) struct LiftedBooleanSubPlans {
    restriction: *mut pg_sys::RestrictInfo,
    leaves: Vec<BooleanLeaf>,
}

impl LiftedBooleanSubPlans {
    pub(in crate::query_host::planning::relation_tree) const fn restriction(
        &self,
    ) -> *mut pg_sys::RestrictInfo {
        self.restriction
    }
}

/// One expression of the restriction a mark replaces.
#[derive(Clone, Copy)]
struct BooleanLeaf {
    /// The SubPlan (or its AlternativeSubPlan), or the count comparison.
    node: *mut pg_sys::Expr,
    subplan: *mut pg_sys::SubPlan,
    inner_root: *mut pg_sys::PlannerInfo,
}

/// The marks of a restriction, read in place of the expressions they
/// replace.
struct MarkCatalog {
    marks: Vec<(*mut pg_sys::Expr, ExecutionExpr)>,
}

impl OutputCatalog for MarkCatalog {
    unsafe fn resolve_output(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> Option<&ExecutionExpr> {
        // Lowering walks the restriction's own tree, so a replaced node is
        // this exact node.
        self.marks
            .iter()
            .find(|(node, _)| ptr::eq(*node, expression))
            .map(|(_, mark)| mark)
    }

    fn output_execution_type(&self, output: OutputId) -> Option<ExprType> {
        self.marks
            .iter()
            .any(|(_, mark)| *mark == ExecutionExpr::Output(output))
            .then(JoinNode::mark_type)
    }
}

impl RelationTreePlanner {
    /// A restriction whose SubPlans are all boolean SubPlans in AND, OR and
    /// NOT, or count comparisons there.
    pub(in crate::query_host::planning::relation_tree) unsafe fn extract_boolean_subplans(
        root: *mut pg_sys::PlannerInfo,
        restriction: *mut pg_sys::RestrictInfo,
    ) -> Option<LiftedBooleanSubPlans> {
        let mut leaves = Vec::new();
        unsafe {
            Self::collect_boolean_leaves(
                root,
                (*restriction).clause.cast(),
                &mut leaves,
            )
        }?;
        (!leaves.is_empty()).then_some(LiftedBooleanSubPlans {
            restriction,
            leaves,
        })
    }

    unsafe fn collect_boolean_leaves(
        root: *mut pg_sys::PlannerInfo,
        node: *mut pg_sys::Node,
        leaves: &mut Vec<BooleanLeaf>,
    ) -> Option<()> {
        if !unsafe { pg_sys::contain_subplans(node) } {
            return Some(());
        }
        let leaf = match unsafe { (*node).type_ } {
            pg_sys::NodeTag::T_BoolExpr => {
                let arguments = unsafe { (*node.cast::<pg_sys::BoolExpr>()).args };
                for index in 0..unsafe { pg_sys::list_length(arguments) } {
                    let argument = unsafe { pg_sys::list_nth(arguments, index) };
                    unsafe {
                        Self::collect_boolean_leaves(root, argument.cast(), leaves)
                    }?;
                }
                return Some(());
            }
            pg_sys::NodeTag::T_SubPlan | pg_sys::NodeTag::T_AlternativeSubPlan => unsafe {
                Self::boolean_subplan_leaf(root, node.cast())
            },
            pg_sys::NodeTag::T_OpExpr => unsafe {
                Self::count_comparison_leaf(root, node.cast())
            },
            _ => None,
        }?;
        leaves.push(leaf);
        Some(())
    }

    /// An EXISTS or `x IN (subquery)` SubPlan, or the per-row SubPlan of
    /// an AlternativeSubPlan ([`Self::per_row_subplan`]).
    unsafe fn boolean_subplan_leaf(
        root: *mut pg_sys::PlannerInfo,
        node: *mut pg_sys::Expr,
    ) -> Option<BooleanLeaf> {
        let subplan = unsafe { Self::per_row_subplan(node.cast()) };
        if unsafe { (*subplan).type_ } != pg_sys::NodeTag::T_SubPlan {
            return None;
        }
        let subplan = subplan.cast::<pg_sys::SubPlan>();
        let supported = match unsafe { (*subplan).subLinkType } {
            pg_sys::SubLinkType::EXISTS_SUBLINK => true,
            pg_sys::SubLinkType::ANY_SUBLINK => {
                !unsafe { (*subplan).testexpr.is_null() }
            }
            _ => false,
        };
        if !supported {
            return None;
        }
        Some(BooleanLeaf {
            node,
            subplan,
            inner_root: unsafe { Self::subplan_root(root, subplan) }?,
        })
    }

    /// `(SELECT count(*) ...) > 0` or `0 < (SELECT count(*) ...)`, over a
    /// scalar subquery counting the rows of its relation tree.
    unsafe fn count_comparison_leaf(
        root: *mut pg_sys::PlannerInfo,
        node: *mut pg_sys::Expr,
    ) -> Option<BooleanLeaf> {
        let operator = node.cast::<pg_sys::OpExpr>();
        let arguments = unsafe { (*operator).args };
        if unsafe { pg_sys::list_length(arguments) } != 2 {
            return None;
        }
        let [first, second] = [0, 1].map(|index| unsafe {
            pg_sys::list_nth(arguments, index).cast::<pg_sys::Node>()
        });
        let kind =
            PgComparisonSignature::for_operator(unsafe { (*operator).opno })?.kind();
        let subplan = match kind {
            PgComparisonKind::Greater if unsafe { Self::is_zero(second) } => first,
            PgComparisonKind::Less if unsafe { Self::is_zero(first) } => second,
            _ => return None,
        };
        if unsafe { (*subplan).type_ } != pg_sys::NodeTag::T_SubPlan {
            return None;
        }
        let subplan = subplan.cast::<pg_sys::SubPlan>();
        if unsafe { (*subplan).subLinkType } != pg_sys::SubLinkType::EXPR_SUBLINK {
            return None;
        }
        let inner_root = unsafe { Self::subplan_root(root, subplan) }?;
        if !unsafe { QueryShape::of_level(&*inner_root) }
            .supports_scalar_aggregate_subquery()
            || !unsafe { Self::counts_rows(inner_root) }
        {
            return None;
        }
        Some(BooleanLeaf {
            node,
            subplan,
            inner_root,
        })
    }

    /// A non-null integer constant zero.
    unsafe fn is_zero(node: *mut pg_sys::Node) -> bool {
        if unsafe { (*node).type_ } != pg_sys::NodeTag::T_Const {
            return false;
        }
        let constant = unsafe { &*node.cast::<pg_sys::Const>() };
        if constant.constisnull {
            return false;
        }
        let value = constant.constvalue.value();
        match constant.consttype {
            pg_sys::INT2OID => value as i16 == 0,
            pg_sys::INT4OID => value as i32 == 0,
            pg_sys::INT8OID => value as i64 == 0,
            _ => false,
        }
    }

    /// Whether the subquery's one target is a plain `count(*)`.
    unsafe fn counts_rows(inner_root: *mut pg_sys::PlannerInfo) -> bool {
        let Some(target) = (unsafe { Self::scalar_target(inner_root) }) else {
            return false;
        };
        if unsafe { (*target).type_ } != pg_sys::NodeTag::T_Aggref {
            return false;
        }
        let aggregate = unsafe { &*target.cast::<pg_sys::Aggref>() };
        u32::from(aggregate.aggfnoid) == pg_sys::F_COUNT_
            && aggregate.aggstar
            && aggregate.agglevelsup == 0
            && aggregate.aggfilter.is_null()
            && aggregate.aggdistinct.is_null()
            && aggregate.aggorder.is_null()
    }

    /// Join `left` to the subquery of every SubPlan of `lifted` with a mark
    /// join, and filter the joined rows by the restriction over the marks.
    pub(in crate::query_host::planning::relation_tree) unsafe fn wrap_boolean_subplans(
        &mut self,
        outer_root: *mut pg_sys::PlannerInfo,
        left: RelationNode,
        lifted: LiftedBooleanSubPlans,
        estimated_rows: f64,
    ) -> Option<RelationNode> {
        let mut current = left;
        let mut marks = Vec::with_capacity(lifted.leaves.len());
        for leaf in lifted.leaves {
            let (joined, mark) =
                unsafe { self.mark_join(outer_root, current, leaf) }?;
            current = joined;
            marks.push((leaf.node, ExecutionExpr::Output(mark)));
        }
        let catalog = MarkCatalog { marks };
        let predicate = unsafe {
            self.expressions.lower(
                (*lifted.restriction).clause.cast(),
                ExpressionScope::relation_predicate(
                    outer_root,
                    &catalog,
                    PredicateDomain::Exact,
                ),
            )
        }
        .ok()?;
        if !unsafe {
            self.keeps_equivalences(outer_root, (*lifted.restriction).clause.cast())
        } {
            return None;
        }
        Some(RelationNode::Filter {
            input: Box::new(current),
            predicates: vec![predicate],
            estimated_rows,
        })
    }

    /// `left` with the mark of `leaf`'s SubPlan as an output.
    unsafe fn mark_join(
        &mut self,
        outer_root: *mut pg_sys::PlannerInfo,
        left: RelationNode,
        leaf: BooleanLeaf,
    ) -> Option<(RelationNode, OutputId)> {
        let BooleanLeaf {
            subplan,
            inner_root,
            ..
        } = leaf;
        let link_type = unsafe { (*subplan).subLinkType };
        // A count comparison's shape was checked where it was found; the
        // relation tree below its aggregate is the subquery's rows.
        if link_type != pg_sys::SubLinkType::EXPR_SUBLINK
            && !unsafe { Self::subquery_shape_is_supported(inner_root) }
        {
            return None;
        }
        let mut keys = Vec::new();
        let right = if unsafe { (*subplan).parParam.is_null() } {
            unsafe { self.build_uncorrelated_subplan(inner_root, false) }?
        } else {
            let (input, completed) = unsafe {
                self.build_decorrelated_subquery(
                    outer_root, &left, subplan, inner_root,
                )
            }?;
            for correlation in completed.correlations() {
                let key = JoinKey::try_new(
                    correlation.outer,
                    correlation.inner_value,
                    correlation.comparison,
                )
                .ok()?;
                self.expressions.record_join_key(key).ok()?;
                keys.push(key);
            }
            input
        };
        if link_type == pg_sys::SubLinkType::ANY_SUBLINK {
            let key = unsafe {
                self.in_key(outer_root, &left, &right, subplan, inner_root)
            }?;
            keys.push(key);
        }
        if keys.is_empty() {
            return None;
        }
        let mark = self.allocate_output();
        let left_rows = left.estimated_rows();
        let estimated_key_rows =
            unsafe { pg_sys::clamp_row_est(left_rows * right.estimated_rows()) };
        let joined = RelationNode::Join {
            join_type: JoinType::LeftMark,
            left: Box::new(left),
            right: Box::new(right),
            keys,
            on_filters: Vec::new(),
            null_aware: false,
            mark: Some(RelationMark::Output(mark)),
            prefers_right_build: false,
            estimated_key_rows,
            estimated_rows: left_rows,
        };
        Some((joined, mark))
    }

    /// The key of `x IN (subquery)`, when both of its sides are proven
    /// non-null.
    unsafe fn in_key(
        &mut self,
        outer_root: *mut pg_sys::PlannerInfo,
        left: &RelationNode,
        right: &RelationNode,
        subplan: *mut pg_sys::SubPlan,
        inner_root: *mut pg_sys::PlannerInfo,
    ) -> Option<JoinKey> {
        let inner_output = unsafe { Self::subplan_output(inner_root) }?;
        let key = unsafe {
            self.expressions.lower_subplan_join_key(
                outer_root,
                inner_root,
                subplan,
                inner_output,
            )
        }
        .ok()?;
        let key = unsafe { self.orient_join_key(left, right, key) }?;
        let outer = unsafe { Self::in_outer_operand((*subplan).testexpr) }?;
        (unsafe { self.proves_non_null(outer_root, outer, key.left(), left) }
            && unsafe {
                self.proves_non_null(inner_root, inner_output, key.right(), right)
            })
        .then_some(key)
    }

    /// The outer operand of `x IN (subquery)`'s test `x = $n`, where `$n`
    /// is the subquery's output Param.
    unsafe fn in_outer_operand(test: *mut pg_sys::Node) -> Option<*mut pg_sys::Expr> {
        if test.is_null() || unsafe { (*test).type_ } != pg_sys::NodeTag::T_OpExpr {
            return None;
        }
        let arguments = unsafe { (*test.cast::<pg_sys::OpExpr>()).args };
        if unsafe { pg_sys::list_length(arguments) } != 2 {
            return None;
        }
        let mut operands = (0..2).map(|index| unsafe {
            pg_sys::list_nth(arguments, index).cast::<pg_sys::Expr>()
        });
        operands.find(|&operand| unsafe {
            (*QueryExpressionPlanner::unwrap_relabel(operand)).type_
                != pg_sys::NodeTag::T_Param
        })
    }

    /// Whether `expression`, read in `root` as `value` of `node`, is never
    /// NULL: a column PostgreSQL proves NOT NULL that no outer join in
    /// `node` NULL-extends.
    unsafe fn proves_non_null(
        &self,
        root: *mut pg_sys::PlannerInfo,
        expression: *mut pg_sys::Expr,
        value: RelationValueRef,
        node: &RelationNode,
    ) -> bool {
        let RelationValueRef::Column(column) = value else {
            return false;
        };
        let direct = unsafe { QueryExpressionPlanner::unwrap_relabel(expression) };
        if unsafe { (*direct).type_ } != pg_sys::NodeTag::T_Var {
            return false;
        }
        let var = unsafe { &*direct.cast::<pg_sys::Var>() };
        let Some((_, varno)) = (unsafe { Self::base_relation(root, var) }) else {
            return false;
        };
        // `base_relation` bounds `varno` by the range table's size.
        var.varlevelsup == 0
            && var.varattno == column.attno
            && self
                .scan_binding(root, varno as pg_sys::Index)
                .is_some_and(|binding| binding.scan == column.scan)
            && unsafe { Self::declares_not_null(root, var) }
            && !node.null_extends(column.scan)
    }

    /// Whether `var`'s column of a base relation of `root` is NOT NULL as
    /// PostgreSQL's planner knows it: a member of `notnullattnums`, its
    /// validated NOT NULL columns (`get_relation_info`).
    #[cfg(any(feature = "pg17", feature = "pg18"))]
    unsafe fn declares_not_null(
        root: *mut pg_sys::PlannerInfo,
        var: &pg_sys::Var,
    ) -> bool {
        let Some((relation, _)) = (unsafe { Self::base_relation(root, var) }) else {
            return false;
        };
        unsafe {
            pg_sys::bms_is_member(i32::from(var.varattno), (*relation).notnullattnums)
        }
    }

    /// Whether `var`'s column of a base relation of `root` is NOT NULL: its
    /// `attnotnull`, which every row satisfies before PostgreSQL 18 admits
    /// unvalidated NOT NULL constraints. As PostgreSQL 17's
    /// `notnullattnums`, it is not read for an inheritance parent, whose
    /// children may differ.
    #[cfg(any(feature = "pg15", feature = "pg16"))]
    unsafe fn declares_not_null(
        root: *mut pg_sys::PlannerInfo,
        var: &pg_sys::Var,
    ) -> bool {
        let Some((_, varno)) = (unsafe { Self::base_relation(root, var) }) else {
            return false;
        };
        let entry = unsafe { *(*root).simple_rte_array.add(varno) };
        if unsafe { (*entry).inh }
            && unsafe { (*entry).relkind } as u8 != pg_sys::RELKIND_PARTITIONED_TABLE
        {
            return false;
        }
        let Some(attribute) = search_syscache2(
            pg_sys::SysCacheIdentifier::ATTNUM as i32,
            pg_sys::Datum::from(unsafe { (*entry).relid }),
            pg_sys::Datum::from(var.varattno),
        ) else {
            return false;
        };
        // SAFETY: ATTNUM pins a pg_attribute tuple until `attribute` drops.
        unsafe { attribute.form::<pg_sys::FormData_pg_attribute>() }.attnotnull
    }

    /// The base relation of a table a user column `var` reads, and its
    /// range table index.
    unsafe fn base_relation(
        root: *mut pg_sys::PlannerInfo,
        var: &pg_sys::Var,
    ) -> Option<(*mut pg_sys::RelOptInfo, usize)> {
        // A special varno (INNER_VAR and the like) is negative.
        let varno = usize::try_from(var.varno).ok()?;
        let size = usize::try_from(unsafe { (*root).simple_rel_array_size }).ok()?;
        if var.varattno <= 0 || varno == 0 || varno >= size {
            return None;
        }
        let relation = unsafe { *(*root).simple_rel_array.add(varno) };
        (!relation.is_null()
            && unsafe { (*relation).reloptkind }
                == pg_sys::RelOptKind::RELOPT_BASEREL
            && unsafe { (*relation).rtekind } == pg_sys::RTEKind::RTE_RELATION)
            .then_some((relation, varno))
    }
}
