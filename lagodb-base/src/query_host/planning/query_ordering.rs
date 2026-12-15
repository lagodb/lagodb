//! The relation that feeds a query level's ORDERED stage, and the level's
//! ORDER BY on it.
//!
//! PostgreSQL orders the relation that feeds its ORDERED stage, the level's
//! final scan/join relation or its last upper relation, by the canonical
//! ORDER BY pathkeys (`root->sort_pathkeys`), uses a path of that relation
//! already sorted by them without a Sort (`create_ordered_paths`), and
//! projects the final target onto it: a projection-capable path computes it
//! (`apply_projection_to_path`, `create_projection_plan`). A candidate
//! installed on that relation therefore offers a path whose engine query
//! computes every entry of the final target and, with an ORDER BY, ends in a
//! Sort by its keys, as postgres_fdw offers ordered paths of the final
//! relation (`add_paths_with_pathkeys_for_rel`). PostgreSQL's projection
//! then reads each entry whole as a slot (`fix_upper_expr`). Without an ORDER
//! BY, or with every key redundant, that path is the unordered one. A path
//! PostgreSQL sorts itself (`make_sort_input_target`) or reads in a later
//! stage keeps PostgreSQL's projection (`super::level_output`).
//!
//! Each pathkey orders the slot of the ORDER BY entry it came from, with the
//! comparison PostgreSQL's own Sort uses (`prepare_sort_from_pathkeys`): the
//! operator of the class member the entry matches (`em_datatype`), through
//! any binary-compatible `RelabelType`, under the class's collation
//! (`ec_collation`). PostgreSQL's own Sort takes the first target-list entry
//! any member of the class matches; a key here keeps its own clause's entry,
//! which the output returns from the same slot. That also orders each
//! grouping-set output by its own value where PostgreSQL's Sort may read
//! another output with the same expression beneath its RelabelTypes but
//! other NULLs.

use std::ffi::c_int;
use std::ptr;

use lagodb_core::expr::pg::PgExprRef;
use lagodb_core::expr::{PgOrderingDirection, PgOrderingFamily};
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{SortExpr, SortOperator};
use pgrx::pg_sys;

use super::expression::{ExpressionScope, QueryExpressionPlanner};
use super::level_output::{OrderedOutput, SlotOutput};
use super::planner_info::PlannerInfoExt;
use super::query_shape::QueryShape;
use super::relation_tree::{UpperSlot, UpperStage};

/// One canonical ORDER BY pathkey, resolved to the entry it orders.
struct OrderingKey {
    /// The expression of the ORDER BY entry the pathkey came from.
    target: *mut pg_sys::Expr,
    direction: PgOrderingDirection,
    nulls_first: bool,
    /// The comparison PostgreSQL sorts the key by, whose type
    /// (`em_datatype`) and collation (`ec_collation`) may differ from the
    /// expression's: the member match strips the RelabelType of a
    /// binary-compatible cast or a COLLATE.
    operator: SortOperator,
}

/// The ORDER BY of a query level, for the relation that feeds its ORDERED
/// stage: no key without an ORDER BY or with every key redundant.
pub(super) struct QueryOrdering {
    pathkeys: *mut pg_sys::List,
    keys: Vec<OrderingKey>,
}

impl QueryOrdering {
    /// The ORDER BY of `root`'s level when `relation`, a relation-level
    /// candidate's, is the final scan/join relation PostgreSQL orders: the
    /// level has no upper stage. The final relation reads no other relation
    /// of the level, so a path of it is never parameterized, while a
    /// parameterized LATERAL join is a part of it only.
    pub(super) unsafe fn for_final_relation(
        root: *mut pg_sys::PlannerInfo,
        relation: *mut pg_sys::RelOptInfo,
    ) -> Option<Self> {
        let planner = unsafe { &*root };
        if !unsafe {
            pg_sys::bms_equal((*relation).relids, planner.final_join_relids())
        } || !unsafe { QueryShape::of_level(planner) }.supports_relation_root()
        {
            return None;
        }
        unsafe { Self::of_level(root) }
    }

    /// The ORDER BY of `root`'s level when `last` is the level's last upper
    /// stage, whose relation PostgreSQL orders.
    pub(super) unsafe fn for_upper_stage(
        root: *mut pg_sys::PlannerInfo,
        last: UpperStage,
    ) -> Option<Self> {
        if unsafe { QueryShape::of_level(&*root) }.last_upper_stage() != Some(last) {
            return None;
        }
        unsafe { Self::of_level(root) }
    }

    /// `None` with a key the engine cannot order by: a volatile one, which
    /// only its own target-list entry may compute
    /// (`get_eclass_for_sort_expr`), one of a user-defined operator family, or
    /// one whose [`SortOperator::may_order`] rejects its comparison type or
    /// collation. No key without canonical pathkeys.
    ///
    /// Each canonical pathkey is matched to the ORDER BY clause it came
    /// from: `standard_qp_callback` builds `sort_pathkeys` from the clauses
    /// in order (`make_pathkeys_for_sortclauses`), and a clause's own
    /// canonical pathkey, built the same way, is the next one unless a
    /// constant or an earlier key's class makes it redundant
    /// (`pathkey_is_redundant`). The key compares by the operator of the
    /// class member the clause's entry matches (`em_datatype`).
    unsafe fn of_level(root: *mut pg_sys::PlannerInfo) -> Option<Self> {
        let pathkeys = unsafe { (*root).sort_pathkeys };
        let count = unsafe { pg_sys::list_length(pathkeys) } as usize;
        let clauses = unsafe { (*(*root).parse).sortClause };
        let targets = unsafe { (*root).processed_tlist };
        let mut keys = Vec::with_capacity(count);
        for index in 0..unsafe { pg_sys::list_length(clauses) } {
            if keys.len() == count {
                break;
            }
            let clause = unsafe { pg_sys::list_nth(clauses, index) };
            // get_sortgroupref_tle raises an ERROR rather than return NULL;
            // every ORDER BY clause has its entry.
            let target = unsafe {
                (*pg_sys::get_sortgroupref_tle(
                    (*clause.cast::<pg_sys::SortGroupClause>()).tleSortGroupRef,
                    targets,
                ))
                .expr
            };
            let clause_keys = unsafe {
                pg_sys::make_pathkeys_for_sortclauses(
                    root,
                    pg_sys::lappend(ptr::null_mut(), clause),
                    targets,
                )
            };
            let pathkey = unsafe { pg_sys::list_nth(pathkeys, keys.len() as c_int) };
            if unsafe { pg_sys::list_length(clause_keys) } == 0
                || unsafe { pg_sys::list_nth(clause_keys, 0) } != pathkey
            {
                continue;
            }
            let pathkey = unsafe { &*pathkey.cast::<pg_sys::PathKey>() };
            let eclass = pathkey.pk_eclass;
            if unsafe { (*eclass).ec_has_volatile } {
                return None;
            }
            let member = unsafe {
                pg_sys::find_ec_member_matching_expr(eclass, target, ptr::null_mut())
            };
            if member.is_null() {
                return None;
            }
            let operator = SortOperator {
                type_oid: unsafe { (*member).em_datatype },
                family: PgOrderingFamily::of_builtin(pathkey.pk_opfamily)?,
                collation: unsafe { (*eclass).ec_collation },
            };
            if !unsafe { operator.may_order() } {
                return None;
            }
            keys.push(OrderingKey {
                target,
                direction: PgOrderingDirection::from_path_key(pathkey)?,
                nulls_first: pathkey.pk_nulls_first,
                operator,
            });
        }
        (keys.len() == count).then_some(Self { pathkeys, keys })
    }

    /// Whether the level's rows must be sorted: PostgreSQL sorts a path
    /// without its pathkeys.
    pub(super) fn sorts(&self) -> bool {
        !self.keys.is_empty()
    }

    /// `output` sorted by the keys, each bound to the slot of its entry, or
    /// of the outermost layer of it, peeled of RelabelTypes, that is a slot,
    /// whose value `expressions` lowered in `scope`. `None` when a key reads
    /// no slot, or the engine cannot order a slot as PostgreSQL does.
    pub(super) unsafe fn bind(
        &self,
        expressions: &QueryExpressionPlanner,
        scope: ExpressionScope<'_>,
        output: SlotOutput,
    ) -> Option<OrderedOutput> {
        let slots = &output.slots;
        let keys = self
            .keys
            .iter()
            .map(|key| {
                let position = unsafe { Self::position(slots, key.target) }?;
                let slot = &slots[position];
                SortExpr::try_new(
                    OutputId::from_index(position),
                    QueryExpressionPlanner::expr_type(slot.expression),
                    expressions.execution_type(&slot.value, scope)?,
                    key.direction,
                    key.nulls_first,
                    key.operator,
                )
                .ok()
            })
            .collect::<Option<Box<[_]>>>()?;
        Some(OrderedOutput {
            output,
            keys,
            pathkeys: self.pathkeys,
        })
    }

    /// The position of the slot that is the outermost layer of `target`,
    /// peeled of RelabelTypes one at a time, that a slot is.
    unsafe fn position(
        slots: &[UpperSlot],
        mut target: *mut pg_sys::Expr,
    ) -> Option<usize> {
        loop {
            let found = slots.iter().position(|slot| unsafe {
                PgExprRef::from_raw(slot.expression)
                    .structurally_equals(PgExprRef::from_raw(target))
            });
            if found.is_some() {
                return found;
            }
            if unsafe { (*target).type_ } != pg_sys::NodeTag::T_RelabelType {
                return None;
            }
            target = unsafe { (*target.cast::<pg_sys::RelabelType>()).arg };
        }
    }
}
