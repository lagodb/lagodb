//! The outputs a query-offload candidate offers, and which evaluator
//! computes each one's projection.
//!
//! The engine and PostgreSQL evaluate expressions apart, and each value
//! follows the semantics of the evaluator computing it, which may differ
//! where the semantics document allows. One projection has one evaluator:
//! either PostgreSQL projects the path target over the stage outputs the
//! engine computes, or, on the path that feeds the level's ORDERED stage,
//! the engine computes every entry of the final target, which PostgreSQL's
//! projection reads whole (`fix_upper_expr`): PostgreSQL then projects the
//! final target onto that path, which computes it as a projection-capable
//! path (`apply_scanjoin_target_to_paths`, `create_ordered_paths`,
//! `create_projection_plan`). PostgreSQL sorts any other path itself, and
//! may evaluate entries above its Sort (`make_sort_input_target`), so that
//! path keeps PostgreSQL's projection.
//!
//! Each path tries its outputs in order: the engine's projection first,
//! PostgreSQL's when the engine's fails to plan or to be admitted, so an
//! output the engine cannot execute leaves what PostgreSQL's projection
//! offloads as it was.

use lagodb_core::expr::pg::PgExprRef;
use lagodb_query::plan::{ExecutionExpr, SortExpr};
use pgrx::pg_sys;

use super::expression::{ExpressionDecline, ExpressionScope, QueryExpressionPlanner};
use super::query_ordering::QueryOrdering;
use super::relation_tree::UpperSlot;

/// One output contract of a query-offload CustomPath: the slots its output
/// Project emits, in order, the target it declares, the Project's row width,
/// PostgreSQL's cost of projecting the target over the slots, and how many
/// of the query's runtime values, the first ones, it reads.
#[derive(Clone)]
pub(super) struct SlotOutput {
    pub(super) slots: Vec<UpperSlot>,
    pub(super) path_target: *mut pg_sys::PathTarget,
    pub(super) width: i32,
    pub(super) postgres_projection_cost: pg_sys::QualCost,
    pub(super) runtime_values: usize,
    /// Whether PostgreSQL charges the expressions the output Project
    /// computes, as the target it projects over a relation's path.
    pub(super) projection_charged_by_postgres: bool,
}

impl SlotOutput {
    /// The output whose slots are `path_target`'s expressions, in order,
    /// whose width PostgreSQL already estimated.
    pub(super) const unsafe fn of_target(
        slots: Vec<UpperSlot>,
        path_target: *mut pg_sys::PathTarget,
        postgres_projection_cost: pg_sys::QualCost,
        runtime_values: usize,
    ) -> Self {
        Self {
            width: unsafe { (*path_target).width },
            slots,
            path_target,
            postgres_projection_cost,
            runtime_values,
            projection_charged_by_postgres: false,
        }
    }

    /// The output of `slots`, expressions of `root`'s level, whose width
    /// PostgreSQL estimates for a target of them (`set_pathtarget_cost_width`:
    /// a column's statistics, else its type's average width).
    pub(super) unsafe fn of_slots(
        root: *mut pg_sys::PlannerInfo,
        slots: Vec<UpperSlot>,
        path_target: *mut pg_sys::PathTarget,
        postgres_projection_cost: pg_sys::QualCost,
        runtime_values: usize,
    ) -> Self {
        let layout = unsafe { pg_sys::create_empty_pathtarget() };
        for slot in &slots {
            unsafe { pg_sys::add_column_to_pathtarget(layout, slot.expression, 0) };
        }
        let width =
            unsafe { (*pg_sys::set_pathtarget_cost_width(root, layout)).width };
        Self {
            slots,
            path_target,
            width,
            postgres_projection_cost,
            runtime_values,
            projection_charged_by_postgres: false,
        }
    }

    /// The output whose computed slots PostgreSQL charges as the target it
    /// projects over a relation's path (`create_projection_path`), per row
    /// the path returns; a sorted output computes them before its Sort
    /// returns a row and keeps their charge (`RelationPlanBuilder::output`).
    /// A Project that only forwards outputs computes nothing, and may be
    /// composed with the Project below it (`ProjectNode::compose_forwarding`),
    /// whose expressions PostgreSQL does not charge.
    #[must_use]
    pub(super) fn charged_by_postgres(mut self) -> Self {
        self.projection_charged_by_postgres = self.slots.iter().any(|slot| {
            !matches!(
                slot.value,
                ExecutionExpr::Output(_) | ExecutionExpr::DecimalOutput { .. }
            )
        });
        self
    }
}

/// The output contract of the path sorted by the level's ORDER BY.
pub(super) struct OrderedOutput {
    pub(super) output: SlotOutput,
    pub(super) keys: Box<[SortExpr]>,
    /// The level's canonical sort pathkeys (`root->sort_pathkeys`).
    pub(super) pathkeys: *mut pg_sys::List,
}

/// The outputs a candidate offers for each of its paths, in the order they
/// are tried.
pub(super) struct LevelOutputs {
    /// The unordered path's outputs.
    pub(super) base: Vec<SlotOutput>,
    /// The outputs of the path sorted by the level's ORDER BY.
    pub(super) ordered: Vec<OrderedOutput>,
}

impl LevelOutputs {
    /// The outputs of a level read through `ordering`, the level's ORDER BY
    /// when the path feeds its ORDERED stage, from `postgres`, the slots
    /// PostgreSQL projects the path target over, when that is sound
    /// ([`RelationTreePlanner::postgres_projection_is_sound`](super::relation_tree::RelationTreePlanner::postgres_projection_is_sound)),
    /// and `engine`, the final target's entries as slots
    /// ([`Self::engine_slots`]).
    ///
    /// The path that feeds the ORDERED stage with its pathkeys tries the
    /// engine's projection first: without an ORDER BY the unordered path,
    /// with one the ordered path, whose keys then read slots of
    /// PostgreSQL's projection. The unordered path below PostgreSQL's Sort
    /// keeps PostgreSQL's projection. When both
    /// projections emit the same slots PostgreSQL's evaluates nothing
    /// either, so the path offers the engine's alone.
    pub(super) unsafe fn select(
        ordering: Option<QueryOrdering>,
        expressions: &QueryExpressionPlanner,
        scope: ExpressionScope<'_>,
        postgres: Option<SlotOutput>,
        engine: Option<SlotOutput>,
    ) -> Self {
        let Some(ordering) = ordering else {
            return Self {
                base: postgres.into_iter().collect(),
                ordered: Vec::new(),
            };
        };
        // PostgreSQL's projection is the engine's next candidate unless it
        // emits the same slots.
        let distinct = |postgres: &SlotOutput| {
            !engine
                .as_ref()
                .is_some_and(|engine| Self::same_slots(engine, postgres))
        };
        if !ordering.sorts() {
            let postgres = postgres.filter(|postgres| distinct(postgres));
            return Self {
                base: engine.into_iter().chain(postgres).collect(),
                ordered: Vec::new(),
            };
        }
        let alternative = postgres
            .as_ref()
            .filter(|postgres| distinct(postgres))
            .cloned();
        let ordered = engine
            .into_iter()
            .chain(alternative)
            .filter_map(|output| unsafe { ordering.bind(expressions, scope, output) })
            .collect();
        Self {
            base: postgres.into_iter().collect(),
            ordered,
        }
    }

    /// Whether `engine` and `postgres` emit the same slots in order. A slot
    /// of the engine's projection equal to one of PostgreSQL's is that
    /// slot ([`Self::engine_slots`]), so equal expressions carry equal
    /// values.
    fn same_slots(engine: &SlotOutput, postgres: &SlotOutput) -> bool {
        engine.slots.len() == postgres.slots.len()
            && engine
                .slots
                .iter()
                .zip(&postgres.slots)
                .all(|(left, right)| unsafe {
                    PgExprRef::from_raw(left.expression)
                        .structurally_equals(PgExprRef::from_raw(right.expression))
                })
    }

    /// The slots of the final target's entries of `root`'s level, the
    /// engine's projection, lowered in `scope`. An entry reads the
    /// outermost layer of it, peeled of RelabelTypes, that is a slot of
    /// `slots`, PostgreSQL's projection's, or of an earlier entry, as
    /// PostgreSQL's projection reads a subexpression equal to a slot whole
    /// (`fix_upper_expr`). Otherwise the engine computes the outermost layer
    /// an input already computes, whose stage identity, such as a grouping
    /// set's NULLs, the entry keeps, or else the entry without its
    /// RelabelTypes, which PostgreSQL only relabels: entries that differ in
    /// a COLLATE alone read one value. A constant entry is left to
    /// PostgreSQL, which never reads one from a slot
    /// (`search_indexed_tlist_for_non_var`).
    ///
    /// `None`, with `expressions` unchanged, when the engine cannot compute
    /// every entry as one projection: an entry that is volatile, whose
    /// evaluations PostgreSQL counts per row it returns
    /// (`make_sort_input_target`), or a value that lowers only with
    /// PostgreSQL's fallback evaluation or has no engine output type. An
    /// output whose entry would hide a runtime value from its own binding
    /// fails to plan (`ScanTargetCollision::collides`), and the path tries
    /// its next one.
    pub(super) unsafe fn engine_slots(
        root: *mut pg_sys::PlannerInfo,
        expressions: &mut QueryExpressionPlanner,
        scope: ExpressionScope<'_>,
        slots: &[UpperSlot],
        nullable: impl Fn(&ExecutionExpr) -> bool,
    ) -> Option<Vec<UpperSlot>> {
        let targets = unsafe { (*root).processed_tlist };
        let mut entries: Vec<*mut pg_sys::Expr> = Vec::new();
        for index in 0..unsafe { pg_sys::list_length(targets) } {
            let entry = unsafe {
                (*pg_sys::list_nth(targets, index).cast::<pg_sys::TargetEntry>()).expr
            };
            if unsafe { (*entry).type_ } == pg_sys::NodeTag::T_Const
                || entries.iter().any(|&other| unsafe {
                    PgExprRef::from_raw(other)
                        .structurally_equals(PgExprRef::from_raw(entry))
                })
            {
                continue;
            }
            if unsafe { pg_sys::contain_volatile_functions(entry.cast()) } {
                return None;
            }
            entries.push(entry);
        }
        let engine = expressions
            .attempt(|planner| {
                let mut engine: Vec<UpperSlot> = Vec::new();
                for &entry in &entries {
                    let mut layer = entry;
                    loop {
                        if engine.iter().any(|slot| unsafe {
                            PgExprRef::from_raw(slot.expression)
                                .structurally_equals(PgExprRef::from_raw(layer))
                        }) {
                            break;
                        }
                        if let Some(slot) = slots.iter().find(|slot| unsafe {
                            PgExprRef::from_raw(slot.expression)
                                .structurally_equals(PgExprRef::from_raw(layer))
                        }) {
                            engine.push(slot.clone());
                            break;
                        }
                        if unsafe { (*layer).type_ } == pg_sys::NodeTag::T_RelabelType
                            && !unsafe { planner.resolves_output(layer, scope) }
                        {
                            layer =
                                unsafe { (*layer.cast::<pg_sys::RelabelType>()).arg };
                            continue;
                        }
                        let value =
                            unsafe { planner.lower_column_value(layer, scope) }?;
                        if value.has_postgres_fallback() {
                            return Err(
                                ExpressionDecline::UnsupportedPostgresFallback,
                            );
                        }
                        if planner.execution_type(&value, scope).is_none() {
                            return Err(ExpressionDecline::UnsupportedSemantics);
                        }
                        engine.push(UpperSlot {
                            expression: layer,
                            nullable: nullable(&value),
                            value,
                        });
                        break;
                    }
                }
                Ok(engine)
            })
            .ok()?;
        (!engine.is_empty()).then_some(engine)
    }
}
