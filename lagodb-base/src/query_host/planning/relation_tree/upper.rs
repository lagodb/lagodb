//! The upper stages of one query level over its scan/join relation.
//!
//! PostgreSQL plans a query level's scan/join relation and then its upper
//! relations in a fixed order (`grouping_planner`, `UpperRelationKind`):
//! grouping with its HAVING filter, window functions with their run
//! conditions, then DISTINCT. Every query level a relation tree reads is
//! assembled here, in that order: the top level at each upper hook through
//! that hook's stage, and a subquery in FROM, a CTE body or a set operation
//! leaf through all of its stages. A stage reads only the stages below it:
//!
//! - Grouping is an Aggregate over the relation tree; a HAVING above
//!   grouping sets reads the keys each set nulls, as the Aggregate emits
//!   them.
//! - Windows are one Window node over the grouped or relation rows, which
//!   the engine splits by sort keys as DataFusion's `window_plan` does; their
//!   run conditions filter above them.
//! - DISTINCT is an Aggregate grouping by its targets over the stages below,
//!   as DataFusion plans it (`ReplaceDistinctWithAggregate`).
//!
//! Each stage numbers its outputs after every output the tree has defined,
//! so a stage that passes its input's outputs through, such as a Window over
//! a CTE reference, emits disjoint ones. Each stage's row estimate is
//! PostgreSQL's for its upper relation.

use std::ffi::c_int;
use std::ptr;

use lagodb_core::expr::pg::PgExprRef;
use lagodb_core::query_contract::{OutputId, ScalarId};
use lagodb_query::plan::{ExecutionExpr, ProjectExpr};
use pgrx::pg_sys;

use super::node::HavingScalar;
use super::subquery::{DerivedEstimate, DerivedExit};
use super::{PlannedRelationTree, RelationNode, RelationTreePlanner};
use crate::query_host::planning::aggregate_stage::{
    AggregateParts, AggregateStageBuilder,
};
use crate::query_host::planning::expression::{
    ExpressionScope, OutputValue, PredicateDomain, QueryExpressionPlanner,
};
use crate::query_host::planning::level_output::{LevelOutputs, SlotOutput};
use crate::query_host::planning::planned_query::PlannedQuery;
use crate::query_host::planning::query_ordering::QueryOrdering;
use crate::query_host::planning::query_shape::QueryShape;
use crate::query_host::planning::upper_catalog::UpperOutputCatalog;
use crate::query_host::planning::window_stage::WindowStageBuilder;

/// The last upper stage a reader of a query level needs, in PostgreSQL's
/// order.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::query_host::planning) enum UpperStage {
    /// Grouping and HAVING (`UPPERREL_GROUP_AGG`).
    GroupAgg,
    /// Window functions and their run conditions (`UPPERREL_WINDOW`).
    Window,
    /// DISTINCT (`UPPERREL_DISTINCT`).
    Distinct,
}

impl UpperStage {
    /// The stage PostgreSQL's upper relation `kind` ends with.
    pub(in crate::query_host::planning) const fn for_upper_rel(
        kind: pg_sys::UpperRelationKind::Type,
    ) -> Option<Self> {
        match kind {
            pg_sys::UpperRelationKind::UPPERREL_GROUP_AGG => Some(Self::GroupAgg),
            pg_sys::UpperRelationKind::UPPERREL_WINDOW => Some(Self::Window),
            pg_sys::UpperRelationKind::UPPERREL_DISTINCT => Some(Self::Distinct),
            _ => None,
        }
    }

    const fn upper_rel(self) -> pg_sys::UpperRelationKind::Type {
        match self {
            Self::GroupAgg => pg_sys::UpperRelationKind::UPPERREL_GROUP_AGG,
            Self::Window => pg_sys::UpperRelationKind::UPPERREL_WINDOW,
            Self::Distinct => pg_sys::UpperRelationKind::UPPERREL_DISTINCT,
        }
    }

    /// PostgreSQL's row estimate of `root`'s upper relation for this stage:
    /// its cheapest path's, or, at the hook building the relation's paths,
    /// its first path's.
    unsafe fn rows(self, root: *mut pg_sys::PlannerInfo) -> Option<f64> {
        let relation = unsafe {
            pg_sys::fetch_upper_rel(root, self.upper_rel(), ptr::null_mut())
        };
        let path = unsafe { (*relation).cheapest_total_path };
        let path = if path.is_null() {
            let paths = unsafe { (*relation).pathlist };
            if paths.is_null() {
                return None;
            }
            unsafe { pg_sys::list_nth(paths, 0) }.cast::<pg_sys::Path>()
        } else {
            path
        };
        Some(unsafe { (*path).rows })
    }
}

/// A query level's upper stages over its relation tree, and the values they
/// compute for the expressions above them.
struct UpperRelation {
    node: RelationNode,
    /// `None` when the level has no upper stage: its rows are its relation
    /// tree's.
    catalog: Option<UpperOutputCatalog>,
    /// The aggregate outputs that are never NULL, such as `count(*)`.
    non_null: Vec<OutputId>,
    /// Whether a grouping or DISTINCT stage of the level groups by a key
    /// the engine compares as a float (`AggregateParts::groups_floats`).
    float_keys: bool,
}

impl UpperRelation {
    fn scalar_scope(&self, root: *mut pg_sys::PlannerInfo) -> ExpressionScope<'_> {
        match &self.catalog {
            Some(catalog) => catalog.scalar_scope(root),
            None => ExpressionScope::scalar(root),
        }
    }
}

/// One value of the top-level CustomScan's tuple: a target subexpression
/// the engine computes, over which PostgreSQL projects the path target.
#[derive(Clone)]
pub(in crate::query_host::planning) struct UpperSlot {
    pub(in crate::query_host::planning) expression: *mut pg_sys::Expr,
    pub(in crate::query_host::planning) value: ExecutionExpr,
    pub(in crate::query_host::planning) nullable: bool,
}

/// The top level's stages through one hook's stage, with the outputs of its
/// CustomScan.
pub(in crate::query_host::planning) struct PlannedUpperQuery {
    pub(in crate::query_host::planning) tree: PlannedRelationTree,
    pub(in crate::query_host::planning) outputs: LevelOutputs,
}

impl RelationTreePlanner {
    /// The top level of `root` through `last`, over its final scan/join
    /// relation, with the outputs of a path declaring `path_target`
    /// (`LevelOutputs`).
    ///
    /// Under PostgreSQL's projection the output emits the slots
    /// `path_target` reads: a target equal to a stage's value is one slot;
    /// any other target reads the grouping expressions, Aggrefs,
    /// GroupingFuncs, WindowFuncs and columns PostgreSQL projects it over
    /// (`set_customscan_references`), each computed once. Its PathTarget
    /// cost charges that work (`set_pathtarget_cost_width`, Aggrefs and
    /// WindowFuncs free like Vars); above DISTINCT the slots are the
    /// targets. With `ordering`, the level's ORDER BY, the engine's
    /// projection emits the final target's entries
    /// ([`LevelOutputs::engine_slots`]), which PostgreSQL projects onto the
    /// path in place of the path target.
    pub(in crate::query_host::planning) unsafe fn build_upper_query(
        root: *mut pg_sys::PlannerInfo,
        last: UpperStage,
        path_target: *mut pg_sys::PathTarget,
        ordering: Option<QueryOrdering>,
    ) -> Option<PlannedUpperQuery> {
        let scan_join_rel = unsafe { Self::find_final_relation(root) }?;
        let (mut planner, input) =
            unsafe { Self::for_upper_input(root, scan_join_rel) }?;
        let targets = unsafe { Self::list_expressions((*path_target).exprs) };
        let width = unsafe { (*path_target).width };
        let upper = unsafe {
            planner.build_upper_stages(root, input, last, &targets, width)
        }?;
        // PostgreSQL proves a subquery's rows distinct from its GROUP BY or
        // DISTINCT (`rel_is_distinct_for`), and a join it executes over them
        // stops at the first match (`inner_unique`) or becomes an inner join
        // (`reduce_unique_semijoins`). Engine keys compared as floats leave
        // one row per NaN bit pattern, all equal to PostgreSQL. A relation
        // tree that imports the level instead joins with the engine's
        // equality, the one its grouping keeps rows distinct by.
        if upper.float_keys && !unsafe { (*root).parent_root }.is_null() {
            return None;
        }
        let scope = upper.scalar_scope(root);
        let nullable = |value: &ExecutionExpr| {
            !matches!(
                value,
                ExecutionExpr::Output(output) | ExecutionExpr::DecimalOutput { output, .. }
                    if upper.non_null.contains(output)
            )
        };
        let mut slots: Vec<UpperSlot> = Vec::new();
        for &target in &targets {
            let read = match &upper.catalog {
                Some(catalog) => unsafe { catalog.reads(target) },
                None => unsafe {
                    Self::list_expressions(pg_sys::pull_var_clause(
                        target.cast(),
                        (pg_sys::PVC_INCLUDE_AGGREGATES
                            | pg_sys::PVC_INCLUDE_WINDOWFUNCS
                            | pg_sys::PVC_INCLUDE_PLACEHOLDERS)
                            as c_int,
                    ))
                },
            };
            for expression in read {
                if slots.iter().any(|slot| unsafe {
                    PgExprRef::from_raw(slot.expression)
                        .structurally_equals(PgExprRef::from_raw(expression))
                }) {
                    continue;
                }
                let value =
                    unsafe { planner.expressions.lower(expression.cast(), scope) }
                        .ok()?;
                slots.push(UpperSlot {
                    expression,
                    nullable: nullable(&value),
                    value,
                });
            }
        }
        if slots.is_empty() {
            return None;
        }
        let sound = unsafe {
            Self::postgres_projection_is_sound(
                root,
                ptr::null_mut(),
                &planner.expressions,
            )
        };
        let postgres_values = planner.expressions.runtime_value_count();
        let engine = ordering
            .as_ref()
            .and_then(|_| unsafe {
                LevelOutputs::engine_slots(
                    root,
                    &mut planner.expressions,
                    scope,
                    &slots,
                    nullable,
                )
            })
            .map(|engine| unsafe {
                SlotOutput::of_slots(
                    root,
                    engine,
                    path_target,
                    PlannedQuery::NO_POSTGRES_PROJECTION,
                    planner.expressions.runtime_value_count(),
                )
            });
        let postgres_projection_cost = if last == UpperStage::Distinct {
            PlannedQuery::NO_POSTGRES_PROJECTION
        } else {
            unsafe { (*path_target).cost }
        };
        let postgres = sound.then(|| unsafe {
            SlotOutput::of_slots(
                root,
                slots,
                path_target,
                postgres_projection_cost,
                postgres_values,
            )
        });
        let outputs = unsafe {
            LevelOutputs::select(
                ordering,
                &planner.expressions,
                scope,
                postgres,
                engine,
            )
        };
        Some(PlannedUpperQuery {
            tree: planner.finish(upper.node)?,
            outputs,
        })
    }

    /// The query of `subroot` read as a derived relation by `targets`, its
    /// target list entries by column number: every upper stage it has over
    /// its relation tree, then the exit `exit` calls for, with the output
    /// each column reads.
    pub(super) unsafe fn build_upper_relation(
        &mut self,
        subroot: *mut pg_sys::PlannerInfo,
        targets: &[(pg_sys::AttrNumber, *mut pg_sys::Expr)],
        exit: DerivedExit,
        estimate: DerivedEstimate,
        allow_mark: bool,
    ) -> Option<(RelationNode, Vec<(pg_sys::AttrNumber, OutputValue)>)> {
        let input = unsafe { self.build_scope_subtree(subroot, None, allow_mark) }?;
        let reads = targets
            .iter()
            .map(|&(_, target)| target)
            .collect::<Vec<_>>();
        let upper = unsafe {
            self.build_upper_stages(
                subroot,
                input,
                UpperStage::Distinct,
                &reads,
                estimate.width,
            )
        }?;
        let scope = upper.scalar_scope(subroot);
        // Every output below the exit is known now: new outputs follow them.
        // Without a forced exit, the exit forwards each output read directly
        // once, beside the computed values.
        let mut outputs = Vec::with_capacity(targets.len());
        let mut forwarded: Vec<ProjectExpr> = Vec::new();
        let mut computed = Vec::new();
        for &(attno, target) in targets {
            let value =
                unsafe { self.expressions.lower_column_value(target, scope) }.ok()?;
            let direct = match &value {
                // A target equal to an output up to its type label.
                ExecutionExpr::Output(output)
                | ExecutionExpr::DecimalOutput { output, .. } => upper
                    .catalog
                    .as_ref()
                    .and_then(|catalog| catalog.output_value(*output)),
                _ => None,
            };
            let Some(direct) = direct else {
                let value_type = QueryExpressionPlanner::expr_type(target);
                let output = self.allocate_output();
                let column = if value_type.type_oid == pg_sys::BPCHAROID {
                    OutputValue::with_bpchar_width(
                        output,
                        value_type,
                        self.expressions.bpchar_width(&value, scope),
                    )
                } else {
                    // A NUMERIC runtime value, bare or a CASE/COALESCE over
                    // runtime values alone, has no execution type of its own,
                    // so it is never an engine output.
                    let execution_type =
                        self.expressions.execution_type(&value, scope)?;
                    OutputValue::new(output, value_type, execution_type)
                };
                computed.push(ProjectExpr::new(value, value_type, output, true));
                outputs.push((attno, column));
                continue;
            };
            let value_type = direct.value_type();
            // The output as its consumers read it, in its fixed decimal type
            // if it has one, so a predicate moved through the projection
            // reads the same value ([`OutputValue::value`]).
            let forward = direct.value().clone();
            if exit == DerivedExit::Always {
                let output = self.allocate_output();
                computed.push(ProjectExpr::new(forward, value_type, output, true));
                outputs.push((attno, direct.rebound(output)));
                continue;
            }
            if !forwarded
                .iter()
                .any(|expression| expression.output() == direct.output())
            {
                forwarded.push(ProjectExpr::new(
                    forward,
                    value_type,
                    direct.output(),
                    true,
                ));
            }
            outputs.push((attno, direct.rebound(direct.output())));
        }
        // A level without stages reads its relation's columns, so every
        // target enters `computed`; when `targets` is empty (a constant-only
        // projection above the derived relation), keep `upper.node` directly
        // rather than emitting an empty Project.
        let needs_exit = exit == DerivedExit::Always || !computed.is_empty();
        let node = if needs_exit {
            forwarded.append(&mut computed);
            RelationNode::Project {
                input: Box::new(upper.node),
                expressions: forwarded.into_boxed_slice(),
                estimated_width: estimate.width,
            }
        } else {
            upper.node
        };
        Some((node, outputs))
    }

    /// The upper stages of `root`'s query level through `last` over
    /// `input`, its relation tree, computing what `reads` read above them.
    /// `width` is PostgreSQL's estimate of the level's rows.
    unsafe fn build_upper_stages(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        input: RelationNode,
        last: UpperStage,
        reads: &[*mut pg_sys::Expr],
        width: i32,
    ) -> Option<UpperRelation> {
        let parse = unsafe { &*(*root).parse };
        let shape = unsafe { QueryShape::of_level(&*root) };
        let windows = last >= UpperStage::Window && parse.hasWindowFuncs;
        let distinct =
            last == UpperStage::Distinct && !parse.distinctClause.is_null();
        // A DISTINCT compares every target it names, read above or not.
        let mut reads = reads.to_vec();
        if distinct {
            reads.extend(
                unsafe { Self::output_targets(parse.targetList) }
                    .map(|(_, target)| target),
            );
        }
        let mut upper = UpperRelation {
            node: input,
            catalog: None,
            non_null: Vec::new(),
            float_keys: false,
        };
        if shape.groups() {
            let mut referenced = reads.clone();
            if windows {
                referenced
                    .extend(unsafe { WindowStageBuilder::key_expressions(root) });
                referenced
                    .extend(unsafe { WindowStageBuilder::run_conditions(root) });
            }
            upper = unsafe { self.build_grouping_stage(root, upper, &referenced) }?;
        }
        if windows {
            upper = unsafe { self.build_window_stage(root, upper, &reads, width) }?;
        }
        if distinct {
            upper = unsafe { self.build_distinct_stage(root, upper) }?;
        }
        Some(upper)
    }

    /// The Aggregate of the level's GROUP BY over `input`, with the Aggrefs
    /// `reads` and its HAVING read, and the HAVING filter above it, with the
    /// scalar InitPlans the HAVING alone reads that the tree computes
    /// (`init_plan`).
    unsafe fn build_grouping_stage(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        input: UpperRelation,
        reads: &[*mut pg_sys::Expr],
    ) -> Option<UpperRelation> {
        let having_qual = unsafe { (*(*root).parse).havingQual };
        let rows = input.node.estimated_rows();
        let init_plans = unsafe { self.build_having_init_plans(root) }?;
        let first_output = self.next_output;
        let mut stage =
            AggregateStageBuilder::new(root, &mut self.expressions, first_output);
        unsafe { stage.add_query_groups() }?;
        let groups = unsafe { stage.estimate_query_groups(rows) };
        let finest_groups = unsafe { stage.estimate_finest_groups(rows) };
        let mut scalars = Vec::with_capacity(init_plans.len());
        for plan in init_plans {
            scalars.push((plan.plan_id, plan.node, plan.value.output()));
            stage.add_scalar(plan.parameter, plan.value);
        }
        for &expression in reads {
            unsafe { stage.add_referenced_aggregates(expression.cast()) }?;
        }
        // When `reads` is empty on an ungrouped scalar aggregate (for example
        // an appendrel member projecting only constants above `SELECT count(*)
        // FROM t`), both `groups` and `aggregates` stay empty and
        // `AggregateNode::new` cleanly declines (`EmptyAggregate`) instead of
        // dropping the 1-row scalar-aggregate cardinality or adding a dummy
        // aggregate.
        let having = if having_qual.is_null() {
            None
        } else {
            Some(unsafe { stage.lower_having(having_qual) }?)
        };
        let catalog = stage.catalog();
        self.next_output = first_output + stage.output_count();
        let parts = stage.into_parts()?;
        // PostgreSQL builds no equivalence class from a level's own HAVING:
        // `subquery_planner` moves a clause without aggregates to WHERE. A
        // nested level's HAVING also holds the restrictions its parent
        // pushed into it (`subquery_push_qual`), which read as written ones.
        if !having_qual.is_null()
            && !unsafe { (*root).parent_root }.is_null()
            && !unsafe { self.keeps_equivalences(root, having_qual) }
        {
            return None;
        }
        let non_null = parts.non_null_outputs().collect();
        let float_keys = parts.groups_floats();
        let split = finest_groups.and_then(|finest_groups| {
            self.split_grouping_sets(&parts, rows, finest_groups)
        });
        let mut node = match split {
            Some((finest, sets, finest_groups)) => RelationNode::aggregate(
                RelationNode::aggregate(input.node, finest, finest_groups),
                sets,
                groups,
            ),
            None => {
                let (input, parts) =
                    unsafe { self.eager_aggregate(root, input.node, parts) };
                RelationNode::aggregate(input, parts, groups)
            }
        };
        if let Some(predicate) = having {
            let estimated_rows = unsafe { UpperStage::GroupAgg.rows(root) }?;
            // A scalar's position among the InitPlans the tree computes
            // identifies it across the fragment.
            let scalars = scalars
                .into_iter()
                .map(|(plan_id, node, output)| {
                    let id = ScalarId::from_index(self.init_plans.len());
                    self.init_plans.push(plan_id);
                    HavingScalar { id, node, output }
                })
                .collect();
            node = RelationNode::Having {
                input: Box::new(node),
                predicate,
                scalars,
                estimated_rows,
            };
        }
        Some(UpperRelation {
            node,
            catalog: Some(catalog),
            non_null,
            float_keys,
        })
    }

    /// The level's grouping-set aggregate `parts` over `rows` input rows in
    /// two stages ([`AggregateParts::split_grouping_sets`]), with the first
    /// stage's `finest_groups` estimated groups, when they hash fewer rows.
    /// The engine computes most grouping sets from each other
    /// (`GroupingCascade`) and hashes each input row once. For the others, such
    /// as sets under an AVG, it hashes each input row once per set, `K * N` for
    /// `K` sets; the two stages hash each input row once into the finest
    /// groups, and each of their `G` groups once per set, `N + K * G`.
    fn split_grouping_sets(
        &mut self,
        parts: &AggregateParts,
        rows: f64,
        finest_groups: f64,
    ) -> Option<(AggregateParts, AggregateParts, f64)> {
        let sets = parts.grouping_set_passes()? as f64;
        if rows + sets * finest_groups >= sets * rows {
            return None;
        }
        let (finest, grouped) =
            self.with_outputs(|allocate| parts.split_grouping_sets(allocate))?;
        Some((finest, grouped, finest_groups))
    }

    /// The Window over `input` computing the WindowFuncs `reads` and the run
    /// conditions read, and the run conditions above it.
    unsafe fn build_window_stage(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        input: UpperRelation,
        reads: &[*mut pg_sys::Expr],
        width: i32,
    ) -> Option<UpperRelation> {
        let first_output = self.next_output;
        let mut windows =
            WindowStageBuilder::new(root, input.catalog.as_ref(), first_output);
        for &expression in reads {
            unsafe {
                windows
                    .add_referenced_windows(&mut self.expressions, expression.cast())
            }?;
        }
        let rows = input.node.estimated_rows();
        let run_conditions =
            unsafe { windows.add_run_conditions(&mut self.expressions, rows) }?;
        self.next_output = first_output + windows.output_count();
        let (calls, entries) = windows.into_parts();
        let catalog = UpperOutputCatalog::over(entries, input.catalog);
        let mut node = input.node;
        if !calls.is_empty() {
            let scope = catalog.predicate_scope(root, PredicateDomain::Exact);
            let mut conditions = Vec::with_capacity(run_conditions.len());
            for condition in run_conditions {
                conditions.push(
                    unsafe { self.expressions.lower(condition.cast(), scope) }
                        .ok()?,
                );
                if !unsafe { self.keeps_equivalences(root, condition.cast()) } {
                    return None;
                }
            }
            node = RelationNode::Window {
                input: Box::new(node),
                calls,
                estimated_rows: rows,
                estimated_width: width,
            };
            if !conditions.is_empty() {
                node = RelationNode::Filter {
                    input: Box::new(node),
                    predicates: conditions,
                    estimated_rows: unsafe { UpperStage::Window.rows(root) }?,
                };
            }
        }
        Some(UpperRelation {
            node,
            catalog: Some(catalog),
            non_null: input.non_null,
            float_keys: input.float_keys,
        })
    }

    /// The Aggregate grouping by the level's DISTINCT targets over `input`.
    /// Above it only those targets are read.
    unsafe fn build_distinct_stage(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        input: UpperRelation,
    ) -> Option<UpperRelation> {
        let rows = unsafe { UpperStage::Distinct.rows(root) }?;
        let first_output = self.next_output;
        let mut stage = match &input.catalog {
            Some(catalog) => AggregateStageBuilder::over(
                root,
                &mut self.expressions,
                catalog,
                first_output,
            ),
            None => {
                AggregateStageBuilder::new(root, &mut self.expressions, first_output)
            }
        };
        unsafe { stage.add_distinct_groups() }?;
        let catalog = stage.catalog();
        self.next_output = first_output + stage.output_count();
        let parts = stage.into_parts()?;
        Some(UpperRelation {
            float_keys: input.float_keys || parts.groups_floats(),
            node: RelationNode::aggregate(input.node, parts, rows),
            catalog: Some(catalog),
            non_null: Vec::new(),
        })
    }

    /// The output columns of a query, its non-junk targets in order, each
    /// with its column number and expression.
    ///
    /// # Safety
    ///
    /// `target_list` must be a live target list that outlives the iterator.
    pub(super) unsafe fn output_targets(
        target_list: *mut pg_sys::List,
    ) -> impl Iterator<Item = (pg_sys::AttrNumber, *mut pg_sys::Expr)> {
        (0..unsafe { pg_sys::list_length(target_list) }).filter_map(move |index| {
            let target = unsafe {
                &*pg_sys::list_nth(target_list, index).cast::<pg_sys::TargetEntry>()
            };
            (!target.resjunk).then_some((target.resno, target.expr))
        })
    }

    pub(super) unsafe fn list_expressions(
        list: *mut pg_sys::List,
    ) -> Vec<*mut pg_sys::Expr> {
        (0..unsafe { pg_sys::list_length(list) })
            .map(|index| unsafe { pg_sys::list_nth(list, index) }.cast())
            .collect()
    }
}
