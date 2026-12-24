//! Planner relation-tree nodes and late scan materialization.

use std::ptr;

use lagodb_core::expr::{ColumnRef, ExprType};
use lagodb_core::query_contract::{
    CteId, OutputId, RelationInstanceId, ScalarId, ScanId,
};
use lagodb_query::plan::{
    CteDefinition, CteNode, CteScanNode, ExecutionExpr, FilterNode, JoinKey,
    JoinNode, JoinType, ProjectExpr, ProjectNode, QueryNode, RelationValueRef,
    ScalarSubquery, ScanNode, SetOperationKind, SetOperationNode, WindowCall,
    WindowNode,
};
use pgrx::pg_sys;

use super::super::aggregate_stage::AggregateParts;
use super::super::candidate::ScannableRelation;
use super::super::expression::{OutputValue, QueryExpressionPlanner};
use super::super::planned_query::{PlannedScanInput, PostgresInitPlans};
use super::super::table_scan_filter::TableScanFilter;

pub(in crate::query_host::planning) struct PlannedRelationInput {
    pub(super) root: RelationNode,
    pub(super) scan_count: usize,
    /// The CTEs the tree reads, each before the ones whose bodies read it.
    pub(super) ctes: Vec<PlannedCte>,
    /// PostgreSQL's plan ids of the plans the tree consumes
    /// (`consumed_plans`).
    pub(super) consumed_plans: Box<[i32]>,
    pub(super) postgres_init_plans: PostgresInitPlans,
    /// PostgreSQL's plan ids of every CTE and InitPlan whose query the tree
    /// computes (`RelationTreePlanner::computed_plans`).
    pub(super) computed_plans: Box<[i32]>,
}

/// The relation input's query IR and what PostgreSQL's plan no longer
/// needs once the CustomScan computes it.
pub(in crate::query_host::planning) struct MaterializedRelation {
    pub(in crate::query_host::planning) node: QueryNode,
    pub(in crate::query_host::planning) scans: Box<[PlannedScanInput]>,
    pub(in crate::query_host::planning) consumed_plans: Box<[i32]>,
    pub(in crate::query_host::planning) postgres_init_plans: PostgresInitPlans,
    pub(in crate::query_host::planning) computed_plans: Box<[i32]>,
}

/// One CTE definition: its body, ending in its columns' outputs.
pub(in crate::query_host::planning) struct PlannedCte {
    pub(super) body: RelationNode,
    pub(super) columns: Box<[OutputValue]>,
    pub(super) estimated_rows: f64,
    pub(super) estimated_width: i32,
}

impl PlannedRelationInput {
    pub(in crate::query_host::planning) const fn scan_count(&self) -> usize {
        self.scan_count
    }

    /// The relation tree's IR, under a Cte node computing the CTEs it reads.
    pub(in crate::query_host::planning) fn materialize(
        self,
        expressions: &QueryExpressionPlanner,
    ) -> Option<MaterializedRelation> {
        let mut scans = Vec::with_capacity(self.scan_count);
        scans.resize_with(self.scan_count, || None);
        let definitions = self
            .ctes
            .into_iter()
            .map(|cte| {
                let outputs = cte.columns.iter().map(OutputValue::output).collect();
                CteDefinition::try_new(
                    cte.body.materialize(expressions, &mut scans)?,
                    outputs,
                    cte.estimated_rows,
                    cte.estimated_width,
                )
                .ok()
            })
            .collect::<Option<Box<[_]>>>()?;
        let mut node = self.root.materialize(expressions, &mut scans)?;
        if !definitions.is_empty() {
            node = QueryNode::Cte(CteNode::try_new(definitions, node).ok()?);
        }
        let scans = scans
            .into_iter()
            .collect::<Option<Vec<_>>>()?
            .into_boxed_slice();
        Some(MaterializedRelation {
            node,
            scans,
            consumed_plans: self.consumed_plans,
            postgres_init_plans: self.postgres_init_plans,
            computed_plans: self.computed_plans,
        })
    }
}

pub(super) enum RelationNode {
    Scan(RelationScan),
    Join {
        join_type: JoinType,
        left: Box<Self>,
        right: Box<Self>,
        keys: Vec<JoinKey>,
        on_filters: Vec<ExecutionExpr>,
        null_aware: bool,
        mark: Option<RelationMark>,
        /// Whether to build the right input even where it is the larger one
        /// ([`JoinNode::prefers_right_build`]).
        prefers_right_build: bool,
        estimated_key_rows: f64,
        estimated_rows: f64,
    },
    Filter {
        input: Box<Self>,
        predicates: Vec<ExecutionExpr>,
        estimated_rows: f64,
    },
    /// A query level's HAVING over its grouping Aggregate, with the scalar
    /// subqueries it reads that the tree computes.
    Having {
        input: Box<Self>,
        predicate: ExecutionExpr,
        scalars: Vec<HavingScalar>,
        estimated_rows: f64,
    },
    /// A query level's grouping or DISTINCT stage, or a decorrelated scalar
    /// subquery grouped by its correlation columns. Ancestors read only its
    /// outputs; its scans belong to the level's planner scope and are
    /// emitted to no ancestor.
    Aggregate {
        input: Box<Self>,
        parts: AggregateParts,
        estimated_rows: f64,
        estimated_width: i32,
    },
    /// A query level's windows over its grouped or relation rows. Like the
    /// aggregate, it belongs to the level's planner scope; ancestors read
    /// only its outputs, or its exit's.
    Window {
        input: Box<Self>,
        calls: Box<[WindowCall]>,
        estimated_rows: f64,
        estimated_width: i32,
    },
    /// The exit of a derived relation whose outer columns read values
    /// computed over its outputs. Ancestors read only its outputs, so an
    /// outer join NULL-extends the computed values with the subquery's row.
    Project {
        input: Box<Self>,
        expressions: Box<[ProjectExpr]>,
        estimated_width: i32,
    },
    /// A set operation over derived relations: exit projections of their
    /// own planner scopes, or nested set operations. Ancestors read only its
    /// outputs, one per column, each in the engine type of its
    /// `execution_types` entry, which every input's column has.
    SetOperation {
        kind: SetOperationKind,
        inputs: Vec<Self>,
        outputs: Box<[OutputId]>,
        execution_types: Box<[ExprType]>,
        estimated_rows: f64,
        estimated_width: i32,
    },
    /// One reference to a CTE definition of the tree, with an output per
    /// CTE column. Ancestors read only its outputs.
    CteScan {
        cte: CteId,
        instance: RelationInstanceId,
        outputs: Box<[OutputId]>,
        estimated_rows: f64,
        estimated_width: i32,
    },
    /// The boundary of a subquery or CTE RTE of this tree's planner scope. It names
    /// the RTE for the outer scope's selectivity estimation and is no
    /// operator of its own.
    Subquery {
        /// The planner of the scope whose range table has the RTE.
        root: *mut pg_sys::PlannerInfo,
        range_table_index: pg_sys::Index,
        input: Box<Self>,
    },
}

/// What a LeftMark join does with its mark.
#[derive(Clone, Copy)]
pub(super) enum RelationMark {
    /// `x IS NULL OR [NOT] x IN (subquery)`, which the join applies.
    Filter { null_test: ColumnRef, anti: bool },
    /// The mark as an output, read by a predicate above.
    Output(OutputId),
}

pub(super) struct RelationScan {
    pub(super) root: *mut pg_sys::PlannerInfo,
    pub(super) scan: ScanId,
    pub(super) relation: ScannableRelation,
    pub(super) filter: Option<RelationScanFilter>,
    /// Conjuncts a shared CTE's references imply (`shared_cte`), which hold
    /// on every row a reference keeps; the scan filters by them with its own
    /// filter.
    pub(super) derived_filter: Vec<ExecutionExpr>,
    pub(super) estimated_rows: f64,
}

pub(super) struct RelationScanFilter {
    pub(super) exact: ExecutionExpr,
    pub(super) source: *mut pg_sys::Node,
}

/// A scalar subquery a HAVING reads, computed by the tree: `node`'s one row,
/// whose value is its `output`.
pub(super) struct HavingScalar {
    pub(super) id: ScalarId,
    pub(super) node: RelationNode,
    pub(super) output: OutputId,
}

impl RelationScan {
    /// `column` of this scan as a Var of its planner's range table.
    pub(super) unsafe fn var(&self, column: ColumnRef) -> *mut pg_sys::Var {
        unsafe {
            pg_sys::makeVar(
                self.relation.range_table_index as i32,
                column.attno,
                column.declared_type.type_oid,
                column.declared_type.typmod,
                column.declared_type.collation,
                0,
            )
        }
    }

    /// PostgreSQL's estimate of the distinct values of `column` in the rows
    /// of the scan, or `None` when it has no statistics for them.
    pub(super) unsafe fn distinct_values(&self, column: ColumnRef) -> Option<f64> {
        let mut info = pg_sys::EstimationInfo::default();
        let values = unsafe {
            pg_sys::estimate_num_groups(
                self.root,
                pg_sys::lappend(ptr::null_mut(), self.var(column).cast()),
                self.estimated_rows,
                ptr::null_mut(),
                &raw mut info,
            )
        };
        (info.flags & pg_sys::SELFLAG_USED_DEFAULT == 0).then_some(values)
    }
}

impl RelationNode {
    pub(super) fn estimated_rows(&self) -> f64 {
        match self {
            Self::Scan(node) => node.estimated_rows,
            Self::Join { estimated_rows, .. } => *estimated_rows,
            Self::Filter { estimated_rows, .. }
            | Self::Having { estimated_rows, .. }
            | Self::Aggregate { estimated_rows, .. }
            | Self::Window { estimated_rows, .. } => *estimated_rows,
            Self::Project { input, .. } | Self::Subquery { input, .. } => {
                input.estimated_rows()
            }
            Self::SetOperation { estimated_rows, .. }
            | Self::CteScan { estimated_rows, .. } => *estimated_rows,
        }
    }

    /// Replace this node by `wrap` of it, such as a new parent over it.
    pub(super) fn wrap(&mut self, wrap: impl FnOnce(Self) -> Self) {
        let node = std::mem::replace(self, Self::placeholder());
        *self = wrap(node);
    }

    /// A node with no input and no output, which holds this node's place
    /// while [`Self::wrap`] builds its replacement.
    fn placeholder() -> Self {
        Self::SetOperation {
            kind: SetOperationKind::UnionAll,
            inputs: Vec::new(),
            outputs: Box::new([]),
            execution_types: Box::new([]),
            estimated_rows: 0.0,
            estimated_width: 0,
        }
    }

    /// Call `visit` with each input of this node, including the relations of
    /// the scalar subqueries a HAVING reads.
    pub(super) fn for_each_child(&self, visit: &mut dyn FnMut(&Self)) {
        match self {
            Self::Scan(_) | Self::CteScan { .. } => {}
            Self::Join { left, right, .. } => {
                visit(left);
                visit(right);
            }
            Self::Having { input, scalars, .. } => {
                visit(input);
                for scalar in scalars {
                    visit(&scalar.node);
                }
            }
            Self::Filter { input, .. }
            | Self::Aggregate { input, .. }
            | Self::Window { input, .. }
            | Self::Project { input, .. }
            | Self::Subquery { input, .. } => visit(input),
            Self::SetOperation { inputs, .. } => {
                for input in inputs {
                    visit(input);
                }
            }
        }
    }

    /// The scan `scan` among the scans this subtree emits.
    pub(super) fn find_scan(&self, scan: ScanId) -> Option<&RelationScan> {
        match self {
            Self::Scan(node) => (node.scan == scan).then_some(node),
            Self::Join { left, right, .. } => {
                left.find_scan(scan).or_else(|| right.find_scan(scan))
            }
            Self::Filter { input, .. } => input.find_scan(scan),
            Self::Having { .. }
            | Self::Aggregate { .. }
            | Self::Window { .. }
            | Self::Project { .. }
            | Self::SetOperation { .. }
            | Self::CteScan { .. }
            | Self::Subquery { .. } => None,
        }
    }

    /// An Aggregate over `input`, whose width is that of its outputs.
    pub(super) fn aggregate(
        input: Self,
        parts: AggregateParts,
        estimated_rows: f64,
    ) -> Self {
        let estimated_width = parts
            .output_types()
            .map(|value_type| unsafe {
                pg_sys::get_typavgwidth(value_type.type_oid, value_type.typmod)
            })
            .sum();
        Self::Aggregate {
            input: Box::new(input),
            parts,
            estimated_rows,
            estimated_width,
        }
    }

    pub(super) fn contains_join(&self) -> bool {
        match self {
            Self::Scan(_) | Self::CteScan { .. } => false,
            Self::Join { .. } => true,
            Self::Filter { input, .. }
            | Self::Having { input, .. }
            | Self::Aggregate { input, .. }
            | Self::Window { input, .. }
            | Self::Project { input, .. }
            | Self::Subquery { input, .. } => input.contains_join(),
            Self::SetOperation { inputs, .. } => {
                inputs.iter().any(Self::contains_join)
            }
        }
    }

    /// Whether this subtree emits columns belonging to `scan`.
    pub(super) fn emits(&self, scan: ScanId) -> bool {
        match self {
            Self::Scan(node) => node.scan == scan,
            Self::Join {
                join_type,
                left,
                right,
                ..
            } => left.emits(scan) || (join_type.emits_right() && right.emits(scan)),
            Self::Filter { input, .. } => input.emits(scan),
            Self::Having { .. }
            | Self::Aggregate { .. }
            | Self::Window { .. }
            | Self::Project { .. }
            | Self::SetOperation { .. }
            | Self::CteScan { .. }
            | Self::Subquery { .. } => false,
        }
    }

    /// Whether an outer join in this subtree NULL-extends the columns of
    /// `scan` it emits.
    pub(super) fn null_extends(&self, scan: ScanId) -> bool {
        match self {
            Self::Join {
                join_type,
                left,
                right,
                ..
            } => {
                (join_type.null_extends_left() && left.emits(scan))
                    || (join_type.null_extends_right() && right.emits(scan))
                    || left.null_extends(scan)
                    || right.null_extends(scan)
            }
            Self::Filter { input, .. } => input.null_extends(scan),
            // Columns of a scan pass through joins and filters only.
            Self::Scan(_)
            | Self::Having { .. }
            | Self::Aggregate { .. }
            | Self::Window { .. }
            | Self::Project { .. }
            | Self::SetOperation { .. }
            | Self::CteScan { .. }
            | Self::Subquery { .. } => false,
        }
    }

    /// Whether this subtree emits `output`, defined by an Aggregate in it.
    pub(super) fn emits_output(&self, output: OutputId) -> bool {
        match self {
            Self::Scan(_) => false,
            Self::Join {
                join_type,
                left,
                right,
                mark,
                ..
            } => {
                matches!(mark, Some(RelationMark::Output(mark)) if *mark == output)
                    || left.emits_output(output)
                    || (join_type.emits_right() && right.emits_output(output))
            }
            Self::Filter { input, .. }
            | Self::Having { input, .. }
            | Self::Subquery { input, .. } => input.emits_output(output),
            Self::Aggregate { parts, .. } => parts.defines(output),
            Self::Window { input, calls, .. } => {
                calls.iter().any(|call| call.output() == output)
                    || input.emits_output(output)
            }
            Self::Project { expressions, .. } => expressions
                .iter()
                .any(|expression| expression.output() == output),
            Self::SetOperation { outputs, .. } | Self::CteScan { outputs, .. } => {
                outputs.contains(&output)
            }
        }
    }

    /// Whether this subtree emits the value `value` reads.
    pub(super) fn emits_value(&self, value: RelationValueRef) -> bool {
        match value {
            RelationValueRef::Column(column) => self.emits(column.scan),
            RelationValueRef::Output { output, .. } => self.emits_output(output),
        }
    }

    /// `relids` with the RTIs of `root`'s range table this subtree reads.
    /// A SubPlan the tree lifts joins its own planner's relations, whose
    /// RTIs name another range table.
    pub(super) unsafe fn add_relids(
        &self,
        root: *mut pg_sys::PlannerInfo,
        mut relids: *mut pg_sys::Bitmapset,
    ) -> *mut pg_sys::Bitmapset {
        match self {
            Self::Scan(node) if node.root == root => unsafe {
                pg_sys::bms_add_member(relids, node.relation.range_table_index as i32)
            },
            Self::Join { left, right, .. } => {
                relids = unsafe { left.add_relids(root, relids) };
                unsafe { right.add_relids(root, relids) }
            }
            Self::Filter { input, .. } | Self::Having { input, .. } => unsafe {
                input.add_relids(root, relids)
            },
            Self::Subquery {
                root: scope,
                range_table_index,
                ..
            } if *scope == root => unsafe {
                pg_sys::bms_add_member(relids, *range_table_index as i32)
            },
            // The subquery's relids name its own planner's range table.
            Self::Scan(_)
            | Self::Subquery { .. }
            | Self::Aggregate { .. }
            | Self::Window { .. }
            | Self::Project { .. }
            | Self::SetOperation { .. }
            | Self::CteScan { .. } => relids,
        }
    }

    fn materialize(
        self,
        expressions: &QueryExpressionPlanner,
        scans: &mut [Option<PlannedScanInput>],
    ) -> Option<QueryNode> {
        match self {
            Self::Scan(scan) => {
                let columns = expressions.columns_for_scan(scan.scan);
                let projected_columns =
                    columns.iter().map(|column| column.attno).collect();
                // SAFETY: planning owns the live RelOptInfo, and PostgreSQL gives
                // every base relation a reltarget in build_simple_rel.
                let estimated_width =
                    unsafe { (*(*scan.relation.input_rel).reltarget).width };
                let (exact_filter, table_scan_filter) = match scan.filter {
                    Some(filter) => (
                        Some(filter.exact),
                        Some(TableScanFilter::new(filter.source)),
                    ),
                    None => (None, None),
                };
                let planned = PlannedScanInput {
                    scan: scan.scan,
                    root: scan.root,
                    input_rel: scan.relation.input_rel,
                    range_table_index: scan.relation.range_table_index,
                    range_table_entry: scan.relation.range_table_entry,
                    projected_columns,
                    table_scan_filter,
                    estimated_rows: scan.estimated_rows,
                };
                let destination = scans.get_mut(scan.scan.index())?;
                if destination.replace(planned).is_some() {
                    return None;
                }
                let derived_filter = Self::and(scan.derived_filter);
                Some(QueryNode::Scan(
                    ScanNode::new(
                        scan.scan,
                        columns.into_boxed_slice(),
                        exact_filter,
                        derived_filter,
                        scan.estimated_rows,
                        estimated_width,
                    )
                    .ok()?,
                ))
            }
            Self::Join {
                join_type,
                left,
                right,
                keys,
                on_filters,
                null_aware,
                mark,
                prefers_right_build,
                estimated_key_rows,
                estimated_rows,
            } => {
                let left = left.materialize(expressions, scans)?;
                let right = right.materialize(expressions, scans)?;
                let join =
                    if let Some(RelationMark::Filter { null_test, anti }) = mark {
                        let [key] = keys.as_slice() else {
                            return None;
                        };
                        JoinNode::new_filtered_mark_subplan(
                            left,
                            right,
                            *key,
                            null_test,
                            anti,
                            estimated_key_rows,
                            estimated_rows,
                        )
                        .ok()?
                    } else if let Some(RelationMark::Output(output)) = mark {
                        JoinNode::new_mark_output(
                            left,
                            right,
                            keys.into_boxed_slice(),
                            Self::and(on_filters),
                            output,
                            estimated_key_rows,
                            estimated_rows,
                        )
                        .ok()?
                    } else if null_aware {
                        let [key] = keys.as_slice() else {
                            return None;
                        };
                        JoinNode::new_null_aware_anti(
                            left,
                            right,
                            *key,
                            estimated_key_rows,
                            estimated_rows,
                        )
                        .ok()?
                    } else {
                        JoinNode::new(
                            join_type,
                            left,
                            right,
                            keys.into_boxed_slice(),
                            Self::and(on_filters),
                            estimated_key_rows,
                            estimated_rows,
                        )
                        .ok()?
                        .with_right_build_preference(prefers_right_build)
                    };
                Some(QueryNode::Join(join))
            }
            Self::Filter {
                input,
                predicates,
                estimated_rows,
            } => {
                let input = input.materialize(expressions, scans)?;
                match Self::and(predicates) {
                    Some(predicate) => Some(QueryNode::Filter(
                        FilterNode::new(input, predicate, estimated_rows).ok()?,
                    )),
                    None => Some(input),
                }
            }
            Self::Having {
                input,
                predicate,
                scalars,
                estimated_rows,
            } => {
                let scalars = scalars
                    .into_iter()
                    .map(|scalar| {
                        Some(ScalarSubquery::new(
                            scalar.id,
                            scalar.node.materialize(expressions, scans)?,
                            scalar.output,
                        ))
                    })
                    .collect::<Option<Box<[_]>>>()?;
                Some(QueryNode::Filter(
                    FilterNode::having(
                        input.materialize(expressions, scans)?,
                        predicate,
                        scalars,
                        estimated_rows,
                    )
                    .ok()?,
                ))
            }
            Self::Aggregate {
                input,
                parts,
                estimated_rows,
                estimated_width,
            } => Some(QueryNode::Aggregate(parts.into_node(
                input.materialize(expressions, scans)?,
                estimated_rows,
                estimated_width,
            )?)),
            Self::Window {
                input,
                calls,
                estimated_rows,
                estimated_width,
            } => Some(QueryNode::Window(
                WindowNode::try_new(
                    input.materialize(expressions, scans)?,
                    calls,
                    estimated_rows,
                    estimated_width,
                )
                .ok()?,
            )),
            Self::Project {
                input,
                expressions: projected,
                estimated_width,
            } => Some(QueryNode::Project(ProjectNode::compose_forwarding(
                input.materialize(expressions, scans)?,
                projected,
                estimated_width,
            ))),
            Self::SetOperation {
                kind,
                inputs,
                outputs,
                estimated_rows,
                estimated_width,
                ..
            } => {
                let inputs = inputs
                    .into_iter()
                    .map(|input| input.materialize(expressions, scans))
                    .collect::<Option<Box<[_]>>>()?;
                Some(QueryNode::SetOperation(
                    SetOperationNode::try_new(
                        kind,
                        inputs,
                        outputs,
                        estimated_rows,
                        estimated_width,
                    )
                    .ok()?,
                ))
            }
            Self::CteScan {
                cte,
                instance,
                outputs,
                estimated_rows,
                estimated_width,
            } => Some(QueryNode::CteScan(
                CteScanNode::try_new(
                    cte,
                    instance,
                    outputs,
                    estimated_rows,
                    estimated_width,
                )
                .ok()?,
            )),
            Self::Subquery { input, .. } => input.materialize(expressions, scans),
        }
    }

    fn and(mut expressions: Vec<ExecutionExpr>) -> Option<ExecutionExpr> {
        match expressions.len() {
            0 => None,
            1 => expressions.pop(),
            _ => Some(ExecutionExpr::And(expressions.into_boxed_slice())),
        }
    }
}
