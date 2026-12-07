//! Set operations in FROM imported as derived relations.
//!
//! PostgreSQL reads a set operation in FROM in one of two forms:
//!
//! - A UNION ALL of simple leaves is flattened into an appendrel of the
//!   outer query (`pull_up_simple_union_all`, prepjointree.c). Each member is
//!   a pulled-up leaf scanned as a relation of the outer scope, or a leaf
//!   subquery planned on its own; the parent's columns read each member's
//!   `translated_vars`, and its restrictions are each member's own
//!   (`apply_child_basequals`).
//! - Any other set operation stays a subquery whose subroot plans its
//!   `setOperations` tree, each leaf a subquery RTE of the subroot planned on
//!   its own (`recurse_set_operations`, prepunion.c).
//!
//! Both become a SetOperation node over the leaves' rows, each leaf ending in
//! a projection whose outputs are its columns in order. PostgreSQL coerces a
//! leaf column of another type than the operation's above the leaf
//! (`generate_setop_tlist`); here each column takes one engine type across
//! the leaves, and a leaf of another type converts its column at its exit
//! ([`coercion`]). A UNION's child of the same operation is flattened into
//! it as PostgreSQL's `plan_union_children` does, and INTERSECT ALL and
//! EXCEPT ALL are not imported.

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{ExecutionExpr, ProjectExpr, SetOperationKind};
use pgrx::pg_sys;

use super::subquery::{DerivedEstimate, DerivedExit};
use super::{RelationBinding, RelationNode, RelationTreePlanner};
use crate::query_host::planning::candidate::{AppendRelation, SubqueryRelation};
use crate::query_host::planning::expression::{
    ExpressionScope, OutputValue, QueryExpressionPlanner,
};
use crate::query_host::planning::planner_info::{AppendMember, PlannerInfoExt};
use crate::query_host::planning::query_shape::QueryShape;

mod coercion;

/// The rows of a derived relation, with the value each column reads in
/// column order.
pub(super) struct DerivedRows {
    pub(super) node: RelationNode,
    pub(super) columns: Vec<OutputValue>,
    pub(super) estimate: DerivedEstimate,
}

impl RelationTreePlanner {
    /// The set operation subquery `subquery` of `root`'s scope.
    pub(super) unsafe fn build_set_operation_subquery(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        subquery: SubqueryRelation,
    ) -> Option<RelationNode> {
        let rows = unsafe {
            self.build_set_operation_level(
                subquery.subroot,
                DerivedEstimate::of_subquery(subquery.input_rel),
            )
        }?;
        unsafe {
            self.import_derived_rows(
                root,
                subquery.range_table_index,
                subquery.input_rel,
                rows,
            )
        }
    }

    /// The UNION ALL appendrel `append` of `root`'s scope.
    pub(super) unsafe fn build_append_relation(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        append: AppendRelation,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        let read = unsafe { Self::read_columns(append.input_rel) }?;
        let types = read
            .iter()
            .map(|&column| QueryExpressionPlanner::expr_type(column.cast()))
            .collect::<Vec<_>>();
        let mut inputs: Vec<DerivedRows> = Vec::new();
        // A dummy member is empty; PostgreSQL's Append omits it.
        for member in unsafe { (*root).append_members(append.range_table_index) }? {
            if unsafe { pg_sys::is_dummy_rel(member.relation) } {
                continue;
            }
            inputs.push(unsafe {
                self.build_append_member(root, member, &read, allow_mark)
            }?);
        }
        let mut inputs = self.coerce_set_operation_inputs(&types, inputs)?;
        let estimate = unsafe { DerivedEstimate::of(append.input_rel) };
        let rows = match inputs.len() {
            0 => return None,
            1 => inputs.pop()?,
            _ => self.combine(SetOperationKind::UnionAll, &types, inputs, estimate),
        };
        // The members read only the columns read above the Append, by
        // position; the parent's Vars name them by attno.
        let mut columns = rows.columns.into_iter();
        let outputs = read
            .iter()
            .map(|&column| Some((unsafe { (*column).varattno }, columns.next()?)))
            .collect::<Option<Vec<_>>>()?;
        self.expressions.add_relation_outputs(
            root,
            append.range_table_index,
            outputs,
        )?;
        Some(RelationNode::Subquery {
            root,
            range_table_index: append.range_table_index,
            input: Box::new(rows.node),
        })
    }

    /// One member of an appendrel, reading the parent's `read` columns.
    unsafe fn build_append_member(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        member: AppendMember,
        read: &[*mut pg_sys::Var],
        allow_mark: bool,
    ) -> Option<DerivedRows> {
        let translated = unsafe { (*member.info).translated_vars };
        let mut targets = Vec::with_capacity(read.len());
        for &column in read {
            let attno = unsafe { (*column).varattno };
            let index = i32::from(attno) - 1;
            if index >= unsafe { pg_sys::list_length(translated) } {
                return None;
            }
            let expression =
                unsafe { pg_sys::list_nth(translated, index) }.cast::<pg_sys::Expr>();
            if expression.is_null() {
                return None;
            }
            targets.push((attno, expression));
        }
        let estimate = unsafe { DerivedEstimate::of(member.relation) };
        match self.binding(root, member.relid) {
            // A pulled-up leaf: its columns are expressions over its scan.
            Some(RelationBinding::Scan(binding)) => {
                let input =
                    unsafe { self.build_scan_in_scope(root, binding, allow_mark) }?;
                unsafe { self.project_rows(root, input, &targets, estimate) }
            }
            // A leaf subquery: its columns are Vars of the member naming its
            // targets. PostgreSQL pushes every member restriction it can into
            // the subquery (`set_subquery_pathlist`).
            None => {
                let relation = unsafe { &*member.relation };
                if relation.rtekind != pg_sys::RTEKind::RTE_SUBQUERY
                    || relation.subroot.is_null()
                    || !relation.lateral_relids.is_null()
                    || !relation.baserestrictinfo.is_null()
                {
                    return None;
                }
                let target_list = unsafe { (*(*relation.subroot).parse).targetList };
                let leaf_targets = targets
                    .iter()
                    .map(|&(_, expression)| {
                        if unsafe { (*expression).type_ } != pg_sys::NodeTag::T_Var {
                            return None;
                        }
                        let column = expression.cast::<pg_sys::Var>();
                        let (varno, attno) =
                            unsafe { ((*column).varno, (*column).varattno) };
                        if varno as pg_sys::Index != member.relid || attno <= 0 {
                            return None;
                        }
                        let target =
                            unsafe { pg_sys::get_tle_by_resno(target_list, attno) };
                        (!target.is_null())
                            .then(|| (attno, unsafe { (*target).expr }))
                    })
                    .collect::<Option<Vec<_>>>()?;
                unsafe {
                    self.build_query_rows(relation.subroot, &leaf_targets, estimate)
                }
            }
            _ => None,
        }
    }

    /// The set operation of `subroot`'s query level, read by a relation
    /// with PostgreSQL's `estimate`. The level is a scope with no relation
    /// of its own, so the InitPlans it holds, such as its CTEs', follow
    /// those of every level the CustomScan omits (`postgres_init_plans`).
    unsafe fn build_set_operation_level(
        &mut self,
        subroot: *mut pg_sys::PlannerInfo,
        estimate: DerivedEstimate,
    ) -> Option<DerivedRows> {
        unsafe { self.add_scope(subroot, Vec::new(), None) }?;
        let statement = unsafe { (*(*subroot).parse).setOperations };
        unsafe { self.build_set_operation(subroot, statement.cast(), Some(estimate)) }
    }

    /// The set operation `statement` of `subroot`'s query; `estimate` is
    /// PostgreSQL's for the relation reading it, if one does.
    unsafe fn build_set_operation(
        &mut self,
        subroot: *mut pg_sys::PlannerInfo,
        statement: *mut pg_sys::SetOperationStmt,
        estimate: Option<DerivedEstimate>,
    ) -> Option<DerivedRows> {
        let statement_ref = unsafe { &*statement };
        let kind = Self::set_operation_kind(statement_ref)?;
        let types = unsafe { Self::column_types(statement_ref) }?;
        let mut members = Vec::new();
        unsafe { Self::collect_members(statement_ref, kind, &mut members) };
        let mut inputs: Vec<DerivedRows> = Vec::with_capacity(members.len());
        for member in members {
            let rows = match unsafe { (*member).type_ } {
                pg_sys::NodeTag::T_RangeTblRef => unsafe {
                    self.build_set_operation_leaf(
                        subroot,
                        (*member.cast::<pg_sys::RangeTblRef>()).rtindex,
                    )
                },
                pg_sys::NodeTag::T_SetOperationStmt => unsafe {
                    self.build_set_operation(subroot, member.cast(), None)
                },
                _ => None,
            }?;
            inputs.push(rows);
        }
        let inputs = self.coerce_set_operation_inputs(&types, inputs)?;
        let estimate =
            estimate.unwrap_or_else(|| Self::combined_estimate(kind, &inputs));
        Some(self.combine(kind, &types, inputs, estimate))
    }

    /// The leaf `rtindex` of `subroot`'s set operation, reading every column
    /// of its query.
    unsafe fn build_set_operation_leaf(
        &mut self,
        subroot: *mut pg_sys::PlannerInfo,
        rtindex: i32,
    ) -> Option<DerivedRows> {
        let planner = unsafe { &*subroot };
        if rtindex <= 0 || rtindex >= planner.simple_rel_array_size {
            return None;
        }
        let relation = unsafe { *planner.simple_rel_array.add(rtindex as usize) };
        if relation.is_null()
            || unsafe { (*relation).subroot }.is_null()
            || unsafe { pg_sys::is_dummy_rel(relation) }
        {
            return None;
        }
        let leaf_root = unsafe { (*relation).subroot };
        let targets =
            unsafe { Self::output_targets((*(*leaf_root).parse).targetList) }
                .collect::<Vec<_>>();
        unsafe {
            self.build_query_rows(leaf_root, &targets, DerivedEstimate::of(relation))
        }
    }

    /// The query of `subroot` as a set operation input or a CTE reading
    /// `targets`, its target list entries by column number: its own set
    /// operation's rows, or its relation tree's under its upper stages.
    pub(super) unsafe fn build_query_rows(
        &mut self,
        subroot: *mut pg_sys::PlannerInfo,
        targets: &[(pg_sys::AttrNumber, *mut pg_sys::Expr)],
        estimate: DerivedEstimate,
    ) -> Option<DerivedRows> {
        let parse = unsafe { &*(*subroot).parse };
        if !unsafe { QueryShape::of_level(&*subroot) }.supports_derived_query() {
            return None;
        }
        if !parse.setOperations.is_null() {
            let rows = unsafe { self.build_set_operation_level(subroot, estimate) }?;
            return self.select_columns(rows, targets);
        }
        let (node, columns) = unsafe {
            self.build_upper_relation(
                subroot,
                targets,
                DerivedExit::Always,
                estimate,
                false,
            )
        }?;
        Some(DerivedRows {
            node,
            columns: columns.into_iter().map(|(_, value)| value).collect(),
            estimate,
        })
    }

    /// `input`, a relation tree of `root`'s scope, ending in the projection
    /// of `targets`.
    unsafe fn project_rows(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        input: RelationNode,
        targets: &[(pg_sys::AttrNumber, *mut pg_sys::Expr)],
        estimate: DerivedEstimate,
    ) -> Option<DerivedRows> {
        let scope = ExpressionScope::scalar(root);
        let mut expressions = Vec::with_capacity(targets.len());
        let mut columns = Vec::with_capacity(targets.len());
        for &(_, target) in targets {
            let value =
                unsafe { self.expressions.lower_column_value(target, scope) }.ok()?;
            let execution_type = self.expressions.execution_type(&value, scope)?;
            let value_type = QueryExpressionPlanner::expr_type(target);
            let output = self.allocate_output();
            expressions.push(ProjectExpr::new(value, value_type, output, true));
            columns.push(OutputValue::new(output, value_type, execution_type));
        }
        Some(DerivedRows {
            node: RelationNode::Project {
                input: Box::new(input),
                expressions: expressions.into_boxed_slice(),
                estimated_width: estimate.width,
            },
            columns,
            estimate,
        })
    }

    /// `rows` of a set operation read by `targets`, which name its columns by
    /// number: all of them in order, or a projection of those read.
    fn select_columns(
        &mut self,
        mut rows: DerivedRows,
        targets: &[(pg_sys::AttrNumber, *mut pg_sys::Expr)],
    ) -> Option<DerivedRows> {
        let all_in_order = targets.len() == rows.columns.len()
            && targets.iter().enumerate().all(|(index, &(attno, _))| {
                usize::try_from(attno).ok() == Some(index + 1)
            });
        if all_in_order {
            return Some(rows);
        }
        let mut expressions = Vec::with_capacity(targets.len());
        let mut columns = Vec::with_capacity(targets.len());
        for &(attno, _) in targets {
            let column = rows
                .columns
                .get(usize::try_from(attno).ok()?.checked_sub(1)?)?;
            let output = self.allocate_output();
            expressions.push(ProjectExpr::new(
                ExecutionExpr::Output(column.output()),
                column.value_type(),
                output,
                true,
            ));
            columns.push(OutputValue::new(
                output,
                column.value_type(),
                column.execution_type(),
            ));
        }
        rows.node = RelationNode::Project {
            input: Box::new(rows.node),
            expressions: expressions.into_boxed_slice(),
            estimated_width: rows.estimate.width,
        };
        rows.columns = columns;
        Some(rows)
    }

    /// `inputs`, coerced to one type per column, combined by `kind`, with
    /// one new output per column of `types`.
    fn combine(
        &mut self,
        kind: SetOperationKind,
        types: &[ExprType],
        inputs: Vec<DerivedRows>,
        estimate: DerivedEstimate,
    ) -> DerivedRows {
        let columns = inputs[0]
            .columns
            .iter()
            .zip(types)
            .map(|(first, &value_type)| {
                OutputValue::new(
                    self.allocate_output(),
                    value_type,
                    first.execution_type(),
                )
            })
            .collect::<Vec<_>>();
        DerivedRows {
            node: RelationNode::SetOperation {
                kind,
                inputs: inputs.into_iter().map(|input| input.node).collect(),
                outputs: columns.iter().map(OutputValue::output).collect(),
                estimated_rows: estimate.rows,
                estimated_width: estimate.width,
            },
            columns,
            estimate,
        }
    }

    /// Bind subquery or CTE RTI `rti` of `root`'s scope to `rows`' columns,
    /// by the attnos read above `relation` or by its restrictions.
    pub(super) unsafe fn import_derived_rows(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        rti: pg_sys::Index,
        relation: *mut pg_sys::RelOptInfo,
        rows: DerivedRows,
    ) -> Option<RelationNode> {
        let mut columns = rows.columns.into_iter().map(Some).collect::<Vec<_>>();
        let outputs = unsafe { Self::restricted_read_columns(relation) }?
            .into_iter()
            .map(|attno| {
                let value = columns
                    .get_mut(usize::try_from(attno).ok()?.checked_sub(1)?)?
                    .take()?;
                Some((attno, value))
            })
            .collect::<Option<Vec<_>>>()?;
        self.expressions.add_relation_outputs(root, rti, outputs)?;
        Some(RelationNode::Subquery {
            root,
            range_table_index: rti,
            input: Box::new(rows.node),
        })
    }

    /// The next output of the tree, after every output defined so far.
    pub(super) fn allocate_output(&mut self) -> OutputId {
        let output = OutputId::from_index(self.next_output);
        self.next_output += 1;
        output
    }

    fn set_operation_kind(
        statement: &pg_sys::SetOperationStmt,
    ) -> Option<SetOperationKind> {
        match (statement.op, statement.all) {
            (pg_sys::SetOperation::SETOP_UNION, true) => {
                Some(SetOperationKind::UnionAll)
            }
            (pg_sys::SetOperation::SETOP_UNION, false) => {
                Some(SetOperationKind::Union)
            }
            (pg_sys::SetOperation::SETOP_INTERSECT, false) => {
                Some(SetOperationKind::Intersect)
            }
            (pg_sys::SetOperation::SETOP_EXCEPT, false) => {
                Some(SetOperationKind::Except)
            }
            _ => None,
        }
    }

    /// The operation's column types, in column order.
    unsafe fn column_types(
        statement: &pg_sys::SetOperationStmt,
    ) -> Option<Vec<ExprType>> {
        let count = unsafe { pg_sys::list_length(statement.colTypes) };
        if count == 0
            || unsafe { pg_sys::list_length(statement.colTypmods) } != count
            || unsafe { pg_sys::list_length(statement.colCollations) } != count
        {
            return None;
        }
        Some(
            (0..count)
                .map(|index| ExprType {
                    type_oid: unsafe {
                        pg_sys::list_nth_oid(statement.colTypes, index)
                    },
                    typmod: unsafe {
                        pg_sys::list_nth_int(statement.colTypmods, index)
                    },
                    collation: unsafe {
                        pg_sys::list_nth_oid(statement.colCollations, index)
                    },
                })
                .collect(),
        )
    }

    /// The inputs of a `kind` operation: its two arguments, or for a UNION
    /// those of every child UNION of the same column types and collations
    /// whose rows it may absorb, a UNION ALL's into a UNION as well
    /// (`plan_union_children`, prepunion.c).
    unsafe fn collect_members(
        statement: &pg_sys::SetOperationStmt,
        kind: SetOperationKind,
        members: &mut Vec<*mut pg_sys::Node>,
    ) {
        for argument in [statement.larg, statement.rarg] {
            if !kind.is_binary()
                && unsafe { (*argument).type_ } == pg_sys::NodeTag::T_SetOperationStmt
            {
                let child = unsafe { &*argument.cast::<pg_sys::SetOperationStmt>() };
                // A child with other column types or collations computes
                // its own rows, deduplicating them under its collations.
                if child.op == statement.op
                    && (child.all == statement.all || child.all)
                    && unsafe {
                        pg_sys::equal(
                            child.colTypes.cast(),
                            statement.colTypes.cast(),
                        ) && pg_sys::equal(
                            child.colCollations.cast(),
                            statement.colCollations.cast(),
                        )
                    }
                {
                    unsafe { Self::collect_members(child, kind, members) };
                    continue;
                }
            }
            members.push(argument);
        }
    }

    /// PostgreSQL's row estimate rules for a nested set operation, which no
    /// relation of the plan carries: a UNION reads every input row, an
    /// INTERSECT at most its smallest input's and an EXCEPT its left's
    /// (`generate_nonunion_paths`).
    fn combined_estimate(
        kind: SetOperationKind,
        inputs: &[DerivedRows],
    ) -> DerivedEstimate {
        let rows = inputs.iter().map(|input| input.estimate.rows);
        let rows = match kind {
            SetOperationKind::UnionAll | SetOperationKind::Union => rows.sum(),
            SetOperationKind::Intersect => rows.fold(f64::INFINITY, f64::min),
            SetOperationKind::Except => inputs[0].estimate.rows,
        };
        let width = inputs
            .iter()
            .map(|input| input.estimate.width)
            .max()
            .unwrap_or(0);
        DerivedEstimate { rows, width }
    }
}
