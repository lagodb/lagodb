//! A grouped subquery in FROM imported as an aggregate relation.
//!
//! PostgreSQL never pulls up a subquery with aggregates, GROUP BY or HAVING
//! (`is_simple_subquery`, prepjointree.c). It plans the subquery separately
//! as the relation's `subroot` and reads it through a SubqueryScan. The
//! relation tree instead reads the subroot's own relation tree under the
//! subquery's grouped aggregate and HAVING filter, as one input of the outer
//! tree.
//!
//! An outer Var of the subquery reads an aggregate output directly, so the
//! outer query may read only a target that is a grouping expression or an
//! Aggref. An expression over outputs evaluated above an outer join would not
//! be NULL-extended with the subquery's row, as `coalesce(max(v), 0)` shows.
//!
//! Admission is local to the subquery relation and its own planner scope:
//! nothing left on the relation, no LATERAL reference, and a query whose rows
//! are exactly its groups passing HAVING. Each imported subquery therefore
//! yields the relation PostgreSQL would scan, whatever it is nested in, and a
//! grouped subquery in the subquery's own FROM is imported the same way. The
//! contracts spanning scopes hold at any depth: OutputIds and ScanIds are
//! allocated tree-wide, plan estimates are keyed by aggregate depth, and
//! `set_plan_references` pulls up the range tables of every subquery nested
//! in an omitted one (`add_rtes_to_flat_rtable` recursing, setrefs.c).

use lagodb_core::query_contract::OutputId;
use pgrx::pg_sys;

use super::{RelationNode, RelationTreePlanner};
use crate::query_host::planning::aggregate_block::AggregateBlockBuilder;
use crate::query_host::planning::candidate::SubqueryRelation;

impl RelationTreePlanner {
    /// The subquery `subquery` of `root`'s scope as an aggregate relation.
    pub(super) unsafe fn build_aggregate_subquery(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        subquery: SubqueryRelation,
        allow_mark: bool,
    ) -> Option<RelationNode> {
        let subroot = subquery.subroot;
        let input = unsafe { self.build_scope_subtree(subroot, None, allow_mark) }?;
        let aggregate_rows = unsafe {
            AggregateBlockBuilder::estimate_query_groups(
                subroot,
                input.estimated_rows(),
            )
        };
        let having_qual = unsafe { (*(*subroot).parse).havingQual };

        let first_output = self.next_output;
        let mut block =
            AggregateBlockBuilder::new(subroot, &mut self.expressions, first_output);
        unsafe { block.add_query_groups() }?;
        let read = unsafe { Self::read_outputs(&mut block, subquery) }?;
        let having = if having_qual.is_null() {
            None
        } else {
            Some(unsafe { block.lower_having(having_qual) }?)
        };
        let outputs = read
            .into_iter()
            .map(|(attno, output)| Some((attno, block.output_value(output)?)))
            .collect::<Option<Vec<_>>>()?;
        let (groups, aggregates) = block.into_parts();
        self.next_output = first_output + groups.len() + aggregates.len();
        self.expressions.add_relation_outputs(
            root,
            subquery.range_table_index,
            outputs,
        )?;

        let aggregate =
            RelationNode::aggregate(input, groups, aggregates, aggregate_rows);
        // With no restriction left on the relation, its rows are the
        // subquery's.
        let rows = unsafe { (*subquery.input_rel).rows };
        let input = match having {
            Some(predicate) => RelationNode::Filter {
                input: Box::new(aggregate),
                predicates: vec![predicate],
                estimated_rows: rows,
            },
            None => aggregate,
        };
        Some(RelationNode::Subquery {
            range_table_index: subquery.range_table_index,
            input: Box::new(input),
        })
    }

    /// The output each subquery column the outer query reads stands for, by
    /// attno. The relation's target holds exactly the columns read above it.
    unsafe fn read_outputs(
        block: &mut AggregateBlockBuilder<'_>,
        subquery: SubqueryRelation,
    ) -> Option<Vec<(pg_sys::AttrNumber, OutputId)>> {
        let target_list = unsafe { (*(*subquery.subroot).parse).targetList };
        let read = unsafe { (*(*subquery.input_rel).reltarget).exprs };
        let count = unsafe { pg_sys::list_length(read) };
        let mut outputs = Vec::with_capacity(count as usize);
        for index in 0..count {
            let expression =
                unsafe { pg_sys::list_nth(read, index) }.cast::<pg_sys::Expr>();
            // A PlaceHolderVar or a whole-row Var reads no single output.
            if unsafe { (*expression).type_ } != pg_sys::NodeTag::T_Var {
                return None;
            }
            let attno = unsafe { (*expression.cast::<pg_sys::Var>()).varattno };
            if attno <= 0 {
                return None;
            }
            let target = unsafe { pg_sys::get_tle_by_resno(target_list, attno) };
            let target_expression = unsafe { (*target).expr };
            let output = match block.group_output(target_expression) {
                Some(output) => output,
                None if unsafe { (*target_expression).type_ }
                    == pg_sys::NodeTag::T_Aggref =>
                {
                    unsafe { block.aggregate_output(target_expression) }?
                }
                None => return None,
            };
            outputs.push((attno, output));
        }
        Some(outputs)
    }
}
