//! The grouping and aggregate outputs of one aggregate node.
//!
//! The grouping stage of a query level, its DISTINCT stage and the grouped
//! aggregate of a decorrelated scalar subquery all allocate their outputs
//! here: each group and distinct Aggref is numbered in the order added, from
//! the stage's first output.
//! Outputs are scoped to the node that defines them, so two aggregate nodes
//! in one relation tree start from disjoint first outputs.

mod aggref;
mod split;

use std::ffi::{c_int, c_void};
use std::ptr;

use lagodb_core::expr::ExprType;
use lagodb_core::query_contract::OutputId;
use lagodb_query::plan::{
    AggCall, AggregateNode, ExecutionExpr, GroupExpr, GroupingCall, GroupingSets,
    QueryNode, ScalarSemantics,
};
use pgrx::pg_sys;

use super::expression::{
    ExpressionScope, OutputValue, PredicateDomain, QueryExpressionPlanner,
};
use super::planner_info::PlannerInfoExt;
use super::upper_catalog::UpperOutputCatalog;

/// The keys, aggregates and grouping sets of one aggregate node.
pub(super) struct AggregateParts {
    groups: Box<[GroupExpr]>,
    aggregates: Box<[AggCall]>,
    grouping_sets: Option<GroupingSets>,
}

impl AggregateParts {
    /// Whether the node defines `output`.
    pub(super) fn defines(&self, output: OutputId) -> bool {
        self.outputs().any(|candidate| candidate == output)
    }

    /// The aggregate outputs that are never NULL, such as `count(*)`'s.
    pub(super) fn non_null_outputs(&self) -> impl Iterator<Item = OutputId> + '_ {
        self.aggregates
            .iter()
            .filter(|aggregate| !aggregate.nullable())
            .map(AggCall::output)
    }

    /// Whether a key is compared as a float: hash grouping tells NaNs apart
    /// by their bits, while PostgreSQL's equality makes every NaN one value.
    pub(super) fn groups_floats(&self) -> bool {
        self.groups.iter().any(|group| {
            matches!(
                group.execution_type().type_oid,
                pg_sys::FLOAT4OID | pg_sys::FLOAT8OID
            )
        })
    }

    /// The expression of group key `output` when filtering the input by a
    /// predicate on the key keeps exactly the groups whose key passes it:
    /// no grouping sets, where a set without the key aggregates rows of
    /// every key value, and no float key, whose hash grouping tells apart
    /// values its comparison finds equal.
    pub(super) fn pass_through_group(
        &self,
        output: OutputId,
    ) -> Option<&ExecutionExpr> {
        if self.grouping_sets.is_some() || self.groups_floats() {
            return None;
        }
        self.groups
            .iter()
            .find(|group| group.output() == output)
            .map(GroupExpr::expression)
    }

    /// The number of grouping sets the engine groups every input row by, `None`
    /// when it groups each input row once.
    pub(super) fn grouping_set_passes(&self) -> Option<usize> {
        self.grouping_sets
            .as_ref()
            .filter(|grouping_sets| grouping_sets.cascade(&self.aggregates).is_none())
            .map(|grouping_sets| grouping_sets.sets().len())
    }

    /// The node's grouping keys.
    pub(super) fn groups(&self) -> &[GroupExpr] {
        &self.groups
    }

    /// The PostgreSQL types of the node's outputs.
    pub(super) fn output_types(&self) -> impl Iterator<Item = ExprType> + '_ {
        self.groups
            .iter()
            .map(GroupExpr::result_type)
            .chain(self.aggregates.iter().map(AggCall::result_type))
            .chain(self.grouping_calls().map(|_| GroupingCall::result_type()))
    }

    /// The aggregate node over `input`.
    pub(super) fn into_node(
        self,
        input: QueryNode,
        estimated_rows: f64,
        estimated_width: i32,
    ) -> Option<AggregateNode> {
        let node = AggregateNode::new(
            input,
            self.groups,
            self.aggregates,
            estimated_rows,
            estimated_width,
        )
        .ok()?;
        match self.grouping_sets {
            Some(grouping_sets) => node.with_grouping_sets(grouping_sets).ok(),
            None => Some(node),
        }
    }

    fn outputs(&self) -> impl Iterator<Item = OutputId> + '_ {
        self.groups
            .iter()
            .map(GroupExpr::output)
            .chain(self.aggregates.iter().map(AggCall::output))
            .chain(self.grouping_calls().map(GroupingCall::output))
    }

    fn grouping_calls(&self) -> impl Iterator<Item = &GroupingCall> {
        self.grouping_sets
            .iter()
            .flat_map(|grouping_sets| grouping_sets.calls())
    }
}

pub(super) struct AggregateStageBuilder<'a> {
    root: *mut pg_sys::PlannerInfo,
    expressions: &'a mut QueryExpressionPlanner,
    /// The stages below a DISTINCT stage, whose outputs its keys read; a
    /// grouping stage reads the relation row.
    input: Option<&'a UpperOutputCatalog>,
    first_output: usize,
    groups: Vec<(*mut pg_sys::Expr, GroupExpr)>,
    aggregates: Vec<(*mut pg_sys::Expr, AggCall)>,
    /// The query's grouping sets by group index, when it has some.
    grouping_sets: Option<Box<[Box<[u16]>]>>,
    /// The SortGroupRef of each group added from the query's GROUP BY.
    group_refs: Vec<pg_sys::Index>,
    grouping_calls: Vec<(*mut pg_sys::Expr, GroupingCall)>,
    /// The values of scalar InitPlans joined above the stage, read by its
    /// HAVING and every expression above it.
    scalars: Vec<(*mut pg_sys::Expr, OutputValue)>,
}

impl<'a> AggregateStageBuilder<'a> {
    pub(super) fn new(
        root: *mut pg_sys::PlannerInfo,
        expressions: &'a mut QueryExpressionPlanner,
        first_output: usize,
    ) -> Self {
        Self::reading(root, expressions, None, first_output)
    }

    /// The DISTINCT stage over the stages `input` describes.
    pub(super) fn over(
        root: *mut pg_sys::PlannerInfo,
        expressions: &'a mut QueryExpressionPlanner,
        input: &'a UpperOutputCatalog,
        first_output: usize,
    ) -> Self {
        Self::reading(root, expressions, Some(input), first_output)
    }

    fn reading(
        root: *mut pg_sys::PlannerInfo,
        expressions: &'a mut QueryExpressionPlanner,
        input: Option<&'a UpperOutputCatalog>,
        first_output: usize,
    ) -> Self {
        Self {
            root,
            expressions,
            input,
            first_output,
            groups: Vec::new(),
            aggregates: Vec::new(),
            grouping_sets: None,
            group_refs: Vec::new(),
            grouping_calls: Vec::new(),
            scalars: Vec::new(),
        }
    }

    /// Add a grouping expression compared with `equality_operator`.
    ///
    /// # Safety
    ///
    /// `expression` must be a live expression of `root`'s planner tree.
    pub(super) unsafe fn add_group(
        &mut self,
        expression: *mut pg_sys::Expr,
        equality_operator: pg_sys::Oid,
        hashable: bool,
    ) -> Option<OutputId> {
        unsafe {
            self.add_group_over(expression, expression, equality_operator, hashable)
        }
    }

    /// Add the grouping expression `expression`, which reads `input` below
    /// the grouping step.
    unsafe fn add_group_over(
        &mut self,
        expression: *mut pg_sys::Expr,
        input: *mut pg_sys::Expr,
        equality_operator: pg_sys::Oid,
        hashable: bool,
    ) -> Option<OutputId> {
        let result_type = QueryExpressionPlanner::expr_type(expression);
        if !ScalarSemantics::Exact.supports_group_equality(
            result_type,
            equality_operator,
            hashable,
        ) {
            return None;
        }
        let scope = match self.input {
            Some(catalog) => catalog.scalar_scope(self.root),
            None => ExpressionScope::scalar(self.root),
        };
        let scalar = unsafe { self.expressions.lower(input.cast(), scope) }.ok()?;
        let execution_type = self.expressions.execution_type(&scalar, scope)?;
        let output = self.next_output();
        self.groups.push((
            expression,
            GroupExpr::try_new(scalar, result_type, execution_type, output).ok()?,
        ));
        Some(output)
    }

    /// The grouping output of an expression equal to a grouping expression.
    pub(super) fn group_output(
        &self,
        expression: *mut pg_sys::Expr,
    ) -> Option<OutputId> {
        self.groups.iter().find_map(|(candidate, group)| {
            unsafe {
                pg_sys::equal(candidate.cast::<c_void>(), expression.cast::<c_void>())
            }
            .then(|| group.output())
        })
    }

    pub(super) fn group(&self, output: OutputId) -> Option<&GroupExpr> {
        self.groups
            .iter()
            .map(|(_, group)| group)
            .find(|group| group.output() == output)
    }

    pub(super) fn aggregate(&self, output: OutputId) -> Option<&AggCall> {
        self.aggregates
            .iter()
            .map(|(_, aggregate)| aggregate)
            .find(|aggregate| aggregate.output() == output)
    }

    /// The output of an Aggref, built on first use. Equal Aggrefs share one
    /// aggregate.
    ///
    /// # Safety
    ///
    /// `expression` must be a live Aggref of `root`'s planner tree.
    pub(super) unsafe fn aggregate_output(
        &mut self,
        expression: *mut pg_sys::Expr,
    ) -> Option<OutputId> {
        if let Some((_, aggregate)) =
            self.aggregates.iter().find(|(existing, _)| unsafe {
                pg_sys::equal(existing.cast::<c_void>(), expression.cast::<c_void>())
            })
        {
            return Some(aggregate.output());
        }
        let output = self.next_output();
        let aggregate = unsafe {
            self.build_aggregate(expression.cast::<pg_sys::Aggref>(), output)
        }?;
        self.aggregates.push((expression, aggregate));
        Some(output)
    }

    /// PostgreSQL's estimate of the rows the level's grouping step emits
    /// over `rows` input rows (`get_number_of_groups`, planner.c), once
    /// [`Self::add_query_groups`] added its keys: the groups of the keys left
    /// once redundant ones are removed, or with grouping sets the sum of
    /// every set's groups ([`Self::estimate_set_groups`]).
    pub(super) unsafe fn estimate_query_groups(&self, rows: f64) -> f64 {
        if let Some(sets) = &self.grouping_sets {
            // Every key once, as `get_number_of_groups` lists them before
            // estimating each set from its positions.
            let mut groups = ptr::null_mut();
            for (expression, _) in &self.groups {
                groups = unsafe { pg_sys::lappend(groups, expression.cast()) };
            }
            return sets
                .iter()
                .map(|set| unsafe { self.estimate_set_groups(groups, set, rows) })
                .sum();
        }
        let clauses = unsafe { (*self.root).processed_group_clause() };
        if clauses.is_null() {
            return 1.0;
        }
        let groups = unsafe {
            pg_sys::get_sortgrouplist_exprs(clauses, (*(*self.root).parse).targetList)
        };
        unsafe {
            pg_sys::estimate_num_groups(
                self.root,
                groups,
                rows,
                ptr::null_mut(),
                ptr::null_mut(),
            )
        }
    }

    /// PostgreSQL's estimate of the groups of the grouping set `set`, group
    /// indexes, over `rows` input rows: `estimate_num_groups` over `groups`,
    /// every GROUP BY key, with the set's positions among them, as
    /// `get_number_of_groups` estimates each set of a rollup from its keys.
    /// The rollups PostgreSQL splits the sets into estimate the same sets,
    /// so the keys in `groupClause` order give the same sum. An empty set
    /// yields one row.
    unsafe fn estimate_set_groups(
        &self,
        groups: *mut pg_sys::List,
        set: &[u16],
        rows: f64,
    ) -> f64 {
        if set.is_empty() {
            return 1.0;
        }
        let mut positions: *mut pg_sys::List = ptr::null_mut();
        for &index in set {
            positions = unsafe { pg_sys::lappend_int(positions, c_int::from(index)) };
        }
        unsafe {
            pg_sys::estimate_num_groups(
                self.root,
                groups,
                rows,
                &raw mut positions,
                ptr::null_mut(),
            )
        }
    }

    /// PostgreSQL's estimate of the groups of every key over `rows` input
    /// rows, the finest grouping, when the stage has grouping sets.
    pub(super) unsafe fn estimate_finest_groups(&self, rows: f64) -> Option<f64> {
        self.grouping_sets
            .is_some()
            .then(|| unsafe { self.estimate_groups(rows) })
    }

    /// PostgreSQL's estimate of the groups of the keys added so far over
    /// `rows` input rows.
    pub(super) unsafe fn estimate_groups(&self, rows: f64) -> f64 {
        let mut groups = ptr::null_mut();
        for (expression, _) in &self.groups {
            groups = unsafe { pg_sys::lappend(groups, expression.cast()) };
        }
        unsafe {
            pg_sys::estimate_num_groups(
                self.root,
                groups,
                rows,
                ptr::null_mut(),
                ptr::null_mut(),
            )
        }
    }

    /// Add every GROUP BY clause of the level's query as a grouping output.
    ///
    /// PostgreSQL removes the keys EquivalenceClasses prove redundant from
    /// `processed_groupClause` only, and still aggregates by group whenever
    /// the original `groupClause` is non-empty (`parse->groupClause ?
    /// AGG_SORTED : AGG_PLAIN`, planner.c): a grouped aggregate over no rows
    /// yields no row, a plain one a single row. A redundant key equals one
    /// kept or a constant, so grouping by it too yields the same groups.
    ///
    /// With grouping sets, `groupClause` holds the keys of every set, and
    /// `groupingSets` each set as a list of their SortGroupRefs, expanded by
    /// the time any upper path is built (`expand_grouping_sets`). A key reads
    /// its input below the grouping step (`grouping_input`).
    pub(super) unsafe fn add_query_groups(&mut self) -> Option<()> {
        let planner = unsafe { &*self.root };
        let parse = unsafe { &*planner.parse };
        let (target_list, clauses) = (parse.targetList, parse.groupClause);
        for index in 0..unsafe { pg_sys::list_length(clauses) } {
            let clause = unsafe { pg_sys::list_nth(clauses, index) }
                .cast::<pg_sys::SortGroupClause>();
            // get_sortgroupref_tle raises an ERROR rather than return NULL.
            let target = unsafe {
                pg_sys::get_sortgroupref_tle((*clause).tleSortGroupRef, target_list)
            };
            let expression = unsafe { (*target).expr };
            unsafe {
                self.add_group_over(
                    expression,
                    planner.grouping_input(expression),
                    (*clause).eqop,
                    (*clause).hashable,
                )
            }?;
            self.group_refs.push(unsafe { (*clause).tleSortGroupRef });
        }
        if !parse.groupingSets.is_null() {
            self.grouping_sets =
                Some(unsafe { self.grouping_set_indexes(parse.groupingSets) }?);
        }
        Some(())
    }

    /// Add every DISTINCT clause of the level's query as a grouping output:
    /// a DISTINCT is a grouping by its targets with no aggregate, as
    /// DataFusion plans it (`ReplaceDistinctWithAggregate`). Each key reads
    /// the stages below, so it compares the target values PostgreSQL's
    /// Unique or HashAgg compares. A key redundant with another
    /// (`processed_distinctClause`) yields the same groups.
    pub(super) unsafe fn add_distinct_groups(&mut self) -> Option<()> {
        let parse = unsafe { &*(*self.root).parse };
        if parse.hasDistinctOn {
            return None;
        }
        let clauses = parse.distinctClause;
        for index in 0..unsafe { pg_sys::list_length(clauses) } {
            let clause = unsafe { pg_sys::list_nth(clauses, index) }
                .cast::<pg_sys::SortGroupClause>();
            let target = unsafe {
                pg_sys::get_sortgroupref_tle(
                    (*clause).tleSortGroupRef,
                    parse.targetList,
                )
            };
            let expression = unsafe { (*target).expr };
            unsafe {
                self.add_group_over(
                    expression,
                    expression,
                    (*clause).eqop,
                    (*clause).hashable,
                )
            }?;
        }
        (!self.groups.is_empty()).then_some(())
    }

    /// The expanded grouping sets `sets`, each a list of SortGroupRefs, as
    /// sets of group indexes in increasing order.
    unsafe fn grouping_set_indexes(
        &self,
        sets: *mut pg_sys::List,
    ) -> Option<Box<[Box<[u16]>]>> {
        let count = unsafe { pg_sys::list_length(sets) };
        let mut indexes = Vec::with_capacity(count as usize);
        for index in 0..count {
            let set = unsafe { pg_sys::list_nth(sets, index) }.cast::<pg_sys::List>();
            let mut groups = unsafe { self.group_indexes(set) }?;
            groups.sort_unstable();
            groups.dedup();
            indexes.push(groups.into_boxed_slice());
        }
        Some(indexes.into_boxed_slice())
    }

    /// The group indexes of the SortGroupRefs in integer list `refs`.
    unsafe fn group_indexes(&self, refs: *mut pg_sys::List) -> Option<Vec<u16>> {
        (0..unsafe { pg_sys::list_length(refs) })
            .map(|index| {
                let group_ref =
                    unsafe { pg_sys::list_nth_int(refs, index) } as pg_sys::Index;
                let group = self
                    .group_refs
                    .iter()
                    .position(|&known| known == group_ref)?;
                u16::try_from(group).ok()
            })
            .collect()
    }

    /// The output of a GroupingFunc, built on first use. It reads the
    /// query's grouping sets, so a query without them declines.
    ///
    /// # Safety
    ///
    /// `expression` must be a live GroupingFunc of `root`'s planner tree.
    pub(super) unsafe fn grouping_output(
        &mut self,
        expression: *mut pg_sys::Expr,
    ) -> Option<OutputId> {
        if let Some((_, call)) =
            self.grouping_calls.iter().find(|(existing, _)| unsafe {
                pg_sys::equal(existing.cast::<c_void>(), expression.cast::<c_void>())
            })
        {
            return Some(call.output());
        }
        let function = unsafe { &*expression.cast::<pg_sys::GroupingFunc>() };
        if self.grouping_sets.is_none() || function.agglevelsup != 0 {
            return None;
        }
        let groups = unsafe { self.group_indexes(function.refs) }?;
        let output = self.next_output();
        let call = GroupingCall::try_new(groups.into_boxed_slice(), output).ok()?;
        self.grouping_calls.push((expression, call));
        Some(output)
    }

    /// Read `expression`, a scalar InitPlan's parameter, as `value`, the
    /// output of its row joined with the stage's.
    pub(super) fn add_scalar(
        &mut self,
        expression: *mut pg_sys::Expr,
        value: OutputValue,
    ) {
        self.scalars.push((expression, value));
    }

    /// Lower the level query's HAVING `qual` over the stage's outputs,
    /// adding an output for every Aggref it reads.
    pub(super) unsafe fn lower_having(
        &mut self,
        qual: *mut pg_sys::Node,
    ) -> Option<ExecutionExpr> {
        unsafe { self.add_referenced_aggregates(qual) }?;
        unsafe { self.lower_over_outputs(qual, Some(PredicateDomain::Exact)) }
    }

    /// Add an output for every Aggref `expression` reads, window function
    /// arguments included.
    ///
    /// # Safety
    ///
    /// `expression` must be a live expression of `root`'s planner tree.
    pub(super) unsafe fn add_referenced_aggregates(
        &mut self,
        expression: *mut pg_sys::Node,
    ) -> Option<()> {
        let pulled = unsafe {
            pg_sys::pull_var_clause(
                expression,
                (pg_sys::PVC_INCLUDE_AGGREGATES
                    | pg_sys::PVC_RECURSE_WINDOWFUNCS
                    | pg_sys::PVC_INCLUDE_PLACEHOLDERS) as c_int,
            )
        };
        for index in 0..unsafe { pg_sys::list_length(pulled) } {
            let reference =
                unsafe { pg_sys::list_nth(pulled, index) }.cast::<pg_sys::Expr>();
            match unsafe { (*reference).type_ } {
                pg_sys::NodeTag::T_Aggref => {
                    unsafe { self.aggregate_output(reference) }?;
                }
                pg_sys::NodeTag::T_GroupingFunc => {
                    unsafe { self.grouping_output(reference) }?;
                }
                _ => {}
            }
        }
        Some(())
    }

    /// The number of outputs the stage defines.
    pub(super) fn output_count(&self) -> usize {
        self.groups.len() + self.aggregates.len() + self.grouping_calls.len()
    }

    /// Lower an expression over this stage's outputs: HAVING, or a scalar
    /// subquery's target. Every Aggref it reads must already have an output.
    ///
    /// # Safety
    ///
    /// `expression` must be a live expression of `root`'s planner tree.
    pub(super) unsafe fn lower_over_outputs(
        &mut self,
        expression: *mut pg_sys::Node,
        domain: Option<PredicateDomain>,
    ) -> Option<ExecutionExpr> {
        let catalog = self.catalog();
        let scope = match domain {
            Some(domain) => {
                ExpressionScope::output_predicate(self.root, &catalog, domain)
            }
            None => ExpressionScope::output_scalar(self.root, &catalog),
        };
        unsafe { self.expressions.lower(expression, scope) }.ok()
    }

    pub(super) fn into_parts(self) -> Option<AggregateParts> {
        let group_count = self.groups.len();
        let grouping_sets = match self.grouping_sets {
            Some(sets) => Some(
                GroupingSets::try_new(
                    sets,
                    self.grouping_calls
                        .into_iter()
                        .map(|(_, call)| call)
                        .collect(),
                    group_count,
                )
                .ok()?,
            ),
            None => None,
        };
        Some(AggregateParts {
            groups: self.groups.into_iter().map(|(_, group)| group).collect(),
            aggregates: self
                .aggregates
                .into_iter()
                .map(|(_, aggregate)| aggregate)
                .collect(),
            grouping_sets,
        })
    }

    fn next_output(&self) -> OutputId {
        OutputId::from_index(self.first_output + self.output_count())
    }

    /// The stage's grouping expressions, Aggrefs and GroupingFuncs, read as
    /// its outputs.
    pub(super) fn catalog(&self) -> UpperOutputCatalog {
        let entries = self
            .groups
            .iter()
            .map(|(expression, group)| {
                (
                    *expression,
                    OutputValue::new(
                        group.output(),
                        group.result_type(),
                        group.execution_type(),
                    ),
                )
            })
            .chain(self.aggregates.iter().map(|(expression, aggregate)| {
                (
                    *expression,
                    OutputValue::new(
                        aggregate.output(),
                        aggregate.result_type(),
                        aggregate.execution_result_type(),
                    ),
                )
            }))
            .chain(self.grouping_calls.iter().map(|(expression, call)| {
                (
                    *expression,
                    OutputValue::new(
                        call.output(),
                        GroupingCall::result_type(),
                        GroupingCall::result_type(),
                    ),
                )
            }))
            .chain(self.scalars.iter().map(|(expression, value)| {
                (*expression, value.rebound(value.output()))
            }));
        UpperOutputCatalog::new(entries)
    }
}
