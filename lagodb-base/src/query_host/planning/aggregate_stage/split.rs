//! An aggregate node split in two stages: a first stage computing each
//! aggregate's partial results over finer groups, and a second combining
//! them ([`AggCall::decompose`](lagodb_query::plan::AggCall::decompose)), for grouping sets and for aggregation below
//! a join.

use lagodb_core::expr::{ColumnRef, RuntimeValueId};
use lagodb_core::query_contract::{OutputId, ScanId};
use lagodb_query::plan::{
    AggCall, AggregateKind, ExecutionExpr, FixedDecimalType, GroupExpr,
    RelationValueRef,
};

use super::AggregateParts;

/// The first stage's partial calls and the second stage's combining calls.
type StageCalls = (Box<[AggCall]>, Box<[AggCall]>);

impl AggregateParts {
    /// This grouping-set node in two stages, each output of the first from
    /// `allocate`: the first groups by every key, computing each aggregate's
    /// partial results ([`AggCall::decompose`](lagodb_query::plan::AggCall::decompose)); the second groups its rows
    /// by the grouping sets over the first's keys, combining the partial
    /// results, and defines this node's outputs. A row's grouping set reads
    /// only keys every finer group holds one value of, so each set's group
    /// is the union of the finest groups it covers. `None` when an aggregate
    /// does not decompose, or the first stage would have no output.
    pub(in crate::query_host::planning) fn split_grouping_sets(
        &self,
        mut allocate: impl FnMut() -> OutputId,
    ) -> Option<(Self, Self)> {
        let grouping_sets = self.grouping_sets.as_ref()?;
        if self.groups.is_empty() && self.aggregates.is_empty() {
            return None;
        }
        let mut finest = Vec::with_capacity(self.groups.len());
        let mut groups = Vec::with_capacity(self.groups.len());
        for group in &self.groups {
            let output = allocate();
            finest.push(
                GroupExpr::try_new(
                    group.expression().clone(),
                    group.result_type(),
                    group.execution_type(),
                    output,
                )
                .ok()?,
            );
            let reference = ExecutionExpr::output_in(output, group.execution_type());
            groups.push(
                GroupExpr::try_new(
                    reference,
                    group.result_type(),
                    group.execution_type(),
                    group.output(),
                )
                .ok()?,
            );
        }
        let (partials, combines) = self.decompose_aggregates(&mut allocate)?;
        Some((
            Self {
                groups: finest.into_boxed_slice(),
                aggregates: partials,
                grouping_sets: None,
            },
            Self {
                groups: groups.into_boxed_slice(),
                aggregates: combines,
                grouping_sets: Some(grouping_sets.clone()),
            },
        ))
    }

    /// Whether the first stage of [`Self::split_eager`] evaluates nothing
    /// PostgreSQL's single aggregation would not. That stage evaluates the
    /// aggregates' arguments and FILTERs on input rows the joins may then
    /// remove, so each must raise no error ([`ExecutionExpr::cannot_fail`],
    /// a division only by a constant `nonzero` proves non-zero), and a
    /// SUM(numeric) must accumulate in native SUM's wrapping sum, which
    /// holds every sum of its input, not in the checked SUM, which raises on
    /// a sum beyond its type. The joins then emit a row per row of the first
    /// stage, so a volatile key, evaluated once per joined row, would be
    /// evaluated fewer times than PostgreSQL does.
    pub(in crate::query_host::planning) fn eager_safe(
        &self,
        nonzero: &dyn Fn(RuntimeValueId) -> bool,
    ) -> bool {
        self.groups
            .iter()
            .all(|group| !group.expression().is_volatile())
            && self.aggregates.iter().all(|aggregate| {
                let reads_safe = aggregate
                    .argument()
                    .into_iter()
                    .chain(aggregate.filter())
                    .all(|expression| expression.cannot_fail(nonzero));
                let accumulates_safe = aggregate.kind() != AggregateKind::NumericSum
                    || aggregate
                        .argument()
                        .and_then(ExecutionExpr::decimal_type)
                        .and_then(FixedDecimalType::native_sum_input)
                        .is_some();
                reads_safe && accumulates_safe
            })
    }

    /// The scans whose columns the aggregates' arguments and FILTERs read,
    /// when they read columns and no output: the inputs an aggregation
    /// below a join can compute them from.
    pub(in crate::query_host::planning) fn aggregate_scans(
        &self,
    ) -> Option<Vec<ScanId>> {
        if self.grouping_sets.is_some() {
            return None;
        }
        let mut scans = Vec::new();
        let mut columns_only = true;
        for aggregate in &self.aggregates {
            for expression in
                aggregate.argument().into_iter().chain(aggregate.filter())
            {
                expression.for_each_reference(&mut |reference| match reference {
                    ExecutionExpr::Column(column) => {
                        if !scans.contains(&column.scan) {
                            scans.push(column.scan);
                        }
                    }
                    _ => columns_only = false,
                });
            }
        }
        (columns_only && !scans.is_empty()).then_some(scans)
    }

    /// This node in two stages around the joins above an input: the first
    /// groups the input by `keys`, its columns the joins and this node's
    /// keys read, computing each aggregate's partial results
    /// ([`AggCall::decompose`](lagodb_query::plan::AggCall::decompose)) with outputs from `allocate`; the second
    /// groups the joined rows by this node's keys, with each key that is a
    /// column of `keys` read from the first stage's output, combining the
    /// partial results. Each row the joins emit from a first-stage row
    /// carries the partial results of the input rows it stands for, so the
    /// combined results are those of the joined input rows, in however many
    /// rows the first stage emits a group. Returns both
    /// stages and the reference to each key's first-stage output; `None`
    /// when an aggregate does not decompose or a key cannot be grouped.
    pub(in crate::query_host::planning) fn split_eager(
        &self,
        keys: &[ColumnRef],
        mut allocate: impl FnMut() -> OutputId,
    ) -> Option<(Self, Self, Vec<RelationValueRef>)> {
        if self.grouping_sets.is_some() {
            return None;
        }
        let mut first_groups = Vec::with_capacity(keys.len());
        let mut references = Vec::with_capacity(keys.len());
        for &column in keys {
            let expression = ExecutionExpr::Column(column);
            let group = GroupExpr::try_new(
                expression.clone(),
                expression.result_type_hint()?,
                expression.execution_type_hint()?,
                allocate(),
            )
            .ok()?;
            references.push(RelationValueRef::Output {
                output: group.output(),
                value_type: group.result_type(),
                execution_type: group.execution_type(),
            });
            first_groups.push(group);
        }
        let mut groups = Vec::with_capacity(self.groups.len());
        for group in &self.groups {
            let expression = match group.expression() {
                ExecutionExpr::Column(column) => {
                    match keys.iter().position(|key| key == column) {
                        Some(index) => ExecutionExpr::output_in(
                            first_groups[index].output(),
                            first_groups[index].execution_type(),
                        ),
                        None => group.expression().clone(),
                    }
                }
                expression => expression.clone(),
            };
            groups.push(
                GroupExpr::try_new(
                    expression,
                    group.result_type(),
                    group.execution_type(),
                    group.output(),
                )
                .ok()?,
            );
        }
        let (partials, combines) = self.decompose_aggregates(&mut allocate)?;
        Some((
            Self {
                groups: first_groups.into_boxed_slice(),
                aggregates: partials,
                grouping_sets: None,
            },
            Self {
                groups: groups.into_boxed_slice(),
                aggregates: combines,
                grouping_sets: None,
            },
            references,
        ))
    }

    /// The partial and combining calls of every aggregate
    /// ([`AggCall::decompose`]), each partial call's output from `allocate`;
    /// `None` when an aggregate does not decompose.
    fn decompose_aggregates(
        &self,
        allocate: &mut impl FnMut() -> OutputId,
    ) -> Option<StageCalls> {
        let mut partials = Vec::new();
        let mut combines = Vec::with_capacity(self.aggregates.len());
        for aggregate in &self.aggregates {
            let decomposition = aggregate.decompose(&mut *allocate)?;
            partials.extend(decomposition.partials);
            combines.push(decomposition.combine);
        }
        Some((partials.into_boxed_slice(), combines.into_boxed_slice()))
    }
}
