//! Aggregation below the joins of a query level's grouping.
//!
//! A level grouping the rows of joins can first aggregate the input of a
//! join that every aggregate reads, by the columns the joins above it and
//! the level's keys read, and finish the aggregation once the inputs are
//! joined (`AggregateParts::split_eager`). Each joined row then stands for
//! input rows of one group and carries their partial results, so the joins
//! emit a row per partial result instead of one per input row. PostgreSQL's
//! own eager aggregation does the same, and considers it only when the
//! estimated average group is at least `min_eager_agg_group_size` rows, 8 by
//! default (`runtime-config-query`); the tree uses that bound.
//!
//! PostgreSQL then lets the costs of the paths decide; the tree does not
//! compare them. The bound says little about several keys of one relation:
//! without extended statistics, `estimate_num_groups` caps their groups at a
//! tenth of its rows unless one key alone has more, so an unfiltered
//! relation passes even when every row is a group of its own.
//! The engine therefore decides while it runs: the first stage may emit a
//! group in several rows, and stops grouping once its input proves not to
//! reduce (`EagerAggregateRule`).
//!
//! The tree keeps PostgreSQL's join order. The aggregated input is the
//! smallest subtree under the level's joins that emits every column the
//! aggregates read, reached through joins that do not NULL-extend it: a row
//! a join NULL-extends would carry no partial COUNT. Above it, the joins may
//! read its columns only as join keys, and the level's keys only as plain
//! columns, which the first stage groups by; anything else reading it keeps
//! the single aggregation. The first stage needs at least one key: a global
//! aggregate emits a row over no input. It evaluates the aggregates over
//! input rows the joins may remove, so they must not raise
//! (`AggregateParts::eager_safe`), and since the joins then emit fewer rows,
//! no join condition on the path and no level key may be volatile.

use std::ptr;

use lagodb_core::expr::ColumnRef;
use lagodb_core::query_contract::ScanId;
use lagodb_query::plan::{ExecutionExpr, JoinKey, RelationValueRef};
use pgrx::pg_sys;

use super::RelationTreePlanner;
use super::node::{RelationMark, RelationNode};
use crate::query_host::planning::aggregate_stage::AggregateParts;

/// PostgreSQL's default `min_eager_agg_group_size`: the smallest estimated
/// average group worth aggregating below a join.
const MIN_EAGER_GROUP_SIZE: f64 = 8.0;

/// Which input of a join the aggregated subtree is under.
#[derive(Clone, Copy)]
enum Side {
    Left,
    Right,
}

impl Side {
    /// The input on this side of a join over `left` and `right`.
    fn child<'node>(
        self,
        left: &'node RelationNode,
        right: &'node RelationNode,
    ) -> &'node RelationNode {
        match self {
            Self::Left => left,
            Self::Right => right,
        }
    }

    fn child_mut<'node>(
        self,
        left: &'node mut RelationNode,
        right: &'node mut RelationNode,
    ) -> &'node mut RelationNode {
        match self {
            Self::Left => left,
            Self::Right => right,
        }
    }
}

impl RelationTreePlanner {
    /// `input`, the joins of `root`'s level, with `parts` aggregated below a
    /// join when that is admitted and cuts the rows the joins emit, and the
    /// aggregate finishing it above; otherwise both unchanged.
    pub(super) unsafe fn eager_aggregate(
        &mut self,
        root: *mut pg_sys::PlannerInfo,
        mut input: RelationNode,
        parts: AggregateParts,
    ) -> (RelationNode, AggregateParts) {
        // Only under a GROUP BY, as PostgreSQL's eager aggregation
        // (`setup_eager_aggregation` returns without one). Under an ungrouped
        // aggregate the first stage replaces the joins' probe of each input
        // row with a grouped aggregate over the same rows, with no wide final
        // grouping to shrink.
        if parts.groups().is_empty() {
            return (input, parts);
        }
        let Some(scans) = parts.aggregate_scans() else {
            return (input, parts);
        };
        let Some(path) = Self::aggregated_path(&input, &scans) else {
            return (input, parts);
        };
        // Without keys the first stage is a global aggregate, which emits a
        // row over no input rows, and the joins would emit rows from it.
        let Some(keys) = Self::boundary_keys(&input, &path, &parts) else {
            return (input, parts);
        };
        if keys.is_empty()
            || !parts.eager_safe(&|value| {
                self.expressions.is_nonzero_numeric_constant(value)
            })
        {
            return (input, parts);
        }
        let subtree = Self::follow(&input, &path);
        let rows = subtree.estimated_rows();
        let Some(groups) =
            (unsafe { Self::estimate_key_groups(root, subtree, &keys, rows) })
        else {
            return (input, parts);
        };
        if groups <= 0.0 || rows / groups < MIN_EAGER_GROUP_SIZE {
            return (input, parts);
        }
        // The outputs are kept only once the tree is rewritten.
        let finish = self.with_outputs(|allocate| {
            let (first, finish, references) = parts.split_eager(&keys, allocate)?;
            Self::rewrite_path(
                &mut input,
                &path,
                &keys,
                &references,
                groups / rows,
                first,
                groups,
            )
            .then_some(finish)
        });
        match finish {
            Some(finish) => (input, finish),
            None => (input, parts),
        }
    }

    /// The sides leading from `node` to the smallest subtree under its joins
    /// that emits every scan of `scans`, through joins that do not
    /// NULL-extend it. `None` when that is `node` itself.
    fn aggregated_path(node: &RelationNode, scans: &[ScanId]) -> Option<Vec<Side>> {
        let mut path = Vec::new();
        let mut current = node;
        while let RelationNode::Join {
            join_type,
            left,
            right,
            ..
        } = current
        {
            let emits_all =
                |child: &RelationNode| scans.iter().all(|&scan| child.emits(scan));
            if !join_type.null_extends_left() && emits_all(left) {
                path.push(Side::Left);
                current = left.as_ref();
            } else if join_type.emits_right()
                && !join_type.null_extends_right()
                && emits_all(right)
            {
                path.push(Side::Right);
                current = right.as_ref();
            } else {
                break;
            }
        }
        (!path.is_empty()).then_some(path)
    }

    fn follow<'node>(
        mut node: &'node RelationNode,
        path: &[Side],
    ) -> &'node RelationNode {
        for side in path {
            let RelationNode::Join { left, right, .. } = node else {
                unreachable!("an aggregated path runs through joins");
            };
            node = side.child(left, right);
        }
        node
    }

    /// The columns of the aggregated subtree read above it: the joins on
    /// `path` read them only as keys, and `parts` only as plain keys. `None`
    /// when anything else above reads the subtree.
    fn boundary_keys(
        input: &RelationNode,
        path: &[Side],
        parts: &AggregateParts,
    ) -> Option<Vec<ColumnRef>> {
        let subtree = Self::follow(input, path);
        let inside = |reference: &ExecutionExpr| match reference {
            ExecutionExpr::Column(column) => subtree.emits(column.scan),
            ExecutionExpr::Output(output)
            | ExecutionExpr::DecimalOutput { output, .. } => {
                subtree.emits_output(*output)
            }
            _ => false,
        };
        let mut keys = Vec::new();
        let add = |column: ColumnRef, keys: &mut Vec<ColumnRef>| {
            if !keys.contains(&column) {
                keys.push(column);
            }
        };
        let mut node = input;
        for side in path {
            let RelationNode::Join {
                left,
                right,
                keys: join_keys,
                on_filters,
                mark,
                ..
            } = node
            else {
                return None;
            };
            for key in join_keys {
                for value in [key.left(), key.right()] {
                    match value {
                        RelationValueRef::Column(column)
                            if subtree.emits(column.scan) =>
                        {
                            add(column, &mut keys);
                        }
                        RelationValueRef::Output { output, .. }
                            if subtree.emits_output(output) =>
                        {
                            return None;
                        }
                        _ => {}
                    }
                }
            }
            // A volatile condition is evaluated once per joined row, so
            // fewer times over the groups.
            let mut reads_subtree = false;
            for filter in on_filters {
                filter.for_each_reference(&mut |reference| {
                    reads_subtree |= inside(reference)
                });
            }
            if reads_subtree || on_filters.iter().any(ExecutionExpr::is_volatile) {
                return None;
            }
            if let Some(RelationMark::Filter { null_test, .. }) = mark
                && subtree.emits(null_test.scan)
            {
                return None;
            }
            node = side.child(left, right);
        }
        for group in parts.groups() {
            match group.expression() {
                ExecutionExpr::Column(column) if subtree.emits(column.scan) => {
                    add(*column, &mut keys);
                }
                expression => {
                    let mut reads_subtree = false;
                    expression.for_each_reference(&mut |reference| {
                        reads_subtree |= inside(reference);
                    });
                    if reads_subtree {
                        return None;
                    }
                }
            }
        }
        Some(keys)
    }

    /// PostgreSQL's estimate of the groups of `keys` over `rows` rows of
    /// `subtree`, from Vars of the level's range table. `None` when a key's
    /// scan belongs to another planner's range table.
    unsafe fn estimate_key_groups(
        root: *mut pg_sys::PlannerInfo,
        subtree: &RelationNode,
        keys: &[ColumnRef],
        rows: f64,
    ) -> Option<f64> {
        let mut vars: *mut pg_sys::List = ptr::null_mut();
        for key in keys {
            let scan = subtree.find_scan(key.scan)?;
            if scan.root != root {
                return None;
            }
            let var = unsafe {
                pg_sys::makeVar(
                    scan.relation.range_table_index as i32,
                    key.attno,
                    key.declared_type.type_oid,
                    key.declared_type.typmod,
                    key.declared_type.collation,
                    0,
                )
            };
            vars = unsafe { pg_sys::lappend(vars, var.cast()) };
        }
        Some(unsafe {
            pg_sys::estimate_num_groups(
                root,
                vars,
                rows,
                ptr::null_mut(),
                ptr::null_mut(),
            )
        })
    }

    /// Put `first` over the subtree at the end of `path`, estimating
    /// `groups` rows, read each key of `keys` from its output `references`
    /// in the joins on the path, and scale their estimates by `factor`.
    /// Returns `false`, changing nothing, when a join key does not accept
    /// the output.
    ///
    /// Each join on the path keeps its selectivities, and its estimates are
    /// scaled by `factor`, the aggregated input's reduction in rows: each join
    /// on the path is an inner join or emits the aggregated side without
    /// NULL-extending it, so PostgreSQL's join size formulas
    /// (`calc_joinrel_size_estimate`) are linear in that side's rows before
    /// rounding and clamping. The conditions read base columns and the
    /// grouping keeps every join key's distinct values, so the selectivities
    /// hold. Each scaled estimate is normalized by `clamp_row_est`, as
    /// PostgreSQL normalizes every join estimate. This approximates
    /// PostgreSQL's eager aggregation, which re-estimates each join from its
    /// grouped input (`make_grouped_join_rel`), up to that rounding.
    fn rewrite_path(
        input: &mut RelationNode,
        path: &[Side],
        keys: &[ColumnRef],
        references: &[RelationValueRef],
        factor: f64,
        first: AggregateParts,
        groups: f64,
    ) -> bool {
        let rebound = |value: RelationValueRef| match value {
            RelationValueRef::Column(column) => keys
                .iter()
                .position(|key| *key == column)
                .map_or(value, |index| references[index]),
            output => output,
        };
        // Check every rewritten key before changing the tree.
        let mut new_keys = Vec::with_capacity(path.len());
        let mut node = &*input;
        for side in path {
            let RelationNode::Join {
                left,
                right,
                keys: join_keys,
                ..
            } = node
            else {
                return false;
            };
            let mut rewritten = Vec::with_capacity(join_keys.len());
            for key in join_keys {
                let Ok(key) = JoinKey::try_new(
                    rebound(key.left()),
                    rebound(key.right()),
                    key.operator(),
                ) else {
                    return false;
                };
                rewritten.push(key);
            }
            new_keys.push(rewritten);
            node = side.child(left, right);
        }
        let mut node = input;
        for (side, rewritten) in path.iter().zip(new_keys) {
            let RelationNode::Join {
                left,
                right,
                keys: join_keys,
                estimated_key_rows,
                estimated_rows,
                ..
            } = node
            else {
                unreachable!("an aggregated path runs through joins");
            };
            *join_keys = rewritten;
            // SAFETY: `clamp_row_est` only computes on its argument.
            unsafe {
                *estimated_key_rows =
                    pg_sys::clamp_row_est(*estimated_key_rows * factor);
                *estimated_rows = pg_sys::clamp_row_est(*estimated_rows * factor);
            }
            node = side.child_mut(left, right);
        }
        node.wrap(|subtree| RelationNode::aggregate(subtree, first, groups));
        true
    }
}
