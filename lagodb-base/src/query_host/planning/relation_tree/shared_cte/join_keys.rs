//! A semijoin inside a shared CTE that keeps the keys its references join.
//!
//! A reference often restricts the CTE through a join rather than by a filter
//! of its own: `weekly.week = day.week AND day.month = 5`. A CTE row whose key
//! matches no row of the filtered table is dropped by that join, whatever is
//! above it. When every reference joins one CTE column to the same column of
//! the same table, a row some reference keeps has its key among
//! `{t.key : OR_i P_i(t)}`, where `P_i` is reference `i`'s filter on the table.
//! The body then semijoins the scan its column comes from to one more scan of
//! the table, filtered by `OR_i P_i`. Each reference keeps its own join.
//!
//! A join counts for a reference when it drops the unmatched rows of the
//! reference's side, and only joins that do not NULL-extend that side,
//! filters and subquery boundaries lie between the two: grouping and windows
//! compute other values from fewer rows. No condition between the two may be
//! volatile, since PostgreSQL evaluates it on the rows the join drops as well.
//! Inside the body the column passes what a derived conjunct passes, except a
//! set operation.
//!
//! The added scan reads the table once more, so the semijoin is added only
//! where PostgreSQL's estimates say it saves more rows than it reads. The
//! estimates need statistics of the key columns, and are of distinct keys, not
//! of rows: a filter on the weekday keeps one row in seven and every week.

use std::iter;

use lagodb_core::expr::ColumnRef;
use lagodb_core::query_contract::{CteId, OutputId, ScanId};
use lagodb_query::plan::{
    ExecutionExpr, HashBuildEstimate, JoinKey, JoinType, RelationValueRef,
};
use pgrx::pg_sys;

use super::super::ScanOrigin;
use super::super::node::{RelationNode, RelationScan};
use super::{
    any_reference, emitted_by, rebind, same_representation, single_reference,
    split_conjuncts,
};
use crate::query_host::planning::expression::QueryExpressionPlanner;

/// The filtered tables each reference to one CTE is joined to.
pub(in crate::query_host::planning::relation_tree) struct ReferenceJoins {
    cte: CteId,
    references: Vec<Vec<KeyTable>>,
}

/// A join above a reference, seen from the reference's side.
#[derive(Clone, Copy)]
struct JoinInput<'a> {
    keys: &'a [JoinKey],
    other: &'a RelationNode,
}

/// A filtered table whose column a reference's CTE column equals.
struct KeyTable {
    /// The CTE column's position.
    position: usize,
    /// The join's key, whose column of this table is `column`.
    key: JoinKey,
    column: ColumnRef,
    /// The reference's scan of the table, without its filter.
    scan: RelationScan,
    /// The scan's filter, by conjunct, each with the one column it reads.
    conjuncts: Vec<(ExecutionExpr, ColumnRef)>,
}

/// The scan in a CTE's body that a CTE column's values come from.
struct KeySource<'a> {
    /// The [`RelationNode::Scan`].
    node: &'a mut RelationNode,
    column: ColumnRef,
    /// The rows of the largest join above the scan.
    joined_rows: f64,
}

impl ReferenceJoins {
    pub(in crate::query_host::planning::relation_tree) const fn new(
        cte: CteId,
    ) -> Self {
        Self {
            cte,
            references: Vec::new(),
        }
    }

    /// Add the joins of each reference to the CTE in the tree `root`.
    pub(in crate::query_host::planning::relation_tree) fn collect(
        &mut self,
        root: &RelationNode,
    ) {
        self.collect_below(root, &mut Vec::new());
    }

    /// Add the references in `node`, whose rows each of `joins` drops when
    /// they match no row of its other input.
    fn collect_below<'a>(
        &mut self,
        node: &'a RelationNode,
        joins: &mut Vec<JoinInput<'a>>,
    ) {
        match node {
            RelationNode::CteScan { cte, outputs, .. } if *cte == self.cte => {
                let tables = joins
                    .iter()
                    .flat_map(|join| {
                        join.keys.iter().filter_map(move |key| {
                            KeyTable::joined_by(*key, join.other, outputs)
                        })
                    })
                    .collect();
                self.references.push(tables);
            }
            RelationNode::Subquery { input, .. } => self.collect_below(input, joins),
            // Below a volatile filter, as below a grouping, no join above counts.
            RelationNode::Filter {
                input, predicates, ..
            } if !predicates.iter().any(ExecutionExpr::is_volatile) => {
                self.collect_below(input, joins);
            }
            RelationNode::Join {
                join_type,
                left,
                right,
                keys,
                on_filters,
                ..
            } => {
                // The join's own keys still count: the engine evaluates a
                // volatile `on_filters` only on pairs whose keys match.
                let mut own_joins = Vec::new();
                let joins = if on_filters.iter().any(ExecutionExpr::is_volatile) {
                    &mut own_joins
                } else {
                    joins
                };
                let drops_unmatched =
                    matches!(join_type, JoinType::Inner | JoinType::LeftSemi);
                for (input, other, null_extended) in [
                    (left, right, join_type.null_extends_left()),
                    (right, left, join_type.null_extends_right()),
                ] {
                    if null_extended {
                        self.collect_below(input, &mut Vec::new());
                        continue;
                    }
                    let outer_joins = joins.len();
                    if drops_unmatched {
                        joins.push(JoinInput { keys, other });
                    }
                    self.collect_below(input, joins);
                    joins.truncate(outer_joins);
                }
            }
            _ => node.for_each_child(&mut |child| {
                self.collect_below(child, &mut Vec::new());
            }),
        }
    }

    /// Semijoin the scan in `body` that one of the CTE's columns comes from
    /// to the keys the references join it to. `columns` are the values `body`
    /// emits, one per CTE column; the added scan is registered in `scans` and
    /// `expressions`.
    pub(in crate::query_host::planning::relation_tree) unsafe fn restrict(
        &self,
        body: &mut RelationNode,
        columns: &[ExecutionExpr],
        scans: &mut Vec<ScanOrigin>,
        expressions: &mut QueryExpressionPlanner,
    ) {
        let mut best: Option<(f64, Vec<&KeyTable>)> = None;
        for tables in self.shared_tables() {
            let kept = KeySource::find(body, &columns[tables[0].position], None)
                .and_then(|source| unsafe { source.kept_fraction(&tables) });
            if let Some(kept) = kept
                && best.as_ref().is_none_or(|(least, _)| kept < *least)
            {
                best = Some((kept, tables));
            }
        }
        if let Some((_, tables)) = best
            && let Some(source) =
                KeySource::find(body, &columns[tables[0].position], None)
        {
            source.semijoin(&tables, scans, expressions);
        }
    }

    /// Each table column every reference joins one CTE column to, as the
    /// table of each reference.
    fn shared_tables(&self) -> Vec<Vec<&KeyTable>> {
        let Some((first, others)) = self.references.split_first() else {
            return Vec::new();
        };
        first
            .iter()
            .filter_map(|table| {
                iter::once(Some(table))
                    .chain(others.iter().map(|tables| {
                        tables.iter().find(|other| table.has_same_key(other))
                    }))
                    .collect()
            })
            .collect()
    }
}

impl KeyTable {
    /// The table of `other` that `key` joins one of a reference's `outputs`
    /// to. `None` without a filter, or when part of the filter cannot move to
    /// another scan of the table: the estimates count the whole filter.
    fn joined_by(
        key: JoinKey,
        other: &RelationNode,
        outputs: &[OutputId],
    ) -> Option<Self> {
        let position = |value: RelationValueRef| match value {
            RelationValueRef::Output { output, .. } => {
                outputs.iter().position(|candidate| *candidate == output)
            }
            RelationValueRef::Column(_) => None,
        };
        let (position, value) = match position(key.left()) {
            Some(position) => (position, key.right()),
            None => (position(key.right())?, key.left()),
        };
        let column = value.column()?;
        if other.null_extends(column.scan) {
            return None;
        }
        let scan = other.find_scan(column.scan)?;
        let mut conjuncts = Vec::new();
        let mut movable = true;
        split_conjuncts(&scan.filter.as_ref()?.exact, &mut |conjunct| {
            match single_reference(conjunct) {
                Some(ExecutionExpr::Column(reads)) => {
                    let value = ExecutionExpr::Column(reads);
                    movable &= rebind(conjunct, &value, &value).is_some();
                    conjuncts.push((conjunct.clone(), reads));
                }
                _ => movable = false,
            }
        });
        movable.then(|| Self {
            position,
            key,
            column,
            scan: RelationScan {
                root: scan.root,
                scan: scan.scan,
                relation: scan.relation,
                filter: None,
                derived_filter: Vec::new(),
                estimated_rows: scan.estimated_rows,
            },
            conjuncts,
        })
    }

    /// Whether `other` joins the same CTE column to the same column of the
    /// same table, read as the same user.
    fn has_same_key(&self, other: &Self) -> bool {
        // SAFETY: both scans are of the query PostgreSQL is planning.
        let source = |table: &Self| unsafe {
            (
                (*table.scan.relation.range_table_entry).relid,
                (*table.scan.relation.input_rel).userid,
            )
        };
        self.position == other.position
            && self.key.operator() == other.key.operator()
            && self.column.attno == other.column.attno
            && self.column.value_type == other.column.value_type
            && source(self) == source(other)
    }
}

impl<'a> KeySource<'a> {
    /// The scan in `node` that `value`, a value `node` emits, comes from
    /// unchanged. `None` when a filter on the scan would not remove exactly
    /// the rows of `node` a filter on the value removes, or when no join is
    /// above the scan.
    fn find(
        node: &'a mut RelationNode,
        value: &ExecutionExpr,
        joined_rows: Option<f64>,
    ) -> Option<Self> {
        match node {
            RelationNode::Scan(_) => {
                let ExecutionExpr::Column(column) = value else {
                    return None;
                };
                Some(Self {
                    node,
                    column: *column,
                    joined_rows: joined_rows?,
                })
            }
            RelationNode::Filter { input, .. }
            | RelationNode::Having { input, .. }
            | RelationNode::Subquery { input, .. } => {
                Self::find(input, value, joined_rows)
            }
            RelationNode::Project {
                input, expressions, ..
            } => {
                let output = value.output_id()?;
                let source = expressions
                    .iter()
                    .find(|expression| expression.output() == output)?
                    .expression();
                if !same_representation(value, source) {
                    return None;
                }
                Self::find(input, source, joined_rows)
            }
            RelationNode::Aggregate { input, parts, .. } => {
                let source = parts.pass_through_group(value.output_id()?)?;
                if !same_representation(value, source) {
                    return None;
                }
                Self::find(input, source, joined_rows)
            }
            RelationNode::Join {
                join_type,
                left,
                right,
                estimated_rows,
                ..
            } => {
                let joined_rows = Some(
                    joined_rows
                        .map_or(*estimated_rows, |rows| rows.max(*estimated_rows)),
                );
                if !join_type.null_extends_left() && emitted_by(left, value) {
                    Self::find(left, value, joined_rows)
                } else if join_type.emits_right()
                    && !join_type.null_extends_right()
                    && emitted_by(right, value)
                {
                    Self::find(right, value, joined_rows)
                } else {
                    None
                }
            }
            RelationNode::Window { .. }
            | RelationNode::SetOperation { .. }
            | RelationNode::CteScan { .. } => None,
        }
    }

    /// The fraction of the scan's distinct keys that the filters of `tables`,
    /// one per reference, keep. `None` when the semijoin is not worth it: its
    /// hash table outgrows `hash_mem`, or it reads at least as many rows, the
    /// table's and the scan's, as the joins above it are spared.
    unsafe fn kept_fraction(&self, tables: &[&KeyTable]) -> Option<f64> {
        let RelationNode::Scan(scan) = &*self.node else {
            return None;
        };
        let keys = unsafe { scan.distinct_values(self.column) }?;
        let kept_keys = tables
            .iter()
            .map(|table| unsafe { table.scan.distinct_values(table.column) })
            .sum::<Option<f64>>()?;
        let kept = (kept_keys / keys).min(1.0);
        let table = tables[0];
        let key_type = table.column.value_type;
        let build = HashBuildEstimate::new(Self::key_rows(tables), unsafe {
            pg_sys::get_typavgwidth(key_type.type_oid, key_type.typmod)
        });
        let read_rows =
            unsafe { (*table.scan.relation.input_rel).tuples } + scan.estimated_rows;
        (read_rows < self.joined_rows * (1.0 - kept) && build.fits_hash_memory())
            .then_some(kept)
    }

    /// The rows of the table that the filter of any reference keeps, at most.
    fn key_rows(tables: &[&KeyTable]) -> f64 {
        let rows = tables
            .iter()
            .map(|table| table.scan.estimated_rows)
            .sum::<f64>();
        unsafe {
            pg_sys::clamp_row_est(
                rows.min((*tables[0].scan.relation.input_rel).tuples),
            )
        }
    }

    /// Semijoin the scan to one more scan of the table of `tables`, which
    /// keeps the rows any of their filters keeps. The scan's estimate stays
    /// PostgreSQL's. Changes nothing when the engine cannot join the columns.
    fn semijoin(
        self,
        tables: &[&KeyTable],
        scans: &mut Vec<ScanOrigin>,
        expressions: &mut QueryExpressionPlanner,
    ) -> Option<()> {
        let table = tables[0];
        let scan = ScanId::from_index(scans.len());
        let key = JoinKey::try_new(
            RelationValueRef::Column(self.column),
            RelationValueRef::Column(ColumnRef {
                scan,
                ..table.column
            }),
            table.key.operator(),
        )
        .ok()?;
        let mut references = Vec::with_capacity(tables.len());
        for table in tables {
            let mut conjuncts = Vec::with_capacity(table.conjuncts.len());
            for (conjunct, reads) in &table.conjuncts {
                let column = ColumnRef { scan, ..*reads };
                expressions.record_column(column).ok()?;
                conjuncts.push(rebind(
                    conjunct,
                    &ExecutionExpr::Column(*reads),
                    &ExecutionExpr::Column(column),
                )?);
            }
            references.push(conjuncts);
        }
        let filter = any_reference(references)?;
        expressions.record_join_key(key).ok()?;
        scans.push(ScanOrigin {
            root: table.scan.root,
        });
        let keys = RelationNode::Scan(RelationScan {
            root: table.scan.root,
            scan,
            relation: table.scan.relation,
            filter: None,
            derived_filter: vec![filter],
            estimated_rows: Self::key_rows(tables),
        });
        let estimated_rows = self.node.estimated_rows();
        self.node.wrap(|source| RelationNode::Join {
            join_type: JoinType::LeftSemi,
            left: Box::new(source),
            right: Box::new(keys),
            keys: vec![key],
            on_filters: Vec::new(),
            null_aware: false,
            mark: None,
            prefers_right_build: false,
            estimated_key_rows: estimated_rows,
            estimated_rows,
        });
        Some(())
    }
}
