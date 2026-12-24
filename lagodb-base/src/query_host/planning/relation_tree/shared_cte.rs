//! A necessary condition for the rows the references of a shared CTE read,
//! computed inside the CTE.
//!
//! PostgreSQL plans a CTE it does not inline once, before the query reading
//! it, and every reference filters the stored rows above its scan. A row no
//! reference keeps is computed and stored for nothing. When the tree reads
//! every reference (`absorbs_every_cte`) and the CTE is not written
//! `MATERIALIZED`, the tree derives from the references' filters a condition
//! every row some reference keeps satisfies, and filters the body by it as
//! deep as the condition's column passes through unchanged. Each reference
//! keeps its own filter, and every reference still reads the one computation
//! of the body, so the rows read are unchanged; the body only stops
//! computing, for the rows no reference keeps, the projections and aggregate
//! arguments PostgreSQL computes for them (`query-offload-semantics.md`).
//!
//! Each reference `i` keeps a row only if every one of its filter conjuncts
//! holds. For a column `c`, `P_ic` is the conjunction of reference `i`'s
//! conjuncts that read `c` and nothing else. A row reference `i` keeps
//! satisfies every `P_ic`, so a row some reference keeps satisfies, for every
//! column `c`, `OR_i P_ic`; a column some reference does not filter alone
//! contributes nothing. Each derived conjunct reads one column, so it passes
//! a grouping, a set operation or a join on its own, where a disjunction of
//! the references' whole filters would stop at the first aggregate whose
//! output a filter also reads (`year_total > 0`).
//!
//! A derived conjunct raises no error of its own wherever it runs
//! ([`ExecutionExpr::cannot_fail`]), and is rebuilt only from comparisons,
//! IN lists, NULL and Boolean tests of the column and constants, and the
//! casts that keep the value. It moves through a node only where filtering
//! the node's input by the moved conjunct removes exactly the output rows the
//! conjunct rejects: a filter, a projection or a grouping key that passes the
//! column unchanged, every branch of a UNION ALL, of a UNION or of an
//! INTERSECT, and the side of a join that is not NULL-extended. A grouping
//! with grouping sets keeps it above, since a set without the key still
//! aggregates the rows; so does a float key, whose hash grouping tells apart
//! values PostgreSQL's equality finds equal, and, for the same reason, a
//! UNION or INTERSECT over a float column. An EXCEPT keeps it above, as
//! PostgreSQL's `recurse_pushdown_safe` does. A branch whose column is
//! computed is left unfiltered, which only keeps more rows. Text comparisons
//! are admitted only under byte equality or byte ordering
//! (`PgTextComparisonSemantics`), so a moved comparison gives one result for
//! every key value a grouping or a deduplication finds equal.
//!
//! A conjunct reaching a table scan joins the scan's own filter, so the
//! provider prunes by it too; EXPLAIN shows it as the scan's Derived Filter.
//! The estimates stay PostgreSQL's for the unfiltered CTE.
//!
//! The joins above the references imply a condition too, which filters the
//! body with a semijoin (`join_keys`).

mod join_keys;

use lagodb_core::query_contract::{CteId, OutputId};
use lagodb_query::plan::{ExecutionExpr, SetOperationKind};
use pgrx::pg_sys;

use super::node::RelationNode;

pub(super) use join_keys::ReferenceJoins;

/// The leaf filters of the references to one CTE, each by CTE column
/// position: the conjuncts that read only that column, rebound to the CTE
/// body's output.
pub(super) struct ReferenceFilters {
    cte: CteId,
    /// The CTE body's output, one value per column.
    columns: Vec<ExecutionExpr>,
    /// One entry per reference, with one list of conjuncts per column.
    references: Vec<Vec<Vec<ExecutionExpr>>>,
}

/// A derived conjunct on its way down the body, with the value it reads at
/// the current node.
struct Conjunct {
    predicate: ExecutionExpr,
    reads: ExecutionExpr,
}

impl ReferenceFilters {
    /// The filters of CTE `cte`, whose body emits `columns`, one value per
    /// column, before any reference is collected.
    pub(super) const fn new(cte: CteId, columns: Vec<ExecutionExpr>) -> Self {
        Self {
            cte,
            columns,
            references: Vec::new(),
        }
    }

    /// Filter `body`, the CTE's body, by the condition the collected
    /// references' filters imply.
    pub(super) fn restrict(&self, body: &mut RelationNode) {
        if !self.references.is_empty() {
            push_conjuncts(body, self.derived_conjuncts(), true);
        }
    }

    /// Add the leaf filter of each reference to the CTE in `node`. Returns
    /// `false` when a reference has no filter of its own, so no row of the
    /// CTE goes unread.
    pub(super) fn collect(&mut self, node: &RelationNode) -> bool {
        if let RelationNode::Filter {
            input, predicates, ..
        } = node
            && let RelationNode::Subquery { input: scan, .. } = input.as_ref()
            && let RelationNode::CteScan {
                cte: scanned,
                outputs,
                ..
            } = scan.as_ref()
            && *scanned == self.cte
        {
            let columns = &self.columns;
            let mut restricted = vec![Vec::new(); columns.len()];
            for predicate in predicates {
                split_conjuncts(predicate, &mut |conjunct| {
                    let Some(reads) = single_reference(conjunct) else {
                        return;
                    };
                    let Some(output) = reads.output_id() else {
                        return;
                    };
                    let Some(position) =
                        outputs.iter().position(|candidate| *candidate == output)
                    else {
                        return;
                    };
                    if !same_representation(&reads, &columns[position]) {
                        return;
                    }
                    if let Some(rebound) =
                        rebind(conjunct, &reads, &columns[position])
                    {
                        restricted[position].push(rebound);
                    }
                });
            }
            self.references.push(restricted);
            return true;
        }
        if let RelationNode::CteScan { cte: scanned, .. } = node
            && *scanned == self.cte
        {
            return false;
        }
        let mut complete = true;
        node.for_each_child(&mut |child| complete &= self.collect(child));
        complete
    }

    /// For each column every reference filters alone, `OR_i P_ic` on the
    /// body's output, with a reference's conjuncts on it ANDed and equal
    /// disjuncts kept once.
    fn derived_conjuncts(&self) -> Vec<Conjunct> {
        let mut conjuncts = Vec::new();
        for (position, column) in self.columns.iter().enumerate() {
            let Some(predicate) = any_reference(
                self.references
                    .iter()
                    .map(|reference| reference[position].clone()),
            ) else {
                continue;
            };
            conjuncts.push(Conjunct {
                predicate,
                reads: column.clone(),
            });
        }
        conjuncts
    }
}

/// The disjunction over `references` of the conjunction of each one's
/// conjuncts, with equal disjuncts kept once. `None` when a reference has no
/// conjunct.
fn any_reference(
    references: impl IntoIterator<Item = Vec<ExecutionExpr>>,
) -> Option<ExecutionExpr> {
    let mut disjuncts: Vec<ExecutionExpr> = Vec::new();
    for mut conjuncts in references {
        let restriction = match conjuncts.len() {
            0 => return None,
            1 => conjuncts.remove(0),
            _ => ExecutionExpr::And(conjuncts.into_boxed_slice()),
        };
        if !disjuncts.contains(&restriction) {
            disjuncts.push(restriction);
        }
    }
    match disjuncts.len() {
        0 | 1 => disjuncts.pop(),
        _ => Some(ExecutionExpr::Or(disjuncts.into_boxed_slice())),
    }
}

/// Move `conjuncts`, which read values `node` emits, as deep into `node` as
/// they pass unchanged; the ones that stop at `node` filter it when
/// `wrappable`, and are dropped otherwise. The new filter keeps `node`'s
/// estimate.
fn push_conjuncts(
    node: &mut RelationNode,
    conjuncts: Vec<Conjunct>,
    wrappable: bool,
) {
    if conjuncts.is_empty() {
        return;
    }
    let stopped = push_into_inputs(node, conjuncts);
    if stopped.is_empty() || !wrappable {
        return;
    }
    let estimated_rows = node.estimated_rows();
    node.wrap(|input| RelationNode::Filter {
        input: Box::new(input),
        predicates: stopped
            .into_iter()
            .map(|conjunct| conjunct.predicate)
            .collect(),
        estimated_rows,
    });
}

/// Move each conjunct into the input of `node` it passes through. Returns the
/// conjuncts that stop above `node`.
fn push_into_inputs(
    node: &mut RelationNode,
    conjuncts: Vec<Conjunct>,
) -> Vec<Conjunct> {
    match node {
        // A table scan filters by the conjuncts with its own filter.
        RelationNode::Scan(scan) => {
            scan.derived_filter
                .extend(conjuncts.into_iter().map(|conjunct| conjunct.predicate));
            Vec::new()
        }
        // A conjunct that stops below a filter joins its predicates, so a
        // reference to another CTE keeps its one filter over its scan.
        RelationNode::Filter {
            input, predicates, ..
        } => {
            let stopped = push_into_inputs(input, conjuncts);
            predicates.extend(stopped.into_iter().map(|conjunct| conjunct.predicate));
            Vec::new()
        }
        RelationNode::Having { input, .. } | RelationNode::Subquery { input, .. } => {
            push_into_inputs(input, conjuncts)
        }
        RelationNode::Project {
            input, expressions, ..
        } => {
            let mut passed = Vec::new();
            let mut stopped = Vec::new();
            for conjunct in conjuncts {
                let source = conjunct.reads.output_id().and_then(|output| {
                    expressions
                        .iter()
                        .find(|expression| expression.output() == output)
                        .map(|expression| expression.expression())
                });
                match source.and_then(|source| conjunct.moved_to(source)) {
                    Some(moved) => passed.push(moved),
                    None => stopped.push(conjunct),
                }
            }
            push_conjuncts(input, passed, true);
            stopped
        }
        RelationNode::Aggregate { input, parts, .. } => {
            let mut passed = Vec::new();
            let mut stopped = Vec::new();
            for conjunct in conjuncts {
                let source = conjunct
                    .reads
                    .output_id()
                    .and_then(|output| parts.pass_through_group(output));
                match source.and_then(|source| conjunct.moved_to(source)) {
                    Some(moved) => passed.push(moved),
                    None => stopped.push(conjunct),
                }
            }
            push_conjuncts(input, passed, true);
            stopped
        }
        RelationNode::SetOperation {
            kind,
            inputs,
            outputs,
            execution_types,
            ..
        } if *kind != SetOperationKind::Except => {
            // A deduplicating set operation compares whole rows: over a
            // float column it tells apart values PostgreSQL finds equal.
            let deduplicates = *kind != SetOperationKind::UnionAll;
            let positions = conjuncts
                .iter()
                .map(|conjunct| {
                    let position = conjunct.reads.output_id().and_then(|output| {
                        outputs.iter().position(|candidate| *candidate == output)
                    })?;
                    let float = matches!(
                        execution_types[position].type_oid,
                        pg_sys::FLOAT4OID | pg_sys::FLOAT8OID
                    );
                    (!(deduplicates && float)).then_some(position)
                })
                .collect::<Vec<_>>();
            for input in inputs.iter_mut() {
                let Some(branch_outputs) = set_operation_columns(input) else {
                    continue;
                };
                let moved = conjuncts
                    .iter()
                    .zip(&positions)
                    .filter_map(|(conjunct, position)| {
                        let branch = conjunct
                            .reads
                            .with_output(branch_outputs[(*position)?])?;
                        conjunct.moved_to(&branch)
                    })
                    .collect();
                // A branch is a set operation's input as it is: no filter
                // may wrap it.
                push_conjuncts(input, moved, false);
            }
            Vec::new()
        }
        RelationNode::Join {
            join_type,
            left,
            right,
            ..
        } => {
            let mut to_left = Vec::new();
            let mut to_right = Vec::new();
            let mut stopped = Vec::new();
            for conjunct in conjuncts {
                if !join_type.null_extends_left() && emitted_by(left, &conjunct.reads)
                {
                    to_left.push(conjunct);
                } else if join_type.emits_right()
                    && !join_type.null_extends_right()
                    && emitted_by(right, &conjunct.reads)
                {
                    to_right.push(conjunct);
                } else {
                    stopped.push(conjunct);
                }
            }
            push_conjuncts(left, to_left, true);
            push_conjuncts(right, to_right, true);
            stopped
        }
        RelationNode::Window { .. }
        | RelationNode::SetOperation { .. }
        | RelationNode::CteScan { .. } => conjuncts,
    }
}

/// The column outputs of `node` as a set operation's input, in column order.
fn set_operation_columns(node: &RelationNode) -> Option<Vec<OutputId>> {
    match node {
        RelationNode::Project { expressions, .. } => Some(
            expressions
                .iter()
                .map(|expression| expression.output())
                .collect(),
        ),
        RelationNode::SetOperation { outputs, .. } => Some(outputs.to_vec()),
        _ => None,
    }
}

/// Whether a predicate built for the reference `current` reads the reference
/// `source` the same way: both are plain references, a column or an output,
/// and both read their value in the same fixed decimal type, or neither does.
/// A NUMERIC column a projection passes on unchanged is read as its output in
/// that column's type. A computed `source` passes nothing unchanged.
fn same_representation(current: &ExecutionExpr, source: &ExecutionExpr) -> bool {
    current.is_simple_reference()
        && source.is_simple_reference()
        && current.decimal_type() == source.decimal_type()
}

fn emitted_by(node: &RelationNode, value: &ExecutionExpr) -> bool {
    match value {
        ExecutionExpr::Column(column) => node.emits(column.scan),
        _ => value
            .output_id()
            .is_some_and(|output| node.emits_output(output)),
    }
}

/// Call `visit` with each conjunct of `predicate`.
fn split_conjuncts(predicate: &ExecutionExpr, visit: &mut dyn FnMut(&ExecutionExpr)) {
    match predicate {
        ExecutionExpr::And(conjuncts) => {
            for conjunct in conjuncts {
                split_conjuncts(conjunct, visit);
            }
        }
        _ => visit(predicate),
    }
}

/// The one value `predicate` reads, when it reads exactly one and cannot
/// raise an error wherever it runs.
fn single_reference(predicate: &ExecutionExpr) -> Option<ExecutionExpr> {
    if !predicate.cannot_fail(&|_| false) {
        return None;
    }
    let mut reads: Option<ExecutionExpr> = None;
    let mut single = true;
    predicate.for_each_reference(&mut |reference| match &reads {
        Some(existing) => single &= existing.same_reference(reference),
        None => reads = Some(reference.clone()),
    });
    reads.filter(|_| single)
}

/// `predicate`, a predicate reading only `from`, reading `to` instead.
/// `None` for a node outside the shapes a derived conjunct is rebuilt from.
fn rebind(
    predicate: &ExecutionExpr,
    from: &ExecutionExpr,
    to: &ExecutionExpr,
) -> Option<ExecutionExpr> {
    let rebind_box = |value: &ExecutionExpr| rebind(value, from, to).map(Box::new);
    let rebind_all = |items: &[ExecutionExpr]| {
        items
            .iter()
            .map(|item| rebind(item, from, to))
            .collect::<Option<Box<[_]>>>()
    };
    Some(match predicate {
        ExecutionExpr::Output(_)
        | ExecutionExpr::DecimalOutput { .. }
        | ExecutionExpr::Column(_) => {
            if !predicate.same_reference(from) {
                return None;
            }
            to.clone()
        }
        ExecutionExpr::Value(_)
        | ExecutionExpr::Null(_)
        | ExecutionExpr::DecimalValue { .. }
        | ExecutionExpr::BpcharValue { .. } => predicate.clone(),
        ExecutionExpr::Comparison {
            operator,
            left,
            right,
        } => ExecutionExpr::Comparison {
            operator: *operator,
            left: rebind_box(left)?,
            right: rebind_box(right)?,
        },
        ExecutionExpr::DecimalBoundComparison {
            kind,
            operand,
            bound,
            operand_type,
        } => ExecutionExpr::DecimalBoundComparison {
            kind: *kind,
            operand: rebind_box(operand)?,
            bound: *bound,
            operand_type: *operand_type,
        },
        ExecutionExpr::InList {
            value,
            list,
            negated,
        } => ExecutionExpr::InList {
            value: rebind_box(value)?,
            list: rebind_all(list)?,
            negated: *negated,
        },
        ExecutionExpr::And(items) => ExecutionExpr::And(rebind_all(items)?),
        ExecutionExpr::Or(items) => ExecutionExpr::Or(rebind_all(items)?),
        ExecutionExpr::StrictTrue(value) => {
            ExecutionExpr::StrictTrue(rebind_box(value)?)
        }
        ExecutionExpr::StrictFalse(value) => {
            ExecutionExpr::StrictFalse(rebind_box(value)?)
        }
        ExecutionExpr::IsNull(value) => ExecutionExpr::IsNull(rebind_box(value)?),
        ExecutionExpr::IsNotNull(value) => {
            ExecutionExpr::IsNotNull(rebind_box(value)?)
        }
        ExecutionExpr::IsNan(value) => ExecutionExpr::IsNan(rebind_box(value)?),
        ExecutionExpr::IsNotNan(value) => ExecutionExpr::IsNotNan(rebind_box(value)?),
        ExecutionExpr::Not(value) => ExecutionExpr::Not(rebind_box(value)?),
        ExecutionExpr::BooleanTest { kind, value } => ExecutionExpr::BooleanTest {
            kind: *kind,
            value: rebind_box(value)?,
        },
        ExecutionExpr::Relabel { value, result_type } => ExecutionExpr::Relabel {
            value: rebind_box(value)?,
            result_type: *result_type,
        },
        ExecutionExpr::WidenInteger { value, result_type } => {
            ExecutionExpr::WidenInteger {
                value: rebind_box(value)?,
                result_type: *result_type,
            }
        }
        _ => return None,
    })
}

impl Conjunct {
    /// This conjunct reading `source`, the value its current value passes
    /// from: a reference to a column or output in the same representation.
    fn moved_to(&self, source: &ExecutionExpr) -> Option<Self> {
        if !same_representation(&self.reads, source) {
            return None;
        }
        Some(Self {
            predicate: rebind(&self.predicate, &self.reads, source)?,
            reads: source.clone(),
        })
    }
}
