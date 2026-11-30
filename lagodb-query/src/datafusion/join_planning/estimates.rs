//! PostgreSQL relation estimates keyed for lookup from a physical plan.

use std::collections::HashMap;

use arrow_schema::Schema;
use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateOutputMode};

use crate::datafusion::parallel::ParallelTableScanExec;
use crate::datafusion::table_scan::ExternalTableScanExec;
use crate::plan::{AggCall, QueryFragment, QueryNode};

#[derive(Debug, Clone, Copy)]
pub(super) struct RelationEstimate {
    rows: f64,
    width: i32,
}

impl RelationEstimate {
    /// Statistics with estimated size only. PostgreSQL's per-column statistics
    /// stay in the planner, so columns remain unknown.
    pub(super) fn statistics(self, schema: &Schema) -> Statistics {
        let mut statistics = Statistics::new_unknown(schema);
        statistics.num_rows = Precision::Inexact(self.rows as usize);
        statistics.total_byte_size =
            Precision::Inexact((self.rows * f64::from(self.width)) as usize);
        statistics
    }
}

/// Which operator over a scan set an estimate answers for.
///
/// An aggregate inside the relation tree covers the same scans as its input,
/// and its HAVING Filter the same as the aggregate. `depth` counts the
/// aggregates between the operator and the nearest join or scan below it, so
/// nested aggregates over one scan set stay apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum EstimateStage {
    Relation,
    Aggregate { depth: u32 },
    PostAggregateFilter { depth: u32 },
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct EstimateKey {
    scans: Box<[usize]>,
    stage: EstimateStage,
}

/// A recorded subtree: its scans, estimate and aggregate depth.
///
/// The depth is unknown from a DISTINCT aggregate up to the next join:
/// DataFusion's `SingleDistinctToGroupBy` may plan that aggregate as two
/// final aggregate stages, so its physical depth and that of every operator
/// above it on the chain no longer match. Those operators get no estimate.
struct RecordedRelation {
    scans: Vec<usize>,
    estimate: RelationEstimate,
    depth: Option<u32>,
}

/// The estimate of each relation-tree subtree, keyed by its sorted scan set
/// and stage.
///
/// A scan belongs to exactly one relation-tree position, so a scan set and
/// stage name one subtree. Where a Filter and its input cover the same scans,
/// the Filter's outer estimate wins: DataFusion can merge that filter into
/// the join or leave it above, and a join decision only reads the size of the
/// complete input.
#[derive(Debug, Default)]
pub(super) struct PlanEstimates {
    estimates: HashMap<EstimateKey, RelationEstimate>,
    has_join: bool,
}

impl PlanEstimates {
    /// Estimates for a fragment that joins, or `None` when no join decision
    /// exists. Metadata COUNT relies on DataFusion reading the exact row count
    /// of its scan, and that shape has no join.
    pub(super) fn for_joins(fragment: &QueryFragment) -> Option<Self> {
        let mut estimates = Self::default();
        estimates.record(fragment.root());
        estimates.has_join.then_some(estimates)
    }

    /// Record `node`'s relation subtree. Operators that only shape the query
    /// output return `None`; nothing joins above them.
    fn record(&mut self, node: &QueryNode) -> Option<RecordedRelation> {
        let (scans, estimate, depth) = match node {
            QueryNode::Scan(scan) => (
                vec![scan.scan().index()],
                RelationEstimate {
                    rows: scan.estimated_rows(),
                    width: scan.estimated_width(),
                },
                Some(0),
            ),
            QueryNode::Join(join) => {
                self.has_join = true;
                let left = self.record(join.left())?;
                let right = self.record(join.right())?;
                let mut scans = left.scans;
                scans.extend(right.scans);
                let estimate = RelationEstimate {
                    rows: join.estimated_rows(),
                    width: join
                        .output_width(left.estimate.width, right.estimate.width),
                };
                (scans, estimate, Some(0))
            }
            QueryNode::Filter(filter) => {
                let input = self.record(filter.input())?;
                let estimate = RelationEstimate {
                    rows: filter.estimated_rows(),
                    width: input.estimate.width,
                };
                (input.scans, estimate, input.depth)
            }
            QueryNode::Aggregate(aggregate) => {
                let input = self.record(aggregate.input())?;
                let estimate = RelationEstimate {
                    rows: aggregate.estimated_rows(),
                    width: aggregate.estimated_width(),
                };
                let depth = if aggregate.aggregates().iter().any(AggCall::is_distinct)
                {
                    None
                } else {
                    input.depth.map(|depth| depth + 1)
                };
                (input.scans, estimate, depth)
            }
            QueryNode::Distinct(node) => return self.ascend(node.input()),
            QueryNode::Project(node) => return self.ascend(node.input()),
            QueryNode::Sort(node) => return self.ascend(node.input()),
            QueryNode::Limit(node) => return self.ascend(node.input()),
        };
        if let Some(depth) = depth {
            let stage = match node {
                QueryNode::Aggregate(_) => EstimateStage::Aggregate { depth },
                _ if depth > 0 => EstimateStage::PostAggregateFilter { depth },
                _ => EstimateStage::Relation,
            };
            let mut key = scans.clone().into_boxed_slice();
            key.sort_unstable();
            self.estimates
                .insert(EstimateKey { scans: key, stage }, estimate);
        }
        Some(RecordedRelation {
            scans,
            estimate,
            depth,
        })
    }

    fn ascend(&mut self, input: &QueryNode) -> Option<RecordedRelation> {
        self.record(input);
        None
    }

    /// The estimate for the relation `plan` produces, when it covers exactly
    /// one recorded subtree. A rewrite that removed a scan, such as an empty
    /// relation, leaves no match and no estimate.
    pub(super) fn relation(
        &self,
        plan: &dyn ExecutionPlan,
    ) -> Option<RelationEstimate> {
        let mut scans = Vec::new();
        Self::collect_scans(plan, &mut scans);
        scans.sort_unstable();
        let key = EstimateKey {
            scans: scans.into_boxed_slice(),
            stage: Self::stage(plan),
        };
        self.estimates.get(&key).copied()
    }

    /// The stage of `plan`: its depth counts the aggregate stages emitting
    /// final values on the single-input chain down to the nearest join or
    /// scan, as the relation tree's aggregates do.
    fn stage(plan: &dyn ExecutionPlan) -> EstimateStage {
        let is_final_aggregate = |node: &dyn ExecutionPlan| {
            node.downcast_ref::<AggregateExec>()
                .is_some_and(|aggregate| {
                    aggregate.mode().output_mode() == AggregateOutputMode::Final
                })
        };
        let mut depth = 0;
        let mut node = plan;
        loop {
            if is_final_aggregate(node) {
                depth += 1;
            }
            // Each child borrows from `node`, not from the returned Vec.
            let &[child] = node.children().as_slice() else {
                break;
            };
            node = child.as_ref();
        }
        if is_final_aggregate(plan) {
            EstimateStage::Aggregate { depth }
        } else if depth > 0 {
            EstimateStage::PostAggregateFilter { depth }
        } else {
            EstimateStage::Relation
        }
    }

    fn collect_scans(plan: &dyn ExecutionPlan, scans: &mut Vec<usize>) {
        if let Some(scan) = plan.downcast_ref::<ExternalTableScanExec>() {
            scans.push(scan.scan().index());
        } else if let Some(scan) = plan.downcast_ref::<ParallelTableScanExec>() {
            scans.push(scan.scan().index());
        }
        for child in plan.children() {
            Self::collect_scans(child.as_ref(), scans);
        }
    }
}
