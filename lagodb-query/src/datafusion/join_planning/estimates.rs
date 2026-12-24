//! PostgreSQL relation estimates keyed for lookup from a physical plan.

use std::collections::HashMap;

use arrow_schema::Schema;
use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateOutputMode};

use datafusion::physical_plan::materialized_cte::MaterializedCteExec;
use lagodb_core::query_contract::{RelationInstanceId, ScanId};

use crate::datafusion::parallel::ParallelTableScanExec;
use crate::datafusion::physical_plan::{CteScanInstanceExec, SerialCteExec};
use crate::datafusion::table_scan::ExternalTableScanExec;
use crate::plan::{
    AggCall, HashBuildEstimate, QueryFragment, QueryNode, SetOperationKind,
};

#[derive(Debug, Clone, Copy)]
pub(super) struct RelationEstimate {
    rows: f64,
    width: i32,
}

impl RelationEstimate {
    pub(super) fn bytes(self) -> usize {
        (self.rows * f64::from(self.width)) as usize
    }

    /// Whether PostgreSQL expects a hash table of this relation to stay within
    /// this execution's `hash_mem`.
    pub(super) fn fits_hash_memory(self) -> bool {
        HashBuildEstimate::new(self.rows, self.width).fits_hash_memory()
    }

    /// Statistics with estimated size only. PostgreSQL's per-column statistics
    /// stay in the planner, so columns remain unknown.
    pub(super) fn statistics(self, schema: &Schema) -> Statistics {
        let mut statistics = Statistics::new_unknown(schema);
        statistics.num_rows = Precision::Inexact(self.rows as usize);
        statistics.total_byte_size = Precision::Inexact(self.bytes());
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

/// One relation leaf instance: a table scan, or one reference to a CTE.
/// References to one CTE are distinct leaves, so a CTE joined to itself has
/// an estimate for each side.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum RelationLeaf {
    Scan(ScanId),
    CteScan(RelationInstanceId),
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct EstimateKey {
    leaves: Box<[RelationLeaf]>,
    stage: EstimateStage,
}

/// A recorded subtree: its leaves, estimate and aggregate depth.
///
/// The depth is unknown from a DISTINCT aggregate up to the next join:
/// DataFusion's `SingleDistinctToGroupBy` may plan that aggregate as two
/// final aggregate stages, so its physical depth and that of every operator
/// above it on the chain no longer match. Those operators get no estimate.
struct RecordedRelation {
    leaves: Vec<RelationLeaf>,
    estimate: RelationEstimate,
    depth: Option<u32>,
}

/// The build input PostgreSQL chose for a join. Its estimate is kept here, since
/// [`PlanEstimates::relation`] has none above a DISTINCT aggregate.
#[derive(Debug)]
struct PreferredBuild {
    leaves: Box<[RelationLeaf]>,
    estimate: RelationEstimate,
}

/// The estimate of each relation-tree subtree, keyed by its sorted leaf set
/// and stage.
///
/// A leaf belongs to exactly one relation-tree position, so a leaf set and
/// stage name one subtree. A CTE body is a relation tree of its own, read
/// only through its references. Where a Filter and its input cover the same scans,
/// the Filter's outer estimate wins: DataFusion can merge that filter into
/// the join or leave it above, and a join decision only reads the size of the
/// complete input.
#[derive(Debug, Default)]
pub(super) struct PlanEstimates {
    estimates: HashMap<EstimateKey, RelationEstimate>,
    /// The build input PostgreSQL chose for a join
    /// ([`JoinNode::prefers_right_build`](crate::plan::JoinNode::prefers_right_build)),
    /// by the join's sorted leaf set. Each join of the tree has its own.
    preferred_builds: HashMap<Box<[RelationLeaf]>, PreferredBuild>,
    has_join: bool,
}

impl PlanEstimates {
    /// Estimates for a fragment that joins, or `None` when no join decision
    /// exists. Metadata COUNT relies on DataFusion reading the exact row count
    /// of its scan, and that shape has no join.
    pub(super) fn for_joins(fragment: &QueryFragment) -> Option<Self> {
        let mut estimates = Self::default();
        estimates.record(fragment.relation_root()?);
        estimates.has_join.then_some(estimates)
    }

    /// Record `node`'s relation subtree and return it.
    fn record(&mut self, node: &QueryNode) -> Option<RecordedRelation> {
        let (leaves, estimate, depth) = match node {
            QueryNode::Scan(scan) => (
                vec![RelationLeaf::Scan(scan.scan())],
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
                let mut leaves = left.leaves;
                leaves.extend_from_slice(&right.leaves);
                if join.prefers_right_build() {
                    self.preferred_builds.insert(
                        Self::sorted(leaves.clone()),
                        PreferredBuild {
                            leaves: Self::sorted(right.leaves),
                            estimate: right.estimate,
                        },
                    );
                }
                let estimate = RelationEstimate {
                    rows: join.estimated_rows(),
                    width: join
                        .output_width(left.estimate.width, right.estimate.width),
                };
                (leaves, estimate, Some(0))
            }
            QueryNode::CteScan(scan) => (
                vec![RelationLeaf::CteScan(scan.instance())],
                RelationEstimate {
                    rows: scan.estimated_rows(),
                    width: scan.estimated_width(),
                },
                Some(0),
            ),
            // The bodies are recorded for the joins inside them; the node
            // stands for its input, as MaterializedCteExec does.
            QueryNode::Cte(cte) => {
                for definition in cte.definitions() {
                    self.record(definition.body());
                }
                return self.record(cte.input());
            }
            // Each scalar subquery is a plan of its own, recorded for the
            // joins inside it, as a CTE body is.
            QueryNode::Filter(filter) => {
                for scalar in filter.scalars() {
                    self.record(scalar.input());
                }
                let input = self.record(filter.input())?;
                let estimate = RelationEstimate {
                    rows: filter.estimated_rows(),
                    width: input.estimate.width,
                };
                (input.leaves, estimate, input.depth)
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
                (input.leaves, estimate, depth)
            }
            // A derived relation's exit covers its input's scans at the
            // same depth, as a HAVING Filter does, and wins over it.
            QueryNode::Project(project) => {
                let input = self.record(project.input())?;
                let estimate = RelationEstimate {
                    rows: input.estimate.rows,
                    width: project.estimated_width(),
                };
                (input.leaves, estimate, input.depth)
            }
            // A window keeps every input row, adds no aggregation depth, and
            // covers its input's scans as a Project does.
            QueryNode::Window(window) => {
                let input = self.record(window.input())?;
                let estimate = RelationEstimate {
                    rows: window.estimated_rows(),
                    width: window.estimated_width(),
                };
                (input.leaves, estimate, input.depth)
            }
            // DataFusion runs UNION ALL as UnionExec and INTERSECT/EXCEPT as
            // a semi or anti join over the distinct left input, each at the
            // depth of a scan; a distinct UNION aggregates over its UnionExec.
            QueryNode::SetOperation(operation) => {
                self.has_join |= matches!(
                    operation.kind(),
                    SetOperationKind::Intersect | SetOperationKind::Except
                );
                let mut leaves = Vec::new();
                for input in operation.inputs() {
                    leaves.extend(self.record(input)?.leaves);
                }
                let estimate = RelationEstimate {
                    rows: operation.estimated_rows(),
                    width: operation.estimated_width(),
                };
                let depth = u32::from(operation.kind() == SetOperationKind::Union);
                (leaves, estimate, Some(depth))
            }
            // Output shaping, which topology validation keeps out of the
            // relation tree.
            QueryNode::Sort(_) | QueryNode::Limit(_) => {
                return None;
            }
        };
        if let Some(depth) = depth {
            let stage = match node {
                QueryNode::Aggregate(_) => EstimateStage::Aggregate { depth },
                QueryNode::SetOperation(operation)
                    if operation.kind() == SetOperationKind::Union =>
                {
                    EstimateStage::Aggregate { depth }
                }
                _ if depth > 0 => EstimateStage::PostAggregateFilter { depth },
                _ => EstimateStage::Relation,
            };
            let leaves = Self::sorted(leaves.clone());
            self.estimates
                .insert(EstimateKey { leaves, stage }, estimate);
        }
        Some(RecordedRelation {
            leaves,
            estimate,
            depth,
        })
    }

    /// The estimate for the relation `plan` produces, when it covers exactly
    /// one recorded subtree. A rewrite that removed a leaf, such as an empty
    /// relation, leaves no match and no estimate.
    pub(super) fn relation(
        &self,
        plan: &dyn ExecutionPlan,
    ) -> Option<RelationEstimate> {
        let mut leaves = Vec::new();
        Self::collect_leaves(plan, &mut leaves);
        let key = EstimateKey {
            leaves: Self::sorted(leaves),
            stage: Self::stage(plan),
        };
        self.estimates.get(&key).copied()
    }

    /// Whether PostgreSQL chose the build input of any join.
    pub(super) fn has_preferred_builds(&self) -> bool {
        !self.preferred_builds.is_empty()
    }

    /// The estimate of `input` when PostgreSQL chose it as the build input of
    /// its join with `other`. A rewrite that changed the join's inputs leaves no
    /// choice.
    pub(super) fn preferred_build(
        &self,
        input: &dyn ExecutionPlan,
        other: &dyn ExecutionPlan,
    ) -> Option<RelationEstimate> {
        let mut leaves = Vec::new();
        Self::collect_leaves(input, &mut leaves);
        let build = Self::sorted(leaves.clone());
        Self::collect_leaves(other, &mut leaves);
        self.preferred_builds
            .get(&Self::sorted(leaves))
            .filter(|preferred| preferred.leaves == build)
            .map(|preferred| preferred.estimate)
    }

    fn sorted(mut leaves: Vec<RelationLeaf>) -> Box<[RelationLeaf]> {
        leaves.sort_unstable();
        leaves.into_boxed_slice()
    }

    /// The stage of `plan`: its depth counts the aggregate stages emitting
    /// final values on the single-input chain down to the nearest join or
    /// scan, as the relation tree's aggregates do. A MaterializedCteExec
    /// stands for its continuation.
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
            let child = match *node.children().as_slice() {
                [child] => child,
                [_, continuation] if Self::is_cte(node) => continuation,
                _ => break,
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

    /// Whether `plan` computes a CTE body for its continuation: DataFusion's
    /// node while the optimizer runs, the serial node once `SerialCteRule`
    /// replaced it.
    fn is_cte(plan: &dyn ExecutionPlan) -> bool {
        plan.is::<MaterializedCteExec>() || plan.is::<SerialCteExec>()
    }

    /// The leaves `plan` reads. A MaterializedCteExec's body is computed for
    /// its references, so only its continuation's leaves are `plan`'s.
    fn collect_leaves(plan: &dyn ExecutionPlan, leaves: &mut Vec<RelationLeaf>) {
        if let Some(scan) = plan.downcast_ref::<ExternalTableScanExec>() {
            leaves.push(RelationLeaf::Scan(scan.scan()));
        } else if let Some(scan) = plan.downcast_ref::<ParallelTableScanExec>() {
            leaves.push(RelationLeaf::Scan(scan.scan()));
        } else if let Some(scan) = plan.downcast_ref::<CteScanInstanceExec>() {
            leaves.push(RelationLeaf::CteScan(scan.instance()));
            return;
        }
        let children = plan.children();
        let children = if Self::is_cte(plan) {
            &children[1..]
        } else {
            &children[..]
        };
        for child in children {
            Self::collect_leaves(child.as_ref(), leaves);
        }
    }
}
