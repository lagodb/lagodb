//! Central PostgreSQL-scaled cost estimation for the executable operator tree.

mod aggregate;
mod hash_build;
mod join;
mod limit;
mod scan_costs;
mod set_operation;
mod window;

pub use hash_build::HashBuildEstimate;
pub use scan_costs::ScanCostTable;

use lagodb_core::query_contract::ScanId;
use pgrx::pg_sys;

use crate::{ExecutionProfile, HashJoinFallback};

use super::ir::{
    CteNode, CteScanNode, FilterNode, JoinNode, LimitNode, ProjectNode,
    QueryFragment, QueryNode, ScanNode, SortComparison, SortNode,
};
use aggregate::AggregateCostStrategy;
use join::JoinCostStrategy;
use limit::LimitCostStrategy;
use set_operation::SetOperationCostStrategy;
use window::WindowCostStrategy;

/// PostgreSQL `Cost` pair for one complete offload path or operator subtree.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PlanCost {
    startup: f64,
    total: f64,
}

impl PlanCost {
    pub fn try_new(startup: f64, total: f64) -> Result<Self, QueryCostError> {
        if !startup.is_finite() || startup < 0.0 {
            return Err(QueryCostError::InvalidCost {
                field: "startup",
                value: startup,
            });
        }
        if !total.is_finite() || total < startup {
            return Err(QueryCostError::InvalidCost {
                field: "total",
                value: total,
            });
        }
        Ok(Self { startup, total })
    }

    /// Planner policy override applied only after every semantic/scan gate.
    /// The path still competes in `add_path`, so it is free: a fixed
    /// positive cost loses to a PostgreSQL path that reads a small CTE,
    /// whose plan PostgreSQL charges only after the upper-path hooks
    /// (`SS_charge_for_initplans`).
    #[inline]
    pub const fn forced() -> Self {
        Self {
            startup: 0.0,
            total: 0.0,
        }
    }

    #[inline]
    pub const fn startup(self) -> f64 {
        self.startup
    }

    #[inline]
    pub const fn total(self) -> f64 {
        self.total
    }
}

/// Existing engine limits and PostgreSQL's cost scale for one planning event.
#[derive(Debug, Clone, Copy)]
pub struct CostingContext {
    execution: ExecutionProfile,
    cpu_tuple_cost: f64,
    cpu_operator_cost: f64,
    sequential_page_cost: f64,
    block_size: usize,
    engine_setup_cost: f64,
    spill: Option<SpillCosting>,
}

/// What an operator that outgrows its memory continues with, when spilling is
/// on.
#[derive(Debug, Clone, Copy)]
pub struct SpillCosting {
    sort_memory_bytes: usize,
    hash_join_fallback: HashJoinFallback,
}

impl SpillCosting {
    /// `sort_memory_bytes` is the memory of one sort; a hash join whose build
    /// outgrows `hash_mem` continues as `hash_join_fallback`.
    pub const fn new(
        sort_memory_bytes: usize,
        hash_join_fallback: HashJoinFallback,
    ) -> Self {
        Self {
            sort_memory_bytes,
            hash_join_fallback,
        }
    }
}

impl CostingContext {
    /// `cpu_tuple_cost` and `cpu_operator_cost` are the engine's own unit
    /// prices: the host scales PostgreSQL's by a measured multiplier, because
    /// vectorized operators cost far less per row than PostgreSQL's. Page I/O
    /// keeps PostgreSQL's price. `engine_setup_cost` is charged once to the
    /// startup of every offload path for constructing the DataFusion execution
    /// state.
    ///
    /// `spill` is `None` when operators may not spill.
    pub fn try_new(
        execution: ExecutionProfile,
        cpu_tuple_cost: f64,
        cpu_operator_cost: f64,
        sequential_page_cost: f64,
        block_size: usize,
        engine_setup_cost: f64,
        spill: Option<SpillCosting>,
    ) -> Result<Self, QueryCostError> {
        Self::validate_component("cpu_tuple_cost", cpu_tuple_cost)?;
        Self::validate_component("cpu_operator_cost", cpu_operator_cost)?;
        Self::validate_component("sequential_page_cost", sequential_page_cost)?;
        if block_size == 0 {
            return Err(QueryCostError::InvalidBlockSize);
        }
        Self::validate_component("engine_setup_cost", engine_setup_cost)?;
        Ok(Self {
            execution,
            cpu_tuple_cost,
            cpu_operator_cost,
            sequential_page_cost,
            block_size,
            engine_setup_cost,
            spill,
        })
    }

    fn validate_component(
        field: &'static str,
        value: f64,
    ) -> Result<(), QueryCostError> {
        if value.is_finite() && value >= 0.0 {
            Ok(())
        } else {
            Err(QueryCostError::InvalidCost { field, value })
        }
    }

    fn batches(self, rows: f64) -> f64 {
        if rows == 0.0 {
            0.0
        } else {
            (rows / self.execution.maximum_batch_rows().get() as f64).ceil()
        }
    }

    fn expression_cost(self, rows: f64, units: usize) -> f64 {
        rows * units as f64 * self.cpu_operator_cost
    }

    /// Comparison work of sorting `rows` on `keys` key units.
    fn sort_cost(self, rows: f64, keys: usize) -> f64 {
        if rows <= 1.0 {
            0.0
        } else {
            self.expression_cost(rows * rows.log2(), keys)
        }
    }

    /// A full sort of `input` on `keys` key columns, which spills once it
    /// outgrows the sort memory when operators may spill. A spilled sort
    /// follows `cost_tuplesort`'s merge passes: runs of the sort memory merge
    /// `tuplesort_merge_order` at a time, and each pass writes and rereads the
    /// input. Execution bounds DataFusion's spill merges by the same order.
    ///
    /// DataFusion spills when the memory pool refuses a reservation, so the
    /// sort memory only approximates that point. It is close for one
    /// partition, and an input split across partitions spills later.
    fn spillable_sort_cost(self, input: PlanEstimate, keys: usize) -> f64 {
        let comparisons = self.sort_cost(input.rows, keys);
        let Some(spill) = self.spill else {
            return comparisons;
        };
        let sort_memory_bytes = spill.sort_memory_bytes;
        let bytes = input.byte_size();
        if bytes <= sort_memory_bytes as f64 {
            return comparisons;
        }
        let runs = bytes / sort_memory_bytes as f64;
        // SAFETY: a pure calculation over its argument.
        let merge_order =
            unsafe { pg_sys::tuplesort_merge_order(sort_memory_bytes as i64) };
        let merge_order = f64::from(merge_order);
        let passes = if runs > merge_order {
            (runs.ln() / merge_order.ln()).ceil()
        } else {
            1.0
        };
        comparisons + 2.0 * passes * self.page_cost(input)
    }

    /// Sequential page I/O of writing or reading all of `input` once.
    fn page_cost(self, input: PlanEstimate) -> f64 {
        input.byte_size() / self.block_size as f64 * self.sequential_page_cost
    }
}

/// Estimated cardinality and cumulative cost of one operator subtree.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PlanEstimate {
    rows: f64,
    batches: f64,
    width: i32,
    cost: PlanCost,
}

impl PlanEstimate {
    fn try_new(
        rows: f64,
        batches: f64,
        width: i32,
        cost: PlanCost,
    ) -> Result<Self, QueryCostError> {
        for (field, value) in [("rows", rows), ("batches", batches)] {
            if !value.is_finite() || value < 0.0 {
                return Err(QueryCostError::InvalidEstimate { field, value });
            }
        }
        Ok(Self {
            rows,
            batches,
            width,
            cost,
        })
    }

    /// Estimated output size, without PostgreSQL's per-tuple overhead.
    fn byte_size(self) -> f64 {
        self.rows * f64::from(self.width)
    }

    #[inline]
    pub const fn rows(self) -> f64 {
        self.rows
    }

    #[inline]
    pub const fn batches(self) -> f64 {
        self.batches
    }

    #[inline]
    pub const fn cost(self) -> PlanCost {
        self.cost
    }
}

/// Recursive estimator for every executable IR node. Scan leaves consume only
/// the provider's existing row/byte estimate and PostgreSQL's BASEREL rows;
/// every upper operator owns its own cardinality and work estimate.
pub struct QueryCostEstimator<'a> {
    context: CostingContext,
    scans: &'a ScanCostTable,
    scan_output_rows: &'a [f64],
}

impl<'a> QueryCostEstimator<'a> {
    #[inline]
    pub const fn new(
        context: CostingContext,
        scans: &'a ScanCostTable,
        scan_output_rows: &'a [f64],
    ) -> Self {
        Self {
            context,
            scans,
            scan_output_rows,
        }
    }

    pub fn estimate(
        &self,
        fragment: &QueryFragment,
    ) -> Result<PlanEstimate, QueryCostError> {
        self.estimate_fragment(fragment, true)
    }

    /// [`Self::estimate`] of a fragment whose root Project computes
    /// expressions another planner charges at the same place, per row the
    /// fragment returns: PostgreSQL charges the target it projects over a
    /// relation's path (`create_projection_path`), so they cost nothing
    /// here. A Project below a blocking operator computes its expressions
    /// before the operator returns a row, which a per-row charge above the
    /// fragment does not account for.
    pub fn estimate_without_output_expressions(
        &self,
        fragment: &QueryFragment,
    ) -> Result<PlanEstimate, QueryCostError> {
        self.estimate_fragment(fragment, false)
    }

    fn estimate_fragment(
        &self,
        fragment: &QueryFragment,
        charge_output_expressions: bool,
    ) -> Result<PlanEstimate, QueryCostError> {
        let estimate = match fragment.root() {
            QueryNode::Project(project) if !charge_output_expressions => {
                self.project_estimate(project, false)?
            }
            root => self.estimate_node(root)?,
        };
        // TODO(setup-cost-calibration): PostgreSQL charges this startup again
        // on every rescan of the path (`cost_rescan`), and a rescan with
        // changed runtime values prepares the physical plan again
        // (`PreparedQueryExecution::rebuild_plan_if_required`). Measure that
        // preparation against `lagodb.query_offload_setup_cost` (default 40)
        // in the non-assert benchmark environment: if it is underpriced,
        // auto mode offloads parameterized inner sides whose outer loop has
        // too many rows. This matters for the shapes that stay
        // PostgreSQL-driven loops (TODO(residual-decorrelation) in
        // `join_candidate.rs`).
        let cost = PlanCost::try_new(
            estimate.cost.startup + self.context.engine_setup_cost,
            estimate.cost.total + self.context.engine_setup_cost,
        )?;
        PlanEstimate::try_new(estimate.rows, estimate.batches, estimate.width, cost)
    }

    fn estimate_node(
        &self,
        node: &QueryNode,
    ) -> Result<PlanEstimate, QueryCostError> {
        match node {
            QueryNode::Scan(scan) => self.estimate_scan(scan),
            QueryNode::Join(join) => self.estimate_join(join),
            QueryNode::Aggregate(aggregate) => {
                let input = self.estimate_node(aggregate.input())?;
                AggregateCostStrategy::new(self.context, aggregate, input).estimate()
            }
            QueryNode::Filter(filter) => self.estimate_filter(filter),
            QueryNode::Project(project) => self.estimate_project(project),
            QueryNode::SetOperation(operation) => {
                let inputs = operation
                    .inputs()
                    .iter()
                    .map(|input| self.estimate_node(input))
                    .collect::<Result<Vec<_>, _>>()?;
                SetOperationCostStrategy::new(self.context, operation, inputs)
                    .estimate()
            }
            QueryNode::Window(window) => {
                let input = self.estimate_node(window.input())?;
                WindowCostStrategy::new(self.context, window, input).estimate()
            }
            QueryNode::Cte(cte) => self.estimate_cte(cte),
            QueryNode::CteScan(scan) => self.estimate_cte_scan(scan),
            QueryNode::Sort(sort) => self.estimate_sort(sort),
            QueryNode::Limit(limit) => self.estimate_limit(limit),
        }
    }

    fn estimate_scan(&self, scan: &ScanNode) -> Result<PlanEstimate, QueryCostError> {
        let scan_cost =
            self.scans
                .cost(scan.scan())
                .ok_or(QueryCostError::MissingScan {
                    scan_id: scan.scan(),
                })?;
        let rows = *self.scan_output_rows.get(scan.scan().index()).ok_or(
            QueryCostError::MissingScan {
                scan_id: scan.scan(),
            },
        )?;
        let source_rows = scan_cost.rows_read();
        // Provider bytes are an expected physical-work estimate. Preserve the
        // fractional-page model used by relation CustomScan costing instead
        // of charging every source at least one rounded-up page.
        let pages = scan_cost.bytes_read() / self.context.block_size as f64;
        let io_cost = pages * self.context.sequential_page_cost;
        let filter_units = scan.filters().map(|filter| filter.cost_units()).sum();
        let total = io_cost
            + source_rows * self.context.cpu_tuple_cost
            + self.context.expression_cost(source_rows, filter_units);
        PlanEstimate::try_new(
            rows,
            self.context.batches(rows),
            scan.estimated_width(),
            PlanCost::try_new(
                scan_cost.startup_cost(),
                scan_cost.startup_cost() + total,
            )?,
        )
    }

    fn estimate_join(&self, join: &JoinNode) -> Result<PlanEstimate, QueryCostError> {
        let left = self.estimate_node(join.left())?;
        let right = self.estimate_node(join.right())?;
        JoinCostStrategy::new(self.context, join, left, right).estimate()
    }

    fn estimate_filter(
        &self,
        filter: &FilterNode,
    ) -> Result<PlanEstimate, QueryCostError> {
        let input = self.estimate_node(filter.input())?;
        let rows = filter.estimated_rows();
        // Each scalar subquery runs once before the first row, as PostgreSQL
        // charges an InitPlan (`SS_charge_for_initplans`).
        let mut scalars = 0.0;
        for scalar in filter.scalars() {
            scalars += self.estimate_node(scalar.input())?.cost.total;
        }
        let total = input.cost.total
            + scalars
            + self
                .context
                .expression_cost(input.rows, filter.predicate().cost_units());
        PlanEstimate::try_new(
            rows,
            self.context.batches(rows),
            input.width,
            PlanCost::try_new(input.cost.startup + scalars, total)?,
        )
    }

    fn estimate_project(
        &self,
        project: &ProjectNode,
    ) -> Result<PlanEstimate, QueryCostError> {
        self.project_estimate(project, true)
    }

    /// `project`'s estimate, charging its expressions when
    /// `charge_expressions` says so.
    fn project_estimate(
        &self,
        project: &ProjectNode,
        charge_expressions: bool,
    ) -> Result<PlanEstimate, QueryCostError> {
        let input = self.estimate_node(project.input())?;
        let expression_units = if charge_expressions {
            project
                .expressions()
                .iter()
                .map(|expression| expression.expression().cost_units())
                .sum::<usize>()
        } else {
            0
        };
        let total = input.cost.total
            + input.rows * self.context.cpu_tuple_cost
            + self.context.expression_cost(input.rows, expression_units);
        PlanEstimate::try_new(
            input.rows,
            input.batches,
            project.estimated_width(),
            PlanCost::try_new(input.cost.startup, total)?,
        )
    }

    fn estimate_sort(&self, sort: &SortNode) -> Result<PlanEstimate, QueryCostError> {
        let input = self.estimate_node(sort.input())?;
        let sort_cost = self.context.spillable_sort_cost(input, sort.keys().len());
        // A blank-trimmed key evaluates `rtrim` per input value. The sort
        // may evaluate a key again (merging spilled runs, building row
        // keys), so one evaluation per value is an estimate, a lower bound.
        let trimmed_keys = sort
            .keys()
            .iter()
            .filter(|key| key.comparison() == SortComparison::BlankTrimmed)
            .count();
        let key_cost = self.context.expression_cost(input.rows, trimmed_keys);
        let startup = input.cost.total + sort_cost + key_cost;
        let total = startup + input.rows * self.context.cpu_tuple_cost;
        PlanEstimate::try_new(
            input.rows,
            input.batches,
            input.width,
            PlanCost::try_new(startup, total)?,
        )
    }

    /// The relation reading the CTEs. PostgreSQL charges each CTE's plan
    /// once to every path of its query level alike (`SS_charge_for_initplans`),
    /// and every alternative to this path reads the same CTEs, so a path
    /// pays only for its CTE scans.
    fn estimate_cte(&self, cte: &CteNode) -> Result<PlanEstimate, QueryCostError> {
        self.estimate_node(cte.input())
    }

    /// Reading the stored rows, as PostgreSQL's `cost_ctescan`.
    fn estimate_cte_scan(
        &self,
        scan: &CteScanNode,
    ) -> Result<PlanEstimate, QueryCostError> {
        let rows = scan.estimated_rows();
        PlanEstimate::try_new(
            rows,
            self.context.batches(rows),
            scan.estimated_width(),
            PlanCost::try_new(0.0, rows * self.context.cpu_tuple_cost)?,
        )
    }

    fn estimate_limit(
        &self,
        limit: &LimitNode,
    ) -> Result<PlanEstimate, QueryCostError> {
        let input = self.estimate_node(limit.input())?;
        LimitCostStrategy::new(self.context, limit, input).estimate()
    }
}

/// Invalid inputs or arithmetic while estimating one query fragment.
#[derive(Debug, thiserror::Error, PartialEq)]
pub enum QueryCostError {
    #[error("query cost {field} is invalid: {value}")]
    InvalidCost { field: &'static str, value: f64 },
    #[error("query estimate {field} is invalid: {value}")]
    InvalidEstimate { field: &'static str, value: f64 },
    #[error("query cost block size must be non-zero")]
    InvalidBlockSize,
    #[error("query cost scan {scan_id:?} is absent from the scan estimate table")]
    MissingScan { scan_id: ScanId },
}
