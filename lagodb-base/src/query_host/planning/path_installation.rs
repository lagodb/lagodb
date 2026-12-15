//! Installation of one fully planned provider-neutral query path.

use std::ffi::CStr;
use std::{mem, ptr};

use lagodb_core::diag::{ErrorChain, log_debug1};
use lagodb_core::runtime_api::{AbiSlice, TableScanPlanningRequest};
use lagodb_query::ExecutionProfile;
use lagodb_query::datafusion::DataFusionPlanAdmission;
use lagodb_query::plan::{
    CostingContext, PlanCost, PlannedTableScan, QueryCostEstimator, QueryPlanData,
    ScanCostTable, SpillCosting, TableScanFilterExplain,
};
use pgrx::pg_sys;

use crate::query_host::error::QueryHostError;
use crate::query_host::gucs::{QueryOffloadMode, QueryPlanSettings, WorkMemBudget};

use super::custom_path::{QueryPathSpec, RelPathList};
use super::parallel_safety::ParallelSafety;
use super::path_private::{PlanHandoff, QueryPathPrivate};
use super::planned_query::{PlannedOutput, PlannedQuery, PlannedScanInput};
use super::provider_scan_planner::{PlannedScanRecord, ProviderScanPlanner};

struct ProviderScanPlan {
    input: PlannedScanInput,
    provider: PlannedScanRecord,
}

enum PathPlacement {
    Add,
    ReplaceIfNotWorse(i32),
}

/// Every scan follows the same registry protocol, so execution does not
/// depend on all participants being implemented by the same provider.
///
/// A planned query's output sorted by its level's ORDER BY is installed
/// beside the unordered one, over the same provider scan plans.
pub(super) struct QueryPathInstallation {
    output_rel: *mut pg_sys::RelOptInfo,
    planned: PlannedQuery,
    output_rows: f64,
    parameter_info: *mut pg_sys::ParamPathInfo,
    placement: PathPlacement,
}

impl QueryPathInstallation {
    pub(super) fn new(
        output_rel: *mut pg_sys::RelOptInfo,
        planned: PlannedQuery,
        output_rows: f64,
    ) -> Self {
        Self {
            output_rel,
            planned,
            output_rows,
            parameter_info: ptr::null_mut(),
            placement: PathPlacement::Add,
        }
    }

    #[must_use]
    pub(super) fn with_parameter_info(
        mut self,
        parameter_info: *mut pg_sys::ParamPathInfo,
    ) -> Self {
        self.parameter_info = parameter_info;
        self
    }

    #[must_use]
    pub(super) fn replacing_if_not_worse(mut self, old_index: i32) -> Self {
        self.placement = PathPlacement::ReplaceIfNotWorse(old_index);
        self
    }

    pub(super) fn install(mut self) -> Result<(), QueryHostError> {
        let mode = QueryOffloadMode::current();
        // Auto mode offers no output with PostgreSQL's fallback evaluation,
        // known before the scans are planned.
        if mode == QueryOffloadMode::Auto {
            self.planned.outputs.drop_postgres_fallback();
            if self.planned.outputs.is_empty() {
                return Ok(());
            }
        }
        let parallel_safe = self.parallel_safe();
        let inputs = mem::take(&mut self.planned.scans).into_vec();
        let mut scans = Vec::with_capacity(inputs.len());
        for input in inputs {
            let request = self.provider_request(&input);
            let Some(provider) = ProviderScanPlanner::plan(request)? else {
                return Ok(());
            };
            scans.push(ProviderScanPlan { input, provider });
        }
        let runtime_exprs = &self.planned.runtime_exprs;
        let candidates = &mut self.planned.outputs;
        let ordered = unsafe {
            candidates.first_ordered(runtime_exprs, |ordered| {
                Self::admits(&ordered.query, &scans)
            })
        };
        // Forced paths cost the same, so add_path would discard the
        // unordered path for the ordered one's pathkeys
        // (`compare_pathkeys`): only the ordered one is offered then.
        let base = if ordered.is_some() && mode == QueryOffloadMode::Force {
            None
        } else {
            unsafe {
                candidates.first_base(runtime_exprs, |base| {
                    Self::admits(&base.query, &scans)
                })
            }
        };
        let settings = QueryPlanSettings::current();
        let planned = base.into_iter().chain(ordered).collect::<Vec<_>>();
        let outputs = planned
            .iter()
            .map(|output| Ok((output, self.cost(mode, output, &scans, settings)?)))
            .collect::<Result<Vec<_>, QueryHostError>>()?;
        if outputs.is_empty() {
            return Ok(());
        }
        self.encode_and_install(&scans, settings.execution, &outputs, parallel_safe)
    }

    /// Whether DataFusion can execute `query` over the scans' providers.
    /// Auto mode dropped every output with PostgreSQL's fallback evaluation
    /// before the scans were planned
    /// (`OutputCandidates::drop_postgres_fallback`).
    fn admits(query: &QueryPlanData, scans: &[ProviderScanPlan]) -> bool {
        let Err(reason) = DataFusionPlanAdmission::new(
            query,
            scans.iter().map(|scan| &scan.provider.schema),
        )
        .check() else {
            return true;
        };
        log_debug1(format_args!(
            "query offload physical admission declined: {}",
            ErrorChain::new(&reason),
        ));
        false
    }

    /// The parallel-hazard walk descends from the Query into its subqueries
    /// in FROM and judges each SubPlan by its own flag, so the CustomPath's
    /// own Query, with the CTEs and InitPlans the tree computes, covers
    /// every scope its relation tree imported.
    fn parallel_safe(&self) -> bool {
        unsafe {
            ParallelSafety::of_query(self.planned.root, &self.planned.computed_plans)
        }
    }

    fn provider_request<'a>(
        &self,
        input: &'a PlannedScanInput,
    ) -> TableScanPlanningRequest<'a> {
        let predicate_expression = input
            .table_scan_filter
            .as_ref()
            .map_or(ptr::null_mut(), |filter| filter.source_expression());
        let check_as_user_id = unsafe { (*input.input_rel).userid };
        TableScanPlanningRequest {
            projected_attnos: AbiSlice::new(&input.projected_columns),
            predicate_expression,
            check_as_user_id,
            scan_index: input.scan.index(),
            root: input.root,
            relation: input.input_rel,
            range_table_index: input.range_table_index,
            range_table_entry: input.range_table_entry,
        }
    }

    fn cost(
        &self,
        mode: QueryOffloadMode,
        output: &PlannedOutput,
        scans: &[ProviderScanPlan],
        settings: QueryPlanSettings,
    ) -> Result<PlanCost, QueryHostError> {
        match mode {
            QueryOffloadMode::Off => unreachable!("mode was gated before planning"),
            QueryOffloadMode::Force => Ok(PlanCost::forced()),
            QueryOffloadMode::Auto => {
                let estimates = scans
                    .iter()
                    .map(|scan| scan.provider.cost)
                    .collect::<Vec<_>>()
                    .into_boxed_slice();
                let scan_rows = scans
                    .iter()
                    .map(|scan| scan.input.estimated_rows)
                    .collect::<Vec<_>>();
                let spill = settings.spill.then(|| {
                    SpillCosting::new(
                        WorkMemBudget::bytes(),
                        settings.hash_join_fallback,
                    )
                });
                let cpu_cost_multiplier = settings.cpu_cost_multiplier;
                let context = CostingContext::try_new(
                    settings.execution,
                    unsafe { pg_sys::cpu_tuple_cost } * cpu_cost_multiplier,
                    unsafe { pg_sys::cpu_operator_cost } * cpu_cost_multiplier,
                    unsafe { pg_sys::seq_page_cost },
                    pg_sys::BLCKSZ as usize,
                    settings.setup_cost,
                    spill,
                )
                .map_err(QueryHostError::invalid_plan)?;
                let scan_costs = ScanCostTable::from_dense(estimates);
                let estimator =
                    QueryCostEstimator::new(context, &scan_costs, &scan_rows);
                let fragment = output.query.fragment();
                if output.projection_charged_by_postgres {
                    estimator.estimate_without_output_expressions(fragment)
                } else {
                    estimator.estimate(fragment)
                }
                .and_then(|estimate| {
                    // PostgreSQL's projection is charged as create_agg_path
                    // charges its target, and the InitPlans it computes for
                    // omitted levels as SS_charge_for_initplans charges a
                    // level's, without the engine multiplier.
                    let engine = estimate.cost();
                    let projection = output.postgres_projection_cost;
                    let init_plans = self.planned.postgres_init_plans.cost;
                    PlanCost::try_new(
                        engine.startup() + projection.startup + init_plans,
                        engine.total()
                            + projection.startup
                            + projection.per_tuple * self.output_rows
                            + init_plans,
                    )
                })
                .map_err(QueryHostError::invalid_plan)
            }
        }
    }

    /// Installs each of `outputs`, the first by the installation's placement
    /// and any other beside it.
    fn encode_and_install(
        &self,
        scans: &[ProviderScanPlan],
        execution: ExecutionProfile,
        outputs: &[(&PlannedOutput, PlanCost)],
        parallel_safe: bool,
    ) -> Result<(), QueryHostError> {
        let filter_texts = scans
            .iter()
            .map(|scan| {
                scan.input
                    .table_scan_filter
                    .as_ref()
                    .map(|filter| unsafe {
                        filter.explain_texts(
                            scan.provider
                                .pruning
                                .as_ref()
                                .map(|pruning| pruning.expression),
                            scan.input.root,
                            scan.input.range_table_index,
                            scan.input.range_table_entry,
                            &self.planned.runtime_exprs,
                        )
                    })
                    .transpose()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let planned_scans = scans
            .iter()
            .zip(&filter_texts)
            .map(|(scan, text)| {
                let filter_explain = text.as_ref().map(|(exact, pruning)| {
                    TableScanFilterExplain::new(exact.as_c_str(), pruning.as_deref())
                });
                let range_table_entry = unsafe { &*scan.input.range_table_entry };
                let alias =
                    unsafe { CStr::from_ptr((*range_table_entry.eref).aliasname) };
                unsafe {
                    PlannedTableScan::new(
                        scan.provider.route,
                        range_table_entry.relid,
                        alias,
                        scan.provider.cost,
                        filter_explain,
                        &*scan.provider.plan_data,
                    )
                }
            })
            .collect::<Vec<_>>();
        let runtime_exprs = self
            .planned
            .runtime_exprs
            .iter()
            .map(|binding| binding.expr())
            .collect::<Vec<_>>();
        let paths = RelPathList::new(self.output_rel);
        for (index, &(output, cost)) in outputs.iter().enumerate() {
            let private = unsafe {
                QueryPathPrivate::encode(
                    &output.query,
                    execution,
                    parallel_safe,
                    &planned_scans,
                    &runtime_exprs[..output.runtime_values],
                    &output.scan_target_exprs,
                    PlanHandoff {
                        consumed: &self.planned.consumed_plans,
                        adopted: &self.planned.postgres_init_plans.subplans,
                    },
                )
            }?;
            let spec = QueryPathSpec {
                target: output.path_target,
                private,
                cost,
                rows: self.output_rows,
                parameter_info: self.parameter_info,
                pathkeys: output.pathkeys,
            };
            unsafe {
                match self.placement {
                    PathPlacement::ReplaceIfNotWorse(old_index) if index == 0 => {
                        paths.add_or_replace_if_not_worse(old_index, spec);
                    }
                    _ => paths.add(spec),
                }
            }
        }
        Ok(())
    }
}
