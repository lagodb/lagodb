//! Managed-table filter pushdown planning for Iceberg CustomScan.

use lagodb_core::expr::RuntimeValueBindings;
use lagodb_core::expr::pushdown::{
    FilterBindResult, FilterPlan, FilterPlanningContext, FilterPushdown,
    FilterPushdownPlanner, PredicateFragment,
};
use lagodb_core::plan_data::{PlanDataReader, PlanDataWriter};

use crate::managed_table::{ManagedResult, ManagedTableError, ManagedTableReadView};
use crate::predicate::{
    IcebergBoundPredicate, IcebergFilterPlanner, IcebergPlannedPredicate,
    PredicateStorageContract,
};

use super::IcebergCustomScanProvider;

/// Shared Iceberg filter planner bound to a managed table's current read view.
///
/// Loading the view can fail with managed catalog errors, which the shared
/// [`IcebergFilterPlanner`] error type does not carry.
pub(super) struct ManagedFilterPlanner(IcebergFilterPlanner);

impl ManagedFilterPlanner {
    fn load(context: &FilterPlanningContext) -> ManagedResult<Self> {
        let view = ManagedTableReadView::load(context.relation_oid())?;
        Ok(Self(IcebergFilterPlanner::new(
            context,
            view.schema(),
            view.metadata(),
            PredicateStorageContract::Managed {
                pruning_units: view.pruning_units()?,
            },
        )?))
    }
}

impl FilterPushdownPlanner for ManagedFilterPlanner {
    type PlannedPredicate = IcebergPlannedPredicate;
    type Error = ManagedTableError;

    fn try_plan_filter(
        &mut self,
        fragment: &PredicateFragment,
    ) -> Result<FilterPlan<Self::PlannedPredicate>, Self::Error> {
        Ok(self.0.try_plan_filter(fragment)?)
    }

    fn pruning_units(&self) -> Option<f64> {
        self.0.pruning_units()
    }
}

impl FilterPushdown for IcebergCustomScanProvider {
    type Planner = ManagedFilterPlanner;
    type PlannedPredicate = IcebergPlannedPredicate;
    type BoundPredicate = IcebergBoundPredicate;
    type Error = ManagedTableError;

    fn begin_filter_planning(
        context: &FilterPlanningContext,
    ) -> Result<Self::Planner, Self::Error> {
        ManagedFilterPlanner::load(context)
    }

    fn encode_planned(
        predicate: &Self::PlannedPredicate,
        writer: &mut PlanDataWriter,
    ) -> Result<(), Self::Error> {
        predicate.encode(writer);
        Ok(())
    }

    fn decode_planned(
        reader: &mut PlanDataReader<'_>,
        binding_count: usize,
    ) -> Result<Self::PlannedPredicate, Self::Error> {
        Ok(IcebergPlannedPredicate::decode(reader, binding_count)?)
    }

    fn bind_filter(
        predicate: &Self::PlannedPredicate,
        values: RuntimeValueBindings<'_>,
    ) -> Result<FilterBindResult<Self::BoundPredicate>, Self::Error> {
        Ok(IcebergBoundPredicate::bind(predicate, values)?)
    }
}
