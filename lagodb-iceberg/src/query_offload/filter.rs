//! Query-offload predicate planning for both Iceberg relation adapters.

use lagodb_core::expr::pushdown::{
    FilterPlan, FilterPlanningContext, FilterPushdownPlanner, PredicateFragment,
};

use crate::foreign_table::ForeignPlanningSource;
use crate::managed_table::ManagedTableReadView;
use crate::predicate::{
    IcebergFilterPlanner, IcebergPlannedPredicate, PredicateStorageContract,
};

use super::error::Error;

pub(super) struct QueryFilterPlanner(IcebergFilterPlanner);

impl QueryFilterPlanner {
    pub(super) fn managed(context: &FilterPlanningContext) -> Result<Self, Error> {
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

    pub(super) fn foreign(
        context: &FilterPlanningContext,
        source: &ForeignPlanningSource,
    ) -> Result<Self, Error> {
        let metadata = source.table()?.metadata();
        Ok(Self(IcebergFilterPlanner::new(
            context,
            metadata.current_schema(),
            metadata,
            PredicateStorageContract::Foreign,
        )?))
    }
}

impl FilterPushdownPlanner for QueryFilterPlanner {
    type PlannedPredicate = IcebergPlannedPredicate;
    type Error = Error;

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
