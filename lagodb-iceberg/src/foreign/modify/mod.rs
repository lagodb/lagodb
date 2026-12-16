//! PostgreSQL FDW modify adapter for the shared Iceberg write engine.

mod plan_private;
mod state;

use lagodb_core::fdw::{
    FdwModify, FdwScan, ForeignInsertBeginContext, ForeignModifyBeginContext,
    ForeignModifyCapabilities, ForeignModifyError, ForeignModifyOperation,
    ForeignModifyPlanContext, ForeignModifyPlanSpec, ForeignModifyRelationContext,
    ForeignUpdateTargetContext,
};
use lagodb_core::handles::{ExecutorHandle, RelationHandle};
use pgrx::pg_sys;

use crate::foreign::error::IcebergFdwError;
use crate::foreign::options::ForeignTableIdentity;
use crate::foreign::provider::LagodbIceberg;
use crate::foreign::relation::ResolvedForeignTableBinding;
use crate::foreign::scan::ForeignTargetScanContext;
use crate::foreign::schema::ForeignSchemaBinding;
use crate::foreign::transaction::ForeignTransaction;
use plan_private::IcebergFdwModifyPrivate;
use state::{IcebergFdwModifyState, RowModifyKind};

impl FdwModify for LagodbIceberg {
    type ModifyPrivateData = IcebergFdwModifyPrivate;
    type ModifyState = IcebergFdwModifyState;
    type TargetScanContext = ForeignTargetScanContext;

    fn capabilities(
        _context: &ForeignModifyRelationContext<'_>,
    ) -> Result<ForeignModifyCapabilities, ForeignModifyError> {
        Ok(ForeignModifyCapabilities::insert_update_delete())
    }

    fn add_update_targets(
        context: &mut ForeignUpdateTargetContext<'_>,
    ) -> Result<(), ForeignModifyError> {
        context.add_item_pointer_identity()?;
        Ok(())
    }

    fn plan_modify(
        context: &ForeignModifyPlanContext<'_>,
    ) -> Result<ForeignModifyPlanSpec<Self::ModifyPrivateData>, ForeignModifyError>
    {
        let identity = ForeignTableIdentity::resolve(context.relation().oid())?;
        Ok(ForeignModifyPlanSpec::new(IcebergFdwModifyPrivate::new(
            identity,
        )))
    }

    fn begin_modify(
        context: ForeignModifyBeginContext<'_, Self::ModifyPrivateData>,
        target_scan: Option<Self::TargetScanContext>,
    ) -> Result<Self::ModifyState, ForeignModifyError> {
        match context.operation() {
            ForeignModifyOperation::Insert => Self::begin_insert_state(
                context.relation(),
                Some(context.executor()),
                context.effective_user_id(),
                Some(context.private_data()),
                context.command_id(),
            ),
            ForeignModifyOperation::Update => Self::begin_row_modify_state(
                RowModifyKind::Update,
                context.private_data(),
                target_scan,
                context.command_id(),
            ),
            ForeignModifyOperation::Delete => Self::begin_row_modify_state(
                RowModifyKind::Delete,
                context.private_data(),
                target_scan,
                context.command_id(),
            ),
        }
    }

    fn target_scan_context(
        state: &<Self as FdwScan>::State,
    ) -> Option<Self::TargetScanContext> {
        state.mutation_context()
    }

    fn begin_insert(
        context: &mut ForeignInsertBeginContext<'_>,
    ) -> Result<Self::ModifyState, ForeignModifyError> {
        Self::begin_insert_state(
            context.relation(),
            context.executor(),
            context.effective_user_id(),
            None,
            context.command_id()?,
        )
    }
}

impl LagodbIceberg {
    fn begin_row_modify_state(
        kind: RowModifyKind,
        planned: &IcebergFdwModifyPrivate,
        mutation_scan: Option<ForeignTargetScanContext>,
        command_id: pg_sys::CommandId,
    ) -> Result<IcebergFdwModifyState, ForeignModifyError> {
        let scan = mutation_scan.ok_or(IcebergFdwError::InvalidPlan {
            detail: "foreign UPDATE/DELETE has no mutation target scan",
        })?;
        if planned.identity() != scan.identity() {
            return Err(IcebergFdwError::PlanIdentityChanged.into());
        }
        IcebergFdwModifyState::new_row_modify(kind, &scan, command_id)
    }

    fn begin_insert_state(
        relation: &RelationHandle<'_>,
        executor: Option<&ExecutorHandle<'_>>,
        effective_user: pg_sys::Oid,
        planned: Option<&IcebergFdwModifyPrivate>,
        command_id: pg_sys::CommandId,
    ) -> Result<IcebergFdwModifyState, ForeignModifyError> {
        let resolved = match executor {
            Some(executor) => ResolvedForeignTableBinding::resolve_for_execution(
                relation.oid(),
                effective_user,
                executor,
            )?,
            // COPY has no snapshot-bearing executor and keeps its own binding.
            None => {
                ResolvedForeignTableBinding::resolve(relation.oid(), effective_user)?
            }
        };
        if let Some(private) = planned {
            resolved.ensure_planned_identity(private.identity())?;
        }
        let view = ForeignTransaction::begin_write(
            resolved.into_catalog_table(),
            None,
            None,
        )?;
        let binding = ForeignSchemaBinding::new(relation)?;
        binding.validate_write(view.metadata().current_schema())?;
        let layout = binding.into_relation_layout();
        let (key, table, _delta) = view.into_parts();
        IcebergFdwModifyState::new_insert(&key, &table, &layout, command_id)
    }
}
