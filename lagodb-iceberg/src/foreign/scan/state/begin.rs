//! Begin-time binding of complete query read views and mutation tasks.

use lagodb_core::fdw::{
    BeginForeignScanContext, ForeignRowIdentityRequirement, ForeignScanError,
};
use lagodb_core::handles::ExecutorHandle;

use super::super::ForeignTargetScanContext;
use super::execution::PostgresParallelScan;
use super::mutation::PreparedMutationScan;
use super::{IcebergFdwScanState, ScanExecutionState};
use crate::foreign::provider::LagodbIceberg;
use crate::foreign::relation::ResolvedForeignTableBinding;
use crate::foreign::schema::ForeignSchemaBinding;
use crate::foreign::transaction::ForeignTransaction;
use crate::predicate::IcebergBoundPredicate;
use crate::scan::{
    IcebergReadSnapshot, PreparedScan, ReaderPredicate, ScanPredicates,
    StablePruningPredicate,
};
use crate::schema::{
    IcebergTableKind, ProjectedAttribute, RelationLayout, SlotProjection,
};

impl IcebergFdwScanState {
    pub(in crate::foreign::scan) fn begin(
        context: BeginForeignScanContext<'_, LagodbIceberg>,
    ) -> Result<Self, ForeignScanError> {
        // SAFETY: BeginForeignScan borrows the initialized owning executor.
        let executor = unsafe { ExecutorHandle::from_raw(context.estate) };
        let resolved = ResolvedForeignTableBinding::resolve_for_execution(
            context.relation.oid(),
            context.effective_user_id(),
            &executor,
        )?;
        resolved.ensure_planned_identity(context.private_data.identity())?;
        let execution = match context.row_identity_requirement {
            ForeignRowIdentityRequirement::ItemPointer => {
                Self::begin_mutation(&context, resolved)?
            }
            ForeignRowIdentityRequirement::None => {
                Self::begin_read(&context, resolved)?
            }
        };
        Ok(Self { execution })
    }

    fn begin_read(
        context: &BeginForeignScanContext<'_, LagodbIceberg>,
        resolved: ResolvedForeignTableBinding,
    ) -> Result<ScanExecutionState, ForeignScanError> {
        let read = resolved.into_execution_read(
            context.snapshot.command_id(),
            context.private_data.source(),
        )?;
        let binding = ForeignSchemaBinding::new(&context.relation)?;
        if context.required_columns.needs_all_columns() {
            binding.validate_read(
                read.metadata(),
                context.private_data.identity(),
                binding.layout().live_columns().map(|column| column.attno()),
            )?;
        } else {
            binding.validate_read(
                read.metadata(),
                context.private_data.identity(),
                context.required_columns.user_columns(),
            )?;
        }
        let layout = binding.into_relation_layout();
        let workers_allowed = read.worker_reconstructible();
        let (snapshot, _generation) = read.into_parts();
        let prepared = Self::prepare_scan(context, snapshot, &layout)?;
        Ok(if context.parallel_aware {
            ScanExecutionState::PostgresParallelScan(PostgresParallelScan::new(
                prepared,
                workers_allowed,
            )?)
        } else {
            ScanExecutionState::SerialAwaitingStart(prepared)
        })
    }

    fn begin_mutation(
        context: &BeginForeignScanContext<'_, LagodbIceberg>,
        resolved: ResolvedForeignTableBinding,
    ) -> Result<ScanExecutionState, ForeignScanError> {
        let view = ForeignTransaction::begin_write(
            resolved.into_catalog_table(),
            context.snapshot.command_id(),
            context.private_data.source(),
        )?;
        let binding = ForeignSchemaBinding::new(&context.relation)?;
        binding.validate_write(view.metadata().current_schema())?;
        let layout = binding.into_relation_layout();
        let (key, table, delta) = view.into_parts();
        let prepared = Self::prepare_scan(
            context,
            IcebergReadSnapshot::new(table.clone(), delta),
            &layout,
        )?;
        let tasks = prepared.plan_positioned_tasks()?;
        let registry = ForeignTransaction::mutation_registry(&key)?;
        let mutation = ForeignTargetScanContext::new(
            context.private_data.identity().clone(),
            key,
            table,
            layout,
            prepared.starting_snapshot_id(),
            tasks,
        );
        Ok(ScanExecutionState::MutationAwaitingStart(
            PreparedMutationScan::new(prepared, registry, mutation),
        ))
    }

    /// Bind this scan's output projection and statement-stable predicates to
    /// the read snapshot. Start installs the complete reader predicate.
    fn prepare_scan(
        context: &BeginForeignScanContext<'_, LagodbIceberg>,
        snapshot: IcebergReadSnapshot,
        layout: &RelationLayout,
    ) -> Result<PreparedScan, ForeignScanError> {
        let projection = SlotProjection::from_outputs(
            context
                .output_layout
                .columns()
                .iter()
                .map(|column| {
                    ProjectedAttribute::new(column.attno(), column.destination())
                })
                .collect(),
        );
        let predicates = ScanPredicates::new(
            StablePruningPredicate::new(IcebergBoundPredicate::conjoin_pruning(
                context.filters.rescan_stable(),
            )),
            ReaderPredicate::new(IcebergBoundPredicate::conjoin_row_filter(
                context.filters.rescan_stable(),
            )),
        );
        Ok(PreparedScan::projected(
            IcebergTableKind::Foreign,
            snapshot,
            projection,
            predicates,
            layout,
            context.output_layout.slot_types(),
        )?)
    }
}
