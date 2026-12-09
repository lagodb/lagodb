//! CustomModify provider wiring and native SeqScan mutation preparation.

use core::ffi::CStr;

use iceberg_lite::expr::Predicate;
use lagodb_core::customscan::modify::{
    LagodbCustomModifyProvider, ModifyBindContext, ModifyCapabilities,
    PreparedModifyScan,
};
use lagodb_core::customscan::provider::{
    CustomScanError, NeededColumns, RelationContext,
};
use lagodb_core::expr::pushdown::BoundFilterSet;
use lagodb_core::handles::{RelationHandle, SnapshotHandle};
use lagodb_core::table_am::ModifyScanBinding;
use pgrx::pg_sys;

use crate::managed_table::IcebergTableAm;
use crate::managed_table::access::mutation::{
    IcebergModifyQueryState, IcebergModifyScanContext, ManagedMutationScan,
    PreparedManagedMutationScan,
};
use crate::managed_table::access::scan::IcebergScan;
use crate::managed_table::catalog::IcebergAccessMethod;
use crate::managed_table::{ManagedResult, ManagedTableReadView};
use crate::predicate::IcebergBoundPredicate;
use crate::scan::{
    PreparedScan, ReaderPredicate, ScanPredicates, StablePruningPredicate,
};
use crate::schema::{IcebergTableKind, RelationLayout};

use super::IcebergCustomScanProvider;

/// Native SeqScan mutation target prepared before ModifyTable binds it.
///
/// This is not a scan session: [`Self::open`] consumes it with the binding and
/// returns the row-ready [`IcebergScan`] that the descriptor will own.
pub(super) struct PreparedModifySeqScan {
    relation_oid: pg_sys::Oid,
    prepared: PreparedManagedMutationScan,
}

impl PreparedModifySeqScan {
    fn prepare(
        relation: &RelationHandle<'_>,
        snapshot: &SnapshotHandle<'_>,
        filters: BoundFilterSet<'_, IcebergBoundPredicate>,
        needed_columns: NeededColumns<'_>,
    ) -> ManagedResult<Self> {
        let layout = RelationLayout::from_relation(relation)?;
        let snapshot =
            ManagedTableReadView::for_relation_snapshot(relation, snapshot)?
                .into_read_snapshot()?;
        let schema_id = snapshot.schema().schema_id();
        // PostgreSQL SeqScan supplies no quals to TableAM. ModifyTable's explicit
        // channel binds constants and external parameters for this execution.
        // Both remain valid across rescans and serve pruning and reader filtering,
        // except a set, which only prunes files.
        // PG intentionally retains even exact quals for native SeqScan's EPQ
        // contract (see LagodbCustomModifyProvider::prepare_modify_seq_scan).
        // Reader filtering reduces rows sent through Datum conversion and PG
        // qualification; repeated evaluation on surviving rows alone is not
        // evidence that disabling reader filtering would improve performance.
        let predicates = ScanPredicates::new(
            StablePruningPredicate::new(IcebergBoundPredicate::conjoin_pruning(
                filters.rescan_stable(),
            )),
            ReaderPredicate::new(IcebergBoundPredicate::conjoin_row_filter(
                filters.rescan_stable(),
            )),
        );
        let prepared = match needed_columns {
            NeededColumns::All => PreparedScan::full(
                IcebergTableKind::Managed,
                snapshot,
                predicates,
                &layout,
            )?,
            NeededColumns::Subset(attnos) => {
                // Native SeqScan keeps the full relation descriptor. Prune
                // storage columns without compacting their slot destinations.
                PreparedScan::projected_relation(
                    IcebergTableKind::Managed,
                    snapshot,
                    attnos,
                    predicates,
                    &layout,
                )?
            }
        };
        // Validate after binding the read plan so column-binding errors keep
        // their own SQLSTATE ahead of a planned-predicate schema mismatch.
        IcebergBoundPredicate::validate_schema(filters.iter(), schema_id)?;
        // Match CustomScan's conflict policy: external parameters may narrow
        // the scan, but only static predicates narrow conflict validation.
        let conflict_filter =
            IcebergBoundPredicate::conjoin_pruning(filters.static_values())
                .unwrap_or(Predicate::AlwaysTrue);
        Ok(Self {
            relation_oid: relation.oid(),
            prepared: PreparedManagedMutationScan::prepare(
                prepared,
                conflict_filter,
            )?,
        })
    }

    /// Storage context the outer ModifyTable binds before this scan opens.
    fn context(&self) -> IcebergModifyScanContext {
        self.prepared.context()
    }

    /// Open the bound mutation cursor and return the complete scan session.
    fn open(
        self,
        binding: ModifyScanBinding<IcebergModifyQueryState>,
    ) -> ManagedResult<IcebergScan> {
        Ok(IcebergScan::for_mutation(ManagedMutationScan::new(
            self.prepared,
            binding,
            self.relation_oid,
        )?))
    }
}

impl LagodbCustomModifyProvider for IcebergCustomScanProvider {
    type AccessMethod = IcebergTableAm;
    type PreparedSeqScan = PreparedModifySeqScan;

    const MODIFY_NAME: &'static CStr = c"LagoDBModifyTable";

    const MODIFY_CAPABILITIES: ModifyCapabilities = ModifyCapabilities::NONE;

    fn prepare_modify_seq_scan(
        relation: &RelationHandle<'_>,
        snapshot: &SnapshotHandle<'_>,
        filters: BoundFilterSet<'_, IcebergBoundPredicate>,
        needed_columns: NeededColumns<'_>,
    ) -> Result<PreparedModifyScan<Self>, CustomScanError> {
        let scan = PreparedModifySeqScan::prepare(
            relation,
            snapshot,
            filters,
            needed_columns,
        )?;
        let context = scan.context();
        Ok(PreparedModifyScan { scan, context })
    }

    fn open_modify_seq_scan(
        prepared: PreparedModifySeqScan,
        binding: ModifyScanBinding<IcebergModifyQueryState>,
    ) -> Result<IcebergScan, CustomScanError> {
        prepared.open(binding).map_err(Into::into)
    }

    fn bind_modify(
        state: Self::State,
        ctx: ModifyBindContext<'_, Self>,
    ) -> Result<Self::State, CustomScanError> {
        state.bind_modify(ctx)
    }

    fn supports_modify_target(ctx: &RelationContext<'_>) -> bool {
        ctx.relkind() == pg_sys::RELKIND_RELATION
            && IcebergAccessMethod::matches_oid(ctx.access_method_oid())
    }

    fn modify_scan_context(state: &Self::State) -> Option<IcebergModifyScanContext> {
        state.modify_scan_context()
    }
}
