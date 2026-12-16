//! Delete-aware PostgreSQL ANALYZE for Iceberg foreign tables.

use std::sync::Arc;

use iceberg_lite::overlay::SnapshotDelta;
use iceberg_lite::scan::FileScanTask;
use iceberg_lite::table::Table;
use lagodb_core::backend::OwnedBackendContext;
use lagodb_core::fdw::{
    FdwAnalyze, ForeignAnalyzeContext, ForeignAnalyzeSupport, ForeignSampleContext,
    ForeignSampleStatistics, ForeignTableMaintenanceError, ReservoirSampler,
};
use lagodb_core::handles::HeapTupleGuard;
use lagodb_core::tuple::SlotDatumWriter;
use pgrx::pg_sys;

use crate::foreign::error::IcebergFdwError;
use crate::foreign::options::ForeignTableIdentity;
use crate::foreign::provider::LagodbIceberg;
use crate::foreign::relation::ResolvedForeignTableBinding;
use crate::foreign::schema::ForeignSchemaBinding;
use crate::foreign::transaction::ForeignTransaction;
use crate::scan::{IcebergReadSnapshot, PreparedScan, ScanPredicates};
use crate::schema::IcebergTableKind;

const MAX_ANALYZE_PAGES: u64 = u32::MAX as u64 - 1;

impl FdwAnalyze for LagodbIceberg {
    fn analyze(
        context: &ForeignAnalyzeContext<'_>,
    ) -> Result<Option<ForeignAnalyzeSupport>, ForeignTableMaintenanceError> {
        let source = AnalyzeSource::load(context.relation().oid())?;
        let tasks = source.plan_files()?;
        let bytes = tasks.iter().try_fold(0_u64, |total, task| {
            total.checked_add(task.file_size_in_bytes).ok_or_else(|| {
                ForeignTableMaintenanceError::unsupported(
                    "Iceberg foreign-table size exceeds unsigned long range",
                )
            })
        })?;
        let pages = bytes.div_ceil(pg_sys::BLCKSZ as u64).min(MAX_ANALYZE_PAGES)
            as pg_sys::BlockNumber;
        Ok(Some(ForeignAnalyzeSupport::new(pages)))
    }

    fn acquire_sample_rows(
        context: &mut ForeignSampleContext<'_>,
    ) -> Result<ForeignSampleStatistics, ForeignTableMaintenanceError> {
        let source = AnalyzeSource::load(context.relation().oid())?;
        let binding = ForeignSchemaBinding::new(context.relation())?;
        binding.validate_read(
            source.table.metadata(),
            &source.identity,
            binding.layout().live_columns().map(|column| column.attno()),
        )?;
        let layout = binding.into_relation_layout();
        let mut prepared = PreparedScan::full(
            IcebergTableKind::Foreign,
            IcebergReadSnapshot::new(source.table, source.delta),
            ScanPredicates::unfiltered(),
            &layout,
        )?;
        let mut batches = prepared.open_analyze_batches()?;
        let tuple_desc = context.relation().tuple_desc();
        let slot = AnalyzeSlot::new(tuple_desc);
        let mut row_context = OwnedBackendContext::new(c"Iceberg FDW ANALYZE row");
        let mut sampler = ReservoirSampler::new(context.target_rows());

        while let Some(mut batch) = batches.next_batch()? {
            sampler.visit_batch(batch.num_rows(), |row_index, decision| {
                row_context.reset();
                unsafe { pg_sys::ExecClearTuple(slot.raw()) };
                // SAFETY: the slot uses the relation descriptor whose full
                // layout bound the decoder, `with` selects `row_context` for
                // temporary pass-by-reference datums, and `ExecCopySlotHeapTuple`
                // below copies every datum into the caller's ANALYZE context
                // before the next `row_context.reset()`.
                let decoded = unsafe {
                    row_context.with(|| {
                        let mut columns =
                            SlotDatumWriter::new(slot.raw(), row_context.as_ptr());
                        batch.write_row_unchecked(row_index, &mut columns)
                    })
                };
                decoded?;
                unsafe { pg_sys::ExecStoreVirtualTuple(slot.raw()) };
                let tuple = unsafe {
                    HeapTupleGuard::new(pg_sys::ExecCopySlotHeapTuple(slot.raw()))
                };
                context.record_sample(decision, tuple)
            })?;
        }

        Ok(ForeignSampleStatistics::new(sampler.total_rows(), 0.0))
    }
}

struct AnalyzeSource {
    table: Table,
    delta: Option<Arc<SnapshotDelta>>,
    identity: ForeignTableIdentity,
}

impl AnalyzeSource {
    fn load(relation_oid: pg_sys::Oid) -> Result<Self, ForeignTableMaintenanceError> {
        let effective_user = unsafe { pg_sys::GetUserId() };
        let resolved =
            ResolvedForeignTableBinding::resolve(relation_oid, effective_user)?;
        let identity = resolved.identity().clone();
        let view =
            ForeignTransaction::scan_view(resolved.into_catalog_table(), None)?;
        let (_key, table, delta) = view.into_parts();
        Ok(Self {
            table,
            delta,
            identity,
        })
    }

    fn plan_files(&self) -> Result<Vec<FileScanTask>, ForeignTableMaintenanceError> {
        let mut builder = self.table.scan();
        if let Some(delta) = self.delta.as_ref() {
            builder = builder.with_delta(Arc::clone(delta));
        }
        Ok(builder
            .build()
            .map_err(IcebergFdwError::from)?
            .plan_files()
            .map_err(IcebergFdwError::from)?)
    }
}

struct AnalyzeSlot(*mut pg_sys::TupleTableSlot);

impl AnalyzeSlot {
    /// The decoder writes only live columns, while `heap_form_tuple` reads
    /// every attribute when a sample is copied, so dropped attributes must
    /// read as NULL. `ExecClearTuple` preserves the slot arrays, so one
    /// all-NULL baseline covers every sampled row.
    fn new(tuple_desc: pg_sys::TupleDesc) -> Self {
        let slot = unsafe {
            pg_sys::MakeSingleTupleTableSlot(tuple_desc, &pg_sys::TTSOpsVirtual)
        };
        unsafe {
            pg_sys::ExecStoreAllNullTuple(slot);
            pg_sys::ExecClearTuple(slot);
        }
        Self(slot)
    }

    fn raw(&self) -> *mut pg_sys::TupleTableSlot {
        self.0
    }
}

impl Drop for AnalyzeSlot {
    fn drop(&mut self) {
        unsafe { pg_sys::ExecDropSingleTupleTableSlot(self.0) };
    }
}
