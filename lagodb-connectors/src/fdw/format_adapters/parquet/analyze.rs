//! Parquet-backed PostgreSQL ANALYZE sampling.

use lagodb_arrow::BoundBatch;
use lagodb_core::datum::PgType;
use lagodb_core::fdw::{
    ForeignAnalyzeSupport, ForeignSampleContext, ForeignSampleStatistics,
    ForeignTableMaintenanceError, ReservoirSampler,
};
use lagodb_core::handles::HeapTupleGuard;
use pgrx::memcxt::PgMemoryContexts;
use pgrx::{check_for_interrupts, pg_sys};

use crate::error::ConnectorError;
use crate::fdw::format_adapters::FormatAnalyzer;
use crate::format::parquet::{
    ParquetBatchSource, ParquetReadBinding, ParquetReadMode,
};
use crate::storage::InputFiles;

const MAX_VALID_BLOCK_NUMBER: u64 = pg_sys::BlockNumber::MAX as u64 - 1;

pub(super) struct ParquetAnalyze;

impl FormatAnalyzer for ParquetAnalyze {
    fn support(&self, total_bytes: u64) -> ForeignAnalyzeSupport {
        let pages = total_bytes.div_ceil(pg_sys::BLCKSZ as u64);
        ForeignAnalyzeSupport::new(pages.min(MAX_VALID_BLOCK_NUMBER) as _)
    }

    fn acquire_sample_rows(
        self: Box<Self>,
        context: &mut ForeignSampleContext<'_>,
        files: InputFiles,
    ) -> Result<ForeignSampleStatistics, ForeignTableMaintenanceError> {
        let mut analyzer = ParquetAnalyzer::bind(context, files)
            .map_err(ForeignTableMaintenanceError::from)?;
        analyzer.sample(context)
    }
}

struct ParquetAnalyzer {
    source: ParquetBatchSource,
    values: Box<[pg_sys::Datum]>,
    nulls: Box<[bool]>,
    tuple_desc: pg_sys::TupleDesc,
    datum_context: PgMemoryContexts,
}

impl ParquetAnalyzer {
    fn bind(
        context: &ForeignSampleContext<'_>,
        files: InputFiles,
    ) -> Result<Self, ConnectorError> {
        let natts = context.relation().natts();
        let live = context.relation().live_columns();
        let source = ParquetBatchSource::open(files, Box::new([]), |schema| {
            ParquetReadBinding::bind(
                schema,
                live.iter().map(|column| {
                    (
                        column.name(),
                        PgType::new(column.type_oid(), column.type_mod()),
                        (column.attno() - 1) as usize,
                    )
                }),
                ParquetReadMode::Declared,
            )
        })?;
        Ok(Self {
            source,
            values: vec![pg_sys::Datum::from(0); natts].into_boxed_slice(),
            nulls: vec![true; natts].into_boxed_slice(),
            tuple_desc: context.relation().tuple_desc(),
            datum_context: PgMemoryContexts::new("lagodb parquet ANALYZE datum"),
        })
    }

    fn sample(
        &mut self,
        context: &mut ForeignSampleContext<'_>,
    ) -> Result<ForeignSampleStatistics, ForeignTableMaintenanceError> {
        let mut sampler = ReservoirSampler::new(context.target_rows());

        loop {
            let batch = self
                .source
                .next_batch()
                .map_err(ForeignTableMaintenanceError::from)?;
            let Some(batch) = batch else {
                break;
            };
            check_for_interrupts();
            sampler.visit_batch(batch.num_rows(), |row, decision| {
                let tuple = self
                    .form_tuple(&batch, row)
                    .map_err(ForeignTableMaintenanceError::from)?;
                context.record_sample(decision, tuple)
            })?;
        }
        Ok(ForeignSampleStatistics::new(sampler.total_rows(), 0.0))
    }

    fn form_tuple(
        &mut self,
        batch: &BoundBatch,
        row: usize,
    ) -> Result<HeapTupleGuard, ConnectorError> {
        self.nulls.fill(true);
        let values = &mut self.values;
        let nulls = &mut self.nulls;
        unsafe {
            self.datum_context.switch_to(|_| {
                for column in batch.columns() {
                    let value = column.read_datum_unchecked(row)?;
                    if let Some(value) = value {
                        values[column.destination()] = value;
                        nulls[column.destination()] = false;
                    }
                }
                Ok::<(), ConnectorError>(())
            })?;
        }
        let tuple = unsafe {
            HeapTupleGuard::new(pg_sys::heap_form_tuple(
                // The live ANALYZE relation owns this descriptor for the full
                // callback. `heap_form_tuple` copies all pass-by-reference data
                // before the per-row datum context is reset.
                self.tuple_desc,
                values.as_mut_ptr(),
                nulls.as_mut_ptr(),
            ))
        };
        unsafe { self.datum_context.reset() };
        Ok(tuple)
    }
}
