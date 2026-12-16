//! Lazy-binding batch stream for foreign-table `ANALYZE` reservoir sampling.

use arrow_array::RecordBatch;
use lagodb_arrow::{ArrowColumnDecoder, BoundBatch};
use lagodb_core::tuple::SlotDatumWriter;

use super::batch::InterruptibleArrowBatches;
use crate::error::IcebergResult;

/// Interruptible batch stream paired with its slot decoder for foreign `ANALYZE`.
pub(crate) struct AnalyzeBatches {
    source: InterruptibleArrowBatches,
    decoder: ArrowColumnDecoder,
}

impl AnalyzeBatches {
    /// # Safety
    /// Every batch from `source` must satisfy `decoder`'s complete projected
    /// schema, as required by `ArrowColumnDecoder::bind_batch_unchecked`.
    pub(crate) unsafe fn new(
        source: InterruptibleArrowBatches,
        decoder: ArrowColumnDecoder,
    ) -> Self {
        Self { source, decoder }
    }

    pub(crate) fn next_batch(&mut self) -> IcebergResult<Option<AnalyzeBatch<'_>>> {
        let Some(batch) = self.source.next().transpose()? else {
            return Ok(None);
        };
        let num_rows = batch.num_rows();
        Ok(Some(AnalyzeBatch {
            decoder: &self.decoder,
            num_rows,
            raw: Some(batch),
            bound: None,
        }))
    }
}

/// One `ANALYZE` batch that binds its column decoders lazily on the first
/// sampled row, allowing completely skipped batches to avoid column binding.
pub(crate) struct AnalyzeBatch<'a> {
    decoder: &'a ArrowColumnDecoder,
    num_rows: usize,
    raw: Option<RecordBatch>,
    bound: Option<BoundBatch>,
}

impl AnalyzeBatch<'_> {
    #[inline]
    pub(crate) const fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Decode `row_index` into `out`, binding the batch's column arrays once if
    /// this is the first row selected from the batch.
    ///
    /// # Safety
    /// `row_index` must be less than [`Self::num_rows`], `out` must write the
    /// relation layout this scan's decoder was bound to, and the PostgreSQL
    /// memory context owning pass-by-reference datums must be current.
    pub(crate) unsafe fn write_row_unchecked(
        &mut self,
        row_index: usize,
        out: &mut SlotDatumWriter<'_>,
    ) -> IcebergResult<()> {
        let bound = match self.bound.as_ref() {
            Some(bound) => bound,
            None => {
                let raw = self
                    .raw
                    .take()
                    .expect("ANALYZE batch binds its RecordBatch once");
                // SAFETY: `AnalyzeBatches::new` pairs this decoder with the
                // projected scan schema emitted by iceberg-lite.
                let bound = unsafe { self.decoder.bind_batch_unchecked(raw) };
                self.bound.insert(bound)
            }
        };
        // SAFETY: `bound` was produced by this decoder, `row_index` is in
        // bounds, and the caller guarantees slot layout and current context.
        unsafe { self.decoder.write_row_unchecked(bound, row_index, out) }?;
        Ok(())
    }
}
