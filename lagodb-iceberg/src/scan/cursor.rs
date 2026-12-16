//! PostgreSQL tuple-slot cursor shared by scan adapters.

use arrow_array::RecordBatch;
use lagodb_arrow::{ArrowColumnDecoder, BoundBatch};
use lagodb_core::tuple::SlotDatumWriter;

use super::batch::{ArrowBatches, RowLocationLayout, RowPositions};
use super::prepared::PositionedBatches;
use crate::error::{IcebergError, IcebergResult};

pub(crate) struct SlotCursor {
    source: ArrowBatches,
    decoder: ArrowColumnDecoder,
    current: Option<BoundBatch>,
    row_index: usize,
}

impl SlotCursor {
    /// # Safety
    /// Every batch from `source` must satisfy `decoder`'s complete projected
    /// schema, as required by `ArrowColumnDecoder::bind_batch_unchecked`.
    pub(crate) unsafe fn new(
        source: ArrowBatches,
        decoder: ArrowColumnDecoder,
    ) -> Self {
        Self {
            source,
            decoder,
            current: None,
            row_index: 0,
        }
    }

    /// Decode the next row of the forward-only source into `out`, or return
    /// `false` at end of input without writing `out`. Table AM adapters handle
    /// PostgreSQL direction requests before calling this cursor.
    ///
    /// # Safety
    /// `out` must write the slot layout this cursor's decoder was bound to:
    /// the slot width and attribute types its `ReadSchemaBinding` validated
    /// every destination against. The PostgreSQL memory context that owns the
    /// row's pass-by-reference datums must be current.
    pub(crate) unsafe fn next_into_slot(
        &mut self,
        out: &mut SlotDatumWriter<'_>,
    ) -> IcebergResult<bool> {
        loop {
            if let Some(bound) = self.current.as_ref()
                && self.row_index < bound.num_rows()
            {
                // SAFETY: `bound` was produced by this decoder and `row_index`
                // is within it. The caller guarantees the slot layout and the
                // current memory context.
                unsafe {
                    self.decoder.write_row_unchecked(bound, self.row_index, out)
                }?;
                self.row_index += 1;
                return Ok(true);
            }

            self.current = None;
            let Some(batch) = self.source.next().transpose()? else {
                return Ok(false);
            };
            // SAFETY: the constructor pairs this source with its decoder.
            // Iceberg performs file-to-scan schema conversion before emission.
            self.current = Some(unsafe { self.decoder.bind_batch_unchecked(batch) });
            self.row_index = 0;
        }
    }
}

/// File and row-position identity yielded by [`PositionedSlotCursor`].
#[derive(Clone, Copy)]
pub(crate) struct PositionedRow<FileId> {
    pub(crate) file_id: FileId,
    pub(crate) position: u64,
}

struct PositionedBoundBatch<FileId> {
    decoded: BoundBatch,
    positions: RowPositions,
    file_id: FileId,
}

/// Forward-only cursor over [`PositionedBatches`] that decodes each row into a
/// PostgreSQL slot and yields its interned file ID and row position.
pub(crate) struct PositionedSlotCursor<FileId> {
    source: ArrowBatches,
    decoder: ArrowColumnDecoder,
    current: Option<PositionedBoundBatch<FileId>>,
    row_location_layout: Option<RowLocationLayout>,
    row_index: usize,
    /// Adjacent batches from one `FileReadRequest` reuse the interned file ID
    /// without hashing or allocating the path again.
    last_file: Option<(Box<str>, FileId)>,
}

impl<FileId: Copy> PositionedSlotCursor<FileId> {
    pub(crate) fn new(batches: PositionedBatches) -> Self {
        Self {
            source: batches.source,
            decoder: batches.decoder,
            current: None,
            row_location_layout: None,
            row_index: 0,
            last_file: None,
        }
    }

    /// Restart over a reopened row-location scan of the same planned tasks
    /// while preserving the caller-guaranteed `last_file` path-to-ID cache.
    pub(crate) fn reopen(&mut self, batches: PositionedBatches) {
        self.current = None;
        self.source = batches.source;
        self.decoder = batches.decoder;
        self.row_location_layout = None;
        self.row_index = 0;
    }

    /// Decode the next row into `out` and return its `(file_id, position)`.
    ///
    /// # Safety
    /// `out` must write the slot layout this cursor's decoder was bound to,
    /// and the PostgreSQL memory context owning pass-by-reference datums must
    /// be current.
    #[inline]
    pub(crate) unsafe fn next_into_slot<E>(
        &mut self,
        out: &mut SlotDatumWriter<'_>,
        mut register_file: impl FnMut(&str) -> Result<FileId, E>,
    ) -> Result<Option<PositionedRow<FileId>>, E>
    where
        E: From<IcebergError>,
    {
        loop {
            if let Some(bound) = self.current.as_ref()
                && self.row_index < bound.decoded.num_rows()
            {
                let row_index = self.row_index;
                // SAFETY: `bound.decoded` was produced by this decoder and
                // `row_index` is in bounds; caller guarantees slot layout and
                // current memory context.
                unsafe {
                    self.decoder
                        .write_row_unchecked(&bound.decoded, row_index, out)
                }
                .map_err(IcebergError::from)?;
                // SAFETY: `positions` belongs to `bound` and shares its row count.
                let position = unsafe { bound.positions.get_unchecked(row_index) };
                self.row_index += 1;
                return Ok(Some(PositionedRow {
                    file_id: bound.file_id,
                    position,
                }));
            }

            self.current = None;
            let Some(batch) = self.source.next().transpose().map_err(E::from)? else {
                return Ok(None);
            };
            let Some(bound) = self.bind_batch(batch, &mut register_file)? else {
                continue;
            };
            self.current = Some(bound);
            self.row_index = 0;
        }
    }

    fn bind_batch<E>(
        &mut self,
        batch: RecordBatch,
        register_file: &mut impl FnMut(&str) -> Result<FileId, E>,
    ) -> Result<Option<PositionedBoundBatch<FileId>>, E>
    where
        E: From<IcebergError>,
    {
        let layout = match self.row_location_layout {
            Some(layout) => layout,
            None => {
                let layout = RowLocationLayout::try_new(&batch)?;
                self.row_location_layout = Some(layout);
                layout
            }
        };
        // SAFETY: `batch` comes from the positioned reader projection used to
        // construct `row_location_layout`; empty batches do not read `_file`.
        let locations = unsafe { layout.bind(&batch) }?;
        let Some(locations) = locations else {
            return Ok(None);
        };
        let file_id = self.resolve_file_id(locations.file_path(), register_file)?;
        let positions = locations.into_positions();
        // SAFETY: PositionedBatches preserves the ReadSchemaBinding pairing;
        // iceberg-lite transforms file batches to that projected scan schema.
        let decoded = unsafe { self.decoder.bind_batch_unchecked(batch) };
        Ok(Some(PositionedBoundBatch {
            decoded,
            positions,
            file_id,
        }))
    }

    fn resolve_file_id<E>(
        &mut self,
        path: &str,
        register_file: &mut impl FnMut(&str) -> Result<FileId, E>,
    ) -> Result<FileId, E> {
        if let Some((cached, file_id)) = self.last_file.as_ref()
            && cached.as_ref() == path
        {
            return Ok(*file_id);
        }
        let file_id = register_file(path)?;
        self.last_file = Some((path.into(), file_id));
        Ok(file_id)
    }
}
