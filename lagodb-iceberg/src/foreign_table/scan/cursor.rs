//! Row-location-bearing cursor for writable foreign-table target scans.

use arrow_array::RecordBatch;
use lagodb_arrow::{ArrowColumnDecoder, BoundBatch};
use lagodb_core::fdw::{ForeignScanError, ScanSlotWriter};

use crate::error::IcebergError;
use crate::scan::PositionedBatches;
use crate::scan::batch::{ArrowBatches, RowLocationLayout, RowPositions};
use crate::write::{DataFileId, RelationMutationRegistry, SyntheticTid};

struct MutationBoundBatch {
    decoded: BoundBatch,
    positions: RowPositions,
    file_id: DataFileId,
}

pub(super) struct ForeignMutationCursor {
    source: ArrowBatches,
    decoder: ArrowColumnDecoder,
    registry: RelationMutationRegistry,
    current: Option<MutationBoundBatch>,
    row_location_layout: Option<RowLocationLayout>,
    row_index: usize,
    last_file: Option<(Box<str>, DataFileId)>,
}

impl ForeignMutationCursor {
    pub(super) fn new(
        batches: PositionedBatches,
        registry: RelationMutationRegistry,
    ) -> Self {
        Self {
            source: batches.source,
            decoder: batches.decoder,
            registry,
            current: None,
            row_location_layout: None,
            row_index: 0,
            last_file: None,
        }
    }

    pub(super) fn next_slot(
        &mut self,
        output: &mut ScanSlotWriter<'_>,
    ) -> Result<bool, ForeignScanError> {
        loop {
            if let Some(bound) = self.current.as_ref()
                && self.row_index < bound.decoded.num_rows()
            {
                let row_index = self.row_index;
                // SAFETY: `columns` is dropped before `write_item_pointer`
                // stores this row's synthetic TID in the same scan slot.
                let mut columns = unsafe { output.datum_columns() };
                // SAFETY: `PositionedBatches` compiled `decoder` against the
                // target foreign relation layout and slot width.
                unsafe {
                    self.decoder.write_row_unchecked(
                        &bound.decoded,
                        row_index,
                        &mut columns,
                    )
                }
                .map_err(IcebergError::from)?;
                // SAFETY: `positions` belongs to `bound` and shares its row count.
                let position = unsafe { bound.positions.get_unchecked(row_index) };
                let valid = SyntheticTid::encode(bound.file_id, position)?;
                output.write_item_pointer(&valid);
                self.row_index += 1;
                return Ok(true);
            }

            self.current = None;
            let Some(batch) = self.source.next().transpose()? else {
                return Ok(false);
            };
            let Some(bound) = self.bind_batch(batch)? else {
                continue;
            };
            self.current = Some(bound);
            self.row_index = 0;
        }
    }

    /// Restart over a reopened row-location scan of the same planned tasks.
    /// Registry path-to-ID mappings survive rollback for the registry's
    /// lifetime, so the last-file cache stays valid.
    pub(super) fn reopen(&mut self, batches: PositionedBatches) {
        self.current = None;
        self.source = batches.source;
        self.decoder = batches.decoder;
        self.row_location_layout = None;
        self.row_index = 0;
    }

    fn bind_batch(
        &mut self,
        batch: RecordBatch,
    ) -> Result<Option<MutationBoundBatch>, ForeignScanError> {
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
        let file_id = self.register_file(locations.file_path())?;
        let positions = locations.into_positions();
        // SAFETY: PositionedBatches preserves the ReadSchemaBinding pairing;
        // iceberg-lite transforms file batches to that projected scan schema.
        let decoded = unsafe { self.decoder.bind_batch_unchecked(batch) };
        Ok(Some(MutationBoundBatch {
            decoded,
            positions,
            file_id,
        }))
    }

    fn register_file(&mut self, path: &str) -> Result<DataFileId, ForeignScanError> {
        if let Some((cached, file_id)) = self.last_file.as_ref()
            && cached.as_ref() == path
        {
            return Ok(*file_id);
        }
        let file_id = self.registry.register_file(path)?;
        self.last_file = Some((path.into(), file_id));
        Ok(file_id)
    }
}
