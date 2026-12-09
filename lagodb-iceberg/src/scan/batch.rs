//! Iceberg Arrow batch adaptation and row-location binding shared by adapters.

use arrow_array::types::Int32Type;
use arrow_array::{Array, Int64Array, RecordBatch, RunArray, StringArray};
use iceberg_lite::metadata_columns::{
    RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS, RESERVED_FIELD_ID_FILE,
    RESERVED_FIELD_ID_POS,
};
use iceberg_lite::scan::ArrowRecordBatchIterator;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use pgrx::check_for_interrupts;

use crate::error::{IcebergError, IcebergResult};

/// Iceberg's batch iterator with errors lifted to [`IcebergError`].
///
/// Executor-driven scans enter through PostgreSQL's `ExecScanFetch` (or the
/// CustomScan executor wrapper), which already checks interrupts before every
/// row fetch. This adapter therefore performs no duplicate batch-level check.
/// Empty batches are preserved so consumers retain batch-schema validation
/// behavior.
pub(crate) struct ArrowBatches(pub(crate) ArrowRecordBatchIterator);

impl Iterator for ArrowBatches {
    type Item = Result<RecordBatch, IcebergError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|batch| batch.map_err(IcebergError::from))
    }
}

/// ANALYZE batch adapter for paths not driven by `ExecScanFetch`.
pub(crate) struct InterruptibleArrowBatches(pub(crate) ArrowRecordBatchIterator);

impl Iterator for InterruptibleArrowBatches {
    type Item = Result<RecordBatch, IcebergError>;

    fn next(&mut self) -> Option<Self::Item> {
        check_for_interrupts();
        self.0.next().map(|batch| batch.map_err(IcebergError::from))
    }
}

/// Stable positions of Iceberg's row-location metadata columns.
#[derive(Clone, Copy)]
pub(crate) struct RowLocationLayout {
    file_index: usize,
    position_index: usize,
}

impl RowLocationLayout {
    pub(crate) fn try_new(batch: &RecordBatch) -> IcebergResult<Self> {
        let mut file_index = None;
        let mut position_index = None;
        for (index, field) in batch.schema().fields().iter().enumerate() {
            let Some(field_id) = field
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .and_then(|raw| raw.parse::<i32>().ok())
            else {
                continue;
            };
            match field_id {
                RESERVED_FIELD_ID_FILE if file_index.is_none() => {
                    file_index = Some(index);
                }
                RESERVED_FIELD_ID_POS if position_index.is_none() => {
                    position_index = Some(index);
                }
                _ => {}
            }
        }
        Ok(Self {
            file_index: file_index.ok_or(IcebergError::InvariantViolated(
                "row-location file column is missing from scan batch",
            ))?,
            position_index: position_index.ok_or(IcebergError::InvariantViolated(
                "row-location position column is missing from scan batch",
            ))?,
        })
    }

    /// Bind a reader batch to its file path and position array.
    ///
    /// Empty batches still have their metadata types validated, but return
    /// `None` because they have no batch-constant `_file` value to read.
    ///
    /// # Safety
    ///
    /// `batch` must come from one of this module's Iceberg batch adapters and
    /// have the same field order and types as the batch used to create this
    /// layout. Iceberg's reader produces `_file` as one required
    /// `RunArray<Int32Type>` constant for the current `FileReadRequest`, and
    /// `_pos` as a required, non-negative `Int64Array`.
    pub(crate) unsafe fn bind<'a>(
        self,
        batch: &'a RecordBatch,
    ) -> IcebergResult<Option<BoundRowLocations<'a>>> {
        let file_array = batch.column(self.file_index);
        let files = file_array
            .as_any()
            .downcast_ref::<RunArray<Int32Type>>()
            .ok_or_else(|| {
                IcebergError::ArrowTypeMismatch(format!(
                    "metadata column {RESERVED_COL_NAME_FILE} has unexpected Arrow type {:?}",
                    file_array.data_type()
                ))
            })?;
        let file_values = files
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                IcebergError::ArrowTypeMismatch(format!(
                    "metadata column {RESERVED_COL_NAME_FILE} has unexpected value type {:?}",
                    files.values().data_type()
                ))
            })?;

        let position_array = batch.column(self.position_index);
        let positions = position_array
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                IcebergError::ArrowTypeMismatch(format!(
                    "metadata column {RESERVED_COL_NAME_POS} has unexpected Arrow type {:?}",
                    position_array.data_type()
                ))
            })?;

        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let file_value_index = files.run_ends().get_physical_index(0);

        Ok(Some(BoundRowLocations {
            file_path: file_values.value(file_value_index),
            positions: RowPositions(positions.clone()),
        }))
    }
}

/// Validated `_pos` column bound from a single-file Iceberg reader batch.
pub(crate) struct RowPositions(Int64Array);

impl RowPositions {
    /// Read a non-null, non-negative position produced by Iceberg's row-number
    /// reader.
    ///
    /// # Safety
    ///
    /// `row` must be within this batch's row count.
    #[inline]
    pub(crate) unsafe fn get_unchecked(&self, row: usize) -> u64 {
        let position = unsafe { self.0.value_unchecked(row) };
        position as u64
    }
}

/// Typed row-location columns for one non-empty, single-file reader batch.
pub(crate) struct BoundRowLocations<'a> {
    file_path: &'a str,
    positions: RowPositions,
}

impl BoundRowLocations<'_> {
    pub(crate) fn file_path(&self) -> &str {
        self.file_path
    }

    pub(crate) fn into_positions(self) -> RowPositions {
        self.positions
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::Int32Array;
    use arrow_schema::{DataType, Field, Schema};

    fn row_location_batch(rows: usize, path: &str) -> RecordBatch {
        let physical_rows = rows.max(1);
        let run_ends = Int32Array::from(vec![i32::try_from(physical_rows).unwrap()]);
        let values = StringArray::from(vec![path]);
        let files = RunArray::<Int32Type>::try_new(&run_ends, &values)
            .unwrap()
            .slice(0, rows);
        let positions = Int64Array::from_iter_values(
            (0..rows).map(|row| i64::try_from(row).unwrap()),
        );
        let file_field =
            Field::new(RESERVED_COL_NAME_FILE, files.data_type().clone(), false)
                .with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_owned(),
                    RESERVED_FIELD_ID_FILE.to_string(),
                )]));
        let position_field =
            Field::new(RESERVED_COL_NAME_POS, DataType::Int64, false).with_metadata(
                HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_owned(),
                    RESERVED_FIELD_ID_POS.to_string(),
                )]),
            );
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![file_field, position_field])),
            vec![Arc::new(files), Arc::new(positions)],
        )
        .unwrap()
    }

    #[test]
    fn binds_one_file_path_and_positions_per_non_empty_batch() {
        let batch = row_location_batch(3, "data.parquet");
        let layout = RowLocationLayout::try_new(&batch).unwrap();
        // SAFETY: the test batch follows the same row-location schema contract.
        let locations = unsafe { layout.bind(&batch) }.unwrap().unwrap();

        assert_eq!(locations.file_path(), "data.parquet");
        let positions = locations.into_positions();
        assert_eq!(positions.0.values(), &[0, 1, 2]);
        assert_eq!(unsafe { positions.get_unchecked(2) }, 2);
    }

    #[test]
    fn binds_empty_batch_without_reading_file_value() {
        let batch = row_location_batch(0, "data.parquet");
        let layout = RowLocationLayout::try_new(&batch).unwrap();
        // SAFETY: the test batch follows the same row-location schema contract.
        let locations = unsafe { layout.bind(&batch) }.unwrap();

        assert!(locations.is_none());
    }
}

#[cfg(feature = "pg_test")]
mod pg_test {
    #[pgrx::pg_schema]
    mod tests {
        use std::sync::Arc;

        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};
        use iceberg_lite::scan::ArrowRecordBatchIterator;

        use super::super::InterruptibleArrowBatches;

        fn schema() -> Arc<Schema> {
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int32,
                true,
            )]))
        }

        /// Advancing [`InterruptibleArrowBatches`] calls PostgreSQL's interrupt
        /// checker, so this test must execute inside a PostgreSQL backend.
        #[pgrx::pg_test(schema = "tests")]
        fn arrow_batch_adapter_preserves_empty_batches() {
            let empty = RecordBatch::new_empty(schema());
            let non_empty = RecordBatch::try_new(
                schema(),
                vec![Arc::new(Int32Array::from(vec![1]))],
            )
            .expect("valid test batch");
            let batches: ArrowRecordBatchIterator =
                Box::new(vec![Ok(empty.clone()), Ok(non_empty.clone())].into_iter());
            let mut adapted = InterruptibleArrowBatches(batches);

            assert_eq!(adapted.next().unwrap().unwrap(), empty);
            assert_eq!(adapted.next().unwrap().unwrap(), non_empty);
            assert!(adapted.next().is_none());
        }
    }
}
