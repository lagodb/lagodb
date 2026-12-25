//! The pieces a serial CTE writes to its spill files.
//!
//! A scan reads a spill file one batch at a time and reserves memory for the
//! largest batch it decodes, so every path that spills a body batch writes
//! it in pieces of a bounded size, and planning a spill measures the same
//! pieces: the size of a piece is what Arrow IPC writes for its rows
//! ([`spilled_size`]). A single row larger than the bound is written whole.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::RecordBatch;
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, GenericByteViewArray,
};
use datafusion::arrow::datatypes::{ByteViewType, DataType};
use datafusion::common::{DataFusionError, Result};

/// Cuts batches into the pieces a spill writes and records the largest one.
///
/// A batch larger than `piece_size` is cut into pieces of its average row
/// width times a row count that makes them about `piece_size`. The rows of a
/// variable-width column differ in size, so a piece still above `piece_size`
/// is halved until it fits or holds one row; a single row larger than
/// `piece_size` stays whole.
pub(super) struct SpillPieces {
    piece_size: usize,
    /// Pieces still to cut or pass on, the next one last. Empty between
    /// batches; kept to reuse its allocation.
    pending: Vec<(RecordBatch, usize)>,
    /// The size of the largest piece passed on so far.
    max_size: usize,
}

impl SpillPieces {
    pub(super) const fn new(piece_size: usize) -> Self {
        Self {
            piece_size,
            pending: Vec::new(),
            max_size: 0,
        }
    }

    /// Cut later batches into pieces of about `piece_size`.
    pub(super) const fn set_piece_size(&mut self, piece_size: usize) {
        self.piece_size = piece_size;
    }

    /// The size of the largest piece of `batch` and of the whole batch,
    /// without writing it.
    pub(super) fn measure(&mut self, batch: &RecordBatch) -> Result<(usize, usize)> {
        let mut largest = 0;
        let size = self.for_each(batch, |_, size| {
            largest = largest.max(size);
            Ok(())
        })?;
        Ok((largest, size))
    }

    /// Pass the pieces of `batch` to `write` in order, and record their size.
    pub(super) fn write(
        &mut self,
        batch: &RecordBatch,
        mut write: impl FnMut(&RecordBatch) -> Result<()>,
    ) -> Result<()> {
        let mut max_size = self.max_size;
        self.for_each(batch, |piece, size| {
            write(&*compact_views(piece)?)?;
            max_size = max_size.max(size);
            Ok(())
        })?;
        self.max_size = max_size;
        Ok(())
    }

    /// The size of the largest piece [`Self::write`] passed on.
    pub(super) const fn max_size(&self) -> usize {
        self.max_size
    }

    /// Pass the pieces of `batch` and their sizes to `emit` in order, and
    /// return the size of the whole batch.
    fn for_each(
        &mut self,
        batch: &RecordBatch,
        mut emit: impl FnMut(&RecordBatch, usize) -> Result<()>,
    ) -> Result<usize> {
        let size = spilled_size(batch)?;
        let rows = batch.num_rows();
        if rows <= 1 || size <= self.piece_size {
            emit(batch, size)?;
            return Ok(size);
        }
        // Rows per piece, so that a piece is about `piece_size`.
        let piece_rows = rows.div_ceil(size.div_ceil(self.piece_size)).max(1);
        for offset in (0..rows).step_by(piece_rows) {
            let piece = batch.slice(offset, piece_rows.min(rows - offset));
            let size = spilled_size(&piece)?;
            self.pending.push((piece, size));
            while let Some((piece, size)) = self.pending.pop() {
                let piece_rows = piece.num_rows();
                if piece_rows > 1 && size > self.piece_size {
                    let half = piece_rows / 2;
                    let second = piece.slice(half, piece_rows - half);
                    let first = piece.slice(0, half);
                    let second_size = spilled_size(&second)?;
                    let first_size = spilled_size(&first)?;
                    self.pending.push((second, second_size));
                    self.pending.push((first, first_size));
                    continue;
                }
                emit(&piece, size)?;
            }
        }
        Ok(size)
    }
}

/// The bytes of `batch` once written to a spill file and decoded.
pub(super) fn spilled_size(batch: &RecordBatch) -> Result<usize> {
    let mut total = 0;
    for column in batch.columns() {
        total += match column.data_type() {
            DataType::Utf8View => view_spilled_size(column.as_string_view()),
            DataType::BinaryView => view_spilled_size(column.as_binary_view()),
            _ => array_spilled_size(&column.to_data())?,
        };
    }
    Ok(total)
}

/// The bytes of `data` that Arrow IPC writes, and so decodes, for its rows.
///
/// `get_slice_memory_size` counts the rows of a slice: a slice of an
/// aggregate's output counts its own rows, not the whole buffers it shares,
/// and a slice of a variable-width column the bytes of its own values. A
/// list or map slice keeps its whole child, which it counts in full, while
/// the IPC writer writes only the child range its offsets span
/// (`get_list_array_buffers`), so that range is measured instead; a
/// struct's children, sliced with it, may be lists. Other nested arrays keep
/// Arrow's count, never smaller than what is written.
fn array_spilled_size(data: &ArrayData) -> Result<usize> {
    let rows = data.len();
    let nulls = if data.nulls().is_some() {
        rows.div_ceil(8)
    } else {
        0
    };
    let (offset_width, start, end) = match data.data_type() {
        DataType::List(_) | DataType::Map(_, _) => {
            let offsets = &data.buffers()[0].typed_data::<i32>()[data.offset()..];
            (
                size_of::<i32>(),
                usize::try_from(offsets[0]),
                usize::try_from(offsets[rows]),
            )
        }
        DataType::LargeList(_) => {
            let offsets = &data.buffers()[0].typed_data::<i64>()[data.offset()..];
            (
                size_of::<i64>(),
                usize::try_from(offsets[0]),
                usize::try_from(offsets[rows]),
            )
        }
        DataType::Struct(_) => {
            let mut total = nulls;
            for child in data.child_data() {
                total += array_spilled_size(child)?;
            }
            return Ok(total);
        }
        _ => return Ok(data.get_slice_memory_size()?),
    };
    let (Ok(start), Ok(end)) = (start, end) else {
        return Err(DataFusionError::Internal(format!(
            "negative offset in a {} array",
            data.data_type()
        )));
    };
    let values = data.child_data()[0].slice(start, end - start);
    Ok((rows + 1) * offset_width + nulls + array_spilled_size(&values)?)
}

/// The bytes of the view column `array` once written ([`compact_view_column`]).
fn view_spilled_size<T: ByteViewType>(array: &GenericByteViewArray<T>) -> usize {
    let nulls = array.nulls().map_or(0, |_| array.len().div_ceil(8));
    let values = match distinct_buffer_bytes(array) {
        0 => 0,
        held => held.min(array.total_buffer_bytes_used()),
    };
    array.len() * size_of::<u128>() + nulls + values
}

/// `batch` with each view column holding no more string bytes than its rows
/// reference.
///
/// IPC writes every data buffer of a view array whole, however few rows a slice
/// has, so cutting a batch would not make its pieces smaller. DataFusion's spill
/// writer compacts such a column too, but not below 10 KiB, and the pieces of a
/// batch with several small buffers would each write all of them.
fn compact_views(batch: &RecordBatch) -> Result<Cow<'_, RecordBatch>> {
    let mut columns = Cow::Borrowed(batch.columns());
    for (index, column) in batch.columns().iter().enumerate() {
        let compacted = match column.data_type() {
            DataType::Utf8View => compact_view_column(column.as_string_view()),
            DataType::BinaryView => compact_view_column(column.as_binary_view()),
            _ => None,
        };
        if let Some(compacted) = compacted {
            columns.to_mut()[index] = compacted;
        }
    }
    Ok(match columns {
        Cow::Borrowed(_) => Cow::Borrowed(batch),
        Cow::Owned(columns) => {
            Cow::Owned(RecordBatch::try_new(batch.schema(), columns)?)
        }
    })
}

/// A copy of `array` over the bytes its rows reference, if that is smaller than
/// its buffers. Rows that share bytes, as those of a dictionary-encoded column
/// do, can reference more than the buffers hold.
fn compact_view_column<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
) -> Option<ArrayRef> {
    let held = distinct_buffer_bytes(array);
    (held > 0 && array.total_buffer_bytes_used() < held)
        .then(|| Arc::new(array.gc()) as ArrayRef)
}

/// The bytes of the data buffers of `array`, each counted once, as DataFusion's
/// spill writer writes them.
fn distinct_buffer_bytes<T: ByteViewType>(array: &GenericByteViewArray<T>) -> usize {
    let buffers = array.data_buffers();
    let mut distinct = HashSet::with_capacity(buffers.len());
    buffers
        .iter()
        .filter(|buffer| distinct.insert((buffer.as_ptr(), buffer.len())))
        .map(|buffer| buffer.len())
        .sum()
}
