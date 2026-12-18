//! Random-access adapter and synchronous push-decoder driver from connector
//! input files to Parquet's Arrow reader.

use std::collections::TryReserveError;
use std::error::Error as StdError;
use std::fmt::{self, Display, Formatter};
use std::io::{self, BufReader, Read};
use std::ops::Range;
use std::rc::Rc;

use arrow_array::RecordBatch;
use arrow_schema::ArrowError;
use bytes::Bytes;
use lagodb_core::diag::PgReportError;
use lagodb_storage::StorageError;
use parquet::DecodeResult;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::reader::{ChunkReader, Length};

use crate::error::ConnectorError;
use crate::storage::{InputFile, ReadProgress};

/// Gap threshold below which nearby byte ranges requested by `ParquetPushDecoder`
/// are coalesced into one storage read (matching upstream `object_store` and
/// `iceberg-lite`).
const DEFAULT_RANGE_COALESCE_BYTES: u64 = 1024 * 1024;

#[derive(Clone)]
pub(crate) struct ParquetObjectReader {
    file: Rc<InputFile>,
    progress: Option<ReadProgress>,
}

// SAFETY: The connector only constructs, uses, and drops this adapter on the
// PostgreSQL backend thread. `ArrowReaderMetadata::load` uses `ChunkReader`
// synchronously on this thread, and `ParquetPushReader` drives all row-group
// reads synchronously on this thread. The underlying `InputFile` intentionally
// remains !Send and !Sync; these impls are confined to this crate-private
// PostgreSQL adapter boundary.
unsafe impl Send for ParquetObjectReader {}
unsafe impl Sync for ParquetObjectReader {}

impl ParquetObjectReader {
    pub(crate) fn new(file: InputFile) -> Self {
        Self {
            file: Rc::new(file),
            progress: None,
        }
    }

    pub(crate) fn with_progress(file: InputFile) -> (Self, ReadProgress) {
        let mut reader = Self::new(file);
        let progress = ReadProgress::default();
        reader.progress = Some(progress.clone());
        (reader, progress)
    }

    /// Load Parquet Arrow metadata via [`ChunkReader`] and recover typed
    /// allocation failures by value at the metadata boundary.
    pub(crate) fn load_metadata(
        &self,
        options: ArrowReaderOptions,
    ) -> Result<ArrowReaderMetadata, ConnectorError> {
        ArrowReaderMetadata::load(self, options).map_err(|error| match error {
            ParquetError::External(inner) => match inner
                .downcast::<RangeReserveError>()
            {
                Ok(oom) => ConnectorError::out_of_memory(
                    oom.bytes,
                    "Parquet range read",
                    oom.source,
                ),
                Err(inner) => ConnectorError::Parquet(ParquetError::External(inner)),
            },
            other => ConnectorError::Parquet(other),
        })
    }

    /// Fetch the byte ranges requested by a [`ParquetPushDecoder`], coalescing
    /// nearby ranges into bulk storage reads and slicing zero-copy back to the
    /// exact ranges the decoder tracks.
    pub(crate) fn get_byte_ranges(
        &self,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>, ConnectorError> {
        let fetch_ranges = Self::merge_ranges(ranges, DEFAULT_RANGE_COALESCE_BYTES);
        let fetched = fetch_ranges
            .iter()
            .map(|range| self.read_range(range.clone()).map_err(ConnectorError::from))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(ranges
            .iter()
            .map(|range| {
                let idx =
                    fetch_ranges.partition_point(|v| v.start <= range.start) - 1;
                let fetch_range = &fetch_ranges[idx];
                let fetch_bytes = &fetched[idx];
                let start = (range.start - fetch_range.start) as usize;
                let end = (range.end - fetch_range.start) as usize;
                fetch_bytes.slice(start..end.min(fetch_bytes.len()))
            })
            .collect())
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes, RangeReadError> {
        if range.start > range.end || range.end > self.len() {
            return Err(RangeReadError::Parquet(ParquetError::EOF(format!(
                "requested range {}..{} exceeds object size {}",
                range.start,
                range.end,
                self.len()
            ))));
        }
        let len = usize::try_from(range.end - range.start).map_err(|_| {
            RangeReadError::Parquet(ParquetError::EOF(
                "requested Parquet range exceeds usize".to_owned(),
            ))
        })?;
        if len == 0 {
            return Ok(Bytes::new());
        }
        let mut data = Vec::new();
        data.try_reserve_exact(len)
            .map_err(|source| RangeReadError::OutOfMemory { bytes: len, source })?;
        // InputFile fills initialized caller-owned buffers directly for both
        // mediated and direct I/O paths.
        data.resize(len, 0);
        let mut position = range.start;
        let mut written = 0;
        while written < len {
            let remaining = len - written;
            let request_len = remaining.min(u32::MAX as usize);
            let read = self
                .file
                .read_at_into(position, &mut data[written..written + request_len])
                .map_err(RangeReadError::Storage)?;
            if read == 0 {
                return Err(RangeReadError::Parquet(ParquetError::EOF(format!(
                    "object ended while reading range {}..{}",
                    range.start, range.end
                ))));
            }
            if let Some(progress) = &self.progress {
                progress.record(read);
            }
            position += read as u64;
            written += read;
        }
        Ok(Bytes::from(data))
    }

    /// Merge overlapping or nearby byte ranges with gaps `<= coalesce` bytes
    /// into contiguous storage reads (adapted from `object_store::util::merge_ranges`).
    fn merge_ranges(ranges: &[Range<u64>], coalesce: u64) -> Vec<Range<u64>> {
        if ranges.is_empty() {
            return Vec::new();
        }

        let mut sorted = ranges.to_vec();
        sorted.sort_unstable_by_key(|range| range.start);

        let mut merged = Vec::with_capacity(sorted.len());
        let mut start_idx = 0;
        let mut end_idx = 1;

        while start_idx != sorted.len() {
            let mut range_end = sorted[start_idx].end;

            while end_idx != sorted.len()
                && sorted[end_idx]
                    .start
                    .checked_sub(range_end)
                    .is_none_or(|delta| delta <= coalesce)
            {
                range_end = range_end.max(sorted[end_idx].end);
                end_idx += 1;
            }

            merged.push(sorted[start_idx].start..range_end);
            start_idx = end_idx;
            end_idx += 1;
        }

        merged
    }
}

enum RangeReadError {
    Parquet(ParquetError),
    Storage(StorageError),
    OutOfMemory {
        bytes: usize,
        source: TryReserveError,
    },
}

impl From<RangeReadError> for ConnectorError {
    fn from(error: RangeReadError) -> Self {
        match error {
            RangeReadError::Parquet(err) => Self::Parquet(err),
            RangeReadError::Storage(err) => Self::Storage(err),
            RangeReadError::OutOfMemory { bytes, source } => {
                Self::out_of_memory(bytes, "Parquet range read", source)
            }
        }
    }
}

#[derive(Debug)]
struct RangeReserveError {
    bytes: usize,
    source: TryReserveError,
}

impl Display for RangeReserveError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "failed to reserve {} bytes for Parquet range read",
            self.bytes
        )
    }
}

impl StdError for RangeReserveError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.source)
    }
}

impl From<RangeReadError> for ParquetError {
    fn from(error: RangeReadError) -> Self {
        match error {
            RangeReadError::Parquet(err) => err,
            RangeReadError::Storage(err) => Self::External(Box::new(err)),
            RangeReadError::OutOfMemory { bytes, source } => {
                Self::External(Box::new(RangeReserveError { bytes, source }))
            }
        }
    }
}

impl Length for ParquetObjectReader {
    fn len(&self) -> u64 {
        self.file.size()
    }
}

impl ChunkReader for ParquetObjectReader {
    type T = BufReader<ParquetObjectRange>;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.len() {
            return Err(ParquetError::EOF(format!(
                "read offset {start} exceeds object size {}",
                self.len()
            )));
        }
        Ok(BufReader::new(ParquetObjectRange {
            file: Rc::clone(&self.file),
            position: start,
            progress: self.progress.clone(),
        }))
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let length_u64 = u64::try_from(length)?;
        let end = start.checked_add(length_u64).ok_or_else(|| {
            ParquetError::EOF("requested Parquet range overflows u64".to_owned())
        })?;
        self.read_range(start..end).map_err(ParquetError::from)
    }
}

pub(crate) struct ParquetObjectRange {
    file: Rc<InputFile>,
    position: u64,
    progress: Option<ReadProgress>,
}

impl Read for ParquetObjectRange {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let read = self
            .file
            .read_at_into(self.position, output)
            .map_err(io::Error::other)?;
        if let Some(progress) = &self.progress {
            progress.record(read);
        }
        self.position += read as u64;
        Ok(read)
    }
}

/// Synchronous batch reader driving parquet's [`ParquetPushDecoder`].
///
/// Unlike `ParquetRecordBatchReaderBuilder`, the push decoder evaluates
/// `RowFilter` predicates lazily one row group at a time, shares decoded
/// filter columns with the output projection via its predicate cache, parses
/// page headers directly from coalesced range buffers, and skips unread
/// payload pages when an OffsetIndex is loaded.
pub(crate) struct ParquetPushReader {
    decoder: ParquetPushDecoder,
    /// Released once decoding finishes or errors.
    file: Option<ParquetObjectReader>,
}

impl ParquetPushReader {
    pub(crate) fn try_new(
        builder: ParquetPushDecoderBuilder,
        file: ParquetObjectReader,
    ) -> Result<Self, ConnectorError> {
        let decoder = builder.build().map_err(Self::map_parquet_error)?;
        Ok(Self {
            decoder,
            file: Some(file),
        })
    }

    pub(crate) fn next_batch(
        &mut self,
    ) -> Result<Option<RecordBatch>, ConnectorError> {
        let Some(file) = &self.file else {
            return Ok(None);
        };
        loop {
            match self.decoder.try_decode().map_err(Self::map_parquet_error) {
                Ok(DecodeResult::NeedsData(ranges)) => {
                    let data = match file.get_byte_ranges(&ranges) {
                        Ok(data) => data,
                        Err(err) => {
                            self.file = None;
                            return Err(err);
                        }
                    };
                    if let Err(err) = self
                        .decoder
                        .push_ranges(ranges, data)
                        .map_err(Self::map_parquet_error)
                    {
                        self.file = None;
                        return Err(err);
                    }
                }
                Ok(DecodeResult::Data(batch)) => return Ok(Some(batch)),
                Ok(DecodeResult::Finished) => {
                    self.file = None;
                    return Ok(None);
                }
                Err(err) => {
                    self.file = None;
                    return Err(err);
                }
            }
        }
    }

    /// Unwrap a [`PgReportError`] raised by an early [`ScanRowFilter`] callback
    /// inside `ParquetPushDecoder` back into `ConnectorError::Postgres` by
    /// value, without cloning the report.
    fn map_parquet_error(error: ParquetError) -> ConnectorError {
        match error {
            ParquetError::External(inner) => match inner.downcast::<ArrowError>() {
                Ok(arrow) => match *arrow {
                    ArrowError::ExternalError(cause) => {
                        match cause.downcast::<PgReportError>() {
                            Ok(report) => ConnectorError::Postgres(*report),
                            Err(cause) => {
                                ConnectorError::Parquet(ParquetError::External(
                                    Box::new(ArrowError::ExternalError(cause)),
                                ))
                            }
                        }
                    }
                    arrow => ConnectorError::Parquet(ParquetError::External(
                        Box::new(arrow),
                    )),
                },
                Err(inner) => ConnectorError::Parquet(ParquetError::External(inner)),
            },
            other => ConnectorError::Parquet(other),
        }
    }
}
