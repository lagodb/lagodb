//! DataFusion spill files stored in PostgreSQL temporary files.
//!
//! Every operation runs on the backend thread: DataFusion writes from the
//! operator that overflowed, and reads from a task on the current-thread
//! runtime. PostgreSQL I/O is synchronous here, as it is for the executor's own
//! tuplestores, so these streams are always ready and never wait on a waker.
//! Interrupts are checked once per chunk because a merge phase can run for a
//! long time without polling a table scan.
//!
//! [`indexed`] stores LagoDB's own bucketed runs in the same files, and in
//! the named files of a parallel run's [`SharedFiles`].

mod indexed;

pub(in crate::datafusion) use indexed::{
    BucketChunks, BucketRun, BucketRunFormat, BucketRunWriter,
};

use std::ffi::CStr;
use std::io::{self, Write};
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use bytes::Bytes;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::disk_manager::DiskManagerBuilder;
use datafusion::execution::{SpillFile, SpillWriter, TempFileFactory};
use futures::Stream;
use lagodb_core::backend::{BackendProcess, PgTempFile};
use lagodb_core::diag::PgReportError;
use pgrx::pg_sys;

use super::error::QueryExecutionError;

/// Matches PostgreSQL's 32-block merge read-ahead (`MERGE_BUFFER_SIZE`).
pub(in crate::datafusion) const SPILL_CHUNK_BYTES: usize =
    32 * pg_sys::BLCKSZ as usize;

/// Creates DataFusion spill files through PostgreSQL's temporary-file layer.
pub(super) struct PgTempFileFactory;

impl PgTempFileFactory {
    /// Disk manager for one execution environment. `temp_file_limit` owns the
    /// size quota. Fan-in follows PostgreSQL's own sort, because an external
    /// merge holds one batch per input and an unbounded merge can outgrow a
    /// small `work_mem`.
    pub(super) fn disk_manager(work_mem_bytes: usize) -> DiskManagerBuilder {
        // SAFETY: a pure calculation over its argument.
        let fan_in = unsafe { pg_sys::tuplesort_merge_order(work_mem_bytes as i64) };
        DiskManagerBuilder::default()
            .with_temp_file_factory(Arc::new(Self))
            .with_max_spill_merge_fan_in(fan_in as usize)
    }
}

impl TempFileFactory for PgTempFileFactory {
    fn create_temp_file(&self, _description: &str) -> Result<Arc<dyn SpillFile>> {
        Ok(Arc::new(PgSpillFile(Arc::new(BackendTempFile::create()?))))
    }
}

/// The `SharedFileSet` of one parallel run, which every participant
/// initialized or attached (`SharedFileSetInit`, `SharedFileSetAttach`): a
/// named file one participant writes, another reads, and PostgreSQL deletes
/// every file when the last participant detaches from the run's DSM segment.
#[derive(Clone, Copy)]
pub(in crate::datafusion) struct SharedFiles(NonNull<pg_sys::SharedFileSet>);

// SAFETY: as for `BackendTempFile`, the set is only used on the backend
// thread of the participant that attached it.
unsafe impl Send for SharedFiles {}
// SAFETY: as above.
unsafe impl Sync for SharedFiles {}

impl SharedFiles {
    /// # Safety
    ///
    /// `set` must be a `SharedFileSet` this backend initialized or attached,
    /// live while any file of it is in use.
    pub(in crate::datafusion) const unsafe fn new(
        set: NonNull<pg_sys::SharedFileSet>,
    ) -> Self {
        Self(set)
    }
}

struct BackendTempFile {
    file: PgTempFile,
    written: AtomicU64,
}

// SAFETY: DataFusion's spill traits require Send + Sync, but LagoDB creates,
// polls and drops these values only on the backend's current-thread runtime.
// Tasks DataFusion spawns stay on that thread, and this path starts no blocking
// pool, so no PostgreSQL state is reached from another OS thread.
unsafe impl Send for BackendTempFile {}
// SAFETY: as above; shared references are only used on the backend thread.
unsafe impl Sync for BackendTempFile {}

impl BackendTempFile {
    fn create() -> Result<Self> {
        Self::check_interrupts()?;
        let file = PgTempFile::create().map_err(Self::external)?;
        Ok(Self {
            file,
            written: AtomicU64::new(0),
        })
    }

    /// Create `name` in `files`; closing it keeps it for the other
    /// participants.
    fn create_shared(files: SharedFiles, name: &CStr) -> Result<Self> {
        Self::check_interrupts()?;
        // SAFETY: `SharedFiles::new` holds the set live on this thread.
        let file = unsafe { PgTempFile::create_in_shared(files.0.as_ptr(), name) }
            .map_err(Self::external)?;
        Ok(Self {
            file,
            written: AtomicU64::new(0),
        })
    }

    /// Open `name` of `files`, which another participant wrote and closed
    /// with `bytes` bytes.
    fn open_shared(files: SharedFiles, name: &CStr, bytes: u64) -> Result<Self> {
        Self::check_interrupts()?;
        // SAFETY: as above.
        let file = unsafe { PgTempFile::open_in_shared(files.0.as_ptr(), name) }
            .map_err(Self::external)?
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "shared file {name:?} of a committed run is missing"
                ))
            })?;
        Ok(Self {
            file,
            written: AtomicU64::new(bytes),
        })
    }

    /// Bytes appended so far.
    fn written(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }

    /// Append at the end of the file. A spill file has one writer at a time.
    fn append(&self, bytes: &[u8]) -> Result<()> {
        Self::check_interrupts()?;
        let offset = self.written();
        self.file.write_at(bytes, offset).map_err(Self::external)?;
        self.written
            .store(offset + bytes.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Read the next chunk at `offset`, or `None` at the written end.
    fn read_chunk(&self, offset: u64) -> Result<Option<Bytes>> {
        Self::check_interrupts()?;
        // `with_capacity` may leave more than the requested capacity, so the
        // read is bounded by the chunk size rather than by the spare capacity.
        let mut chunk = Vec::with_capacity(SPILL_CHUNK_BYTES);
        let read = self
            .file
            .read_at_uninit(
                &mut chunk.spare_capacity_mut()[..SPILL_CHUNK_BYTES],
                offset,
            )
            .map_err(Self::external)?;
        if read == 0 {
            return Ok(None);
        }
        // SAFETY: the read initialized the first `read` bytes of the empty
        // vector's spare capacity, and `read <= SPILL_CHUNK_BYTES <= capacity`.
        unsafe { chunk.set_len(read) };
        Ok(Some(Bytes::from(chunk)))
    }

    /// Fill `buffer` from `offset`, which with its length lies within the
    /// written bytes.
    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> Result<()> {
        Self::fill_exact(buffer.len(), offset, |filled, at| {
            self.file.read_at(&mut buffer[filled..], at)
        })
    }

    /// [`Self::read_exact_at`] into storage that need not be initialized.
    /// `Ok` means all of `buffer` is initialized.
    fn read_exact_at_uninit(
        &self,
        buffer: &mut [MaybeUninit<u8>],
        offset: u64,
    ) -> Result<()> {
        Self::fill_exact(buffer.len(), offset, |filled, at| {
            self.file.read_at_uninit(&mut buffer[filled..], at)
        })
    }

    /// Repeat `read(filled, offset + filled)` until `len` bytes are read.
    fn fill_exact(
        len: usize,
        offset: u64,
        mut read: impl FnMut(usize, u64) -> Result<usize, PgReportError>,
    ) -> Result<()> {
        Self::check_interrupts()?;
        let mut filled = 0;
        while filled < len {
            let read =
                read(filled, offset + filled as u64).map_err(Self::external)?;
            if read == 0 {
                return Err(DataFusionError::Internal(
                    "spill file ended inside a written range".to_owned(),
                ));
            }
            filled += read;
        }
        Ok(())
    }

    /// Spill I/O can run on a spawned task, which must not unwind. A held
    /// interrupt cannot be serviced here at all, so it ends the stream instead,
    /// and the holder services it when its guard drops.
    fn check_interrupts() -> Result<()> {
        if !BackendProcess::interrupts_held() {
            return BackendProcess::check_interrupts().map_err(Self::external);
        }
        if BackendProcess::query_interrupt_pending() {
            return Err(QueryExecutionError::interrupted());
        }
        Ok(())
    }

    fn external(error: PgReportError) -> DataFusionError {
        DataFusionError::External(Box::new(error))
    }
}

struct PgSpillFile(Arc<BackendTempFile>);

impl SpillFile for PgSpillFile {
    fn size(&self) -> Option<u64> {
        Some(self.0.written())
    }

    fn read_stream(
        &self,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>> {
        Ok(Box::pin(PgSpillReader {
            file: Arc::clone(&self.0),
            offset: 0,
        }))
    }

    fn open_writer(&self) -> Result<Box<dyn SpillWriter>> {
        Ok(Box::new(PgSpillWriter {
            file: Arc::clone(&self.0),
            pending: Vec::with_capacity(SPILL_CHUNK_BYTES),
        }))
    }
}

/// One reader's position. Nested-loop replay reads a file more than once, and
/// a repartition reader follows its writer, so readers share nothing else.
struct PgSpillReader {
    file: Arc<BackendTempFile>,
    offset: u64,
}

impl Stream for PgSpillReader {
    type Item = Result<Bytes>;

    fn poll_next(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let chunk = this.file.read_chunk(this.offset).transpose();
        if let Some(Ok(bytes)) = &chunk {
            this.offset += bytes.len() as u64;
        }
        Poll::Ready(chunk)
    }
}

/// Arrow writes each IPC message as many small slices, so writes are gathered
/// here. `flush` must publish everything: a repartition reader starts on a batch
/// as soon as the writer has flushed it.
struct PgSpillWriter {
    file: Arc<BackendTempFile>,
    pending: Vec<u8>,
}

impl Write for PgSpillWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.pending.len() + bytes.len() > SPILL_CHUNK_BYTES {
            self.flush()?;
        }
        if bytes.len() >= SPILL_CHUNK_BYTES {
            self.file.append(bytes).map_err(io::Error::other)?;
        } else {
            self.pending.extend_from_slice(bytes);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.pending.is_empty() {
            self.file.append(&self.pending).map_err(io::Error::other)?;
            self.pending.clear();
        }
        Ok(())
    }
}

impl SpillWriter for PgSpillWriter {
    fn finish(&mut self) -> Result<()> {
        self.flush().map_err(DataFusionError::IoError)
    }
}
