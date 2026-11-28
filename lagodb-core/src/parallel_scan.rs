//! Native PostgreSQL parallel-scan coordination.
//!
//! The framework owns only the DSM header, immutable provider payload, and an
//! atomic group counter. Providers retain responsibility for payload semantics
//! and for opening a cursor for each claimed group.

use core::ffi::c_void;
use core::mem::{align_of, size_of};
use core::num::{NonZeroU64, NonZeroUsize};
use core::ptr::NonNull;
use core::slice;
use std::collections::VecDeque;

use pgrx::pg_sys;
use thiserror::Error;

use crate::diag::SqlStateError;

#[derive(Debug, Error)]
pub enum ParallelScanError {
    #[error("parallel scan work count must be greater than zero")]
    EmptyWork,
    #[error("parallel scan payload must not be empty")]
    EmptyPayload,
    #[error("parallel scan DSM size overflows PostgreSQL Size")]
    SizeOverflow,
    #[error("parallel scan coordinator is not attached to its DSM coordinate")]
    NotAttached,
    #[error("parallel scan payload was not prepared before DSM estimation")]
    NotPrepared,
}

impl SqlStateError for ParallelScanError {
    fn sql_error_code(&self) -> pgrx::prelude::PgSqlErrorCode {
        pgrx::prelude::PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
    }
}

/// Immutable provider bytes and the number of independently claimable groups.
pub struct PreparedParallelScan {
    bytes: Box<[u8]>,
    work_count: u32,
}

impl PreparedParallelScan {
    pub fn new(bytes: Box<[u8]>, work_count: u32) -> Result<Self, ParallelScanError> {
        if bytes.is_empty() {
            return Err(ParallelScanError::EmptyPayload);
        }
        if work_count == 0 {
            return Err(ParallelScanError::EmptyWork);
        }
        Ok(Self { bytes, work_count })
    }
}

#[repr(C)]
struct SharedHeader {
    work_count: u32,
    payload_len: usize,
    next_work: pg_sys::pg_atomic_uint32,
}

/// Backend-local owner for one provider's native parallel scan attachment.
#[derive(Default)]
pub struct ParallelScanCoordinator {
    prepared: Option<PreparedParallelScan>,
    shared: Option<NonNull<SharedHeader>>,
}

impl ParallelScanCoordinator {
    pub fn prepare(&mut self, prepared: PreparedParallelScan) {
        self.prepared = Some(prepared);
        self.shared = None;
    }

    pub fn estimate(&self) -> Result<pg_sys::Size, ParallelScanError> {
        let prepared = self
            .prepared
            .as_ref()
            .ok_or(ParallelScanError::NotPrepared)?;
        payload_offset()
            .checked_add(prepared.bytes.len())
            .ok_or(ParallelScanError::SizeOverflow)
    }

    /// Populate the leader's provider-specific coordinate and attach locally.
    ///
    /// # Safety
    ///
    /// `coordinate` must be the `shm_toc_allocate` result PostgreSQL passes to
    /// `InitializeDSM*Scan`, sized by [`Self::estimate`].
    pub unsafe fn initialize(
        &mut self,
        coordinate: *mut c_void,
    ) -> Result<(), ParallelScanError> {
        // SAFETY: `shm_toc_allocate` raises ERROR instead of returning NULL.
        let shared =
            unsafe { NonNull::new_unchecked(coordinate.cast::<SharedHeader>()) };
        let prepared = self.prepared.take().ok_or(ParallelScanError::NotPrepared)?;
        let header = shared.as_ptr();
        unsafe {
            header.write(SharedHeader {
                work_count: prepared.work_count,
                payload_len: prepared.bytes.len(),
                next_work: pg_sys::pg_atomic_uint32::default(),
            });
            pg_sys::pg_atomic_init_u32(
                core::ptr::addr_of_mut!((*header).next_work),
                0,
            );
            core::ptr::copy_nonoverlapping(
                prepared.bytes.as_ptr(),
                coordinate.cast::<u8>().add(payload_offset()),
                prepared.bytes.len(),
            );
        }
        self.shared = Some(shared);
        Ok(())
    }

    /// Attach this backend to a coordinate populated by the leader.
    ///
    /// # Safety
    ///
    /// `coordinate` must be the `shm_toc_lookup` result PostgreSQL passes to
    /// `InitializeWorker*Scan` or `ReInitializeDSM*Scan` for a coordinate the
    /// leader populated with [`Self::initialize`], and must remain live DSM
    /// storage until this coordinator is detached or dropped.
    pub unsafe fn attach(&mut self, coordinate: *mut c_void) {
        // SAFETY: `shm_toc_lookup(..., false)` raises ERROR instead of
        // returning NULL.
        let shared =
            unsafe { NonNull::new_unchecked(coordinate.cast::<SharedHeader>()) };
        self.prepared = None;
        self.shared = Some(shared);
    }

    pub fn payload(&self) -> Result<&[u8], ParallelScanError> {
        let shared = self.shared.ok_or(ParallelScanError::NotAttached)?;
        let header = unsafe { shared.as_ref() };
        let data = unsafe { shared.as_ptr().cast::<u8>().add(payload_offset()) };
        Ok(unsafe { slice::from_raw_parts(data, header.payload_len) })
    }

    /// Claim one group. The atomic operation runs once per group, not per row.
    pub fn claim(&self) -> Result<Option<u32>, ParallelScanError> {
        let shared = self.shared.ok_or(ParallelScanError::NotAttached)?;
        let header = shared.as_ptr();
        let work_id = unsafe {
            pg_sys::pg_atomic_fetch_add_u32(
                core::ptr::addr_of_mut!((*header).next_work),
                1,
            )
        };
        Ok((work_id < unsafe { (*header).work_count }).then_some(work_id))
    }

    /// Reset only shared claim state; the immutable payload remains in place.
    pub fn reinitialize(&self) -> Result<(), ParallelScanError> {
        let shared = self.shared.ok_or(ParallelScanError::NotAttached)?;
        unsafe {
            pg_sys::pg_atomic_write_u32(
                core::ptr::addr_of_mut!((*shared.as_ptr()).next_work),
                0,
            );
        }
        Ok(())
    }

    pub fn detach(&mut self) {
        self.shared = None;
        self.prepared = None;
    }
}

const fn payload_offset() -> usize {
    let alignment = align_of::<SharedHeader>();
    (size_of::<SharedHeader>() + alignment - 1) & !(alignment - 1)
}

/// First-fit packing over the most recent `lookback` open bins.
///
/// Providers choose their own work items (file ranges, row-group spans) and
/// weights; this packer groups item identifiers into parallel work units. When
/// a new bin exceeds the lookback window, the heaviest open bin is emitted.
pub struct WeightedBinPacker {
    target_weight: u64,
    lookback: usize,
    open: VecDeque<WeightedBin>,
    closed: Vec<Box<[u32]>>,
}

#[derive(Default)]
struct WeightedBin {
    weight: u64,
    items: Vec<u32>,
}

impl WeightedBin {
    fn push(&mut self, item: u32, weight: u64) {
        self.weight = self.weight.saturating_add(weight);
        self.items.push(item);
    }
}

impl WeightedBinPacker {
    pub fn new(target_weight: NonZeroU64, lookback: NonZeroUsize) -> Self {
        Self {
            target_weight: target_weight.get(),
            lookback: lookback.get(),
            open: VecDeque::new(),
            closed: Vec::new(),
        }
    }

    pub fn push(&mut self, item: u32, weight: u64) {
        if let Some(bin) = self
            .open
            .iter_mut()
            .find(|bin| bin.weight.saturating_add(weight) <= self.target_weight)
        {
            bin.push(item, weight);
            return;
        }
        let mut bin = WeightedBin::default();
        bin.push(item, weight);
        self.open.push_back(bin);
        if self.open.len() > self.lookback {
            let heaviest = self
                .open
                .iter()
                .enumerate()
                .fold(None, |heaviest, (index, bin)| match heaviest {
                    Some((_, weight)) if weight >= bin.weight => heaviest,
                    _ => Some((index, bin.weight)),
                })
                .map(|(index, _)| index)
                .expect("a bin was added immediately above");
            let bin = self
                .open
                .remove(heaviest)
                .expect("heaviest bin index came from this deque");
            self.closed.push(bin.items.into_boxed_slice());
        }
    }

    /// All bins in emission order; empty when no item was pushed.
    pub fn finish(mut self) -> Vec<Box<[u32]>> {
        self.closed.extend(
            self.open
                .into_iter()
                .map(|bin| bin.items.into_boxed_slice()),
        );
        self.closed
    }
}
