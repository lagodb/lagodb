use core::slice;
use std::mem::size_of;
use std::ptr::NonNull;

use bincode::Options;
use iceberg_lite::expr::BoundPredicate;
use iceberg_lite::scan::FileScanTask;
use iceberg_lite::spec::SchemaRef as IcebergSchemaRef;
use serde::de::DeserializeOwned;

use super::{
    PayloadCodec, TaskFileRecord, TaskInventoryMetadata, TaskInventoryMetadataCodec,
    TaskRange,
};
use crate::scan::ScanError;

// Fixed header field offsets, relative to the start of the inventory.
pub(super) const METADATA_DESCRIPTOR: usize = 0;
pub(super) const GROUP_COUNT: usize = 16;
pub(super) const FILES_DIRECTORY: usize = 24;
pub(super) const RANGES_DIRECTORY: usize = 32;
pub(super) const GROUPS_DIRECTORY: usize = 40;
pub(super) const HEADER_BYTES: usize = 48;
pub(super) const DESCRIPTOR_BYTES: usize = 16;
pub(super) const RANGE_BYTES: usize = 32;
const RECORD_COUNT_PRESENT: u32 = 1;
pub(super) const SPLIT: u32 = 2;

struct InventoryStorage {
    data: NonNull<u8>,
    len: usize,
}

// SAFETY: this view is created only for a DSM range whose owner remains
// attached until the task inventory is released, as required by the decode
// contract. The bytes are immutable after worker activation.
unsafe impl Send for InventoryStorage {}
// SAFETY: no method mutates the backing bytes, and all decoded values are owned.
unsafe impl Sync for InventoryStorage {}

impl InventoryStorage {
    fn as_slice(&self) -> &[u8] {
        // SAFETY: construction copies the pointer and length of a live slice,
        // and the owner lifecycle keeps that DSM range mapped and immutable
        // for `self`.
        unsafe { slice::from_raw_parts(self.data.as_ptr(), self.len) }
    }
}

#[derive(Clone, Copy)]
pub(super) struct PayloadLayout {
    group_count: usize,
    files_directory: usize,
    ranges: usize,
    groups_directory: usize,
}

impl PayloadLayout {
    pub(super) fn section_end(
        start: usize,
        count: usize,
        width: usize,
    ) -> Result<usize, ScanError> {
        count
            .checked_mul(width)
            .and_then(|bytes| start.checked_add(bytes))
            .ok_or_else(|| {
                ScanError::worker_payload(
                    "Iceberg worker inventory layout overflowed usize",
                )
            })
    }
}

pub(in crate::scan::parallel) struct DecodedTaskInventory {
    metadata: TaskInventoryMetadata,
    storage: InventoryStorage,
    layout: PayloadLayout,
}

impl DecodedTaskInventory {
    /// # Safety
    ///
    /// `data` must remain mapped and immutable until this inventory is dropped.
    pub(super) unsafe fn decode_shared(data: &[u8]) -> Result<Self, ScanError> {
        Self::decode_storage(InventoryStorage {
            data: NonNull::from(data).cast::<u8>(),
            len: data.len(),
        })
    }

    fn decode_storage(storage: InventoryStorage) -> Result<Self, ScanError> {
        let view = PayloadView::new(storage.as_slice());
        let layout = view.layout()?;
        let metadata = view.decode_metadata(view.metadata_descriptor()?)?;
        Ok(Self {
            metadata,
            storage,
            layout,
        })
    }

    pub(in crate::scan::parallel) fn schema(&self) -> &IcebergSchemaRef {
        &self.metadata.schema
    }

    pub(in crate::scan::parallel) fn project_field_ids(&self) -> &[i32] {
        &self.metadata.project_field_ids
    }

    pub(in crate::scan::parallel) const fn case_sensitive(&self) -> bool {
        self.metadata.case_sensitive
    }

    pub(in crate::scan::parallel) fn predicate(&self) -> Option<&BoundPredicate> {
        self.metadata.predicate.as_ref()
    }

    pub(in crate::scan::parallel) fn group_tasks(
        &self,
        work_id: u32,
    ) -> Result<Vec<FileScanTask>, ScanError> {
        let group_index = work_id as usize;
        if group_index >= self.layout.group_count {
            return Err(ScanError::worker_payload(format!(
                "work id {work_id} is outside {} groups",
                self.layout.group_count,
            )));
        }
        let view = PayloadView::new(self.storage.as_slice());
        let group = view.descriptor(self.layout.groups_directory, group_index)?;
        let range_ids = view.range_ids(group)?;
        let mut tasks = Vec::with_capacity(range_ids.len());
        for range_id in range_ids {
            let range = view.range(self.layout, range_id as usize)?;
            let file: TaskFileRecord = view.decode_binary(
                view.descriptor(self.layout.files_directory, range.file_id as usize)?,
            )?;
            tasks.push(file.into_task(range, &self.metadata));
        }
        Ok(tasks)
    }
}

struct PayloadView<'a> {
    bytes: &'a [u8],
}

impl<'a> PayloadView<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    fn layout(&self) -> Result<PayloadLayout, ScanError> {
        Ok(PayloadLayout {
            group_count: self.count(GROUP_COUNT)?,
            files_directory: self.offset(FILES_DIRECTORY)?,
            ranges: self.offset(RANGES_DIRECTORY)?,
            groups_directory: self.offset(GROUPS_DIRECTORY)?,
        })
    }

    fn metadata_descriptor(&self) -> Result<(usize, usize), ScanError> {
        self.descriptor(METADATA_DESCRIPTOR, 0)
    }

    fn descriptor(
        &self,
        directory: usize,
        index: usize,
    ) -> Result<(usize, usize), ScanError> {
        let offset = index
            .checked_mul(DESCRIPTOR_BYTES)
            .and_then(|offset| directory.checked_add(offset))
            .ok_or_else(|| {
                ScanError::worker_payload(
                    "Iceberg worker descriptor offset overflowed usize",
                )
            })?;
        Ok((self.offset(offset)?, self.offset(offset + 8)?))
    }

    fn range(
        &self,
        layout: PayloadLayout,
        index: usize,
    ) -> Result<TaskRange, ScanError> {
        let offset = layout.ranges + index * RANGE_BYTES;
        let flags = self.u32(offset + 4)?;
        Ok(TaskRange {
            file_id: self.u32(offset)?,
            start: self.u64(offset + 8)?,
            length: self.u64(offset + 16)?,
            record_count: (flags & RECORD_COUNT_PRESENT != 0)
                .then(|| self.u64(offset + 24))
                .transpose()?,
            split: flags & SPLIT != 0,
        })
    }

    fn range_ids(
        &self,
        descriptor: (usize, usize),
    ) -> Result<impl ExactSizeIterator<Item = u32> + 'a, ScanError> {
        let bytes = self.slice(descriptor)?;
        Ok(bytes
            .as_chunks::<{ size_of::<u32>() }>()
            .0
            .iter()
            .map(|&value| u32::from_le_bytes(value)))
    }

    fn decode_binary<T: DeserializeOwned>(
        &self,
        descriptor: (usize, usize),
    ) -> Result<T, ScanError> {
        PayloadCodec::options()
            .deserialize(self.slice(descriptor)?)
            .map_err(ScanError::from)
    }

    fn decode_metadata(
        &self,
        descriptor: (usize, usize),
    ) -> Result<TaskInventoryMetadata, ScanError> {
        TaskInventoryMetadataCodec::decode(self.slice(descriptor)?)
    }

    fn slice(&self, (offset, len): (usize, usize)) -> Result<&'a [u8], ScanError> {
        let end = offset.checked_add(len).ok_or_else(|| {
            ScanError::worker_payload("Iceberg worker blob extent overflowed usize")
        })?;
        self.bytes.get(offset..end).ok_or_else(|| {
            ScanError::worker_payload("Iceberg worker blob lies outside its payload")
        })
    }

    fn count(&self, offset: usize) -> Result<usize, ScanError> {
        Ok(self.u32(offset)? as usize)
    }

    fn offset(&self, offset: usize) -> Result<usize, ScanError> {
        usize::try_from(self.u64(offset)?).map_err(|_| {
            ScanError::worker_payload("Iceberg worker offset exceeds this platform")
        })
    }

    fn u32(&self, offset: usize) -> Result<u32, ScanError> {
        let bytes = self.bytes.get(offset..offset + 4).ok_or_else(|| {
            ScanError::worker_payload("Iceberg worker inventory is truncated")
        })?;
        Ok(u32::from_le_bytes(
            bytes.try_into().expect("four-byte slice"),
        ))
    }

    fn u64(&self, offset: usize) -> Result<u64, ScanError> {
        let bytes = self.bytes.get(offset..offset + 8).ok_or_else(|| {
            ScanError::worker_payload("Iceberg worker inventory is truncated")
        })?;
        Ok(u64::from_le_bytes(
            bytes.try_into().expect("eight-byte slice"),
        ))
    }
}
