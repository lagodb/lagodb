//! Immutable command-owned staged writes within one ordered data epoch.

use std::cell::OnceCell;
use std::rc::Rc;
use std::sync::Arc;

use iceberg_lite::overlay::SnapshotDelta;
use iceberg_lite::spec::DataFile;
use iceberg_lite::transaction::RowDeltaValidation;
use pgrx::pg_sys;

use crate::error::IcebergResult;
use crate::write::delete::WrittenDeleteFile;

/// Complete finalized output of one relation-local write session. The CID
/// belongs to the executor/COPY command, not to the later time at which files
/// are published.
#[derive(Debug)]
pub(crate) struct StagedWrite {
    write_command_id: pg_sys::CommandId,
    delta: Arc<SnapshotDelta>,
    validation: Option<RowDeltaValidation>,
}

impl StagedWrite {
    pub(in crate::write) fn new(
        write_command_id: pg_sys::CommandId,
        data_files: Vec<DataFile>,
        delete_files: Vec<WrittenDeleteFile>,
        validation: Option<RowDeltaValidation>,
    ) -> IcebergResult<Self> {
        let mut delta = SnapshotDelta::new();
        for file in data_files {
            delta.add_data_file(file)?;
        }
        for output in delete_files {
            for identity in output.removed_delete_files {
                delta.remove_delete_file(identity)?;
            }
            delta.add_position_delete_file(
                output.delete_file,
                output.referenced_data_files,
            )?;
        }
        Ok(Self {
            write_command_id,
            delta: Arc::new(delta),
            validation,
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.delta.is_empty() && self.validation.is_none()
    }
}

/// Completion order is significant, but CIDs need not be ordered: a nested
/// command can finish before its outer command. Savepoints mark write counts;
/// readers select writes by CID without changing their completion order.
#[derive(Debug, Clone, Default)]
pub(super) struct DataEpoch {
    writes: Vec<Rc<StagedWrite>>,
    combined: OnceCell<Arc<SnapshotDelta>>,
}

impl DataEpoch {
    pub(super) fn push(&mut self, write: StagedWrite) {
        self.combined.take();
        self.writes.push(Rc::new(write));
    }

    pub(super) fn mark(&self) -> usize {
        self.writes.len()
    }

    pub(super) fn rewind_to(&mut self, len: usize) {
        self.combined.take();
        self.writes.truncate(len);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    pub(super) fn validations(&self) -> Vec<RowDeltaValidation> {
        self.writes
            .iter()
            .filter_map(|write| write.validation.clone())
            .collect()
    }

    pub(super) fn max_write_command_id(&self) -> Option<pg_sys::CommandId> {
        self.writes.iter().map(|write| write.write_command_id).max()
    }

    pub(super) fn delta(&self) -> IcebergResult<&Arc<SnapshotDelta>> {
        if let Some(delta) = self.combined.get() {
            return Ok(delta);
        }
        let delta = if let [write] = self.writes.as_slice() {
            Arc::clone(&write.delta)
        } else {
            let mut delta = SnapshotDelta::new();
            self.append_visible(&mut delta, None)?;
            Arc::new(delta)
        };
        Ok(self.combined.get_or_init(|| delta))
    }

    pub(super) fn append_visible(
        &self,
        delta: &mut SnapshotDelta,
        read_command_id: Option<pg_sys::CommandId>,
    ) -> IcebergResult<()> {
        for write in &self.writes {
            if read_command_id.is_none_or(|cid| write.write_command_id < cid) {
                delta.append_delta(&write.delta)?;
            }
        }
        Ok(())
    }
}
