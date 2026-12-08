//! Iceberg delete-file accumulation and format-version writer dispatch.

mod position_delete;
mod puffin_dv;

use std::rc::Rc;

use iceberg_lite::io::FileIO;
use iceberg_lite::overlay::DeleteFileIdentity;
use iceberg_lite::spec::{DataFile, FormatVersion, TableMetadata};
use parquet::file::properties::WriterProperties;
use pgrx::pg_sys;

use self::position_delete::ParquetPositionDeleteWriter;
use self::puffin_dv::PuffinDvWriter;
use crate::error::{IcebergError, IcebergResult};
use crate::write::MutationTaskInventory;
use crate::write::tuple::{
    BorrowedDeletePositions, DataFileId, ModifyStateId, MutationClaim,
    RelationMutationRegistry,
};

pub(super) struct WrittenDeleteFile {
    pub(super) delete_file: DataFile,
    pub(super) referenced_data_files: Vec<String>,
    pub(super) removed_delete_files: Vec<DeleteFileIdentity>,
}

enum DeleteWriter {
    PositionDelete(Box<ParquetPositionDeleteWriter>),
    DeletionVector(Box<PuffinDvWriter>),
}

impl DeleteWriter {
    fn for_table(
        file_io: &FileIO,
        table_metadata: &TableMetadata,
        writer_properties: Option<WriterProperties>,
    ) -> IcebergResult<Self> {
        match table_metadata.format_version() {
            FormatVersion::V1 => Err(IcebergError::NotImplemented(
                "row deletes require Iceberg format v2 or later",
            )),
            FormatVersion::V2 => {
                let writer_properties = writer_properties.ok_or(
                    IcebergError::InvariantViolated(
                        "v2 position-delete writer requires Parquet writer properties",
                    ),
                )?;
                Ok(Self::PositionDelete(Box::new(
                    ParquetPositionDeleteWriter::new(
                        file_io,
                        table_metadata,
                        writer_properties,
                    )?,
                )))
            }
            FormatVersion::V3 => Ok(Self::DeletionVector(Box::new(
                PuffinDvWriter::new(file_io, table_metadata)?,
            ))),
        }
    }

    fn write_files(
        &self,
        deletes: &BorrowedDeletePositions<'_>,
        task_inventory: &MutationTaskInventory,
    ) -> IcebergResult<Vec<WrittenDeleteFile>> {
        match self {
            Self::PositionDelete(writer) => {
                writer.write_files(deletes, task_inventory)
            }
            Self::DeletionVector(writer) => {
                writer.write_files(deletes, task_inventory)
            }
        }
    }
}

pub(crate) struct DeleteSink {
    registry: RelationMutationRegistry,
    modify_state_id: ModifyStateId,
    touched_files: TouchedDataFiles,
    writer: DeleteWriter,
    task_inventory: Rc<MutationTaskInventory>,
}

impl DeleteSink {
    pub(crate) const fn requires_parquet_writer(
        format_version: FormatVersion,
    ) -> bool {
        matches!(format_version, FormatVersion::V2)
    }

    pub(crate) fn new(
        file_io: &FileIO,
        table_metadata: &TableMetadata,
        writer_properties: Option<WriterProperties>,
        registry: RelationMutationRegistry,
        command_id: pg_sys::CommandId,
        nest_level: i32,
        task_inventory: Rc<MutationTaskInventory>,
    ) -> IcebergResult<Self> {
        let writer =
            DeleteWriter::for_table(file_io, table_metadata, writer_properties)?;
        let modify_state_id = registry.begin_modify_state(command_id, nest_level)?;
        Ok(Self {
            registry,
            modify_state_id,
            touched_files: TouchedDataFiles::default(),
            writer,
            task_inventory,
        })
    }

    #[inline]
    pub(super) fn claim(
        &mut self,
        file_id: DataFileId,
        position: u32,
    ) -> IcebergResult<MutationClaim> {
        let (claim, first_in_file) =
            self.registry
                .claim(self.modify_state_id, file_id, position)?;
        if first_in_file {
            self.touched_files.add(file_id);
        }
        Ok(claim)
    }

    pub(super) fn finish(self) -> IcebergResult<Vec<WrittenDeleteFile>> {
        if self.touched_files.is_empty() {
            return Ok(Vec::new());
        }
        let borrowed = self
            .registry
            .borrow_positions(self.modify_state_id, self.touched_files.ids())?;
        self.writer.write_files(&borrowed, &self.task_inventory)
    }

    pub(super) fn clear(&mut self) {
        self.touched_files.clear();
    }
}

#[derive(Debug, Default)]
struct TouchedDataFiles {
    /// Data files touched by this ModifyState, in first-touch order. The
    /// registry owns the per-file `RoaringBitmap`s and performs the only
    /// per-row insertion; this list records each file ID once on first touch.
    files: Vec<DataFileId>,
}

impl TouchedDataFiles {
    fn add(&mut self, file_id: DataFileId) {
        debug_assert!(
            !self.files.contains(&file_id),
            "one ModifyState must record each touched file ID at most once"
        );
        self.files.push(file_id);
    }

    fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    fn ids(&self) -> &[DataFileId] {
        &self.files
    }

    fn clear(&mut self) {
        self.files.clear();
    }
}
