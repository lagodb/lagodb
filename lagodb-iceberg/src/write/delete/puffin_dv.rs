//! Iceberg v3 Puffin deletion-vector file writer coordination.

use std::collections::{BTreeSet, HashMap};

use iceberg_lite::io::FileIO;
use iceberg_lite::overlay::DeleteFileIdentity;
use iceberg_lite::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg_lite::spec::{DataFileFormat, Struct, TableMetadata};
use iceberg_lite::writer::base_writer::deletion_vector_writer::{
    DeletionVectorFileWriter, ExistingPositionDeleteFile, ReferencedDataFile,
};
use iceberg_lite::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator, FileNameGenerator,
    LocationGenerator,
};
use uuid::Uuid;

use super::WrittenDeleteFile;
use crate::error::{IcebergError, IcebergResult};
use crate::write::MutationTaskInventory;
use crate::write::tuple::BorrowedDeletePositions;

struct DvTargetFile {
    target: ReferencedDataFile,
    existing_deletes: Vec<FileScanTaskDeleteFile>,
}

impl DvTargetFile {
    fn from_tasks<'a>(
        path: &str,
        mut tasks: impl Iterator<Item = &'a FileScanTask>,
    ) -> IcebergResult<Self> {
        let first =
            tasks
                .next()
                .ok_or_else(|| IcebergError::MutationTaskNotFound {
                    path: path.to_owned(),
                })?;
        Self::validate_partition_spec(first)?;
        let empty_partition = Struct::empty();
        let expected_partition = first.partition.as_ref().unwrap_or(&empty_partition);
        let expected_spec_id = first.partition_spec_id;

        let mut target_file = Self {
            target: ReferencedDataFile::new(
                first.data_file_path.clone(),
                expected_partition.clone(),
                expected_spec_id,
            ),
            existing_deletes: Vec::new(),
        };
        target_file.merge_delete_files(first);

        for task in tasks {
            Self::validate_partition_spec(task)?;
            let task_partition = task.partition.as_ref().unwrap_or(&empty_partition);
            if task.partition_spec_id != expected_spec_id
                || task_partition != expected_partition
            {
                return Err(IcebergError::InvariantViolated(
                    "Iceberg scan planned conflicting metadata for one data file",
                ));
            }
            target_file.merge_delete_files(task);
        }
        Ok(target_file)
    }

    fn merge_delete_files(&mut self, task: &FileScanTask) {
        for delete_file in &task.deletes {
            if !delete_file.is_position_delete() {
                continue;
            }

            match delete_file.referenced_data_file_path() {
                Some(target) if target == self.target.file_path() => {
                    self.push_existing_delete(delete_file.clone());
                }
                Some(_) => {}
                None => {
                    self.push_existing_delete(delete_file.clone());
                }
            }
        }
    }

    fn push_existing_delete(&mut self, delete_file: FileScanTaskDeleteFile) {
        if !self.existing_deletes.contains(&delete_file) {
            self.existing_deletes.push(delete_file);
        }
    }

    fn validate_partition_spec(task: &FileScanTask) -> IcebergResult<()> {
        if let Some(partition_spec) = task.partition_spec.as_ref()
            && partition_spec.spec_id() != task.partition_spec_id
        {
            return Err(IcebergError::InvariantViolated(
                "Iceberg scan task partition spec id does not match its partition spec",
            ));
        }
        Ok(())
    }
}

pub(super) struct PuffinDvWriter {
    file_io: FileIO,
    location_generator: DefaultLocationGenerator,
}

impl PuffinDvWriter {
    pub(super) fn new(
        file_io: &FileIO,
        table_metadata: &TableMetadata,
    ) -> IcebergResult<Self> {
        Ok(Self {
            file_io: file_io.clone(),
            location_generator: DefaultLocationGenerator::new(table_metadata)?,
        })
    }

    pub(super) fn write_files(
        &self,
        deletes: &BorrowedDeletePositions<'_>,
        task_inventory: &MutationTaskInventory,
    ) -> IcebergResult<Vec<WrittenDeleteFile>> {
        let file_name_generator = DefaultFileNameGenerator::new(
            format!("delete-{}", Uuid::now_v7()),
            None,
            DataFileFormat::Puffin,
        );
        let output_path = self
            .location_generator
            .generate_location(None, &file_name_generator.generate_file_name());
        let mut writer =
            DeletionVectorFileWriter::new(self.file_io.clone(), output_path);
        let mut removed_delete_files_by_target: HashMap<
            String,
            BTreeSet<DeleteFileIdentity>,
        > = HashMap::new();

        for entry in deletes.iter() {
            let (referenced_data_file, positions) = entry?;
            let tasks = task_inventory.tasks_for_path(referenced_data_file)?;
            let target_file = DvTargetFile::from_tasks(referenced_data_file, tasks)?;
            let target = target_file.target;

            let removed_delete_files = removed_delete_files_by_target
                .entry(target.file_path().to_owned())
                .or_default();
            for existing_delete_file in &target_file.existing_deletes {
                let existing = ExistingPositionDeleteFile::new(
                    existing_delete_file.file_path(),
                    existing_delete_file.file_size_in_bytes(),
                    existing_delete_file.file_format(),
                    existing_delete_file.referenced_data_file_path(),
                    existing_delete_file.content_offset(),
                    existing_delete_file.content_size_in_bytes(),
                    existing_delete_file.record_count(),
                )
                .with_key_metadata(existing_delete_file.key_metadata());
                let merge = writer.merge_existing_position_delete_file(
                    target.clone(),
                    &existing,
                    &self.file_io,
                )?;
                if merge.can_remove()
                    && existing_delete_file.can_remove_after_dv_rewrite()
                {
                    removed_delete_files.insert(DeleteFileIdentity::new(
                        existing_delete_file.file_path().to_owned(),
                        existing_delete_file.content_offset(),
                        existing_delete_file.content_size_in_bytes(),
                    ));
                }
            }

            writer.delete_all(target, positions.iter().map(u64::from))?;
        }

        let (delete_files, referenced_data_files) = writer.close()?.into_parts();
        Ok(delete_files
            .into_iter()
            .zip(referenced_data_files)
            .map(|(delete_file, referenced_data_file)| WrittenDeleteFile {
                delete_file,
                removed_delete_files: removed_delete_files_by_target
                    .remove(&referenced_data_file)
                    .unwrap_or_default()
                    .into_iter()
                    .collect(),
                referenced_data_files: vec![referenced_data_file],
            })
            .collect())
    }
}
