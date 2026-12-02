//! Binary Iceberg task inventory shared across parallel participants.
//!
//! Scan-level metadata (schema, projected field IDs, bound predicate, and
//! deduplicated partition specs) is encoded once in the DSM-backed byte image,
//! file-level data is stored once per file, byte ranges are fixed-size records,
//! and groups contain only range identifiers. Decoding an inventory retains an
//! immutable view over DSM; file records become owned `FileScanTask`s only when
//! a participant reads a group.

mod decode;
mod encode;
mod metadata;

use std::collections::HashMap;
use std::sync::Arc;

use bincode::Options;
use iceberg_lite::expr::BoundPredicate;
use iceberg_lite::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg_lite::spec::{
    DataFileFormat, Literal, NameMapping, PartitionSpec, PrimitiveLiteral,
    SchemaRef as IcebergSchemaRef, Struct, StructType,
};
use serde::{Deserialize, Serialize};

use super::grouping::{GroupedTaskRanges, TaskRange};
use crate::scan::ScanError;
pub(super) use decode::DecodedTaskInventory;
use encode::FlatPayloadEncoder;
use metadata::TaskInventoryMetadataCodec;

pub(super) struct TaskInventoryPayload;

pub(super) struct PayloadCodec;

impl PayloadCodec {
    pub(super) fn options() -> impl Options {
        bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .reject_trailing_bytes()
    }
}

#[derive(PartialEq, Serialize, Deserialize)]
struct TaskFileRecord {
    partition_spec_index: Option<u32>,
    file_size_in_bytes: u64,
    first_row_id: Option<u64>,
    data_sequence_number: Option<i64>,
    data_file_path: String,
    data_file_format: DataFileFormat,
    partition_spec_id: i32,
    key_metadata: Option<Box<[u8]>>,
    deletes: Vec<FileScanTaskDeleteFile>,
    partition: Option<Vec<Option<TaskPartitionValue>>>,
}

// Iceberg metadata uses self-describing serde representations such as
// `flatten`, `untagged`, and `deserialize_any`; see `TaskInventoryMetadataCodec`.
// Always encoded once, even when `tasks` is empty, so workers can validate the
// leader's projected field contract.
#[derive(Serialize, Deserialize)]
struct TaskInventoryMetadata {
    schema: IcebergSchemaRef,
    project_field_ids: Vec<i32>,
    predicate: Option<BoundPredicate>,
    unified_partition_type: Option<Arc<StructType>>,
    name_mapping: Option<Arc<NameMapping>>,
    case_sensitive: bool,
    partition_specs: Vec<Arc<PartitionSpec>>,
}

impl TaskInventoryMetadata {
    fn new(
        schema: &IcebergSchemaRef,
        project_field_ids: &[i32],
        tasks: &[FileScanTask],
    ) -> Self {
        if let Some(first) = tasks.first() {
            debug_assert!(Arc::ptr_eq(schema, &first.schema));
            debug_assert_eq!(project_field_ids, first.project_field_ids.as_slice());
            Self {
                schema: Arc::clone(schema),
                project_field_ids: project_field_ids.to_vec(),
                predicate: first.predicate.clone(),
                unified_partition_type: first
                    .unified_partition_type
                    .as_ref()
                    .map(Arc::clone),
                name_mapping: first.name_mapping.as_ref().map(Arc::clone),
                case_sensitive: first.case_sensitive,
                partition_specs: Vec::new(),
            }
        } else {
            Self {
                schema: Arc::clone(schema),
                project_field_ids: project_field_ids.to_vec(),
                predicate: None,
                unified_partition_type: None,
                name_mapping: None,
                case_sensitive: true,
                partition_specs: Vec::new(),
            }
        }
    }

    fn intern_partition_spec(
        &mut self,
        spec: Option<&Arc<PartitionSpec>>,
    ) -> Result<Option<u32>, ScanError> {
        let Some(spec) = spec else {
            return Ok(None);
        };
        if let Some(index) = self.partition_specs.iter().position(|existing| {
            Arc::ptr_eq(existing, spec)
                || (existing.spec_id() == spec.spec_id()
                    && existing.as_ref() == spec.as_ref())
        }) {
            return Ok(Some(index as u32));
        }
        let index = u32::try_from(self.partition_specs.len()).map_err(|_| {
            ScanError::worker_payload("Iceberg partition-spec inventory exceeds u32")
        })?;
        self.partition_specs.push(Arc::clone(spec));
        Ok(Some(index))
    }
}

impl TaskInventoryPayload {
    pub(super) fn encode(
        prefix: &[u8],
        schema: &IcebergSchemaRef,
        project_field_ids: &[i32],
        tasks: &[FileScanTask],
        mut grouped: GroupedTaskRanges,
    ) -> Result<Box<[u8]>, ScanError> {
        let mut metadata =
            TaskInventoryMetadata::new(schema, project_field_ids, tasks);
        let mut files = Vec::<TaskFileRecord>::with_capacity(tasks.len());
        let mut file_ids = HashMap::<&str, u32>::with_capacity(tasks.len());
        let mut task_file_ids = Vec::with_capacity(tasks.len());
        for task in tasks {
            let partition_spec_index =
                metadata.intern_partition_spec(task.partition_spec.as_ref())?;
            let record = TaskFileRecord::encode(task, partition_spec_index)?;
            let file_id = match file_ids.get(task.data_file_path.as_str()) {
                Some(file_id) => {
                    if files[*file_id as usize] != record {
                        return Err(ScanError::worker_payload(format!(
                            "data file {} has inconsistent file-level task metadata",
                            task.data_file_path,
                        )));
                    }
                    *file_id
                }
                None => {
                    let file_id = u32::try_from(files.len()).map_err(|_| {
                        ScanError::worker_payload(
                            "Iceberg file inventory exceeds u32",
                        )
                    })?;
                    files.push(record);
                    file_ids.insert(task.data_file_path.as_str(), file_id);
                    file_id
                }
            };
            task_file_ids.push(file_id);
        }
        for range in grouped.ranges.iter_mut() {
            range.file_id = task_file_ids[range.file_id as usize];
        }
        FlatPayloadEncoder::encode(
            prefix,
            &metadata,
            &files,
            &grouped.ranges,
            &grouped.groups,
        )
    }

    pub(super) unsafe fn decode_shared(
        data: &[u8],
    ) -> Result<DecodedTaskInventory, ScanError> {
        unsafe { DecodedTaskInventory::decode_shared(data) }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
enum TaskPartitionValue {
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(u32),
    Double(u64),
    String(String),
    Binary(Vec<u8>),
    Int128(i128),
    UInt128(u128),
    AboveMax,
    BelowMin,
}

impl TaskPartitionValue {
    fn encode(value: &Literal) -> Result<Self, ScanError> {
        let Literal::Primitive(value) = value else {
            return Err(ScanError::worker_payload(
                "partition data contains a non-primitive value",
            ));
        };
        Ok(match value {
            PrimitiveLiteral::Boolean(value) => Self::Boolean(*value),
            PrimitiveLiteral::Int(value) => Self::Int(*value),
            PrimitiveLiteral::Long(value) => Self::Long(*value),
            PrimitiveLiteral::Float(value) => {
                Self::Float(value.into_inner().to_bits())
            }
            PrimitiveLiteral::Double(value) => {
                Self::Double(value.into_inner().to_bits())
            }
            PrimitiveLiteral::String(value) => Self::String(value.clone()),
            PrimitiveLiteral::Binary(value) => Self::Binary(value.clone()),
            PrimitiveLiteral::Int128(value) => Self::Int128(*value),
            PrimitiveLiteral::UInt128(value) => Self::UInt128(*value),
            PrimitiveLiteral::AboveMax => Self::AboveMax,
            PrimitiveLiteral::BelowMin => Self::BelowMin,
        })
    }

    fn into_literal(self) -> Literal {
        Literal::Primitive(match self {
            Self::Boolean(value) => PrimitiveLiteral::Boolean(value),
            Self::Int(value) => PrimitiveLiteral::Int(value),
            Self::Long(value) => PrimitiveLiteral::Long(value),
            Self::Float(bits) => PrimitiveLiteral::Float(f32::from_bits(bits).into()),
            Self::Double(bits) => {
                PrimitiveLiteral::Double(f64::from_bits(bits).into())
            }
            Self::String(value) => PrimitiveLiteral::String(value),
            Self::Binary(value) => PrimitiveLiteral::Binary(value),
            Self::Int128(value) => PrimitiveLiteral::Int128(value),
            Self::UInt128(value) => PrimitiveLiteral::UInt128(value),
            Self::AboveMax => PrimitiveLiteral::AboveMax,
            Self::BelowMin => PrimitiveLiteral::BelowMin,
        })
    }
}

impl TaskFileRecord {
    fn encode(
        task: &FileScanTask,
        partition_spec_index: Option<u32>,
    ) -> Result<Self, ScanError> {
        let partition = task
            .partition
            .as_ref()
            .map(|partition| {
                partition
                    .iter()
                    .map(|value| value.map(TaskPartitionValue::encode).transpose())
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?;
        Ok(Self {
            partition_spec_index,
            file_size_in_bytes: task.file_size_in_bytes,
            first_row_id: task.first_row_id,
            data_sequence_number: task.data_sequence_number,
            data_file_path: task.data_file_path.clone(),
            data_file_format: task.data_file_format,
            partition_spec_id: task.partition_spec_id,
            key_metadata: task.key_metadata.clone(),
            deletes: task.deletes.clone(),
            partition,
        })
    }

    fn into_task(
        self,
        range: TaskRange,
        metadata: &TaskInventoryMetadata,
    ) -> FileScanTask {
        FileScanTask {
            file_size_in_bytes: self.file_size_in_bytes,
            start: range.start,
            length: range.length,
            record_count: range.record_count,
            first_row_id: self.first_row_id,
            data_sequence_number: self.data_sequence_number,
            data_file_path: self.data_file_path,
            data_file_format: self.data_file_format,
            partition_spec_id: self.partition_spec_id,
            schema: Arc::clone(&metadata.schema),
            project_field_ids: metadata.project_field_ids.clone(),
            predicate: metadata.predicate.clone(),
            deletes: self.deletes,
            partition: self.partition.map(|values| {
                values
                    .into_iter()
                    .map(|value| value.map(TaskPartitionValue::into_literal))
                    .collect::<Struct>()
            }),
            partition_spec: self
                .partition_spec_index
                .map(|index| Arc::clone(&metadata.partition_specs[index as usize])),
            unified_partition_type: metadata
                .unified_partition_type
                .as_ref()
                .map(Arc::clone),
            // Sort metadata is not consumed by the reader. Keep it out of DSM
            // until execution has semantics that require it.
            sort_order_id: None,
            sort_order: None,
            name_mapping: metadata.name_mapping.as_ref().map(Arc::clone),
            case_sensitive: metadata.case_sensitive,
            key_metadata: self.key_metadata,
        }
    }
}
