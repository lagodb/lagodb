//! Query-offload worker source and `FileIO` reopen spec over shared task inventory.

use std::mem::size_of;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use bincode::Options;
use iceberg_lite::arrow::{ArrowReaderBuilder, StaticFilterExecutionMode};
use iceberg_lite::catalog::TableIdent;
use iceberg_lite::io::FileIO;
use lagodb_arrow::scan::WorkerStreamOptions;
use lagodb_core::expr::pushdown::PredicateTranslation;
use lagodb_core::handles::RelationGuard;
use lagodb_core::runtime_api::SourceWorkId;
use pgrx::pg_sys;
use serde::{Deserialize, Serialize};

use crate::foreign::{
    ForeignTableIdentity, PlanSourceIdentity, ResolvedForeignTableBinding,
};
use crate::managed::StorageContext;
use crate::predicate::IcebergRuntimePredicateTranslator;
use crate::scan::ScanError;
use crate::scan::parallel::{GroupedTaskRanges, TaskInventory};

use super::error::Error;
use super::row_filter::IcebergScanRowFilter;
use super::scan::PlannedTasks;
use super::stream::{TaskBatches, WorkerStream};

/// Little-endian length of the worker header that precedes the task inventory.
const HEADER_BYTES: usize = size_of::<u64>();

struct WorkerHeaderCodec;

impl WorkerHeaderCodec {
    fn options() -> impl Options {
        bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .reject_trailing_bytes()
    }
}

#[derive(Debug, Clone)]
pub(super) enum WorkerReopenSpec {
    Managed {
        relation_oid: pg_sys::Oid,
    },
    Foreign {
        relation_oid: pg_sys::Oid,
        effective_user_oid: pg_sys::Oid,
        identity: ForeignTableIdentity,
        generation: PlanSourceIdentity,
    },
}

#[derive(Serialize)]
struct EncodedWorkerHeader<'a> {
    reopen: EncodedWorkerReopen<'a>,
    schema: &'a SchemaRef,
}

#[derive(Deserialize)]
struct DecodedWorkerHeader {
    reopen: DecodedWorkerReopen,
    schema: SchemaRef,
}

#[derive(Serialize)]
enum EncodedWorkerReopen<'a> {
    Managed {
        relation_oid: u32,
    },
    Foreign {
        relation_oid: u32,
        effective_user_oid: u32,
        table: &'a TableIdent,
        definition_schema_id: Option<i32>,
        table_uuid: [u8; 16],
        schema_id: i32,
    },
}

#[derive(Deserialize)]
enum DecodedWorkerReopen {
    Managed {
        relation_oid: u32,
    },
    Foreign {
        relation_oid: u32,
        effective_user_oid: u32,
        table: TableIdent,
        definition_schema_id: Option<i32>,
        table_uuid: [u8; 16],
        schema_id: i32,
    },
}

impl WorkerReopenSpec {
    fn encode_prefix(&self, schema: &SchemaRef) -> Result<Vec<u8>, Error> {
        let reopen = match self {
            Self::Managed { relation_oid } => EncodedWorkerReopen::Managed {
                relation_oid: u32::from(*relation_oid),
            },
            Self::Foreign {
                relation_oid,
                effective_user_oid,
                identity,
                generation,
            } => {
                let (table_uuid, schema_id) = generation.parts();
                EncodedWorkerReopen::Foreign {
                    relation_oid: u32::from(*relation_oid),
                    effective_user_oid: u32::from(*effective_user_oid),
                    table: identity.table(),
                    definition_schema_id: identity.schema_id(),
                    table_uuid,
                    schema_id,
                }
            }
        };
        let payload = WorkerHeaderCodec::options()
            .serialize(&EncodedWorkerHeader { reopen, schema })?;
        let payload_len = u64::try_from(payload.len()).map_err(|_| {
            Error::Scan(ScanError::worker_payload(
                "query worker reopen spec exceeds u64",
            ))
        })?;
        let mut prefix = Vec::with_capacity(HEADER_BYTES + payload.len());
        prefix.extend_from_slice(&payload_len.to_le_bytes());
        prefix.extend_from_slice(&payload);
        Ok(prefix)
    }

    fn decode_prefix(data: &[u8]) -> Result<(Self, SchemaRef, &[u8]), Error> {
        let Some((header, _)) = data.split_first_chunk::<HEADER_BYTES>() else {
            return Err(Self::payload_error(
                "query worker payload header is truncated",
            ));
        };
        let encoded_len = u64::from_le_bytes(*header);
        let encoded_len = usize::try_from(encoded_len).map_err(|_| {
            Self::payload_error("query worker reopen spec exceeds this platform")
        })?;
        let inventory_offset =
            HEADER_BYTES.checked_add(encoded_len).ok_or_else(|| {
                Self::payload_error(
                    "query worker reopen spec length overflowed usize",
                )
            })?;
        let encoded = data.get(HEADER_BYTES..inventory_offset).ok_or_else(|| {
            Self::payload_error("query worker reopen spec is truncated")
        })?;
        let inventory = data.get(inventory_offset..).ok_or_else(|| {
            Self::payload_error("query worker task inventory is missing")
        })?;
        let decoded: DecodedWorkerHeader =
            WorkerHeaderCodec::options().deserialize(encoded)?;
        let reopen = match decoded.reopen {
            DecodedWorkerReopen::Managed { relation_oid } => Self::Managed {
                relation_oid: pg_sys::Oid::from(relation_oid),
            },
            DecodedWorkerReopen::Foreign {
                relation_oid,
                effective_user_oid,
                table,
                definition_schema_id,
                table_uuid,
                schema_id,
            } => Self::Foreign {
                relation_oid: pg_sys::Oid::from(relation_oid),
                effective_user_oid: pg_sys::Oid::from(effective_user_oid),
                identity: ForeignTableIdentity::new(table, definition_schema_id),
                generation: PlanSourceIdentity::from_parts(table_uuid, schema_id),
            },
        };
        Ok((reopen, decoded.schema, inventory))
    }

    fn file_io(&self) -> Result<FileIO, Error> {
        match self {
            Self::Managed { relation_oid } => {
                // Parallel workers join the leader's lock group in
                // `ParallelWorkerMain`, but query-offload workers do not run
                // `ExecGetRangeTableRelation`. Acquire this worker's local
                // `AccessShareLock` so `LockRelationOid` processes pending
                // invalidations and retains the lock until transaction end.
                let relation = RelationGuard::open_table_retain_lock(
                    *relation_oid,
                    pg_sys::AccessShareLock as pg_sys::LOCKMODE,
                )?;
                Ok(StorageContext::for_read(&relation.as_handle())?.into_file_io())
            }
            Self::Foreign {
                relation_oid,
                effective_user_oid,
                identity,
                generation,
            } => Ok(ResolvedForeignTableBinding::reopen_worker_file_io(
                *relation_oid,
                *effective_user_oid,
                identity,
                generation,
            )?),
        }
    }

    fn payload_error(message: &'static str) -> Error {
        Error::Scan(ScanError::worker_payload(message))
    }
}

pub(super) struct WorkerSource {
    file_io: FileIO,
    schema: SchemaRef,
    inventory: TaskInventory,
}

impl WorkerSource {
    pub(super) fn encode(
        reopen: &WorkerReopenSpec,
        planned: &PlannedTasks,
        grouped: GroupedTaskRanges,
    ) -> Result<Box<[u8]>, Error> {
        let prefix = reopen.encode_prefix(planned.schema())?;
        Ok(TaskInventory::encode_prefixed(
            &prefix,
            planned.read_schema(),
            planned.projected_field_ids(),
            planned.tasks(),
            grouped,
        )?)
    }

    /// # Safety
    ///
    /// `data` must remain mapped and immutable until this source is released.
    pub(super) unsafe fn decode_shared(data: &[u8]) -> Result<Self, Error> {
        let (reopen, schema, inventory) = WorkerReopenSpec::decode_prefix(data)?;
        let file_io = reopen.file_io()?;
        let inventory = unsafe { TaskInventory::decode_shared(inventory) }?;
        Ok(Self {
            file_io,
            schema,
            inventory,
        })
    }

    pub(super) fn open(
        &self,
        work_ids: &[SourceWorkId],
        batch_size: usize,
        mut options: WorkerStreamOptions,
    ) -> Result<WorkerStream, Error> {
        let evolving_predicate = options.take_evolving_predicate();
        let mut tasks = Vec::with_capacity(work_ids.len());
        for work_id in work_ids {
            tasks.extend(self.inventory.group_tasks(*work_id)?);
        }
        let projected_field_ids = self.inventory.project_field_ids();
        let fixed_predicate = options
            .take_runtime_predicate()
            .map(|runtime_predicate| {
                IcebergRuntimePredicateTranslator::new(
                    self.schema.as_ref(),
                    projected_field_ids,
                )
                .translate(&runtime_predicate)
                .map(PredicateTranslation::into_predicate)
            })
            .transpose()
            .map_err(ScanError::from)?
            .flatten();
        let external_row_filters = IcebergScanRowFilter::from_scan_filters(
            options.take_row_filters(),
            projected_field_ids,
        )?;
        let reader = ArrowReaderBuilder::new(self.file_io.clone())
            .with_batch_size(batch_size)
            .with_static_filter_execution_mode(StaticFilterExecutionMode::PostDecode)
            .with_compact_decimal_enabled(true)
            .with_string_views_enabled(true)
            .with_external_row_filters(external_row_filters)
            .build();
        // One task at a time, as the serial stream reads under an evolving
        // predicate. The base filters rows exactly: the leader's predicate
        // and the runtime filters complete at open. An evolving snapshot
        // prunes each task as it opens.
        let reader = reader
            .into_shared_task_reader(
                tasks.into(),
                Arc::clone(self.inventory.schema()),
                self.inventory.case_sensitive(),
                self.inventory.predicate().cloned(),
                fixed_predicate,
            )
            .map_err(ScanError::from)?;
        Ok(WorkerStream::new(
            Arc::clone(&self.schema),
            TaskBatches::new(reader, evolving_predicate),
            projected_field_ids.into(),
        ))
    }
}
