//! Shared PostgreSQL/Iceberg write data plane.
//!
//! This module owns synthetic physical tuple TIDs, relation-scoped mutation
//! ownership, mutation task inventory, data/delete file writers, and
//! transaction-local staged write state. Managed tables and writable FDW
//! adapters decide where these objects live and how their catalog commits run.

mod data;
mod delete;
mod mutation_tasks;
mod session;
mod transaction;
mod tuple;

pub(crate) use data::DataFileSink;
pub(crate) use delete::DeleteSink;
pub(crate) use mutation_tasks::MutationTaskInventory;
pub(crate) use session::{
    MutationOutput, MutationSession, MutationSinks, RowDeltaValidationPlan,
};
pub(crate) use transaction::{
    ActiveWriteGuard, ExclusiveTransactionAction, StagedWrite, TableActionLog,
    TableCommitPlan, TablePropertyUpdate, TableTransactionState,
};
pub(crate) use tuple::{
    DataFileId, MutationClaim, RelationMutationRegistry, SyntheticTid,
};
