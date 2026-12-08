//! Transaction-local Iceberg mutation state shared by catalog adapters.
//!
//! This layer owns action ordering, savepoint rollback/promotion, active
//! unpublished-write tracking, overlays, and provider-independent transaction
//! materialization. It does not load an authoritative metadata location and
//! does not publish catalog changes.

mod action_log;
mod active_writes;
mod properties;
mod staged_write;
mod table_state;
#[cfg(test)]
mod tests;

pub(crate) use action_log::{
    ExclusiveTransactionAction, TableActionLog, TableCommitPlan,
};
pub(crate) use active_writes::ActiveWriteGuard;
pub(crate) use properties::TablePropertyUpdate;
pub(crate) use staged_write::StagedWrite;
pub(crate) use table_state::TableTransactionState;
