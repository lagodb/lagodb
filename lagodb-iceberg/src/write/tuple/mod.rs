//! Synthetic physical tuple TIDs and relation-scoped mutation ownership.

mod registry;
mod tid;

pub(super) use registry::{BorrowedDeletePositions, ModifyStateId};
pub(crate) use registry::{DataFileId, MutationClaim, RelationMutationRegistry};
pub(crate) use tid::SyntheticTid;
