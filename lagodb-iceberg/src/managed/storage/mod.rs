//! Managed-table storage policy, local storage generations, and table root identity.

mod context;
mod local_root;
mod location;

pub(in crate::managed) use context::ManagedFileIoBackend;
pub(crate) use context::StorageContext;
pub(in crate::managed) use local_root::{LOCAL_TABLE_SUFFIX, LocalTableRoot};
pub(in crate::managed) use location::ManagedTableLocation;
