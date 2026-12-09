//! Managed-table storage policy, local storage generations, and table root identity.

mod context;
mod local_root;
mod location;

pub(in crate::managed_table) use context::ManagedFileIoBackend;
pub(crate) use context::StorageContext;
pub(in crate::managed_table) use local_root::{LOCAL_TABLE_SUFFIX, LocalTableRoot};
pub(in crate::managed_table) use location::ManagedTableLocation;
