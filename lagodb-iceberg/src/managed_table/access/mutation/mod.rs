//! Iceberg mutation operations.
//!
//! The module facade exposes the provider's modify/query state. Runtime
//! callbacks live in [`state`], immutable command validation decisions in
//! [`validation`], and shared write sinks in [`crate::write`].

mod cursor;
mod row_identity;
mod scan;
mod state;
mod validation;

pub use row_identity::{
    IcebergFileSource, IcebergModifyQueryState, IcebergModifyScanContext,
};
pub(in crate::managed_table) use scan::{
    ManagedMutationScan, PreparedManagedMutationScan,
};
pub use state::IcebergModifyState;
