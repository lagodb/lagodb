//! Query-offload provider for Iceberg-backed PostgreSQL relations.
//!
//! This layer owns query-subtree offload, PostgreSQL AM/FDW routing, source
//! binding, and columnar Arrow stream execution. Shared snapshot definitions
//! and task-inventory primitives live in [`crate::scan`].

mod error;
mod filter;
mod plan;
mod projection;
mod provider;
mod row_filter;
mod scan;
mod stream;
mod worker;

pub(crate) use provider::register;
