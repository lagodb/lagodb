//! Diagnostics and PostgreSQL error bridging.

mod chain;
mod elog;
mod error;
mod report;

pub use chain::ErrorChain;
pub use elog::*;
pub use error::*;
pub(crate) use report::{
    PgReportParts, PgReportSubject, PgReportableError, ReportContextFrame,
};
