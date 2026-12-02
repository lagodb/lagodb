//! Query-offload provider failures before the runtime callback boundary.

use bincode::Error as BinaryCodecError;
use lagodb_core::diag::{PgError, PgReportError, SqlStateError};
use lagodb_core::expr::ExpressionCodecError;
use lagodb_core::plan_data::PlanDataError;
use lagodb_core::query_contract::ScanCostError;
use lagodb_core::runtime_api::RuntimePredicateCodecError;
use pgrx::prelude::PgSqlErrorCode;

use crate::error::IcebergError;
use crate::foreign_table::IcebergFdwError;
use crate::managed_table::ManagedTableError;
use crate::scan::ScanError;

#[derive(Debug, thiserror::Error)]
pub(super) enum PlanError {
    #[error("Iceberg scan plan-data primitive failed")]
    PlanData(#[from] PlanDataError),
    #[error("Iceberg scan plan kind {found} is unsupported")]
    UnknownPlan { found: i32 },
    #[error("Iceberg scan projection kind {found} is unsupported")]
    UnknownProjection { found: i32 },
}

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error("invalid Iceberg table scan plan")]
    Plan(#[from] PlanError),
    #[error("invalid Iceberg table scan estimate")]
    Cost(#[from] ScanCostError),
    #[error(transparent)]
    Iceberg(#[from] IcebergError),
    #[error(transparent)]
    Managed(Box<ManagedTableError>),
    #[error(transparent)]
    Foreign(Box<IcebergFdwError>),
    #[error(transparent)]
    Scan(#[from] ScanError),
    #[error("invalid shared query expression")]
    Expression(#[from] ExpressionCodecError),
    #[error("invalid runtime pruning predicate")]
    RuntimePredicate(#[from] RuntimePredicateCodecError),
    #[error("table scan batch row limit {value} exceeds this platform")]
    BatchRowLimit { value: u64 },
}

impl From<ManagedTableError> for Error {
    fn from(error: ManagedTableError) -> Self {
        Self::Managed(Box::new(error))
    }
}

impl From<IcebergFdwError> for Error {
    fn from(error: IcebergFdwError) -> Self {
        Self::Foreign(Box::new(error))
    }
}

impl From<PlanDataError> for Error {
    fn from(error: PlanDataError) -> Self {
        Self::Plan(error.into())
    }
}

impl From<PgError> for Error {
    fn from(error: PgError) -> Self {
        Self::Iceberg(error.into())
    }
}

impl From<BinaryCodecError> for Error {
    fn from(error: BinaryCodecError) -> Self {
        Self::Iceberg(error.into())
    }
}

impl SqlStateError for Error {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::Iceberg(error) => error.sql_error_code(),
            Self::Managed(error) => error.sql_error_code(),
            Self::Foreign(error) => error.sql_error_code(),
            Self::Scan(error) => error.sql_error_code(),
            Self::BatchRowLimit { .. } => {
                PgSqlErrorCode::ERRCODE_PROGRAM_LIMIT_EXCEEDED
            }
            Self::Plan(_)
            | Self::Cost(_)
            | Self::Expression(_)
            | Self::RuntimePredicate(_) => PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
        }
    }

    fn pg_report_transparent_source(&self) -> Option<&dyn SqlStateError> {
        match self {
            Self::Iceberg(error) => Some(error),
            Self::Managed(error) => Some(error.as_ref()),
            Self::Foreign(error) => Some(error.as_ref()),
            Self::Scan(error) => Some(error),
            _ => None,
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        match self {
            Self::Iceberg(error) => error.try_into_pg_report().map_err(Self::Iceberg),
            Self::Managed(error) => (*error)
                .try_into_pg_report()
                .map_err(|error| Self::Managed(Box::new(error))),
            Self::Foreign(error) => (*error)
                .try_into_pg_report()
                .map_err(|error| Self::Foreign(Box::new(error))),
            Self::Scan(error) => error.try_into_pg_report().map_err(Self::Scan),
            error => Err(error),
        }
    }
}
