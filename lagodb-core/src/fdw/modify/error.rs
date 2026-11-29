//! Errors for the FDW modify callback boundary.

use core::ffi::CStr;
use std::error::Error as StdError;
use std::fmt::Display;

use pgrx::pg_sys::panic::ErrorReport;
use pgrx::prelude::PgSqlErrorCode;
use thiserror::Error;

use super::contract::{FdwModify, ForeignModifyOperation};
use crate::diag::{
    PgReportError, PgReportParts, PgReportSubject, PgReportableError,
    ReportContextFrame, SqlStateError,
};
use crate::plan_data::PlanDataError;

/// PostgreSQL modify callback phase attached at the FFI boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForeignModifyPhase {
    Capabilities,
    AddUpdateTargets,
    Plan,
    Begin,
    BeginInsert,
    Insert,
    BatchInsert,
    Update,
    Delete,
    End,
    EndInsert,
}

impl ForeignModifyPhase {
    const fn activity(self) -> &'static str {
        match self {
            Self::Capabilities => "checking modification capabilities",
            Self::AddUpdateTargets => "adding update targets",
            Self::Plan => "planning a modification",
            Self::Begin => "starting a modification",
            Self::BeginInsert => "starting an insert",
            Self::Insert => "inserting a row",
            Self::BatchInsert => "inserting a row batch",
            Self::Update => "updating a row",
            Self::Delete => "deleting a row",
            Self::End => "ending a modification",
            Self::EndInsert => "ending an insert",
        }
    }
}

/// Framework error for foreign INSERT/UPDATE/DELETE planning and execution.
#[derive(Debug)]
pub struct ForeignModifyError(Box<ForeignModifyErrorKind>);

#[derive(Debug, Error)]
enum ForeignModifyErrorKind {
    #[error("foreign-data wrapper callback failed")]
    Runtime {
        provider: &'static CStr,
        phase: ForeignModifyPhase,
        #[source]
        source: Box<ForeignModifyError>,
    },
    #[error("foreign-data wrapper provider failed to modify a row")]
    Provider {
        sqlerrcode: PgSqlErrorCode,
        #[source]
        source: Box<dyn SqlStateError>,
    },
    #[error("{message}")]
    Framework {
        sqlerrcode: PgSqlErrorCode,
        message: String,
    },
    #[error("foreign-data wrapper modification plan data is invalid")]
    PrivateCodec {
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },
    #[error("{report}")]
    PgReport { report: PgReportParts },
}

impl Display for ForeignModifyError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&*self.0, formatter)
    }
}

impl StdError for ForeignModifyError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.0.source()
    }
}

impl ForeignModifyError {
    fn new(kind: ForeignModifyErrorKind) -> Self {
        Self(Box::new(kind))
    }

    pub fn provider<E>(error: E) -> Self
    where
        E: SqlStateError + StdError + Send + Sync + 'static,
    {
        match error.try_into_pg_report() {
            Ok(report) => report.into(),
            Err(error) => Self::new(ForeignModifyErrorKind::Provider {
                sqlerrcode: error.sql_error_code(),
                source: Box::new(error),
            }),
        }
    }

    pub(crate) fn framework(message: impl Display) -> Self {
        Self::new(ForeignModifyErrorKind::Framework {
            sqlerrcode: PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            message: message.to_string(),
        })
    }

    pub fn unsupported(message: impl Display) -> Self {
        Self::new(ForeignModifyErrorKind::Framework {
            sqlerrcode: PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
            message: message.to_string(),
        })
    }

    pub(crate) fn self_modified(operation: ForeignModifyOperation) -> Self {
        let action = match operation {
            ForeignModifyOperation::Update => "updated",
            ForeignModifyOperation::Delete => "deleted",
            ForeignModifyOperation::Insert => {
                return Self::framework(
                    "foreign INSERT provider returned a self-modified outcome",
                );
            }
        };
        Self::new(ForeignModifyErrorKind::PgReport {
            report: PgReportParts::new(
                PgSqlErrorCode::ERRCODE_TRIGGERED_DATA_CHANGE_VIOLATION,
                format!(
                    "tuple to be {action} was already modified by an operation triggered by the current command"
                ),
                None,
                Some(
                    "Consider using an AFTER trigger instead of a BEFORE trigger to propagate changes to other rows."
                        .to_owned(),
                ),
            ),
        })
    }

    pub(crate) fn with_provider_phase<P: FdwModify>(
        self,
        phase: ForeignModifyPhase,
    ) -> Self {
        if matches!(&*self.0, ForeignModifyErrorKind::Runtime { .. }) {
            return self;
        }
        Self::new(ForeignModifyErrorKind::Runtime {
            provider: P::NAME,
            phase,
            source: Box::new(self),
        })
    }

    pub(crate) fn report(self) -> ! {
        PgReportError::raise(ErrorReport::from(self))
    }
}

impl SqlStateError for ForeignModifyError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match &*self.0 {
            ForeignModifyErrorKind::Runtime { source, .. } => source.sql_error_code(),
            ForeignModifyErrorKind::Provider { sqlerrcode, .. }
            | ForeignModifyErrorKind::Framework { sqlerrcode, .. } => *sqlerrcode,
            ForeignModifyErrorKind::PgReport { report } => report.sqlerrcode,
            ForeignModifyErrorKind::PrivateCodec { .. } => {
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR
            }
        }
    }

    fn try_into_pg_report(self) -> Result<PgReportError, Self> {
        Ok(self.report_parts().into_pg_report_error())
    }
}

impl From<PlanDataError> for ForeignModifyError {
    fn from(error: PlanDataError) -> Self {
        Self::new(ForeignModifyErrorKind::PrivateCodec {
            source: Box::new(error),
        })
    }
}

impl From<PgReportError> for ForeignModifyError {
    fn from(error: PgReportError) -> Self {
        Self::new(ForeignModifyErrorKind::PgReport {
            report: PgReportParts::from_pg_report_error(error),
        })
    }
}

impl PgReportableError for ForeignModifyError {
    fn report_subject(&self) -> PgReportSubject<'_> {
        match &*self.0 {
            ForeignModifyErrorKind::Runtime { source, .. } => {
                PgReportSubject::Nested(source.as_ref())
            }
            ForeignModifyErrorKind::Provider { source, .. } => {
                PgReportSubject::Domain(source.as_ref())
            }
            ForeignModifyErrorKind::Framework { message, .. } => {
                PgReportSubject::Message(message)
            }
            ForeignModifyErrorKind::PrivateCodec { .. } => {
                PgReportSubject::Error(self)
            }
            ForeignModifyErrorKind::PgReport { report } => {
                PgReportSubject::Message(&report.message)
            }
        }
    }

    fn append_nested_report_extras(
        &self,
        details: &mut Vec<String>,
        hints: &mut Vec<String>,
    ) {
        self.append_pg_report_extras(details, hints);
    }

    fn append_report_context(&self, details: &mut Vec<String>) {
        if let ForeignModifyErrorKind::Runtime {
            provider,
            phase,
            source,
        } = &*self.0
        {
            source.append_report_context(details);
            details.push(
                ReportContextFrame::foreign_data_wrapper(provider, phase.activity())
                    .into_detail(),
            );
        }
    }
}

impl From<ForeignModifyError> for ErrorReport {
    fn from(error: ForeignModifyError) -> Self {
        error.into_error_report()
    }
}

impl ForeignModifyError {
    fn append_pg_report_extras(
        &self,
        details: &mut Vec<String>,
        hints: &mut Vec<String>,
    ) {
        match &*self.0 {
            ForeignModifyErrorKind::Runtime { source, .. } => {
                source.append_pg_report_extras(details, hints)
            }
            ForeignModifyErrorKind::PgReport { report } => {
                if let Some(detail) = report.detail.clone() {
                    details.push(detail);
                }
                if let Some(hint) = report.hint.clone() {
                    hints.push(hint);
                }
            }
            _ => {}
        }
    }
}
