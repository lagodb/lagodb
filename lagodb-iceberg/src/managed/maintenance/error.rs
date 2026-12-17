//! Iceberg VACUUM failures and their SQLSTATE classification.

use std::borrow::Cow;

use iceberg_lite::Error as IcebergLiteError;
use lagodb_core::diag::SqlStateError;
use pgrx::pg_sys;
use pgrx::prelude::PgSqlErrorCode;
use thiserror::Error;

use crate::error::IcebergError;

#[derive(Error, Debug)]
pub(crate) enum IcebergVacuumError {
    #[error("gc.enabled must be true")]
    GcDisabled,
    #[error(
        "VACUUM cannot be combined with DML, DDL, TRUNCATE, or DROP for the same relation"
    )]
    ActionConflict,
    #[error("Iceberg VACUUM rewrite conflicts with concurrent table changes")]
    RewriteConflict {
        #[source]
        source: IcebergLiteError,
    },
    #[error("invalid Iceberg VACUUM policy: {0}")]
    InvalidPolicy(Cow<'static, str>),
    #[error("Iceberg VACUUM path is outside the relation-owned table root: {0}")]
    UnsafePath(String),
    #[error("resource limit exceeded: {0}")]
    ResourceLimit(Cow<'static, str>),
    #[error("Iceberg relation {relid} unexpectedly owns a PostgreSQL TOAST relation")]
    UnexpectedToastRelation { relid: pg_sys::Oid },
}

impl IcebergVacuumError {
    pub(super) fn invalid_policy(message: impl Into<Cow<'static, str>>) -> Self {
        Self::InvalidPolicy(message.into())
    }

    pub(super) fn resource_limit(message: impl Into<Cow<'static, str>>) -> Self {
        Self::ResourceLimit(message.into())
    }
}

impl SqlStateError for IcebergVacuumError {
    fn sql_error_code(&self) -> PgSqlErrorCode {
        match self {
            Self::InvalidPolicy(_) => PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
            Self::RewriteConflict { .. } => {
                PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE
            }
            Self::GcDisabled
            | Self::ActionConflict
            | Self::UnsafePath(_)
            | Self::UnexpectedToastRelation { .. } => {
                PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE
            }
            Self::ResourceLimit(_) => PgSqlErrorCode::ERRCODE_PROGRAM_LIMIT_EXCEEDED,
        }
    }

    fn append_pg_report_details(&self, details: &mut Vec<String>) {
        match self {
            Self::RewriteConflict { source } => {
                details.extend(IcebergError::iceberg_lite_lines(source));
            }
            error => error.append_untyped_pg_report_details(details),
        }
    }
}
