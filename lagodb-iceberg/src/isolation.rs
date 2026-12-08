//! PostgreSQL transaction isolation policy for Iceberg reads and writes.
//!
//! PostgreSQL transaction isolation and Iceberg row-level write isolation are
//! separate contracts. The transaction level supplies a minimum requirement,
//! while the command-specific table property may require stronger validation.

use iceberg_lite::transaction::IsolationLevel;
use lagodb_core::transaction::TransactionIsolation;

use crate::error::{IcebergError, IcebergResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PgTransactionIsolation {
    ReadCommitted,
    Serializable,
}

impl PgTransactionIsolation {
    pub(crate) fn current() -> IcebergResult<Self> {
        Self::from_pg(TransactionIsolation::current())
    }

    pub(crate) fn effective_iceberg(
        self,
        table_isolation: IsolationLevel,
    ) -> IsolationLevel {
        match (self, table_isolation) {
            (Self::ReadCommitted, IsolationLevel::Snapshot) => {
                IsolationLevel::Snapshot
            }
            _ => IsolationLevel::Serializable,
        }
    }

    fn from_pg(value: TransactionIsolation) -> IcebergResult<Self> {
        match value {
            TransactionIsolation::ReadUncommitted
            | TransactionIsolation::ReadCommitted => Ok(Self::ReadCommitted),
            TransactionIsolation::Serializable => {
                // This strengthens Iceberg conflict validation; it does not
                // claim PostgreSQL SSI integration for the external system.
                Ok(Self::Serializable)
            }
            TransactionIsolation::RepeatableRead => {
                Err(IcebergError::NotImplemented(
                    "PostgreSQL REPEATABLE READ isolation for Iceberg tables",
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_and_table_policies_combine_monotonically() {
        assert_eq!(
            PgTransactionIsolation::ReadCommitted
                .effective_iceberg(IsolationLevel::Snapshot),
            IsolationLevel::Snapshot
        );
        assert_eq!(
            PgTransactionIsolation::ReadCommitted
                .effective_iceberg(IsolationLevel::Serializable),
            IsolationLevel::Serializable
        );
        assert_eq!(
            PgTransactionIsolation::Serializable
                .effective_iceberg(IsolationLevel::Snapshot),
            IsolationLevel::Serializable
        );
    }

    #[test]
    fn postgres_isolation_mapping_is_explicit() {
        assert_eq!(
            PgTransactionIsolation::from_pg(TransactionIsolation::ReadUncommitted)
                .unwrap(),
            PgTransactionIsolation::ReadCommitted
        );
        assert_eq!(
            PgTransactionIsolation::from_pg(TransactionIsolation::ReadCommitted)
                .unwrap(),
            PgTransactionIsolation::ReadCommitted
        );
        assert!(
            PgTransactionIsolation::from_pg(TransactionIsolation::RepeatableRead)
                .is_err()
        );
        assert_eq!(
            PgTransactionIsolation::from_pg(TransactionIsolation::Serializable)
                .unwrap(),
            PgTransactionIsolation::Serializable
        );
    }
}
