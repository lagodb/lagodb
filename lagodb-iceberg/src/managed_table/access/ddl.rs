use crate::managed_table::IcebergTableAm;
use crate::managed_table::catalog::table_truncate::ManagedTableTruncate;
use lagodb_core::prelude::*;
use pgrx::{PgSqlErrorCode, pg_sys};

impl AmDdl for IcebergTableAm {
    fn relation_set_new_filelocator(
        rel: &RelationHandle,
        newrlocator: &RelFileLocator,
        persistence: u8,
    ) -> AmResult<(pg_sys::TransactionId, pg_sys::MultiXactId)> {
        // Ordinary tables own a native main fork in either storage placement.
        // Its presence protects the tablespace before CREATE commits. PG owns
        // abort cleanup, DROP deletion and TRUNCATE locator replacement; the AM
        // must not unlink this file itself. Object data remains remote.
        // Intentionally omit an init fork for UNLOGGED: see StorageContext's
        // UNLOGGED contract. `create_storage` WAL-logs the main fork instead.
        newrlocator.create_storage(persistence)?;
        if !rel.is_being_created_in_current_subtransaction() {
            ManagedTableTruncate::execute(rel, Some(*newrlocator))?;
        }
        Ok((pg_sys::InvalidTransactionId, 0u32.into()))
    }

    fn relation_nontransactional_truncate(rel: &RelationHandle) -> AmResult<()> {
        ManagedTableTruncate::execute(rel, None)?;
        Ok(())
    }

    fn relation_copy_data(
        _rel: &RelationHandle,
        _newrlocator: &RelFileLocator,
    ) -> AmResult<()> {
        Err(PgReportError::from_parts(
            PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
            "cannot ALTER TABLE SET TABLESPACE for Iceberg relations: storage identity migration is not supported",
            None,
            None,
        ))
    }
}
