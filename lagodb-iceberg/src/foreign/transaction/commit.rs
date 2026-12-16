//! Publication admission, commit planning, and post-commit dispatch for foreign
//! Iceberg transactions.

use std::convert::Infallible;
use std::error::Error as StdError;
use std::mem;
use std::rc::Rc;

use iceberg_lite::io::FileIO;
use iceberg_lite::spec::TableMetadataRef;
use iceberg_lite::transaction::{PreparedTransaction, Transaction};
use lagodb_core::backend::InjectionPoint;
use lagodb_core::diag::{error_source_chain_detail, report_warning};

use super::ForeignTransaction;
use crate::error::IcebergError;
use crate::foreign::catalog::{
    CatalogAccessIdentity, CatalogChange, ForeignCatalog, RemoteTableKey,
};
use crate::foreign::error::IcebergFdwError;
use crate::storage::PostCommitFileDeleteBatch;
use crate::write::TableActionLog;

/// Coarse lifecycle injection points for foreign-table commit publication.
struct ForeignCommitInjectionPoints;

impl ForeignCommitInjectionPoints {
    /// Immediately before one prepared external catalog publication runs from
    /// `XACT_EVENT_COMMIT` (with PostgreSQL interrupts held).
    const BEFORE_COMMIT_PUBLISH: InjectionPoint =
        InjectionPoint::new(c"lagodb-iceberg-foreign-before-commit-publish");
}

struct TableCommitInput {
    key: RemoteTableKey,
    staged_create: bool,
    transaction: Transaction,
    file_io: FileIO,
    base_metadata: TableMetadataRef,
    actions: Rc<TableActionLog<Infallible, ()>>,
}

struct CatalogCommitGroup {
    identity: CatalogAccessIdentity,
    catalog: ForeignCatalog,
    tables: Vec<TableCommitInput>,
}

impl ForeignTransaction {
    pub(super) fn prepare_publication(&self) -> Result<(), IcebergFdwError> {
        // Configuration admission ends at this entry check. Preserve existing
        // handles for abort cleanup if an earlier invalidation rejects it.
        // Accepted policy: invalidations received during preparation or later
        // do not revoke this publication's admission; it finishes with its
        // retained catalog sessions. This is not serialization with concurrent
        // ALTER SERVER/USER MAPPING, and PG can still abort on preparation errors.
        // postgres_fdw likewise lets an in-use invalidated connection
        // finish its transaction, then disconnects it (connection.c:
        // pgfdw_inval_callback, pgfdw_xact_callback, pgfdw_reset_xact_state).
        // LagoDB adds this entry check and publishes after local commit; do not
        // add later invalidation rejection without changing that contract.
        if self
            .inner
            .borrow()
            .catalogs
            .values()
            .any(|catalog| catalog.invalidated && catalog.has_catalog_changes())
        {
            return Err(IcebergFdwError::CatalogConfigurationChanged);
        }
        let canceled_files = {
            let inner = self.inner.borrow();
            inner
                .catalogs
                .values()
                .flat_map(|catalog| catalog.tables.values())
                .try_fold(Vec::new(), |mut canceled, state| {
                    canceled.extend(state.canceled_files()?);
                    Ok::<_, IcebergError>(canceled)
                })?
        };
        for (file_io, paths) in canceled_files {
            PostCommitFileDeleteBatch::register_canceled_files(file_io, paths);
        }
        let mut groups = {
            let inner = self.inner.borrow();
            inner
                .catalogs
                .iter()
                .filter_map(|(&identity, catalog)| {
                    let tables = catalog
                        .tables
                        .iter()
                        .filter(|(_, state)| state.has_catalog_changes())
                        .map(|(key, state)| TableCommitInput {
                            key: key.clone(),
                            staged_create: state.is_staged_create(),
                            transaction: state.iceberg_transaction(),
                            file_io: state.current_base().file_io().clone(),
                            base_metadata: state.current_base().metadata_ref(),
                            actions: Rc::clone(&state.transaction().actions),
                        })
                        .collect::<Vec<_>>();
                    (!tables.is_empty()).then(|| CatalogCommitGroup {
                        identity,
                        catalog: catalog.catalog.clone(),
                        tables,
                    })
                })
                .collect::<Vec<_>>()
        };
        if groups.is_empty() {
            return Ok(());
        }
        groups.sort_unstable_by_key(|group| group.identity);
        let mut prepared = Vec::with_capacity(groups.len());
        for mut group in groups {
            group
                .tables
                .sort_unstable_by(|left, right| left.key.cmp(&right.key));
            let mut changes = Vec::with_capacity(group.tables.len());
            for input in group.tables {
                let plan = input.actions.commit_plan()?;
                let transaction = plan
                    .apply_to_transaction(input.transaction, &input.base_metadata)?;
                PostCommitFileDeleteBatch::register_canceled_files(
                    input.file_io,
                    plan.canceled_created_paths,
                );
                match transaction.prepare(group.catalog.as_catalog())? {
                    PreparedTransaction::Noop(_) => {}
                    PreparedTransaction::Commit(commit) => {
                        let target = input.key.publication_name();
                        let change = if input.staged_create {
                            CatalogChange::StagedCreate { target, commit }
                        } else {
                            CatalogChange::TableUpdate { target, commit }
                        };
                        changes.push(change);
                    }
                }
            }
            if changes.is_empty() {
                continue;
            }
            prepared.extend(group.catalog.prepare_publications(changes)?);
        }
        self.inner.borrow_mut().prepared = prepared;
        Ok(())
    }

    pub(super) fn publish_prepared(&self) {
        // Accepted transaction boundary: PostgreSQL and the external catalog
        // make independent commit decisions. Iceberg's table commit and REST
        // multi-table commit do not define a prepare/commit/abort participant
        // protocol for PostgreSQL; neither adapter implements such a protocol.
        // Atomic publication within one catalog is not atomicity with PG.
        // See https://iceberg.apache.org/spec/#table-metadata and
        // https://iceberg.apache.org/rest-catalog-spec/.
        //
        // Publication deliberately runs synchronously from XACT_EVENT_COMMIT,
        // after the local commit record and before PostgreSQL releases all
        // backend transaction resources and locks. Catalog conflicts, SQLite
        // lock contention and transport failures can leave the local transaction
        // committed without publishing its external changes. WARNING reports
        // this accepted best-effort outcome; it cannot undo either commit.
        //
        // Retries or a durable outbox can improve delivery and recovery, but do
        // not by themselves provide cross-system atomicity. Publishing before
        // PG commits reverses the failure window instead of removing it.
        // Revisit this boundary only if the transaction contract changes and a
        // shared commit protocol is introduced; the absence of cross-system
        // atomicity alone is not an implementation defect under this contract.
        let prepared = mem::take(&mut self.inner.borrow_mut().prepared);
        for publication in prepared {
            let (request, targets) = publication.into_parts();
            ForeignCommitInjectionPoints::BEFORE_COMMIT_PUBLISH.run();
            if let Err(error) = request.publish() {
                if let Some(chain) =
                    error.source().and_then(error_source_chain_detail)
                {
                    report_warning(format_args!(
                        "local transaction committed but Iceberg catalog publication for {} failed: {error}; {chain}; external table state is unknown",
                        targets,
                    ));
                } else {
                    report_warning(format_args!(
                        "local transaction committed but Iceberg catalog publication for {} failed: {error}; external table state is unknown",
                        targets,
                    ));
                }
            }
        }
    }
}
