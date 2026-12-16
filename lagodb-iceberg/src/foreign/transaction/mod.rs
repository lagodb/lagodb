//! Transaction-local state and post-commit publication for writable Iceberg tables.

use std::cell::RefCell;
use std::collections::HashMap;
use std::convert::Infallible;
use std::rc::Rc;

use iceberg_lite::table::Table;
use lagodb_core::catalog::{
    ForeignConfigInvalidation, register_foreign_config_invalidation_observer,
};
use lagodb_core::diag::PgReportError;
use lagodb_core::transaction::{
    self, TransactionResource, TransactionResult, current_nest_level,
};
use pgrx::pg_sys;
use pgrx::prelude::PgSqlErrorCode;

use crate::error::{IcebergError, IcebergResult};
use crate::foreign::catalog::{
    BoundCatalogTable, CatalogAccessIdentity, CatalogSession,
    PreparedCatalogPublication, RemoteTableKey,
};
use crate::foreign::error::IcebergFdwError;
use crate::foreign::source_identity::PlanSourceIdentity;
use crate::write::{
    ActiveWriteGuard, RelationMutationRegistry, StagedWrite, TableTransactionState,
};

mod catalog_state;
mod commit;
mod create;
mod read;
mod state;

use catalog_state::CatalogTransactionState;
pub(in crate::foreign) use read::ForeignTableReadView;
use state::ForeignTableState;

/// Foreign tables stage no exclusive action.
type ForeignTableTransaction = TableTransactionState<Infallible, ()>;

#[derive(Debug, Default)]
struct ForeignTransactionInner {
    // Multiple immutable catalog transaction states are deliberately supported.
    // Each catalog publishes independently after PostgreSQL commits; a later
    // publication failure does not roll back an earlier catalog. REST staged
    // creates use per-table commits before the catalog's atomic update batch,
    // while SQLite publishes the catalog in one transaction. This is part of
    // the current best-effort post-commit contract, not cross-catalog atomicity.
    catalogs: HashMap<CatalogAccessIdentity, CatalogTransactionState>,
    prepared: Vec<PreparedCatalogPublication>,
}

/// One top-level PostgreSQL transaction's writable Iceberg catalog state.
#[derive(Debug)]
pub(in crate::foreign) struct ForeignTransaction {
    inner: RefCell<ForeignTransactionInner>,
}

thread_local! {
    static CURRENT: RefCell<Option<Rc<ForeignTransaction>>> = const { RefCell::new(None) };
}

impl ForeignTransaction {
    pub(in crate::foreign) fn register_invalidation_observer() {
        register_foreign_config_invalidation_observer(Self::invalidate_catalogs);
    }

    fn invalidate_catalogs(invalidation: ForeignConfigInvalidation) {
        let Some(current) = Self::current_if_active() else {
            return;
        };
        for catalog in current.inner.borrow_mut().catalogs.values_mut() {
            catalog.invalidate_if_matches(invalidation);
        }
    }

    pub(super) fn current_if_active() -> Option<Rc<Self>> {
        CURRENT.with(|slot| slot.borrow().as_ref().map(Rc::clone))
    }

    fn current() -> Rc<Self> {
        CURRENT.with(|slot| {
            let mut slot = slot.borrow_mut();
            if let Some(current) = slot.as_ref() {
                return Rc::clone(current);
            }
            let tracker = Rc::new(Self {
                inner: RefCell::new(ForeignTransactionInner::default()),
            });
            transaction::register_resource(
                Rc::clone(&tracker) as Rc<dyn TransactionResource>
            );
            *slot = Some(Rc::clone(&tracker));
            tracker
        })
    }

    /// Enroll a writable table before any object is produced.
    pub(in crate::foreign) fn begin_write(
        catalog_table: BoundCatalogTable,
        read_command_id: Option<pg_sys::CommandId>,
        expected_source: Option<&PlanSourceIdentity>,
    ) -> Result<ForeignTableReadView, IcebergFdwError> {
        let tracker = Self::current();
        tracker.attach_write(catalog_table, read_command_id, expected_source)
    }

    fn attach_write(
        &self,
        catalog_table: BoundCatalogTable,
        read_command_id: Option<pg_sys::CommandId>,
        expected_source: Option<&PlanSourceIdentity>,
    ) -> Result<ForeignTableReadView, IcebergFdwError> {
        let (key, session, base) = catalog_table.into_parts();
        Self::validate_catalog(&self.inner.borrow(), &session)?;
        let view = self.scan_view_parts(key, base, read_command_id)?;
        if expected_source.is_some_and(|expected| {
            expected != &PlanSourceIdentity::from_metadata(view.metadata())
        }) {
            return Err(IcebergFdwError::PlanSourceChanged);
        }
        let (key, base) = view.enrollment_parts();
        let mut inner = self.inner.borrow_mut();
        inner
            .catalogs
            .entry(session.identity())
            .or_insert_with(|| CatalogTransactionState::new(&session))
            .tables
            .entry(key.clone())
            .or_insert_with(|| ForeignTableState::published(base.clone()));
        Ok(view)
    }

    fn validate_catalog(
        inner: &ForeignTransactionInner,
        session: &CatalogSession,
    ) -> Result<(), IcebergFdwError> {
        if let Some(catalog) = inner.catalogs.get(&session.identity()) {
            catalog.validate(session)?;
        }
        Ok(())
    }

    pub(in crate::foreign) fn mutation_registry(
        key: &RemoteTableKey,
    ) -> IcebergResult<RelationMutationRegistry> {
        let tracker = Self::current();
        let inner = tracker.inner.try_borrow().map_err(|_| {
            IcebergError::InvariantViolated(
                "foreign transaction tracker is already mutably borrowed",
            )
        })?;
        inner
            .catalogs
            .get(key.catalog_identity())
            .and_then(|catalog| catalog.tables.get(key))
            .map(ForeignTableState::mutation_registry)
            .ok_or(IcebergError::InvariantViolated(
                "foreign table was not enrolled before accessing its mutation registry",
            ))
    }

    pub(in crate::foreign) fn begin_active_write(
        key: &RemoteTableKey,
        table: &Table,
        command_id: pg_sys::CommandId,
        nest_level: i32,
    ) -> IcebergResult<ActiveWriteGuard> {
        let tracker = Self::current();
        let inner = tracker.inner.try_borrow().map_err(|_| {
            IcebergError::InvariantViolated(
                "foreign transaction tracker is already mutably borrowed",
            )
        })?;
        let state = inner
            .catalogs
            .get(key.catalog_identity())
            .and_then(|catalog| catalog.tables.get(key))
            .ok_or(IcebergError::InvariantViolated(
                "foreign table was not enrolled before starting a modify session",
            ))?;
        if !state.is_same_generation(table) {
            return Err(IcebergError::InvariantViolated(
                "foreign modify session does not match the enrolled table generation",
            ));
        }
        Ok(state
            .transaction()
            .begin_active_write(command_id, nest_level))
    }

    pub(in crate::foreign) fn stage_write(
        key: &RemoteTableKey,
        write: StagedWrite,
    ) -> IcebergResult<()> {
        Self::stage(key, |transaction, level| {
            transaction.stage_write(level, write)
        })
    }

    fn stage<F>(key: &RemoteTableKey, mutation: F) -> IcebergResult<()>
    where
        F: FnOnce(&mut ForeignTableTransaction, i32) -> IcebergResult<()>,
    {
        let tracker = Self::current();
        let mut inner = tracker.inner.borrow_mut();
        let state = inner
            .catalogs
            .get_mut(key.catalog_identity())
            .and_then(|catalog| catalog.tables.get_mut(key))
            .ok_or(IcebergError::InvariantViolated(
                "foreign table mutation was staged before write enrollment",
            ))?;
        let level = current_nest_level();
        mutation(state.transaction_mut(), level)
    }

    fn rollback_to_level(&self, level: i32) {
        for catalog in self.inner.borrow_mut().catalogs.values_mut() {
            catalog
                .tables
                .retain(|_, state| !state.staged_at_or_after(level));
            for state in catalog.tables.values_mut() {
                state.rollback_to_level(level);
            }
        }
    }

    fn promote_to_level(&self, level: i32) {
        for catalog in self.inner.borrow_mut().catalogs.values_mut() {
            for state in catalog.tables.values_mut() {
                state.promote_to_level(level);
            }
        }
    }

    fn reset_current() {
        CURRENT.with(|slot| *slot.borrow_mut() = None);
    }
}

impl TransactionResource for ForeignTransaction {
    fn nest_level(&self) -> i32 {
        1
    }

    fn set_nest_level(&self, _level: i32) {}

    fn on_pre_commit(&self) -> TransactionResult<()> {
        self.prepare_publication()
            .map_err(PgReportError::from_domain_error)
    }

    fn on_pre_prepare(&self) -> TransactionResult<()> {
        // Canceled creates and superseded generations remain backend-local
        // state even when no catalog publication remains. Generation rollback
        // and owned-file cleanup have no durable two-phase representation, so
        // PREPARE rejects this state regardless of the final publication plan.
        let has_transactional_state = self
            .inner
            .borrow()
            .catalogs
            .values()
            .flat_map(|catalog| catalog.tables.values())
            .any(ForeignTableState::has_transactional_state);
        if has_transactional_state {
            return Err(PgReportError::from_message(
                PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                "cannot PREPARE a transaction with staged Iceberg foreign-table catalog changes",
            ));
        }
        Ok(())
    }

    fn on_commit(&self) {
        self.publish_prepared();
        Self::reset_current();
    }

    fn on_abort(&self) {
        Self::reset_current();
    }

    fn on_prepare(&self) {
        Self::reset_current();
    }

    fn on_commit_sub(&self, current_nest_level: i32) {
        self.promote_to_level(current_nest_level);
    }

    fn on_abort_sub(&self, current_nest_level: i32) {
        self.rollback_to_level(current_nest_level);
    }
}
