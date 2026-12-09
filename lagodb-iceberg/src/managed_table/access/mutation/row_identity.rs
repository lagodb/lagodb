//! Synthetic row identities and their transaction-owned relation registries.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::rc::Rc;

use iceberg_lite::expr::Predicate;
use lagodb_core::prelude::{AmModifyQueryState, AmResult, ItemPointer};
use pgrx::pg_sys;

use crate::managed_table::transaction::ManagedTransaction;
use crate::write::{
    DataFileId, MutationTaskInventory, RelationMutationRegistry, SyntheticTid,
};

/// Iceberg metadata captured once by a ModifyTarget-purpose target scan and consumed
/// when the corresponding relation-local modify state is opened.
#[derive(Debug, Clone)]
pub struct IcebergModifyScanContext {
    pub(super) starting_snapshot_id: Option<i64>,
    pub(super) conflict_filter: Predicate,
    task_inventory: Rc<MutationTaskInventory>,
}

impl IcebergModifyScanContext {
    pub(crate) fn new(
        starting_snapshot_id: Option<i64>,
        conflict_filter: Predicate,
        task_inventory: Rc<MutationTaskInventory>,
    ) -> Self {
        Self {
            starting_snapshot_id,
            conflict_filter,
            task_inventory,
        }
    }

    pub(crate) fn task_inventory(&self) -> Rc<MutationTaskInventory> {
        Rc::clone(&self.task_inventory)
    }
}

impl PartialEq for IcebergModifyScanContext {
    fn eq(&self, other: &Self) -> bool {
        self.starting_snapshot_id == other.starting_snapshot_id
            && self.conflict_filter == other.conflict_filter
            && Rc::ptr_eq(&self.task_inventory, &other.task_inventory)
    }
}

/// Borrowed data-file source passed to the transaction-scoped path interner.
#[derive(Debug, Clone, Copy)]
pub struct IcebergFileSource<'a>(&'a str);

impl<'a> IcebergFileSource<'a> {
    pub(crate) const fn new(path: &'a str) -> Self {
        Self(path)
    }
}

/// Iceberg identity registry shared by all ModifyTable nodes in one PostgreSQL
/// executor query. It caches only handles to transaction-owned relation
/// registries; file paths and file-ID namespaces never live at query scope.
#[derive(Debug, Default)]
pub struct IcebergModifyQueryState {
    pub(in crate::managed_table::access) relations:
        HashMap<pg_sys::Oid, RelationMutationRegistry>,
}

impl IcebergModifyQueryState {
    pub(super) fn relation_registry(
        &mut self,
        relation_oid: pg_sys::Oid,
    ) -> AmResult<RelationMutationRegistry> {
        match self.relations.entry(relation_oid) {
            Entry::Occupied(entry) => Ok(entry.get().clone()),
            Entry::Vacant(entry) => {
                let registry =
                    ManagedTransaction::current().mutation_registry(relation_oid)?;
                Ok(entry.insert(registry).clone())
            }
        }
    }
}

impl AmModifyQueryState for IcebergModifyQueryState {
    type ScanIdentitySource<'a> = IcebergFileSource<'a>;
    type RegisteredScanIdentity = DataFileId;
    type ScanIdentity<'a> = u64;

    fn new() -> AmResult<Self> {
        Ok(Self::default())
    }

    fn register_scan_identity_source(
        &mut self,
        relation_oid: pg_sys::Oid,
        source: &Self::ScanIdentitySource<'_>,
    ) -> AmResult<Self::RegisteredScanIdentity> {
        Ok(self
            .relation_registry(relation_oid)?
            .register_file(source.0)?)
    }

    #[inline]
    fn encode_row_identity(
        source: Self::RegisteredScanIdentity,
        position: &Self::ScanIdentity<'_>,
    ) -> AmResult<ItemPointer> {
        Ok(ItemPointer::from(SyntheticTid::encode(source, *position)?))
    }
}
