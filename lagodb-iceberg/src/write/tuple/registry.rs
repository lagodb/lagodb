//! Transaction-scoped data-file interning and mutation ownership for Iceberg tuples.
//!
//! PostgreSQL heap tuples carry both a stable physical `ctid` and transaction
//! metadata in their tuple header. Iceberg rows do not. This registry provides
//! the narrower facts required by the executor: a transaction-stable data-file
//! ID and the command that first modified a `(file, row-position)` pair.

use std::cell::{Ref, RefCell};
use std::collections::HashMap;
use std::rc::Rc;

use pgrx::pg_sys;
use roaring::RoaringBitmap;

use crate::error::{IcebergError, IcebergResult};

pub(super) const DATA_FILE_ID_BITS: u32 = 17;
pub(super) const MAX_DATA_FILES: usize = 1usize << DATA_FILE_ID_BITS;

/// Stable ID for one data-file path within a transaction and relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DataFileId(u32);

impl DataFileId {
    /// Construct a file ID at the boundary where an external integer enters
    /// the transaction-local identity domain.
    pub(super) fn try_from_raw(raw: u32) -> IcebergResult<Self> {
        if raw >= MAX_DATA_FILES as u32 {
            return Err(IcebergError::FileIdLimitExceeded {
                max_files: MAX_DATA_FILES,
            });
        }
        Ok(Self(raw))
    }

    /// Construct an ID whose 17-bit bound was established by [`super::SyntheticTid`].
    ///
    /// # Safety
    ///
    /// `raw` must be less than [`MAX_DATA_FILES`].
    #[inline]
    pub(super) const unsafe fn from_valid_raw(raw: u32) -> Self {
        debug_assert!(raw < MAX_DATA_FILES as u32);
        Self(raw)
    }

    #[inline]
    pub(super) const fn raw(self) -> u32 {
        self.0
    }

    #[inline]
    const fn index(self) -> usize {
        self.0 as usize
    }
}

/// Dense index of one relation-local modify-state instance within the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::write) struct ModifyStateId(usize);

/// Result of claiming one physical Iceberg tuple position for mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MutationClaim {
    FirstTouch,
    PreviouslyModified {
        modifying_command_id: pg_sys::CommandId,
    },
}

#[derive(Debug, Clone, Copy)]
struct ModifyStateMeta {
    command_id: pg_sys::CommandId,
    nest_level: i32,
    active: bool,
}

#[derive(Debug)]
struct FileMutationOwner {
    modify_state_id: ModifyStateId,
    positions: RoaringBitmap,
}

#[derive(Debug)]
struct RegisteredFile {
    path: Rc<str>,
    owners: Vec<FileMutationOwner>,
}

#[derive(Debug, Default)]
struct RelationMutationRegistryInner {
    file_ids: HashMap<Rc<str>, DataFileId>,
    files: Vec<RegisteredFile>,
    modify_states: Vec<ModifyStateMeta>,
}

/// Borrowed view over the `(file_path, positions)` entries owned by one
/// [`ModifyStateId`] during delete-file finalization.
pub(in crate::write) struct BorrowedDeletePositions<'a> {
    inner: Ref<'a, RelationMutationRegistryInner>,
    modify_state_id: ModifyStateId,
    file_ids: &'a [DataFileId],
}

impl<'a> BorrowedDeletePositions<'a> {
    pub(in crate::write) fn iter(
        &self,
    ) -> impl Iterator<Item = IcebergResult<(&str, &RoaringBitmap)>> {
        let modify_state_id = self.modify_state_id;
        self.file_ids.iter().map(move |&file_id| {
            let file = self.inner.files.get(file_id.index()).ok_or(
                IcebergError::UnknownFileId {
                    file_id: file_id.raw(),
                },
            )?;
            let positions = file
                .owners
                .iter()
                .find(|owner| owner.modify_state_id == modify_state_id)
                .map(|owner| &owner.positions)
                .ok_or(IcebergError::InvariantViolated(
                    "Iceberg ModifyState is missing its recorded file bitmap",
                ))?;
            Ok((file.path.as_ref(), positions))
        })
    }
}

/// Cloneable handle to one relation's transaction-scoped mutation registry.
#[derive(Debug, Clone, Default)]
pub(crate) struct RelationMutationRegistry {
    inner: Rc<RefCell<RelationMutationRegistryInner>>,
}

impl RelationMutationRegistry {
    /// Intern one path and return its stable transaction/relation file ID.
    /// IDs are monotonic for the life of this registry and are never reused
    /// after a savepoint rollback.
    pub(crate) fn register_file(&self, file_path: &str) -> IcebergResult<DataFileId> {
        let mut inner = self.inner.try_borrow_mut().map_err(|_| {
            IcebergError::InvariantViolated(
                "transaction mutation registry is already borrowed",
            )
        })?;
        if let Some(&file_id) = inner.file_ids.get(file_path) {
            return Ok(file_id);
        }
        let raw_id = u32::try_from(inner.files.len()).map_err(|_| {
            IcebergError::InvariantViolated(
                "Iceberg file ID cannot be represented as u32",
            )
        })?;
        let file_id = DataFileId::try_from_raw(raw_id)?;
        let path = Rc::<str>::from(file_path);
        inner.file_ids.insert(Rc::clone(&path), file_id);
        inner.files.push(RegisteredFile {
            path,
            owners: Vec::new(),
        });
        Ok(file_id)
    }

    #[cfg(test)]
    fn file_path(&self, file_id: DataFileId) -> IcebergResult<Rc<str>> {
        self.inner
            .try_borrow()
            .map_err(|_| {
                IcebergError::InvariantViolated(
                    "transaction mutation registry is mutably borrowed",
                )
            })?
            .files
            .get(file_id.index())
            .map(|file| Rc::clone(&file.path))
            .ok_or(IcebergError::UnknownFileId {
                file_id: file_id.raw(),
            })
    }

    /// Allocate a dense owner ID for one relation-local ModifyState, binding its
    /// command ID and transaction nesting level once at session startup.
    pub(in crate::write) fn begin_modify_state(
        &self,
        command_id: pg_sys::CommandId,
        nest_level: i32,
    ) -> IcebergResult<ModifyStateId> {
        let mut inner = self.inner.try_borrow_mut().map_err(|_| {
            IcebergError::InvariantViolated(
                "transaction mutation registry is already borrowed",
            )
        })?;
        let id = ModifyStateId(inner.modify_states.len());
        inner.modify_states.push(ModifyStateMeta {
            command_id,
            nest_level,
            active: true,
        });
        Ok(id)
    }

    /// Claim a physical tuple position for `modify_state_id`.
    ///
    /// Returns the claim outcome together with whether this call created the
    /// first position entry for `(modify_state_id, file_id)`. The common case
    /// (first owner for a file) performs one `RefCell` borrow and one
    /// `RoaringBitmap` insertion with zero `contains()` probes.
    #[inline]
    pub(in crate::write) fn claim(
        &self,
        modify_state_id: ModifyStateId,
        file_id: DataFileId,
        position: u32,
    ) -> IcebergResult<(MutationClaim, bool)> {
        let mut inner = self.inner.try_borrow_mut().map_err(|_| {
            IcebergError::InvariantViolated(
                "transaction mutation registry is already borrowed",
            )
        })?;
        let RelationMutationRegistryInner {
            files,
            modify_states,
            ..
        } = &mut *inner;

        let current_meta = modify_states
            .get(modify_state_id.0)
            .filter(|meta| meta.active)
            .copied()
            .ok_or(IcebergError::InvariantViolated(
                "Iceberg ModifyState ID is unknown or rolled back",
            ))?;
        let file =
            files
                .get_mut(file_id.index())
                .ok_or(IcebergError::UnknownFileId {
                    file_id: file_id.raw(),
                })?;

        // TODO(row-claim-index): this probes every other ModifyState bitmap for
        // each row, making repeated cross-node mutations O(owner count). Keep a
        // per-file union bitmap (with a same-owner fast path) once this becomes
        // measurable; subtransaction rollback must rebuild or version that
        // union together with `owners`.
        let mut current_owner = None;
        for (index, owner) in file.owners.iter().enumerate() {
            if owner.modify_state_id == modify_state_id {
                current_owner = Some(index);
            } else if owner.positions.contains(position) {
                let modifying_command_id =
                    modify_states[owner.modify_state_id.0].command_id;
                return Ok((
                    MutationClaim::PreviouslyModified {
                        modifying_command_id,
                    },
                    false,
                ));
            }
        }

        if let Some(index) = current_owner {
            if !file.owners[index].positions.insert(position) {
                return Ok((
                    MutationClaim::PreviouslyModified {
                        modifying_command_id: current_meta.command_id,
                    },
                    false,
                ));
            }
            return Ok((MutationClaim::FirstTouch, false));
        }

        let mut positions = RoaringBitmap::new();
        let inserted = positions.insert(position);
        debug_assert!(inserted);
        file.owners.push(FileMutationOwner {
            modify_state_id,
            positions,
        });
        Ok((MutationClaim::FirstTouch, true))
    }

    /// Borrow the `(file_path, positions)` pairs recorded by `modify_state_id`
    /// across `file_ids` without moving bitmaps out of the registry.
    pub(in crate::write) fn borrow_positions<'a>(
        &'a self,
        modify_state_id: ModifyStateId,
        file_ids: &'a [DataFileId],
    ) -> IcebergResult<BorrowedDeletePositions<'a>> {
        let inner = self.inner.try_borrow().map_err(|_| {
            IcebergError::InvariantViolated(
                "transaction mutation registry is mutably borrowed",
            )
        })?;
        Ok(BorrowedDeletePositions {
            inner,
            modify_state_id,
            file_ids,
        })
    }

    pub(crate) fn rollback_to_level(&self, target_level: i32) {
        let mut inner = self.inner.borrow_mut();
        let RelationMutationRegistryInner {
            files,
            modify_states,
            ..
        } = &mut *inner;
        for meta in modify_states.iter_mut() {
            if meta.nest_level >= target_level {
                meta.active = false;
            }
        }
        for file in files {
            file.owners
                .retain(|owner| modify_states[owner.modify_state_id.0].active);
        }
        // File paths and IDs deliberately survive rollback. A later scan of
        // the same path receives the same ID; new paths never reuse old IDs.
    }

    pub(crate) fn promote_to_level(&self, from_level: i32) {
        let mut inner = self.inner.borrow_mut();
        for meta in &mut inner.modify_states {
            if meta.active && meta.nest_level >= from_level {
                meta.nest_level = from_level - 1;
            }
        }
    }

    #[cfg(test)]
    fn registered_file_count(&self) -> usize {
        self.inner.borrow().files.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_ids_are_stable_and_not_reused_after_rollback() {
        let registry = RelationMutationRegistry::default();
        let first = registry.register_file("data/a.parquet").unwrap();
        let second = registry.register_file("data/b.parquet").unwrap();
        registry.rollback_to_level(2);

        assert_eq!(registry.register_file("data/a.parquet").unwrap(), first);
        assert_eq!(registry.register_file("data/b.parquet").unwrap(), second);
        assert_eq!(registry.register_file("data/c.parquet").unwrap().raw(), 2);
        assert_eq!(registry.registered_file_count(), 3);
    }

    #[test]
    fn relation_registry_interns_each_path_once() {
        let registry = RelationMutationRegistry::default();
        let first_file = registry.register_file("data/a.parquet").unwrap();
        let second_file = registry.register_file("data/a.parquet").unwrap();
        let other_file = registry.register_file("data/b.parquet").unwrap();
        assert_eq!(first_file, second_file);
        assert_ne!(first_file, other_file);
        assert_eq!(
            registry.file_path(other_file).unwrap().as_ref(),
            "data/b.parquet"
        );
    }

    #[test]
    fn file_registry_enforces_the_17_bit_ctid_limit() {
        let registry = RelationMutationRegistry::default();
        {
            let mut inner = registry.inner.borrow_mut();
            let path = Rc::<str>::from("already-registered.parquet");
            inner.files.resize_with(MAX_DATA_FILES, || RegisteredFile {
                path: Rc::clone(&path),
                owners: Vec::new(),
            });
        }
        assert!(registry.register_file("overflow.parquet").is_err());
    }

    #[test]
    fn owner_bitmap_attributes_duplicates_to_first_command_and_lends_positions() {
        let registry = RelationMutationRegistry::default();
        let file = registry.register_file("data/a.parquet").unwrap();
        let first_owner = registry.begin_modify_state(10, 1).unwrap();
        let second_owner = registry.begin_modify_state(11, 1).unwrap();

        assert_eq!(
            registry.claim(first_owner, file, 7).unwrap(),
            (MutationClaim::FirstTouch, true)
        );
        assert_eq!(
            registry.claim(first_owner, file, 8).unwrap(),
            (MutationClaim::FirstTouch, false)
        );
        assert_eq!(
            registry.claim(first_owner, file, 7).unwrap(),
            (
                MutationClaim::PreviouslyModified {
                    modifying_command_id: 10
                },
                false,
            )
        );
        assert_eq!(
            registry.claim(second_owner, file, 7).unwrap(),
            (
                MutationClaim::PreviouslyModified {
                    modifying_command_id: 10
                },
                false,
            )
        );

        let files = [file];
        let borrowed = registry.borrow_positions(first_owner, &files).unwrap();
        let collected: Vec<_> = borrowed
            .iter()
            .map(|entry| {
                let (path, positions) = entry.unwrap();
                (path.to_owned(), positions.iter().collect::<Vec<_>>())
            })
            .collect();
        assert_eq!(collected, vec![("data/a.parquet".to_owned(), vec![7, 8])]);
        drop(borrowed);

        // Bitmap stays retained in the registry after finalization borrows it.
        assert_eq!(
            registry.claim(second_owner, file, 8).unwrap(),
            (
                MutationClaim::PreviouslyModified {
                    modifying_command_id: 10
                },
                false,
            )
        );
    }

    #[test]
    fn sibling_owners_can_modify_different_rows_in_one_file() {
        let registry = RelationMutationRegistry::default();
        let file = registry.register_file("data/a.parquet").unwrap();
        let first_owner = registry.begin_modify_state(10, 1).unwrap();
        let second_owner = registry.begin_modify_state(11, 1).unwrap();

        registry.claim(first_owner, file, 7).unwrap();
        assert_eq!(
            registry.claim(second_owner, file, 8).unwrap(),
            (MutationClaim::FirstTouch, true)
        );
    }

    #[test]
    fn subtransaction_abort_releases_owner_bitmap_but_keeps_file_id() {
        let registry = RelationMutationRegistry::default();
        let file = registry.register_file("data/a.parquet").unwrap();
        let aborted_owner = registry.begin_modify_state(10, 2).unwrap();
        registry.claim(aborted_owner, file, 7).unwrap();
        registry.rollback_to_level(2);

        let later_owner = registry.begin_modify_state(11, 1).unwrap();
        assert_eq!(
            registry.claim(later_owner, file, 7).unwrap(),
            (MutationClaim::FirstTouch, true)
        );
        assert_eq!(registry.register_file("data/a.parquet").unwrap(), file);
    }

    #[test]
    fn released_owner_survives_sibling_abort() {
        let registry = RelationMutationRegistry::default();
        let file = registry.register_file("data/a.parquet").unwrap();
        let released_owner = registry.begin_modify_state(10, 2).unwrap();
        registry.claim(released_owner, file, 7).unwrap();
        registry.promote_to_level(2);

        let aborted_owner = registry.begin_modify_state(11, 2).unwrap();
        registry.claim(aborted_owner, file, 8).unwrap();
        registry.rollback_to_level(2);

        let later_owner = registry.begin_modify_state(12, 1).unwrap();
        assert_eq!(
            registry.claim(later_owner, file, 7).unwrap(),
            (
                MutationClaim::PreviouslyModified {
                    modifying_command_id: 10
                },
                false,
            )
        );
        assert_eq!(
            registry.claim(later_owner, file, 8).unwrap(),
            (MutationClaim::FirstTouch, true)
        );
    }
}
