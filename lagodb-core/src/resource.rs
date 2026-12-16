//! ResourceOwner-scoped cleanup callbacks.
//!
//! This module intentionally mirrors PostgreSQL's `ResourceOwner` release
//! callback mechanism (`RegisterResourceReleaseCallback`), not PostgreSQL's
//! transaction callback mechanism.  PostgreSQL uses `ResourceOwner`
//! for query/owner-lifespan resources and is released through
//! `ResourceOwnerRelease(phase, isCommit, isTopLevel)`, while xact/subxact
//! callbacks are separate transaction-event notifications registered via
//! `RegisterXactCallback` and `RegisterSubXactCallback`.
//!
//! Keep this separate from [`crate::transaction`].  Transaction callbacks are
//! appropriate for transaction-scoped state that needs pre-commit, commit,
//! abort, or savepoint event handling. ResourceOwner callbacks are appropriate
//! for frame-, portal-, executor-, or other owner-scoped resources whose normal
//! completion callback can be omitted after pgrx has unwound Rust and returned
//! an ERROR to PostgreSQL, such as mutation or COPY state.
//!
//! Transaction cleanup can also transfer already-committed, owned work here
//! for execution after the top-level owner releases locks.
//! That is expected cleanup, separate from the leak fallback below; transaction
//! outcome and savepoint ownership remain the transaction module's concern.
//! Its independent ResourceOwner callback also runs for transactions committed
//! during backend exit, including PostgreSQL's temporary-table deletion.
//!
//! # Example
//!
//! ```rust,no_run
//! use lagodb_core::resource::{remember_resource, forget_resource};
//!
//! // In some operation
//! let handle = remember_resource(|| {
//!     // Cleanup logic
//!     println!("Cleaning up resource");
//! });
//!
//! // If operation succeeds
//! forget_resource(handle);
//! ```

use std::cell::{Cell, RefCell};
use std::panic::AssertUnwindSafe;

use pgrx::pg_sys;
use pgrx::{PgTryBuilder, pg_guard};

use crate::diag::{PgErrorReport, report_warning};

mod cleanup_suppression;
mod committed_cleanup;

pub use cleanup_suppression::{pg_cleanup_suppressed, without_pg_cleanup};
pub use committed_cleanup::CommittedCleanup;

/// A handle to a registered resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ResourceHandle(u64);

struct ResourceEntry {
    id: u64,
    owner: pg_sys::ResourceOwner,
    callback: Box<dyn FnOnce() + 'static>,
}

thread_local! {
    static RESOURCES: RefCell<Vec<ResourceEntry>> = const { RefCell::new(Vec::new()) };
    static NEXT_ID: Cell<u64> = const { Cell::new(1) };
    static CALLBACK_REGISTERED: Cell<bool> = const { Cell::new(false) };
}

/// Register a resource release callback.
///
/// The callback will be called when the captured current `ResourceOwner` is
/// released, unless `forget_resource` is called first.
///
/// This is for logical cleanup of owner-scoped resources such as open handles
/// or in-flight sessions when PostgreSQL cleanup omits their normal completion
/// callback. Physical allocation lifetime remains a MemoryContext concern.
///
/// During transaction commit, a resource that has not been forgotten still
/// runs and logs a resource-leak warning if explicit cleanup was expected.
/// Owner fallback callbacks are skipped during backend process exit; this
/// policy does not apply to normal committed transaction cleanup.
///
/// Callbacks registered here run only in PostgreSQL's
/// `RESOURCE_RELEASE_AFTER_LOCKS` phase, while PostgreSQL holds interrupts.
/// They must therefore be bounded, best-effort, and idempotent; they must not
/// invoke PostgreSQL APIs that can raise `ERROR`, and must not depend on
/// relation locks, a live snapshot, executor borrows, or another resource owned
/// by the releasing owner. A MemoryContext destructor may have consumed shared
/// cleanup state first, so the callback must also tolerate an already-released
/// resource. Resources that require commit, abort, or savepoint semantics
/// belong in a [`crate::transaction::TransactionResource`] instead.
///
/// # Panics
///
/// Panics when PostgreSQL's `CurrentResourceOwner` is null. PostgreSQL uses a
/// null current owner outside a transaction and inside a failed transaction.
/// An auxiliary-process `ResourceOwner` satisfies this precondition; the
/// caller does not need to be in a user transaction.
pub fn remember_resource<F>(callback: F) -> ResourceHandle
where
    F: FnOnce() + 'static,
{
    init_resource_manager();

    // Capture the current resource owner.
    let owner = unsafe { pg_sys::CurrentResourceOwner };

    if owner.is_null() {
        panic!(
            "remember_resource requires PostgreSQL's CurrentResourceOwner to be set"
        );
    }

    // Generate a unique ID
    let id = NEXT_ID.with(|n| {
        let current = n.get();
        n.set(current + 1);
        current
    });
    let handle = ResourceHandle(id);

    RESOURCES.with(|resources| {
        resources.borrow_mut().push(ResourceEntry {
            id,
            owner,
            callback: Box::new(callback),
        });
    });

    handle
}

/// Forget a registered resource.
///
/// Returns `true` if the resource was found and forgotten.
/// Returns `false` if the resource was not found (already triggered or never existed).
pub fn forget_resource(handle: ResourceHandle) -> bool {
    RESOURCES.with(|resources| {
        let mut vec = resources.borrow_mut();
        if let Some(pos) = vec.iter().position(|e| e.id == handle.0) {
            vec.swap_remove(pos);
            true
        } else {
            false
        }
    })
}

/// Initialize the resource manager callback.
///
/// This should be called in `_PG_init` or whenever the extension is initialized.
/// Safe to call multiple times.
pub fn init_resource_manager() {
    CALLBACK_REGISTERED.with(|registered| {
        if registered.get() {
            return;
        }

        // PG prepends callbacks. Register normal cleanup first so owner
        // fallback retains its existing order before committed deletion.
        CommittedCleanup::register_callback();

        unsafe {
            pg_sys::RegisterResourceReleaseCallback(
                Some(release_resource_callback),
                std::ptr::null_mut(),
            );
        }

        registered.set(true);
    });
}

/// usage: `release_resource_callback(phase, is_commit, is_top_level, arg)`
#[pg_guard]
unsafe extern "C-unwind" fn release_resource_callback(
    phase: pg_sys::ResourceReleasePhase::Type,
    is_commit: bool,
    is_top_level: bool,
    _arg: *mut std::ffi::c_void,
) {
    // Only process during post-lock phase, similar to C++ implementation
    if phase != pg_sys::ResourceReleasePhase::RESOURCE_RELEASE_AFTER_LOCKS {
        return;
    }

    // This exit policy applies only to forgotten owner-scoped resources.
    // Committed cleanup has an independent callback, including at backend exit.
    // SAFETY: proc_exit_inprogress is a PostgreSQL global variable
    if unsafe { pg_sys::proc_exit_inprogress } {
        return;
    }

    // SAFETY: CurrentResourceOwner is set by PostgreSQL during transaction
    let current_owner = unsafe { pg_sys::CurrentResourceOwner };

    if is_commit && !is_top_level {
        let parent = unsafe { pg_sys::ResourceOwnerGetParent(current_owner) };
        if !parent.is_null() {
            RESOURCES.with(|resources| {
                for entry in resources.borrow_mut().iter_mut() {
                    if entry.owner == current_owner {
                        entry.owner = parent;
                    }
                }
            });
        }
        return;
    }

    // Extract matching resources in a single pass to avoid double borrowing
    // RefCell during callback execution.
    let to_execute: Vec<(u64, Box<dyn FnOnce() + 'static>)> =
        RESOURCES.with(|resources| {
            let mut vec = resources.borrow_mut();
            let mut extracted = Vec::new();
            let mut i = 0;
            while i < vec.len() {
                if vec[i].owner == current_owner {
                    let entry = vec.swap_remove(i);
                    extracted.push((entry.id, entry.callback));
                } else {
                    i += 1;
                }
            }
            extracted
        });

    for (id, callback) in to_execute {
        if is_commit {
            // Warn when a resource was not explicitly released on success.
            report_warning(format_args!(
                "resource leak detected for resource handle {:?} (owner={:?})",
                id, current_owner
            ));
        }

        PgTryBuilder::new(AssertUnwindSafe(move || {
            callback();
        }))
        .catch_others(|err| {
            report_warning(format_args!(
                "error during resource cleanup for handle {:?}: {}",
                id,
                PgErrorReport::from_caught(err).message(),
            ));
        })
        .execute();
    }
}
