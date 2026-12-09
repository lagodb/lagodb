//! Command-local CREATE outcome tracking across utility and object-access hooks.

use std::cell::RefCell;
use std::rc::Rc;

use lagodb_core::transaction::{self, SavepointStack, TransactionResource};
use pgrx::pg_sys;

#[derive(Debug, Default)]
struct CreateCommandResource {
    commands: RefCell<SavepointStack<Option<pg_sys::Oid>>>,
}

thread_local! {
    static CURRENT: RefCell<Option<Rc<CreateCommandResource>>> = const { RefCell::new(None) };
}

pub(crate) struct CreateCommandStack;

impl CreateCommandStack {
    pub(crate) fn begin() {
        let resource = Self::current();
        resource.commands.borrow_mut().push(None);
    }

    pub(crate) fn has_pending() -> bool {
        CURRENT.with_borrow(|resource| {
            resource.as_ref().is_some_and(|resource| {
                resource
                    .commands
                    .borrow()
                    .last()
                    .is_some_and(Option::is_none)
            })
        })
    }

    /// Whether a command created `oid` and has not finished, so its post-hook
    /// has not written the relation's metadata. An event trigger's nested DDL
    /// can still see the relation of every command below it on the stack.
    pub(crate) fn is_creating(oid: pg_sys::Oid) -> bool {
        CURRENT.with_borrow(|resource| {
            resource.as_ref().is_some_and(|resource| {
                resource
                    .commands
                    .borrow()
                    .iter()
                    .any(|&created_relation| created_relation == Some(oid))
            })
        })
    }

    pub(crate) fn record_created(oid: pg_sys::Oid) {
        CURRENT.with_borrow(|resource| {
            let resource = resource
                .as_ref()
                .expect("relation post-create event must have command resource");
            let mut commands = resource.commands.borrow_mut();
            let command = commands
                .last_mut()
                .expect("relation post-create event must have command state");
            *command = Some(oid);
        });
    }

    pub(crate) fn finish() -> Option<pg_sys::Oid> {
        CURRENT.with_borrow(|resource| {
            let resource = resource
                .as_ref()
                .expect("successful CREATE must have command resource");
            resource
                .commands
                .borrow_mut()
                .pop()
                .expect("successful CREATE must have pre-hook state")
        })
    }

    fn current() -> Rc<CreateCommandResource> {
        CURRENT.with(|slot| {
            let mut slot = slot.borrow_mut();
            if let Some(resource) = slot.as_ref() {
                return Rc::clone(resource);
            }
            let resource = Rc::new(CreateCommandResource::default());
            transaction::register_resource(
                Rc::clone(&resource) as Rc<dyn TransactionResource>
            );
            *slot = Some(Rc::clone(&resource));
            resource
        })
    }
}

impl TransactionResource for CreateCommandResource {
    fn nest_level(&self) -> i32 {
        // The resource spans the transaction; each command owns its savepoint.
        1
    }

    fn set_nest_level(&self, _level: i32) {}

    fn on_commit(&self) {
        CURRENT.with_borrow_mut(|slot| *slot = None);
    }

    fn on_abort(&self) {
        CURRENT.with_borrow_mut(|slot| *slot = None);
    }

    fn on_prepare(&self) {
        CURRENT.with_borrow_mut(|slot| *slot = None);
    }

    fn on_commit_sub(&self, current_nest_level: i32) {
        self.commands
            .borrow_mut()
            .promote_to_parent(current_nest_level);
    }

    fn on_abort_sub(&self, current_nest_level: i32) {
        self.commands.borrow_mut().rollback_to(current_nest_level);
    }
}
