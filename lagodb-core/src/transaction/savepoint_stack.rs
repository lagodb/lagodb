//! LIFO savepoint-aware frame stack for utility and object-access state.

use super::current_nest_level;

#[derive(Debug)]
struct SavepointFrame<T> {
    nest_level: i32,
    value: T,
}

/// LIFO stack whose frames track PostgreSQL subtransaction nesting levels for
/// `RELEASE SAVEPOINT` reparenting and `ROLLBACK TO SAVEPOINT` pruning.
///
/// Domain callers retain ownership of their thread-local storage and
/// [`super::TransactionResource`] registration.
#[derive(Debug)]
pub struct SavepointStack<T> {
    frames: Vec<SavepointFrame<T>>,
}

impl<T> Default for SavepointStack<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> SavepointStack<T> {
    pub const fn new() -> Self {
        Self { frames: Vec::new() }
    }

    /// Push a frame tagged with PostgreSQL's active transaction nesting level.
    pub fn push(&mut self, value: T) {
        self.frames.push(SavepointFrame {
            nest_level: current_nest_level(),
            value,
        });
    }

    pub fn pop(&mut self) -> Option<T> {
        self.frames.pop().map(|frame| frame.value)
    }

    pub fn last(&self) -> Option<&T> {
        self.frames.last().map(|frame| &frame.value)
    }

    pub fn last_mut(&mut self) -> Option<&mut T> {
        self.frames.last_mut().map(|frame| &mut frame.value)
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.frames.iter().map(|frame| &frame.value)
    }

    /// Reparent frames created inside a released savepoint (`on_commit_sub`).
    pub fn promote_to_parent(&mut self, released_nest_level: i32) {
        for frame in &mut self.frames {
            if frame.nest_level >= released_nest_level {
                frame.nest_level = released_nest_level - 1;
            }
        }
    }

    /// Discard frames created inside an aborted savepoint (`on_abort_sub`).
    pub fn rollback_to(&mut self, aborted_nest_level: i32) {
        self.frames
            .retain(|frame| frame.nest_level < aborted_nest_level);
    }
}
