//! Text rendering of an error together with its `source` chain.

use std::error::Error as StdError;
use std::fmt::{self, Display, Formatter};
use std::iter;

/// Renders an error followed by each `source`: `error: cause: cause`, or one
/// layer per line with the alternate flag (`{:#}`).
///
/// This is the one walk of a plain `source` chain, shared by the PostgreSQL
/// report assembler's untyped DETAIL and by text sinks such as log lines and
/// persisted error text. Each layer's `Display` is written once and nothing is
/// deduplicated: a layer that also renders its source in its own `Display`
/// makes that cause appear twice. A LagoDB error type should therefore leave
/// its source out of its `Display`; a third-party type is adapted only where
/// an adaptation point already exists for it. A layer's `Display` may itself
/// span lines, as a captured PostgreSQL report's does.
#[derive(Clone, Copy)]
pub struct ErrorChain<'a>(&'a dyn StdError);

impl<'a> ErrorChain<'a> {
    #[inline]
    pub fn new(error: &'a dyn StdError) -> Self {
        Self(error)
    }

    /// The `source` chain below `error`, nearest cause first.
    pub fn causes<E>(error: &E) -> impl Iterator<Item = &(dyn StdError + 'static)>
    where
        E: StdError + ?Sized,
    {
        iter::successors(error.source(), |&cause| cause.source())
    }
}

impl Display for ErrorChain<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let separator = if formatter.alternate() { "\n" } else { ": " };
        // Layers render with default flags: `{:#}` selects this chain's
        // layout and must not change how a layer formats itself.
        write!(formatter, "{}", self.0)?;
        for cause in Self::causes(self.0) {
            write!(formatter, "{separator}{cause}")?;
        }
        Ok(())
    }
}
