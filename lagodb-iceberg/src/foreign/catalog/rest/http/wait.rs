//! Maps ureq timeouts and socket readiness waits onto [`PgSocketWaiter`].

use std::io;
use std::os::fd::BorrowedFd;
use std::time::Instant;

use lagodb_core::backend::{PgSocketInterest, PgSocketWaitPolicy, PgSocketWaiter};
use ureq::unversioned::transport::NextTimeout;
use ureq::unversioned::transport::time::Duration;
use ureq::{Error, Timeout};

/// One ureq operation's absolute deadline paired with its timeout reason.
#[derive(Clone, Copy)]
pub(super) struct HttpTimeout {
    deadline: Option<Instant>,
    reason: Timeout,
}

impl HttpTimeout {
    pub(super) fn from_next(timeout: NextTimeout) -> Self {
        let deadline = match timeout.after {
            Duration::NotHappening => None,
            Duration::Exact(duration) => Instant::now().checked_add(duration),
        };
        Self {
            deadline,
            reason: timeout.reason,
        }
    }

    pub(super) const fn global(deadline: Option<Instant>) -> Self {
        Self {
            deadline,
            reason: Timeout::Global,
        }
    }

    pub(super) fn check(self) -> Result<(), Error> {
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            Err(Error::Timeout(self.reason))
        } else {
            Ok(())
        }
    }

    pub(super) fn wait_socket(
        self,
        waiter: &mut PgSocketWaiter,
        socket: BorrowedFd<'_>,
        interest: PgSocketInterest,
    ) -> Result<(), Error> {
        waiter
            .wait(
                socket,
                interest,
                PgSocketWaitPolicy::PreserveHeldInterrupt,
                self.deadline,
            )
            .map_err(|error| {
                if error.kind() == io::ErrorKind::TimedOut {
                    Error::Timeout(self.reason)
                } else {
                    Error::Io(error)
                }
            })
    }
}
