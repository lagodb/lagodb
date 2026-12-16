//! PostgreSQL latch integration for storage-service socket readiness waits.

use std::io;
use std::os::fd::BorrowedFd;
use std::time::Instant;

use lagodb_storage::{SocketInterest, SocketWait, SocketWaitContext};

use crate::backend::{PgSocketInterest, PgSocketWaitPolicy, PgSocketWaiter};

pub(super) struct PostgresSocketWait {
    waiter: PgSocketWaiter,
}

impl PostgresSocketWait {
    pub(super) const fn new() -> Self {
        Self {
            waiter: PgSocketWaiter::new(),
        }
    }
}

impl SocketWait for PostgresSocketWait {
    fn wait(
        &mut self,
        socket: BorrowedFd<'_>,
        interest: SocketInterest,
        context: SocketWaitContext,
        deadline: Option<Instant>,
    ) -> io::Result<()> {
        let interest = match interest {
            SocketInterest::Readable => PgSocketInterest::Readable,
            SocketInterest::Writable => PgSocketInterest::Writable,
        };
        // Foreground storage waits abort on pending query cancel/die while
        // interrupts are held (parallel runtime polls or transaction-end
        // callbacks) so ClientIo poisons the partial exchange and leaves the
        // interrupt pending for the holder. Cleanup requests (`delete_cleanup`)
        // disable latch delivery and bound waits strictly by their deadline.
        let policy = match context {
            SocketWaitContext::Foreground => PgSocketWaitPolicy::AbortOnHeldInterrupt,
            SocketWaitContext::Cleanup => PgSocketWaitPolicy::DisableLatch,
        };
        self.waiter.wait(socket, interest, policy, deadline)
    }
}
