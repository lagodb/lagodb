//! PostgreSQL-integrated socket readiness waits.

use std::ffi::{c_int, c_long};
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, RawFd};
use std::ptr::{self, NonNull};
use std::time::Instant;

use pgrx::{check_for_interrupts, pg_sys};

use super::{
    BackendLatch, BackendProcess, ExtensionWaitEvent, ExternalFdReservation,
};

/// Socket readiness direction waited on by [`PgSocketWaiter`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PgSocketInterest {
    Readable,
    Writable,
}

/// How [`PgSocketWaiter`] responds to `MyLatch` wakeups during a socket wait.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PgSocketWaitPolicy {
    /// Foreground wait that services PostgreSQL interrupts normally. When
    /// interrupts are held, preserves any dropped latch and aborts the wait
    /// with [`io::ErrorKind::ConnectionAborted`] if a cancel or termination
    /// request is pending.
    AbortOnHeldInterrupt,
    /// Wait that services PostgreSQL interrupts normally when unheld, and
    /// uses `poll(2)` without touching `MyLatch` or `WaitEventSet` when
    /// interrupts are held (such as during `XACT_EVENT_COMMIT` best-effort
    /// publication), so held-interrupt I/O avoids extra wait FDs and cannot
    /// raise PostgreSQL `ERROR`.
    PreserveHeldInterrupt,
    /// Cleanup wait with latch delivery disabled, using `poll(2)` bounded
    /// solely by the caller's deadline and postmaster death.
    DisableLatch,
}

/// Reusable PostgreSQL socket readiness waiter bound to one socket generation
/// on the owning backend thread.
///
/// Latch-aware foreground waits lazily create and reuse one `WaitEventSet`
/// across waits for the same open descriptor. Latchless cleanup and
/// held-interrupt continuation waits use `poll(2)` directly without creating a
/// `WaitEventSet`. Callers must drop this waiter before closing the registered
/// descriptor.
pub struct PgSocketWaiter {
    // Backend-local PostgreSQL state: must be used and dropped on the backend
    // thread that created its event set.
    event_set: Option<PgWaitEventSet>,
}

impl Default for PgSocketWaiter {
    fn default() -> Self {
        Self::new()
    }
}

impl PgSocketWaiter {
    pub const fn new() -> Self {
        Self { event_set: None }
    }

    /// Wait until `socket` satisfies `interest`, `deadline` expires, or
    /// `policy` aborts or unwinds on a PostgreSQL interrupt.
    ///
    /// Every call on one waiter must pass the same open descriptor generation,
    /// and the waiter must be dropped before that descriptor is closed.
    pub fn wait(
        &mut self,
        socket: BorrowedFd<'_>,
        interest: PgSocketInterest,
        policy: PgSocketWaitPolicy,
        deadline: Option<Instant>,
    ) -> io::Result<()> {
        if Self::should_wait_without_latch(policy) {
            return Self::wait_without_latch(socket, interest, deadline);
        }

        let socket_fd = socket.as_raw_fd();
        if self.event_set.is_none() {
            self.event_set = Some(PgWaitEventSet::new(socket_fd, interest)?);
        }
        let event_set = self
            .event_set
            .as_mut()
            .expect("event set was initialized above");
        event_set.configure_interest(interest);
        let mut dropped_latch = BackendLatch::preserve_dropped_latch();

        loop {
            let timeout = Self::timeout_millis(deadline)?;
            let Some(occurred) = event_set.wait(c_long::from(timeout)) else {
                if deadline.is_some_and(|deadline| Instant::now() < deadline) {
                    continue;
                }
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "PostgreSQL socket wait timed out",
                ));
            };

            if occurred & pg_sys::WL_LATCH_SET != 0 {
                // SAFETY: the event set only reports a latch registered to the
                // current backend, and the wait has already stopped sleeping.
                unsafe {
                    pg_sys::ResetLatch(event_set.latch().as_ptr());
                }
                let interrupts_held = BackendProcess::interrupts_held();
                if interrupts_held {
                    // The holder services this wakeup once its hold ends, so
                    // PostgreSQL's dropped-latch protocol sets the latch again
                    // on every exit path.
                    dropped_latch.mark_dropped();
                }
                if policy == PgSocketWaitPolicy::AbortOnHeldInterrupt
                    && interrupts_held
                    && BackendProcess::query_interrupt_pending()
                {
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionAborted,
                        "PostgreSQL socket wait deferred an interrupt",
                    ));
                }
                check_for_interrupts();
            }
            if occurred & event_set.socket_event() != 0 {
                return Ok(());
            }
        }
    }

    fn should_wait_without_latch(policy: PgSocketWaitPolicy) -> bool {
        match policy {
            PgSocketWaitPolicy::DisableLatch => true,
            PgSocketWaitPolicy::PreserveHeldInterrupt => {
                BackendProcess::interrupts_held()
            }
            PgSocketWaitPolicy::AbortOnHeldInterrupt => false,
        }
    }

    /// Wait on `socket` and PostgreSQL's postmaster-death pipe via `poll(2)`,
    /// matching PostgreSQL's `WAIT_USE_POLL` behavior without allocating a
    /// `WaitEventSet` or touching `MyLatch`.
    ///
    /// This keeps post-commit publication (`XACT_EVENT_COMMIT`) and
    /// `DisableLatch` cleanup free of extra epoll/kqueue external FDs,
    /// `TopMemoryContext` allocations, and unrecoverable PG `elog(ERROR)` paths.
    fn wait_without_latch(
        socket: BorrowedFd<'_>,
        interest: PgSocketInterest,
        deadline: Option<Instant>,
    ) -> io::Result<()> {
        let socket_events = match interest {
            PgSocketInterest::Readable => libc::POLLIN,
            PgSocketInterest::Writable => libc::POLLOUT,
        };
        // SAFETY: `IsUnderPostmaster` is immutable after backend startup.
        let watch_postmaster = unsafe { pg_sys::IsUnderPostmaster };
        let postmaster_fd = if watch_postmaster {
            // SAFETY: PostgreSQL creates the postmaster death watch pipe before
            // running backends and keeps it open for the backend's lifetime.
            unsafe {
                pg_sys::postmaster_alive_fds[pg_sys::POSTMASTER_FD_WATCH as usize]
            }
        } else {
            -1
        };
        let mut pollfds = [
            libc::pollfd {
                fd: socket.as_raw_fd(),
                events: socket_events,
                revents: 0,
            },
            libc::pollfd {
                fd: postmaster_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let nfds = if watch_postmaster { 2 } else { 1 };
        let _wait_guard = ExtensionWaitEvent::GENERIC.enter();

        loop {
            let timeout = Self::timeout_millis(deadline)?;
            for pollfd in &mut pollfds[..nfds] {
                pollfd.revents = 0;
            }
            // SAFETY: `pollfds[..nfds]` holds valid descriptors that stay open
            // for the duration of this call.
            let ready = unsafe {
                libc::poll(pollfds.as_mut_ptr(), nfds as libc::nfds_t, timeout)
            };
            if ready < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }
            if ready == 0 {
                if deadline.is_some_and(|deadline| Instant::now() < deadline) {
                    continue;
                }
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "PostgreSQL socket wait timed out",
                ));
            }

            if watch_postmaster
                && pollfds[1].revents
                    & (libc::POLLIN | libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)
                    != 0
            {
                // Mirror PostgreSQL's `WAIT_USE_POLL` check against spurious
                // wakeups before exiting on postmaster death.
                // SAFETY: `IsUnderPostmaster` is true and this runs on the
                // backend main thread.
                if !unsafe { pg_sys::PostmasterIsAliveInternal() } {
                    BackendProcess::exit(1);
                }
            }

            if pollfds[0].revents
                & (socket_events | libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)
                != 0
            {
                return Ok(());
            }
        }
    }

    fn timeout_millis(deadline: Option<Instant>) -> io::Result<c_int> {
        let Some(deadline) = deadline else {
            return Ok(-1);
        };
        let remaining =
            deadline
                .checked_duration_since(Instant::now())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "PostgreSQL socket wait timed out",
                    )
                })?;
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "PostgreSQL socket wait timed out",
            ));
        }
        let round_up =
            u128::from(!remaining.subsec_nanos().is_multiple_of(1_000_000));
        let millis = remaining.as_millis().saturating_add(round_up);
        // Both `poll(2)` and `WaitEventSetWait` require a finite timeout that
        // fits in a signed `int`.
        let millis = millis.min(c_int::MAX as u128);
        Ok(millis as c_int)
    }
}

struct PgWaitEventSet {
    raw: NonNull<pg_sys::WaitEventSet>,
    socket_pos: c_int,
    socket_event: u32,
    latch: NonNull<pg_sys::Latch>,
}

impl PgWaitEventSet {
    fn new(socket_fd: RawFd, interest: PgSocketInterest) -> io::Result<Self> {
        let latch = Self::current_latch()?;
        // `CreateWaitEventSet` allocates in `TopMemoryContext` before calling
        // `AcquireExternalFD()`, and raises `elog(ERROR)` if the backend's
        // external FD budget is exhausted. Probe that backend-local budget
        // first so exhaustion returns a recoverable `io::Error` without
        // leaking `TopMemoryContext` memory.
        let probe = ExternalFdReservation::try_acquire().ok_or_else(|| {
            io::Error::other("PostgreSQL external file descriptor budget exhausted")
        })?;
        drop(probe);
        // A NULL ResourceOwner, or TopMemoryContext where PostgreSQL 15 and 16
        // take a context instead, gives the set session lifetime.
        #[cfg(any(feature = "pg15", feature = "pg16"))]
        let owner = unsafe { pg_sys::TopMemoryContext };
        #[cfg(any(feature = "pg17", feature = "pg18"))]
        let owner = ptr::null_mut();
        // SAFETY: PostgreSQL owns the allocation and either returns a live
        // opaque pointer or raises ERROR through pgrx's guarded FFI boundary.
        let raw = NonNull::new(unsafe { pg_sys::CreateWaitEventSet(owner, 3) })
            .expect("PostgreSQL CreateWaitEventSet never returns NULL");
        let socket_event = Self::socket_event_for(interest);
        let mut event_set = Self {
            raw,
            socket_pos: 0,
            socket_event,
            latch,
        };

        // PgWaitEventSet owns `raw` from here, so an ERROR from any registration
        // unwinds through its Drop. Capacity three covers the backend latch,
        // postmaster death, and this generation's socket.
        // SAFETY: socket_fd stays open for the generation, and every pointer is
        // valid for the call.
        unsafe {
            pg_sys::AddWaitEventToSet(
                event_set.raw.as_ptr(),
                pg_sys::WL_LATCH_SET,
                pg_sys::PGINVALID_SOCKET,
                latch.as_ptr(),
                ptr::null_mut(),
            );
            if pg_sys::IsUnderPostmaster {
                pg_sys::AddWaitEventToSet(
                    event_set.raw.as_ptr(),
                    pg_sys::WL_EXIT_ON_PM_DEATH,
                    pg_sys::PGINVALID_SOCKET,
                    ptr::null_mut(),
                    ptr::null_mut(),
                );
            }
            event_set.socket_pos = pg_sys::AddWaitEventToSet(
                event_set.raw.as_ptr(),
                socket_event,
                socket_fd,
                ptr::null_mut(),
                ptr::null_mut(),
            );
        }

        Ok(event_set)
    }

    fn configure_interest(&mut self, interest: PgSocketInterest) {
        let socket_event = Self::socket_event_for(interest);
        if socket_event != self.socket_event {
            // SAFETY: socket_pos identifies the socket registered by new(), and
            // the descriptor stays open for this connection generation.
            unsafe {
                pg_sys::ModifyWaitEvent(
                    self.raw.as_ptr(),
                    self.socket_pos,
                    socket_event,
                    ptr::null_mut(),
                );
            }
            self.socket_event = socket_event;
        }
    }

    fn wait(&mut self, timeout: c_long) -> Option<u32> {
        let mut occurred = pg_sys::WaitEvent::default();
        // SAFETY: raw owns a live event set, occurred has space for one event,
        // and timeout is either -1 or a nonnegative value capped to INT_MAX.
        let count = unsafe {
            pg_sys::WaitEventSetWait(
                self.raw.as_ptr(),
                timeout,
                &mut occurred,
                1,
                pg_sys::PG_WAIT_EXTENSION,
            )
        };
        (count != 0).then_some(occurred.events)
    }

    const fn latch(&self) -> NonNull<pg_sys::Latch> {
        self.latch
    }

    const fn socket_event(&self) -> u32 {
        self.socket_event
    }

    const fn socket_event_for(interest: PgSocketInterest) -> u32 {
        match interest {
            PgSocketInterest::Readable => pg_sys::WL_SOCKET_READABLE,
            PgSocketInterest::Writable => pg_sys::WL_SOCKET_WRITEABLE,
        }
    }

    fn current_latch() -> io::Result<NonNull<pg_sys::Latch>> {
        // SAFETY: MyLatch is backend-local state initialized by PostgreSQL.
        NonNull::new(unsafe { pg_sys::MyLatch }).ok_or_else(|| {
            io::Error::other("PostgreSQL backend latch is not initialized")
        })
    }
}

impl Drop for PgWaitEventSet {
    fn drop(&mut self) {
        // SAFETY: raw was returned by CreateWaitEventSet and this RAII object
        // owns the only call to FreeWaitEventSet for it.
        unsafe {
            pg_sys::FreeWaitEventSet(self.raw.as_ptr());
        }
    }
}
