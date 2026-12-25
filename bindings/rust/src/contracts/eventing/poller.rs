use std::any::Any;
#[cfg(unix)]
use std::os::fd::RawFd;

use crate::internal::PollerStorage;
use crate::{CloseError, ConfigError, SocketMonitor, Timer, ZlinkError};

pub(crate) mod private {
    pub(crate) trait Sealed {}
}

/// Poll event flag: the source is readable (a receive will not block).
pub const POLLIN: i16 = 1;
/// Poll event flag: socket-wide writable readiness is present.
///
/// For a DONTWAIT SEND or REQUEST this aggregate level hint can represent an
/// unread WRITABLE record. The binding pulls the completion queue and resumes
/// only operations whose exact token, context, and routed target match.
pub const POLLOUT: i16 = 2;
/// Poll event flag: a completion queue record is available. REQUEST uses this
/// for both WRITABLE admission retries and its terminal result; SEND
/// backpressure is resumed by WRITABLE on [`POLLOUT`].
pub const POLLCOMPLETION: i16 = 32;
/// Poll event flag: a ROUTER's selected route changed; read
/// `RouterSocket::routes_snapshot`.
pub const POLLROUTE: i16 = 64;
/// Poll event flag: outbound connection attempts changed; read
/// `connection_attempts_snapshot`.
pub const POLLCONNECT: i16 = 128;

/// A built-in socket source that can be registered with a [`Poller`].
///
/// The trait is sealed because the binding must map a source to its native
/// socket handle; custom implementations cannot provide that mapping safely.
#[allow(private_bounds)]
pub trait Pollable: Any + private::Sealed {
    /// Internal type identity used to map the built-in socket source to Core.
    #[doc(hidden)]
    fn as_any(&self) -> &dyn Any;
}

/// Source kind reported by the poller when an event fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollSourceKind {
    /// The event came from a socket or socket monitor.
    Socket,
    /// The event came from a raw file descriptor.
    Fd,
    /// The event came from a timer.
    Timer,
}

/// A single ready source reported by [`Poller::wait`].
#[derive(Debug, Clone, Copy)]
pub struct PollEvent {
    /// What kind of source fired.
    pub source_kind: PollSourceKind,
    /// The file descriptor, when the source is a raw fd. Unix only.
    #[cfg(unix)]
    pub fd: RawFd,
    /// The caller token supplied when the source was registered.
    pub slot: usize,
    /// The events that fired, as a mask of `POLL*` flags.
    pub revents: i16,
}

impl PollEvent {
    /// Returns `true` when the source is readable ([`POLLIN`] is set).
    pub fn is_readable(&self) -> bool {
        self.revents & POLLIN != 0
    }

    /// Returns `true` when the source is writable ([`POLLOUT`] is set).
    pub fn is_writable(&self) -> bool {
        self.revents & POLLOUT != 0
    }
}

impl Default for PollEvent {
    fn default() -> Self {
        Self {
            source_kind: PollSourceKind::Socket,
            #[cfg(unix)]
            fd: 0,
            slot: 0,
            revents: 0,
        }
    }
}

/// A raw poll descriptor: a file descriptor, the events to watch, and the
/// events that fired. Unix only.
#[cfg(unix)]
#[derive(Clone, Copy)]
pub struct PollItem {
    /// The file descriptor to poll.
    pub fd: RawFd,
    /// The events to watch for, as a mask of `POLL*` flags.
    pub events: i16,
    /// The events that fired, as a mask of `POLL*` flags.
    pub revents: i16,
}

/// Poller for monitoring socket and monitor readiness, file descriptors, and timers.
pub struct Poller {
    pub(crate) inner: Box<PollerStorage>,
}

impl Poller {
    /// Creates an empty poller. The caller owns it and releases it on drop.
    pub fn new() -> Result<Self, ConfigError> {
        PollerStorage::new_poller()
    }

    /// Destroys the poller. A native `EBUSY` leaves it available for a later close.
    pub fn close(&mut self) -> Result<(), CloseError> {
        self.inner.close()
    }

    /// Registers `socket` to be watched for `events`; `slot` is a caller token
    /// echoed back in the matching [`PollEvent`].
    ///
    /// Register both [`crate::POLLOUT`] and [`crate::POLLCOMPLETION`] when this poller owns
    /// progress for managed SEND admission or REQUEST admission/reply stages.
    pub fn add_socket(
        &self,
        socket: &dyn Pollable,
        events: i16,
        slot: usize,
    ) -> Result<(), ConfigError> {
        self.inner.add_socket(socket, events, slot)
    }

    /// Modifies the event mask for a previously added socket.
    ///
    /// Adding or removing [`crate::POLLCOMPLETION`] transfers the socket completion
    /// drain owner atomically with the native registration change. Register
    /// [`crate::POLLOUT`] with it when this poller drives backpressured SEND or REQUEST
    /// futures.
    pub fn modify_socket(&self, socket: &dyn Pollable, events: i16) -> Result<(), ConfigError> {
        self.inner.modify_socket(socket, events)
    }

    /// Remove a socket from the poller.
    pub fn remove_socket(&self, socket: &dyn Pollable) -> Result<(), ConfigError> {
        self.inner.remove_socket(socket)
    }

    /// Registers a socket monitor for readable events; `slot` is echoed back
    /// in the matching [`PollEvent`]. Only [`crate::POLLIN`] is valid for monitors.
    pub fn add_monitor(
        &self,
        monitor: &SocketMonitor,
        events: i16,
        slot: usize,
    ) -> Result<(), ConfigError> {
        self.inner.add_monitor(monitor, events, slot)
    }

    /// Modifies a previously added socket monitor. Only [`crate::POLLIN`] is valid.
    pub fn modify_monitor(&self, monitor: &SocketMonitor, events: i16) -> Result<(), ConfigError> {
        self.inner.modify_monitor(monitor, events)
    }

    /// Removes a socket monitor from the poller.
    pub fn remove_monitor(&self, monitor: &SocketMonitor) -> Result<(), ConfigError> {
        self.inner.remove_monitor(monitor)
    }

    /// Registers `timer`; its expirations surface as poll events tagged with
    /// `slot`.
    pub fn add_timer(&self, timer: &Timer, slot: usize) -> Result<(), ConfigError> {
        self.inner.add_timer(timer, slot)
    }

    /// Unregisters `timer`.
    pub fn remove_timer(&self, timer: &Timer) -> Result<(), ConfigError> {
        self.inner.remove_timer(timer)
    }

    /// Waits up to `timeout_ms` milliseconds for sources to become ready,
    /// writing up to `events.len()` results into `events`; a negative timeout
    /// blocks indefinitely. Returns the number of ready sources written.
    /// Before returning a socket's [`crate::POLLOUT`] or [`crate::POLLCOMPLETION`] event,
    /// the owning poller pulls completion records through NO_DATA so matching
    /// WRITABLE waiters can retry and admitted REQUEST waiters can receive
    /// their reply or terminal result. Native wait failures retain Core's
    /// configuration result; completion drain failures are receive errors.
    pub fn wait(&self, events: &mut [PollEvent], timeout_ms: i64) -> Result<usize, ZlinkError> {
        self.inner.wait(events, timeout_ms)
    }

    /// Returns the number of registered sources, or Core's configuration error.
    pub fn size(&self) -> Result<i32, ConfigError> {
        self.inner.size()
    }
}

/// Raw file descriptor sources. Unix only.
#[cfg(unix)]
impl Poller {
    /// Registers raw file descriptor `fd` to be watched for `events`; `slot` is
    /// echoed back in the matching [`PollEvent`].
    pub fn add_fd(&self, fd: RawFd, events: i16, slot: usize) -> Result<(), ConfigError> {
        self.inner.add_fd(fd, events, slot)
    }

    /// Changes the watched events for an already-registered file descriptor.
    pub fn modify_fd(&self, fd: RawFd, events: i16) -> Result<(), ConfigError> {
        self.inner.modify_fd(fd, events)
    }

    /// Unregisters file descriptor `fd`.
    pub fn remove_fd(&self, fd: RawFd) -> Result<(), ConfigError> {
        self.inner.remove_fd(fd)
    }
}

/// Polls the file descriptors in `items` and fills their readiness flags. Unix only.
#[cfg(unix)]
pub fn poll(items: &mut [PollItem], timeout_ms: i64) -> Result<i32, crate::ConfigError> {
    PollerStorage::poll(items, timeout_ms)
}
