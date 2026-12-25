use std::ffi::{c_long, c_void};
#[cfg(unix)]
use std::os::fd::RawFd;
use std::sync::Arc;

use crate::contracts::errors::errors::{CloseError, ConfigError, ZlinkError};
#[cfg(unix)]
use crate::contracts::eventing::poller::PollItem;
use crate::contracts::eventing::poller::{
    POLLCOMPLETION, PollEvent, PollSourceKind, Pollable, Poller,
};
use crate::internal::PollerStorage;
use crate::runtime::errors::native_errors::{
    check_close_rc, check_config_rc, config_result_from_native, last_errno,
};
use crate::runtime::native::ffi;
use crate::{SocketMonitor, Timer};

impl PollerStorage {
    pub(crate) fn new_poller() -> Result<Poller, ConfigError> {
        let handle = unsafe { ffi::zlink_poller_new() };
        if handle.is_null() {
            return Err(crate::contracts::errors::errors::ConfigError::new(
                crate::contracts::errors::errors::ConfigResult::InvalidArgument,
                last_errno(),
            ));
        }
        Ok(Poller {
            inner: Box::new(PollerStorage {
                handle,
                sockets: Default::default(),
                raw_events: std::cell::Cell::new(Vec::new()),
            }),
        })
    }

    pub(crate) fn close(&mut self) -> Result<(), CloseError> {
        if self.handle.is_null() {
            return Ok(());
        }
        check_close_rc(unsafe { ffi::zlink_poller_destroy(&mut self.handle) })?;
        let owner = self as *const Self as usize;
        let registered = self.sockets.take();
        for completion in registered.values() {
            completion.release_public(owner);
        }
        Ok(())
    }

    pub(crate) fn add_socket(
        &self,
        socket: &dyn Pollable,
        events: i16,
        slot: usize,
    ) -> Result<(), ConfigError> {
        self.change_socket(socket, events, |handle| unsafe {
            ffi::zlink_poller_add(self.handle, handle, slot as *mut c_void, events)
        })
    }

    pub(crate) fn modify_socket(
        &self,
        socket: &dyn Pollable,
        events: i16,
    ) -> Result<(), ConfigError> {
        self.change_socket(socket, events, |handle| unsafe {
            ffi::zlink_poller_modify(self.handle, handle, events)
        })
    }

    pub(crate) fn remove_socket(&self, socket: &dyn Pollable) -> Result<(), ConfigError> {
        self.change_socket(socket, 0, |handle| unsafe {
            ffi::zlink_poller_remove(self.handle, handle)
        })
    }

    // Core decides conflicts and Busy. Only completion registrations need
    // binding state, and a failed native change never publishes a snapshot.
    fn change_socket(
        &self,
        socket: &dyn Pollable,
        events: i16,
        change: impl FnOnce(*mut c_void) -> i32,
    ) -> Result<(), ConfigError> {
        let (handle, completion) = pollable_registration(socket)?;
        let apply = || check_config_rc(change(handle));
        let Some(completion) = completion else {
            return apply();
        };
        let owner = self as *const Self as usize;
        let key = handle as usize;
        let previous = if events & POLLCOMPLETION != 0 {
            completion.acquire_public_with(owner, apply)?;
            Arc::make_mut(&mut self.sockets.borrow_mut()).insert(key, completion)
        } else if self.sockets.borrow().contains_key(&key) {
            completion.release_public_with(owner, apply)?;
            Arc::make_mut(&mut self.sockets.borrow_mut()).remove(&key)
        } else {
            apply()?;
            None
        };
        // Release the RefCell borrow before dropping the previous owner.
        drop(previous);
        Ok(())
    }

    pub(crate) fn add_monitor(
        &self,
        monitor: &SocketMonitor,
        events: i16,
        slot: usize,
    ) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_poller_add(
                self.handle,
                monitor_native_handle(monitor),
                slot as *mut c_void,
                events,
            )
        })
    }

    pub(crate) fn modify_monitor(
        &self,
        monitor: &SocketMonitor,
        events: i16,
    ) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_poller_modify(self.handle, monitor_native_handle(monitor), events)
        })
    }

    pub(crate) fn remove_monitor(&self, monitor: &SocketMonitor) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_poller_remove(self.handle, monitor_native_handle(monitor))
        })
    }

    pub(crate) fn add_timer(&self, timer: &Timer, slot: usize) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_poller_add_timer(self.handle, timer.inner.handle, slot as *mut c_void)
        })
    }

    pub(crate) fn remove_timer(&self, timer: &Timer) -> Result<(), ConfigError> {
        check_config_rc(unsafe { ffi::zlink_poller_remove_timer(self.handle, timer.inner.handle) })
    }

    /// Wait for events on any registered source.
    ///
    /// `timeout_ms`: -1 = block indefinitely, 0 = return immediately,
    /// positive = timeout in milliseconds.
    ///
    /// Returns the number of entries written to `events`.
    pub(crate) fn wait(
        &self,
        events: &mut [PollEvent],
        timeout_ms: i64,
    ) -> Result<usize, ZlinkError> {
        let registered = self.sockets.borrow().clone();
        let mut raw_events = self.raw_events.take();
        if raw_events.len() < events.len() {
            raw_events.resize(
                events.len(),
                ffi::zlink_poller_event_t {
                    source_kind: ffi::zlink_poller_source_kind_t::ZLINK_POLLER_SOURCE_SOCKET,
                    socket: std::ptr::null_mut(),
                    fd: 0,
                    timer: std::ptr::null_mut(),
                    user_data: std::ptr::null_mut(),
                    events: 0,
                },
            );
        }
        let mut result = ffi::zlink_config_result_t::ZLINK_CONFIG_OK;
        let rc = unsafe {
            ffi::zlink_poller_wait(
                self.handle,
                raw_events.as_mut_ptr(),
                events.len() as i32,
                native_timeout(timeout_ms),
                &mut result,
            )
        };
        if rc < 0 {
            let errno = last_errno();
            return Err(ConfigError::new(config_result_from_native(result), errno).into());
        }
        let mut written = 0usize;
        for src in raw_events.iter().take(rc as usize) {
            let mut revents = src.events;
            if revents & (crate::POLLOUT | POLLCOMPLETION) != 0 {
                if let Some(completion) = registered.get(&(src.socket as usize)) {
                    if completion.drain(self as *const Self as usize)? == 0 {
                        revents &= !POLLCOMPLETION;
                    }
                }
            }
            if revents == 0 {
                continue;
            }
            events[written] = PollEvent {
                source_kind: match src.source_kind {
                    ffi::zlink_poller_source_kind_t::ZLINK_POLLER_SOURCE_FD => PollSourceKind::Fd,
                    ffi::zlink_poller_source_kind_t::ZLINK_POLLER_SOURCE_TIMER => {
                        PollSourceKind::Timer
                    }
                    _ => PollSourceKind::Socket,
                },
                #[cfg(unix)]
                fd: src.fd as RawFd,
                slot: src.user_data as usize,
                revents,
            };
            written += 1;
        }
        self.raw_events.set(raw_events);
        Ok(written)
    }

    pub(crate) fn size(&self) -> Result<i32, ConfigError> {
        let mut error_out = ffi::zlink_config_result_t::ZLINK_CONFIG_OK;
        let count = unsafe { ffi::zlink_poller_size(self.handle, &mut error_out) };
        if count >= 0 {
            Ok(count)
        } else {
            Err(ConfigError::new(
                config_result_from_native(error_out),
                last_errno(),
            ))
        }
    }
}

impl Drop for PollerStorage {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[cfg(unix)]
impl PollerStorage {
    pub(crate) fn add_fd(&self, fd: RawFd, events: i16, slot: usize) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_poller_add_fd(
                self.handle,
                fd as ffi::zlink_fd_t,
                slot as *mut c_void,
                events,
            )
        })
    }

    pub(crate) fn modify_fd(&self, fd: RawFd, events: i16) -> Result<(), ConfigError> {
        check_config_rc(unsafe {
            ffi::zlink_poller_modify_fd(self.handle, fd as ffi::zlink_fd_t, events)
        })
    }

    pub(crate) fn remove_fd(&self, fd: RawFd) -> Result<(), ConfigError> {
        check_config_rc(unsafe { ffi::zlink_poller_remove_fd(self.handle, fd as ffi::zlink_fd_t) })
    }

    pub(crate) fn poll(items: &mut [PollItem], timeout_ms: i64) -> Result<i32, ConfigError> {
        const INLINE_POLL_ITEMS: usize = 16;
        let mut inline = [ffi::zlink_pollitem_t {
            socket: std::ptr::null_mut(),
            fd: 0,
            events: 0,
            revents: 0,
        }; INLINE_POLL_ITEMS];
        let mut heap = Vec::new();
        let raw: &mut [ffi::zlink_pollitem_t] = if items.len() <= INLINE_POLL_ITEMS {
            for (dst, src) in inline.iter_mut().zip(items.iter()) {
                *dst = ffi::zlink_pollitem_t {
                    socket: std::ptr::null_mut(),
                    fd: src.fd as ffi::zlink_fd_t,
                    events: src.events,
                    revents: src.revents,
                };
            }
            &mut inline[..items.len()]
        } else {
            heap.extend(items.iter().map(|item| ffi::zlink_pollitem_t {
                socket: std::ptr::null_mut(),
                fd: item.fd as ffi::zlink_fd_t,
                events: item.events,
                revents: item.revents,
            }));
            heap.as_mut_slice()
        };
        let mut result = ffi::zlink_config_result_t::ZLINK_CONFIG_OK;
        let rc = unsafe {
            ffi::zlink_poll(
                raw.as_mut_ptr(),
                raw.len() as i32,
                native_timeout(timeout_ms),
                &mut result,
            )
        };
        if rc < 0 {
            return Err(ConfigError::new(
                config_result_from_native(result),
                last_errno(),
            ));
        }
        for (idx, item) in items.iter_mut().enumerate() {
            item.revents = raw[idx].revents;
        }
        Ok(rc)
    }
}

/// Core takes the timeout as a C `long`, which has 32 bits on Windows. A longer
/// timeout becomes the longest one the type holds instead of losing its high bits.
#[allow(clippy::unnecessary_cast)] // `c_long` is `i64` on other targets.
fn native_timeout(timeout_ms: i64) -> c_long {
    timeout_ms.clamp(c_long::MIN as i64, c_long::MAX as i64) as c_long
}

fn monitor_native_handle(monitor: &SocketMonitor) -> *mut c_void {
    monitor.inner.handle
}

pub(crate) fn pollable_handle(source: &dyn Pollable) -> Result<*mut c_void, ConfigError> {
    Ok(pollable_registration(source)?.0)
}

fn pollable_registration(
    source: &dyn Pollable,
) -> Result<(*mut c_void, Option<Arc<crate::internal::CompletionOwner>>), ConfigError> {
    let any = source.as_any();
    if let Some(socket) = any.downcast_ref::<crate::PairSocket>() {
        let inner = crate::runtime::sockets::socket::pair_inner(socket);
        return Ok((inner.handle, inner.completion_owner.clone()));
    }
    macro_rules! downcast_socket {
        ($ty:ident, $inner:path) => {
            if let Some(socket) = any.downcast_ref::<crate::$ty>() {
                let inner = $inner(socket);
                return Ok((inner.handle, inner.completion_owner.clone()));
            }
        };
    }
    downcast_socket!(PubSocket, crate::runtime::sockets::socket::pub_inner);
    downcast_socket!(SubSocket, crate::runtime::sockets::socket::sub_inner);
    downcast_socket!(DealerSocket, crate::runtime::sockets::socket::dealer_inner);
    downcast_socket!(RouterSocket, crate::runtime::sockets::socket::router_inner);
    downcast_socket!(XPubSocket, crate::runtime::sockets::socket::xpub_inner);
    downcast_socket!(XSubSocket, crate::runtime::sockets::socket::xsub_inner);
    downcast_socket!(StreamSocket, crate::runtime::sockets::socket::stream_inner);
    Err(ConfigError::new(
        crate::contracts::errors::errors::ConfigResult::InvalidArgument,
        libc::EINVAL,
    ))
}

macro_rules! impl_pollable {
    ($ty:ident) => {
        impl crate::contracts::eventing::poller::private::Sealed for crate::$ty {}

        impl Pollable for crate::$ty {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
        }
    };
}

impl_pollable!(PubSocket);
impl_pollable!(SubSocket);
impl_pollable!(DealerSocket);
impl_pollable!(RouterSocket);
impl_pollable!(XPubSocket);
impl_pollable!(XSubSocket);
impl_pollable!(StreamSocket);

impl crate::contracts::eventing::poller::private::Sealed for crate::PairSocket {}

impl Pollable for crate::PairSocket {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::unnecessary_cast)]
    fn a_timeout_longer_than_the_native_type_keeps_its_sign_and_does_not_wrap() {
        for timeout_ms in [-1, 0, 1, i32::MAX as i64] {
            assert_eq!(native_timeout(timeout_ms) as i64, timeout_ms);
        }
        assert!(native_timeout(1 << 32) >= i32::MAX as c_long);
        assert_eq!(native_timeout(i64::MAX), c_long::MAX);
        assert_eq!(native_timeout(i64::MIN), c_long::MIN);
    }
}
