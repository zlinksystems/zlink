# SPDX-License-Identifier: MPL-2.0

import ctypes
import errno

from ..._native.atomic import AtomicWord, Snapshot, yield_during_close

from ...contracts.errors.codes import CloseResult, ConfigResult
from ...contracts.errors.errors import CloseError, ConfigError
from ...contracts.eventing.codes import PollEventFlag, PollSourceKind
from ...contracts.eventing.poller import PollEvent, PollEvents
from ...contracts.eventing.monitor import MonitorSocket
from ..._native.ffi import ZlinkPollerEvent, lib
from ..handles.native_support import _raise_config_error_from_errno, _raise_result_error


class NativePollEvents:
    def __init__(self, capacity):
        capacity = int(capacity)
        if capacity <= 0:
            raise ValueError("capacity must be > 0")
        self._capacity = capacity
        self._events = (ZlinkPollerEvent * capacity)()
        self._ready_count = 0

    @property
    def capacity(self):
        return self._capacity

    @property
    def ready_count(self):
        return self._ready_count

    def source_kind(self, index):
        event = self._event(index)
        return PollSourceKind(int(event.source_kind))

    def slot(self, index):
        return int(self._event(index).user_data or 0)

    def revents(self, index):
        return int(self._event(index).events)

    def has_event(self, index, event):
        return (self.revents(index) & int(event)) != 0

    def fd(self, index):
        return int(self._event(index).fd)

    def event(self, index):
        native = self._event(index)
        return PollEvent(
            source_kind=PollSourceKind(int(native.source_kind)),
            slot=int(native.user_data or 0),
            revents=int(native.events),
            fd=int(native.fd),
        )

    def _mark_ready_count(self, count):
        count = int(count)
        if count < 0 or count > self._capacity:
            raise ValueError("ready count out of range")
        self._ready_count = count

    def _event(self, index):
        index = int(index)
        if index < 0 or index >= self._ready_count:
            raise IndexError(f"ready index {index}")
        return self._events[index]


class _Close:
    result = None


class NativePoller:
    def __init__(self):
        if hasattr(self, "_handle"):
            return
        self._handle = lib().zlink_poller_new()
        if not self._handle:
            _raise_config_error_from_errno()
        self._registry = Snapshot({})
        self._lifetime = AtomicWord()
        self._close = {}

    @property
    def _socket_registrations(self):
        return self._registry.read()

    # One wait contributes 1, a short call contributes 2. A sum of 1 is
    # therefore exactly one wait. The probe bit identifies that particular
    # wait: every departure invalidates it, including a return followed by
    # immediate re-entry. Conversion readers no longer use the handle.
    _USERS = (1 << 30) - 1
    _READER = 1 << 30
    _PROBE = 1 << 60
    _DESTROY = 1 << 61
    _CLOSED = 1 << 62

    def _enter(self, pin=2):
        state = self._lifetime
        if state.cas(0, pin):
            return self._handle
        while True:
            old = state.load()
            if old & self._CLOSED:
                raise ConfigError(ConfigResult.INVALID_HANDLE, errno.EFAULT)
            if old & self._DESTROY:
                yield_during_close()
                continue
            if state.cas(old, old + pin):
                return self._handle

    def _leave(self, pin=2, next_pin=0):
        state = self._lifetime
        if next_pin != self._CLOSED and state.cas(pin, next_pin):
            return
        while True:
            old = state.load()
            new = (old & ~self._PROBE) - pin + next_pin
            if state.cas(old, new):
                if new == self._CLOSED:
                    self._cleanup()
                return

    def _change(self, function, *args):
        handle = self._enter()
        try:
            rc = function(handle, *args)
            if rc:
                _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())
        finally:
            self._leave()

    def _replace(self, key, previous, registration):
        while True:
            snapshot = self._registry.read()
            if snapshot.get(key) is not previous:
                return False
            updated = snapshot.copy()
            if registration is None:
                del updated[key]
            else:
                updated[key] = registration
            if self._registry.replace(snapshot, updated):
                return True

    @staticmethod
    def _completion_owner(socket, events):
        if int(events) & int(PollEventFlag.POLLCOMPLETION):
            return getattr(socket, "_completion_owner", None)
        return None

    def add_socket(self, socket, events, slot):
        self._socket_change(socket, events, ctypes.c_void_p(_validate_slot(slot)))

    def add_monitor(self, monitor: MonitorSocket, events: PollEventFlag, slot: int) -> None:
        """Register a monitor for POLLIN; see Poller.add_monitor."""
        self.add_socket(monitor, events, slot)

    def modify_monitor(self, monitor: MonitorSocket, events: PollEventFlag) -> None:
        """Change a monitor registration's POLLIN interest."""
        self.modify_socket(monitor, events)

    def remove_monitor(self, monitor: MonitorSocket) -> None:
        """Unregister a monitor before closing it."""
        self.remove_socket(monitor)

    def add_fd(self, fd, events, slot):
        self._change(
            lib().zlink_poller_add_fd, fd, ctypes.c_void_p(_validate_slot(slot)), int(events)
        )

    def add_timer(self, timer, slot):
        self._change(
            lib().zlink_poller_add_timer, timer._handle, ctypes.c_void_p(_validate_slot(slot))
        )

    def modify_socket(self, socket, events):
        self._socket_change(socket, events)

    def _socket_change(self, socket, events, slot=None):
        key = int(socket._handle)
        flags = int(events)
        handle = self._enter()
        try:
            owner = self._completion_owner(socket, flags)
            if owner is not None:
                owner.transfer_to_public(self)
            registration = (socket, flags, owner)
            # Publish before add so an immediately ready socket is visible.
            # Roll back only this provisional registration on failure.
            previous = self._registry.read().get(key)
            provisional = previous is None and self._replace(key, None, registration)
            try:
                if slot is None:
                    rc = lib().zlink_poller_modify(handle, key, flags)
                else:
                    rc = lib().zlink_poller_add(handle, key, slot, flags)
                if rc:
                    _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())
            except BaseException:
                # A concurrent replacement already released the old claim.
                release = not provisional or self._replace(key, registration, None)
                if release and owner is not None:
                    owner.release_public(self)
                raise
            if not provisional:
                while True:
                    current = self._registry.read().get(key)
                    if self._replace(key, current, registration):
                        if current is not None and current[2] is not None:
                            current[2].release_public(self)
                        break
        finally:
            self._leave()

    def modify_fd(self, fd, events):
        self._change(lib().zlink_poller_modify_fd, int(fd), int(events))

    def remove_socket(self, socket):
        key = int(socket._handle)
        handle = self._enter()
        try:
            previous = self._registry.read().get(key)
            rc = lib().zlink_poller_remove(handle, key)
            if rc:
                _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())
            if previous is not None and self._replace(key, previous, None):
                if previous[2] is not None:
                    previous[2].release_public(self)
        finally:
            self._leave()

    def remove_fd(self, fd):
        self._change(lib().zlink_poller_remove_fd, int(fd))

    def remove_timer(self, timer):
        self._change(lib().zlink_poller_remove_timer, timer._handle)

    def size(self):
        error_out = ctypes.c_int()
        handle = self._enter()
        try:
            rc = lib().zlink_poller_size(handle, ctypes.byref(error_out))
            if rc < 0:
                _raise_result_error(ConfigError, ConfigResult, error_out.value, lib().zlink_errno())
            return int(rc)
        finally:
            self._leave()

    def wait(self, events, timeout_ms):
        if not isinstance(events, PollEvents):
            raise TypeError("events must be PollEvents")
        error_out = ctypes.c_int()
        handle = self._enter(1)
        ready = -1
        try:
            registrations = self._socket_registrations
            ready = lib().zlink_poller_wait(
                handle, events._events, events.capacity, int(timeout_ms), ctypes.byref(error_out)
            )
            if ready < 0:
                _raise_result_error(ConfigError, ConfigResult, error_out.value, lib().zlink_errno())
        finally:
            self._leave(1, self._READER if ready >= 0 else 0)
        try:
            return self._convert(events, ready, registrations)
        finally:
            self._leave(self._READER)

    def _convert(self, events, ready, registrations):
        output_index = 0
        for index in range(int(ready)):
            native = events._events[index]
            native_flags = int(native.events)
            if int(native.source_kind) == int(PollSourceKind.SOCKET) and native_flags & int(
                PollEventFlag.POLLCOMPLETION
            ):
                registration = registrations.get(int(native.socket or 0))
                if registration is not None:
                    owner = registration[2] or self._completion_owner(registration[0], native_flags)
                    if owner is not None and not owner.drain(self).total_count:
                        native_flags &= ~int(PollEventFlag.POLLCOMPLETION)
                        native.events = native_flags
                else:
                    native_flags &= ~int(PollEventFlag.POLLCOMPLETION)
                    native.events = native_flags
            if native_flags == 0:
                continue
            if output_index != index:
                events._events[output_index] = native
            output_index += 1
        events._mark_ready_count(output_index)
        return output_index

    def _destroy(self):
        handle = ctypes.c_void_p(self._handle)
        error = ctypes.c_int()
        state = self._lifetime
        while True:
            old = state.load()
            if old & self._CLOSED:
                return 0, 0
            if old & self._USERS:
                if old & self._USERS != 1:
                    yield_during_close()
                    continue
                if not state.cas(old, old | self._PROBE):
                    continue
                old |= self._PROBE
                if lib().zlink_poller_size(
                    self._handle, ctypes.byref(error)
                ) >= 0 or error.value != int(ConfigResult.BUSY):
                    yield_during_close()
                    continue
            if state.cas(old, (old & ~self._PROBE) | self._DESTROY):
                break
        success = False
        try:
            rc = lib().zlink_poller_destroy(ctypes.byref(handle))
            success = rc == 0
            if success:
                self._handle = None
            return rc, 0 if success else lib().zlink_errno()
        finally:
            self._leave(self._DESTROY, self._CLOSED if success else 0)

    def close(self):
        attempt = _Close()
        shared = self._close.setdefault(0, attempt)
        if shared is attempt:
            try:
                shared.result = self._destroy()
            except BaseException as error:
                shared.result = error
            finally:
                self._close.pop(0)
        while shared.result is None:
            yield_during_close()
        if isinstance(shared.result, BaseException):
            raise shared.result
        rc, internal_errno = shared.result
        if rc:
            _raise_result_error(CloseError, CloseResult, rc, internal_errno)

    def _cleanup(self):
        registrations = self._registry.read()
        self._registry.replace(registrations, {})
        for _socket, _events, owner in registrations.values():
            if owner is not None:
                owner.release_public(self)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.close()


def _validate_slot(slot):
    if not isinstance(slot, int) or slot < 0:
        raise ValueError("slot must be a non-negative int")
    if slot > ctypes.c_size_t(-1).value:
        raise ValueError("slot is too large for uintptr_t")
    return slot


NativePoller.__module__ = "zlink.contracts.eventing.poller"
NativePoller.__name__ = "Poller"
NativePoller.__qualname__ = "Poller"
NativePollEvents.__module__ = "zlink.contracts.eventing.poller"
NativePollEvents.__name__ = "PollEvents"
NativePollEvents.__qualname__ = "PollEvents"


def create_poller():
    return NativePoller()


def create_poll_events(capacity):
    return NativePollEvents(capacity)
