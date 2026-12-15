# SPDX-License-Identifier: MPL-2.0

import errno
import ctypes
from typing import Optional

from ...contracts.core.routing_id import RoutingId
from ...contracts.errors.codes import CloseResult, ConfigResult
from ...contracts.sockets.codes import RecvResult, SubmitResult
from ...contracts.errors.errors import CloseError, ConfigError, RecvError, SubmitError
from ..._native.ffi import ZlinkMsg, lib
from ..._runtime.handles.native_support import (
    _internal_errno,
    _init_msg_from_buffer,
    _clone_native_msg,
    _msg_data_ptr,
    _msg_refcnt,
    _msg_size,
    _msg_to_bytes,
    _read_native_msg_into,
    _raise_result_error,
    _native_extension,
)


# Per-message metadata key range.
METADATA_KEY_USER_MIN = 0x0100
METADATA_VALUE_MAX = 65535


class ReceivedMessage:
    # Parts created by the owner-backed builders have no standalone native
    # message and start open. Closing a part sets its own _closed value.
    _msg = None
    _closed = False

    def __init__(self, msg=None, routing_id=None, *, owner=None, index=None):
        self._msg = msg
        self._owner = owner
        self._index = index
        self._closed = False
        self.routing_id = routing_id

    @classmethod
    def _from_owner(cls, owner, index, routing_id=None):
        message = _OwnedReceivedMessage.__new__(_OwnedReceivedMessage)
        message._owner = owner
        message._index = index
        message.routing_id = routing_id
        return message

    def _native_msg(self):
        if self._owner is not None:
            return self._owner.msg(self._index)
        if self._closed:
            raise RuntimeError("received message is closed")
        return self._msg

    def _clone_native_for_send(self):
        """Return an ownership-independent native ref when storage permits.

        Native receive owners expose only a private copy-into hook so their
        internal ``zlink_msg_t`` never escapes into the Python public surface.
        Bytes-backed owners return ``None`` and keep the ordinary buffer-copy
        materialization path.
        """

        if self._owner is None:
            return _clone_native_msg(self._native_msg())

        clone_part = getattr(self._owner, "_clone_native_part", None)
        if clone_part is not None:
            return clone_part(self._index)

        copy_native_to = getattr(self._owner, "_copy_native_to", None)
        if copy_native_to is None:
            return None

        native = ZlinkMsg()
        rc, internal_errno = copy_native_to(self._index, ctypes.addressof(native))
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, internal_errno)
        return native

    def __len__(self):
        return _msg_size(self._native_msg())

    @property
    def data(self):
        """Memoryview over a snapshot of this received part.

        Received parts may be closed independently from the returned view. The
        view therefore points at Python-owned bytes instead of native receive
        storage.
        """
        if self._owner is not None:
            return self._owner.data(self._index)
        native = self._native_msg()
        return memoryview(_msg_to_bytes(native))

    def to_bytes(self):
        if self._owner is not None:
            return self._owner.to_bytes(self._index)
        return _msg_to_bytes(self._native_msg())

    def read_into(self, buffer, offset=0):
        # Defer the lifetime check until after the buffer exporter has run.
        return _read_native_msg_into(self._native_msg, buffer, offset)

    def close(self):
        if self._closed:
            return
        if self._owner is not None:
            self._owner.close_part(self._index)
            self._closed = True
            return
        rc = lib().zlink_msg_close(ctypes.byref(self._msg))
        if rc != 0:
            _raise_result_error(CloseError, CloseResult, rc, _internal_errno())
        self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.close()


class _OwnedReceivedMessage(ReceivedMessage):
    def __len__(self):
        return self._owner.size(self._index)

    def read_into(self, buffer, offset=0):
        return self._owner.read_into(self._index, buffer, offset)

if _native_extension is not None:
    class _NativeReceivedMessage(_native_extension.ReceivedPartBase, ReceivedMessage):
        routing_id = None

else:
    _NativeReceivedMessage = ReceivedMessage


class _BaseReceived:
    """Shared parts/lifecycle for received-message containers.

    ReceivedMultipart and TopicMessage previously carried byte-identical
    copies of the iterator, length, byte-extraction, single-part, and
    context-manager methods; they only diverge in which routing fields
    their __init__/_adopt_from manage. The common surface lives here so
    the two stay in lockstep.
    """

    _owner = None
    parts = ()

    @staticmethod
    def _build_parts(owner):
        if _native_extension is not None:
            return _native_extension.build_received_parts(owner, _OwnedReceivedMessage,
                                                           _NativeReceivedMessage)
        return tuple(
            _OwnedReceivedMessage._from_owner(owner, index)
            for index in range(owner._part_count)
        )

    def _close_current_owner(self):
        if self._owner is not None:
            self._owner.close()

    def _attach_owner(self, owner):
        self._owner = owner
        self.parts = self._build_parts(owner)

    def _clear_owner(self):
        self._owner = None
        self.parts = ()

    def __iter__(self):
        return iter(self.parts)

    def __len__(self):
        return len(self.parts)

    def to_bytes_list(self):
        if self._owner is not None:
            if hasattr(self._owner, "to_bytes"):
                return [
                    self._owner.to_bytes(index)
                    for index in range(self._owner._part_count)
                ]
            return [
                _msg_to_bytes(self._owner.msg(index))
                for index in range(self._owner._part_count)
            ]
        return [message.to_bytes() for message in self.parts]

    def is_single_part(self):
        return len(self.parts) == 1

    def first_part(self):
        if not self.parts:
            raise RecvError(RecvResult.INVALID_STATE, errno.EINVAL)
        return self.parts[0]

    def single_part_or_throw(self):
        if len(self.parts) != 1:
            raise RecvError(RecvResult.NO_DATA, 0)
        return self.parts[0]

    def _last_part_data(self):
        owner = self._owner
        if owner is not None and owner._part_count > 0:
            return owner.data(owner._part_count - 1)
        if not self.parts:
            return memoryview(b"")
        return self.parts[-1].data

    def close(self):
        if self._owner is None:
            return
        self._close_current_owner()
        self._clear_owner()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.close()


class ReceivedMultipart(_BaseReceived):
    # HOT PATH: shared default so a fresh ReceivedMultipart()/Received() (no
    # owner yet) reports 0 without a per-instance assignment in __init__.
    route_generation = 0

    def __init__(
        self,
        owner=None,
        routing_id=None,
        reply_token=None,
        *,
        router_socket=None,
        route_generation=0,
    ):
        # HOT PATH: ReceivedMultipart() and Received() create empty storage
        # objects that recv_into refills in place through the public
        # caller-provided receive contract.
        if owner is None:
            self._owner = None
            self.parts = ()
            self.routing_id = None
            self.reply_token = None
            self._router_socket = None
            self.route_generation = 0
            return
        self._attach_owner(owner)
        self.routing_id = routing_id
        self.reply_token = reply_token
        self._router_socket = router_socket
        self.route_generation = route_generation

    def _adopt_from(self, source):
        """Replace this Received's internal state with the contents of
        ``source``. Closes any state currently held first; ``source`` is
        left detached after the call."""
        if source is self:
            return
        self._close_current_owner()
        self._owner = source._owner
        self.parts = source.parts
        self.routing_id = source.routing_id
        self.reply_token = source.reply_token
        self._router_socket = source._router_socket
        self.route_generation = source.route_generation
        source._clear_owner()
        source.routing_id = None
        source.reply_token = None
        source._router_socket = None
        source.route_generation = 0

    def _replace(
        self,
        owner,
        routing_id=None,
        reply_token=None,
        *,
        router_socket=None,
        route_generation=0,
    ):
        try:
            next_parts = self._build_parts(owner)
        except BaseException:
            owner.close()
            raise
        self._close_current_owner()
        self._owner = owner
        self.parts = next_parts
        self.routing_id = routing_id
        self.reply_token = reply_token
        self._router_socket = router_socket
        self.route_generation = route_generation


class TopicMessage(_BaseReceived):
    def __init__(
        self,
        topic=None,
        owner=None,
        routing_id=None,
    ):
        if owner is None:
            self._topic = ""
            self._topic_raw = None
            self._owner = None
            self.parts = ()
            self.routing_id = None
            return
        self._topic = topic
        self._topic_raw = None
        self._owner = owner
        self.parts = self._build_parts(owner)
        self.routing_id = routing_id

    @property
    def topic(self):
        raw = self._topic_raw
        if raw is not None:
            self._topic = raw.decode("utf-8", errors="replace")
            self._topic_raw = None
        return self._topic

    @topic.setter
    def topic(self, value):
        self._topic = value
        self._topic_raw = None

    def _adopt_from(self, source):
        if source is self:
            return
        self._close_current_owner()
        self._topic = source._topic
        self._topic_raw = source._topic_raw
        self._owner = source._owner
        self.parts = source.parts
        self.routing_id = source.routing_id
        source._topic = ""
        source._topic_raw = None
        source._clear_owner()
        source.routing_id = None

    def _replace(
        self,
        owner,
        *,
        topic="",
        topic_raw=None,
        routing_id=None,
    ):
        try:
            next_parts = self._build_parts(owner)
        except BaseException:
            owner.close()
            raise
        self._close_current_owner()
        self._topic = topic
        self._topic_raw = topic_raw
        self._owner = owner
        self.parts = next_parts
        self.routing_id = routing_id


class Received(ReceivedMultipart):
    def send(self):
        """Return a SendOp routed back to the source of this Received.

        Source routing is encapsulated; accumulate payload via
        ``.message(...)`` before calling ``.submit()``.
        """
        if self._router_socket is None or self.routing_id is None:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        return self._router_socket.send(self.routing_id)

    def reply(self):
        """Return a ReplyOp for this received request. Valid only when a
        reply token is present."""
        if self.reply_token is None:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        if self._router_socket is None or self.routing_id is None:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        return self._router_socket.reply(self.routing_id, self.reply_token)


class SubscriptionEvent:
    routing_id: Optional[RoutingId]

    def __init__(self, topic="", subscribed=False, routing_id=None):
        if routing_id is not None and not isinstance(routing_id, RoutingId):
            routing_id = RoutingId(routing_id)
        self.routing_id = routing_id
        self.topic = topic
        self.subscribed = subscribed

    def _adopt_from(self, source):
        if source is self:
            return
        self.routing_id = source.routing_id
        self.topic = source.topic
        self.subscribed = source.subscribed
        source.routing_id = None
        source.topic = ""
        source.subscribed = False


class Message:
    _data_view_cache = None

    def __init__(self, size: Optional[int] = None):
        self._msg = ZlinkMsg()
        self._valid = False
        self._keepalive = None
        if size is None:
            rc = lib().zlink_msg_init(ctypes.byref(self._msg))
        else:
            if size < 0:
                raise ValueError("size must be >= 0")
            rc = lib().zlink_msg_init_size(ctypes.byref(self._msg), size)
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, _internal_errno())
        self._valid = True

    @classmethod
    def allocate(cls, size: int):
        return cls(size)

    @classmethod
    def from_(cls, data):
        if isinstance(data, str):
            data = data.encode("utf-8")
        elif isinstance(data, Message):
            data = data.data
        msg = cls.__new__(cls)
        msg._msg = ZlinkMsg()
        msg._valid = False
        msg._keepalive = _init_msg_from_buffer(msg._msg, data)
        msg._valid = True
        return msg

    def copy(self):
        return type(self).from_(self)

    def size(self):
        return _msg_size(self._msg) if self._valid else 0

    def is_empty(self):
        return self.size() == 0

    @property
    def data(self):
        if not self._valid:
            return memoryview(b"")
        if _native_extension is not None:
            return _native_extension.message_data(self)
        size = _msg_size(self._msg)
        if not size:
            return memoryview(b"")
        address = _msg_data_ptr(self._msg)
        # Same rule as the native path: reuse the view only for the same storage.
        cached = self._data_view_cache
        if cached is None or cached[0] != address or cached[1] != size:
            storage = (ctypes.c_ubyte * size).from_address(address)
            cached = (address, size, memoryview(storage).cast("B"))
            self._data_view_cache = cached
        return cached[2]

    def to_bytes(self):
        return _msg_to_bytes(self._msg) if self._valid else b""

    def copy_to(self, destination, source_offset=0, destination_offset=0, length=None):
        payload_size = self.size()
        if length is None:
            length = payload_size - source_offset
        if (
            source_offset < 0
            or destination_offset < 0
            or length < 0
            or source_offset + length > payload_size
        ):
            raise ValueError("copy range is out of bounds")
        view = memoryview(destination)
        if view.readonly:
            raise TypeError("destination must be writable")
        if view.ndim != 1 or view.format != "B":
            try:
                view = view.cast("B")
            except TypeError as exc:
                raise TypeError("destination must be a writable byte buffer") from exc
        if destination_offset + length > view.nbytes:
            raise ValueError("destination buffer is too small")
        if length:
            source = self.data
            source_ptr = ctypes.addressof(
                (ctypes.c_ubyte * source.nbytes).from_buffer(source)
            )
            destination_ptr = ctypes.addressof(
                (ctypes.c_ubyte * view.nbytes).from_buffer(view)
            )
            ctypes.memmove(
                destination_ptr + destination_offset,
                source_ptr + source_offset,
                length,
            )
        return length

    def try_copy_to(self, destination):
        # Keep the capacity miss distinct from invalid destination input. The
        # public contract returns the copied byte count, or None only when the
        # destination cannot hold this payload.
        if memoryview(destination).nbytes < self.size():
            return None
        return self.copy_to(destination)

    def to_string(self, encoding="utf-8"):
        return self.to_bytes().decode(encoding)

    def ref_count(self):
        return _msg_refcnt(self._msg) if self._valid else -1

    def close(self):
        if not self._valid:
            return
        if _native_extension is not None:
            rc, internal_errno = _native_extension.msg_close(self._msg)
        else:
            rc = lib().zlink_msg_close(ctypes.byref(self._msg))
            internal_errno = _internal_errno() if rc != 0 else 0
        if rc != 0:
            _raise_result_error(CloseError, CloseResult, rc, internal_errno)
        self._valid = False
        self._keepalive = None
        self._data_view_cache = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.close()


if _native_extension is not None:
    # The Python close above stays for ctypes-only installs.
    _native_extension.install_message_methods(Message)


for _public_type in (
    ReceivedMessage,
    ReceivedMultipart,
    Received,
    TopicMessage,
    SubscriptionEvent,
    Message,
):
    _public_type.__module__ = "zlink.contracts.messaging.message"


def message_from(data):
    return Message.from_(data)


def message_allocate(size):
    return Message.allocate(size)


def create_received_message(*args, **kwargs):
    return ReceivedMessage(*args, **kwargs)


def received_message_from_owner(owner, index, routing_id=None):
    return ReceivedMessage._from_owner(owner, index, routing_id)


def create_received_multipart(*args, **kwargs):
    return ReceivedMultipart(*args, **kwargs)


def create_received(*args, **kwargs):
    return Received(*args, **kwargs)


def create_topic_message(*args, **kwargs):
    return TopicMessage(*args, **kwargs)


def create_subscription_event(*args, **kwargs):
    return SubscriptionEvent(*args, **kwargs)
