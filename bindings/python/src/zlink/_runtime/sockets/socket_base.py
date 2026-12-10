# SPDX-License-Identifier: MPL-2.0

import ctypes
import errno as _errno
from collections.abc import Sequence
from typing import Iterable, Optional

from ...contracts.errors.codes import (
    BindResult,
    CloseResult,
    ConfigResult,
    ConnectResult,
)
from ...contracts.eventing.codes import MonitorEventMask
from ...contracts.sockets.connection_attempt import (
    ConnectionAttempt,
    ConnectionAttemptState,
    ConnectionFailure,
    ConnectionFailureKind,
    ConnectionFailureStage,
)
from ...contracts.sockets.codes import (
    ReceiveFlowState,
    RecvResult,
    SocketType,
    StreamRecvMode,
    SubmitResult,
)
from ...contracts.sockets.operations import RecvBatchResult, SendBatchResult
from ...contracts.messaging.received import _reply_token_from_native
from ..._native.ffi import ZlinkConnectionAttempt, ZlinkMsg, ZlinkRoutingId, lib
from ..buffers.payload_buffers import (
    _bool_bytes,
    _int32_bytes,
    _int64_bytes,
    _uint64_bytes,
    _read_int32,
    _read_int64,
    _read_uint64,
)
from ..options.option_mapping import (
    create_common_socket_options,
    create_dealer_socket_options,
    create_stream_socket_options,
    create_sub_socket_options,
)
from ...contracts.core.routing_id import RoutingId, STREAM_ROUTING_ID_SIZE
from ...contracts.errors.errors import (
    BindError,
    CloseError,
    ConfigError,
    ConnectError,
    RecvError,
    SubmitError,
)
from ..messaging.message_materializer import (
    Message,
    Received,
    ReceivedMessage,
    _OwnedReceivedMessage,
    _NativeReceivedMessage,
    TopicMessage,
)
from ..messaging.native_parts import _payload_parts
from ..handles.native_support import (
    _ReceivedPartsOwner,
    _close_multipart,
    _native_extension,
    _as_bytes_view,
    _copy_routing_id,
    _recv_native_parts,
    _raise_result_error,
    _routing_id_bytes,
    _validated_c_string_text,
    _validated_c_string_value,
    _validated_routing_id_bytes,
    _send_buffer,
)

_native_subscribe_owner = (
    getattr(_native_extension, "subscribe_owner", None)
    if _native_extension is not None
    else None
)


_DEFAULT_OPTION_BUFFER_SIZE = 256
_DEFAULT_TOPIC_RECEIVE_BUFFER_SIZE = 256


def _new_topic_receive_buffer(initial_buffer=None):
    if initial_buffer is None:
        buffer = ctypes.create_string_buffer(_DEFAULT_TOPIC_RECEIVE_BUFFER_SIZE)
        return buffer, buffer, len(buffer)
    capacity = len(initial_buffer)
    return (
        initial_buffer,
        (ctypes.c_char * capacity).from_buffer(initial_buffer),
        capacity,
    )


def _grow_topic_receive_buffer(storage, buffer, capacity, topic_len, rc):
    if (
        int(rc) != int(RecvResult.BUFFER_TOO_SMALL)
        or topic_len.value <= capacity
    ):
        return storage, buffer, capacity, False
    capacity = topic_len.value
    storage = ctypes.create_string_buffer(capacity)
    return storage, storage, capacity, True


def _topic_receive_bytes(buffer, capacity, length):
    if length > capacity:
        _raise_result_error(RecvError, RecvResult.INTERNAL_ERROR, _errno.EPROTO)
    return ctypes.string_at(ctypes.addressof(buffer), length)


def _receive_subscribe_owner(handle, flags, initial_topic_buffer=None):
    topic_storage, topic_buffer, topic_capacity = _new_topic_receive_buffer(
        initial_topic_buffer
    )
    topic_len = ctypes.c_size_t()
    source_rid = ctypes.POINTER(ZlinkRoutingId)()
    capacity = 1
    parts = (ZlinkMsg * capacity)()

    while True:
        part_count = ctypes.c_size_t()

        while True:
            topic_len.value = 0
            part_count.value = 0
            rc = lib().zlink_subscribe(
                int(handle),
                ctypes.byref(source_rid),
                topic_buffer,
                topic_capacity,
                ctypes.byref(topic_len),
                parts,
                capacity,
                ctypes.byref(part_count),
                int(flags),
            )
            topic_storage, topic_buffer, topic_capacity, retry = (
                _grow_topic_receive_buffer(
                    topic_storage, topic_buffer, topic_capacity, topic_len, rc
                )
            )
            if not retry:
                break

        if rc != int(RecvResult.BUFFER_TOO_SMALL) or part_count.value <= capacity:
            break
        capacity = part_count.value
        parts = (ZlinkMsg * capacity)()

    if rc != int(RecvResult.OK):
        err = lib().zlink_errno()
        if int(flags) & 1 and rc == int(RecvResult.NO_DATA):
            return False
        return rc, err, None, None, None
    if part_count.value == 0 or part_count.value > capacity:
        return (
            int(RecvResult.INTERNAL_ERROR),
            _errno.EPROTO,
            None,
            None,
            None,
        )

    owner = None
    try:
        topic_raw = _topic_receive_bytes(
            topic_buffer, topic_capacity, topic_len.value
        )
        routing = (
            bytes(source_rid.contents.data[: source_rid.contents.size])
            if source_rid and source_rid.contents.size > 0
            else None
        )
        owner = _ReceivedPartsOwner(parts, part_count.value)
        return int(RecvResult.OK), 0, routing, topic_raw, owner
    except BaseException:
        if owner is None:
            _close_multipart(parts, part_count.value)
        else:
            owner.close()
        raise


def _native_socket_type(sock_type):
    # Core 0.9.0 owns the numeric enum values. Do not reinterpret values from an
    # older binding surface before passing them to the raw socket factory.
    return int(sock_type)


def _socket_type_name(socket_type):
    try:
        return SocketType(int(socket_type)).name
    except ValueError:
        return str(int(socket_type))


def _close_native_parts(native_parts, start=0):
    for native in native_parts[start:]:
        lib().zlink_msg_close(ctypes.byref(native))


def _submit_parts(native_parts, submit):
    """Submit one complete native message and return ``(rc, errno)``."""
    part_count = len(native_parts)
    try:
        rc = submit(native_parts, part_count)
    except BaseException:
        _close_native_parts(native_parts)
        raise
    return (rc, lib().zlink_errno()) if rc != 0 else (0, 0)


class _SocketHandle:
    def __init__(self, handle, own):
        self.handle = handle
        self.own = own

    def close(self):
        if not self.handle:
            return
        handle = self.handle
        if not self.own:
            self.handle = None
            return
        rc = lib().zlink_close(handle)
        if rc != 0:
            _raise_result_error(CloseError, CloseResult, rc, lib().zlink_errno())
        self.handle = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.close()


class _BaseSocket:
    _socket_type_value = None
    _OPTION_ROUTE_MISS = object()
    _OPTION_SET_ROUTES = ()
    _OPTION_GET_ROUTES = ()

    def __init__(self, context, sock_type=None):
        socket_type = self._resolve_socket_type(sock_type)
        handle = lib().zlink_socket(context._handle, socket_type)
        if not handle:
            _raise_result_error(ConfigError, ConfigResult, 701, lib().zlink_errno())
        self._init_from_native_handle(handle, own=True, socket_type=socket_type)

    @classmethod
    def _resolve_socket_type(cls, sock_type=None):
        resolved = cls._socket_type_value if sock_type is None else sock_type
        if resolved is None:
            raise TypeError("sock_type is required")
        return _native_socket_type(resolved)

    def _init_from_native_handle(self, handle, *, own, socket_type):
        self._socket_handle = _SocketHandle(handle, own)
        self._socket_type = socket_type
        self._options = create_common_socket_options(self)

    @property
    def options(self):
        return self._options

    @property
    def _handle(self):
        return self._socket_handle.handle

    @_handle.setter
    def _handle(self, value):
        if hasattr(self, "_socket_handle"):
            self._socket_handle.handle = value
        else:
            self._socket_handle = _SocketHandle(value, False)

    @classmethod
    def _from_handle(cls, handle, own=False):
        obj = cls.__new__(cls)
        obj._init_from_native_handle(
            handle,
            own=own,
            socket_type=cls._resolve_socket_type(None),
        )
        return obj

    def _publish_payload_via_native_bridge(self, topic_bytes, payload, flags):
        if _native_extension is None:
            return None
        if any(isinstance(part, Message) for part in _payload_parts(payload)):
            return None
        result = _native_extension.publish_parts(
            int(self._socket_handle.handle), topic_bytes, payload, int(flags)
        )
        rc, err = result
        if int(rc) != 0:
            _raise_result_error(SubmitError, SubmitResult, rc, err)
        return True

    def _set_raw_option(self, setter, option, value):
        source = value if isinstance(value, bytes) else _as_bytes_view(value)
        ptr, size, keepalive = _send_buffer(source)
        rc = setter(
            self._handle,
            int(option),
            ctypes.c_void_p(
                ptr if isinstance(ptr, int) else ctypes.cast(ptr, ctypes.c_void_p).value or 0
            ),
            size,
        )
        _ = keepalive
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())

    def _get_raw_option(self, getter, option, size):
        buf = ctypes.create_string_buffer(size)
        out_size = ctypes.c_size_t(size)
        rc = getter(self._handle, int(option), buf, ctypes.byref(out_size))
        if rc != 0 and out_size.value > size:
            size = out_size.value
            buf = ctypes.create_string_buffer(size)
            out_size = ctypes.c_size_t(size)
            rc = getter(self._handle, int(option), buf, ctypes.byref(out_size))
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())
        return buf.raw[: out_size.value]

    def _unsupported_capability(self, capability):
        actual = _socket_type_name(self._socket_type)
        raise TypeError(f"{actual} sockets do not support {capability}")

    def _option_route_matches(self, route_key, option):
        if len(route_key) == 1:
            return int(option) == route_key[0]
        return route_key[0] <= int(option) < route_key[1]

    def _dispatch_option_route(self, option, value, routes):
        for route_key, capability, required_type, action, args_factory in routes:
            if not self._option_route_matches(route_key, option):
                continue
            if not isinstance(self, required_type):
                self._unsupported_capability(capability)
            return action(self, *args_factory(int(option), value))
        return self._OPTION_ROUTE_MISS

    def _set_routing_id_raw(self, routing_id):
        topic_bytes = _validated_routing_id_bytes(routing_id)
        rc = lib().zlink_set_routing_id(
            self._handle,
            ctypes.c_char_p(topic_bytes),
            len(topic_bytes),
        )
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())

    def _get_routing_id_raw(self):
        rid = ZlinkRoutingId()
        rc = lib().zlink_get_routing_id(self._handle, ctypes.byref(rid))
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())
        return _routing_id_bytes(rid)

    def _send_result(self, native_result):
        if int(native_result) < 0:
            _raise_result_error(SubmitError, SubmitResult, SubmitResult.INTERNAL_ERROR, lib().zlink_errno())
        return SubmitResult(int(native_result))

    def _set_option(self, option: int, value):
        if self._dispatch_option_route(option, value, self._OPTION_SET_ROUTES) is not self._OPTION_ROUTE_MISS:
            return
        self._set_raw_option(lib().zlink_set_option, option, value)

    def _get_option(self, option: int, size: int = 256):
        routed = self._dispatch_option_route(option, size, self._OPTION_GET_ROUTES)
        if routed is not self._OPTION_ROUTE_MISS:
            return routed
        return self._get_raw_option(lib().zlink_get_option, option, size)

    def _set_common_int_option(self, option: int, value):
        self._set_raw_option(lib().zlink_set_option, option, _int32_bytes(value))

    def _get_common_int_option(self, option: int):
        return _read_int32(self._get_raw_option(lib().zlink_get_option, option, 4))

    def _set_common_uint64_option(self, option: int, value):
        self._set_raw_option(lib().zlink_set_option, option, _uint64_bytes(value))

    def _get_common_uint64_option(self, option: int):
        return _read_uint64(self._get_raw_option(lib().zlink_get_option, option, 8))

    def _set_common_bool_option(self, option: int, value):
        self._set_raw_option(lib().zlink_set_option, option, _bool_bytes(value))

    def _get_common_bool_option(self, option: int):
        return bool(self._get_common_int_option(option))

    def _set_pub_bool_option(self, option: int, value):
        self._set_pub_option(option, _bool_bytes(value))

    def _get_pub_bool_option(self, option: int):
        return bool(_read_int32(self._get_pub_option(option, 4)))

    def monitor_open(self, events=MonitorEventMask.ALL, monitor_hwm_bytes=0):
        from ..eventing.monitor import open_socket_monitor

        return open_socket_monitor(self, events, monitor_hwm_bytes)

    def close(self):
        self._socket_handle.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()


class _Socket(_BaseSocket):
    _dispatch = {}

    def __new__(cls, context, sock_type=None):
        if cls is _Socket:
            target_cls = cls._dispatch.get(_native_socket_type(sock_type))
            if target_cls is None:
                raise ValueError(f"unsupported socket type: {sock_type!r}")
            return super().__new__(target_cls)
        return super().__new__(cls)

    @classmethod
    def _register_socket_type(cls, sock_type, socket_cls):
        cls._dispatch[_native_socket_type(sock_type)] = socket_cls

    def set_tls_server(self, cert: str, key: str, require_client_cert: bool = False):
        rc = lib().zlink_set_tls_server(
            self._handle,
            _validated_c_string_text(cert, field="cert"),
            _validated_c_string_text(key, field="key"),
            int(require_client_cert),
        )
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())

    def set_tls_client(
        self, ca_cert: Optional[str], hostname: Optional[str], trust_system: bool = False
    ):
        ca_value = (
            None
            if ca_cert is None
            else _validated_c_string_text(ca_cert, field="ca_cert")
        )
        host_value = (
            None
            if hostname is None
            else _validated_c_string_text(hostname, field="hostname")
        )
        rc = lib().zlink_set_tls_client(
            self._handle, ca_value, host_value, int(trust_system)
        )
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())

    def set_receive_flow_state(self, state: ReceiveFlowState):
        """Set this DEALER/ROUTER socket's local receive-flow state. Control
        uses the Application connection for count-1 peers and the Completion
        connection for count-2 ROUTER-ROUTER peers.

        RUNNING/PAUSED is an absolute state, not a counter: repeating the
        current state succeeds and resynchronises nothing new. Only
        DEALER/ROUTER sockets support this state; every other socket type
        (PAIR, the PUB/SUB family, and
        STREAM) raises :class:`ConfigError` with
        :attr:`ConfigResult.NOT_SUPPORTED` and keeps its existing byte HWM
        and transport backpressure unchanged.
        """
        rc = lib().zlink_socket_set_receive_flow_state(self._handle, int(state))
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())


class _BindSocket(_Socket):
    def bind(self, endpoint: str):
        rc = lib().zlink_bind(
            self._handle,
            _validated_c_string_text(endpoint, field="endpoint", max_length=255),
        )
        if rc != 0:
            _raise_result_error(BindError, BindResult, rc, lib().zlink_errno())

    def unbind(self, endpoint: str):
        rc = lib().zlink_unbind(
            self._handle,
            _validated_c_string_text(endpoint, field="endpoint", max_length=255),
        )
        if rc != 0:
            _raise_result_error(ConnectError, ConnectResult, rc, lib().zlink_errno())


class _ConnectSocket(_Socket):
    def connect(self, endpoint: str):
        rc = lib().zlink_connect(
            self._handle,
            _validated_c_string_text(endpoint, field="endpoint", max_length=255),
        )
        if rc != 0:
            _raise_result_error(ConnectError, ConnectResult, rc, lib().zlink_errno())

    def disconnect(self, endpoint: str):
        rc = lib().zlink_disconnect(
            self._handle,
            _validated_c_string_text(endpoint, field="endpoint", max_length=255),
        )
        if rc != 0:
            _raise_result_error(ConnectError, ConnectResult, rc, lib().zlink_errno())

    def disconnect_rid(self, peer_rid):
        native = _copy_routing_id(peer_rid)
        rc = lib().zlink_disconnect_rid(self._handle, ctypes.byref(native))
        if rc != 0:
            _raise_result_error(ConnectError, ConnectResult, rc, lib().zlink_errno())

    def connection_attempts_snapshot(self):
        """Returns one :class:`ConnectionAttempt` per current outbound
        connection registration as one atomic snapshot. A successful snapshot
        clears ``PollEventFlag.POLLCONNECT`` readiness unless a later change
        raced with it.

        :raises ConfigError: when Core rejects the snapshot request.
        """
        capacity = 8
        endpoint_capacity = 1024
        while True:
            attempts = (ZlinkConnectionAttempt * capacity)()
            endpoint_bytes = ctypes.create_string_buffer(endpoint_capacity)
            count = ctypes.c_size_t()
            required = ctypes.c_size_t()
            rc = lib().zlink_socket_connection_attempts_snapshot(
                self._handle,
                attempts,
                capacity,
                ctypes.byref(count),
                endpoint_bytes,
                endpoint_capacity,
                ctypes.byref(required),
            )
            if rc == ConfigResult.BUFFER_TOO_SMALL:
                # Core reports the sizes it needs; the set can grow before the retry.
                if count.value <= capacity and required.value <= endpoint_capacity:
                    raise ConfigError(ConfigResult.INTERNAL_ERROR, 0)
                capacity = max(capacity, count.value)
                endpoint_capacity = max(endpoint_capacity, required.value)
                continue
            if rc != 0:
                _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())
            if count.value > capacity or required.value > endpoint_capacity:
                raise ConfigError(ConfigResult.INTERNAL_ERROR, 0)
            raw = endpoint_bytes.raw
            for a in attempts[: count.value]:
                end = a.endpoint_offset + a.endpoint_length
                # The row validation lives here only: tokens are nonzero and the
                # endpoint is NUL-terminated inside the reported byte count.
                if a.intent_id == 0 or a.revision == 0 or end >= required.value or raw[end] != 0:
                    raise ConfigError(ConfigResult.INTERNAL_ERROR, 0)
            return [
                ConnectionAttempt(
                    raw[a.endpoint_offset : a.endpoint_offset + a.endpoint_length].decode("utf-8"),
                    a.intent_id,
                    a.revision,
                    a.last_failure_id,
                    ConnectionAttemptState(a.state),
                    ConnectionFailure(
                        ConnectionFailureKind(a.last_failure.kind),
                        ConnectionFailureStage(a.last_failure.stage),
                        a.last_failure.normalized_errno,
                        a.last_failure.disconnect_reason,
                    ),
                )
                for a in attempts[: count.value]
            ]


class _EndpointSocket(_BindSocket, _ConnectSocket):
    pass


class _RoutingIdSocket(_Socket):
    def set_routing_id(self, routing_id):
        self._set_routing_id_raw(routing_id)

    def get_routing_id(self):
        return self._get_routing_id_raw()


class _DealerOptionSocket(_Socket):
    def _set_dealer_option(self, option, value):
        self._set_raw_option(lib().zlink_set_dealer_option, option, value)

    def _get_dealer_option(self, option, size=4):
        return self._get_raw_option(lib().zlink_get_dealer_option, option, size)

    @property
    def dealer_options(self):
        return create_dealer_socket_options(self)


class _RouterOptionSocket(_Socket):
    def _set_router_option(self, option, value):
        self._set_raw_option(lib().zlink_set_router_option, option, value)

    def _get_router_option(self, option, size: int = 256):
        return self._get_raw_option(lib().zlink_get_router_option, option, size)

    def _set_router_bool_option(self, option, value):
        self._set_router_option(option, _bool_bytes(value))

    def _get_router_bool_option(self, option):
        return bool(_read_int32(self._get_router_option(option, ctypes.sizeof(ctypes.c_int32))))

    def _set_router_int_option(self, option, value):
        self._set_router_option(option, _int32_bytes(value))

    def _get_router_int_option(self, option):
        return _read_int32(self._get_router_option(option, ctypes.sizeof(ctypes.c_int32)))

    def _set_router_bytes_option(self, option, value):
        self._set_router_option(option, bytes(_as_bytes_view(value)))

    def _get_router_bytes_option(self, option, size: int = _DEFAULT_OPTION_BUFFER_SIZE):
        return self._get_router_option(option, size)


class _StreamOptionSocket(_Socket):
    def _set_stream_option(self, option, value):
        self._set_raw_option(lib().zlink_set_stream_option, option, value)

    def _get_stream_option(self, option, size: int = 256):
        return self._get_raw_option(lib().zlink_get_stream_option, option, size)

    @property
    def stream_options(self):
        return create_stream_socket_options(self)


class _PublisherOptionSocket(_Socket):
    def _set_pub_option(self, option, value):
        self._set_raw_option(lib().zlink_set_pub_option, option, value)

    def _get_pub_option(self, option, size: int = 256):
        return self._get_raw_option(lib().zlink_get_pub_option, option, size)


class _SubscriberOptionSocket(_Socket):
    def _set_sub_option(self, option, value):
        self._set_raw_option(lib().zlink_set_sub_option, option, value)

    def _get_sub_option(self, option, size: int = 256):
        return self._get_raw_option(lib().zlink_get_sub_option, option, size)

    @property
    def sub_options(self):
        return create_sub_socket_options(self)


class _PythonMessageSocket(_Socket):
    """Common message operations and the extension-free single receive path."""

    def recv_batch(self, max_records: int) -> RecvBatchResult:
        """Receive up to max_records whole messages without waiting."""
        if _native_extension is None:
            raise RecvError(RecvResult.NOT_SUPPORTED, _errno.ENOTSUP)
        router = self._socket_type_value == SocketType.ROUTER
        handle = self._handle
        packet = (
            handle is not None
            and self._socket_type_value == SocketType.STREAM
            and self.stream_options.recv_mode is StreamRecvMode.PACKET
        )
        records, result, internal_errno = _native_extension.recv_batch(
            handle or 0, max_records, router, packet, Received, _OwnedReceivedMessage,
            _NativeReceivedMessage, RoutingId,
            self if router else None, _reply_token_from_native,
        )
        return RecvBatchResult(records, RecvResult(result), internal_errno)

    def send_batch(self, records: Iterable) -> SendBatchResult:
        """Submit whole messages without waiting and return the unsent suffix."""
        if _native_extension is None:
            raise SubmitError(SubmitResult.NOT_SUPPORTED, _errno.ENOTSUP)
        stream = self._socket_type_value == SocketType.STREAM
        routed = stream or self._socket_type_value == SocketType.ROUTER
        originals = list(records)
        prepared = []
        message_records = {}
        for index, record in enumerate(originals):
            target = None
            if isinstance(record, Received):
                target, parts = record.routing_id, record.parts
            elif routed:
                if not isinstance(record, Sequence):
                    raise TypeError("a routed record must be a (routing_id, parts) sequence")
                target, parts = record
            else:
                parts = record
            target = _validated_routing_id_bytes(target) if routed else None
            if not isinstance(parts, Sequence):
                raise TypeError("record parts must be a sequence")
            parts = tuple(parts)
            if stream:
                if not parts:
                    raise SubmitError(SubmitResult.INVALID_ARGUMENT, _errno.EINVAL)
                if len(parts) != 1:
                    raise SubmitError(SubmitResult.NOT_SUPPORTED, _errno.ENOTSUP)
                if len(target) != STREAM_ROUTING_ID_SIZE:
                    raise SubmitError(SubmitResult.INVALID_ARGUMENT, _errno.EINVAL)
            for part in parts:
                if (
                    isinstance(part, Message)
                    and message_records.setdefault(id(part), index) != index
                ):
                    raise ValueError("a Message cannot belong to multiple batch records")
            prepared.append((target, parts))

        accepted, result, internal_errno = _native_extension.send_batch(
            self._handle or 0, tuple(prepared), ReceivedMessage, _as_bytes_view,
        )
        return SendBatchResult(
            accepted, SubmitResult(result), originals[accepted:], internal_errno,
        )

    def recv_into(self, received, *, flags=0):
        """Receives into a caller-provided ``Received`` object.

        Pass a long-lived :py:class:`Received` as the first positional
        argument and the binding refills its internal state in place each
        successful call. The public receive contract is the caller-provided
        storage contract described in ``bindings/doc/spec/README.md``.

        :param received: Caller-provided :py:class:`Received` storage.
        :returns: ``True`` on success or ``False`` when ``flags`` includes
            ``DONTWAIT`` and no data is available.
        """
        if received is None:
            raise TypeError("received must be a Received")
        try:
            routing, owner = _recv_native_parts(self._handle, flags)
        except RecvError as ex:
            if (int(flags) & 1) and ex.result == RecvResult.NO_DATA:
                return False
            raise
        received._replace(owner, routing)
        return True


if _native_extension is not None:
    _native_extension.bind_recv_types(
        _OwnedReceivedMessage, _NativeReceivedMessage, RoutingId
    )

    class _MessageSocket(_native_extension.SocketRecvMixin, _PythonMessageSocket):
        """``recv_into`` is the native ``SocketRecvMixin`` method."""

else:
    _MessageSocket = _PythonMessageSocket


class _RoutedMessageSocket(_MessageSocket):
    pass


class _SubscriberSocket(_Socket):
    def _subscribe_parts_owner(self, flags):
        handle = int(self._socket_handle.handle)
        result = (
            _native_subscribe_owner(handle, int(flags))
            if _native_subscribe_owner is not None
            else _receive_subscribe_owner(handle, int(flags))
        )
        if result is False:
            return False
        rc, err, routing, topic_raw, owner = result
        if int(rc) != int(RecvResult.OK):
            _raise_result_error(RecvError, RecvResult, rc, err)
        routing_id = RoutingId.from_(routing) if routing is not None else None
        return topic_raw, owner, routing_id

    def _subscribe_once(self, flags):
        result = self._subscribe_parts_owner(flags)
        if result is False:
            raise RecvError(RecvResult.NO_DATA, 0)
        topic_raw, owner, routing = result
        return TopicMessage(topic_raw.decode("utf-8", errors="replace"), owner, routing)

    def _subscribe_allocated(self, *, flags=0):
        try:
            return self._subscribe_once(flags)
        except RecvError as ex:
            if (int(flags) & 1) and ex.result == RecvResult.NO_DATA:
                return None
            raise

    def subscribe_into(self, topic_message, *, flags=0):
        if topic_message is None or not hasattr(topic_message, "_replace"):
            raise TypeError("topic_message must be a TopicMessage")
        if _native_extension is not None:
            return _native_extension.subscribe_into(
                self._socket_handle.handle, int(flags), topic_message,
                _OwnedReceivedMessage, _NativeReceivedMessage, RoutingId,
            )
        try:
            result = self._subscribe_parts_owner(flags)
            if result is False:
                return False
            topic_raw, owner, routing = result
        except RecvError as ex:
            if (int(flags) & 1) and ex.result == RecvResult.NO_DATA:
                return False
            raise
        topic_message._replace(owner, topic_raw=topic_raw, routing_id=routing)
        return True

    def set_subscription(self, topic):
        topic_bytes = _validated_c_string_value(topic, field="subscription")
        rc = lib().zlink_set_subscription(self._handle, topic_bytes)
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())

    def unset_subscription(self, topic):
        topic_bytes = _validated_c_string_value(topic, field="subscription")
        rc = lib().zlink_unset_subscription(self._handle, topic_bytes)
        if rc != 0:
            _raise_result_error(ConfigError, ConfigResult, rc, lib().zlink_errno())

    def subscription_at(self, index):
        if index < 0:
            raise ConfigError(ConfigResult.INVALID_ARGUMENT, _errno.EINVAL)
        native = lib()
        index = ctypes.c_size_t(index)
        buffer = ctypes.create_string_buffer(_DEFAULT_OPTION_BUFFER_SIZE)
        size = ctypes.c_size_t(len(buffer))
        is_pattern = ctypes.c_int()
        rc = native.zlink_subscription_at(
            self._handle, index, buffer, ctypes.byref(size), ctypes.byref(is_pattern)
        )
        if rc == ConfigResult.BUFFER_TOO_SMALL:
            buffer = ctypes.create_string_buffer(size.value)
            rc = native.zlink_subscription_at(
                self._handle, index, buffer, ctypes.byref(size), ctypes.byref(is_pattern)
            )
        if rc == ConfigResult.NOT_FOUND:
            return None
        if rc != ConfigResult.OK:
            _raise_result_error(ConfigError, ConfigResult, rc, native.zlink_errno())
        return (ctypes.string_at(buffer, size.value).decode("utf-8"), bool(is_pattern.value))


_BaseSocket._OPTION_SET_ROUTES = (
    ((5,), "routing IDs", _RoutingIdSocket,
     lambda socket, value: socket.set_routing_id(value),
     lambda option, value: (value,)),
    ((6,), "subscriptions", _SubscriberSocket,
     lambda socket, value: socket.set_subscription(value),
     lambda option, value: (value,)),
    ((7,), "subscriptions", _SubscriberSocket,
     lambda socket, value: socket.unset_subscription(value),
     lambda option, value: (value,)),
    ((40,), "publisher options", _PublisherOptionSocket,
     lambda socket, option, value: socket._set_pub_option(option, value),
     lambda option, value: (0x3301, value)),
    ((0x3100, 0x3200), "router options", _RouterOptionSocket,
     lambda socket, option, value: socket._set_router_option(option, value),
     lambda option, value: (option, value)),
    ((0x3200, 0x3300), "dealer options", _DealerOptionSocket,
     lambda socket, option, value: socket._set_dealer_option(option, value),
     lambda option, value: (option, value)),
    ((0x3300, 0x3400), "publisher options", _PublisherOptionSocket,
     lambda socket, option, value: socket._set_pub_option(option, value),
     lambda option, value: (option, value)),
    ((0x3400, 0x3500), "subscriber options", _SubscriberOptionSocket,
     lambda socket, option, value: socket._set_sub_option(option, value),
     lambda option, value: (option, value)),
    ((0x3500, 0x3600), "stream options", _StreamOptionSocket,
     lambda socket, option, value: socket._set_stream_option(option, value),
     lambda option, value: (option, value)),
)

_BaseSocket._OPTION_GET_ROUTES = (
    ((5,), "routing IDs", _RoutingIdSocket,
     lambda socket: socket.get_routing_id(),
     lambda option, size: ()),
    ((0x3100, 0x3200), "router options", _RouterOptionSocket,
     lambda socket, option, size: socket._get_router_option(option, size),
     lambda option, size: (option, size)),
    ((0x3300, 0x3400), "publisher options", _PublisherOptionSocket,
     lambda socket, option, size: socket._get_pub_option(option, size),
     lambda option, size: (option, size)),
    ((0x3400, 0x3500), "subscriber options", _SubscriberOptionSocket,
     lambda socket, option, size: socket._get_sub_option(option, size),
     lambda option, size: (option, size)),
    ((0x3500, 0x3600), "stream options", _StreamOptionSocket,
     lambda socket, option, size: socket._get_stream_option(option, size),
     lambda option, size: (option, size)),
)
