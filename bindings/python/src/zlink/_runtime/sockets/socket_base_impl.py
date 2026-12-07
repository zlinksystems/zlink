# SPDX-License-Identifier: MPL-2.0

import ctypes
import errno

from ...contracts.sockets.codes import RecvResult, SocketType, SubmitResult
from ...contracts.sockets.operations import RequestSubmission, SendSubmission
from ...contracts.core.routing_id import RoutingId
from ...contracts.messaging.received import (
    _reply_token_from_native,
    _reply_token_owner_matches,
    _reply_token_value,
)
from ..options.option_mapping import (
    create_pub_socket_options,
    create_router_socket_options,
)
from ..._native.ffi import ZlinkMsg, ZlinkRouterRoute, ZlinkRoutingId, lib
from ..handles.native_support import (
    _copy_routing_id,
    _decode_topic_text,
    _ReceivedPartsOwner,
    _raise_result_error,
    _routing_id_bytes,
    _validated_routing_id_bytes,
    _validated_c_string_value,
)
from ...contracts.errors.errors import (
    ConfigError,
    ConnectError,
    RecvError,
    SubmitError,
)
from ...contracts.errors.codes import ConfigResult, ConnectResult, ErrorCode
from ...contracts.sockets.routed_socket_contracts import RouterRoute
from ..messaging.message_materializer import (
    Message,
    ReceivedMessage,
    _OwnedReceivedMessage,
    _NativeReceivedMessage,
    SubscriptionEvent,
)
from ..messaging.native_parts import (
    _consume_submitted_messages,
    _materialize_native_parts,
)
from ..messaging.request_reply import _timeout_to_ms
from ..messaging.routed_async import CompletionOwner
from .socket_base import (
    _BindSocket,
    _DealerOptionSocket,
    _EndpointSocket,
    _MessageSocket,
    _PublisherOptionSocket,
    _PublisherSocket,
    _RoutingIdSocket,
    _RoutedMessageSocket,
    _RouterOptionSocket,
    _Socket,
    _StreamOptionSocket,
    _SubscriberOptionSocket,
    _SubscriberSocket,
    _grow_topic_receive_buffer,
    _native_extension,
    _new_topic_receive_buffer,
    _submit_parts,
    _topic_receive_bytes,
)


_NO_PAYLOAD = object()


_native_publisher_send_op_func = (
    getattr(_native_extension, "publisher_send_op", None)
    if _native_extension is not None
    else None
)
def _native_publisher_send_op(socket, topic):
    if _native_publisher_send_op_func is None:
        return None
    return _NativePublisherSendOp(socket, topic)


class _PublishOpBase:
    __slots__ = ("_socket", "_payload", "_parts", "_flags", "_submitted")

    def __init__(self, socket):
        self._socket = socket
        self._payload = _NO_PAYLOAD
        self._parts = None
        self._flags = 0
        self._submitted = False

    def message(self, payload):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        if self._parts is not None:
            self._parts.append(payload)
        elif self._payload is _NO_PAYLOAD:
            self._payload = payload
        else:
            self._parts = [self._payload, payload]
            self._payload = _NO_PAYLOAD
        return self

    def messages(self, *payloads):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        if not payloads:
            return self
        if self._parts is not None:
            self._parts.extend(payloads)
        elif self._payload is _NO_PAYLOAD:
            if len(payloads) == 1:
                self._payload = payloads[0]
            else:
                self._parts = list(payloads)
        else:
            self._parts = [self._payload, *payloads]
            self._payload = _NO_PAYLOAD
        return self

    def flags(self, flags):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        self._flags = int(flags)
        return self

    def _payload_or_raise(self):
        if self._parts is not None:
            if not self._parts:
                raise SubmitError(SubmitResult.INVALID_ARGUMENT, 0)
            return self._parts
        if self._payload is _NO_PAYLOAD:
            raise SubmitError(SubmitResult.INVALID_ARGUMENT, 0)
        return self._payload

class _ManagedSendOp:
    """Unified send builder that captures its optional target at creation."""

    __slots__ = ("_socket", "_routing_id", "_payload", "_parts", "_submitted")

    def __init__(self, socket, routing_id=None):
        self._socket = socket
        self._routing_id = routing_id
        self._payload = _NO_PAYLOAD
        self._parts = None
        self._submitted = False

    def message(self, payload):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        if self._parts is not None:
            self._parts = (*self._parts, payload)
        elif self._payload is _NO_PAYLOAD:
            self._payload = payload
        else:
            self._parts = (self._payload, payload)
            self._payload = _NO_PAYLOAD
        return self

    def messages(self, *payloads):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        if not payloads:
            return self
        if self._parts is not None:
            self._parts = (*self._parts, *payloads)
        elif self._payload is _NO_PAYLOAD:
            if len(payloads) == 1:
                self._payload = payloads[0]
            else:
                self._parts = payloads
        else:
            self._parts = (self._payload, *payloads)
            self._payload = _NO_PAYLOAD
        return self

    def _payload_or_raise(self):
        if self._parts is not None:
            if not self._parts:
                raise SubmitError(SubmitResult.INVALID_ARGUMENT, 0)
            return self._parts
        if self._payload is _NO_PAYLOAD:
            raise SubmitError(SubmitResult.INVALID_ARGUMENT, 0)
        return self._payload

    def submit(self):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        payload = self._payload_or_raise()
        self._submitted = True
        return self._socket._submit_send(self._routing_id, payload, False)

    def submit_sync(self) -> None:
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        payload = self._payload_or_raise()
        self._submitted = True
        self._socket._submit_send(self._routing_id, payload, True)


class _PublisherSendOp(_PublishOpBase):
    __slots__ = ("_topic",)

    def __init__(self, socket, topic):
        super().__init__(socket)
        self._topic = topic

    def submit(self):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        payload = self._payload_or_raise()
        self._submitted = True
        topic_bytes = _validated_c_string_value(self._topic, field="topic")
        bridged = self._socket._publish_payload_via_native_bridge(
            topic_bytes,
            payload,
            self._flags,
        )
        if bridged is not None:
            if not bridged:
                raise SubmitError(SubmitResult.BACKPRESSURED, errno.EAGAIN)
            return None
        native_parts = _materialize_native_parts(payload)
        if _native_extension is not None:
            rc, internal_errno, _ = _native_extension.submit_storage(
                self._socket._handle, None, native_parts, int(self._flags),
                0, None, 0, topic_bytes,
            )
        else:
            rc, internal_errno = _submit_parts(
                native_parts,
                lambda parts, count: lib().zlink_publish(
                    self._socket._handle, topic_bytes, parts, count, int(self._flags)
                ),
            )
        _consume_submitted_messages(payload, rc)
        if rc != 0:
            _raise_result_error(SubmitError, SubmitResult, rc, internal_errno)
        return None


class _NativePublisherSendOp(_PublishOpBase):
    """Use the native publisher builder without per-send factory closures."""

    __slots__ = ("_handle", "_topic")

    def __init__(self, socket, topic):
        # Inlines _PublishOpBase.__init__ on the per-publish path (no super() call);
        # test_native_publish_op_initializes_every_base_slot_like_base keeps them equal.
        self._socket = socket
        self._payload = _NO_PAYLOAD
        self._parts = None
        self._flags = 0
        self._submitted = False
        self._handle = int(socket._socket_handle.handle)
        self._topic = topic

    def submit(self):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        payload = self._payload_or_raise()
        self._submitted = True
        if self._parts is None:
            has_native_message = not (
                type(payload) is bytes
                or type(payload) is bytearray
                or type(payload) is memoryview
            ) and isinstance(payload, Message)
        else:
            has_native_message = False
            for part in self._parts:
                if (
                    type(part) is bytes
                    or type(part) is bytearray
                    or type(part) is memoryview
                ):
                    continue
                if isinstance(part, Message):
                    has_native_message = True
                    break
        if has_native_message:
            fallback = _PublisherSendOp(self._socket, self._topic)
            if self._parts is not None:
                fallback.messages(*self._parts)
            else:
                fallback.message(payload)
            fallback.flags(self._flags)
            return fallback.submit()

        native = _native_publisher_send_op_func(self._handle, self._topic)
        if self._parts is not None:
            native.messages(*self._parts)
        else:
            native.message(payload)
        native.flags(self._flags)
        submitted = native.submit()
        if not submitted:
            raise SubmitError(SubmitResult.BACKPRESSURED, errno.EAGAIN)
        return None


class _RequestOp:
    """Builder exposing awaitable and blocking request terminals."""

    __slots__ = (
        "_op_submit",
        "_op_submit_sync",
        "_parts",
        "_timeout",
        "_submitted",
    )

    def __init__(self, op_submit, op_submit_sync):
        self._op_submit = op_submit
        self._op_submit_sync = op_submit_sync
        self._parts = []
        self._timeout = 0
        self._submitted = False

    def message(self, payload):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        self._parts.append(payload)
        return self

    def messages(self, *payloads):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        self._parts.extend(payloads)
        return self

    def timeout(self, timeout):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        self._timeout = timeout
        return self

    def submit(self):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        if not self._parts:
            raise SubmitError(SubmitResult.INVALID_ARGUMENT, 0)
        self._submitted = True
        result, admitted, reply = self._op_submit(
            self._parts,
            _timeout_to_ms(self._timeout),
        )
        return RequestSubmission(result, admitted, reply)

    def submit_sync(self):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        if not self._parts:
            raise SubmitError(SubmitResult.INVALID_ARGUMENT, 0)
        self._submitted = True
        return self._op_submit_sync(
            self._parts,
            _timeout_to_ms(self._timeout),
        )


if _native_extension is not None:
    _native_extension.install_request_op(_RequestOp)


class _ReplyOp:
    """Own the fluent state for one raw ROUTER reply."""

    __slots__ = ("_op_callback", "_parts", "_submitted")

    def __init__(self, op_callback):
        self._op_callback = op_callback
        self._parts = []
        self._submitted = False

    def message(self, payload):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        self._parts.append(payload)
        return self

    def messages(self, *payloads):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        self._parts.extend(payloads)
        return self

    def submit(self):
        if self._submitted:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)
        if not self._parts:
            raise SubmitError(SubmitResult.INVALID_ARGUMENT, 0)
        self._submitted = True
        return self._op_callback(self._parts)


_managed_send_op = getattr(_native_extension, "managed_send_op", _ManagedSendOp)
_managed_reply_op = getattr(_native_extension, "managed_reply_op", None)


if _native_extension is not None:
    _SendSocket = _native_extension.SocketSendMixin
else:

    class _SendSocket:
        """``send()`` for sockets that need no routing target."""

        def send(self):
            return _managed_send_op(self)


class _CompletionSocket:
    """Lifecycle glue for one socket-local pull completion owner."""

    def _init_completion_socket(self):
        self._completion_owner = CompletionOwner(self)

    def _send_to(self, routing_id):
        target = None if routing_id is None else _validated_routing_id_bytes(routing_id)
        return _managed_send_op(self, target)

    def _submit_send(self, target, payload, synchronous):
        if synchronous:
            return self._completion_owner.submit_send_sync(target, payload)
        result, admitted = self._completion_owner.submit_send(target, payload)
        return SendSubmission(result, admitted)

    def close(self):
        super().close()
        owner = getattr(self, "_completion_owner", None)
        if owner is not None:
            # Core owns the close/submit race: only a successful close ends the owner.
            owner.shutdown()
            owner.finish_shutdown()


class PairSocket(_SendSocket, _CompletionSocket, _EndpointSocket, _MessageSocket):
    _socket_type_value = SocketType.PAIR

    def __init__(self, context):
        super().__init__(context)
        self._init_completion_socket()


class DealerSocket(
    _SendSocket,
    _CompletionSocket,
    _EndpointSocket,
    _DealerOptionSocket,
    _RoutingIdSocket,
    _MessageSocket,
):
    _socket_type_value = SocketType.DEALER

    def __init__(self, context):
        super().__init__(context)
        self._init_completion_socket()

    def request(self):
        return _RequestOp(
            lambda parts, timeout_ms: self._completion_owner.submit_request(
                None, parts, timeout_ms
            ),
            lambda parts, timeout_ms: (
                self._completion_owner.submit_request_sync(None, parts, timeout_ms)
            ),
        )

class RouterSocket(
    _CompletionSocket,
    _EndpointSocket,
    _RouterOptionSocket,
    _RoutingIdSocket,
    _RoutedMessageSocket,
):
    _socket_type_value = SocketType.ROUTER

    def __init__(self, context):
        super().__init__(context)
        self._reply_owner = object()
        self._init_completion_socket()

    @property
    def router_options(self):
        return create_router_socket_options(self)

    def send(self, routing_id):
        return self._send_to(routing_id)

    def request(self, peer_rid):
        return _RequestOp(
            lambda parts, timeout_ms: self._completion_owner.submit_request(
                peer_rid, parts, timeout_ms
            ),
            lambda parts, timeout_ms: (
                self._completion_owner.submit_request_sync(peer_rid, parts, timeout_ms)
            ),
        )

    def reply(self, routing_id, token):
        if not _reply_token_owner_matches(token, self._reply_owner):
            raise SubmitError(SubmitResult.INVALID_ARGUMENT, errno.EINVAL)
        if _managed_reply_op is not None:
            return _managed_reply_op(self, routing_id, token)
        return _ReplyOp(lambda parts: self._reply_payload(routing_id, token, parts))

    def _reply_payload(self, routing_id, token, payload):
        handle = self._handle
        if handle is None:
            raise SubmitError(SubmitResult.TERMINATED, ErrorCode.ETERM)
        if _native_extension is not None:
            target = _validated_routing_id_bytes(routing_id)
            native_parts = _materialize_native_parts(payload)
            rc, internal_errno, _ = _native_extension.submit_storage(
                handle, target, native_parts, 0, 0, None,
                _reply_token_value(token),
            )
        else:
            native_rid = _copy_routing_id(routing_id)
            rc, internal_errno = _submit_parts(
                _materialize_native_parts(payload),
                lambda parts_ptr, part_count: lib().zlink_reply(
                    handle,
                    ctypes.byref(native_rid),
                    ctypes.c_uint64(_reply_token_value(token)),
                    parts_ptr,
                    part_count,
                ),
            )
        _consume_submitted_messages(payload, rc)
        if rc != int(SubmitResult.OK):
            _raise_result_error(SubmitError, SubmitResult, rc, internal_errno)

    def _replace_router_received(
        self, received, owner, routing_id, token_value, route_generation=0
    ):
        received._replace(
            owner,
            routing_id=routing_id,
            reply_token=(
                _reply_token_from_native(self._reply_owner, token_value)
                if token_value != 0
                else None
            ),
            router_socket=self,
            route_generation=route_generation,
        )

    def routes_snapshot(self):
        """Returns the Core-selected route of every routing id as one atomic
        snapshot. A routing id without a row has no selected route. A
        successful snapshot clears ``PollEventFlag.POLLROUTE`` readiness
        unless a later change raced with it. Call it only from the socket's
        single route observer.

        :returns: A list of :class:`RouterRoute`.
        """
        native = lib()
        handle = self._handle
        count = ctypes.c_size_t()
        capacity = 16
        while True:
            rows = (ZlinkRouterRoute * capacity)()
            rc = native.zlink_router_routes_snapshot(handle, rows, capacity, ctypes.byref(count))
            if rc != ConfigResult.BUFFER_TOO_SMALL or count.value <= capacity:
                break
            capacity = count.value
        if rc != ConfigResult.OK:
            _raise_result_error(ConfigError, ConfigResult, rc, native.zlink_errno())
        return [
            RouterRoute(_routing_id_bytes(row.rid), row.route_generation)
            for row in rows[:count.value]
        ]

    def recv_into(self, received, *, flags=0):
        """Receives a routed message into a caller-provided ``Received`` object.

        Pass a long-lived :py:class:`Received` as the first positional
        argument and the binding refills its internal state in place each
        successful call. The public receive contract is the caller-provided
        storage contract described in ``bindings/doc/spec/README.md``.

        :param received: Caller-provided :py:class:`Received` storage.
        :returns: ``True`` on success or ``False`` when DONTWAIT finds no data.
        """
        if received is None:
            raise TypeError("received must be a Received")
        if _native_extension is not None:
            return _native_extension.router_recv_into(
                self._socket_handle.handle, int(flags), received,
                _OwnedReceivedMessage, _NativeReceivedMessage, RoutingId,
                self, _reply_token_from_native,
            )
        try:
            source_rid = ctypes.POINTER(ZlinkRoutingId)()
            token_value = ctypes.c_uint64()
            capacity = 1
            native_parts = (ZlinkMsg * capacity)()
            while True:
                part_count = ctypes.c_size_t()
                rc = lib().zlink_router_recv(
                    self._handle,
                    ctypes.byref(source_rid),
                    ctypes.byref(token_value),
                    native_parts,
                    capacity,
                    ctypes.byref(part_count),
                    int(flags),
                )
                if rc != int(RecvResult.BUFFER_TOO_SMALL):
                    break
                if part_count.value <= capacity:
                    _raise_result_error(
                        RecvError, RecvResult, RecvResult.INTERNAL_ERROR, errno.EPROTO
                    )
                capacity = part_count.value
                native_parts = (ZlinkMsg * capacity)()
            if rc != int(RecvResult.OK):
                _raise_result_error(RecvError, RecvResult, rc, lib().zlink_errno())
            if part_count.value == 0 or part_count.value > capacity:
                _raise_result_error(
                    RecvError, RecvResult, RecvResult.INTERNAL_ERROR, errno.EPROTO
                )
        except RecvError as ex:
            if int(flags) & 1 and ex.result == RecvResult.NO_DATA:
                return False
            raise
        route_generation = lib().zlink_router_recv_route_generation(self._handle)
        routing_id = _routing_id_bytes(source_rid.contents) if source_rid else None
        self._replace_router_received(
            received,
            _ReceivedPartsOwner(native_parts, part_count.value),
            routing_id,
            int(token_value.value),
            route_generation,
        )
        return True

class StreamSocket(
    _CompletionSocket,
    _BindSocket,
    _StreamOptionSocket,
    _RoutingIdSocket,
    _RoutedMessageSocket,
):
    _socket_type_value = SocketType.STREAM

    def __init__(self, context):
        super().__init__(context)
        self._init_completion_socket()

    def send(self, routing_id):
        return self._send_to(routing_id)

    def disconnect_rid(self, peer_rid):
        native = _copy_routing_id(peer_rid)
        rc = lib().zlink_disconnect_rid(self._handle, ctypes.byref(native))
        if rc != 0:
            _raise_result_error(ConnectError, ConnectResult, rc, lib().zlink_errno())

    def recv_packet_into(self, out, *, flags=0):
        if out is None or not hasattr(out, "_begin_receive"):
            raise TypeError("out must be a StreamPacket")
        out._begin_receive()
        claimed = True
        source_rid = ctypes.POINTER(ZlinkRoutingId)()
        header_native = ZlinkMsg()
        body_native = ZlinkMsg()
        header_valid = False
        body_valid = False
        try:
            rc = lib().zlink_msg_init(ctypes.byref(header_native))
            if rc != 0:
                _raise_result_error(RecvError, RecvResult, rc, lib().zlink_errno())
            header_valid = True
            rc = lib().zlink_msg_init(ctypes.byref(body_native))
            if rc != 0:
                _raise_result_error(RecvError, RecvResult, rc, lib().zlink_errno())
            body_valid = True
            rc = lib().zlink_stream_recv_packet(
                self._handle,
                ctypes.byref(source_rid),
                ctypes.byref(header_native),
                ctypes.byref(body_native),
                int(flags),
            )
            if rc == int(RecvResult.NO_DATA):
                return False
            if rc != int(RecvResult.OK):
                _raise_result_error(RecvError, RecvResult, rc, lib().zlink_errno())
            if not source_rid or source_rid.contents.size == 0:
                raise RecvError(RecvResult.INTERNAL_ERROR, errno.EPROTO)

            routing_id = RoutingId.from_(_routing_id_bytes(source_rid.contents))
            header = Message.__new__(Message)
            header._msg = header_native
            header._valid = True
            header._keepalive = None
            body = Message.__new__(Message)
            body._msg = body_native
            body._valid = True
            body._keepalive = None
            header_valid = False
            body_valid = False
            out._finish_receive(routing_id, header, body)
            claimed = False
            return True
        finally:
            if header_valid:
                lib().zlink_msg_close(ctypes.byref(header_native))
            if body_valid:
                lib().zlink_msg_close(ctypes.byref(body_native))
            if claimed:
                out._finish_receive()


class PubSocket(
    _EndpointSocket,
    _PublisherOptionSocket,
    _PublisherSocket,
):
    _socket_type_value = SocketType.PUB

    @property
    def pub_options(self):
        return create_pub_socket_options(self)

    def publish(self, topic):
        native = _native_publisher_send_op(self, topic)
        if native is not None:
            return native
        return _PublisherSendOp(self, topic)


class SubSocket(
    _EndpointSocket,
    _SubscriberOptionSocket,
    _SubscriberSocket,
):
    _socket_type_value = SocketType.SUB


class XPubSocket(
    _EndpointSocket,
    _PublisherOptionSocket,
    _PublisherSocket,
):
    _socket_type_value = SocketType.XPUB

    @property
    def pub_options(self):
        return create_pub_socket_options(self)

    def publish(self, topic):
        native = _native_publisher_send_op(self, topic)
        if native is not None:
            return native
        return _PublisherSendOp(self, topic)

    def _subscription_event(self, flags):
        routing_id = ctypes.POINTER(ZlinkRoutingId)()
        subscribed = ctypes.c_int()
        topic_len = ctypes.c_size_t()
        topic_storage, topic_buf, topic_capacity = _new_topic_receive_buffer()
        while True:
            topic_len.value = 0
            rc = lib().zlink_xpub_recv(
                self._handle,
                ctypes.byref(routing_id),
                ctypes.byref(subscribed),
                topic_buf,
                topic_capacity,
                ctypes.byref(topic_len),
                int(flags),
            )
            topic_storage, topic_buf, topic_capacity, retry = (
                _grow_topic_receive_buffer(
                    topic_storage, topic_buf, topic_capacity, topic_len, rc
                )
            )
            if not retry:
                break
        if rc != 0:
            _raise_result_error(RecvError, RecvResult, rc, lib().zlink_errno())
        return SubscriptionEvent(
            routing_id=_routing_id_bytes(routing_id.contents) if routing_id else None,
            topic=_decode_topic_text(
                _topic_receive_bytes(topic_buf, topic_capacity, topic_len.value)
            ),
            subscribed=bool(subscribed.value),
        )

    def receive_subscription_event_into(self, event: SubscriptionEvent, *, flags=0) -> bool:
        if event is None or not hasattr(event, "_adopt_from"):
            raise TypeError("event must be a SubscriptionEvent")
        try:
            fresh = self._subscription_event(flags)
        except RecvError as ex:
            if (int(flags) & 1) and ex.result == RecvResult.NO_DATA:
                return False
            raise
        event._adopt_from(fresh)
        return True


class XSubSocket(
    _EndpointSocket,
    _SubscriberOptionSocket,
    _SubscriberSocket,
):
    _socket_type_value = SocketType.XSUB


for _public_type in (
    PairSocket,
    DealerSocket,
    RouterSocket,
    StreamSocket,
    PubSocket,
    SubSocket,
    XPubSocket,
    XSubSocket,
):
    _public_type.__module__ = "zlink.contracts.sockets.socket"


def create_pair_socket(context):
    return PairSocket(context)


def create_dealer_socket(context):
    return DealerSocket(context)


def create_router_socket(context):
    return RouterSocket(context)


def create_stream_socket(context):
    return StreamSocket(context)


def create_pub_socket(context):
    return PubSocket(context)


def create_sub_socket(context):
    return SubSocket(context)


def create_xpub_socket(context):
    return XPubSocket(context)


def create_xsub_socket(context):
    return XSubSocket(context)


for _socket_type, _socket_cls in (
    (SocketType.PAIR, PairSocket),
    (SocketType.DEALER, DealerSocket),
    (SocketType.ROUTER, RouterSocket),
    (SocketType.STREAM, StreamSocket),
    (SocketType.PUB, PubSocket),
    (SocketType.SUB, SubSocket),
    (SocketType.XPUB, XPubSocket),
    (SocketType.XSUB, XSubSocket),
):
    _Socket._register_socket_type(_socket_type, _socket_cls)
