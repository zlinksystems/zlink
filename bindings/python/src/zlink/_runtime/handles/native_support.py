# SPDX-License-Identifier: MPL-2.0

import ctypes
import errno as _errno
import operator
from functools import partial

from ...contracts.core.routing_id import RoutingId
from ...contracts.errors.codes import (
    ConfigResult,
)
from ...contracts.sockets.codes import (
    RecvResult,
    RequestResult,
)
from ...contracts.errors.errors import (
    ConfigError,
    RecvError,
    ZlinkError,
    _TypedZlinkError,
)
from ..._native.ffi import ZlinkMsg, ZlinkRoutingId, _native_extension, lib


def _internal_errno():
    return ctypes.get_errno()


def _request_result_from_code(code):
    try:
        return RequestResult(int(code))
    except ValueError:
        # Keep a future Core result observable to the caller. Mapping it to a
        # known terminal result would change the wire contract silently.
        return int(code)


def _config_result_from_errno(err):
    if err == _errno.EFAULT:
        return ConfigResult.INVALID_HANDLE
    if err in (_errno.EINVAL, _errno.EMSGSIZE):
        return ConfigResult.INVALID_ARGUMENT
    if err in (_errno.ENOTSUP, getattr(_errno, "EOPNOTSUPP", _errno.ENOTSUP)):
        return ConfigResult.NOT_SUPPORTED
    if err in (
        _errno.EBUSY,
        _errno.ESTALE,
        _errno.EALREADY,
        getattr(_errno, "ESHUTDOWN", 108),
        _errno.ENOTCONN,
        _errno.ETIMEDOUT,
        _errno.EPROTO,
    ):
        return ConfigResult.INVALID_STATE
    if err == _errno.ENOENT:
        return ConfigResult.NOT_FOUND
    if err == _errno.EEXIST:
        return ConfigResult.CONFLICT
    if err == _errno.ENOBUFS:
        return ConfigResult.BUFFER_TOO_SMALL
    return ConfigResult.INTERNAL_ERROR


def _raise_zlink_error(error_type, result, internal_errno=None):
    if internal_errno is None:
        internal_errno = lib().zlink_errno()
    raise error_type(result, internal_errno)


def _raise_result_error(error_type, result_type, rc, internal_errno=None):
    try:
        result = result_type(int(rc))
    except ValueError:
        # Do not map an unknown native result to enum value zero. The typed
        # error preserves the raw result for forward-compatible diagnostics.
        result = int(rc)
    _raise_zlink_error(error_type, result, internal_errno)


def _raise_last_error():
    err = lib().zlink_errno()
    raise ZlinkError(err, err)


def _raise_mapped_error(error_type, mapper, internal_errno=None):
    if internal_errno is None:
        internal_errno = lib().zlink_errno()
    _raise_zlink_error(error_type, mapper(int(internal_errno)), int(internal_errno))


def _raise_config_error_from_errno(internal_errno=None):
    _raise_mapped_error(ConfigError, _config_result_from_errno, internal_errno)


def _as_bytes_view(data):
    if isinstance(data, bytes):
        return memoryview(data)
    if hasattr(data, "to_bytes") and callable(data.to_bytes):
        return memoryview(data.to_bytes())
    try:
        view = memoryview(data)
    except TypeError as exc:
        raise TypeError("data must support the buffer protocol") from exc
    if view.ndim != 1 or view.format != "B":
        try:
            view = view.cast("B")
        except TypeError:
            view = memoryview(bytes(view))
    if not view.c_contiguous:
        view = memoryview(bytes(view))
    return view


def _send_buffer(data):
    """Return a ctypes pointer for bytes or a byte view.

    The caller normalizes the input to ``bytes`` or a ``memoryview`` first
    (``_as_bytes_view``); other buffer types are not accepted here.
    """
    if isinstance(data, bytes):
        size = len(data)
        if size == 0:
            return None, 0, data
        return ctypes.c_char_p(data), size, data

    size = data.nbytes
    if size == 0:
        return None, 0, data
    if data.readonly:
        raw = data.tobytes()
        return ctypes.c_char_p(raw), size, raw
    return ctypes.addressof((ctypes.c_char * size).from_buffer(data)), size, data


def _validated_int32(value, *, field="value"):
    native = int(value)
    if native < -(1 << 31) or native > ((1 << 31) - 1):
        raise OverflowError(f"{field} must fit in signed 32-bit range")
    return native


def _validated_uint32(value, *, field="value"):
    native = int(value)
    if native < 0 or native > ((1 << 32) - 1):
        raise OverflowError(f"{field} must fit in unsigned 32-bit range")
    return native


def _validated_int64(value, *, field="value"):
    native = int(value)
    if native < -(1 << 63) or native > ((1 << 63) - 1):
        raise OverflowError(f"{field} must fit in signed 64-bit range")
    return native


def _validated_c_string_bytes(data, *, field="value", max_length=None):
    raw = bytes(_as_bytes_view(data))
    if b"\0" in raw:
        raise ValueError(f"{field} must not contain NUL bytes")
    if max_length is not None and len(raw) > max_length:
        raise ValueError(f"{field} must be at most {max_length} bytes")
    return raw


def _validated_c_string_value(value, *, field="value", max_length=None):
    if isinstance(value, str):
        return _validated_c_string_text(value, field=field, max_length=max_length)
    return _validated_c_string_bytes(value, field=field, max_length=max_length)


def _validated_c_string_text(text, *, field="value", max_length=None):
    if "\0" in text:
        raise ValueError(f"{field} must not contain NUL characters")
    raw = text.encode()
    if max_length is not None and len(raw) > max_length:
        raise ValueError(f"{field} must be at most {max_length} bytes")
    return raw


def _decode_topic_text(raw):
    return bytes(raw).decode("utf-8", errors="replace")


def _copy_routing_id(routing_id):
    view = _as_bytes_view(routing_id)
    size = view.nbytes
    if size <= 0 or size > 255:
        raise ValueError("routing_id length must be between 1 and 255")
    native = ZlinkRoutingId()
    native.size = size
    for index in range(size):
        native.data[index] = view[index]
    return native


def _validated_routing_id_bytes(routing_id):
    # A RoutingId validated its bytes when it was made (RoutingId.__init__ or a
    # trusted receive); routed sends pass one per call. Subclasses take the
    # generic path because they may override to_bytes().
    if type(routing_id) is RoutingId:
        return routing_id._raw
    raw = routing_id if isinstance(routing_id, bytes) else bytes(_as_bytes_view(routing_id))
    if not 0 < len(raw) <= 255:
        raise ValueError("routing_id length must be between 1 and 255")
    return raw


def _msg_data_ptr(msg):
    return lib().zlink_msg_data(ctypes.byref(msg))


def _msg_size(msg):
    if _native_extension is not None:
        return _native_extension.msg_size(msg)
    return int(lib().zlink_msg_size(ctypes.byref(msg)))


def _read_native_msg_into(get_msg, buffer, offset):
    with memoryview(buffer) as view:
        if view.readonly:
            raise TypeError("read_into requires a writable buffer")
        offset = operator.index(offset)
        # Buffer export and offset conversion can run code that closes the part.
        msg = get_msg()
        size = _msg_size(msg)
        if offset < 0 or offset > size:
            raise ValueError("offset is outside the message")
        count = min(view.nbytes, size - offset)
        if count:
            destination = ctypes.addressof(ctypes.c_char.from_buffer(view))
            ctypes.memmove(destination, _msg_data_ptr(msg) + offset, count)
        return count


def _msg_refcnt(msg):
    error_out = ctypes.c_int()
    value = int(lib().zlink_msg_refcnt(ctypes.byref(msg), ctypes.byref(error_out)))
    if value < 0:
        _raise_result_error(
            ConfigError,
            ConfigResult,
            error_out.value,
            lib().zlink_errno(),
        )
    return value


def _msg_to_bytes(msg):
    if _native_extension is not None:
        return _native_extension.msg_bytes(msg)
    size = _msg_size(msg)
    if size <= 0:
        return b""
    ptr = _msg_data_ptr(msg)
    if not ptr:
        return b""
    return ctypes.string_at(ptr, size)


def _init_msg_from_buffer(msg, data):
    source = data if isinstance(data, bytes) else _as_bytes_view(data)
    if _native_extension is not None:
        rc, internal_errno = _native_extension.msg_init_buffer(msg, source)
    else:
        ptr, size, _keepalive = _send_buffer(source)
        rc = lib().zlink_msg_init_size(ctypes.byref(msg), size)
        internal_errno = lib().zlink_errno() if rc != 0 else 0
        if rc == 0 and size:
            ctypes.memmove(_msg_data_ptr(msg), ptr, size)
    if rc != 0:
        _raise_result_error(ConfigError, ConfigResult, rc, internal_errno)


def _clone_native_msg(src):
    dst = ZlinkMsg()
    if _native_extension is not None:
        rc, internal_errno = _native_extension.msg_clone(dst, src)
    else:
        native = lib()
        rc = native.zlink_msg_init(ctypes.byref(dst))
        if rc == 0:
            rc = native.zlink_msg_copy(ctypes.byref(dst), ctypes.byref(src))
            if rc != 0:
                native.zlink_msg_close(ctypes.byref(dst))
        internal_errno = native.zlink_errno() if rc != 0 else 0
    if rc != 0:
        _raise_result_error(ConfigError, ConfigResult, rc, internal_errno)
    return dst


def _close_multipart(parts_ptr, part_count):
    if parts_ptr and part_count:
        lib().zlink_multipart_close(parts_ptr, part_count)


def _routing_id_bytes(routing_id):
    raw = bytes(routing_id.data[: routing_id.size])
    if not raw:
        return None
    return RoutingId(raw)


class _ReceivedPartsOwner:
    def __init__(self, parts_ptr, part_count):
        self._parts_ptr = parts_ptr
        self._part_count = part_count
        self._closed = False
        self._open_parts = [True] * part_count

    def msg(self, index):
        if self._closed or not self._open_parts[index]:
            raise RuntimeError("received message is closed")
        return self._parts_ptr[index]

    def _clone_native_part(self, index):
        return _clone_native_msg(self.msg(index))

    def size(self, index):
        return _msg_size(self.msg(index))

    def data(self, index):
        return memoryview(_msg_to_bytes(self.msg(index)))

    def to_bytes(self, index):
        return _msg_to_bytes(self.msg(index))

    def read_into(self, index, buffer, offset):
        # Check the indexed part after the buffer exporter has run.
        return _read_native_msg_into(partial(self.msg, index), buffer, offset)

    def close_part(self, index):
        if self._closed or not self._open_parts[index]:
            return
        self._open_parts[index] = False
        if not any(self._open_parts):
            self.close()

    def close(self):
        if self._closed:
            return
        _close_multipart(self._parts_ptr, self._part_count)
        self._parts_ptr = None
        self._open_parts = [False] * self._part_count
        self._closed = True


def _recv_native_parts(handle, flags):
    routing_id = ctypes.POINTER(ZlinkRoutingId)()
    capacity = 1
    parts_array = (ZlinkMsg * capacity)()
    while True:
        part_count = ctypes.c_size_t()
        rc = lib().zlink_recv(
            handle,
            ctypes.byref(routing_id),
            parts_array,
            capacity,
            ctypes.byref(part_count),
            int(flags),
        )
        if rc != int(RecvResult.BUFFER_TOO_SMALL):
            break
        if part_count.value <= capacity:
            _raise_result_error(
                RecvError, RecvResult, RecvResult.INTERNAL_ERROR, _errno.EPROTO
            )
        capacity = part_count.value
        parts_array = (ZlinkMsg * capacity)()
    if rc != int(RecvResult.OK):
        _raise_result_error(RecvError, RecvResult, rc, lib().zlink_errno())
    if part_count.value == 0 or part_count.value > capacity:
        _raise_result_error(
            RecvError, RecvResult, RecvResult.INTERNAL_ERROR, _errno.EPROTO
        )
    routing = _routing_id_bytes(routing_id.contents) if routing_id else None
    return routing, _ReceivedPartsOwner(parts_array, part_count.value)
