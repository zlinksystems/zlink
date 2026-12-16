# SPDX-License-Identifier: MPL-2.0

"""Socket-local pull completion ownership for Core operations."""

import asyncio
import ctypes
import errno
import threading
import time
from itertools import count
from weakref import WeakKeyDictionary, ref

from ..._native.atomic import AtomicWord, Snapshot
from ..._native.ffi import (
    ZLINK_COMPLETION_REQUEST,
    ZLINK_COMPLETION_SEND,
    ZLINK_COMPLETION_WRITABLE,
    ZLINK_DONTWAIT,
    ZLINK_SEND_ADMITTED,
    ZLINK_SEND_NOT_FOUND,
    ZLINK_SEND_NOT_CONNECTED,
    ZlinkCompletion,
    ZlinkMsg,
    lib,
)
from ...contracts.core.routing_id import RoutingId
from ...contracts.errors.codes import ConfigResult, ErrorCode
from ...contracts.errors.errors import (
    ConfigError,
    RecvError,
    RequestError,
    SubmitError,
)
from ...contracts.sockets.codes import RecvResult, RequestResult, SubmitResult
from ..handles.native_support import (
    _as_bytes_view,
    _close_multipart,
    _clone_native_msg,
    _copy_routing_id,
    _raise_result_error,
    _request_result_from_code,
    _native_extension,
)
from .message_materializer import Message
from .native_parts import (
    _consume_submitted_messages,
    _materialize_native_parts,
    _payload_parts,
    _submit_native_payload_sync,
)


_completion_contexts = count(1)


class _CompletedSendAdmission:
    """The completed Future protocol, shared by successful sends on a loop."""

    __slots__ = ("_loop_ref",)
    _asyncio_future_blocking = False

    def __init__(self, loop):
        try:
            self._loop_ref = ref(loop)
        except TypeError:
            # A loop without weak-reference support is held strongly; such an
            # admission is per send and never stored in the per-loop cache.
            self._loop_ref = lambda: loop

    def get_loop(self):
        return self._loop_ref()

    def done(self):
        return True

    def cancelled(self):
        return False

    def cancel(self, msg=None):
        return False

    def result(self):
        return None

    def exception(self):
        return None

    def add_done_callback(self, fn, *, context=None):
        loop = self.get_loop()
        if loop is None:
            raise RuntimeError("Event loop is closed")
        loop.call_soon(fn, self, context=context)

    def remove_done_callback(self, fn):
        return 0

    def __await__(self):
        return iter(())


def _snapshot_send_part(part, snapshots):
    if isinstance(part, bytes):
        return part
    if isinstance(part, Message):
        if not part._valid:
            raise ConfigError(ConfigResult.INVALID_HANDLE, errno.EFAULT)
        snapshot = Message.__new__(Message)
        snapshot._valid = False
        snapshots.append(snapshot)
        snapshot._keepalive = part._keepalive
        snapshot._msg = _clone_native_msg(part._msg)
        snapshot._valid = True
        return snapshot
    return bytes(_as_bytes_view(part))


def _initial_send_payload(payload, snapshots):
    # Core consumes its input array and releases the GIL. Keep a native
    # reference to each Message and freeze mutable buffers for a possible retry.
    if not isinstance(payload, (tuple, list)):
        return _snapshot_send_part(payload, snapshots)
    return [_snapshot_send_part(part, snapshots) for part in _payload_parts(payload)]


def _submit_error(result, internal_errno):
    try:
        result = SubmitResult(int(result))
    except ValueError:
        result = int(result)
    return SubmitError(result, int(internal_errno))


def _close_messages(messages):
    if not isinstance(messages, list):
        return
    for message in messages:
        try:
            message.close()
        except Exception:
            pass


def _request_errno(result):
    return {
        RequestResult.TIMED_OUT: errno.ETIMEDOUT,
        RequestResult.NOT_FOUND: errno.ENOENT,
        RequestResult.TERMINATED: ErrorCode.ETERM,
        RequestResult.PROTOCOL_ERROR: errno.EPROTO,
        RequestResult.REJECTED: errno.EACCES,
        RequestResult.CONFLICT: errno.EEXIST,
        RequestResult.BUSY: errno.EBUSY,
        RequestResult.NOT_CONNECTED: errno.ENOTCONN,
        RequestResult.INVALID_ARGUMENT: errno.EINVAL,
        RequestResult.INVALID_STATE: ErrorCode.EFSM,
        RequestResult.NOT_SUPPORTED: errno.ENOTSUP,
        RequestResult.BACKPRESSURED: errno.EAGAIN,
    }.get(result, errno.EIO)


# Attempt and record writers are exclusive. Shutdown sets STOP and leaves
# cleanup to the writer if it has already claimed the entry.
_ATTEMPT, _RECORD, _STOP, _RETRY = 1, 2, 4, 8


class _CompletionEntry(AtomicWord):
    """Join native submit publication with one captured completion."""

    __slots__ = (
        "kind",
        "loop",
        "future",
        "admitted",
        "_settled_event",
        "context",
        "_published",
        "_captured",
        "_settled",
        "_detached",
        "_value",
        "_error",
        "_native_wait",
        "_captured_completion_id",
        "_captured_context",
        "completion_id",
    )

    def __new__(cls, *args, **kwargs):
        entry = super().__new__(cls)
        # Core may still echo a retired context after this entry is released.
        entry.context = next(_completion_contexts)
        return entry

    def __init__(self, kind, loop=None):
        self.kind = kind
        self.loop = loop
        self.admitted = loop.create_future() if loop is not None else None
        self.future = (
            self.admitted
            if kind == ZLINK_COMPLETION_SEND
            else loop.create_future() if loop is not None else None
        )
        self._settled_event = threading.Event() if loop is None else None
        self._published = False
        self._captured = False
        self._settled = False
        self._detached = False
        self._value = None
        self._error = None
        self._native_wait = False
        self._captured_completion_id = 0
        self._captured_context = 0
        self.completion_id = 0

    def _claim_attempt(self):
        # Either take the released entry or leave one retry for its reader.
        while not self.cas(0, _ATTEMPT):
            phase = self.load()
            if not phase:
                continue
            if phase != _RECORD or self.cas(_RECORD, _RECORD | _RETRY):
                return False
        return True

    # Native installations replace the lifetime handlers with descriptors.
    # Their Python bodies also support extension-free ctypes installations.
    def publish(self, completion_id):
        discarded = None
        if self._settled:
            return False
        self.completion_id = int(completion_id)
        self._published = True
        self._native_wait = self.completion_id != 0
        if self.kind == ZLINK_COMPLETION_REQUEST and self._captured:
            token_matches = self._captured_completion_id == self.completion_id
            if not token_matches or self._captured_context != self.context:
                self._error = RequestError(
                    RequestResult.INTERNAL_ERROR,
                    errno.EPROTO,
                )
                discarded = self._value
                self._value = None
            if token_matches:
                self._native_wait = False
        deliver = self._settle_if_joined()
        _close_messages(discarded)
        self._deliver(deliver)
        return True

    def publish_request(self, completion_id):
        self.succeed_admission()
        return self.publish(completion_id)

    def succeed_send(self):
        if self._settled:
            return
        self._published = True
        self._captured = True
        self._native_wait = False
        deliver = self._settle_if_joined()
        self._deliver(deliver)

    def succeed_admission(self):
        future = self.admitted
        if future is None or future.done():
            return

        def finish():
            if not future.done():
                future.set_result(None)

        if getattr(self.loop, "_thread_id", None) == threading.get_ident():
            finish()
            return
        try:
            self.loop.call_soon_threadsafe(finish)
        except RuntimeError:
            pass

    def _submit_failed(self, error):
        self.fail(error)

    def fail(self, error):
        if self._settled:
            return
        self._published = True
        self._captured = True
        self._error = error
        deliver = self._settle_if_joined()
        self._deliver(deliver)

    def await_writable(self, completion_id):
        if self._settled:
            return False
        self.completion_id = int(completion_id)
        self._published = True
        self._captured = False
        self._native_wait = True
        return True

    def consume_writable(self, completion_id):
        if not self._published or self.completion_id != int(completion_id):
            return False
        self.completion_id = 0
        self._published = False
        self._native_wait = False
        return True

    def retire_native(self, completion_id):
        if not self._native_wait or self.completion_id != int(completion_id):
            return False
        self.completion_id = 0
        self._native_wait = False
        return True

    def capture(self, completion):
        value = None
        failure = None
        completion_id = int(completion.completion_id)
        context = int(completion.user_context or 0)
        already_captured = self._captured
        correlation_invalid = self._published and (
            completion_id != self.completion_id or context != self.context
        )
        try:
            if already_captured:
                pass
            elif correlation_invalid:
                failure = RequestError(RequestResult.INTERNAL_ERROR, errno.EPROTO)
            elif int(completion.kind) != ZLINK_COMPLETION_REQUEST:
                failure = RequestError(RequestResult.INTERNAL_ERROR, errno.EPROTO)
            else:
                result = _request_result_from_code(int(completion.request_result))
                if result != RequestResult.OK:
                    failure = RequestError(result, _request_errno(result))
                else:
                    value = []
                    try:
                        if _native_extension is not None:
                            value = _native_extension.completion_messages(
                                completion, Message, ZlinkMsg
                            )
                        else:
                            for index in range(int(completion.reply_part_count)):
                                message = Message.__new__(Message)
                                message._msg = _clone_native_msg(completion.reply_parts[index])
                                message._valid = True
                                message._keepalive = None
                                value.append(message)
                    except BaseException:
                        _close_messages(value)
                        value = None
                        failure = RequestError(RequestResult.INTERNAL_ERROR, errno.EIO)
        finally:
            lib().zlink_completion_close(ctypes.byref(completion))

        if self._captured or self.load() & _STOP:
            _close_messages(value)
            return
        self._value = value
        self._captured_completion_id = completion_id
        self._captured_context = context
        if self._published:
            token_matches = completion_id == self.completion_id
            if not token_matches or context != self.context:
                failure = RequestError(
                    RequestResult.INTERNAL_ERROR,
                    errno.EPROTO,
                )
                discarded = self._value
                self._value = None
            else:
                discarded = None
            if token_matches:
                self._native_wait = False
        else:
            discarded = None
        self._error = failure
        self._captured = True
        deliver = self._settle_if_joined()
        _close_messages(discarded)
        self._deliver(deliver)

    def shutdown(self):
        internal_errno = getattr(errno, "ESHUTDOWN", errno.ECANCELED)
        error = (
            SubmitError(SubmitResult.TERMINATED, internal_errno)
            if self.kind == ZLINK_COMPLETION_SEND
            else RequestError(RequestResult.TERMINATED, internal_errno)
        )
        if self._settled:
            return
        self._published = True
        self._captured = True
        self._native_wait = False
        self._error = error
        deliver = self._settle_if_joined()
        self._deliver(deliver)

    def _settle_if_joined(self):
        if not self._published or not self._captured or self._settled:
            return None
        self._settled = True
        if self.loop is None:
            self._settled_event.set()
        return self._value, self._error, self._detached

    def _deliver(self, deliver):
        if deliver is None or self.future is None:
            return
        value, error, detached = deliver
        if detached:
            _close_messages(value)
            return

        def finish():
            detached_now = self._detached
            if detached_now:
                _close_messages(value)
                return
            if self.admitted is not None and not self.admitted.done():
                if error is not None:
                    self.admitted.set_exception(error)
                    if self.admitted is not self.future:
                        self.admitted.exception()
                else:
                    self.admitted.set_result(None)
            if self.future.done():
                _close_messages(value)
                return
            if not self.future.done():
                if error is not None:
                    self.future.set_exception(error)
                else:
                    self.future.set_result(value)

        if getattr(self.loop, "_thread_id", None) == threading.get_ident():
            finish()
            return
        try:
            self.loop.call_soon_threadsafe(finish)
        except RuntimeError:
            _close_messages(value)

    def detach(self):
        value = None
        self._detached = True
        if self.future is not None and self.future.done() and not self.future.cancelled():
            try:
                if self.future.exception() is None:
                    value = self.future.result()
            except BaseException:
                pass
        _close_messages(value)
        for future in (self.admitted, self.future):
            if future is not None and future.done() and not future.cancelled():
                try:
                    future.exception()
                except BaseException:
                    pass

    async def wait_async(self):
        if self.future is None:
            if self._settled:
                if self._error is not None:
                    raise self._error
                return self._value
            self.future = self.loop.create_future()
        try:
            return await asyncio.shield(self.future)
        except asyncio.CancelledError:
            self.detach()
            raise

    def wait_request(self):
        if not self._settled:
            self._settled_event.wait()
        if self._error is not None:
            raise self._error
        value = self._value
        self._value = None
        return value

    @property
    def abandoned(self):
        """True once the caller cancelled or dropped an awaitable stage."""

        return any(
            future is not None and future.cancelled()
            for future in (self.admitted, self.future)
        )

    def abandon(self):
        """Release the staged message of an abandoned operation for good.

        The entry settles without an error and without a result; a Core token
        that is still outstanding ends when its completion arrives.
        """

        self._release_payload()
        if self._settled:
            return
        self._published = True
        self._captured = True
        self._detached = True
        self._settled = True
        if self.loop is None:
            self._settled_event.set()
        for future in (self.admitted, self.future):
            if future is not None and not future.done():
                future.cancel()

    @property
    def settled(self):
        return self._settled

    @property
    def waiting_native(self):
        return self._native_wait

    @property
    def releasable(self):
        return self._settled and not self._native_wait


class _SendEntry(_CompletionEntry):
    """One managed SEND packet across any number of WRITABLE retries."""

    __slots__ = ("target", "payload")

    def __init__(self, loop, target, native_parts):
        super().__init__(ZLINK_COMPLETION_SEND, loop)
        self.target = None if target is None else bytes(target)
        self.payload = native_parts

    def clone_payload(self):
        """Clone the retained zlink_msg values for one consuming submit call."""

        if self.payload is None:
            return None
        clones = (ZlinkMsg * len(self.payload))()
        initialized = 0
        try:
            for native in self.payload:
                clones[initialized] = _clone_native_msg(native)
                initialized += 1
        except BaseException:
            _close_multipart(clones, initialized)
            raise
        return clones

    def _release_payload(self):
        native_parts = self.payload
        self.payload = None
        self.target = None
        # Native staging releases its slots when the last reference is dropped.
        if isinstance(native_parts, (ctypes.Array, list)):
            for native in native_parts:
                lib().zlink_msg_close(ctypes.byref(native))

    def succeed_send(self):
        self._release_payload()
        super().succeed_send()

    def fail(self, error):
        self._release_payload()
        super().fail(error)

    def shutdown(self):
        self._release_payload()
        super().shutdown()


class _RequestEntry(_CompletionEntry):
    """One REQUEST while it waits for admission and then its reply."""

    __slots__ = ("target", "payload", "timeout_ms")

    def __init__(self, loop, timeout_ms, target=None, payload=None):
        super().__init__(ZLINK_COMPLETION_REQUEST, loop)
        self.target = None if target is None else bytes(target)
        self.timeout_ms = int(timeout_ms)
        self.payload = None if payload is None else _materialize_native_parts(payload)

    # SEND and REQUEST retain the same independently owned native snapshot.
    clone_payload = _SendEntry.clone_payload
    _release_payload = _SendEntry._release_payload

    @property
    def waiting_admission(self):
        return self.payload is not None

    def publish_request(self, completion_id):
        self._release_payload()
        return super().publish_request(completion_id)

    def fail(self, error):
        self._release_payload()
        super().fail(error)

    def shutdown(self):
        waiting_admission = self.waiting_admission
        self._release_payload()
        if waiting_admission:
            _CompletionEntry.fail(
                self,
                SubmitError(
                    SubmitResult.TERMINATED,
                    getattr(errno, "ESHUTDOWN", errno.ECANCELED),
                ),
            )
            return
        super().shutdown()


if _native_extension is not None:
    _native_extension.install_entry_methods(_CompletionEntry, _SendEntry, _RequestEntry)


class _DrainResult:
    __slots__ = ("total_count",)

    def __init__(self, total_count=0):
        self.total_count = int(total_count)


class CompletionOwner:
    """Own one socket completion queue and its provisional registry."""

    def __init__(self, socket):
        self._socket = socket
        self._consumer = AtomicWord()
        self._waiters = {}
        self._entries = {}
        self._entries_by_id = {}
        self._early_writable = {}
        self._early_records = {}
        self._completed_sends = WeakKeyDictionary()
        self._public = Snapshot((None, 0))
        self._shutdown = False

    @property
    def _public_owner(self):
        return self._public.read()[0]

    def _stop_entry(self, entry):
        self._unregister(entry)
        entry.shutdown()

    def _release_contended(self, entry):
        if entry.cas(_RECORD | _RETRY, 0):
            if not entry.settled:
                self._defer_retry(entry)
        else:
            self._stop_entry(entry)

    def _release_writer(self, entry, phase):
        try:
            if phase == _ATTEMPT and self._early_records:
                self._finish_early(entry)
        finally:
            if not entry.cas(phase, 0):
                self._release_contended(entry)

    def _finish_early(self, entry):
        # Settle an offered record on the submitter. Only async submissions
        # can produce a WRITABLE retry, on their own event loop.
        if not entry.waiting_native or entry.load() & _STOP:
            return
        completion = self._early_records.pop(entry.context, None)
        if completion is not None and self._consume_record(entry, completion):
            try:
                entry.loop.call_soon(self._retry_attempt(entry), entry)
            except RuntimeError as error:
                entry.fail(error)
                self._unregister(entry)

    def _join_record(self, context):
        # First SEND and blocking REQUEST reserve only the context. Core
        # cannot emit a blocking REQUEST record before admission.
        while True:
            if context not in self._early_writable:
                entry = self._entries.get(context)
                if entry is None or entry.cas(0, _RECORD):
                    return entry
                if entry.load() == _STOP:
                    return None
            time.sleep(0)  # Join an early record with its submit result.

    def _register(self, entry):
        if self._shutdown:
            raise SubmitError(
                SubmitResult.INVALID_STATE,
                getattr(errno, "ESHUTDOWN", errno.ECANCELED),
            )
        self._entries[entry.context] = entry
        if self._shutdown:
            self._unregister(entry)
            raise SubmitError(SubmitResult.INVALID_STATE, 0)

    def _unregister(self, entry):
        self._entries.pop(entry.context, None)
        self._early_writable.pop(entry.context, None)
        completion_id = int(entry.completion_id)
        if self._entries_by_id.get(completion_id) is entry:
            self._entries_by_id.pop(completion_id, None)

    def _track_native_wait(self, entry):
        completion_id = int(entry.completion_id)
        if completion_id == 0:
            return False
        previous = self._entries_by_id.setdefault(completion_id, entry)
        if previous is not entry:
            entry.fail(SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO))
            return False
        return True

    def _release_native_wait(self, entry, completion_id):
        completion_id = int(completion_id)
        if self._entries_by_id.get(completion_id) is entry:
            self._entries_by_id.pop(completion_id, None)

    def _fail_drain_wait(self, internal_errno):
        for entry in self._entries.copy().values():
            if not entry.cas(0, _RECORD):
                continue
            try:
                self._fail_waiter(entry, internal_errno)
            finally:
                self._release_writer(entry, _RECORD)

    def _fail_waiter(self, entry, internal_errno):
        if entry.kind == ZLINK_COMPLETION_SEND or (
            isinstance(entry, _RequestEntry) and entry.waiting_admission
        ):
            entry.fail(
                SubmitError(
                    SubmitResult.INTERNAL_ERROR,
                    int(internal_errno) or errno.EIO,
                )
            )
        else:
            entry.fail(
                RequestError(
                    RequestResult.INTERNAL_ERROR,
                    int(internal_errno) or errno.EIO,
                )
            )
        if entry.releasable:
            self._unregister(entry)

    def transfer_to_public(self, poller_owner):
        while True:
            current = self._public.read()
            owner, count = current
            if self._shutdown:
                raise ConfigError(
                    ConfigResult.INVALID_STATE, getattr(errno, "ESHUTDOWN", errno.ECANCELED)
                )
            if owner is not None and owner is not poller_owner:
                raise ConfigError(ConfigResult.INVALID_STATE, errno.EBUSY)
            if self._public.replace(current, (poller_owner, count + 1)):
                if self._shutdown:
                    self.release_public(poller_owner)
                    raise ConfigError(ConfigResult.INVALID_STATE, 0)
                return

    def release_public(self, poller_owner):
        while True:
            current = self._public.read()
            owner, count = current
            if owner is not poller_owner:
                return
            if self._public.replace(current, (owner if count > 1 else None, count - 1)):
                if count == 1:
                    self._wake_waiter()
                return

    def _require_public_owner(self):
        if self._public_owner is None:
            raise SubmitError(SubmitResult.INVALID_STATE, 0)

    def _finish_rejected_submit(self, entry, result, internal_errno, completion_id):
        if completion_id != 0:
            if result == SubmitResult.BACKPRESSURED and internal_errno != errno.EAGAIN:
                result, internal_errno = SubmitResult.INTERNAL_ERROR, errno.EPROTO
            else:
                self._publish_writable(entry, completion_id)
                if result == SubmitResult.BACKPRESSURED:
                    return result
        error = _submit_error(result, internal_errno)
        entry._submit_failed(error)
        return error

    def _abort_rejected_submit(self, entry):
        self._unregister(entry)
        entry._release_payload()

    @staticmethod
    def _writable_record(completion):
        return (
            int(completion.completion_id),
            int(completion.user_context or 0),
            int(completion.kind),
            int(completion.send_result),
            int(completion.send_terminal_errno),
        )

    def _capture_writable(self, entry, completion):
        record = self._writable_record(completion)
        lib().zlink_completion_close(ctypes.byref(completion))
        return self._apply_writable(entry, *record)

    def _apply_writable(
        self, entry, completion_id, context, kind, send_result, terminal_errno
    ):
        token_matches = completion_id == entry.completion_id
        if token_matches:
            self._release_native_wait(entry, completion_id)
        token_consumed = token_matches and entry.consume_writable(completion_id)
        if not token_consumed:
            entry.fail(SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO))
            return False
        if entry.settled:
            return False
        if kind != ZLINK_COMPLETION_WRITABLE or context != entry.context:
            entry.fail(SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO))
            return False
        if send_result in (ZLINK_SEND_NOT_FOUND, ZLINK_SEND_NOT_CONNECTED):
            result = (SubmitResult.NOT_FOUND if send_result == ZLINK_SEND_NOT_FOUND
                      else SubmitResult.NOT_CONNECTED)
            entry.fail(SubmitError(result, terminal_errno))
            return False
        if send_result != ZLINK_SEND_ADMITTED or terminal_errno != 0:
            entry.fail(SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO))
            return False
        return True

    def _publish_writable(self, entry, completion_id):
        if entry.await_writable(completion_id):
            self._track_native_wait(entry)

    def _abandon(self, entry):
        entry.abandon()
        if entry.releasable:
            self._unregister(entry)

    def _discard_failed_request(self, entry):
        entry.detach()
        self._abandon(entry)

    def _dispatch_retry(self, entry):
        if entry.settled:
            return
        loop = entry.loop
        if loop is None or getattr(loop, "_thread_id", None) == threading.get_ident():
            self._retry_attempt(entry)(entry)
            return
        self._defer_retry(entry)

    def _retry_attempt(self, entry):
        return (
            self._attempt_request
            if isinstance(entry, _RequestEntry)
            else self._attempt_send
        )

    def _defer_retry(self, entry):
        try:
            entry.loop.call_soon_threadsafe(self._retry_attempt(entry), entry)
        except RuntimeError as error:
            if entry.cas(0, _RECORD):
                try:
                    entry.fail(error)
                    self._unregister(entry)
                finally:
                    self._release_writer(entry, _RECORD)

    def drain(self, caller=None):
        if self._shutdown or not self._consumer.cas(0, 1):
            return _DrainResult()
        try:
            return self._drain(caller)
        except RecvError as error:
            if (
                caller is not None
                and self._shutdown
                and error.result in (RecvResult.INVALID_HANDLE, RecvResult.TERMINATED)
            ):
                return _DrainResult()
            raise
        finally:
            self._release_consumer()

    def _process_completion(self, completion, retry_entries):
        context = int(completion.user_context or 0)
        entry = self._entries.get(context)
        if entry is None or not entry.cas(0, _RECORD):
            # Only the consumer offers a record. The submitter can take it
            # until it releases its phase. The consumer owns any remainder.
            self._early_records[context] = completion
            entry = self._join_record(context)
            completion = self._early_records.pop(context, None)
        if entry is None:
            if completion is not None:
                lib().zlink_completion_close(ctypes.byref(completion))
            return
        try:
            if completion is not None and self._consume_record(entry, completion):
                retry_entries.append(entry)
        finally:
            self._release_writer(entry, _RECORD)

    def _consume_record(self, entry, completion):
        completion_id = int(completion.completion_id)
        retry = False
        if entry.settled and entry.waiting_native:
            lib().zlink_completion_close(ctypes.byref(completion))
            if entry.retire_native(completion_id):
                self._release_native_wait(entry, completion_id)
        elif int(completion.kind) == ZLINK_COMPLETION_WRITABLE and isinstance(
            entry, (_SendEntry, _RequestEntry)
        ):
            retry = self._capture_writable(entry, completion)
        else:
            if completion_id == entry.completion_id:
                self._release_native_wait(entry, completion_id)
            entry.capture(completion)
        if entry.releasable:
            self._unregister(entry)
        return retry

    def _drain(self, caller=None):
        processed = 0
        retry_entries = []
        while True:
            public = self._public_owner
            if self._shutdown or (public is not None and public is not caller):
                break
            completion = ZlinkCompletion()
            completion.struct_size = ctypes.sizeof(ZlinkCompletion)
            rc = lib().zlink_completion_recv(
                self._socket._handle,
                ctypes.byref(completion),
                ZLINK_DONTWAIT,
            )
            if rc == int(RecvResult.NO_DATA):
                break
            if rc != int(RecvResult.OK):
                _raise_result_error(RecvError, RecvResult, rc, lib().zlink_errno())
            self._process_completion(completion, retry_entries)
            processed += 1
        for entry in retry_entries:
            self._dispatch_retry(entry)
        return _DrainResult(processed)

    @staticmethod
    def _close_unsubmitted(native_parts, start=0):
        for native in native_parts[start:]:
            lib().zlink_msg_close(ctypes.byref(native))

    def _submit_initial_send(self, target, parts, flags, context):
        return self._submit_parts_ctypes(
            target, _materialize_native_parts(parts), flags, context, None
        )

    def _submit_parts(self, target, native_parts, flags, entry=None, timeout_ms=None):
        context = 0 if entry is None else entry.context
        if _native_extension is not None:
            try:
                if isinstance(target, RoutingId):
                    target = target.to_bytes()
                return _native_extension.submit_storage(
                    self._socket._handle, target, native_parts, flags,
                    context, timeout_ms,
                )
            finally:
                # A submission error can retain this frame through its traceback.
                del native_parts
        return self._submit_parts_ctypes(target, native_parts, flags, context, timeout_ms)

    def _submit_parts_ctypes(self, target, native_parts, flags, context, timeout_ms):
        try:
            native_rid = None if target is None else _copy_routing_id(target)
        except BaseException:
            self._close_unsubmitted(native_parts)
            raise
        completion_id = ctypes.c_uint64(0)
        part_count = len(native_parts)
        completion_out = ctypes.byref(completion_id) if context else None
        context = ctypes.c_void_p(context) if context else None
        try:
            if timeout_ms is not None:
                rc = lib().zlink_request(
                    self._socket._handle,
                    None if native_rid is None else ctypes.byref(native_rid),
                    native_parts,
                    part_count,
                    flags,
                    int(timeout_ms),
                    context,
                    completion_out,
                )
            elif native_rid is None:
                rc = lib().zlink_send(
                    self._socket._handle,
                    native_parts,
                    part_count,
                    flags,
                    context,
                    completion_out,
                )
            else:
                rc = lib().zlink_send_rid(
                    self._socket._handle,
                    ctypes.byref(native_rid),
                    native_parts,
                    part_count,
                    flags,
                    context,
                    completion_out,
                )
        except BaseException:
            self._close_unsubmitted(native_parts)
            raise
        internal_errno = lib().zlink_errno() if rc != int(SubmitResult.OK) else 0
        return int(rc), internal_errno, int(completion_id.value)

    def _attempt_send(self, entry):
        if not entry._claim_attempt():
            return None
        try:
            return self._submit_send_attempt(entry)
        finally:
            self._release_writer(entry, _ATTEMPT)

    def _submit_send_attempt(self, entry):
        if self._shutdown or entry.settled:
            entry._release_payload()
            return None
        abandoned = entry.abandoned
        if abandoned:
            self._abandon(entry)
            return None
        try:
            native_parts = entry.clone_payload()
        except Exception as error:
            if self._shutdown or entry.settled:
                return None
            entry.fail(error)
            self._unregister(entry)
            return None
        if native_parts is None:
            return None
        try:
            rc, internal_errno, completion_id = self._submit_parts(
                entry.target, native_parts, ZLINK_DONTWAIT, entry
            )
        except BaseException as error:
            entry.fail(error)
            self._unregister(entry)
            return None
        # A successful retry retires its existing SEND entry.
        if rc == int(SubmitResult.OK):
            outcome = rc
            if completion_id != 0:
                self._publish_writable(entry, completion_id)
                entry.fail(SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO))
            else:
                entry.succeed_send()
        else:
            try:
                outcome = self._finish_rejected_submit(entry, rc, internal_errno, completion_id)
            except BaseException:
                self._abort_rejected_submit(entry)
                raise

        if entry.releasable:
            if self._entries.get(entry.context) is entry:
                self._unregister(entry)
        return outcome

    def _attempt_request(self, entry):
        if not entry._claim_attempt():
            return None
        try:
            return self._submit_request_attempt(entry)
        finally:
            self._release_writer(entry, _ATTEMPT)

    def _submit_request_attempt(self, entry):
        if self._shutdown or entry.settled:
            return
        abandoned = entry.abandoned
        if abandoned:
            self._abandon(entry)
            return
        try:
            native_parts = entry.clone_payload()
        except BaseException as error:
            if self._shutdown or entry.settled:
                return
            entry._submit_failed(error)
            self._unregister(entry)
            return
        if native_parts is None:
            return
        if self._shutdown or entry.settled:
            self._close_unsubmitted(native_parts)
            return
        try:
            rc, internal_errno, completion_id = self._submit_parts(
                entry.target,
                native_parts,
                ZLINK_DONTWAIT,
                entry,
                entry.timeout_ms,
            )
        except BaseException as error:
            entry._submit_failed(error)
            self._unregister(entry)
            return
        if rc == int(SubmitResult.OK):
            if completion_id == 0:
                outcome = SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO)
                entry._submit_failed(outcome)
            else:
                self._finish_request_submit(entry, completion_id)
                outcome = rc
        else:
            try:
                outcome = self._finish_rejected_submit(entry, rc, internal_errno, completion_id)
            except BaseException:
                self._abort_rejected_submit(entry)
                raise

        if entry.releasable:
            self._unregister(entry)
        return outcome

    @staticmethod
    def _finish_initial_submit(entry, payload, outcome):
        if outcome is None or isinstance(outcome, SubmitError):
            error = entry._error if outcome is None else outcome
            entry.detach()
            if error is not None:
                raise error
            raise SubmitError(SubmitResult.INTERNAL_ERROR, errno.EIO)
        _consume_submitted_messages(
            payload, outcome, retry_retained=(outcome == SubmitResult.BACKPRESSURED)
        )
        return SubmitResult(outcome)

    def _begin_send(self):
        if self._shutdown:
            raise SubmitError(
                SubmitResult.INVALID_STATE,
                getattr(errno, "ESHUTDOWN", errno.ECANCELED),
            )
        context = next(_completion_contexts)
        self._early_writable[context] = None
        return context

    def _finish_initial_send(
        self, target, payload, parts, snapshots, loop, context, submitted
    ):
        result, internal_errno, completion_id = submitted
        if result == SubmitResult.OK:
            if snapshots:
                _consume_submitted_messages(payload, result)
            if completion_id:
                raise SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO)
            try:
                admission = self._completed_sends.get(loop)
            except TypeError:
                admission = _CompletedSendAdmission(loop)
            if admission is None:
                try:
                    admission = self._completed_sends.setdefault(
                        loop, _CompletedSendAdmission(loop)
                    )
                except TypeError:
                    admission = _CompletedSendAdmission(loop)
            return SubmitResult.OK, admission

        if result != SubmitResult.BACKPRESSURED or not completion_id:
            raise _submit_error(result, internal_errno)
        if internal_errno != errno.EAGAIN:
            raise SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO)

        materialize = (
            _materialize_native_parts if _native_extension is None
            else _native_extension.stage_send_parts
        )
        staged = materialize(parts)
        try:
            entry = _SendEntry(loop, target, staged)
        except BaseException:
            if _native_extension is None:
                self._close_unsubmitted(staged)
            raise
        del staged
        entry.context = context
        entry.cas(0, _ATTEMPT)
        try:
            if self._shutdown:
                # Close discarded the Core token and ended the public owner.
                raise SubmitError(SubmitResult.INVALID_STATE, 0)
            self._register(entry)
            self._publish_writable(entry, completion_id)
            has_owner = self._public_owner is not None
            if not has_owner:
                error = SubmitError(SubmitResult.INVALID_STATE, 0)
                entry._submit_failed(error)
                entry.detach()
            if entry.releasable:
                self._unregister(entry)
            if has_owner and snapshots:
                _consume_submitted_messages(payload, result, retry_retained=True)
        except BaseException:
            self._abort_rejected_submit(entry)
            raise
        finally:
            self._release_writer(entry, _ATTEMPT)
        if not has_owner:
            raise error
        return SubmitResult.BACKPRESSURED, entry.admitted

    def submit_send(self, target, payload):
        # With the extension, install_owner_methods replaces this method,
        # _begin_send and _submit_initial_send with native copies that keep
        # these steps and their order (hotpath.h owner_submit_send). Only a
        # successful SEND without Message parts finishes natively.
        loop = asyncio.get_running_loop()
        snapshots = []
        try:
            parts = _initial_send_payload(payload, snapshots)
            context = self._begin_send()
            try:
                submitted = self._submit_initial_send(target, parts, ZLINK_DONTWAIT, context)
                return self._finish_initial_send(
                    target, payload, parts, snapshots, loop, context, submitted
                )
            finally:
                self._early_writable.pop(context, None)
        finally:
            if snapshots:
                _consume_submitted_messages(snapshots, SubmitResult.OK)

    def submit_send_sync(self, target, payload):
        if _native_extension is not None:
            rc, internal_errno = _submit_native_payload_sync(
                self._socket._handle, target, payload
            )
            completion_id = 0
        else:
            native_parts = _materialize_native_parts(payload)
            rc, internal_errno, completion_id = self._submit_parts(target, native_parts, 0)
        _consume_submitted_messages(payload, rc)
        if rc != int(SubmitResult.OK):
            _raise_result_error(SubmitError, SubmitResult, rc, internal_errno)
        if completion_id != 0:
            raise SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO)

    def _finish_request_submit(self, entry, completion_id):
        if not entry.publish_request(completion_id):
            return
        if self._shutdown or self._entries.get(entry.context) is not entry:
            return
        if entry.releasable:
            self._unregister(entry)
            return
        self._track_native_wait(entry)

    def submit_request(self, target, payload, timeout_ms):
        loop = asyncio.get_running_loop()
        if self._shutdown:
            raise SubmitError(
                SubmitResult.INVALID_STATE,
                getattr(errno, "ESHUTDOWN", errno.ECANCELED),
            )
        self._require_public_owner()
        entry = _RequestEntry(loop, timeout_ms, target, payload)
        try:
            self._register(entry)
        except BaseException:
            entry._release_payload()
            raise
        try:
            outcome = self._attempt_request(entry)
        except BaseException:
            self._discard_failed_request(entry)
            raise
        try:
            result = self._finish_initial_submit(entry, payload, outcome)
        except SubmitError:
            raise
        except BaseException:
            self._discard_failed_request(entry)
            raise
        return result, entry.admitted, entry.future

    def submit_request_sync(self, target, payload, timeout_ms):
        if self._shutdown:
            raise SubmitError(
                SubmitResult.INVALID_STATE, getattr(errno, "ESHUTDOWN", errno.ECANCELED)
            )
        entry = _CompletionEntry(ZLINK_COMPLETION_REQUEST)
        native_parts = _materialize_native_parts(payload)
        self._early_writable[entry.context] = None
        try:
            rc, internal_errno, completion_id = self._submit_parts(
                target, native_parts, 0, entry, int(timeout_ms)
            )
            if rc != int(SubmitResult.OK):
                _raise_result_error(SubmitError, SubmitResult, rc, internal_errno)
            if not completion_id:
                _consume_submitted_messages(payload, rc)
                raise SubmitError(SubmitResult.INTERNAL_ERROR, errno.EPROTO)

            # Only the context was visible during admission. Publish the
            # admitted entry and token together, preserving a concurrent close.
            entry.cas(0, _ATTEMPT)
            try:
                self._register(entry)
            except SubmitError:
                entry.shutdown()
            else:
                self._finish_request_submit(entry, completion_id)
            finally:
                self._release_writer(entry, _ATTEMPT)
        finally:
            self._early_writable.pop(entry.context, None)
        _consume_submitted_messages(payload, rc)
        return self._wait_request(entry)

    def _wake_waiter(self):
        if not self._waiters or self._public_owner is not None:
            return
        while self._waiters:
            try:
                _, waiter = self._waiters.popitem()
            except KeyError:
                return
            if not waiter.settled:
                waiter._settled_event.set()
                return

    def _release_consumer(self):
        self._consumer.cas(1, 0)
        self._wake_waiter()

    def _wait_request(self, entry):
        while not entry.settled:
            entry._settled_event.clear()
            self._waiters[entry.context] = entry
            try:
                if entry.settled:
                    break
                if self._public_owner is not None or not self._consumer.cas(0, 1):
                    entry._settled_event.wait()
                    continue
            finally:
                self._waiters.pop(entry.context, None)
            try:
                while not entry.settled and self._public_owner is None:
                    completion = ZlinkCompletion()
                    completion.struct_size = ctypes.sizeof(ZlinkCompletion)
                    rc = lib().zlink_completion_recv(
                        self._socket._handle,
                        ctypes.byref(completion),
                        0,
                    )
                    if rc == int(RecvResult.NO_DATA):
                        continue
                    if rc != int(RecvResult.OK):
                        internal_errno = lib().zlink_errno()
                        self._fail_drain_wait(internal_errno)
                        _raise_result_error(RecvError, RecvResult, rc, internal_errno)
                    retry_entries = []
                    self._process_completion(completion, retry_entries)
                    self._drain()
                    for retry in retry_entries:
                        self._dispatch_retry(retry)
            finally:
                self._release_consumer()
        return entry.wait_request()

    def shutdown(self):
        self._shutdown = True
        while True:
            current = self._public.read()
            if current[0] is None or self._public.replace(current, (None, 0)):
                break
        for entry in self._entries.copy().values():
            while True:
                phase = entry.load()
                if phase & _STOP:
                    break
                if entry.cas(phase, phase | _STOP):
                    if not phase:
                        self._stop_entry(entry)
                    break


__all__ = ["CompletionOwner"]


if _native_extension is not None:
    _native_extension.install_owner_methods(CompletionOwner)
