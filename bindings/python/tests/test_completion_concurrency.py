# SPDX-License-Identifier: MPL-2.0
"""Force races at native call boundaries. Every rendezvous has a deadline."""

import ast
import asyncio
import ctypes
import errno
import os
import threading
import time
from concurrent.futures import Future, TimeoutError
from pathlib import Path
import re
from types import SimpleNamespace

import pytest
import zlink
from zlink._native.ffi import ZLINK_COMPLETION_REQUEST, ZlinkCompletion, lib
from zlink._runtime.messaging import routed_async as runtime
from test_submit_join_contract import _writable


def run(call, *args):
    result = Future()

    def worker():
        try:
            result.set_result(call(*args))
        except BaseException as error:
            result.set_exception(error)

    threading.Thread(target=worker, daemon=True).start()
    return result


def test_completion_sources():
    root = Path(runtime.__file__).parents[2]
    banned = re.compile(
        r"\b(?:RLock|Lock|Condition|Semaphore|BoundedSemaphore|PyThread_acquire_lock"
        r"|pthread_mutex\w*|mutex|atomic_wait|WaitOne|ResetEvent|Monitor\.Wait|awaitTurn"
        r"|AwaitStateLane|LockSupport\.park|ConcurrentBag|Thread\.Sleep)\b"
        r"|\byield_during_close\s*\("
        r"|PyThread_allocate_lock|std::(?:mutex|condition_variable)|atomic_flag|GetAwaiter\(\).GetResult|\.Result\b|Lazy<|\.(?:wait|join|sleep)\("
    )
    routed = "_runtime/messaging/routed_async.py"
    poller = "_runtime/eventing/poller.py"
    packet = "contracts/messaging/stream_packet.py"
    allowed = {
        (routed, "wait_request", "self._settled_event.wait()"): 1,
        (routed, "_wait_request", "entry._settled_event.wait()"): 1,
        (routed, "_join_record", "time.sleep(0)"): 1,
        ("_native/atomic.py", "yield_during_close", "time.sleep(delay)"): 1,
        (poller, "_enter", "yield_during_close()"): 1,
        (poller, "_destroy", "yield_during_close()"): 2,
        (poller, "close", "yield_during_close()"): 1,
        (packet, "acquire", "yield_during_close(0.001)"): 1,
    }
    violations = []
    for path in sorted(root.rglob("*")):
        if path.suffix not in (".py", ".h", ".c"):
            continue
        text = path.read_text(encoding="utf8")
        if not banned.search(text):
            continue
        relative = path.relative_to(root).as_posix()
        functions = {}
        if path.suffix == ".py":
            for node in ast.walk(ast.parse(text)):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    for number in range(node.lineno, node.end_lineno + 1):
                        functions[number] = node.name
        for line, source in enumerate(text.splitlines(), 1):
            if not banned.search(source):
                continue
            code = source.partition("#")[0].strip() if path.suffix == ".py" else source.strip()
            if relative == "_native/atomic.py" and code == "def yield_during_close(delay=0):":
                continue
            key = (relative, functions.get(line), code)
            if allowed.get(key, 0):
                allowed[key] -= 1
            else:
                violations.append(f"{relative}:{line} {source.strip()}")
    assert not violations, "\n" + "\n".join(violations)


def test_competing_drain_returns_while_consumer_is_in_core(monkeypatch):
    owner = runtime.CompletionOwner(SimpleNamespace(_handle=1))
    entered, resume = threading.Event(), threading.Event()

    def receive(*args):
        entered.set()
        assert resume.wait(5)
        return int(zlink.RecvResult.NO_DATA)

    monkeypatch.setattr(lib(), "zlink_completion_recv", receive)
    first = run(owner.drain)
    try:
        assert entered.wait(5)
        assert run(owner.drain).result(2).total_count == 0
    finally:
        resume.set()
        first.result(5)


def test_public_wait_joins_early_reply(monkeypatch):
    with zlink.create_context() as ctx, zlink.create_dealer_socket(
        ctx
    ) as dealer, zlink.create_poller() as poller:
        poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 1)
        owner = dealer._completion_owner
        popped = threading.Event()
        returned = threading.Event()
        closed, workers = [], []

        def wait(handle, events, *args):
            events[0].source_kind = int(zlink.PollSourceKind.SOCKET)
            events[0].socket = dealer._handle
            events[0].events = int(zlink.PollEventFlag.POLLCOMPLETION)
            return 1

        def receive(handle, out, flags):
            if popped.is_set():
                return int(zlink.RecvResult.NO_DATA)
            record = ZlinkCompletion(
                kind=ZLINK_COMPLETION_REQUEST,
                completion_id=71,
                user_context=next(iter(owner._entries)),
            )
            ctypes.memmove(out, ctypes.byref(record), ctypes.sizeof(record))
            popped.set()
            return int(zlink.RecvResult.OK)

        def progress():
            result = poller.wait(zlink.create_poll_events(1), 5000)
            returned.set()
            return result

        def submit(target, parts, flags, entry, timeout):
            owner._close_unsubmitted(parts)
            workers.append(run(progress))
            assert popped.wait(5)
            assert not returned.wait(0.15), "progress before publication"
            return int(zlink.SubmitResult.OK), 0, 71

        async def exercise():
            submission = dealer.request().message(b"x").submit()
            assert workers[0].result(5) == 1
            assert await asyncio.wait_for(submission.reply, 5) == []
            assert submission.admitted.done()

        monkeypatch.setattr(lib(), "zlink_poller_wait", wait)
        monkeypatch.setattr(lib(), "zlink_completion_recv", receive)
        monkeypatch.setattr(lib(), "zlink_completion_close", lambda p: closed.append(71))
        monkeypatch.setattr(owner, "_submit_parts", submit)
        asyncio.run(exercise())
        assert closed == [71]
        assert not owner._entries


def test_close_before_publication_keeps_native_rejection(monkeypatch):
    # bindings/doc/spec/async-execution-model.ko.md:173-174,214-215
    # A tokenless rejection returns the submit error. Close ends live waiters.
    owner = runtime.CompletionOwner(SimpleNamespace(_handle=1))
    owner.transfer_to_public(object())

    def submit(target, parts, flags, entry, timeout):
        owner._close_unsubmitted(parts)
        run(owner.shutdown).result(5)
        return int(zlink.SubmitResult.NOT_CONNECTED), errno.ENOTCONN, 0

    async def exercise():
        with pytest.raises(zlink.SubmitError) as raised:
            owner.submit_request(None, b"x", 1000)
        assert raised.value.result == zlink.SubmitResult.NOT_CONNECTED
        assert not owner._entries

    monkeypatch.setattr(owner, "_submit_parts", submit)
    asyncio.run(exercise())


def test_cancel_during_retry_retires_only_the_late_token(monkeypatch):
    owner = runtime.CompletionOwner(SimpleNamespace(_handle=1))
    owner.transfer_to_public(object())
    attempts = []

    def submit(target, parts, flags, entry, timeout):
        owner._close_unsubmitted(parts)
        attempts.append(entry)
        if len(attempts) == 2:
            entry.future.cancel()
        return int(zlink.SubmitResult.BACKPRESSURED), errno.EAGAIN, 70 + len(attempts)

    async def exercise():
        _, admitted, reply = owner.submit_request(None, b"x", 1000)
        for token in (71, 72):
            retries = []
            owner._process_completion(_writable(token, attempts[0].context), retries)
            for entry in retries:
                owner._dispatch_retry(entry)
        assert len(attempts) == 2 and reply.cancelled() and admitted.cancelled()
        assert not owner._entries and not owner._entries_by_id

    monkeypatch.setattr(owner, "_submit_parts", submit)
    asyncio.run(exercise())


def test_blocking_caller_takes_over_when_public_owner_leaves(monkeypatch):
    owner = runtime.CompletionOwner(SimpleNamespace(_handle=1))
    public = object()
    owner.transfer_to_public(public)
    entry = runtime._CompletionEntry(ZLINK_COMPLETION_REQUEST)
    owner._register(entry)
    owner._finish_request_submit(entry, 71)
    sleeping = threading.Event()
    original = entry._settled_event.wait

    def wait():
        sleeping.set()
        assert original(5)

    def receive(handle, out, flags):
        if flags:
            return int(zlink.RecvResult.NO_DATA)
        record = ZlinkCompletion(
            kind=ZLINK_COMPLETION_REQUEST, completion_id=71, user_context=entry.context
        )
        ctypes.memmove(out, ctypes.byref(record), ctypes.sizeof(record))
        return int(zlink.RecvResult.OK)

    monkeypatch.setattr(entry._settled_event, "wait", wait)
    monkeypatch.setattr(lib(), "zlink_completion_recv", receive)
    worker = run(owner._wait_request, entry)
    try:
        assert sleeping.wait(5)
        owner.release_public(public)
        assert worker.result(2) == []
    finally:
        owner.shutdown()


@pytest.mark.skipif(os.name != "posix", reason="pipe descriptors")
def test_native_busy_close_and_successful_destroy(monkeypatch):
    reader, writer = os.pipe()
    poller = zlink.create_poller()
    native = lib()
    destroy = native.zlink_poller_destroy
    size = native.zlink_poller_size
    calls = []
    entered, resume = threading.Event(), threading.Event()

    def paused(handle):
        calls.append("destroy")
        if not resume.is_set():
            entered.set()
            assert resume.wait(5)
        return destroy(handle)

    def counted(*args):
        calls.append("size")
        return size(*args)

    monkeypatch.setattr(native, "zlink_poller_destroy", paused)
    monkeypatch.setattr(native, "zlink_poller_size", counted)
    try:
        poller.add_fd(reader, zlink.PollEventFlag.POLLIN, 1)
        waiting = run(poller.wait, zlink.create_poll_events(1), 5000)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                poller.size()
            except zlink.ConfigError as exc:
                assert exc.result == zlink.ConfigResult.BUSY
                break
        else:
            pytest.fail("Core wait did not enter")
        sizes_before_close = calls.count("size")
        assert sizes_before_close > 0
        close = run(poller.close)
        assert entered.wait(5)
        sizes_before_query = calls.count("size")
        assert sizes_before_query > sizes_before_close
        duplicate = run(poller.close)
        query = run(poller.size)
        add = run(poller.add_fd, writer, zlink.PollEventFlag.POLLOUT, 2)
        for pending in (duplicate, query, add):
            with pytest.raises(TimeoutError):
                pending.result(0.05)
        resume.set()
        for result in (close, duplicate):
            with pytest.raises(zlink.CloseError) as raised:
                result.result(5)
            assert raised.value.result == zlink.CloseResult.BUSY
        for result in (query, add, run(poller.remove_fd, reader)):
            with pytest.raises(zlink.ConfigError) as raised:
                result.result(5)
            assert raised.value.result == zlink.ConfigResult.BUSY
        assert calls.count("destroy") == 1
        assert calls.count("size") == sizes_before_query + 1
        os.write(writer, b"x")
        assert waiting.result(5) == 1
        poller.close()
        assert calls.count("destroy") == 2
        count = len(calls)
        with pytest.raises(zlink.ConfigError) as raised:
            poller.size()
        assert raised.value.result == zlink.ConfigResult.INVALID_HANDLE
        assert len(calls) == count
    finally:
        resume.set()
        os.write(writer, b"x")
        waiting.result(5)
        poller.close()
        os.close(reader)
        os.close(writer)


def test_destroy_success_prevents_late_core_entry(monkeypatch):
    poller = zlink.create_poller()
    poller.close()
    calls = []

    def size(handle, error):
        calls.append(handle)
        error._obj.value = int(zlink.ConfigResult.INVALID_HANDLE)
        return -1

    monkeypatch.setattr(lib(), "zlink_poller_size", size)
    with pytest.raises(zlink.ConfigError) as raised:
        poller.size()
    assert raised.value.result == zlink.ConfigResult.INVALID_HANDLE
    assert not calls


def test_close_during_conversion_releases_registration_once(monkeypatch):
    with zlink.create_context() as ctx, zlink.create_dealer_socket(
        ctx
    ) as socket, zlink.create_poller() as poller:
        poller.add_socket(socket, zlink.PollEventFlag.POLLCOMPLETION, 3)
        owner = socket._completion_owner
        released = []
        original = owner.release_public
        entered, resume = threading.Event(), threading.Event()

        def release(public):
            released.append(public)
            original(public)

        def wait(handle, events, *args):
            events[0].source_kind = int(zlink.PollSourceKind.SOCKET)
            events[0].socket = socket._handle
            events[0].events = int(zlink.PollEventFlag.POLLCOMPLETION)
            return 1

        def drain(public):
            entered.set()
            assert resume.wait(5)
            return runtime._DrainResult(1)

        monkeypatch.setattr(lib(), "zlink_poller_wait", wait)
        monkeypatch.setattr(owner, "drain", drain)
        monkeypatch.setattr(owner, "release_public", release)
        events = zlink.create_poll_events(1)
        worker = run(poller.wait, events, 5000)
        try:
            assert entered.wait(5)
            run(poller.close).result(5)
            assert not released
        finally:
            resume.set()
            assert worker.result(5) == 1
        assert events.has_event(0, zlink.PollEventFlag.POLLCOMPLETION)
        assert released == [poller]


def test_two_adds_reach_core_during_close_preparation(monkeypatch):
    with zlink.create_context() as ctx, zlink.create_pair_socket(
        ctx
    ) as a, zlink.create_pair_socket(ctx) as b, zlink.create_poller() as poller:
        entered, resume = threading.Event(), threading.Event()
        native = lib()
        add = native.zlink_poller_add
        destroy = native.zlink_poller_destroy
        calls = []

        def paused(handle, socket, *args):
            if socket == a._handle:
                entered.set()
                assert resume.wait(5)
            assert not calls
            return add(handle, socket, *args)

        def counted(handle):
            calls.append("destroy")
            return destroy(handle)

        monkeypatch.setattr(native, "zlink_poller_add", paused)
        monkeypatch.setattr(native, "zlink_poller_destroy", counted)
        first = run(poller.add_socket, a, zlink.PollEventFlag.POLLIN, 1)
        assert entered.wait(5)
        close = run(poller.close)
        try:
            run(poller.add_socket, b, zlink.PollEventFlag.POLLIN, 2).result(5)
            assert not calls
        finally:
            resume.set()
            first.result(5)
            close.result(5)
        assert calls == ["destroy"]


def test_add_visible_before_native_call_returns(monkeypatch):
    with zlink.create_context() as ctx, zlink.create_dealer_socket(
        ctx
    ) as socket, zlink.create_poller() as poller:
        entered, resume = threading.Event(), threading.Event()
        native = lib()
        add = native.zlink_poller_add
        owner = socket._completion_owner
        drains = []

        def paused(*args):
            rc = add(*args)
            entered.set()
            assert resume.wait(5)
            return rc

        def wait(handle, events, *args):
            events[0].source_kind = int(zlink.PollSourceKind.SOCKET)
            events[0].socket = socket._handle
            events[0].events = int(zlink.PollEventFlag.POLLCOMPLETION)
            return 1

        def drain(public):
            drains.append(public)
            return runtime._DrainResult(1)

        monkeypatch.setattr(native, "zlink_poller_add", paused)
        monkeypatch.setattr(native, "zlink_poller_wait", wait)
        monkeypatch.setattr(owner, "drain", drain)
        first = run(poller.add_socket, socket, zlink.PollEventFlag.POLLCOMPLETION, 1)
        try:
            assert entered.wait(5)
            assert poller.wait(zlink.create_poll_events(1), 5000) == 1
            assert drains == [poller]
        finally:
            resume.set()
            first.result(5)


def test_socket_closed_between_wait_and_drain(monkeypatch):
    with zlink.create_context() as ctx, zlink.create_dealer_socket(
        ctx
    ) as socket, zlink.create_poller() as poller:
        poller.add_socket(socket, zlink.PollEventFlag.POLLCOMPLETION, 1)
        owner = socket._completion_owner
        original = owner.drain

        def wait(handle, events, *args):
            events[0].source_kind = int(zlink.PollSourceKind.SOCKET)
            events[0].socket = socket._handle
            events[0].events = int(zlink.PollEventFlag.POLLCOMPLETION | zlink.PollEventFlag.POLLERR)
            return 1

        def drain(public):
            run(socket.close).result(5)
            return original(public)

        monkeypatch.setattr(lib(), "zlink_poller_wait", wait)
        monkeypatch.setattr(owner, "drain", drain)
        events = zlink.create_poll_events(1)
        assert poller.wait(events, 5000) == 1
        assert events.has_event(0, zlink.PollEventFlag.POLLERR)


def test_submit_at_inline_consumer_return(monkeypatch):
    owner = runtime.CompletionOwner(SimpleNamespace(_handle=1))
    first_popped, release = threading.Event(), threading.Event()
    second_waiting = threading.Event()
    submissions = []
    closed = []

    def submit(target, parts, flags, entry, timeout):
        owner._close_unsubmitted(parts)
        submissions.append(entry)
        if len(submissions) == 2:
            original = entry._settled_event.wait

            def wait():
                second_waiting.set()
                assert original(5)

            monkeypatch.setattr(entry._settled_event, "wait", wait)
        return int(zlink.SubmitResult.OK), 0, entry.context

    def receive(handle, out, flags):
        if flags:
            if len(closed) == 1:
                first_popped.set()
                assert release.wait(5)
            return int(zlink.RecvResult.NO_DATA)
        entry = submissions[len(closed)]
        record = ZlinkCompletion(
            kind=ZLINK_COMPLETION_REQUEST, completion_id=entry.context, user_context=entry.context
        )
        ctypes.memmove(out, ctypes.byref(record), ctypes.sizeof(record))
        return int(zlink.RecvResult.OK)

    monkeypatch.setattr(owner, "_submit_parts", submit)
    monkeypatch.setattr(lib(), "zlink_completion_recv", receive)
    monkeypatch.setattr(
        lib(), "zlink_completion_close", lambda p: closed.append(p._obj.user_context)
    )
    first = run(owner.submit_request_sync, None, b"first", 5000)
    try:
        assert first_popped.wait(5)
        second = run(owner.submit_request_sync, None, b"second", 5000)
        assert second_waiting.wait(2)
    finally:
        release.set()
        assert first.result(5) == []
    assert second.result(5) == []
    assert closed == [entry.context for entry in submissions]
    assert not owner._entries


def test_call_inside_successful_destroy_observes_invalid_handle(monkeypatch):
    poller = zlink.create_poller()
    native = lib()
    original = native.zlink_poller_destroy
    entered, resume = threading.Event(), threading.Event()
    calls = []

    def destroy(handle):
        rc = original(handle)
        entered.set()
        assert resume.wait(5)
        return rc

    def counted(handle, error):
        calls.append(handle)
        error._obj.value = int(zlink.ConfigResult.INVALID_HANDLE)
        return -1

    monkeypatch.setattr(native, "zlink_poller_destroy", destroy)
    monkeypatch.setattr(native, "zlink_poller_size", counted)
    closing = run(poller.close)
    try:
        assert entered.wait(5)
        query = run(poller.size)
        with pytest.raises(TimeoutError):
            query.result(0.05)
    finally:
        resume.set()
        closing.result(5)
    with pytest.raises(zlink.ConfigError) as raised:
        query.result(5)
    assert raised.value.result == zlink.ConfigResult.INVALID_HANDLE
    assert not calls
