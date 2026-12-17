# SPDX-License-Identifier: MPL-2.0

"""Track direct completion ownership across a partial reply allocation."""

import asyncio
import ctypes
import os
from pathlib import Path
import shutil
import subprocess
import sys
from unittest.mock import patch

import pytest
import zlink

from zlink._native.ffi import ZlinkCompletion, ZlinkMsg, ZlinkRoutingId, lib
from zlink._runtime.messaging import routed_async


def test_direct_completion_closes_adopted_prefix_on_storage_failure(tmp_path):
    compiler = shutil.which("cc")
    if sys.platform != "linux" or compiler is None or routed_async._native_extension is None:
        pytest.skip("requires the Linux native extension and a C compiler")
    # Observe the native close before Core destroys the source array.
    probe = tmp_path / "completion_close.so"
    subprocess.run(
        [compiler, "-shared", "-fPIC", "-x", "c", "-", "-o", str(probe)],
        input="""
        typedef void (*close_fn)(void *);
        static close_fn observed_close;
        void observe_completion_close(close_fn fn) { observed_close = fn; }
        void zlink_completion_close(void *record) { observed_close(record); }
        """,
        text=True,
        check=True,
    )
    env = dict(os.environ, LD_PRELOAD=str(probe), PYTHONPATH=str(Path(zlink.__file__).parents[1]))
    subprocess.run([sys.executable, __file__], env=env, check=True, timeout=15)


async def _exercise_direct_close():
    native = lib()
    core_close = native.zlink_completion_close
    probe = ctypes.CDLL(None)
    close_type = ctypes.CFUNCTYPE(None, ctypes.POINTER(ZlinkCompletion))
    interposed_close = close_type(("zlink_completion_close", probe))
    sources = []
    released = []
    closed_wrappers = []

    @close_type
    def observe_close(pointer):
        record = pointer.contents
        sources.append([
            native.zlink_msg_size(ctypes.byref(record.reply_parts[i]))
            for i in range(record.reply_part_count)
        ])
        core_close(pointer)

    probe.observe_completion_close.argtypes = [close_type]
    probe.observe_completion_close.restype = None
    probe.observe_completion_close(observe_close)
    bound = routed_async._native_extension.bind_completion_io(
        ctypes, native.zlink_completion_recv, interposed_close
    )
    assert bound is not None

    class ReplyPart(zlink.Message):
        def close(self):
            closed_wrappers.append(self.size())
            super().close()

    cells = iter([ZlinkMsg()])

    def allocate_storage():
        try:
            return next(cells)
        except StopIteration:
            raise MemoryError("second reply part") from None

    free_type = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p)
    release_part = free_type(lambda _data, hint: released.append(hint))
    buffers = [ctypes.create_string_buffer(128) for _ in range(3)]
    with (
        zlink.create_context() as context,
        zlink.create_router_socket(context) as router,
        zlink.create_dealer_socket(context) as dealer,
        zlink.create_poller() as poller,
        zlink.create_received() as received,
    ):
        router.options.receive_timeout_ms = 3000
        dealer.set_routing_id(b"dealer")
        router.bind("inproc://direct-close")
        dealer.connect("inproc://direct-close")
        dealer.send().message(b"ready").submit_sync()
        assert router.recv_into(received)
        poller.add_socket(dealer, zlink.PollEventFlag.POLLCOMPLETION, 0)
        request = dealer.request().message(b"request").timeout(3).submit()
        assert request.result == zlink.SubmitResult.OK
        assert router.recv_into(received)
        parts = (ZlinkMsg * 3)()
        for index, buffer in enumerate(buffers):
            assert native.zlink_msg_init_data(
                ctypes.byref(parts[index]), buffer, 128, release_part, index + 1
            ) == 0
        route = ZlinkRoutingId()
        route.size = 6
        route.data[:6] = b"dealer"
        assert native.zlink_reply(
            router._handle, ctypes.byref(route), received.reply_token._value, parts, len(parts)
        ) == zlink.SubmitResult.OK

        with (
            patch.object(native, "zlink_completion_close", interposed_close),
            patch.object(native, "_direct_completion_io", bound),
            patch.object(routed_async, "Message", ReplyPart),
            patch.object(routed_async, "ZlinkMsg", allocate_storage),
        ):
            assert poller.wait(zlink.create_poll_events(1), 3000) == 1
        with pytest.raises(zlink.RequestError) as failure:
            request.reply.result()
        assert failure.value.result == zlink.RequestResult.INTERNAL_ERROR
        assert sources == [[0, 128, 128]]
        assert closed_wrappers == [128]
        assert sorted(released) == [1, 2, 3]


if __name__ == "__main__":
    asyncio.run(_exercise_direct_close())
