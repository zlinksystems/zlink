# SPDX-License-Identifier: MPL-2.0
"""Exercise the C and C++ PUBSUB subscribers with a finite, scripted publisher."""

import ctypes as ct
import os
import queue
import struct
import subprocess
import sys
import threading
import time


def checked(rc):
    if rc != 0:
        raise AssertionError(f"publisher API returned {rc}")


def run(library, client, sample_count):
    core = ct.CDLL(library)
    pointer = ct.c_void_p
    for name, result, arguments in (
        ("ctx_new", pointer, []),
        ("ctx_term", ct.c_int, [pointer]),
        ("socket", pointer, [pointer, ct.c_int]),
        ("close", ct.c_int, [pointer]),
        ("bind", ct.c_int, [pointer, ct.c_char_p]),
        ("get_option", ct.c_int, [pointer, ct.c_int, pointer, ct.POINTER(ct.c_size_t)]),
        ("msg_init_size", ct.c_int, [pointer, ct.c_size_t]),
        ("msg_data", pointer, [pointer]),
        ("publish", ct.c_int, [pointer, ct.c_char_p, pointer, ct.c_size_t, ct.c_int]),
    ):
        operation = getattr(core, f"zlink_{name}")
        operation.restype = result
        operation.argtypes = arguments

    def send(phase, seq, sent_ns):
        payload = struct.pack("<IIBIQQ", 0x5A4C4E4B, 1, phase, 64, seq, sent_ns)
        message = (ct.c_uint64 * 8)()
        checked(core.zlink_msg_init_size(message, 64))
        ct.memmove(core.zlink_msg_data(message), payload.ljust(64, b"\0"), 64)
        checked(core.zlink_publish(publisher, b"bench", message, 1, 0))

    ctx = core.zlink_ctx_new()
    assert ctx
    publisher = core.zlink_socket(ctx, 0x1002)  # ZLINK_SOCKET_PUB
    assert publisher
    try:
        checked(core.zlink_bind(publisher, b"tcp://127.0.0.1:*"))
        endpoint = ct.create_string_buffer(256)
        endpoint_size = ct.c_size_t(len(endpoint))
        checked(core.zlink_get_option(
            publisher, 0x3014, endpoint, ct.byref(endpoint_size)  # ZLINK_OPT_LAST_ENDPOINT
        ))
        env = dict(
            os.environ,
            PERF_MULTI_CLIENTS="1",
            PERF_MULTI_DURATION_SECONDS="1",
            PERF_MULTI_LATENCY_DURATION_SECONDS="1",
            PERF_MULTI_HWM="1024",
            PERF_PART_COUNT="1",
        )
        with subprocess.Popen(
            [client, "current", "tcp", "64", "--endpoint", endpoint.value.decode()],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, env=env,
        ) as process:
            lines = queue.Queue()
            def read_output():
                for line in process.stdout:
                    lines.put(line.rstrip())
                lines.put(None)

            reader = threading.Thread(target=read_output, daemon=True)
            reader.start()
            output = []

            def expect(prefix):
                while True:
                    try:
                        line = lines.get(timeout=8)
                    except queue.Empty:
                        raise AssertionError(f"missing {prefix}: {output}") from None
                    assert line is not None, output
                    output.append(line)
                    if line.startswith(prefix):
                        return line

            def control(line):
                process.stdin.write(line + "\n")
                process.stdin.flush()

            try:
                expect("CLIENT_READY,64")
                control("START,64")
                time.sleep(0.2)
                for seq in range(1, 129):
                    send(1, seq, time.monotonic_ns())
                control("PHASE_DONE,64,1")
                active_count = int(expect("PHASE_DRAINED,64,").split(",")[-1])
                assert active_count >= 16, output

                # Deliver at most one sample against a target of at least 12.8/s.
                # The preceding warmup frame is received too, but must not count.
                send(0, 129, time.monotonic_ns())
                time.sleep(0.6)
                if sample_count:
                    send(3, 130, time.monotonic_ns() - 50_000_000)
                control("PHASE_DONE,64,3")
                expect("CLIENT_DONE,64")
                for metric in ("latency", "latency_p95", "latency_p99"):
                    prefix = f"RESULT,current,PUBSUB,tcp,64,{metric},"
                    value = next(line[len(prefix):] for line in output if line.startswith(prefix))
                    if sample_count:
                        assert float(value) >= 40, output
                    else:
                        assert value == "invalid:no_latency_samples", "\n".join(output)
                assert f"PHASE_COMPLETE,64,{sample_count}" in output, output
                assert f"RESULT,current,PUBSUB,tcp,64,throughput,{active_count}.000" in output
                print(f"PUBSUB reported {sample_count} received latency samples")
            finally:
                process.stdin.close()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                reader.join(timeout=3)
            assert process.returncode == 0, output
    finally:
        checked(core.zlink_close(publisher))
        checked(core.zlink_ctx_term(ctx))


if __name__ == "__main__":
    for samples in (0, 1):
        run(*sys.argv[1:], samples)
