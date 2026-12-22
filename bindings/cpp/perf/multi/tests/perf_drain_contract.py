#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0

import os
import subprocess
import sys
import tempfile
from itertools import groupby

from perf_stream_contract import await_line, process, test_env


def main():
    server, client, library, scenario = sys.argv[1:]
    workload = ["cpp", "tcp", "64"]
    backpressure = scenario == "control" and "reqrep" in os.path.basename(server)
    env = test_env(PERF_MULTI_CLIENTS="1", PERF_MULTI_DURATION_SECONDS="1",
                   PERF_MULTI_LATENCY_DURATION_SECONDS="1", PERF_MULTI_REQREP_TIMEOUT_MS="200")
    with tempfile.TemporaryFile() as trace:
        env.update(LD_PRELOAD=library, CPP_PERF_DRAIN_FD=str(trace.fileno()))
        server_env = dict(env, CPP_PERF_DRAIN_SERVER="1")
        if backpressure:
            server_env.update(CPP_PERF_DRAIN_BACKPRESSURE="1", PERF_PART_COUNT="2")
            env["PERF_PART_COUNT"] = "2"
        if scenario == "delay":
            server_env["CPP_PERF_DRAIN_DELAY"] = "1"
        if scenario == "timeouts":
            env["CPP_PERF_DRAIN_TIMEOUTS"] = server_env["CPP_PERF_DRAIN_TIMEOUTS"] = "1"
        args = dict(stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0,
                    pass_fds=(trace.fileno(),))
        with process([server, *workload], env=server_env, **args) as receiver:
            endpoint = await_line(receiver.stdout, b"READY,").split(",", 1)[1]
            with process([client, *workload, "--endpoint", endpoint],
                         env=env, **args) as sender:
                try:
                    await_line(sender.stdout, b"RESULT,")
                except AssertionError as error:
                    trace.seek(0)
                    raise AssertionError((error, receiver.poll(), sender.poll(), trace.read(128))) from error
                receiver.communicate(b"STOP\n", timeout=8)
                sender.communicate(b"STOP\n", timeout=8)
                assert receiver.returncode == sender.returncode == 0
        trace.seek(0)
        events = trace.read()
    before, paced, after = events.partition(b"P")
    print(f"{scenario}: paced={bool(paced)}, late active={after.count(b'A')}, "
          f"fence admitted/received={before.count(b'F')}/{before.count(b'R')}", flush=True)
    if scenario == "delay" and "reqrep" in os.path.basename(server):
        samples = bytes(event for event in before if event in b"0123456789!")
        assert len(samples) == 64, samples
        allocations = sum(value - ord("0") for value in samples if value != ord("!"))
        print(f"receives={len(samples)} heap_allocations={allocations} samples={samples.decode()}")
        assert samples == b"0" * 64, samples
    if backpressure:
        markers = bytes(event for event in before if event in b"BQV")
        assert markers == b"BQV", markers
        print("backpressured reply preserved routing id, token, multipart payload and queue order")
    if scenario == "timeouts":
        order = bytes(event for event, _ in groupby(event for event in events
                                                    if event in b"APFRXY"))
        print(f"300 ms delay: active successes={before.count(b'S')}, "
              f"active timeouts={before.count(b'T')}, paced timeouts={after.count(b'T')}, "
              f"markers={order!r}")
        assert b"X" in before and b"Y" in after, f"markers={order!r}"
        assert b"T" in after
        assert b"S" in before and b"T" not in before
    assert events.count(b"P") == 1 and (b"D" in events) == (scenario == "delay")
    assert b"A" not in after
    assert before.count(b"F") == before.count(b"R") == 1
    assert b"F" not in after and b"R" not in after


if __name__ == "__main__":
    main()
