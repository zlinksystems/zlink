#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import csv
from contextlib import ExitStack
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time


def wait_for_line(process, path, text):
    deadline = time.monotonic() + 5
    while text not in path.read_text():
        if process.poll() is not None or time.monotonic() >= deadline:
            raise RuntimeError(f"did not observe {text!r}\n{path.read_text()}")
        time.sleep(0.01)


def stop(process):
    if process.poll() is None:
        process.terminate()
    process.wait(timeout=5)


def run_transfer(server, client, directory):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = str(sock.getsockname()[1])
    metrics = directory / "ticks.csv"
    server_log = directory / "server.log"
    idle_log = directory / "idle.log"
    with ExitStack() as stack:
        server_output = stack.enter_context(server_log.open("w"))
        process = subprocess.Popen(
            [server, port, "0x11223344556677", "00" * 32],
            env={**os.environ, "ZLINK_UDP_SERVER_METRICS": str(metrics)},
            stdout=server_output, stderr=subprocess.STDOUT,
        )
        stack.callback(stop, process)
        wait_for_line(process, server_log, "SERVER_OBJECT ")
        idle_output = stack.enter_context(idle_log.open("w"))
        idle = subprocess.Popen(
            [client, port, "--idle-probe-ms", "20000", "--bandwidth", "1000000", "--tick-ms", "2",
             "--throughput-loss", "0"],
            stdout=idle_output, stderr=subprocess.STDOUT,
        )
        stack.callback(stop, idle)
        wait_for_line(idle, idle_log, "idle probe connected")
        result = subprocess.run(
            [client, port, "--product-server", "--bandwidth", "1000000", "--tick-ms", "2", "--count", "4",
             "--throughput-loss", "50", "--throughput-seed", "1", "--reliable-window", "4",
             "--fixed-loss-positions", "--idle-ms", "1200"],
            capture_output=True, text=True, timeout=18,
        )
        if idle.poll() is not None:
            raise RuntimeError(f"idle peer disconnected during transfer\n{idle_log.read_text()}")
    if result.returncode or "client verified reliable=4" not in result.stdout:
        raise RuntimeError(f"block transfer failed ({result.returncode})\n{result.stdout}{result.stderr}\n"
                           f"{server_log.read_text()}")
    with metrics.open() as source:
        ticks = list(csv.DictReader(source))
    idle_packets = [float(line.split("=")[1]) for line in idle_log.read_text().splitlines()
                    if line.startswith("idle payload at=")]
    return result.stdout, ticks, idle_packets


def main(server, client):
    with tempfile.TemporaryDirectory() as directory:
        output, ticks, idle_packets = run_transfer(server, client, Path(directory))
    print(output, end="")
    connected = [row for row in ticks if int(row["connections"]) == 2]
    idle_start = float(connected[0]["monotonic_s"]) + 0.25
    idle_end = idle_start + 0.8
    idle = [row for row in connected if idle_start <= float(row["monotonic_s"]) < idle_end]
    print(f"idle ticks in 800 ms: {len(idle)}")
    timing = re.search(r"reliable_started=([\d.]+) reliable_finished=([\d.]+)", output)
    assert timing, "client did not report the block transfer interval"
    start, end = map(float, timing.groups())
    assert idle_end <= start, "idle sample overlaps the block transfer"
    busy = [row for row in connected if start <= float(row["monotonic_s"]) < end]
    fast_sends = sum(int(row.get("fast_sends", 0)) for row in busy)
    assert fast_sends > 0, "no fast ACKs during fixed-loss block upload"
    data_sends = sum(int(row["fast_data_sends"]) for row in busy)
    print(f"fast ACKs during block upload: {fast_sends - data_sends}")
    print(f"fast data packets during block echo: {data_sends}")
    assert data_sends == 0, f"fast ticks sent {data_sends} data packets during block echo"
    assert all(row["tick_kind"] == "base" for row in idle), "extra tick during idle"
    # 800 ms spans 50 base deadlines. Allow the two boundary deadlines to straddle the sample.
    assert 49 <= len(idle) <= 51, f"expected 50 idle ticks in 800 ms, observed {len(idle)}"
    base_ticks = sum(row["tick_kind"] == "base" for row in busy)
    idle_payloads = sum(start <= packet < end for packet in idle_packets)
    # The idle peer receives two base rounds per tick. Allow one base tick at each boundary.
    assert base_ticks >= 20, f"expected sustained block transfer, got {base_ticks} base ticks"
    assert abs(idle_payloads - 2 * base_ticks) <= 4, (
        f"idle peer received {idle_payloads} payloads across {base_ticks} base ticks during the transfer"
    )
    print(f"idle peer payloads during transfer: {idle_payloads} across {base_ticks} base ticks")


if __name__ == "__main__":
    main(*sys.argv[1:])
