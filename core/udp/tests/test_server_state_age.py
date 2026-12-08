#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import csv
import os
from pathlib import Path
import socket
import statistics
import subprocess
import sys
import tempfile


def main(server, load_client):
    host = "127.0.0.1"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((host, 0))
        port = str(sock.getsockname()[1])

    with tempfile.TemporaryDirectory(prefix="udp-state-age-") as directory:
        age_csv = Path(directory) / "age.csv"
        env = dict(os.environ, ZLINK_UDP_SERVER_AGE_CSV=str(age_csv),
                   ZLINK_UDP_SIMULATOR_LATENCY_MS="0", ZLINK_UDP_SIMULATOR_LOSS_PERCENT="0")
        with tempfile.TemporaryFile(mode="w+") as server_log, subprocess.Popen(
            [server, port, "0x11223344556677", "0" * 64, "60", "--bind-host", host],
            env=env, stdout=server_log, stderr=subprocess.STDOUT,
        ) as process:
            try:
                subprocess.run(
                    [load_client, "--ports", f"{host}:{port}", "--clients", "1",
                     "--duration", "5", "--ramp-seconds", "0", "--idle-percent", "0",
                     "--hz20-percent", "0", "--hz60-percent", "100",
                     "--csv", str(Path(directory) / "load.csv"),
                     "--unreliable-bytes", "64", "--reliable-bytes", "8",
                     "--reliable-ms", "1000", "--sim-rtt-ms", "0", "--sim-loss-percent", "0"],
                    check=True, timeout=12,
                )
            finally:
                process.terminate()
                status = process.wait(timeout=3)
                if status:
                    server_log.seek(0)
                    raise RuntimeError(f"server exited with {status}\n{server_log.read()}")
        with age_csv.open(newline="") as stream:
            samples = [(float(row["elapsed_s"]), int(row["state_age_us"]))
                       for row in csv.DictReader(stream)]

    # Use steady-state samples from the middle of the run.
    ages = [age for elapsed, age in samples if 1.0 <= elapsed < 4.5]
    if len(ages) < 180:
        raise SystemExit(f"expected at least 180 server ticks, got {len(ages)}")

    # The load client sends on the next 60 Hz poll (16.7 ms). A 16 ms server tick
    # adds about 8 ms at the median. Allow 6.3 ms for scheduling and processing.
    limit_us = 31_000
    p50_us = statistics.median(ages)
    print(f"server state age p50={p50_us / 1000:.3f} ms, limit={limit_us / 1000:.1f} ms, samples={len(ages)}")
    if p50_us > limit_us:
        raise SystemExit("server state age p50 exceeded the loopback limit")


if __name__ == "__main__":
    main(*sys.argv[1:])
