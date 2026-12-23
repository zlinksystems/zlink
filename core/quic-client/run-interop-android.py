#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
"""Run the staged Android native tests and the interop trials against Core from Windows."""

import argparse
from contextlib import ExitStack
from ipaddress import IPv4Address
import json
from pathlib import Path, PurePosixPath
import select
import shlex
import socket
import subprocess
import tempfile
import time
import uuid


def capture(command):
    return subprocess.check_output(command, text=True, timeout=15).strip()


def device_test(directory, tag, name, command, timeout):
    test = shlex.join(["timeout", str(timeout), *command])
    return (
        f"cd {directory} || exit 1; export LD_LIBRARY_PATH=$PWD; "
        f"{test} > result 2>&1; status=$?; "
        f'while IFS= read -r line; do log -t {tag} "{name} $line" || exit 1; done < result; '
        f'log -t {tag} "{name} EXIT=$status" || exit 1; exit "$status"'
    )


def ready_port(server, path):
    deadline = time.monotonic() + 10
    while server.poll() is None and time.monotonic() < deadline:
        if path.exists():
            line = path.read_text(encoding="ascii")
            port = line.removesuffix("\n")
            if line.endswith("\n") and port.isdecimal() and 0 < int(port) <= 65535:
                return int(port)
        time.sleep(0.05)
    raise RuntimeError("The Core fixture did not publish its UDP port")


def forward_trial(client, listener, upstream, endpoint):
    # One Android peer and a connected socket for the one Core listener.
    peer = None
    deadline = time.monotonic() + 35
    while client.poll() is None and time.monotonic() < deadline:
        readable, _, _ = select.select([listener, upstream], [], [], 0.1)
        for sock in readable:
            if sock is listener:
                packet, sender = listener.recvfrom(65535)
                if peer is None:
                    peer = sender
                if sender == peer:
                    upstream.send(packet)
            else:
                packet = upstream.recv(65535)
                if peer is not None:
                    listener.sendto(packet, peer)
    if client.poll() is None:
        raise RuntimeError("ADB did not return within the interop deadline")
    if client.returncode and peer is None:
        raise RuntimeError(
            f"No UDP packets from Android reached the Windows relay at {endpoint}. "
            "Check the fixture address, LAN access and Windows UDP firewall rule."
        )
    return client.returncode


def run_trial(trial, adb, wsl, args, directory, tag, certs, ready, ready_wsl):
    ready.unlink(missing_ok=True)
    server_command = [
        *wsl, "timeout", "--kill-after=5s", "40s", args.fixture, str(trial),
        f"{certs}/server.crt", f"{certs}/server.key", ready_wsl,
    ]
    with ExitStack() as stack:
        listener = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
        upstream = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
        bind_address = "127.0.0.1" if args.fixture_address == "10.0.2.2" else args.fixture_address
        try:
            listener.bind((bind_address, args.relay_port))
        except OSError as error:
            raise RuntimeError(f"Cannot bind the Windows UDP relay at {bind_address}:{args.relay_port}") from error
        port = listener.getsockname()[1]
        endpoint = f"{args.fixture_address}:{port}"
        server = subprocess.Popen(server_command)
        try:
            upstream.connect((args.wsl_address, ready_port(server, ready)))
            command = [
                "./test_zlink_quic_interop_client", str(trial), args.fixture_address, str(port), "ca.crt",
            ]
            client = subprocess.Popen([
                *adb, "shell", device_test(directory, tag, f"INTEROP_{trial}", command, 30),
            ])
            try:
                client_exit = forward_trial(client, listener, upstream, endpoint)
            finally:
                if client.poll() is None:
                    client.kill()
                    client.wait(timeout=5)
        finally:
            # The guest timeout owns the fixture. Bound the wait on the WSL launcher too.
            try:
                server_exit = server.wait(timeout=50)
            except subprocess.TimeoutExpired as error:
                server.kill()
                server.wait(timeout=5)
                raise RuntimeError("The Core fixture did not exit within 50 seconds; killed its WSL launcher") from error
    print(f"Interop {trial}/10 client_exit={client_exit} server_exit={server_exit}", flush=True)
    if client_exit or server_exit:
        raise RuntimeError(f"Interop trial {trial} failed through the Windows UDP relay at {endpoint}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adb", required=True, help="Windows SDK adb.exe path")
    parser.add_argument("--serial", required=True, help="ADB serial of the booted Android target")
    parser.add_argument("--device-mode", action="store_true", help="Expect a 4 KiB device by default")
    parser.add_argument("--page-size", type=int, choices=(4096, 16384),
                        help="Expected kernel page size in bytes (default: 16384, or 4096 in device mode)")
    parser.add_argument("--fixture-address", required=True, type=lambda value: str(IPv4Address(value)),
                        help="Windows relay IPv4 as seen from Android (10.0.2.2 for an emulator, LAN IPv4 for USB)")
    parser.add_argument("--relay-port", type=int, default=0, help="Windows UDP port (default: pick a free port)")
    parser.add_argument("--package", required=True, type=Path, help="build-android.sh package directory")
    parser.add_argument("--distro", required=True, help="WSL distribution running the Linux Core fixture")
    parser.add_argument("--wsl-address", required=True, help="Windows-reachable WSL IPv4 address")
    parser.add_argument("--fixture", required=True, help="Absolute Linux path to test_zlink_quic_interop_server")
    args = parser.parse_args()
    if not 0 <= args.relay_port <= 65535:
        parser.error("--relay-port must be between 0 and 65535")

    adb = [args.adb, "-s", args.serial]
    wsl = ["wsl.exe", "-d", args.distro, "--exec"]
    abi = capture([*adb, "shell", "getprop", "ro.product.cpu.abi"])
    page_size = capture([*adb, "shell", "getconf", "PAGE_SIZE"])
    expected_page_size = args.page_size or (4096 if args.device_mode else 16384)
    print(f"{args.serial} ABI={abi} PAGE_SIZE={page_size} EXPECTED_PAGE_SIZE={expected_page_size}", flush=True)
    if page_size != str(expected_page_size):
        raise RuntimeError(f"Android page size mismatch: expected {expected_page_size} bytes, got {page_size}")
    if abi not in ("arm64-v8a", "x86_64"):
        raise RuntimeError(f"Unsupported Android ABI: {abi}")

    certs_windows = Path(__file__).resolve().parents[1] / "tests" / "certs" / "gen"
    certs = capture([*wsl, "wslpath", "-u", str(certs_windows)])
    tests = args.package / "tests" / abi
    manifest = json.loads((tests / "ctest.json").read_text(encoding="utf-8"))["tests"]
    expected_count = int((tests / "ctest.count").read_text(encoding="ascii"))
    if expected_count <= 0 or len(manifest) != expected_count:
        raise RuntimeError(f"Invalid Android CTest count for {abi}: expected {expected_count}, listed {len(manifest)}")
    executables = {PurePosixPath(test["command"][0]).name for test in manifest}
    executables.add("test_zlink_quic_interop_client")
    library = args.package / "lib" / abi / "libzlink_quic_client.so"
    tag = f"zlink_{uuid.uuid4().hex[:12]}"
    directory = f"/data/local/tmp/{tag}"
    subprocess.run([*adb, "shell", "mkdir", directory], check=True, timeout=15)
    try:
        staged = [tests / name for name in sorted(executables | {"ca.crt"})]
        subprocess.run([*adb, "push", *staged, library, directory], check=True, timeout=60)
        subprocess.run([
            *adb, "shell", "chmod", "700", *(f"{directory}/{name}" for name in sorted(executables)),
        ], check=True, timeout=15)
        for test in manifest:
            executable, *arguments = test["command"]
            command = [f"./{PurePosixPath(executable).name}", *arguments]
            properties = {item["name"]: item["value"] for item in test["properties"]}
            timeout = int(properties["TIMEOUT"])
            result = subprocess.run([
                *adb, "shell", device_test(directory, tag, test["name"], command, timeout),
            ], timeout=timeout + 5)
            print(f'{test["name"]} adb_exit={result.returncode}', flush=True)
            result.check_returncode()
        print(f"PASS Android native tests {expected_count}/{expected_count}", flush=True)
        with tempfile.TemporaryDirectory(prefix="zlink-interop-") as temp:
            ready = Path(temp) / "ready"
            ready_wsl = capture([*wsl, "wslpath", "-u", str(ready)])
            for trial in range(1, 11):
                run_trial(trial, adb, wsl, args, directory, tag, certs, ready, ready_wsl)
        print("PASS Android interop 10/10", flush=True)
    finally:
        try:
            subprocess.run([*adb, "logcat", "-d", "-s", f"{tag}:I", "*:S"], timeout=15, check=True)
        finally:
            subprocess.run([*adb, "shell", "rm", "-r", directory], timeout=15, check=True)


if __name__ == "__main__":
    main()
