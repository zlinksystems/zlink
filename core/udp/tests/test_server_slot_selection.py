#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import contextlib
import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import time

PROTOCOL = "0x11223344556677"
KEY = "00" * 32
SLOTS = "slots.sock"
CAPACITY = 64


def wait_for(check, description, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {description}")


def free_ports():
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM)) for _ in range(2)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]


def snapshot(directory):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(2)
        try:
            sock.connect(os.path.relpath(directory / SLOTS))
        except (FileNotFoundError, ConnectionRefusedError):
            return None
        with sock.makefile() as response:
            rows = response.read().splitlines()
    assert rows and rows[-1] == ".", rows
    return {address: (int(connected), int(capacity))
            for address, connected, capacity in (row.split() for row in rows[:-1])}


class Client:
    def __init__(self, directory, client_id):
        self.id = client_id
        self.token = directory / f"{client_id}.token"
        self.ready = directory / f"{client_id}.ready"
        self.echo = directory / f"{client_id}.echo"
        self.stop = directory / f"{client_id}.stop"
        self.process = None

    def issue(self, issuer, directory, target):
        return subprocess.Popen([issuer, *target, "60", str(self.id), PROTOCOL, KEY, str(self.token)],
                                cwd=directory, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    def connect(self, probe):
        self.process = subprocess.Popen([probe, PROTOCOL, str(self.id), str(self.token),
                                         str(self.ready), str(self.echo), str(self.stop)],
                                        stderr=subprocess.PIPE, text=True)

    def echoed(self):
        if self.process.poll() is not None:
            raise AssertionError(f"client {self.id} exited {self.process.returncode}: {self.process.stderr.read()}")
        return self.echo.exists()

    def outcome_known(self):
        return self.echo.exists() or self.process.poll() is not None

    def close(self):
        if self.process is None:
            return
        self.stop.touch()
        try:
            self.process.communicate(timeout=2)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.communicate()


def issued(process, expected=0):
    with process:
        try:
            stdout, stderr = process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
            raise
        assert process.returncode == expected, (process.returncode, stdout, stderr)
        return stderr.strip()


def exercise(server, issuer, probe, directory, baseline):
    ports = free_ports()
    first, second = (f"127.0.0.1:{port}" for port in ports)
    selection = ["--slots-socket", SLOTS]
    command = [server, ",".join(map(str, ports)), PROTOCOL, KEY, "--max-clients", str(CAPACITY)]
    if not baseline:
        command += selection
    clients = []
    with (directory / "server.log").open("w+") as log:
        server_proc = subprocess.Popen(command, cwd=directory, stdout=log, stderr=log)
        try:
            def server_started():
                if server_proc.poll() is not None:
                    log.seek(0)
                    raise AssertionError(log.read())
                if not baseline:
                    return snapshot(directory) == {first: (0, CAPACITY), second: (0, CAPACITY)}
                return (directory / "server.log").read_text().count("SERVER_OBJECT ") >= len(ports)

            def new_client():
                client = Client(directory, 100000 + len(clients))
                clients.append(client)
                return client

            def fill(address, count):
                group = [new_client() for _ in range(count)]
                for client in group:
                    issued(client.issue(issuer, directory, [address]))
                    client.connect(probe)
                wait_for(lambda: all([client.echoed() for client in group]), f"{count} echoes from {address}")
                return group

            wait_for(server_started, "both server objects")
            startup_log = (directory / "server.log").read_text()
            for port in ports:
                assert f"SERVER_OBJECT port={port} slots={CAPACITY} " in startup_log, startup_log
            first_group = fill(first, CAPACITY - 1)
            if not baseline:
                assert snapshot(directory) == {first: (CAPACITY - 1, CAPACITY), second: (0, CAPACITY)}
                selected = new_client()
                issued(selected.issue(issuer, directory, selection))
                selected.connect(probe)
                wait_for(selected.echoed, "client echo on the less occupied object")
                assert snapshot(directory) == {first: (CAPACITY - 1, CAPACITY), second: (1, CAPACITY)}
                print(f"PASS issuer selected the object with more free slots on port={ports[1]}")
                fill(second, CAPACITY - 2)
                assert snapshot(directory) == {first: (CAPACITY - 1, CAPACITY), second: (CAPACITY - 1, CAPACITY)}

            contenders = [new_client(), new_client()]
            # Equal free counts select the first object. Both issuers see its last slot before either connects.
            target = [first] if baseline else selection
            for process in [client.issue(issuer, directory, target) for client in contenders]:
                issued(process)
            for client in contenders:
                client.connect(probe)
            wait_for(lambda: all(client.outcome_known() for client in contenders), "both contest outcomes")
            winners = [client for client in contenders if client.echo.exists()]
            assert len(winners) == 1 and winners[0].echoed()
            loser = next(client for client in contenders if client is not winners[0])
            assert loser.process.returncode == 70, loser.process.returncode
            reason = loser.process.stderr.read().strip()
            assert not loser.ready.exists() and reason == "connection denied", reason
            assert all(client.echoed() for client in first_group)
            print(f"CONTENTION port={ports[0]} connected={CAPACITY} accepted=1 rejected=1 reason={reason!r}")
            if baseline:
                print(f"FAIL baseline: client {CAPACITY + 1} rejected while the second object has free slots")
                return 1

            assert snapshot(directory) == {first: (CAPACITY, CAPACITY), second: (CAPACITY - 1, CAPACITY)}
            issued(loser.issue(issuer, directory, selection))
            loser.connect(probe)
            wait_for(loser.echoed, "reissued client echo")
            assert snapshot(directory) == {first: (CAPACITY, CAPACITY), second: (CAPACITY, CAPACITY)}
            print(f"PASS reissued client={loser.id} connected and echoed on port={ports[1]}")

            overflow = new_client()
            error = issued(overflow.issue(issuer, directory, selection), expected=5)
            assert error == "all UDP server objects are full" and not overflow.token.exists(), error
            print(f"PASS both objects full, issuer exit=5 error={error!r}")

            first_group[0].close()
            wait_for(lambda: snapshot(directory) == {first: (CAPACITY - 1, CAPACITY),
                                                    second: (CAPACITY, CAPACITY)}, "released slot")
            issued(overflow.issue(issuer, directory, selection))
            overflow.connect(probe)
            wait_for(overflow.echoed, "client echo in released slot")
            assert snapshot(directory) == {first: (CAPACITY, CAPACITY), second: (CAPACITY, CAPACITY)}
            print(f"PASS released slot on port={ports[0]} selected and reused")
        finally:
            for client in clients:
                if client.process is not None:
                    client.stop.touch()
            try:
                for client in clients:
                    client.close()
                unexpected = [(client.id, client.process.returncode) for client in clients
                              if client.process is not None and client.process.returncode not in (0, 70)]
                assert not unexpected, unexpected
            finally:
                server_proc.terminate()
                try:
                    server_proc.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    server_proc.kill()
                    server_proc.wait()
                    raise
                log.seek(0)
                print(log.read(), end="")
                assert server_proc.returncode == 0, server_proc.returncode

    assert not (directory / SLOTS).exists()
    unavailable = Client(directory, 200000)
    error = issued(unavailable.issue(issuer, directory, selection), expected=4)
    assert error == "UDP slot query failed" and not unavailable.token.exists(), error
    print(f"PASS stopped server, issuer exit=4 error={error!r}")
    return 0


if __name__ == "__main__":
    binaries = [str(pathlib.Path(path).resolve()) for path in sys.argv[1:4]]
    # Use the build directory and a short relative Unix socket path for both executables.
    with tempfile.TemporaryDirectory(prefix="slots-", dir=".") as temp:
        raise SystemExit(exercise(*binaries, pathlib.Path(temp).resolve(), "--baseline" in sys.argv[4:]))
