#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import contextlib
import os
import pathlib
import signal
import socket
import stat
import subprocess
import sys
import tempfile

from test_server_slot_selection import CAPACITY, KEY, PROTOCOL, SLOTS, free_ports, snapshot, wait_for


@contextlib.contextmanager
def start_server(command, directory, env=None):
    with (directory / "server.log").open("w+") as log:
        process = subprocess.Popen(command, cwd=directory, env=env, stdout=log, stderr=log)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise
            log.seek(0)
            print(log.read(), end="")


def lifecycle(command, directory, expected):
    path = directory / SLOTS
    with start_server(command, directory) as process:
        wait_for(lambda: snapshot(directory) == expected, "initial slots response")
        process.kill()
        assert process.wait(timeout=4) == -signal.SIGKILL
    assert stat.S_ISSOCK(path.lstat().st_mode)

    with start_server(command, directory) as process:
        def restarted():
            assert process.poll() is None, f"restart exited {process.returncode}"
            return snapshot(directory) == expected

        wait_for(restarted, "slots response after SIGKILL")
        print("PASS restart after SIGKILL")
        duplicate = subprocess.run(command, cwd=directory, capture_output=True, text=True, timeout=4)
        assert duplicate.returncode == 2 and "already in use" in duplicate.stderr, duplicate
        assert snapshot(directory) == expected
        print("PASS duplicate rejected; live server still responds")
    assert process.returncode == 0 and not path.exists()
    print("PASS graceful shutdown removed the socket")

    path.write_text("keep this file")
    collision = subprocess.run(command, cwd=directory, capture_output=True, text=True, timeout=4)
    assert collision.returncode == 2, collision
    assert path.read_text() == "keep this file"
    print("PASS existing non-socket file preserved")


def accept_error(command, directory, expected):
    import resource

    env = os.environ.copy()
    # LeakSanitizer needs extra descriptors at exit. AddressSanitizer stays enabled during the fault.
    env["LSAN_OPTIONS"] = env.get("LSAN_OPTIONS", "") + ":detect_leaks=0"
    with start_server(command, directory, env=env) as process:
        wait_for(lambda: snapshot(directory) == expected, "slots response before fault")
        _, hard_limit = resource.prlimit(process.pid, resource.RLIMIT_NOFILE)
        # Existing descriptors stay open. With fd 0 through 2 occupied, the next accept fails with EMFILE.
        resource.prlimit(process.pid, resource.RLIMIT_NOFILE, (3, hard_limit))
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(2)
            client.connect(str(directory / SLOTS))
            try:
                result = process.wait(timeout=4)
            except subprocess.TimeoutExpired as error:
                raise AssertionError("server kept running after accept hit EMFILE") from error
        assert result == 2, result
        log = (directory / "server.log").read_text()
        errors = [line for line in log.splitlines() if "UDP slot query accept failed" in line]
        assert len(errors) == 1 and "Too many open files" in errors[0], log
        assert not (directory / SLOTS).exists()
        print("PASS EMFILE reported once; server exited and removed socket")


if __name__ == "__main__":
    scenario, executable = sys.argv[1:]
    port, _ = free_ports()
    command = [str(pathlib.Path(executable).resolve()), str(port), PROTOCOL, KEY,
               "--max-clients", str(CAPACITY), "--slots-socket", SLOTS]
    with tempfile.TemporaryDirectory(prefix="slots-", dir=".") as temp:
        directory = pathlib.Path(temp)
        expected = {f"127.0.0.1:{port}": (0, CAPACITY)}
        if scenario == "lifecycle":
            lifecycle(command, directory, expected)
        elif scenario == "accept-error":
            accept_error(command, directory, expected)
        else:
            raise ValueError(scenario)
