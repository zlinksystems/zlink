#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import os
import pathlib
import selectors
import socket
import subprocess
import sys
import tempfile


def timeout_client(probe, protocol, client_id, token, server):
    with subprocess.Popen([probe, protocol, client_id, token], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as client, selectors.DefaultSelector() as ready:
        try:
            ready.register(client.stdout, selectors.EVENT_READ)
            if not ready.select(timeout=4):
                raise RuntimeError("client did not report CONNECTED")
            message = client.stdout.readline()
            print(message.decode(), end="")
            if message != b"CONNECTED; waiting for server to stop\n" or server.poll() is not None:
                raise RuntimeError("client did not connect to the running server")
            server.kill()
            server.wait(timeout=2)
            print("Server stopped; queueing unreliable payload before timeout update")
            output, _ = client.communicate(b"\n", timeout=4)
            print(output.decode(), end="")
            return client.returncode
        finally:
            if client.poll() is None:
                client.kill()


def main():
    scenario, server, issuer, timeout_probe, auth_probe = sys.argv[1:]
    public = scenario == "public_address"
    host = "127.0.0.2" if public else "127.0.0.1"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("0.0.0.0", 0))
        port = str(sock.getsockname()[1])
    address = f"{host}:{port}"
    protocol, client_id, key = "1234567", "2345678", "00" * 32
    with tempfile.TemporaryDirectory(prefix="udp-connection-") as temp:
        token = pathlib.Path(temp) / "connect.token"
        with open(pathlib.Path(temp) / "server.log", "w+") as log:
            subprocess.run([issuer, address, "60", client_id, protocol, key, token], check=True, timeout=3)
            args = [server, port, protocol, key]
            if public:
                args += ["--public-host", host, "--bind-host", host]
            with subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT,
                                  env=dict(os.environ, ZLINK_UDP_AUTH_TRACE="1")) as proc:
                try:
                    if public:
                        rc = subprocess.run([auth_probe, host, port, protocol, client_id, token, "1", "11000"],
                                            timeout=13).returncode
                        if proc.poll() is not None:
                            raise RuntimeError(f"server exited {proc.returncode}")
                    else:
                        rc = timeout_client(timeout_probe, protocol, client_id, token, proc)
                    if rc != 0:
                        raise RuntimeError(f"{scenario} client exit {rc} for {address}")
                    if public:
                        print(f"Connected and echoed both channels through {address}")
                except Exception:
                    log.seek(0)
                    print(log.read(), end="")
                    raise
                finally:
                    if proc.poll() is None:
                        proc.terminate()
                        try:
                            proc.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            proc.kill()


if __name__ == "__main__":
    main()
