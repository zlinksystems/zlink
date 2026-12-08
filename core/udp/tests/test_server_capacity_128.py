#!/usr/bin/env python3
import pathlib, socket, subprocess, sys, tempfile, time, signal

from capacity_clients import connect_clients

server, issuer, probe = map(str, sys.argv[1:4])
protocol, key = 0x11223344556677, "00" * 32
clients_per_object = 128

def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]

ports = [free_port() for _ in range(2)]
while len(set(ports)) != 2:
    ports = [free_port() for _ in range(2)]
server_proc = subprocess.Popen([server, ",".join(map(str, ports)), hex(protocol), key],
                               stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
active = []
try:
    time.sleep(.2)
    with tempfile.TemporaryDirectory(prefix="udp-capacity-") as temp:
        directory = pathlib.Path(temp)
        for object_index, port in enumerate(ports):
            first_client_id = 100000 + object_index * clients_per_object
            client_ids = range(first_client_id, first_client_id + clients_per_object)
            connect_clients(issuer, probe, directory, hex(protocol), key, port, client_ids, active)
            live_count = sum(proc.poll() is None for proc in active)
            expected_live = clients_per_object * (object_index + 1)
            if live_count != expected_live:
                raise RuntimeError(f"object {object_index + 1}: expected {expected_live} live clients; live={live_count}")
            print(f"PASS object={object_index + 1} port={port} connected={clients_per_object} "
                  f"reliable_echo={clients_per_object}", flush=True)
    print(f"PASS {live_count} concurrent clients across {len(ports)} objects", flush=True)
finally:
    for proc in active:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
    for proc in active:
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    if server_proc.poll() is None:
        server_proc.send_signal(signal.SIGTERM)
    server_output = server_proc.communicate(timeout=4)[1]
    if server_proc.returncode != 0:
        raise RuntimeError(f"multi-server process failed ({server_proc.returncode}): {server_output[-2000:]}")
    for line in server_output.splitlines():
        if line.startswith("SERVER_OBJECT "):
            print(line, flush=True)
