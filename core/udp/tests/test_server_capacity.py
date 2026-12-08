#!/usr/bin/env python3
import pathlib, socket, subprocess, sys, tempfile, time, signal

from capacity_clients import connect_clients, issue_token

server, issuer, capacity_probe = sys.argv[1:]
protocol, key = 0x11223344556677, "00" * 32
capacity = 256
client_counts = (capacity, 1, 1)

def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]

ports = [free_port() for _ in client_counts]
while len(set(ports)) != len(client_counts):
    ports = [free_port() for _ in client_counts]
with tempfile.TemporaryDirectory(prefix="udp-capacity-") as temp:
    directory = pathlib.Path(temp)
    server_proc = subprocess.Popen([server, ",".join(map(str, ports)), hex(protocol), key],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    active = []
    try:
        time.sleep(.2)
        for port_index, (port, client_count) in enumerate(zip(ports, client_counts)):
            overflow_count = int(port_index == 0)
            first_client_id = 100000 + port_index * (capacity + 1)
            client_ids = range(first_client_id, first_client_id + client_count)
            connect_clients(issuer, capacity_probe, directory, hex(protocol), key, port, client_ids, active)
            if overflow_count:
                client_id = first_client_id + client_count
                token = issue_token(issuer, directory, hex(protocol), key, port, client_id)
                overflow_ready = directory / f"overflow-ready-{port_index}"
                overflow_echo = directory / f"overflow-echo-{port_index}"
                reject = subprocess.run([capacity_probe, hex(protocol), str(client_id), str(token),
                                         str(overflow_ready), str(overflow_echo)],
                                         timeout=5, capture_output=True, text=True)
                if reject.returncode != 70 or reject.stderr.strip() != "connection denied" or overflow_ready.exists():
                    raise RuntimeError(f"server {port_index + 1}: expected connection denied for client {capacity + 1}; "
                                       f"exit={reject.returncode} stderr={reject.stderr!r}")
            live_count = sum(proc.poll() is None for proc in active)
            if live_count != len(active):
                raise RuntimeError(f"server {port_index + 1}: expected {len(active)} live clients; live={live_count}")
            print(f"PASS server_object={port_index + 1} port={port} connected={client_count} "
                  f"echoed={client_count} rejected={overflow_count} live={live_count}", flush=True)
        print(f"PASS with server object 1 full at {capacity} clients, objects 2 and 3 each accepted a client "
              "and returned a reliable echo on the shared io_context", flush=True)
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
