#!/usr/bin/env python3
import pathlib, socket, subprocess, sys, tempfile, time, signal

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
    server_proc = subprocess.Popen([server, ",".join(map(str, ports)), hex(protocol), key],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    active = []
    try:
        time.sleep(.2)
        for port_index, (port, client_count) in enumerate(zip(ports, client_counts)):
            overflow_count = int(port_index == 0)
            tokens = []
            for client_index in range(client_count + overflow_count):
                client_id = 100000 + port_index * (capacity + 1) + client_index
                token = pathlib.Path(temp) / f"{port_index}-{client_index}.token"
                subprocess.run([issuer, f"127.0.0.1:{port}", "60", str(client_id), hex(protocol), key, str(token)],
                               check=True, timeout=3, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                tokens.append((client_id, token))

            group_processes = []
            readiness = []
            echoes = []
            for client_index, (client_id, token) in enumerate(tokens[:client_count]):
                ready_file = pathlib.Path(temp) / f"ready-{port_index}-{client_index}"
                echo_file = pathlib.Path(temp) / f"echo-{port_index}-{client_index}"
                readiness.append(ready_file)
                echoes.append(echo_file)
                process = subprocess.Popen([capacity_probe, hex(protocol), str(client_id), str(token),
                                            str(ready_file), str(echo_file)],
                                           stdout=subprocess.DEVNULL)
                active.append(process)
                group_processes.append(process)
            # Keep the 8 s baseline and allow 5 ms per client for scheduling on the
            # 2-core runner. At 256 clients this is 9.28 s, below the probe's 10 s
            # deadline; all three group waits total under 26 s of run_cross.py's 180 s.
            deadline = time.monotonic() + 8 + 0.005 * client_count
            while (time.monotonic() < deadline and
                   not all(path.exists() for path in readiness + echoes)):
                bad = [proc.returncode for proc in group_processes if proc.poll() is not None]
                if bad:
                    raise RuntimeError(f"server {port_index + 1}: one of first {client_count} clients exited: {bad[:3]}")
                time.sleep(.02)
            bad = [proc.returncode for proc in group_processes if proc.poll() is not None]
            ready_count = sum(path.exists() for path in readiness)
            echo_count = sum(path.exists() for path in echoes)
            if bad or ready_count != client_count or echo_count != client_count:
                raise RuntimeError(f"server {port_index + 1}: expected {client_count} connected clients with reliable echoes; "
                                   f"ready={ready_count} echoed={echo_count} failed={bad[:3]}")
            if overflow_count:
                client_id, token = tokens[client_count]
                overflow_ready = pathlib.Path(temp) / f"overflow-ready-{port_index}"
                overflow_echo = pathlib.Path(temp) / f"overflow-echo-{port_index}"
                reject = subprocess.run([capacity_probe, hex(protocol), str(client_id), str(token),
                                         str(overflow_ready), str(overflow_echo)],
                                         timeout=5, capture_output=True, text=True)
                if reject.returncode != 70 or reject.stderr.strip() != "connection denied" or overflow_ready.exists():
                    raise RuntimeError(f"server {port_index + 1}: expected connection denied for client {capacity + 1}; "
                                       f"exit={reject.returncode} stderr={reject.stderr!r}")
            live_count = sum(proc.poll() is None for proc in active)
            if live_count != len(active):
                raise RuntimeError(f"server {port_index + 1}: expected {len(active)} live clients; live={live_count}")
            print(f"PASS server_object={port_index + 1} port={port} connected={ready_count} "
                  f"echoed={echo_count} rejected={overflow_count} live={live_count}", flush=True)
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
