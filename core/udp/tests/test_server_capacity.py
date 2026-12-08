#!/usr/bin/env python3
import pathlib, socket, subprocess, sys, tempfile, time, signal

server, issuer, auth_probe, capacity_probe = sys.argv[1:]
protocol, key = 0x11223344556677, "00" * 32

def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]

ports = [free_port() for _ in range(3)]
while len(set(ports)) != 3:
    ports = [free_port() for _ in range(3)]
with tempfile.TemporaryDirectory(prefix="udp-capacity-") as temp:
    server_proc = subprocess.Popen([server, ",".join(map(str, ports)), hex(protocol), key],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    active = []
    try:
        time.sleep(.2)
        token_paths = []
        for port_index, port in enumerate(ports):
            group = []
            for client_index in range(65):
                client_id = 100000 + port_index * 100 + client_index
                token = pathlib.Path(temp) / f"{port_index}-{client_index}.token"
                subprocess.run([issuer, f"127.0.0.1:{port}", "60", str(client_id), hex(protocol), key, str(token)],
                               check=True, timeout=3, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                group.append((client_id, token))
            token_paths.append(group)

        for port_index, port in enumerate(ports):
            group_processes = []
            readiness = []
            echoes = []
            for client_index, (client_id, token) in enumerate(token_paths[port_index][:64]):
                ready_file = pathlib.Path(temp) / f"ready-{port_index}-{client_index}"
                echo_file = pathlib.Path(temp) / f"echo-{port_index}-{client_index}"
                readiness.append(ready_file)
                echoes.append(echo_file)
                process = subprocess.Popen([capacity_probe, hex(protocol), str(client_id), str(token),
                                            str(ready_file), str(echo_file)],
                                           stdout=subprocess.DEVNULL)
                active.append(process)
                group_processes.append(process)
            deadline = time.monotonic() + 8
            while (time.monotonic() < deadline and
                   not all(path.exists() for path in readiness + echoes)):
                bad = [proc.returncode for proc in group_processes if proc.poll() not in (None, 0)]
                if bad:
                    raise RuntimeError(f"server {port_index + 1}: one of first 64 clients failed: {bad[:3]}")
                time.sleep(.02)
            bad = [proc.returncode for proc in group_processes if proc.poll() not in (None, 0)]
            ready_count = sum(path.exists() for path in readiness)
            echo_count = sum(path.exists() for path in echoes)
            if bad or ready_count != 64 or echo_count != 64:
                raise RuntimeError(f"server {port_index + 1}: expected 64 connected clients with reliable echoes; "
                                   f"ready={ready_count} echoed={echo_count} failed={bad[:3]}")
            client_id, token = token_paths[port_index][64]
            reject = subprocess.run([auth_probe, "127.0.0.1", str(port), hex(protocol), hex(client_id),
                                     str(token), "0", "700"], timeout=5)
            if reject.returncode != 0:
                raise RuntimeError(f"server {port_index + 1}: 65th client accepted, exit={reject.returncode}")
            live_count = sum(proc.poll() is None for proc in active)
            if live_count != len(active):
                raise RuntimeError(f"server {port_index + 1}: expected {len(active)} live clients; live={live_count}")
            print(f"PASS server_object={port_index + 1} port={port} connected={ready_count} "
                  f"echoed={echo_count} rejected=1 live={live_count}", flush=True)
        print("PASS three server objects share one io_context and keep independent 64-client limits", flush=True)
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
