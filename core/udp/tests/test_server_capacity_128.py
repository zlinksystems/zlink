#!/usr/bin/env python3
import pathlib, socket, subprocess, sys, tempfile, time, signal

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
        for object_index, port in enumerate(ports):
            readiness = []
            echoes = []
            group_processes = []
            for slot in range(clients_per_object):
                client_id = 100000 + object_index * clients_per_object + slot
                token = pathlib.Path(temp) / f"{object_index}-{slot}.token"
                subprocess.run([issuer, f"127.0.0.1:{port}", "60", str(client_id), hex(protocol), key, str(token)],
                               check=True, timeout=3, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                ready_file = pathlib.Path(temp) / f"ready-{object_index}-{slot}"
                echo_file = pathlib.Path(temp) / f"echo-{object_index}-{slot}"
                readiness.append(ready_file)
                echoes.append(echo_file)
                process = subprocess.Popen([probe, hex(protocol), str(client_id), str(token),
                                            str(ready_file), str(echo_file)],
                                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                active.append(process)
                group_processes.append(process)

            deadline = time.monotonic() + 12
            while time.monotonic() < deadline and (not all(path.exists() for path in readiness) or
                                                  not all(path.exists() and path.read_text() == "1" for path in echoes)):
                bad = [proc.returncode for proc in group_processes if proc.poll() is not None]
                if bad:
                    raise RuntimeError(f"object {object_index + 1}: client failed before readiness: {bad[:3]}")
                time.sleep(.02)
            ready_count = sum(path.exists() for path in readiness)
            echo_count = sum(path.exists() and path.read_text() == "1" for path in echoes)
            bad = [proc.returncode for proc in group_processes if proc.poll() is not None]
            live_count = sum(proc.poll() is None for proc in group_processes)
            if bad or ready_count != clients_per_object or echo_count != clients_per_object or live_count != clients_per_object:
                raise RuntimeError(f"object {object_index + 1}: expected {clients_per_object} live clients and "
                                   f"reliable echoes; ready={ready_count} echoed={echo_count} live={live_count} failed={bad[:3]}")
            print(f"PASS object={object_index + 1} port={port} connected={live_count} reliable_echo={echo_count}", flush=True)
        live_count = sum(proc.poll() is None for proc in active)
        if live_count != clients_per_object * len(ports):
            raise RuntimeError(f"expected {len(active)} live clients across both objects; live={live_count}")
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
