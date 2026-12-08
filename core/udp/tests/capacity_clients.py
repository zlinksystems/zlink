import subprocess
import time


def issue_token(issuer, directory, protocol, key, port, client_id):
    token = directory / f"{client_id}.token"
    subprocess.run([issuer, f"127.0.0.1:{port}", "60", str(client_id), protocol, key, str(token)],
                   check=True, timeout=3, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    return token


def connect_clients(issuer, probe, directory, protocol, key, port, client_ids, active):
    batch_size = 32
    for offset in range(0, len(client_ids), batch_size):
        batch = client_ids[offset:offset + batch_size]
        tokens = [issue_token(issuer, directory, protocol, key, port, client_id) for client_id in batch]
        processes = []
        readiness = []
        echoes = []
        # Start the 8 s budget before launching any probe. Each probe has 10 s.
        # Probe waits total at most 80 s (8 + 1 + 1 batches) of run_cross.py's 180 s,
        # or 64 s (4 + 4 batches) of CTest's 90 s, leaving time for token issuance and teardown.
        deadline = time.monotonic() + 8
        for client_id, token in zip(batch, tokens):
            ready_file = directory / f"ready-{client_id}"
            echo_file = directory / f"echo-{client_id}"
            process = subprocess.Popen([probe, protocol, str(client_id), str(token), str(ready_file), str(echo_file)],
                                       stdout=subprocess.DEVNULL)
            active.append(process)
            processes.append(process)
            readiness.append(ready_file)
            echoes.append(echo_file)

        while True:
            bad = [proc.returncode for proc in processes if proc.poll() is not None]
            ready_count = sum(path.exists() for path in readiness)
            echo_count = sum(path.exists() and path.read_text() == "1" for path in echoes)
            if bad or time.monotonic() >= deadline:
                raise RuntimeError(f"port {port}, clients {batch[0]}..{batch[-1]}: expected {len(batch)} live clients "
                                   f"with reliable echoes; ready={ready_count} echoed={echo_count} failed={bad[:3]}")
            if ready_count == echo_count == len(batch):
                break
            time.sleep(.02)
