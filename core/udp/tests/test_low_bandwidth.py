#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
import re
import socket
import statistics
import subprocess
import sys
import time


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def scenario(server, client, bandwidth, timeout, expect_success, unlimited=False, outage_ms=0,
             send_budget=False, throughput_window=0, receipt_only=False, throughput_loss=None,
             throughput_seed=None):
    port = free_port()
    args = ["--bandwidth", str(bandwidth), "--count", "4", "--timeout", str(timeout)]
    window = 256 if send_budget else throughput_window or 1
    args.extend(("--reliable-window", str(window)))
    if send_budget:
        args.append("--send-budget")
    if throughput_window:
        if throughput_loss is None:
            args.append("--throughput")
        else:
            args.extend(("--throughput-loss", str(throughput_loss)))
        if throughput_seed is not None:
            args.extend(("--throughput-seed", str(throughput_seed)))
    if receipt_only:
        args.append("--receipt-only")
    if unlimited:
        args.append("--unlimited")
    if outage_ms:
        args.extend(("--outage-ms", str(outage_ms)))
    server_proc = subprocess.Popen([server, str(port), *args], stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, text=True)
    client_proc = None
    try:
        time.sleep(0.05)
        client_proc = subprocess.Popen([client, str(port), *args], stdout=subprocess.PIPE,
                                       stderr=subprocess.STDOUT, text=True)
        client_out, _ = client_proc.communicate(timeout=80)
        if expect_success:
            try:
                server_out, _ = server_proc.communicate(timeout=20)
            except subprocess.TimeoutExpired:
                server_proc.kill()
                server_out, _ = server_proc.communicate()
        else:
            server_proc.kill()
            server_out, _ = server_proc.communicate()
        output = client_out + server_out
        if expect_success:
            if client_proc.returncode != 0 or server_proc.returncode != 0:
                raise RuntimeError(f"bandwidth={bandwidth} failed client={client_proc.returncode} server={server_proc.returncode}\n{output}")
            if send_budget:
                for name, peer_output in (("client", client_out), ("server", server_out)):
                    match = re.search(
                        rf"^{name} send budget window=256 bandwidth={bandwidth} rtt=80ms loss=1% "
                        r"sent=4 received=4 busy=(\d+) retried=(\d+) disconnects=0$",
                        peer_output, re.MULTILINE)
                    if not match or min(map(int, match.groups())) < 1:
                        raise RuntimeError(f"{name}: missing busy, successful retry or complete transfer\n{output}")
                print(output, end="")
                return output
            if throughput_window:
                print(output, end="")
                return output
            for peer_output in (client_out, server_out):
                for required in ("reliable=4", "unreliable_last=1000", "max_frame=65536",
                                 "unreliable_age_p99_ms=", "disconnect_reason=none",
                                 f"simulator_loss=1% rtt=80ms bandwidth={bandwidth}"):
                    if required not in peer_output:
                        raise RuntimeError(f"bandwidth={bandwidth}: missing {required!r}\n{output}")
                if not unlimited and not outage_ms:
                    # 256 kbps measured p99 <=400 ms and 1 Mbps <=192 ms.
                    # 210 ms serialization queue + 80 ms RTT + 17 ms tick is
                    # about 307 ms; allow 600/350 ms for loss and host jitter.
                    # Receive gaps get another 300/150 ms for dropped ticks.
                    age_limit, gap_limit = ((600, 900) if bandwidth == 256_000 else (350, 500))
                    samples = re.search(r"\bunreliable_during_reliable=(\d+)", peer_output)
                    if not samples or int(samples.group(1)) < 50:
                        raise RuntimeError(f"bandwidth={bandwidth}: too few states during reliable transfer\n{output}")
                    for metric, limit in (("unreliable_age_p99_ms", age_limit),
                                          ("unreliable_gap_max_ms", gap_limit)):
                        match = re.search(rf"\b{metric}=([0-9.]+)", peer_output)
                        if not match or float(match.group(1)) > limit:
                            raise RuntimeError(f"bandwidth={bandwidth}: {metric} exceeds {limit} ms during reliable transfer\n{output}")
            print(output, end="")
            return output
        if client_proc.returncode == 0:
            raise RuntimeError(f"outage mutation unexpectedly passed\n{output}")
        if "reason=6(connection timed out)" not in output:
            raise RuntimeError(f"outage mutation failed for an unexpected reason\n{output}")
        print(f"PASS outage mutation detected bandwidth={bandwidth} timeout={timeout}s outage_ms={outage_ms} client_exit={client_proc.returncode}\n{output}", end="")
        return output
    finally:
        for proc in (client_proc, server_proc):
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait()


def legacy_mutation(server, client):
    port = free_port()
    args = [str(port), "--bandwidth", "256000", "--count", "4", "--timeout", "8", "--legacy-packets"]
    server_proc = subprocess.Popen([server, *args], stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, text=True)
    client_proc = None
    try:
        time.sleep(0.05)
        client_proc = subprocess.Popen([client, *args], stdout=subprocess.PIPE,
                                       stderr=subprocess.STDOUT, text=True)
        try:
            output, _ = client_proc.communicate(timeout=18)
            raise RuntimeError(f"legacy packet mutation unexpectedly completed\n{output}")
        except subprocess.TimeoutExpired:
            client_proc.kill()
            output, _ = client_proc.communicate()
        if "legacy progress reliable=0" not in output or "client verified reliable=4" in output:
            raise RuntimeError(f"legacy packet mutation did not show the expected stall\n{output}")
        print(f"PASS legacy packet mutation stalled for 18s\n{output}", end="")
    finally:
        for proc in (client_proc, server_proc):
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait()


ThroughputBandwidth = 1_000_000
IdealCompletionSeconds = 4 * 65536 * 8 / ThroughputBandwidth


def verified_transfer(server, client, window, receipt_only, loss_permille=0, seed=None):
    output = scenario(server, client, ThroughputBandwidth, 8, True,
                      throughput_window=window, receipt_only=receipt_only,
                      throughput_loss=loss_permille if seed is not None else None,
                      throughput_seed=seed)
    completion = re.search(r"client verified reliable=4 .*max_frame=65536 "
                           r".*reliable_completion_s=([0-9.]+)", output)
    submitted = re.search(r"client throughput submitted=4 busy=(\d+) retried=(\d+) "
                          r"fragment_datagrams=(\d+)", output)
    if not completion or not submitted or "server verified reliable=4 " not in output:
        raise RuntimeError(f"window={window}: four verified frames required")
    busy, retried, fragment_datagrams = map(int, submitted.groups())
    if seed is None and window == 4 and min(busy, retried) < 1:
        raise RuntimeError("window=4: expected budget backpressure and successful retry")
    return float(completion.group(1)), fragment_datagrams


def block_packetization(server, client):
    _, fragment_datagrams = verified_transfer(server, client, 4, True)
    if fragment_datagrams:
        raise RuntimeError(f"block fragments required {fragment_datagrams} extra-layer datagrams")
    print("PASS four verified 64 KiB blocks with window=4 and no outer fragmentation")


def throughput(server, client, loss_permille=0, seed=None, assert_limit=True):
    limit = 1.5
    failures = []
    for receipt_only in ((True,) if seed is not None else (False, True)):
        mode = "receipt" if receipt_only else "echo"
        for window in (1, 4):
            samples = [verified_transfer(server, client, window, receipt_only, loss_permille, seed)
                       for _ in range(3)]
            times, fragments = zip(*samples)
            median = statistics.median(times)
            ratio = median / IdealCompletionSeconds
            print(f"throughput mode={mode} window={window} times_s={times} "
                  f"median_s={median:.3f} ideal_s={IdealCompletionSeconds:.6f} ratio={ratio:.3f} "
                  f"fragment_datagrams={fragments}")
            # A full echo transfers the same-sized frames in both directions.
            if assert_limit and receipt_only and ratio > limit:
                failures.append(f"{mode} window={window} ratio={ratio:.3f}")
    if failures:
        raise RuntimeError(f"throughput limit={limit:.1f}x exceeded: {', '.join(failures)}")


def main():
    server, client = sys.argv[1:3]
    if sys.argv[3:] == ["--block-packetization"]:
        block_packetization(server, client)
        return
    if sys.argv[3:] == ["--throughput"]:
        throughput(server, client)
        return
    if len(sys.argv) == 6 and sys.argv[3] == "--throughput-loss":
        throughput(server, client, int(sys.argv[4]), int(sys.argv[5]), assert_limit=False)
        return
    if sys.argv[3:] == ["--send-budget"]:
        scenario(server, client, 256_000, 8, True, send_budget=True)
        return
    limited = scenario(server, client, 256_000, 8, True)
    scenario(server, client, 1_000_000, 8, True)
    unlimited = scenario(server, client, 256_000, 8, True, unlimited=True)
    def completion(output):
        match = re.search(r"client verified .*?reliable_completion_s=([0-9.]+)", output)
        if not match:
            raise RuntimeError(f"missing client completion time\n{output}")
        return float(match.group(1))
    if completion(unlimited) >= completion(limited):
        raise RuntimeError("unlimited byte rate did not complete faster")
    scenario(server, client, 256_000, 8, True, outage_ms=2000)
    scenario(server, client, 256_000, 8, False, outage_ms=9000)
    legacy_mutation(server, client)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        raise
