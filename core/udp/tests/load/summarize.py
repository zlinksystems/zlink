#!/usr/bin/env python3
"""Aggregate the load harness CSVs into one auditable phase result."""
import csv
import glob
import math
import os
import statistics
import sys


def read(path):
    with open(path, newline="") as stream:
        return list(csv.DictReader(stream))


def percentile(values, p):
    values = sorted(values)
    return values[max(0, math.ceil(p * len(values)) - 1)] if values else 0


if len(sys.argv) > 3 and sys.argv[3] == "age":
    _, raw_path, output_path, _, rtt, loss, client_end, client_path = sys.argv
    client_end = float(client_end)
    client_rows = read(client_path)
    if not client_rows or int(float(client_rows[-1]["connected"])) < 1 or int(float(client_rows[-1]["connect_failures"])):
        raise SystemExit("age client did not stay connected or reported connection failures")
    ages = [int(row["state_age_us"]) for row in read(raw_path)
            if float(row["monotonic_s"]) < client_end and float(row["elapsed_s"]) >= 6]
    with open(output_path, "w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["rtt_ms", "loss_percent", "samples", "state_age_p95_us", "state_age_p99_us"])
        writer.writerow([rtt, loss, len(ages), percentile(ages, .95), percentile(ages, .99)])
    print(f"{rtt},{loss},{len(ages)},{percentile(ages,.95)},{percentile(ages,.99)}")
    raise SystemExit(0 if ages else 1)

job, suffix, label, expected, client_end = sys.argv[1:]
expected = int(expected)
client_end = float(client_end)


clients = [read(path) for path in sorted(glob.glob(f"{job}/csv/client-{suffix}-*.csv"))]
servers = [read(path) for path in sorted(glob.glob(f"{job}/csv/server-{suffix}-*.csv"))]
process_rows = read(f"{job}/csv/process-{suffix}.csv")
if not clients or any(not rows for rows in clients) or not servers or any(not rows for rows in servers):
    raise SystemExit("aggregation failed: missing or empty client/server CSV")

client_fields = clients[0][0].keys()
rows = []
for idx in range(min(map(len, clients))):
    row = {key: clients[0][idx][key] for key in client_fields}
    for key in client_fields:
        if key in ("elapsed_s", "monotonic_s", "state_age_p95_us", "state_age_p99_us"):
            continue
        row[key] = str(sum(float(part[idx][key]) for part in clients))
    row["elapsed_s"] = clients[0][idx]["elapsed_s"]
    rows.append(row)
with open(f"{job}/load-{label}.csv", "w", newline="") as stream:
    writer = csv.DictWriter(stream, fieldnames=list(client_fields))
    writer.writeheader()
    writer.writerows(rows)

server_rows = [r for group in servers for r in group]
complete = [max(float(group[i]["monotonic_s"]) for group in clients)
            for i in range(min(map(len, clients)))
            if sum(int(float(group[i]["clients"])) for group in clients) == expected
            and sum(int(float(group[i]["connected"])) for group in clients) == expected]
if not complete:
    raise SystemExit(f"ramp/connection incomplete at measurement start: expected={expected}")
measure_start = min(complete)
prior_connected = [sum(int(float(group[i]["connected"])) for group in clients)
                   for i in range(min(map(len, clients)))
                   if max(float(group[i]["monotonic_s"]) for group in clients) < measure_start]
if prior_connected and max(prior_connected) >= expected:
    raise SystemExit("target connections were already complete before measurement window")
if client_end <= measure_start:
    raise SystemExit("empty monotonic measurement window")
tick_rows = [r for r in server_rows if measure_start <= float(r["monotonic_s"]) < client_end]
tick = [float(r["tick_ns"]) / 1000 for r in tick_rows]
measured_server_rows = [r for r in server_rows if measure_start <= float(r["monotonic_s"]) < client_end]
measure_duration = client_end - measure_start
server_cpu = {}
server_cpu_process = {}
server_rss = {}
for row in process_rows:
    if row["role"].startswith("server") and measure_start <= float(row["monotonic_s"]) < client_end:
        server_cpu.setdefault(row["monotonic_s"], 0.0)
        server_cpu[row["monotonic_s"]] += float(row["cpu_pct_one_core"])
        server_cpu_process.setdefault(row["monotonic_s"], [])
        server_cpu_process[row["monotonic_s"]].append(float(row["cpu_pct_one_core"]))
        server_rss.setdefault(row["monotonic_s"], 0.0)
        server_rss[row["monotonic_s"]] += float(row["rss_kib"])
cpu = list(server_cpu.values())
cpu_process = [statistics.mean(values) for values in server_cpu_process.values()]
connected = sum(float(group[-1]["connected"]) for group in clients)
failed = sum(float(group[-1]["connect_failures"]) for group in clients)
disconnects = sum(float(group[-1]["disconnects"]) for group in clients)
if expected and connected < expected:
    raise SystemExit(f"target connections missed: expected={expected} connected={connected:g}")
if not rows or not server_rows or not process_rows:
    raise SystemExit("aggregation failed: no summary samples")

rss_kib = max(server_rss.values(), default=0)
process_samples = [r for r in process_rows if r["role"].startswith("server") and measure_start <= float(r["monotonic_s"]) < client_end]
by_process = {}
for row in process_samples:
    by_process.setdefault(row["pid"], []).append(row)
drop_sum = sum(int(group[-1]["udp_socket_drops"]) for group in by_process.values())
max_socket_queue = max((int(row["udp_rx_queue_bytes"]) for row in process_samples), default=0)
adapter_by_port = {}
for group in servers:
    for row in group:
        if measure_start <= float(row["monotonic_s"]) < client_end:
            adapter_by_port[row["port"]] = row["adapter_drops"]
adapter_drop_sum = sum(int(value) for value in adapter_by_port.values())
summary = {
    "phase": label,
    "connected": int(connected),
    "connect_failures": int(failed),
    "disconnects": int(disconnects),
    "server_cpu_p50_pct": round(percentile(cpu, .50), 2),
    "server_cpu_p99_pct": round(percentile(cpu, .99), 2),
    "server_cpu_process_mean_p50_pct": round(percentile(cpu_process, .50), 2),
    "server_cpu_process_mean_p99_pct": round(percentile(cpu_process, .99), 2),
    "server_cpu_p50_pct_per_1k": round(percentile(cpu, .50) * 1000 / connected, 2) if connected else 0,
    "server_cpu_p99_pct_per_1k": round(percentile(cpu, .99) * 1000 / connected, 2) if connected else 0,
    "tick_p50_us": round(percentile(tick, .50), 2),
    "tick_p99_us": round(percentile(tick, .99), 2),
    "rx_packets_per_s": round(sum(int(r["rx_packets"]) for r in measured_server_rows) / measure_duration, 2) if measure_duration > 0 else 0,
    "tx_packets_per_s": round(sum(int(r["tx_packets"]) for r in measured_server_rows) / measure_duration, 2) if measure_duration > 0 else 0,
    "rss_mib": round(rss_kib / 1024, 2),
    "rss_kib_per_connection": round(rss_kib / connected, 2) if connected else 0,
    "kernel_udp_socket_drops_sum": drop_sum,
    "max_socket_queue_bytes": max_socket_queue,
    "adapter_drops_sum": adapter_drop_sum,
    "measurement_start_monotonic_s": round(measure_start, 6),
    "measurement_end_monotonic_s": round(client_end, 6),
}
summary_path = f"{job}/summary-{label}.csv"
with open(summary_path, "w", newline="") as stream:
    writer = csv.DictWriter(stream, fieldnames=list(summary))
    writer.writeheader()
    writer.writerow(summary)
print(",".join(map(str, summary.values())))
