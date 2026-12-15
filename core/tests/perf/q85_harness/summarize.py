#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0

import argparse
import csv
import json
import math
from pathlib import Path
from statistics import median


CHANNELS = ("unreliable", "reliable")
PEERS = {"client": "server", "server": "client"}


def percentile(samples, fraction):
    return sorted(samples)[math.ceil(len(samples) * fraction) - 1] if samples else None


def rows(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def summarize_round(directory):
    run = json.loads((directory / "run.json").read_text())
    interval_s = (run["counter_end_us"] - run["counter_start_us"]) / 1_000_000
    if interval_s <= 0:
        raise ValueError(f"{directory}: invalid counter window")
    results = []
    for sender, receiver in PEERS.items():
        attempts = {}
        for row in rows(directory / f"{sender}-attempts.csv"):
            channel = row["channel"]
            total, rejected = int(row["attempts"]), int(row["rejected"])
            expected = run["seconds"] * (run["hz"] if channel == "unreliable" else 1)
            if (row["side"] != sender or channel not in CHANNELS or channel in attempts
                    or total != expected or not 0 <= rejected <= total):
                raise ValueError(f"{directory}: invalid attempt counts {row}")
            attempts[channel] = (total, rejected)
        if set(attempts) != set(CHANNELS):
            raise ValueError(f"{directory}: missing send counts for {sender}")

        latencies = {channel: [] for channel in CHANNELS}
        received = {channel: set() for channel in CHANNELS}
        in_window_arrivals = []
        for row in rows(directory / f"{receiver}-frames.csv"):
            channel = row["channel"]
            seq, sent, recv = map(int, (row["seq"], row["sent_us"], row["recv_us"]))
            if (row["side"] != receiver or channel not in CHANNELS
                    or not 1 <= seq <= attempts[channel][0]
                    or not run["start_us"] <= sent < run["end_us"] or recv < sent
                    or recv >= run["end_us"] + 3_000_000):
                raise ValueError(f"{directory}: invalid received frame {row}")
            received[channel].add(seq)
            latencies[channel].append(recv - sent)
            if channel == "unreliable" and recv < run["end_us"]:
                in_window_arrivals.append(recv)
        in_window_arrivals.sort()
        packets = run["directions"][sender]["packets"]
        drops = run["directions"][sender]["drops"]
        if packets <= 0 or drops < 0:
            raise ValueError(f"{directory}: invalid {sender} netem counts")
        data_rate = sum(total - rejected for total, rejected in attempts.values()) / run["seconds"]
        packet_rate = packets / interval_s
        results.append({
            "system": run["system"], "profile": run["profile"], "round": run["round"],
            "hz": run["hz"], "direction": f"{sender}→{receiver}",
            "m1_p50_us": percentile(latencies["unreliable"], 0.50),
            "m1_p99_us": percentile(latencies["unreliable"], 0.99),
            "m2_gaps": sum(b - a > 200_000 for a, b in zip(in_window_arrivals, in_window_arrivals[1:])),
            "m3_received": len(received["unreliable"]), "m3_attempts": attempts["unreliable"][0],
            "m3_pct": 100 * len(received["unreliable"]) / attempts["unreliable"][0],
            "m4_p99_us": percentile(latencies["reliable"], 0.99),
            "reliable_received": len(received["reliable"]),
            "unreliable_rejected": attempts["unreliable"][1], "reliable_rejected": attempts["reliable"][1],
            "udp_packets": packets, "netem_drops": drops, "counter_seconds": interval_s,
            "udp_pps": packet_rate, "data_submissions_per_sec": data_rate,
            "ack_estimate_pps": packet_rate - data_rate,
        })
    return results


def ms(value):
    return f"{value / 1000:.3f}" if value is not None else "—"


def markdown(results):
    print("| 회차 | 프로필 | 시스템 | Hz | 방향 | M1 p50 / p99 (ms) | M2 | M3 도착률 | M4 p99 (ms) | 신뢰 수신 | 비신뢰·신뢰 거절 | netem drop |")
    print("|--:|---|---|--:|---|---:|--:|---:|---:|--:|---:|--:|")
    for r in results["v3"]:
        print(f"| {r['round']} | {r['profile']} | {r['system']} | {r['hz']} | {r['direction']} "
              f"| {ms(r['m1_p50_us'])} / {ms(r['m1_p99_us'])} | {r['m2_gaps']} "
              f"| {r['m3_pct']:.2f}% ({r['m3_received']}/{r['m3_attempts']}) "
              f"| {ms(r['m4_p99_us'])} | {r['reliable_received']} "
              f"| {r['unreliable_rejected']} · {r['reliable_rejected']} | {r['netem_drops']} |")
    if results["v4"]:
        print("\n| 시스템 | Hz | 송신 방향 | UDP 패킷/초 | 데이터 제출/초 | ACK 추정/초 |")
        print("|---|--:|---|---:|---:|---:|")
        for r in results["v4"]:
            print(f"| {r['system']} | {r['hz']} | {r['direction']} | {r['udp_pps']:.2f} "
                  f"| {r['data_submissions_per_sec']:.2f} | {r['ack_estimate_pps']:.2f} |")

    groups = {}
    for r in results["v3"]:
        key = (r["profile"], r["system"], r["direction"])
        groups.setdefault(key, []).append(r)
    if any(len(group) > 1 for group in groups.values()):
        print("\n| 프로필 | 시스템 | 방향 | 회차 수 | M1 p99 최소 / 중앙 / 최대 (ms) | M2 합계 |")
        print("|---|---|---|--:|---:|--:|")
        for (profile, system, direction), group in groups.items():
            p99 = [r["m1_p99_us"] for r in group if r["m1_p99_us"] is not None]
            distribution = " / ".join(map(ms, (min(p99), median(p99), max(p99)))) if p99 else "—"
            print(f"| {profile} | {system} | {direction} | {len(group)} | {distribution} "
                  f"| {sum(r['m2_gaps'] for r in group)} |")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    results = {"v3": [], "v4": []}
    # timing.csv is the execution order and includes failed rounds. Reading it
    # also makes an interrupted or incomplete run fail instead of disappearing.
    if not (args.directory / "wall-seconds").is_file():
        raise ValueError(f"{args.directory}: matrix did not finish")
    for row in rows(args.directory / "timing.csv"):
        name = row["round_dir"]
        results[name.split("-", 1)[0]].extend(summarize_round(args.directory / name))
    if args.json:
        print(json.dumps(results, indent=2))
    else:
        markdown(results)


if __name__ == "__main__":
    main()
