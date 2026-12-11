#!/usr/bin/env python3
"""Summarize run-ws1-fullpath.sh raw lines: per cell (language, command, variant label, connections) the median and
min-max of us/record over the rounds for today and pass5, the pass5/today ratio of the medians, and a checksum check
per side (the measured runs hash the payload frame each side owns: envelope frame vs raw bytes, so the sides differ by design).
Raw line: <lang> <round> <order> <command> <variant> <today|pass5> <connections> <records/s> <us/record> <checksum>"""
import statistics
import sys
from collections import defaultdict

cells = defaultdict(lambda: defaultdict(list))
sums = defaultdict(set)
for line in open(sys.argv[1]):
    f = line.split()
    if len(f) != 10:
        continue
    lang, rnd, order, command, label, side, conns = f[:7]
    rate, us, checksum = float(f[7]), float(f[8]), f[9]
    key = (lang, command, label, int(conns))
    cells[key][side].append((int(rnd), us, rate))
    sums[(key, side)].add(checksum)

print("language command variant connections | today us/rec median [min-max] | pass5 us/rec median [min-max] | pass5/today | rounds | checksum today | checksum pass5")
for key in sorted(cells):
    side = cells[key]
    parts = []
    medians = {}
    for name in ("today", "pass5"):
        values = [us for _, us, _ in side[name]]
        if not values:
            parts.append("n/a")
            continue
        medians[name] = statistics.median(values)
        parts.append(f"{medians[name]:.3f} [{min(values):.3f}-{max(values):.3f}]")
    ratio = f"{medians['pass5'] / medians['today']:.3f}" if len(medians) == 2 else "n/a"
    rounds = f"{len(side['today'])}/{len(side['pass5'])}"
    oks = []
    for name in ("today", "pass5"):
        found = sums.get((key, name), set())
        oks.append("n/a" if not found else "same" if len(found) == 1 else "MISMATCH " + ",".join(sorted(found)))
    print(f"{key[0]} {key[1]} {key[2]} {key[3]} | {parts[0]} | {parts[1]} | {ratio} | {rounds} | {oks[0]} | {oks[1]}")
