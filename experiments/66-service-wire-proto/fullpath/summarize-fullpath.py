#!/usr/bin/env python3
"""Summarize run-ws1-fullpath.sh raw lines: per cell (language, command, variant label, connections) the median and
min-max of us/record over the rounds for today and pass4, the pass4/today ratio of the medians, and a checksum check.
Raw line: <lang> <round> <order> <command> <variant> <today|pass4> <connections> <records/s> <us/record> <checksum>"""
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
    sums[key].add(checksum)

print("language command variant connections | today us/rec median [min-max] | pass4 us/rec median [min-max] | pass4/today | rounds | checksum")
for key in sorted(cells):
    side = cells[key]
    parts = []
    medians = {}
    for name in ("today", "pass4"):
        values = [us for _, us, _ in side[name]]
        if not values:
            parts.append("n/a")
            continue
        medians[name] = statistics.median(values)
        parts.append(f"{medians[name]:.3f} [{min(values):.3f}-{max(values):.3f}]")
    ratio = f"{medians['pass4'] / medians['today']:.3f}" if len(medians) == 2 else "n/a"
    rounds = f"{len(side['today'])}/{len(side['pass4'])}"
    ok = "same" if len(sums[key]) == 1 else "MISMATCH " + ",".join(sorted(sums[key]))
    print(f"{key[0]} {key[1]} {key[2]} {key[3]} | {parts[0]} | {parts[1]} | {ratio} | {rounds} | {ok}")
