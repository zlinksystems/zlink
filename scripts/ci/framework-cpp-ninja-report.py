#!/usr/bin/env python3
"""Summarize a ninja .ninja_log: per-target durations, link totals, cache-hit heuristic (#6699)."""
import statistics
import sys


def main(path: str) -> int:
    rows = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            if line.startswith("#"):
                continue
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 5:
                continue
            start, end, _mtime, output, _hash = parts[:5]
            rows.append((int(end) - int(start), output))
    if not rows:
        print("no ninja log entries")
        return 0
    # ninja logs one line per output edge; a rebuilt target repeats, keep the last entry.
    last = {}
    for duration, output in rows:
        last[output] = duration
    items = sorted(((d, o) for o, d in last.items()), reverse=True)
    objects = [(d, o) for d, o in items if o.endswith(".o")]
    links = [(d, o) for d, o in items if not o.endswith(".o")]
    durations = [d for d, _ in objects]
    fast = [d for d in durations if d < 3000]
    slow = [d for d in durations if d >= 3000]
    print("### Ninja target time (#6699)")
    print(f"targets={len(items)} objects={len(objects)} link_or_other={len(links)}")
    if durations:
        print(f"object median={statistics.median(durations) / 1000:.1f}s "
              f"p90={sorted(durations)[int(len(durations) * 0.9) - 1] / 1000:.1f}s "
              f"sum={sum(durations) / 1000:.0f}s")
    print(f"link_or_other sum={sum(d for d, _ in links) / 1000:.0f}s")
    if fast:
        print(f"objects <3s (likely sccache hit, heuristic) n={len(fast)} avg={sum(fast) / len(fast) / 1000:.2f}s")
    if slow:
        print(f"objects >=3s (likely compiled) n={len(slow)} avg={sum(slow) / len(slow) / 1000:.1f}s "
              f"sum={sum(slow) / 1000:.0f}s")
    print("\n| rank | seconds | target |\n|---:|---:|---|")
    for rank, (duration, output) in enumerate(items[:20], 1):
        print(f"| {rank} | {duration / 1000:.1f} | `{output}` |")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
