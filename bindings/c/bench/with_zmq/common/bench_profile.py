"""Default message sizes shared by the single and multi comparison runners."""

import os

DEFAULT_MSG_SIZES = (64, 256, 1024, 4096, 16384, 65536)


RESULT_METRICS = ("throughput", "bandwidth", "latency", "latency_p95", "latency_p99")


def measurement_order(default):
    first = os.environ.get("BENCH_FIRST", default)
    if first not in ("zlink", "libzmq"):
        raise ValueError("BENCH_FIRST must be zlink or libzmq")
    return (first, "zlink" if first == "libzmq" else "libzmq")


def display_pattern(pattern):
    return pattern.removeprefix("MULTI_")


def print_transport_header(transport):
    print(f"\n    Testing {transport}:")
    print("    | Size | Throughput | Bandwidth | Lat.Mean(ms) | Lat.P95(ms) | Lat.P99(ms) | lib |")
    print("    |------|------------|-----------|--------------|-------------|-------------|-----|")


def special_status(line):
    token, _, rest = line.strip().partition(",")
    return token.lower() if rest and token in ("SKIP", "UNSUPPORTED") else ""


def print_cell(pattern, transport, size, lib, data, failures=()):
    status = next((f[4] for f in failures if f[:4] == (pattern, lib, transport, size)), "fail")
    pattern = display_pattern(pattern)
    metrics = [data.get(f"{transport}|{size}|{metric}") for metric in RESULT_METRICS]
    for metric, value in zip(RESULT_METRICS, metrics):
        if value is not None:
            precision = 6 if metric.startswith("latency") else 3
            value_text = value if isinstance(value, str) else f"{value:.{precision}f}"
            print(f"RESULT,{lib},{pattern},{transport},{size},{metric},{value_text}")

    if any(value is None for value in metrics):
        columns = [status.upper() if status in ("unsupported", "skip") else "FAIL"] * len(RESULT_METRICS)
    else:
        throughput, bandwidth, *latency = metrics
        unit = "ops/s" if pattern.endswith(("_SENDSEND", "_REQREP")) or pattern == "STREAM" else "msg/s"
        columns = [
            f"{throughput / 1000:.3f} K{unit}",
            f"{bandwidth:.3f} MB/s",
            *(value if isinstance(value, str) else f"{value:.3f} ms" for value in latency),
        ]
    print("    | " + " | ".join([f"{size}B", *columns, lib]) + " |")
    return sum(value is not None for value in metrics)


def print_completion(total, failures, result_lines):
    outcomes = {}
    for *key, reason in failures:
        status = reason if reason in ("unsupported", "skip") else "fail"
        if outcomes.get(tuple(key)) != "fail":
            outcomes[tuple(key)] = status
    counts = list(outcomes.values())
    expected = (total - counts.count("unsupported") - counts.count("skip")) * len(RESULT_METRICS)
    print("\n## Completion")
    print(f"- success: {total - len(counts)}")
    for name in ("unsupported", "skip", "fail"):
        print(f"- {name}: {counts.count(name)}")
    failed = "fail" in counts or result_lines != expected
    print(f"- status: {'partial' if failed else 'complete'}")
    print(f"- expected_result_lines: {expected}")
    print(f"- actual_result_lines: {result_lines}")
    return failed
