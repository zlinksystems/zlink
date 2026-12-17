"""Default message sizes shared by the single and multi comparison runners."""

DEFAULT_MSG_SIZES = (64, 256, 1024, 4096, 16384, 65536)


RESULT_METRICS = ("throughput", "bandwidth", "latency", "latency_p95", "latency_p99")


def display_pattern(pattern):
    return pattern.removeprefix("MULTI_")


def print_transport_header(transport):
    print(f"\n    Testing {transport}:")
    print("    | Size | Throughput | Bandwidth | Lat.Mean(ms) | Lat.P95(ms) | Lat.P99(ms) | lib |")
    print("    |------|------------|-----------|--------------|-------------|-------------|-----|")


def print_cell(pattern, transport, size, lib, data):
    pattern = display_pattern(pattern)
    metrics = [data.get(f"{transport}|{size}|{metric}") for metric in RESULT_METRICS]
    for metric, value in zip(RESULT_METRICS, metrics):
        if value is not None:
            precision = 6 if metric.startswith("latency") else 3
            value_text = value if isinstance(value, str) else f"{value:.{precision}f}"
            print(f"RESULT,{lib},{pattern},{transport},{size},{metric},{value_text}")

    if any(value is None for value in metrics):
        columns = ["FAIL"] * len(RESULT_METRICS)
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
    failed_cells = len({tuple(failure[:4]) for failure in failures})
    print("\n## Completion")
    print(f"- success: {total - failed_cells}")
    print("- unsupported: 0")
    print("- skip: 0")
    print(f"- fail: {failed_cells}")
    print(f"- status: {'fail' if failed_cells else 'success'}")
    print(f"- expected_result_lines: {total * len(RESULT_METRICS)}")
    print(f"- actual_result_lines: {result_lines}")
