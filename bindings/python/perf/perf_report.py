import argparse
import csv
import json
import math
import os
import platform
import re
import subprocess
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

# Go and Rust load this renderer by file path, so its own directory is not on
# sys.path; resolve the sibling perf_metrics module from here.
_PERF_DIR = os.path.dirname(os.path.abspath(__file__))
if _PERF_DIR not in sys.path:
    sys.path.insert(0, _PERF_DIR)

from perf_metrics import resolve_multi_latency_duration  # noqa: E402

METRIC_ORDER = {
    "bandwidth": 0,
    "latency": 1,
    "latency_p95": 2,
    "latency_p99": 3,
    "throughput": 4,
}

REQUIRED_METRICS = ("throughput", "bandwidth", "latency", "latency_p95", "latency_p99")
RESULT_METRICS = ("bandwidth", "latency", "latency_p95", "latency_p99", "throughput")
ECHO_MULTI_PATTERNS = {
    "DEALER_ROUTER",
    "DEALER_ROUTER_SENDSEND",
    "DEALER_ROUTER_REQREP",
    "ROUTER_ROUTER",
    "ROUTER_ROUTER_SENDSEND",
    "ROUTER_ROUTER_REQREP",
    "STREAM",
}

SINGLE_TABLE_HEADER_LINES = (
    "| Size     |       Throughput |    Bandwidth |  Lat.Mean(ms) |   Lat.P95(ms) |   Lat.P99(ms) |",
    "|----------|------------------|--------------|--------------|--------------|--------------|",
)

SINGLE_SOCKET_ROLES = ("sender", "receiver")

MULTI_TABLE_HEADER_LINES = (
    "| Size     |         Throughput |      Bandwidth |  Lat.Mean(ms) |   Lat.P95(ms) |   Lat.P99(ms) |",
    "|----------|--------------------|----------------|---------------|---------------|---------------|",
)


def parse_csv(value):
    return [item.strip() for item in (value or "").split(",") if item.strip()]


def parse_auto_hwm_detail_line(line):
    stripped = (line or "").strip()
    if not stripped.startswith("AUTO_HWM_DETAIL,"):
        return None
    fields = {}
    for item in stripped.split(",")[1:]:
        if "=" not in item:
            continue
        key, value = item.split("=", 1)
        fields[key.strip()] = value.strip()
    return fields or None


def auto_hwm_bytes_to_kb_display(value):
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return "?"
    if parsed <= 0:
        return "0"
    if parsed % 1024 == 0:
        return str(parsed // 1024)
    return f"{parsed / 1024.0:.1f}"


def load_auto_hwm_detail_rows(path):
    if not path:
        return []
    rows = []
    with open(path, "r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            parsed = parse_auto_hwm_detail_line(line)
            if parsed:
                rows.append(parsed)
    return rows


def single_socket_option_lines(rows=(), *, allow_manual_socket_overrides=False):
    yield "## Socket Options"
    yield ""
    if allow_manual_socket_overrides:
        yield "- diagnostic: manual socket overrides allowed"
        yield ""
    yield "| Pattern | Transport | Size(B) | Run | Role | SNDHWM | RCVHWM | Batch |"
    yield "| --- | --- | --- | --- | --- | --- | --- | --- |"
    for row in rows:
        cells = (cell.replace("\\", "\\\\").replace("|", r"\|") for cell in row[:4] + row[5:])
        yield "| " + " | ".join(cells) + " |"


def _read_single_socket_options(path, *, allow_manual_socket_overrides):
    socket_rows = []
    observed = defaultdict(set)
    failures = defaultdict(list)
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        for row in reader:
            if not row or (len(row) == 1 and not row[0].strip()):
                continue
            location = f"{path}:{reader.line_num}"
            if len(row) != 9 or row[4] != "SOCKET_OPTIONS":
                raise ValueError(f"{location}: invalid SOCKET_OPTIONS row")
            pattern, transport, size, run, _, role, sndhwm, rcvhwm, _ = row
            try:
                size_value, run_value, send_hwm, recv_hwm = map(int, (size, run, sndhwm, rcvhwm))
            except ValueError as exc:
                raise ValueError(f"{location}: size, run, SNDHWM and RCVHWM must be integers") from exc
            if run_value < 1 or role not in SINGLE_SOCKET_ROLES:
                raise ValueError(f"{location}: expected a positive run and sender or receiver role")
            key = (pattern, transport, size_value)
            observed[key].add((run_value, role))
            if (send_hwm or recv_hwm) and not allow_manual_socket_overrides:
                failures[key].append(
                    f"run {run_value}, {role}: nonzero HWM (SNDHWM={sndhwm}, RCVHWM={rcvhwm})"
                )
            socket_rows.append(row)
    return socket_rows, observed, failures


def single_auto_hwm_detail_lines(patterns, msg_sizes, rows=None):
    # The existing Python single runner still calls this entry point.
    return single_socket_option_lines()


def multi_auto_hwm_lines(pattern, msg_sizes, rows=None):
    yield "    Auto-HWM detail:"
    yield (
        "      | Size(B) | Component   | Type | UnitBudget(KB) | SNDHWM | "
        "RCVHWM | SNDBUF(KB) | RCVBUF(KB) |"
    )
    yield (
        "      |---------|-------------|------|----------------|--------|--------|"
        "------------|------------|"
    )
    rows = rows or []
    for msg_size in msg_sizes:
        matching = [
            row
            for row in rows
            if row.get("pattern", "") == pattern
            and row.get("msg_size") == str(msg_size)
        ]
        if not matching:
            yield (
                f"      | {msg_size:<7} | unavailable | n/a  | n/a            | "
                "n/a    | n/a    | n/a        | n/a        |"
            )
            continue
        for row in matching:
            yield (
                f"      | {msg_size:<7} | {row.get('component', '?'):<11} | "
                f"{row.get('socket_type', '?'):<4} | n/a            | "
                f"{row.get('sndhwm', '?'):<6} | {row.get('rcvhwm', '?'):<6} | "
                f"{auto_hwm_bytes_to_kb_display(row.get('effective_sndbuf')):<10} | "
                f"{auto_hwm_bytes_to_kb_display(row.get('effective_rcvbuf')):<10} |"
            )


def sort_result_data_lines(lines):
    def sort_key(line):
        parts = line.strip().split(",")
        if len(parts) >= 7 and parts[0] == "RESULT":
            try:
                size = int(parts[4])
            except ValueError:
                size = -1
            return (parts[2], parts[3], size, METRIC_ORDER.get(parts[5], 99), line)
        return (
            parts[2] if len(parts) > 2 else "",
            parts[3] if len(parts) > 3 else "",
            -1,
            99,
            line,
        )

    selected = [
        line.rstrip("\n")
        for line in lines
        if line.startswith("RESULT,")
    ]
    return sorted(selected, key=sort_key)


def median_result_data_lines(lines, suite, runs):
    rows = defaultdict(lambda: defaultdict(list))
    for raw in lines:
        parts = raw.strip().split(",")
        if len(parts) != 7 or parts[0] != "RESULT" or parts[1] != "current":
            continue
        pattern, transport, size, metric, value = parts[2:7]
        if metric not in REQUIRED_METRICS:
            continue
        try:
            size_value = int(size)
            metric_value = _parse_metric_value(value)
        except ValueError:
            continue
        if not isinstance(metric_value, str) and not math.isfinite(metric_value):
            continue
        rows[(pattern, transport, size_value)][metric].append(metric_value)

    metric_order = REQUIRED_METRICS if suite == "single" else RESULT_METRICS
    for pattern, transport, size in sorted(rows):
        samples = rows[(pattern, transport, size)]
        if any(len(samples.get(metric, [])) != runs for metric in REQUIRED_METRICS):
            continue
        for metric in metric_order:
            yield (
                f"RESULT,current,{pattern},{transport},{size},{metric},"
                f"{_fmt_metric(metric, _median(samples[metric]))}"
            )


def _read_metric_case_files(metrics_path, cases_path):
    rows = defaultdict(lambda: defaultdict(list))
    cases = {}
    patterns = []
    pattern_transports = defaultdict(list)
    pattern_sizes = defaultdict(list)

    with open(metrics_path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        for pattern, transport, size, _run, metric, value in reader:
            size = int(size)
            key = (pattern, transport, size)
            if pattern not in patterns:
                patterns.append(pattern)
            if transport not in pattern_transports[pattern]:
                pattern_transports[pattern].append(transport)
            if size not in pattern_sizes[pattern]:
                pattern_sizes[pattern].append(size)
            try:
                rows[key][metric].append(_parse_metric_value(value))
            except ValueError:
                rows[key][metric].append(math.nan)

    _add_case_rows(cases_path, cases, patterns, pattern_transports, pattern_sizes)
    return rows, cases, patterns, pattern_transports, pattern_sizes


def _add_case_rows(cases_path, cases, patterns, pattern_transports, pattern_sizes):
    with open(cases_path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        for pattern, transport, size, status, reason in reader:
            size = int(size)
            cases[(pattern, transport, size)] = (status, reason)
            if pattern not in patterns:
                patterns.append(pattern)
            if transport not in pattern_transports[pattern]:
                pattern_transports[pattern].append(transport)
            if size not in pattern_sizes[pattern]:
                pattern_sizes[pattern].append(size)
    for pattern in pattern_sizes:
        pattern_sizes[pattern].sort()


def _read_single_metrics(metrics_path, cases, runs):
    """Read single metrics with value checks; return (rows, value failures per case).

    A value that is not finite and positive is a failure of that case (the runner
    produced a bad measurement). A metric name outside REQUIRED_METRICS, a duplicate
    (case, run, metric) row, a run outside 1..runs, or a case missing from the case
    file is malformed input.
    """
    rows = defaultdict(lambda: defaultdict(list))
    failures = defaultdict(list)
    seen = set()
    with open(metrics_path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        for row in reader:
            if not row:
                continue
            location = f"{metrics_path}:{reader.line_num}"
            if len(row) != 6:
                raise ValueError(f"{location}: expected 6 fields")
            pattern, transport, size_text, run_text, metric, value = row
            try:
                size = int(size_text)
                run = int(run_text)
            except ValueError as exc:
                raise ValueError(f"{location}: size and run must be integers") from exc
            key = (pattern, transport, size)
            if metric not in REQUIRED_METRICS:
                raise ValueError(f"{location}: unknown metric {metric}")
            if key not in cases:
                raise ValueError(f"{location}: {pattern},{transport},{size} has no case row")
            if not 1 <= run <= runs:
                raise ValueError(f"{location}: run {run} outside 1..{runs}")
            if (key, run, metric) in seen:
                raise ValueError(f"{location}: duplicate {metric} for run {run}")
            seen.add((key, run, metric))
            try:
                number = float(value)
            except ValueError:
                number = math.nan
            if not math.isfinite(number) or number <= 0:
                failures[key].append(f"run {run}: invalid {metric} value {value!r}")
                # Keep the run position; the case already fails on this reason.
                number = math.nan
            rows[key][metric].append(number)
    return rows, failures


def _parse_metric_value(value):
    return value if value.startswith("invalid:") else float(value)


def _median(values):
    for value in values:
        if isinstance(value, str):
            return value
    usable = [value for value in values if not math.isnan(value)]
    if not usable:
        return math.nan
    usable.sort()
    mid = len(usable) // 2
    if len(usable) % 2:
        return usable[mid]
    return (usable[mid - 1] + usable[mid]) / 2.0


def _fmt_rate(value, precision):
    return "N/A" if math.isnan(value) else f"{value / 1000.0:.{precision}f}"


def _fmt_bandwidth(value, precision):
    return "N/A" if math.isnan(value) else f"{value:.{precision}f} MB/s"


def _fmt_latency_ms(value):
    if isinstance(value, str):
        return value
    return "N/A" if math.isnan(value) else f"{value:.3f} ms"


def _fmt_metric(metric, value):
    if isinstance(value, str):
        return value
    precision = 6 if metric.startswith("latency") else 3
    return "N/A" if math.isnan(value) else f"{value:.{precision}f}"


def _write_report(lines, report_path, output_path):
    text = "\n".join(lines) + "\n"
    with open(report_path, "w", encoding="utf-8") as fh:
        fh.write(text)
    if output_path:
        with open(output_path, "w", encoding="utf-8") as fh:
            fh.write(text)
    sys.stdout.write(text)


def _single_direction(pattern):
    return "request/reply" if pattern.endswith("_REQREP") else "one-way"


def _multi_direction(pattern):
    return "echo" if pattern in ECHO_MULTI_PATTERNS else "one-way"


def _rate_unit(pattern, direction_func):
    return "Kops/s" if direction_func(pattern) != "one-way" else "Kmsg/s"


def _metric_value_for_run(rows, key, metric, run_index):
    values = rows[key].get(metric, [])
    if run_index < len(values):
        return values[run_index]
    return math.nan


def _single_case_row(pattern, size, metric_values):
    throughput = f"{_fmt_rate(metric_values['throughput'], 2):>8} {_rate_unit(pattern, _single_direction)}"
    return (
        f"      | {str(size) + 'B':<8} | {throughput:>16} | "
        f"{_fmt_bandwidth(metric_values['bandwidth'], 2):>12} | "
        f"{_fmt_latency_ms(metric_values['latency']):>12} | "
        f"{_fmt_latency_ms(metric_values['latency_p95']):>12} | "
        f"{_fmt_latency_ms(metric_values['latency_p99']):>12} |"
    )


def _multi_case_row(pattern, size, metric_values):
    throughput = f"{_fmt_rate(metric_values['throughput'], 3):>8} {_rate_unit(pattern, _multi_direction)}"
    return (
        f"      | {str(size) + 'B':<8} | {throughput:>16} | "
        f"{metric_values['bandwidth']:10.3f} MB/s | "
        f"{_fmt_latency_ms(metric_values['latency']):>12} | "
        f"{_fmt_latency_ms(metric_values['latency_p95']):>12} | "
        f"{_fmt_latency_ms(metric_values['latency_p99']):>12} |"
    )


def _single_effective_options(args, section):
    hwm = args.hwm or "0"
    buf = args.buf or "-1"
    return [
        f"## Effective Options ({section})",
        f"- lang: {args.lang}",
        "- suite: single",
        f"- runs: {args.runs}",
        f"- duration_seconds: {args.duration}",
        f"- timeout_seconds: {args.timeout_seconds}",
        f"- io_threads: {args.io_threads or '1'}",
        f"- hwm: {hwm}",
        f"- sndhwm: {args.send_hwm or hwm}",
        f"- rcvhwm: {args.recv_hwm or hwm}",
        f"- sndbuf: {args.sndbuf or buf}",
        f"- rcvbuf: {args.rcvbuf or buf}",
        f"- sndtimeo_ms: {args.sndtimeo_ms}",
        f"- rcvtimeo_ms: {args.rcvtimeo_ms}",
        f"- pubsub_rcvtimeo_ms: {args.pubsub_rcvtimeo_ms}",
        f"- batch: {args.batch or '§1.1.3'}",
        f"- warmup_ms: {args.warmup_ms}",
        f"- pin_cpu: {args.pin_cpu or '0'}",
        f"- patterns: {args.patterns}",
        f"- transports: {args.transports}",
        f"- msg_sizes: {args.msg_sizes}",
    ]


def resolve_core_runtime_meta(path) -> tuple[str, str]:
    """Read the build type and source revision for the selected Core runtime."""
    unknown = "unknown"
    try:
        runtime = Path(path).resolve(strict=True)
    except (OSError, RuntimeError):
        return unknown, unknown
    is_directory = runtime.is_dir()
    runtime_dir = runtime if is_directory else runtime.parent
    build_types = {kind.upper(): kind for kind in ("Debug", "Release", "RelWithDebInfo", "MinSizeRel")}
    build_type = unknown
    ancestors = (runtime_dir, *runtime_dir.parents)
    workspace_core = next(
        (directory for directory in ancestors
         if directory.name == "core" and (directory.parent / ".git").exists()),
        None,
    )
    source_dir = workspace_core

    for directory in ancestors:
        manifest = directory / "share" / "zlink" / "core-package-provenance.json"
        if manifest.is_file():
            revision = unknown
            try:
                source = json.loads(manifest.read_text(encoding="utf-8"))["source"]
                recorded = source["revision"]
                if isinstance(recorded, str):
                    revision = recorded.strip() or unknown
                # The package records whether its source tree had local changes.
                if revision != unknown and source.get("dirty") is True:
                    revision = f"{revision}-dirty"
            except (OSError, ValueError, KeyError, TypeError):
                pass

            configurations = set()
            for export_dir in (directory / "lib" / "cmake" / "zlink", directory / "CMake"):
                for targets in export_dir.glob("zlinkTargets-*.cmake"):
                    try:
                        contents = targets.read_text(encoding="utf-8")
                        for config, location in re.findall(
                            r'\bIMPORTED_LOCATION_(\w+) "\$\{_IMPORT_PREFIX\}/([^"]+)"', contents
                        ):
                            installed_runtime = (directory / location).resolve()
                            if is_directory and installed_runtime.suffix in (".a", ".lib"):
                                continue
                            selected = installed_runtime.parent if is_directory else installed_runtime
                            if selected == runtime:
                                configurations.add(config)
                    except (OSError, UnicodeError, RuntimeError):
                        continue
            if len(configurations) == 1:
                config = configurations.pop()
                if config != "NOCONFIG":
                    build_type = build_types.get(config, config)
            elif not configurations and runtime_dir.parent in (directory / "bin", directory / "lib"):
                build_type = build_types.get(runtime_dir.name.upper(), unknown)
            return build_type, revision

        cache = directory / "CMakeCache.txt"
        if cache.is_file():
            try:
                contents = cache.read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                contents = ""
            values = dict(re.findall(
                r"^(CMAKE_BUILD_TYPE|CMAKE_HOME_DIRECTORY):[^=]+=(.*)$", contents, re.MULTILINE
            ))
            build_type = values.get("CMAKE_BUILD_TYPE", "").strip() or unknown
            cmake_source = values.get("CMAKE_HOME_DIRECTORY", "").strip()
            if cmake_source and Path(cmake_source).is_dir():
                source_dir = Path(cmake_source)
            break
        if directory == workspace_core:
            break

    if source_dir is None:
        return build_type, unknown

    git = ["git", "--no-optional-locks", "-C", str(source_dir)]
    try:
        repo = subprocess.check_output(
            [*git, "rev-parse", "--show-toplevel"], text=True, stderr=subprocess.DEVNULL,
        ).strip()
        git = ["git", "--no-optional-locks", "-C", repo]
        revision = subprocess.check_output(
            [*git, "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL,
        ).strip()
        dirty = subprocess.check_output(
            [*git, "status", "--porcelain", "--", "core"], text=True, stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return build_type, unknown
    revision = f"{revision}-dirty" if revision and dirty else revision
    return build_type, revision or unknown


def render_single_report(args):
    # Single reads the plan from the case file only; metrics are read once below.
    cases, patterns = {}, []
    pattern_transports, pattern_sizes = defaultdict(list), defaultdict(list)
    _add_case_rows(args.cases, cases, patterns, pattern_transports, pattern_sizes)
    if not cases:
        raise ValueError(f"{args.cases}: empty case input")
    cases = {key: (status.strip().lower(), reason) for key, (status, reason) in cases.items()}
    runs = int(args.runs)
    if runs < 1:
        raise ValueError("--runs must be positive")
    socket_rows, observed_sockets, socket_failures = _read_single_socket_options(
        args.socket_options,
        allow_manual_socket_overrides=args.allow_manual_socket_overrides,
    )
    rows, value_failures = _read_single_metrics(args.metrics, cases, runs)
    for key, reasons in value_failures.items():
        socket_failures.setdefault(key, []).extend(reasons)
    expected = 0
    actual = 0
    lines = []
    result_lines = []
    failures = {}

    if str(args.core_runtime).strip().lower() in ("", "unknown"):
        raise ValueError("--core-runtime must name the Core runtime file or directory")
    build_type, core_revision = resolve_core_runtime_meta(args.core_runtime)
    lines.extend(
        [
            f"META,os,{platform.system()} {platform.release()}",
            f"META,cpu,{_cpu_name()}",
            f"META,cores,{os.cpu_count() or 0}",
            f"META,build,{build_type}",
            f"META,commit,{_git_commit()}",
            f"META,core_source,{os.environ.get('PERF_CORE_SOURCE', 'unknown')}",
            f"META,core_version,{os.environ.get('PERF_CORE_VERSION', 'unknown')}",
            f"META,core_revision,{core_revision}",
            f"META,core_runtime,{args.core_runtime}",
            f"META,timestamp,{datetime.now().astimezone().isoformat(timespec='seconds')}",
            f"META,runs,{runs}",
            "",
        ]
    )
    lines.extend(_single_effective_options(args, "start"))
    for pattern_index, pattern in enumerate(patterns):
        if pattern_index:
            lines.extend(["===============================================================================", ""])
        lines.append(f"## PATTERN: {pattern} ({_single_direction(pattern)})")
        lines.append(f"  > Benchmarking current for {pattern}...")
        for transport in pattern_transports[pattern]:
            lines.append(f"    Testing {transport}:")
            if runs > 1:
                for run_index in range(runs):
                    lines.append(f"      run {run_index + 1}/{runs}:")
                    for header in SINGLE_TABLE_HEADER_LINES:
                        lines.append(f"        {header}")
                    for size in pattern_sizes[pattern]:
                        key = (pattern, transport, size)
                        status, _reason = cases.get(key, ("fail", "missing_case_status"))
                        if status == "unsupported":
                            lines.append(
                                f"        | {size}B | UNSUPPORTED | UNSUPPORTED | "
                                "UNSUPPORTED | UNSUPPORTED | UNSUPPORTED |"
                            )
                            continue
                        if status == "skip":
                            lines.append(f"        | {size}B | SKIP | SKIP | SKIP | SKIP | SKIP |")
                            continue
                        metric_values = {
                            metric: _metric_value_for_run(rows, key, metric, run_index)
                            for metric in REQUIRED_METRICS
                        }
                        if any(math.isnan(value) for value in metric_values.values()):
                            lines.append(f"        | {size}B | FAIL | FAIL | FAIL | FAIL | FAIL |")
                        else:
                            lines.append(_single_case_row(pattern, size, metric_values))
                lines.append("      median:")
            for header in SINGLE_TABLE_HEADER_LINES:
                lines.append(f"      {header}")
            for size in pattern_sizes[pattern]:
                key = (pattern, transport, size)
                status, reason = cases.get(key, ("fail", "missing_case_status"))
                failure_reasons = socket_failures.pop(key, [])
                if status == "unsupported" and not failure_reasons:
                    lines.append(
                        f"      | {size}B | UNSUPPORTED | UNSUPPORTED | "
                        "UNSUPPORTED | UNSUPPORTED | UNSUPPORTED |"
                    )
                    continue
                if status == "skip" and not failure_reasons:
                    lines.append(f"      | {size}B | SKIP | SKIP | SKIP | SKIP | SKIP |")
                    continue
                expected += len(REQUIRED_METRICS)
                if all(len(rows[key].get(metric, [])) == runs for metric in REQUIRED_METRICS):
                    observed = observed_sockets.get(key, ())
                    missing = [
                        f"run {run}, {role}"
                        for run in range(1, runs + 1)
                        for role in SINGLE_SOCKET_ROLES
                        if (run, role) not in observed
                    ]
                    if missing:
                        failure_reasons.append("missing SOCKET_OPTIONS for " + "; ".join(missing))
                else:
                    failure_reasons.append(reason or "missing_result_lines")
                complete_case = not failure_reasons
                if complete_case:
                    actual += len(REQUIRED_METRICS)
                    metric_values = {
                        metric: _median(rows[key].get(metric, [])) for metric in REQUIRED_METRICS
                    }
                    lines.append(_single_case_row(pattern, size, metric_values))
                    for metric in REQUIRED_METRICS:
                        result_lines.append(
                            f"RESULT,current,{pattern},{transport},{size},{metric},{_fmt_metric(metric, metric_values[metric])}"
                        )
                else:
                    lines.append(f"      | {size}B | FAIL | FAIL | FAIL | FAIL | FAIL |")
                    failures[key] = failure_reasons
            lines.append(f"    Testing {transport}: Done")
        lines.append("")

    # A socket-only combination can still have a policy violation.
    expected += len(socket_failures) * len(REQUIRED_METRICS)
    failures.update(socket_failures)
    if failures:
        lines.extend(["## Failures"])
        for (pattern, transport, size), reasons in failures.items():
            lines.append(f"- {pattern} current {transport} {size}B: " + "; ".join(reasons))
        lines.append("")
    lines.extend(single_socket_option_lines(
        socket_rows, allow_manual_socket_overrides=args.allow_manual_socket_overrides
    ))
    lines.append("")
    lines.extend(_single_effective_options(args, "result"))
    lines.append("")
    if result_lines:
        lines.append("## Result Data")
        lines.extend(result_lines)
    # A run passes only when every expected case completed and at least one case was
    # measured (all-skip or all-unsupported is a failure), doc/perf/PERF_POLICY.md smoke rule.
    complete = expected == actual and actual > 0
    status = "complete" if complete else "partial"
    lines.extend(["", "## Completion"])
    lines.append(f"- status: {status}")
    lines.append(f"- expected_result_lines: {expected}")
    lines.append(f"- actual_result_lines: {actual}")
    if actual == 0:
        lines.append("- reason: no measured case")
    lines.extend(["", f"Saved result file: {args.report} (status={status})"])
    _write_report(lines, args.report, args.output)
    return 0 if complete else 1


def _cpu_name():
    try:
        with open("/proc/cpuinfo", encoding="utf-8", errors="ignore") as fh:
            for line in fh:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def _git_commit():
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except Exception:
        return "unknown"


def _multi_effective_options(args, section, latency_duration):
    default_clients = os.environ.get("PERF_MULTI_DEFAULT_CLIENTS") or os.environ.get(
        "PERF_DEFAULT_CLIENTS", "100"
    )
    default_stream_clients = os.environ.get("PERF_MULTI_DEFAULT_STREAM_CLIENTS") or os.environ.get(
        "PERF_STREAM_DEFAULT_CLIENTS", "100"
    )
    service_clients = os.environ.get("PERF_SERVICE_CLIENTS") or "auto"
    monitor_hwm_bytes = (
        os.environ.get("PERF_MULTI_MONITOR_HWM_BYTES")
        or os.environ.get("PERF_MONITOR_HWM_BYTES")
        or "4096000"
    )
    selected_patterns = [
        item.strip()
        for item in (args.patterns or "").split(",")
        if item.strip()
    ]
    selected_transports = [
        item.strip() for item in (args.transports or "").split(",") if item.strip()
    ]
    routed_echo_per_socket_payload = (
        "tcp"
        if any(
            pattern in ("DEALER_ROUTER_SENDSEND", "ROUTER_ROUTER_SENDSEND")
            for pattern in selected_patterns
        )
        and "tcp" in selected_transports
        else "none"
    )
    default_io_threads_value = os.environ.get("PERF_MULTI_DEFAULT_IO_THREADS") or os.environ.get(
        "PERF_DEFAULT_IO_THREADS"
    )
    if default_io_threads_value:
        default_io_threads = f"{default_io_threads_value} (default)"
    else:
        default_io_threads = "4 (python default)" if args.lang == "python" else "4 (default)"
    lines = [
        f"## Effective Options ({section})",
        f"- lang: {args.lang}",
        "- suite: multi",
        f"- runs: {args.runs}",
        f"- patterns: {args.patterns}",
        f"- transports: {args.transports}",
        f"- msg_sizes: {args.msg_sizes}",
        f"- routed_echo_per_socket_payload: {routed_echo_per_socket_payload}",
        f"- duration_seconds: {args.duration}",
        f"- latency_duration_seconds: {latency_duration}",
        f"- clients: {args.clients}",
        f"- default_clients: {default_clients}",
        f"- default_stream_clients: {default_stream_clients}",
        f"- service_clients: {service_clients}",
        f"- server_io_threads: {args.server_io_threads or args.common_io_threads or default_io_threads}",
        f"- client_io_threads: {args.client_io_threads or args.common_io_threads or default_io_threads}",
        f"- hwm: {args.hwm or 'auto-hwm'}",
        f"- sndhwm: {args.send_hwm or args.hwm or 'auto-hwm'}",
        f"- rcvhwm: {args.recv_hwm or args.hwm or 'auto-hwm'}",
        "- sndbuf: -1",
        "- rcvbuf: -1",
        "- ctx_auto_hwm_enable: 1",
        "- ctx_auto_hwm_profile: balanced",
        f"- sndtimeo_ms: {args.sndtimeo_ms}",
        f"- rcvtimeo_ms: {args.rcvtimeo_ms}",
        f"- connect_concurrency: {args.connect_concurrency}",
        "- connect_ready_timeout_ms: 10000",
        f"- monitor_hwm_bytes: {monitor_hwm_bytes}",
        "- server_ready_timeout_ms: 10000",
        "- server_shutdown_timeout_ms: 5000",
        "- server_bind_port: 0",
        f"- transport_transition_ms: {args.transport_transition_ms}",
        f"- pattern_transition_ms: {args.pattern_transition_ms}",
        "- lat_timeout_ms: 5000",
        "- stream_non_tcp_clients_max: 10000",
        "- disable_resource_metrics: 0",
        "- timeout_seconds: auto",
    ]
    if section == "result":
        lines.append("")
    return lines


def render_multi_report(args):
    try:
        latency_duration = resolve_multi_latency_duration(args.duration)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc

    rows, cases, patterns, pattern_transports, pattern_sizes = _read_metric_case_files(
        args.metrics, args.cases
    )
    runs = int(args.runs)
    expected = 0
    actual = 0
    lines = []
    result_lines = []
    failures = []
    skips = []
    auto_hwm_rows = load_auto_hwm_detail_rows(args.auto_hwm_raw)

    try:
        load_avg = " ".join(f"{value:.2f}" for value in os.getloadavg())
    except OSError:
        load_avg = "unknown"
    lines.extend(
        [
            f"META,os,{platform.system()} {platform.release()}",
            f"META,cpu,{_cpu_name()}",
            f"META,cores,{os.cpu_count() or 0}",
            "META,build,Release",
            f"META,commit,{_git_commit()}",
            f"META,timestamp,{datetime.now().astimezone().isoformat(timespec='seconds')}",
            f"META,load_avg,{load_avg}",
            f"META,runs,{runs}",
            f"META,clients,{args.clients}",
            "",
        ]
    )
    lines.extend(_multi_effective_options(args, "start", latency_duration))

    for pattern_index, pattern in enumerate(patterns):
        if pattern_index:
            lines.extend(["===============================================================================", ""])
        lines.append(f"## PATTERN: {pattern} ({_multi_direction(pattern)})")
        lines.append(f"  > Benchmarking current for {pattern}...")
        for transport in pattern_transports[pattern]:
            lines.append(f"    Testing {transport}:")
            if runs > 1:
                for run_index in range(runs):
                    lines.append(f"      run {run_index + 1}/{runs}:")
                    for header in MULTI_TABLE_HEADER_LINES:
                        lines.append(f"        {header}")
                    for size in pattern_sizes[pattern]:
                        key = (pattern, transport, size)
                        status, _reason = cases.get(key, ("fail", "missing_case_status"))
                        if status == "unsupported":
                            lines.append(
                                f"        | {size}B | UNSUPPORTED | UNSUPPORTED | "
                                "UNSUPPORTED | UNSUPPORTED | UNSUPPORTED |"
                            )
                            continue
                        if status == "skip":
                            lines.append(f"        | {size}B | FAIL | FAIL | FAIL | FAIL | FAIL |")
                            continue
                        metric_values = {
                            metric: _metric_value_for_run(rows, key, metric, run_index)
                            for metric in REQUIRED_METRICS
                        }
                        if any(math.isnan(value) for value in metric_values.values()):
                            lines.append(f"        | {size}B | FAIL | FAIL | FAIL | FAIL | FAIL |")
                        else:
                            lines.append(_multi_case_row(pattern, size, metric_values))
                lines.append("      median:")
            for header in MULTI_TABLE_HEADER_LINES:
                lines.append(f"      {header}")
            for size in pattern_sizes[pattern]:
                key = (pattern, transport, size)
                lines.append(f"    Testing {transport} | {size}B:")
                status, reason = cases.get(key, ("fail", "missing_case_status"))
                if status == "unsupported":
                    lines.append(
                        f"      | {size}B | UNSUPPORTED | UNSUPPORTED | "
                        "UNSUPPORTED | UNSUPPORTED | UNSUPPORTED |"
                    )
                    continue
                if status == "skip":
                    lines.append(f"      | {size}B | FAIL | FAIL | FAIL | FAIL | FAIL |")
                    skips.append(f"{pattern} {transport} {size}B: {reason or 'skip'}")
                    continue
                expected += len(REQUIRED_METRICS)
                metric_values = {
                    metric: _median(rows[key].get(metric, [])) for metric in REQUIRED_METRICS
                }
                complete_case = all(
                    len(rows[key].get(metric, [])) == runs for metric in REQUIRED_METRICS
                )
                if complete_case:
                    actual += len(REQUIRED_METRICS)
                    lines.append(_multi_case_row(pattern, size, metric_values))
                    for metric in RESULT_METRICS:
                        result_lines.append(
                            f"RESULT,current,{pattern},{transport},{size},{metric},{_fmt_metric(metric, metric_values[metric])}"
                        )
                else:
                    lines.append(f"      | {size}B | FAIL | FAIL | FAIL | FAIL | FAIL |")
                    failures.append(
                        f"{pattern} current {transport} {size}B: {reason or 'missing_result_lines'}"
                    )
            lines.append(f"    Testing {transport}: Done")
            lines.extend(multi_auto_hwm_lines(pattern, pattern_sizes[pattern], auto_hwm_rows))
        lines.append("")

    lines.extend(_multi_effective_options(args, "result", latency_duration))
    if result_lines:
        lines.append("## Result Data")
        lines.extend(result_lines)
    lines.extend(["", "## Completion"])
    lines.append(f"- success: {actual // len(REQUIRED_METRICS)}")
    lines.append(f"- unsupported: {sum(1 for status, _reason in cases.values() if status == 'unsupported')}")
    lines.append(f"- skip: {sum(1 for status, _reason in cases.values() if status == 'skip')}")
    lines.append(f"- fail: {len(failures)}")
    lines.append(f"- status: {'complete' if expected == actual else 'partial'}")
    lines.append(f"- expected_result_lines: {expected}")
    lines.append(f"- actual_result_lines: {actual}")
    if skips:
        lines.extend(["", "## Skips"])
        lines.extend(f"- {skip}" for skip in skips)
    if failures:
        lines.extend(["", "## Failures"])
        lines.extend(f"- {failure}" for failure in failures)
    status = "complete" if expected == actual else "partial"
    lines.extend(["", f"Saved result file: {args.report} (status={status})"])
    _write_report(lines, args.report, args.output)
    return 0 if expected == actual else 1


def render_skips(args):
    lines = ["## Skips"]
    with open(args.cases, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        for pattern, transport, size, status, reason in reader:
            if status == "skip":
                lines.append(f"- {pattern} {transport} {size}B: {reason}")
    text = "\n".join(lines) + "\n"
    if args.output:
        with open(args.output, "w", encoding="utf-8") as fh:
            fh.write(text)
    sys.stdout.write(text)
    return 0


def _read_result_rows_from_logs(tmp_dir):
    rows = defaultdict(lambda: defaultdict(list))
    natural_key = lambda value: [
        int(part) if part.isdigit() else part
        for part in re.split(r"(\d+)", value)
    ]
    for entry in sorted(os.listdir(tmp_dir), key=natural_key):
        if entry == "result_data.log" or not entry.endswith(".log"):
            continue
        path = os.path.join(tmp_dir, entry)
        with open(path, "r", encoding="utf-8", errors="replace") as fh:
            for raw in fh:
                parts = raw.strip().split(",")
                if len(parts) != 7 or parts[0] != "RESULT" or parts[1] != "current":
                    continue
                pattern, transport, size, metric, value = (
                    parts[2],
                    parts[3],
                    parts[4],
                    parts[5],
                    parts[6],
                )
                if metric not in REQUIRED_METRICS:
                    continue
                try:
                    rows[(pattern, transport, int(size))][metric].append(_parse_metric_value(value))
                except ValueError:
                    continue
    return rows


def progress_case_row(args):
    metrics = {}
    with open(args.case_log, "r", encoding="utf-8", errors="replace") as fh:
        for raw in fh:
            parts = raw.strip().split(",")
            if len(parts) != 7 or parts[0] != "RESULT" or parts[1] != "current":
                continue
            if parts[2] != args.pattern or parts[4] != args.size:
                continue
            metrics[parts[5]] = parts[6]

    fail_width = 16
    if args.suite == "single":
        missing_line = (
            f"      | {args.size + 'B':<8} | {'FAIL':>{fail_width}} | "
            f"{'FAIL':>12} | {'FAIL':>12} | {'FAIL':>12} | {'FAIL':>12} |"
        )
    else:
        missing_line = (
            f"      | {args.size + 'B':<8} | {'FAIL':>{fail_width}} | "
            f"{'FAIL':>12} | {'FAIL':>12} | {'FAIL':>12} | {'FAIL':>12} |"
        )
    if not all(metric in metrics for metric in REQUIRED_METRICS):
        print(missing_line)
        return 0

    values = {metric: _parse_metric_value(metrics[metric]) for metric in REQUIRED_METRICS}
    size = int(args.size)
    if args.suite == "single":
        print(_single_case_row(args.pattern, size, values))
    else:
        print(_multi_case_row(args.pattern, size, values))
    return 0


def status_row(args):
    status = args.status.upper()
    print(
        f"      | {args.size + 'B':<8} | {status:>16} | {status:>12} | "
        f"{status:>12} | {status:>12} | {status:>12} |"
    )
    return 0


def render_log_tables(args):
    rows = _read_result_rows_from_logs(args.tmp_dir)
    runs = int(args.runs)
    auto_hwm_rows = load_auto_hwm_detail_rows(args.auto_hwm_raw)
    by_pattern = defaultdict(list)
    for key, metric_values in rows.items():
        values = {}
        for metric in REQUIRED_METRICS:
            samples = metric_values.get(metric)
            if not samples:
                break
            values[metric] = _median(samples)
        if len(values) != len(REQUIRED_METRICS):
            continue
        pattern, transport, size = key
        by_pattern[pattern].append((transport, size, metric_values, values))

    table_headers = SINGLE_TABLE_HEADER_LINES if args.suite == "single" else MULTI_TABLE_HEADER_LINES
    case_row = _single_case_row if args.suite == "single" else _multi_case_row
    direction = _single_direction if args.suite == "single" else _multi_direction
    lines = []
    for pattern_index, pattern in enumerate(sorted(by_pattern)):
        if pattern_index:
            lines.extend(["", "===============================================================================", ""])
        lines.append(f"## PATTERN: {pattern} ({direction(pattern)})")
        lines.append(f"  > Benchmarking current for {pattern}...")
        transports = defaultdict(list)
        for transport, size, metric_values, values in by_pattern[pattern]:
            transports[transport].append((size, metric_values, values))
        for transport in sorted(transports):
            lines.append(f"    Testing {transport}:")
            if runs > 1:
                for run_index in range(runs):
                    lines.append(f"      run {run_index + 1}/{runs}:")
                    for header in table_headers:
                        lines.append(f"        {header}")
                    for size, metric_values, _median_values in sorted(transports[transport]):
                        run_values = {
                            metric: (
                                metric_values[metric][run_index]
                                if run_index < len(metric_values.get(metric, []))
                                else math.nan
                            )
                            for metric in REQUIRED_METRICS
                        }
                        if any(math.isnan(value) for value in run_values.values()):
                            continue
                        lines.append(f"  {case_row(pattern, size, run_values)}")
                lines.append("      median:")
            indent = "        " if runs > 1 else "      "
            for header in table_headers:
                lines.append(f"{indent}{header}")
            sizes = []
            for size, _metric_values, values in sorted(transports[transport]):
                if args.suite == "multi":
                    lines.append(f"    Testing {transport} | {size}B:")
                row = case_row(pattern, size, values)
                lines.append(f"  {row}" if runs > 1 else row)
                sizes.append(size)
            lines.append(f"    Testing {transport}: Done")
            if args.suite == "multi":
                lines.extend(multi_auto_hwm_lines(pattern, sizes, auto_hwm_rows))
        lines.append("")

    sys.stdout.write("\n".join(lines))
    if lines:
        sys.stdout.write("\n")
    return 0


def add_common_report_args(parser):
    parser.add_argument("--metrics", required=True)
    parser.add_argument("--cases", required=True)
    parser.add_argument("--report", required=True)
    parser.add_argument("--patterns", required=True)
    parser.add_argument("--transports", required=True)
    parser.add_argument("--msg-sizes", required=True)
    parser.add_argument("--runs", required=True)
    parser.add_argument("--duration", required=True)
    parser.add_argument("--results-tag", default="")
    parser.add_argument("--output", default="")
    parser.add_argument("--pin-cpu", default="")
    parser.add_argument("--hwm", default="")
    parser.add_argument("--send-hwm", default="")
    parser.add_argument("--recv-hwm", default="")
    parser.add_argument("--sndtimeo-ms", required=True)
    parser.add_argument("--rcvtimeo-ms", required=True)
    parser.add_argument("--elapsed-seconds", default="")
    parser.add_argument("--lang", required=True)
    parser.add_argument("--fail-fast", default="0")


def _add_single_socket_options_args(parser):
    parser.add_argument(
        "--socket-options",
        required=True,
        help="CSV rows as pattern,transport,msg_size,run,SOCKET_OPTIONS,role,sndhwm,rcvhwm,batch",
    )
    parser.add_argument(
        "--allow-manual-socket-overrides",
        action="store_true",
        help="Allow nonzero HWM and mark the output as diagnostic",
    )


def main(argv=None):
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)

    single_sockets = subparsers.add_parser("single-socket-options")
    _add_single_socket_options_args(single_sockets)

    # The existing Go single runner still invokes this command.
    legacy_single = subparsers.add_parser("single-auto-hwm")
    legacy_single.add_argument("--patterns", required=True)
    legacy_single.add_argument("--msg-sizes", required=True)
    legacy_single.add_argument("--raw-results", default="")

    multi = subparsers.add_parser("multi-auto-hwm")
    multi.add_argument("--pattern", required=True)
    multi.add_argument("--msg-sizes", required=True)

    sort_data = subparsers.add_parser("sort-result-data")
    sort_data.add_argument("path")

    median_data = subparsers.add_parser("median-result-data")
    median_data.add_argument("path")
    median_data.add_argument("--suite", choices=("single", "multi"), required=True)
    median_data.add_argument("--runs", type=int, required=True)

    skips = subparsers.add_parser("render-skips")
    skips.add_argument("--cases", required=True)
    skips.add_argument("--output", default="")

    progress = subparsers.add_parser("progress-case-row")
    progress.add_argument("--suite", choices=("single", "multi"), required=True)
    progress.add_argument("--pattern", required=True)
    progress.add_argument("--size", required=True)
    progress.add_argument("--case-log", required=True)

    status = subparsers.add_parser("status-row")
    status.add_argument("--suite", choices=("single", "multi"), required=True)
    status.add_argument("--size", required=True)
    status.add_argument("--status", choices=("unsupported", "skip", "fail"), required=True)

    log_tables = subparsers.add_parser("render-log-tables")
    log_tables.add_argument("--suite", choices=("single", "multi"), required=True)
    log_tables.add_argument("--tmp-dir", required=True)
    log_tables.add_argument("--auto-hwm-raw", default="")
    log_tables.add_argument("--runs", type=int, required=True)

    render_single = subparsers.add_parser("render-single")
    add_common_report_args(render_single)
    render_single.add_argument("--io-threads", default="")
    render_single.add_argument("--batch", default="")
    render_single.add_argument("--buf", default="")
    render_single.add_argument("--sndbuf", default="")
    render_single.add_argument("--rcvbuf", default="")
    render_single.add_argument("--warmup-ms", type=int, required=True)
    # The runner computes the case timeout from the policy formula; the renderer only shows it.
    render_single.add_argument("--timeout-seconds", type=int, required=True)
    render_single.add_argument(
        "--core-runtime", required=True, help="linked Core library or its directory"
    )
    render_single.add_argument("--pubsub-rcvtimeo-ms", type=int, required=True)
    _add_single_socket_options_args(render_single)

    render_multi = subparsers.add_parser("render-multi")
    add_common_report_args(render_multi)
    render_multi.add_argument("--auto-hwm-raw", default="")
    render_multi.add_argument("--clients", required=True)
    render_multi.add_argument("--common-io-threads", default="")
    render_multi.add_argument("--server-io-threads", default="")
    render_multi.add_argument("--client-io-threads", default="")
    render_multi.add_argument("--run-cooldown-ms", default="")
    render_multi.add_argument("--transport-transition-ms", required=True)
    render_multi.add_argument("--pattern-transition-ms", required=True)
    render_multi.add_argument("--connect-concurrency", default="128 (default)")

    args = parser.parse_args(argv)
    if args.command == "single-auto-hwm":
        print("\n".join(single_auto_hwm_detail_lines(args.patterns, args.msg_sizes)))
        return
    if args.command == "single-socket-options":
        try:
            socket_rows, _, failures = _read_single_socket_options(
                args.socket_options,
                allow_manual_socket_overrides=args.allow_manual_socket_overrides,
            )
            if not socket_rows:
                raise ValueError(f"{args.socket_options}: empty SOCKET_OPTIONS input")
            if failures:
                (pattern, transport, size), reasons = next(iter(failures.items()))
                raise ValueError(f"{args.socket_options}: {pattern},{transport},{size}, {reasons[0]}")
            lines = "\n".join(single_socket_option_lines(
                socket_rows,
                allow_manual_socket_overrides=args.allow_manual_socket_overrides,
            ))
        except (ValueError, OSError, csv.Error) as exc:
            parser.error(str(exc))
        print(lines)
        return
    if args.command == "multi-auto-hwm":
        for line in multi_auto_hwm_lines(args.pattern, parse_csv(args.msg_sizes)):
            print(line)
        return
    if args.command == "sort-result-data":
        with open(args.path, "r", encoding="utf-8", errors="replace") as fh:
            for line in sort_result_data_lines(fh):
                print(line)
        return
    if args.command == "median-result-data":
        with open(args.path, "r", encoding="utf-8", errors="replace") as fh:
            for line in median_result_data_lines(fh, args.suite, args.runs):
                print(line)
        return
    if args.command == "render-skips":
        raise SystemExit(render_skips(args))
    if args.command == "progress-case-row":
        raise SystemExit(progress_case_row(args))
    if args.command == "status-row":
        raise SystemExit(status_row(args))
    if args.command == "render-log-tables":
        raise SystemExit(render_log_tables(args))
    if args.command == "render-single":
        try:
            raise SystemExit(render_single_report(args))
        except (ValueError, OSError, csv.Error) as exc:
            parser.error(str(exc))
    if args.command == "render-multi":
        raise SystemExit(render_multi_report(args))


if __name__ == "__main__":
    main(sys.argv[1:])
