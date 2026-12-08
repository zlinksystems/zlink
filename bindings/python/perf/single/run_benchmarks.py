import argparse
import math
import os
import statistics
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PERF_DIR = ROOT.parent
REPO_ROOT = PERF_DIR.parents[2]
DEFAULT_PYTHONPATH = PERF_DIR.parent / "src"
if str(PERF_DIR) not in sys.path:
    sys.path.insert(0, str(PERF_DIR))

from perf_metrics import (
    HEADER_SIZE,
    SINGLE_MANUAL_OVERRIDES,
    SINGLE_POLICY_DOC,
    build_report_path,
    parse_result_lines,
    pattern_direction_label,
    pin_current_process_cpu0,
    render_effective_options,
    resolve_single_timeout_seconds,
    status_row_text,
    throughput_unit,
)
from perf_report import REQUIRED_METRICS, SINGLE_TABLE_HEADER_LINES
from perf_runtime import configure_runtime, require_binding_runtime

DEFAULT_PATTERNS = (
    "PAIR",
    "PUBSUB",
    "DEALER_DEALER",
    "DEALER_ROUTER",
    "ROUTER_ROUTER",
    "DEALER_ROUTER_REQREP",
    "ROUTER_ROUTER_REQREP",
)
DEFAULT_MSG_SIZES = "64,256,1024,4096,16384,65536"
POLICY_TRANSPORTS = ("tcp", "tls", "ws", "wss", "inproc", "ipc")
SOCKET_OVERRIDE_ENV = {
    "hwm": "PERF_SINGLE_HWM",
    "send_hwm": "PERF_SINGLE_SNDHWM",
    "recv_hwm": "PERF_SINGLE_RCVHWM",
    "sndbuf": "PERF_SINGLE_SNDBUF",
    "rcvbuf": "PERF_SINGLE_RCVBUF",
}
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1 (PERF_TRANSPORT_TRANSITION_MS).
DEFAULT_TRANSPORT_TRANSITION_MS = 3000
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1 (ws/wss to inproc, as amended by #6755).
SINGLE_WS_TO_INPROC_COOLDOWN_MS = 30_000


@dataclass
class CaseResult:
    status: str
    reason: str = ""
    rows: tuple = ()
    options: tuple = ()

    @property
    def metrics(self):
        return {row["metric"]: float(row["value"]) for row in self.rows}


def _positive_int(value):
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("expected an integer greater than zero")
    return parsed


def _parse_csv(value):
    return list(dict.fromkeys(item.strip() for item in value.split(",") if item.strip()))


def parse_args(argv):
    parser = argparse.ArgumentParser(
        prog="run_benchmarks.sh",
        description="Measure one-thread batches with SNDHWM=RCVHWM=0 by default.",
    )
    parser.add_argument("--pattern", default="ALL")
    parser.add_argument("--duration", type=float, default=os.environ.get("PERF_SINGLE_DURATION_SECONDS") or "5",
                        help=f"active window in seconds. Warmup and duration: {SINGLE_POLICY_DOC} §1.1.3.")
    parser.add_argument("--msg-sizes", default=os.environ.get("PERF_MSG_SIZES") or DEFAULT_MSG_SIZES)
    parser.add_argument("--transports", default=os.environ.get("PERF_TRANSPORTS", ""))
    parser.add_argument("--runs", type=_positive_int, default=1)
    parser.add_argument("--results-dir")
    parser.add_argument("--results-tag")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--smoke", action="store_true", help="check results without saving an official report")
    parser.add_argument("--build-dir", type=Path, default=DEFAULT_PYTHONPATH,
                        help="directory containing the source package with its in-place native extension")
    parser.add_argument("--io-threads", type=_positive_int, default=os.environ.get("PERF_IO_THREADS") or "1")
    parser.add_argument("--batch", type=_positive_int, default=os.environ.get("PERF_SINGLE_BATCH") or None,
                        help=f"diagnostic override (also PERF_SINGLE_BATCH). "
                             f"Defaults: {SINGLE_POLICY_DOC} §1.1.3.")
    parser.add_argument("--pin-cpu", action="store_true", default=os.environ.get("PERF_TASKSET") == "1")
    parser.add_argument("--hwm", type=int, help="debug HWM fallback for both directions (default: 0)")
    parser.add_argument("--send-hwm", type=int, help="debug SNDHWM override")
    parser.add_argument("--recv-hwm", type=int, help="debug RCVHWM override")
    parser.add_argument("--buf", type=int, help="debug send/receive OS buffer fallback (default: -1)")
    parser.add_argument("--sndbuf", type=int, help="debug SNDBUF override")
    parser.add_argument("--rcvbuf", type=int, help="debug RCVBUF override")
    parser.epilog = (
        f"Debug socket overrides require {SINGLE_MANUAL_OVERRIDES}=1. "
        f"PERF_TRANSPORT_TRANSITION_MS: {SINGLE_POLICY_DOC} §7.1."
    )
    args = parser.parse_args(argv)
    if not math.isfinite(args.duration) or args.duration <= 0:
        parser.error("--duration must be finite and > 0")
    try:
        args.msg_sizes = list(dict.fromkeys(int(item) for item in _parse_csv(args.msg_sizes)))
    except ValueError:
        parser.error("--msg-sizes must contain integers")
    if not args.msg_sizes or min(args.msg_sizes) < HEADER_SIZE:
        parser.error(f"--msg-sizes must contain sizes >= {HEADER_SIZE}")
    args.pattern = args.pattern.strip().upper()
    args.patterns = DEFAULT_PATTERNS if args.pattern == "ALL" else _parse_csv(args.pattern)
    if not args.patterns or any(pattern not in DEFAULT_PATTERNS for pattern in args.patterns):
        parser.error(f"unsupported pattern: {args.pattern}")
    if args.transports:
        args.transports = _parse_csv(args.transports.lower())
        if not args.transports:
            parser.error("--transports must not be empty")
    else:
        args.transports = POLICY_TRANSPORTS[:-1] if sys.platform.startswith("win") else POLICY_TRANSPORTS
    if os.environ.get(SINGLE_MANUAL_OVERRIDES) != "1" and any(
        getattr(args, name) is not None for name in (*SOCKET_OVERRIDE_ENV, "buf")
    ):
        parser.error(f"manual socket options require {SINGLE_MANUAL_OVERRIDES}=1")
    if args.sndbuf is None:
        args.sndbuf = args.buf
    if args.rcvbuf is None:
        args.rcvbuf = args.buf
    return args


def _last_line(lines):
    return next((line.strip() for line in reversed(lines) if line.strip()), "")


def _run_pattern(env, timeout, pattern, transport, msg_size, run_id, duration):
    if transport == "ipc" and sys.platform.startswith("win"):
        return CaseResult("SKIP", "windows_ipc_unsupported")
    if transport not in POLICY_TRANSPORTS:
        return CaseResult("UNSUPPORTED")
    cmd = [
        sys.executable, str(ROOT / f"perf_{pattern.lower()}.py"),
        "--transport", transport, "--msg-size", str(msg_size), "--duration", str(duration),
    ]
    try:
        result = subprocess.run(
            cmd,
            cwd=PERF_DIR.parent,
            env={**env, "PERF_RUN_ID": str(run_id)},
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return CaseResult("FAIL", f"timeout after {timeout}s")
    options = ()
    stderr_lines = []
    for line in result.stderr.splitlines():
        if line.startswith("SOCKET_OPTIONS,"):
            options = tuple(line.split(",")[1:])
        else:
            stderr_lines.append(line)
    if env.get("PERF_DEBUG") == "1" and stderr_lines:
        print("\n".join(stderr_lines), file=sys.stderr, flush=True)
    if result.returncode:
        details = _last_line(stderr_lines or result.stdout.splitlines())
        return CaseResult("FAIL", f"rc={result.returncode} {details}".rstrip(), options=options)
    for line in result.stdout.splitlines():
        token = line.partition(",")[0]
        if token in ("SKIP", "UNSUPPORTED"):
            return CaseResult(token, line)
    rows = tuple(parse_result_lines(result.stdout))
    if len(rows) != len(REQUIRED_METRICS) or {row["metric"] for row in rows} != set(REQUIRED_METRICS):
        return CaseResult("FAIL", "rc=0 incomplete RESULT metrics", options=options)
    try:
        if any(
            (row["lib"], row["pattern"], row["transport"], row["size"])
            != ("current", pattern, transport, str(msg_size))
            or not math.isfinite(float(row["value"]))
            for row in rows
        ):
            return CaseResult("FAIL", "rc=0 invalid RESULT metrics", options=options)
    except ValueError:
        return CaseResult("FAIL", "rc=0 invalid RESULT metrics", options=options)
    if len(options) != 3:
        return CaseResult("FAIL", "rc=0 missing socket options", options=())
    return CaseResult("OK", rows=rows, options=options)


def _metric_row(pattern, msg_size, metrics, indent):
    throughput = f"{metrics['throughput'] / 1000.0:7.2f} {throughput_unit(pattern, suite='single')}"
    return (
        f"{indent}| {str(msg_size) + 'B':<8} | "
        f"{throughput:>16} | "
        f"{metrics['bandwidth']:>8.2f} MB/s | "
        f"{metrics['latency']:>9.3f} ms | "
        f"{metrics['latency_p95']:>9.3f} ms | "
        f"{metrics['latency_p99']:>9.3f} ms |"
    )


def _build_options(args, env, timeout, transition_ms):
    return {
        "lang": "python",
        "suite": "single",
        "runs": args.runs,
        "duration_seconds": args.duration,
        "timeout_seconds": timeout,
        "io_threads": args.io_threads,
        "batch": args.batch if args.batch is not None else "size-based default",
        "manual_socket_overrides": int(env.get(SINGLE_MANUAL_OVERRIDES) == "1"),
        "patterns": ",".join(args.patterns),
        "transports": ",".join(args.transports),
        "msg_sizes": ",".join(map(str, args.msg_sizes)),
        "pin_cpu": int(args.pin_cpu),
        "transport_transition_ms": transition_ms,
        "part_count": env.get("PERF_PART_COUNT", "2"),
    }


def main(argv=None):
    start_time = time.perf_counter()
    args = parse_args(argv)
    if args.pin_cpu and not pin_current_process_cpu0():
        print("warning: cpu pinning requested but could not pin to cpu 0", file=sys.stderr)
    env = dict(os.environ)
    runtime_info = configure_runtime(env, REPO_ROOT)
    require_binding_runtime(args.build_dir)
    env["PYTHONPATH"] = str(args.build_dir.resolve())
    env["PERF_IO_THREADS"] = str(args.io_threads)
    if args.batch is not None:
        env["PERF_SINGLE_BATCH"] = str(args.batch)
    for name, variable in SOCKET_OVERRIDE_ENV.items():
        value = getattr(args, name)
        if value is not None:
            env[variable] = str(value)

    timeout = resolve_single_timeout_seconds(args.duration)
    transition_ms = max(
        0, int(env.get("PERF_TRANSPORT_TRANSITION_MS") or DEFAULT_TRANSPORT_TRANSITION_MS)
    )
    options = _build_options(args, env, timeout, transition_ms)
    fail_fast = env.get("PERF_FAIL_FAST") == "1"
    sections = []
    failures = []
    emitted_rows = []
    socket_options = set()
    skipped = unsupported = case_ordinal = 0

    def append(line=""):
        print(line, flush=True)
        sections.append(line)

    try:
        commit = subprocess.check_output(
            ["git", "-C", REPO_ROOT, "rev-parse", "--short", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        commit = "unknown"
    append(f"META,commit,{commit}")
    append(f"META,core_source,{env.get('PERF_CORE_SOURCE', 'unknown')}")
    append(f"META,core_version,{env.get('PERF_CORE_VERSION', 'unknown')}")
    append(f"META,core_runtime,{env.get('PERF_CORE_RUNTIME', runtime_info.path)}")
    append(f"META,runtime_libzlink,{runtime_info.path}")
    append(f"META,runtime_libzlink_sha256,{runtime_info.sha256}")
    append()
    append(render_effective_options(options))

    for pattern in args.patterns:
        if fail_fast and failures:
            break
        if pattern != args.patterns[0]:
            append("===============================================================================")
            append()
        direction = pattern_direction_label(pattern, suite="single")
        append(f"## PATTERN: {pattern} ({direction})")
        append(f"  > Benchmarking current for {pattern}...")
        for transport_index, transport in enumerate(args.transports):
            append(f"    Testing {transport}:")
            transport_errors = len(failures)
            outcomes = {size: [] for size in args.msg_sizes}
            indent = "      " if args.runs == 1 else "        "
            for run_index in range(args.runs):
                if args.runs > 1:
                    append(f"      run {run_index + 1}/{args.runs}:")
                for line in SINGLE_TABLE_HEADER_LINES:
                    append(indent + line)
                for size in args.msg_sizes:
                    case_ordinal += 1
                    case = _run_pattern(
                        env, timeout, pattern, transport, size, case_ordinal, args.duration,
                    )
                    outcomes[size].append(case)
                    if len(case.options) == 3:
                        socket_options.add((pattern, transport, size, *case.options))
                    if case.status == "OK":
                        emitted_rows.extend(case.rows)
                        append(_metric_row(pattern, size, case.metrics, indent))
                    else:
                        append(indent + status_row_text(size, case.status))
                        if case.status == "SKIP":
                            skipped += 1
                            append(indent + case.reason)
                        elif case.status == "UNSUPPORTED":
                            unsupported += 1
                        else:
                            failures.append(f"- {pattern} current {transport} {size}B: {case.reason}")
                            if fail_fast:
                                break
                if fail_fast and failures:
                    break
            if args.runs > 1:
                append("      median:")
                for line in SINGLE_TABLE_HEADER_LINES:
                    append(indent + line)
                for size, cases in outcomes.items():
                    measurements = [case.metrics for case in cases if case.status == "OK"]
                    if measurements:
                        median = {
                            metric: statistics.median(item[metric] for item in measurements)
                            for metric in REQUIRED_METRICS
                        }
                        append(_metric_row(pattern, size, median, indent))
                    elif cases:
                        append(indent + status_row_text(size, cases[0].status))
            failed_here = len(failures) - transport_errors
            suffix = f"(failures={failed_here}) Done" if failed_here else "Done"
            append(f"    Testing {transport}: {suffix}")
            if fail_fast and failures:
                break
            if transport_index + 1 < len(args.transports):
                cooldown_ms = transition_ms
                if transport in ("ws", "wss") and args.transports[transport_index + 1] == "inproc":
                    cooldown_ms = max(cooldown_ms, SINGLE_WS_TO_INPROC_COOLDOWN_MS)
                if cooldown_ms:
                    append(f"    [transport cooldown {cooldown_ms}ms]")
                    time.sleep(cooldown_ms / 1000)
        append()

    expected_cases = len(args.patterns) * len(args.transports) * len(args.msg_sizes) * args.runs
    expected_lines = (expected_cases - skipped - unsupported) * len(REQUIRED_METRICS)
    status = "complete" if len(emitted_rows) == expected_lines else "partial"
    if failures:
        append("## Failures")
        for failure in failures:
            append(failure)
        append()

    append("## Socket Options")
    append("| Pattern | Transport | Size (B) | SNDHWM (both) | RCVHWM (both) | Batch |")
    append("|---------|-----------|----------|---------------|---------------|-------|")
    for row in sorted(socket_options):
        append("| " + " | ".join(map(str, row)) + " |")
    append()
    append(render_effective_options(options, section="result"))
    if emitted_rows:
        append()
        append("## Result Data")
        for row in emitted_rows:
            fields = ("lib", "pattern", "transport", "size", "metric", "value")
            append("RESULT," + ",".join(row[field] for field in fields))
    append()
    append("## Completion")
    append(f"- success: {len(emitted_rows) // len(REQUIRED_METRICS)}")
    append(f"- unsupported: {unsupported}")
    append(f"- skip: {skipped}")
    append(f"- fail: {len(failures)}")
    append(f"- status: {status}")
    append(f"- expected_result_lines: {expected_lines}")
    append(f"- actual_result_lines: {len(emitted_rows)}")

    append()
    if args.smoke:
        append(f"Smoke completion: status={status}")
    else:
        report_path = build_report_path(
            lang="python", suite="single", results_dir=args.results_dir, tag=args.results_tag,
        )
        append(f"Saved result file: {report_path} (status={status})")
        report_path.write_text("\n".join(sections) + "\n", encoding="utf-8")
    elapsed = int(time.perf_counter() - start_time)
    exit_code = int(status != "complete")
    append(f"Total benchmark time: {elapsed}s ({elapsed}s, exit={exit_code})")
    if args.output:
        args.output.write_text("\n".join(sections) + "\n", encoding="utf-8")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
