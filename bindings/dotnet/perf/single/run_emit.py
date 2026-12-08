#!/usr/bin/env python3
"""Run the .NET single benchmark once per pattern, transport, size, and run."""

from __future__ import annotations

import argparse
import csv
import datetime
import json
import math
import os
import platform
import re
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

IS_WINDOWS = os.name == "nt"
EXE_SUFFIX = ".exe" if IS_WINDOWS else ""

SCRIPT_DIR = os.path.abspath(os.path.dirname(__file__))
PERF_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, ".."))
REPO_ROOT = Path(__file__).resolve().parents[4]
REPORT_RENDERER = REPO_ROOT / "bindings" / "python" / "perf" / "perf_report.py"
SOCKET_OPTIONS_PREFIX = "SOCKET_OPTIONS,"

DEFAULT_PATTERNS = [
    "PAIR",
    "PUBSUB",
    "DEALER_DEALER",
    "DEALER_ROUTER",
    "DEALER_ROUTER_REQREP",
    "ROUTER_ROUTER",
    "ROUTER_ROUTER_REQREP",
]

DEFAULT_MSG_SIZES = [64, 256, 1024, 4096, 16384, 65536]
DEFAULT_SOCKET_TRANSPORTS = ["tcp", "tls", "ws", "wss", "inproc", "ipc"]

DEFAULT_RESULTS_DIR = os.path.join(PERF_DIR, "results")
DEFAULT_MAX_RESULT_FILES = 100
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1
SINGLE_WS_TO_INPROC_COOLDOWN_MS = 30_000
# The dotnet benchmark binary emits ``RESULT,dotnet,...`` metric lines.
BENCH_LIB_TAG = "dotnet"
RESULT_LANG = "dotnet"
RESULT_SUITE = "single"
LATENCY_P95_METRIC = "latency_p95"
LATENCY_P99_METRIC = "latency_p99"
REQUIRED_RESULT_METRICS = (
    "throughput",
    "bandwidth",
    "latency",
    LATENCY_P95_METRIC,
    LATENCY_P99_METRIC,
)


@dataclass
class RunOutcome:
    status: str
    reason: str = ""
    metrics: Dict[str, float] = field(default_factory=dict)
    socket_options: List[List[str]] = field(default_factory=list)


def env_get(name: str) -> str:
    val = os.environ.get(name)
    if val:
        return val
    return ""


def env_flag_enabled(name: str) -> bool:
    return env_get(name) == "1"


def parse_env_list(name: str, cast_fn):
    val = env_get(name)
    if not val:
        return None
    items = []
    for part in val.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            items.append(cast_fn(part))
        except ValueError:
            continue
    return items or None


def parse_env_int(name: str, default: int) -> int:
    val = env_get(name)
    if not val:
        return default
    try:
        return int(val)
    except ValueError:
        return default


def run_command_with_metrics(
    cmd: List[str], env: Dict[str, str], timeout_sec: int
) -> Dict[str, object]:
    with subprocess.Popen(
        cmd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as proc:
        timed_out = False
        try:
            stdout, stderr = proc.communicate(timeout=timeout_sec)
        except subprocess.TimeoutExpired:
            proc.kill()
            stdout, stderr = proc.communicate()
            timed_out = True
        return {
            "returncode": proc.returncode,
            "stdout": stdout,
            "stderr": stderr,
            "timed_out": timed_out,
        }


FAIL_FAST = env_flag_enabled("PERF_FAIL_FAST")


def platform_tag() -> str:
    if IS_WINDOWS:
        return "windows"
    if "darwin" in platform.system().lower():
        return "macos"
    return "linux"


def sanitize_suffix(value: str) -> str:
    if not value:
        return ""
    return re.sub(r"[^a-zA-Z0-9._-]+", "_", value.strip())


def build_result_filename(tag: str = "") -> str:
    stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    name = f"perf_{RESULT_LANG}_{RESULT_SUITE}_{platform_tag()}_{stamp}"
    clean_tag = sanitize_suffix(tag)
    if clean_tag:
        name = f"{name}_{clean_tag}"
    return f"{name}.txt"


def single_result_dir(results_root: str) -> str:
    return os.path.join(results_root, "single", "report")


def enforce_file_retention(report_dir: str) -> None:
    try:
        files = sorted(
            (
                p
                for p in os.listdir(report_dir)
                if p.startswith(f"perf_{RESULT_LANG}_")
                and os.path.isfile(os.path.join(report_dir, p))
            )
        )
    except OSError:
        return
    overflow = len(files) - DEFAULT_MAX_RESULT_FILES
    for name in files[: max(0, overflow)]:
        try:
            os.unlink(os.path.join(report_dir, name))
        except OSError:
            pass


def select_transports() -> List[str]:
    env_transports = parse_env_list("PERF_TRANSPORTS", str)
    if not env_transports:
        return list(DEFAULT_SOCKET_TRANSPORTS)
    return [transport for transport in DEFAULT_SOCKET_TRANSPORTS if transport in env_transports]


def select_msg_sizes() -> List[int]:
    env_sizes = parse_env_list("PERF_MSG_SIZES", int)
    return list(dict.fromkeys(env_sizes or DEFAULT_MSG_SIZES))


def parse_metric_from_result_line(
    line: str,
    expected_lib: str,
    expected_pattern: str,
    expected_transport: str,
    expected_size: int,
) -> Tuple[Optional[Tuple[str, float]], Optional[str]]:
    if not line.startswith("RESULT,"):
        return None, None
    parts = line.split(",")
    if len(parts) != 7:
        return None, f"ignored malformed RESULT line (field_count={len(parts)}): {line}"
    try:
        lib = parts[1].strip()
        pattern = parts[2].strip().upper()
        transport = parts[3].strip()
        size = int(parts[4].strip())
        metric = parts[5].strip().lower()
        value = float(parts[6].strip())
    except ValueError:
        return None, f"ignored malformed RESULT numeric field: {line}"
    if lib != expected_lib or pattern != expected_pattern.upper():
        return None, None
    if transport != expected_transport or size != expected_size:
        return None, None
    if metric not in (
        "throughput",
        "bandwidth",
        "latency",
        LATENCY_P95_METRIC,
        LATENCY_P99_METRIC,
    ):
        return None, f"ignored unknown RESULT metric '{metric}': {line}"
    return (metric, value), None


def detect_special_status(
    stdout: str,
    expected_lib: str,
    expected_pattern: str,
    expected_transport: str,
) -> Optional[str]:
    expected_pattern = expected_pattern.upper()
    expected_transport = expected_transport.lower()
    for raw in stdout.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("UNSUPPORTED,"):
            parts = line.split(",")
            if len(parts) >= 4:
                lib = parts[1].strip()
                pattern = parts[2].strip().upper()
                transport = parts[3].strip().lower()
                if (
                    lib == expected_lib
                    and pattern == expected_pattern
                    and transport == expected_transport
                ):
                    return "unsupported"
        elif line.startswith("SKIP,"):
            parts = line.split(",")
            if len(parts) >= 5:
                lib = parts[1].strip()
                pattern = parts[2].strip().upper()
                transport = parts[3].strip().lower()
                if (
                    lib == expected_lib
                    and pattern == expected_pattern
                    and transport == expected_transport
                ):
                    return "skip"
    return None


def selected_pin_cpu(requested: bool) -> Optional[int]:
    if (requested or env_flag_enabled("PERF_TASKSET")) and hasattr(os, "sched_getaffinity"):
        return min(os.sched_getaffinity(0))
    return None


def build_bench_cmd(binary_path: str, args: List[str], pin_cpu: Optional[int]) -> List[str]:
    prefix = ["dotnet", binary_path] if binary_path.lower().endswith(".dll") else [binary_path]
    if pin_cpu is not None:
        prefix = ["taskset", "-c", str(pin_cpu)] + prefix
    return prefix + args


def resolve_dotnet_binary(build_dir: str, configuration: str) -> str:
    base = os.path.abspath(build_dir) if build_dir else os.path.join(
        SCRIPT_DIR,
        "Zlink.BindingBench",
        "bin",
        configuration,
        "net8.0",
    )
    exe = os.path.join(base, "Zlink.BindingBench" + EXE_SUFFIX)
    if os.path.isfile(exe) and os.access(exe, os.X_OK):
        return exe
    dll = os.path.join(base, "Zlink.BindingBench.dll")
    if os.path.isfile(dll):
        return dll
    return exe


def get_bench_env() -> Dict[str, str]:
    env = os.environ.copy()
    # Mirror the prior dotnet runner JIT/runtime tuning so measured values
    # stay consistent with the established dotnet perf baseline.
    env.setdefault("DOTNET_TieredCompilation", "1")
    env.setdefault("DOTNET_TC_QuickJitForLoops", "1")
    env.setdefault("DOTNET_ReadyToRun", "1")
    return env


def run_single_test(
    binary_path: str,
    pattern: str,
    transport: str,
    size: int,
    timeout_sec: int,
    pin_cpu: Optional[int],
) -> RunOutcome:
    if IS_WINDOWS and transport == "ipc":
        return RunOutcome("skip", "skip: ipc is unavailable on Windows")

    cmd = build_bench_cmd(binary_path, [pattern, transport, str(size)], pin_cpu)
    env = get_bench_env()
    try:
        sampled = run_command_with_metrics(cmd, env, timeout_sec)
    except Exception as exc:  # pragma: no cover - defensive
        return RunOutcome(status="fail", reason=f"exception:{exc}")

    stdout = str(sampled.get("stdout") or "")
    stderr = str(sampled.get("stderr") or "")

    socket_options = [
        line.split(",") for line in stderr.splitlines()
        if line.startswith(SOCKET_OPTIONS_PREFIX)
    ]
    if sampled["timed_out"]:
        return RunOutcome("fail", "timeout", socket_options=socket_options)

    return_code = int(sampled["returncode"])
    if return_code != 0:
        detail = next(
            (line for line in stderr.splitlines() if line and not line.startswith(SOCKET_OPTIONS_PREFIX)),
            "",
        )
        reason = f"non_zero_exit_{return_code}"
        if detail:
            reason += f" ({detail})"
        return RunOutcome("fail", reason, socket_options=socket_options)

    metrics: Dict[str, float] = {}
    for line in stdout.splitlines():
        parsed, warning = parse_metric_from_result_line(
            line, BENCH_LIB_TAG, pattern, transport, size
        )
        if warning:
            print(f"Warning: {warning}", file=sys.stderr)
        if parsed:
            metric, value = parsed
            if metric in metrics:
                print(
                    f"Warning: duplicate RESULT metric for {pattern} {transport} {size}B {metric}; "
                    "keeping last value",
                    file=sys.stderr,
                )
            metrics[metric] = value

    if all(metric in metrics for metric in REQUIRED_RESULT_METRICS):
        if (not all(math.isfinite(value) and value >= 0 for value in metrics.values())
                or metrics["throughput"] <= 0 or metrics["bandwidth"] <= 0):
            return RunOutcome("fail", "invalid_metrics", socket_options=socket_options)
        return RunOutcome("success", metrics=metrics, socket_options=socket_options)

    special = detect_special_status(stdout, BENCH_LIB_TAG, pattern, transport)
    if special and not metrics:
        return RunOutcome(special, special, socket_options=socket_options)
    return RunOutcome("fail", "no_data", socket_options=socket_options)


def parse_pattern_arg(pattern_arg: str) -> List[str]:
    if pattern_arg.upper() == "ALL":
        return list(DEFAULT_PATTERNS)

    requested = []
    for part in pattern_arg.split(","):
        p = part.strip().upper()
        if not p:
            continue
        requested.append(p)

    if not requested:
        raise ValueError("--pattern requires at least one value")

    unknown = [p for p in requested if p not in DEFAULT_PATTERNS]
    if unknown:
        raise ValueError("unsupported patterns: " + ", ".join(sorted(set(unknown))))

    ordered = [p for p in DEFAULT_PATTERNS if p in requested]
    return ordered


def read_env_nonnegative(name: str, default: int) -> int:
    value = parse_env_int(name, default)
    return value if 0 <= value <= 2_147_483_647 else default


def read_source_constant(source: Path, name: str) -> int:
    match = re.search(rf"^\s*(?:internal|private) const int {name} = (\d+);$",
                      source.read_text(encoding="utf-8"), re.MULTILINE)
    if match is None:
        raise ValueError(f"Missing {name} constant in {source}")
    return int(match[1])


def read_positive_timeout(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    value = parse_env_int(name, 0) if re.fullmatch(r"\+?[0-9]+", raw.strip()) else 0
    if not 1 <= value <= 2_147_483_647:
        raise ValueError(f"{name} must be a positive 32-bit integer.")
    return value


def installed_core_build_type(prefix: Path, runtime: Path) -> str:
    configurations = set()
    for config in (prefix / "lib" / "cmake" / "zlink").glob("zlinkTargets-*.cmake"):
        text = config.read_text(encoding="utf-8")
        name = re.search(r'Generated CMake target import file for configuration "([^"]+)"', text)
        locations = re.findall(r'IMPORTED_LOCATION_\w+ "\$\{_IMPORT_PREFIX\}/([^"]+)"', text)
        if name and any((prefix / location).resolve() == runtime for location in locations):
            configurations.add(name[1])
    return configurations.pop() if len(configurations) == 1 else "unknown"


def core_report_metadata() -> Tuple[str, str]:
    runtime_path = env_get("ZLINK_LIBRARY_PATH")
    if not runtime_path:
        return "unknown", "unknown"
    configured_runtime = Path(runtime_path).absolute()
    runtime = configured_runtime.resolve()
    prefix = runtime.parent.parent
    build_type = installed_core_build_type(prefix, runtime)

    manifest_path = env_get("PERF_CORE_PACKAGE_PROVENANCE")
    if manifest_path:
        manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
        revision = manifest.get("source", {}).get("revision") or "unknown"
        return revision, build_type

    # The runtime is under core/build/lib or the platform build's install/bin.
    workspace_core = REPO_ROOT / "core"
    source_dir = workspace_core if configured_runtime.is_relative_to(workspace_core / "build") else None
    for directory in (prefix, prefix.parent):
        cache = directory / "CMakeCache.txt"
        if not cache.is_file():
            continue
        text = cache.read_text(encoding="utf-8")
        source = re.search(r"^CMAKE_HOME_DIRECTORY:INTERNAL=(.+)$", text, re.MULTILINE)
        configuration = re.search(r"^CMAKE_BUILD_TYPE:STRING=(.+)$", text, re.MULTILINE)
        if source:
            source_dir = Path(source[1])
        if configuration and build_type == "unknown":
            build_type = configuration[1]
        break

    if source_dir is None:
        return "unknown", build_type

    git = ["git", "--no-optional-locks", "-C", str(source_dir)]
    try:
        revision = subprocess.check_output(git + ["rev-parse", "HEAD"], text=True,
                                           stderr=subprocess.DEVNULL).strip()
        changes = subprocess.check_output(git + ["status", "--porcelain"], text=True,
                                          stderr=subprocess.DEVNULL)
    except (OSError, subprocess.CalledProcessError):
        return "unknown", build_type
    return f"{revision}-dirty" if changes else revision, build_type


def renderer_options(pin_cpu: Optional[int], timeout_sec: int) -> List[str]:
    warmup_source = Path(SCRIPT_DIR, "Zlink.BindingBench", "common", "PerfCommon.cs")
    timeout_source = Path(PERF_DIR, "common", "Zlink.BindingBench.Common", "PerfOptions.cs")
    warmup = read_source_constant(warmup_source, "SingleWarmupMs")
    default_timeout = read_source_constant(timeout_source, "SingleSocketTimeoutMs")
    send_timeout = read_positive_timeout("PERF_SINGLE_SNDTIMEO_MS", default_timeout)
    recv_timeout = read_positive_timeout("PERF_SINGLE_RCVTIMEO_MS", default_timeout)
    pubsub_recv_timeout = read_positive_timeout("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", recv_timeout)
    core_revision, build_type = core_report_metadata()

    options = [
        "--warmup-ms", str(warmup),
        "--sndtimeo-ms", str(send_timeout),
        "--rcvtimeo-ms", str(recv_timeout),
        "--pubsub-rcvtimeo-ms", str(pubsub_recv_timeout),
        "--timeout-seconds", str(timeout_sec),
        "--core-revision", core_revision,
        "--build-type", build_type,
        "--io-threads", str(max(1, parse_env_int("PERF_IO_THREADS", 1))),
        "--pin-cpu", str(int(pin_cpu is not None)),
        "--fail-fast", str(int(FAIL_FAST)),
    ]
    if env_get("PERF_SINGLE_BATCH"):
        options.extend(["--batch", env_get("PERF_SINGLE_BATCH")])
    if env_flag_enabled("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES"):
        options.append("--allow-manual-socket-overrides")
        for flag, name in (
            ("--hwm", "PERF_SINGLE_HWM"),
            ("--send-hwm", "PERF_SINGLE_SNDHWM"),
            ("--recv-hwm", "PERF_SINGLE_RCVHWM"),
            ("--sndbuf", "PERF_SINGLE_SNDBUF"),
            ("--rcvbuf", "PERF_SINGLE_RCVBUF"),
        ):
            if value := env_get(name):
                options.append(f"{flag}={value}")
    return options


def collect_cases(binary_path, patterns, transports, sizes, runs, timeout_sec,
                  pin_cpu, metrics_writer, cases_writer, sockets_writer):
    transition_ms = max(0, parse_env_int("PERF_TRANSPORT_TRANSITION_MS", 3000))
    abort = False
    for pattern in patterns:
        for transport_index, transport in enumerate(transports):
            samples = {size: [] for size in sizes}
            outcomes = {size: ("fail", "not_run_after_fail_fast") for size in sizes}
            if not abort:
                print(f"Measuring {pattern} over {transport} ({runs} run(s))",
                      file=sys.stderr, flush=True)
            transport_status = None
            for run in range(1, runs + 1):
                if abort or transport_status:
                    break
                for size in sizes:
                    outcome = run_single_test(
                        binary_path, pattern, transport, size, timeout_sec, pin_cpu
                    )
                    for row in outcome.socket_options:
                        sockets_writer.writerow((pattern, transport, size, run, *row))
                    if outcome.status == "success":
                        samples[size].append(outcome.metrics)
                        continue
                    outcomes[size] = outcome.status, outcome.reason
                    if outcome.status in ("unsupported", "skip"):
                        transport_status = outcomes[size]
                        break
                    if FAIL_FAST:
                        abort = True
                        break

            for size in sizes:
                if transport_status:
                    status, reason = transport_status
                elif len(samples[size]) == runs:
                    status, reason = "success", ""
                    for run, metrics in enumerate(samples[size], start=1):
                        for metric in REQUIRED_RESULT_METRICS:
                            metrics_writer.writerow((pattern, transport, size, run, metric, metrics[metric]))
                else:
                    status, reason = outcomes[size]
                cases_writer.writerow((pattern, transport, size, status, reason))

            if not abort and transport_index + 1 < len(transports):
                cooldown_ms = transition_ms
                if transport in ("ws", "wss") and transports[transport_index + 1] == "inproc":
                    cooldown_ms = max(cooldown_ms, SINGLE_WS_TO_INPROC_COOLDOWN_MS)
                if cooldown_ms > 0:
                    print(f"    [transport cooldown {cooldown_ms}ms]", file=sys.stderr, flush=True)
                    time.sleep(cooldown_ms / 1000.0)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Measure current zlink dotnet single-pattern benchmarks."
    )
    parser.add_argument("pattern", nargs="?", default="ALL")
    parser.add_argument("--runs", type=int, default=None)
    parser.add_argument("--duration", type=int, default=None)
    parser.add_argument("--build-dir", default="")
    parser.add_argument("--pin-cpu", action="store_true")
    parser.add_argument("--results-dir", default=DEFAULT_RESULTS_DIR)
    parser.add_argument("--results-tag", default="")
    parser.add_argument("--result-file", default="")
    parser.add_argument("--output", default="")
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    if not args.results_tag:
        args.results_tag = env_get("PERF_RESULTS_TAG").strip()

    if args.runs is None:
        args.runs = 1
    if args.runs < 1:
        print("Error: --runs must be >= 1.", file=sys.stderr)
        return 1
    if args.duration is not None and args.duration < 1:
        print("Error: --duration must be >= 1.", file=sys.stderr)
        return 1
    if args.duration is not None:
        os.environ["PERF_SINGLE_DURATION_SECONDS"] = str(args.duration)

    try:
        patterns = parse_pattern_arg(args.pattern)
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    if env_get("PERF_SINGLE_BATCH") and not (
        1 <= parse_env_int("PERF_SINGLE_BATCH", 0) <= 2_147_483_647
    ):
        print("Error: PERF_SINGLE_BATCH must be a positive 32-bit integer.", file=sys.stderr)
        return 1

    duration = read_env_nonnegative("PERF_SINGLE_DURATION_SECONDS", 5) or 5
    # doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1
    default_timeout_sec = max(30, duration * 6 + 15)
    timeout_sec = max(1, parse_env_int("PERF_SINGLE_TIMEOUT_SECONDS", default_timeout_sec))
    configuration = env_get("PERF_CONFIGURATION") or "Release"
    pin_cpu = selected_pin_cpu(args.pin_cpu)
    try:
        options = renderer_options(pin_cpu, timeout_sec)
    except (OSError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    binary_path = resolve_dotnet_binary(args.build_dir, configuration)
    if not os.path.isfile(binary_path):
        print(
            "Error: dotnet single benchmark binary not found: "
            f"{binary_path}",
            file=sys.stderr,
        )
        return 1

    transports = select_transports()
    sizes = select_msg_sizes()
    if not transports:
        print("Error: no matching transports.", file=sys.stderr)
        return 1

    result_dir = single_result_dir(os.path.abspath(args.results_dir))
    result_file = Path(args.result_file or Path(result_dir, build_result_filename(args.results_tag)))
    result_file.parent.mkdir(parents=True, exist_ok=True)
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)

    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="zlink-dotnet-single-") as temp_dir:
        metrics = Path(temp_dir, "metrics.csv")
        cases = Path(temp_dir, "cases.csv")
        sockets = Path(temp_dir, "socket-options.csv")
        with (metrics.open("w", encoding="utf-8", newline="") as metrics_file,
              cases.open("w", encoding="utf-8", newline="") as cases_file,
              sockets.open("w", encoding="utf-8", newline="") as sockets_file):
            collect_cases(
                binary_path, patterns, transports, sizes, args.runs, timeout_sec, pin_cpu,
                csv.writer(metrics_file), csv.writer(cases_file), csv.writer(sockets_file),
            )

        cmd = [
            sys.executable, str(REPORT_RENDERER), "render-single",
            "--metrics", str(metrics), "--cases", str(cases), "--socket-options", str(sockets),
            "--report", str(result_file), "--lang", RESULT_LANG,
            "--patterns", ",".join(patterns), "--transports", ",".join(transports),
            "--msg-sizes", ",".join(map(str, sizes)), "--runs", str(args.runs),
            "--duration", str(duration), "--elapsed-seconds", f"{time.monotonic() - started:.3f}",
            f"--results-tag={args.results_tag}", *options,
        ]
        if args.output:
            cmd.extend(["--output", args.output])
        status = subprocess.run(cmd, check=False).returncode

    if status in (0, 1):
        enforce_file_retention(str(result_file.parent))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
