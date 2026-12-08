#!/usr/bin/env python3
"""Single-pattern benchmark runner with policy-compliant reporting."""

from __future__ import annotations

import argparse
import csv
import datetime
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

IS_WINDOWS = os.name == "nt"
IS_LINUX = (os.name != "nt") and platform.system().lower().startswith("linux")
EXE_SUFFIX = ".exe" if IS_WINDOWS else ""

SCRIPT_DIR = os.path.abspath(os.path.dirname(__file__))
PERF_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, ".."))
ROOT_DIR = os.path.abspath(os.path.join(PERF_DIR, "..", "..", ".."))
BUILD_CONFIG_DIRS = ("Release", "Debug", "RelWithDebInfo", "MinSizeRel")

DEFAULT_PATTERNS = [
    "PAIR",
    "PUBSUB",
    "DEALER_DEALER",
    "DEALER_ROUTER",
    "DEALER_ROUTER_REQREP",
    "ROUTER_ROUTER",
    "ROUTER_ROUTER_REQREP",
]

PATTERN_TO_BINARY = {
    "PAIR": "cpp_perf_pair",
    "PUBSUB": "cpp_perf_pubsub",
    "DEALER_DEALER": "cpp_perf_dealer_dealer",
    "DEALER_ROUTER": "cpp_perf_dealer_router",
    "DEALER_ROUTER_REQREP": "cpp_perf_dealer_router_reqrep",
    "ROUTER_ROUTER": "cpp_perf_router_router",
    "ROUTER_ROUTER_REQREP": "cpp_perf_router_router_reqrep",
}

DEFAULT_MSG_SIZES_STANDARD = [64, 256, 1024, 4096, 16384, 65536]
DEFAULT_SOCKET_TRANSPORTS = ["tcp", "tls", "ws", "wss", "inproc"]
if not IS_WINDOWS:
    DEFAULT_SOCKET_TRANSPORTS.append("ipc")

DEFAULT_RESULTS_DIR = os.path.join(PERF_DIR, "results")
DEFAULT_MAX_RESULT_FILES = 100

# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1, as amended by #6755.
SINGLE_WS_TO_INPROC_COOLDOWN_MS = 30000
RESULT_LANG = "cpp"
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


def report_runner_warning(context: str, exc: BaseException) -> None:
    print(f"[runner-warning] {context} failed: {exc}", file=sys.stderr)


@dataclass
class RunOutcome:
    status: str  # success | unsupported | skip | fail
    metrics: Dict[str, float] = field(default_factory=dict)
    reason: str = ""
    warnings: Optional[List[str]] = None
    stderr: str = ""
    socket_options: Tuple[Tuple[str, ...], ...] = ()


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
    started = time.monotonic()
    proc = subprocess.Popen(
        cmd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    timed_out = False
    try:
        while True:
            rc = proc.poll()
            if rc is not None:
                break
            if (time.monotonic() - started) > timeout_sec:
                timed_out = True
                proc.kill()
                break
            time.sleep(0.02)

        try:
            stdout, stderr = proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            stdout, stderr = proc.communicate()
            timed_out = True
    finally:
        if proc.poll() is None:
            proc.kill()
            stdout, stderr = proc.communicate()
            timed_out = True

    return {
        "returncode": proc.returncode,
        "stdout": stdout or "",
        "stderr": stderr or "",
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


def parse_raw_csv_list(value: str, cast_fn=str) -> List:
    items = []
    for part in (value or "").split(","):
        part = part.strip()
        if not part:
            continue
        try:
            items.append(cast_fn(part))
        except ValueError:
            return []
    return items


def is_default_full_matrix(args: argparse.Namespace, patterns: List[str]) -> bool:
    if args.pattern.upper() != "ALL" and os.getenv("PERF_FULL_MATRIX", "") != "1":
        return False
    env_transports = env_get("PERF_TRANSPORTS").strip()
    if env_transports and parse_raw_csv_list(env_transports) != DEFAULT_SOCKET_TRANSPORTS:
        return False
    env_msg_sizes = env_get("PERF_MSG_SIZES").strip()
    if env_msg_sizes and parse_raw_csv_list(env_msg_sizes, int) != DEFAULT_MSG_SIZES_STANDARD:
        return False
    return list(patterns) == DEFAULT_PATTERNS


def copy_successful_full_run_to_baseline(result_file: str) -> str:
    baseline_dir = os.path.join(PERF_DIR, "baseline")
    os.makedirs(baseline_dir, exist_ok=True)
    baseline_file = os.path.join(baseline_dir, os.path.basename(result_file))
    shutil.copy2(result_file, baseline_file)
    return baseline_file


def enforce_file_retention(
    directory: str,
    max_files: int = DEFAULT_MAX_RESULT_FILES,
    exclude_names: Optional[Iterable[str]] = None,
) -> None:
    if max_files <= 0 or not os.path.isdir(directory):
        return

    excluded = set(exclude_names or [])
    files: List[Tuple[str, str]] = []
    for name in os.listdir(directory):
        if name in excluded or not name.startswith(f"perf_{RESULT_LANG}_"):
            continue
        path = os.path.join(directory, name)
        if not os.path.isfile(path):
            continue
        files.append((name, path))

    if len(files) <= max_files:
        return

    files.sort(key=lambda item: item[0])
    excess = len(files) - max_files
    for _, path in files[:excess]:
        try:
            os.remove(path)
        except OSError as exc:
            report_runner_warning("prune-result-file", exc)


def resolve_linux_paths() -> Tuple[str, str]:
    build_root = os.path.join(ROOT_DIR, "core", "build")
    bindings_perf_dir = os.path.join(build_root, "bindings", "c", "perf")
    if os.path.isdir(bindings_perf_dir):
        build_dir = bindings_perf_dir
    else:
        build_dir = os.path.join(build_root, "bin")
    if IS_WINDOWS:
        release_dir = os.path.join(build_dir, "Release")
        if os.path.isdir(release_dir):
            build_dir = release_dir
    base = os.path.basename(build_root)
    if base in BUILD_CONFIG_DIRS:
        bin_root = os.path.dirname(build_root)
        if os.path.basename(bin_root) == "bin":
            build_root = os.path.dirname(bin_root)
    elif base == "bin":
        build_root = os.path.dirname(build_root)

    lib_dir = os.path.abspath(os.path.join(build_root, "lib"))
    return build_dir, lib_dir


def normalize_build_dir(path: str) -> str:
    if not path:
        return path
    abs_path = os.path.abspath(path)
    if not os.path.isdir(abs_path):
        return abs_path

    nested_bindings_perf = os.path.join(abs_path, "bindings", "c", "perf")
    if os.path.isdir(nested_bindings_perf):
        return nested_bindings_perf

    perf_dir = os.path.join(abs_path, "perf")
    if os.path.isdir(perf_dir):
        return perf_dir

    base = os.path.basename(abs_path)
    if base in BUILD_CONFIG_DIRS:
        return abs_path

    if base == "bin":
        if IS_WINDOWS:
            release_dir = os.path.join(abs_path, "Release")
            if os.path.isdir(release_dir):
                return release_dir
        return abs_path

    bin_dir = os.path.join(abs_path, "bin")
    if os.path.isdir(bin_dir):
        if IS_WINDOWS:
            release_dir = os.path.join(bin_dir, "Release")
            if os.path.isdir(release_dir):
                return release_dir
        return bin_dir

    return abs_path


def derive_current_lib_dir(build_dir: str) -> str:
    build_root = build_dir
    base = os.path.basename(build_root)
    if base in BUILD_CONFIG_DIRS:
        bin_root = os.path.dirname(build_root)
        if os.path.basename(bin_root) == "bin":
            build_root = os.path.dirname(bin_root)
    elif base == "bin":
        build_root = os.path.dirname(build_root)
    if (
        os.path.isfile(os.path.join(build_root, "libzlink.so"))
        or os.path.isfile(os.path.join(build_root, "libzlink.dylib"))
        or os.path.isfile(os.path.join(build_root, "zlink.dll"))
    ):
        return os.path.abspath(build_root)
    return os.path.abspath(os.path.join(build_root, "lib"))


def has_cmake_cache(path: str) -> bool:
    return os.path.isfile(os.path.join(path, "CMakeCache.txt"))


def derive_cmake_build_dir(runtime_build_dir: str) -> str:
    if not runtime_build_dir:
        return ""

    abs_path = os.path.abspath(runtime_build_dir)
    if not os.path.isdir(abs_path):
        return ""
    if has_cmake_cache(abs_path):
        return abs_path

    base = os.path.basename(abs_path)
    if base in BUILD_CONFIG_DIRS:
        bin_root = os.path.dirname(abs_path)
        if os.path.basename(bin_root) == "bin":
            candidate = os.path.dirname(bin_root)
            if has_cmake_cache(candidate):
                return candidate
    elif base == "bin":
        candidate = os.path.dirname(abs_path)
        if has_cmake_cache(candidate):
            return candidate

    return ""


def run_cmake_build(cmake_build_dir: str, targets: List[str]) -> int:
    cmd = ["cmake", "--build", cmake_build_dir]
    if IS_WINDOWS:
        cmd.extend(["--config", "Release"])
    if targets:
        cmd.extend(["--target", *targets])

    print(f"  > Auto-building missing benchmark binaries in {cmake_build_dir}", flush=True)
    print(f"  > Build command: {' '.join(cmd)}", flush=True)

    try:
        return subprocess.run(cmd).returncode
    except FileNotFoundError:
        print("Error: cmake not found in PATH.", file=sys.stderr)
        return 127


def select_transports() -> List[str]:
    base = DEFAULT_SOCKET_TRANSPORTS
    env_transports = parse_env_list("PERF_TRANSPORTS", str)
    if not env_transports:
        return list(base)
    selected = [t for t in base if t in env_transports]
    if IS_WINDOWS and "ipc" in env_transports:
        selected.append("ipc")
    return selected


def select_msg_sizes() -> List[int]:
    return parse_env_list("PERF_MSG_SIZES", int) or list(DEFAULT_MSG_SIZES_STANDARD)


def get_env_for_lib(current_lib_dir: str) -> Dict[str, str]:
    env = os.environ.copy()
    if IS_WINDOWS:
        env["PATH"] = f"{current_lib_dir};{env.get('PATH', '')}"
    else:
        env["LD_LIBRARY_PATH"] = f"{current_lib_dir}:{env.get('LD_LIBRARY_PATH', '')}"
    return env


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
    if metric not in REQUIRED_RESULT_METRICS:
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


def build_bench_cmd(binary_path: str, args: List[str], pin_cpu: bool) -> List[str]:
    if IS_WINDOWS:
        return [binary_path] + list(args)
    if (
        pin_cpu
        or env_flag_enabled("PERF_TASKSET")
        or os.environ.get("PERF_TASKSET") == "1"
    ):
        return ["taskset", "-c", "1", binary_path] + list(args)
    return [binary_path] + list(args)


def run_single_test(
    build_dir: str,
    current_lib_dir: str,
    binary_name: str,
    lib_name: str,
    pattern: str,
    transport: str,
    size: int,
    timeout_sec: int,
    pin_cpu: bool,
) -> RunOutcome:
    # Single policy invariant:
    # one benchmark process executes exactly one pattern/transport/size/run
    # case. Repetition, aggregation, and table formatting stay in the runner.
    if IS_WINDOWS and transport == "ipc":
        return RunOutcome(status="skip", reason="skip (Windows ipc)")
    binary_path = os.path.join(build_dir, binary_name + EXE_SUFFIX)
    env = get_env_for_lib(current_lib_dir)
    cmd = build_bench_cmd(binary_path, [lib_name, transport, str(size)], pin_cpu)
    try:
        sampled = run_command_with_metrics(cmd, env, timeout_sec)
    except Exception as exc:  # pragma: no cover - defensive
        return RunOutcome(status="fail", reason=f"exception:{exc}")

    stdout = str(sampled.get("stdout") or "")
    stderr = str(sampled.get("stderr") or "")

    metrics: Dict[str, float] = {}
    warnings: List[str] = []
    socket_options = []
    errors = []
    for line in stderr.splitlines():
        if line == "SOCKET_OPTIONS" or line.startswith("SOCKET_OPTIONS,"):
            socket_options.append(tuple(line.split(",")))
        else:
            errors.append(line)
    stderr = "\n".join(errors)
    for line in stdout.splitlines():
        parsed, warning = parse_metric_from_result_line(
            line, lib_name, pattern, transport, size
        )
        if warning:
            warnings.append(warning)
        if not parsed:
            continue
        metric, value = parsed
        if metric in metrics:
            warnings.append(
                "duplicate RESULT metric detected; keeping last value: "
                f"{pattern} {transport} {size}B {metric}"
            )
        metrics[metric] = value

    if sampled.get("timed_out"):
        return RunOutcome(
            status="fail",
            reason="timeout",
            warnings=warnings or None,
            stderr=stderr,
            socket_options=tuple(socket_options),
        )

    special = detect_special_status(stdout, lib_name, pattern, transport)
    return_code = int(sampled.get("returncode") or 0)
    if return_code != 0:
        return RunOutcome(
            status="fail",
            reason=f"non_zero_exit_{return_code}",
            warnings=warnings or None,
            stderr=stderr,
            socket_options=tuple(socket_options),
        )

    if all(metric in metrics for metric in REQUIRED_RESULT_METRICS):
        return RunOutcome(
            status="success",
            metrics=metrics,
            warnings=warnings or None,
            stderr=stderr,
            socket_options=tuple(socket_options),
        )

    if special == "unsupported" and not metrics:
        return RunOutcome(
            status="unsupported",
            reason="unsupported",
            warnings=warnings or None,
            stderr=stderr,
            socket_options=tuple(socket_options),
        )
    if special == "skip" and not metrics:
        return RunOutcome(
            status="skip",
            reason="skip",
            warnings=warnings or None,
            stderr=stderr,
            socket_options=tuple(socket_options),
        )

    return RunOutcome(
        status="fail",
        reason="no_data",
        warnings=warnings or None,
        stderr=stderr,
        socket_options=tuple(socket_options),
    )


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

    unknown = [p for p in requested if p not in PATTERN_TO_BINARY]
    if unknown:
        raise ValueError("unsupported patterns: " + ", ".join(sorted(set(unknown))))

    ordered = [p for p in DEFAULT_PATTERNS if p in requested]
    return ordered


def resolve_binary_name(pattern: str) -> str:
    return PATTERN_TO_BINARY[pattern]


def collect_missing_patterns(
    build_dir: str, patterns: Iterable[str]
) -> List[str]:
    missing = []
    for pattern in patterns:
        binary_name = resolve_binary_name(pattern)
        binary_path = os.path.join(build_dir, binary_name + EXE_SUFFIX)
        if not os.path.exists(binary_path):
            missing.append(pattern)
    return sorted(set(missing))


def collect_missing_build_targets(
    build_dir: str, patterns: Iterable[str]
) -> List[str]:
    targets = []
    for pattern in patterns:
        binary_name = resolve_binary_name(pattern)
        binary_path = os.path.join(build_dir, binary_name + EXE_SUFFIX)
        if not os.path.exists(binary_path):
            targets.append(binary_name)
    return targets


def render_single_report(
    args, patterns, transports, sizes, elapsed,
    cases, samples, socket_option_rows, result_file,
    *, warmup_ms, sndtimeo_ms, rcvtimeo_ms, pubsub_rcvtimeo_ms, timeout_sec,
    build_type, core_revision,
) -> int:
    manual = env_flag_enabled("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES")
    renderer = os.path.join(ROOT_DIR, "bindings", "python", "perf", "perf_report.py")
    with tempfile.TemporaryDirectory(prefix="cpp-perf-single-") as directory:
        metrics_path = os.path.join(directory, "metrics.csv")
        cases_path = os.path.join(directory, "cases.csv")
        socket_path = os.path.join(directory, "socket-options.csv")
        with open(metrics_path, "w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            for key, (status, _) in cases.items():
                if status == "success":
                    for run_no, metrics in enumerate(samples[key], 1):
                        writer.writerows(
                            (*key, run_no, metric, metrics[metric])
                            for metric in REQUIRED_RESULT_METRICS
                        )
        with open(cases_path, "w", encoding="utf-8", newline="") as handle:
            csv.writer(handle).writerows((*key, *case) for key, case in cases.items())
        with open(socket_path, "w", encoding="utf-8", newline="") as handle:
            csv.writer(handle).writerows(socket_option_rows)

        cmd = [
            sys.executable, renderer, "render-single",
            "--metrics", metrics_path, "--cases", cases_path,
            "--socket-options", socket_path, "--report", result_file,
            "--lang", RESULT_LANG, "--patterns", ",".join(patterns),
            "--transports", ",".join(transports), "--msg-sizes", ",".join(map(str, sizes)),
            "--runs", str(args.runs),
            "--duration", str(args.duration), "--timeout-seconds", str(timeout_sec),
            "--sndtimeo-ms", str(sndtimeo_ms), "--rcvtimeo-ms", str(rcvtimeo_ms),
            "--pubsub-rcvtimeo-ms", str(pubsub_rcvtimeo_ms),
            "--build-type", build_type, "--core-revision", core_revision,
            "--warmup-ms", str(warmup_ms), "--results-tag=" + args.results_tag,
            "--elapsed-seconds", f"{elapsed:.3f}", "--fail-fast", str(int(FAIL_FAST)),
            "--pin-cpu", str(int(args.pin_cpu)), "--io-threads",
            str(max(1, parse_env_int("PERF_IO_THREADS", 1))),
        ]
        if args.output:
            cmd.extend(["--output", args.output])
        if env_get("PERF_SINGLE_BATCH"):
            cmd.append("--batch=" + env_get("PERF_SINGLE_BATCH"))
        if manual:
            cmd.append("--allow-manual-socket-overrides")
            for flag, name in (
                ("hwm", "HWM"), ("send-hwm", "SNDHWM"), ("recv-hwm", "RCVHWM"),
                ("sndbuf", "SNDBUF"), ("rcvbuf", "RCVBUF"),
            ):
                value = env_get(f"PERF_SINGLE_{name}")
                if value:
                    cmd.append(f"--{flag}={value}")
        return subprocess.run(cmd, cwd=ROOT_DIR).returncode


def core_metadata(binary: str, current_lib_dir: str) -> Tuple[str, str]:
    # The runtime directory can override the library linked at configure time.
    lib_dir = Path(current_lib_dir)
    runtime = next(
        (lib_dir / name for name in ("libzlink.so", "libzlink.dylib", "zlink.dll")
         if (lib_dir / name).is_file()),
        None,
    )
    if runtime is None:
        link_metadata = Path(binary).resolve().with_name("core-runtime.txt")
        if not link_metadata.is_file():
            return "unknown", "unknown"
        runtime = Path(link_metadata.read_text(encoding="utf-8").strip())
    runtime = runtime.resolve()

    # The binary may live under lib or bin, with a configuration subdirectory
    # for a multi-config Core build.
    for prefix in (runtime.parent.parent, runtime.parent.parent.parent):
        manifest = prefix / "share/zlink/core-package-provenance.json"
        if manifest.is_file():
            source = json.loads(manifest.read_text(encoding="utf-8"))["source"]
            revision = source["revision"]
            relative_path = runtime.relative_to(prefix).as_posix()
            for config in BUILD_CONFIG_DIRS:
                exports = prefix / f"lib/cmake/zlink/zlinkTargets-{config.lower()}.cmake"
                if exports.is_file() and (
                    f'IMPORTED_LOCATION_{config.upper()} "${{_IMPORT_PREFIX}}/{relative_path}"'
                    in exports.read_text(encoding="utf-8")
                ):
                    return config, revision
            return "unknown", revision

        cache_file = prefix / "CMakeCache.txt"
        if cache_file.is_file():
            cache = {}
            for line in cache_file.read_text(encoding="utf-8").splitlines():
                key, sep, value = line.partition("=")
                if sep:
                    cache[key] = value
            source_dir = cache.get("CMAKE_HOME_DIRECTORY:INTERNAL", "")
            build_type = cache.get("CMAKE_BUILD_TYPE:STRING", "")
            configs = cache.get("CMAKE_CONFIGURATION_TYPES:STRING", "").split(";")
            if not build_type and runtime.parent.name in configs:
                build_type = runtime.parent.name
            return build_type or "unknown", workspace_revision(source_dir)

    core_dir = Path(ROOT_DIR) / "core"
    return "unknown", workspace_revision(core_dir) if core_dir in runtime.parents else "unknown"


def workspace_revision(source_dir) -> str:
    if not source_dir:
        return "unknown"
    git = ["git", "-C", str(source_dir)]
    try:
        revision = subprocess.check_output(
            [*git, "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL
        ).strip()
        dirty = subprocess.check_output(
            [*git, "status", "--porcelain"], text=True, stderr=subprocess.DEVNULL
        )
    except (OSError, subprocess.CalledProcessError):
        return "unknown"
    return revision + "-dirty" if dirty else revision


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Measure current zlink single-pattern benchmarks from bindings/cpp/build."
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
    if args.duration is None:
        args.duration = parse_env_int("PERF_SINGLE_DURATION_SECONDS", 5)
    if args.duration < 1:
        print("Error: --duration must be >= 1.", file=sys.stderr)
        return 1
    os.environ["PERF_SINGLE_DURATION_SECONDS"] = str(args.duration)

    try:
        patterns = parse_pattern_arg(args.pattern)
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    if IS_WINDOWS:
        build_dir = normalize_build_dir(
            args.build_dir
            or os.path.join(ROOT_DIR, "bindings", "c", "build")
        )
    else:
        auto_build_dir, _ = resolve_linux_paths()
        build_dir = normalize_build_dir(args.build_dir or auto_build_dir)

    current_lib_dir = derive_current_lib_dir(build_dir)
    # doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1.
    default_timeout_sec = max(30, args.duration * 6 + 15)
    timeout_sec = max(
        1,
        parse_env_int(
            "PERF_SINGLE_TIMEOUT_SECONDS", default_timeout_sec
        ),
    )

    no_autobuild = (
        env_flag_enabled("PERF_NO_AUTOBUILD")
        or env_flag_enabled("PERF_SKIP_AUTO_BUILD")
    )

    missing_patterns = collect_missing_patterns(build_dir, patterns)
    if missing_patterns:
        if no_autobuild:
            print(
                "Error: current benchmark binaries are missing for patterns: "
                + ", ".join(missing_patterns),
                file=sys.stderr,
            )
            return 1
        cmake_build_dir = derive_cmake_build_dir(build_dir)
        if not cmake_build_dir:
            print(
                "Error: missing benchmark binaries and failed to derive CMake build dir.",
                file=sys.stderr,
            )
            print(f"  build dir: {build_dir}", file=sys.stderr)
            print("  missing: " + ", ".join(missing_patterns), file=sys.stderr)
            return 1

        targets = collect_missing_build_targets(build_dir, patterns)
        build_rc = run_cmake_build(cmake_build_dir, targets)
        if build_rc != 0:
            print(f"Error: auto-build failed with exit code {build_rc}", file=sys.stderr)
            return build_rc

    missing_patterns = collect_missing_patterns(build_dir, patterns)
    if missing_patterns:
        print(
            "Error: current benchmark binaries are missing for patterns: "
            + ", ".join(missing_patterns),
            file=sys.stderr,
        )
        return 1

    transports = select_transports()
    sizes = list(dict.fromkeys(select_msg_sizes()))
    if not transports:
        print("Error: no matching transports.", file=sys.stderr)
        return 1

    result_dir = single_result_dir(os.path.abspath(args.results_dir))
    result_file = os.path.abspath(
        args.result_file or os.path.join(result_dir, build_result_filename(args.results_tag))
    )
    os.makedirs(os.path.dirname(result_file), exist_ok=True)
    if args.output:
        args.output = os.path.abspath(args.output)
        if args.output == result_file:
            print("Error: --output cannot point to the result file.", file=sys.stderr)
            return 1
        os.makedirs(os.path.dirname(args.output), exist_ok=True)

    settings_binary = os.path.join(
        build_dir, resolve_binary_name(patterns[0]) + EXE_SUFFIX
    )
    try:
        settings = subprocess.check_output(
            [settings_binary, "--single-settings"], env=get_env_for_lib(current_lib_dir),
            text=True, timeout=timeout_sec,
        )
        warmup_ms, sndtimeo_ms, rcvtimeo_ms, pubsub_rcvtimeo_ms = map(
            int, settings.strip().split(",")
        )
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"Error: could not read benchmark settings: {exc}", file=sys.stderr)
        return 1

    build_type, core_revision = core_metadata(settings_binary, current_lib_dir)

    cases = {(pattern, transport, size): ("fail", "not_run")
             for pattern in patterns for transport in transports for size in sizes}
    samples = {key: [] for key in cases}
    socket_option_rows = []
    transport_transition_ms = max(0, parse_env_int("PERF_TRANSPORT_TRANSITION_MS", 3000))
    started = time.monotonic()
    abort = False
    for pattern in patterns:
        binary_name = resolve_binary_name(pattern)
        for transport_idx, transport in enumerate(transports):
            print(f"Testing {pattern} / {transport}", flush=True)
            transport_status = None
            for run_no in range(1, args.runs + 1):
                for size in sizes:
                    key = (pattern, transport, size)
                    outcome = run_single_test(
                        build_dir, current_lib_dir, binary_name, "current",
                        pattern, transport, size, timeout_sec, args.pin_cpu,
                    )
                    socket_option_rows.extend(
                        (*key, run_no, *options) for options in outcome.socket_options
                    )
                    for warning in outcome.warnings or ():
                        print(f"{pattern} {transport} {size}B run#{run_no}: {warning}",
                              file=sys.stderr)
                    if outcome.stderr:
                        print(outcome.stderr, file=sys.stderr)

                    if outcome.status == "success":
                        samples[key].append(outcome.metrics)
                        if len(samples[key]) == args.runs:
                            cases[key] = ("success", "")
                    elif outcome.status in ("unsupported", "skip"):
                        transport_status = (outcome.status, outcome.reason)
                        break
                    else:
                        cases[key] = ("fail", outcome.reason)
                        if FAIL_FAST:
                            abort = True
                            break
                if abort or transport_status:
                    break
            if transport_status:
                for size in sizes:
                    cases[pattern, transport, size] = transport_status
            if abort:
                break

            if transport_idx + 1 < len(transports):
                cooldown_ms = transport_transition_ms
                if transport in ("ws", "wss") and transports[transport_idx + 1] == "inproc":
                    cooldown_ms = max(cooldown_ms, SINGLE_WS_TO_INPROC_COOLDOWN_MS)
                if cooldown_ms > 0:
                    print(f"  [transport cooldown {cooldown_ms}ms]", flush=True)
                    time.sleep(cooldown_ms / 1000.0)
        if abort:
            break

    rc = render_single_report(
        args, patterns, transports, sizes, time.monotonic() - started,
        cases, samples, socket_option_rows, result_file,
        warmup_ms=warmup_ms, sndtimeo_ms=sndtimeo_ms, rcvtimeo_ms=rcvtimeo_ms,
        pubsub_rcvtimeo_ms=pubsub_rcvtimeo_ms, timeout_sec=timeout_sec,
        build_type=build_type, core_revision=core_revision,
    )
    if rc in (0, 1):
        enforce_file_retention(os.path.dirname(result_file))
    if rc == 0 and is_default_full_matrix(args, patterns):
        baseline_file = copy_successful_full_run_to_baseline(result_file)
        print(f"Updated baseline file: {baseline_file}")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
