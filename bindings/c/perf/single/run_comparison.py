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
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from failure_detail import process_failure_reason

IS_WINDOWS = os.name == "nt"
IS_LINUX = (os.name != "nt") and platform.system().lower().startswith("linux")
EXE_SUFFIX = ".exe" if IS_WINDOWS else ""

SCRIPT_DIR = os.path.abspath(os.path.dirname(__file__))
PERF_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, ".."))
ROOT_DIR = os.path.abspath(os.path.join(PERF_DIR, "..", "..", ".."))
PERF_REPORT_PATH = os.path.join(ROOT_DIR, "bindings", "python", "perf", "perf_report.py")
BUILD_CONFIG_DIRS = ("Release", "Debug", "RelWithDebInfo", "MinSizeRel")
INT_MAX = 2**31 - 1  # Core socket timeouts use a signed C int.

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
    "PAIR": "perf_pair",
    "PUBSUB": "perf_pubsub",
    "DEALER_DEALER": "perf_dealer_dealer",
    "DEALER_ROUTER": "perf_dealer_router",
    "DEALER_ROUTER_REQREP": "perf_dealer_router_reqrep",
    "ROUTER_ROUTER": "perf_router_router",
    "ROUTER_ROUTER_REQREP": "perf_router_router_reqrep",
}

# doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3. Matches the C benchmark constant.
SINGLE_WARMUP_MS = 1000
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2. Matches the C benchmark constant.
SINGLE_DEFAULT_SOCKET_TIMEOUT_MS = 200
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1, PERF_TRANSPORT_TRANSITION_MS (#6755).
SINGLE_WS_TO_INPROC_COOLDOWN_MS = 30000

DEFAULT_MSG_SIZES_STANDARD = [64, 256, 1024, 4096, 16384, 65536]
DEFAULT_MSG_SIZES_STREAM = [64, 256, 1024, 65536]
DEFAULT_SOCKET_TRANSPORTS = ["tcp", "tls", "ws", "wss", "inproc", "ipc"]
DEFAULT_STREAM_TRANSPORTS = ["tcp", "tls", "ws", "wss"]
STREAM_TRANSPORT_PATTERNS = set()
STREAM_SIZE_PATTERNS = set()

DEFAULT_RESULTS_DIR = os.path.join(PERF_DIR, "results")
DEFAULT_MAX_RESULT_FILES = 100
RESULT_LANG = "c"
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
REQUIRED_RESULT_METRIC_COUNT = len(REQUIRED_RESULT_METRICS)

@dataclass
class RunOutcome:
    status: str  # success | unsupported | skip | fail
    throughput: float = 0.0
    bandwidth: float = 0.0
    latency: float = 0.0
    latency_p95: float = 0.0
    latency_p99: float = 0.0
    reason: str = ""
    warnings: Optional[List[str]] = None
    stderr: str = ""
    socket_options: Tuple[Tuple[str, ...], ...] = ()


def parse_socket_options(stderr: str) -> Tuple[Tuple[str, ...], ...]:
    rows = []
    for line in stderr.splitlines():
        tag, *fields = line.split(",")
        if tag == "SOCKET_OPTIONS":
            rows.append(tuple(fields))
    return tuple(rows)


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
        except OSError:
            pass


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


def read_cmake_cache_value(cmake_root: str, key: str) -> str:
    cache_path = os.path.join(cmake_root, "CMakeCache.txt")
    if not os.path.isfile(cache_path):
        return ""
    prefix = f"{key}:"
    cache_file = None
    try:
        cache_file = open(cache_path, "r", encoding="utf-8", errors="ignore")
        for line in cache_file:
            if line.startswith(prefix) and "=" in line:
                return line.split("=", 1)[1].strip()
    except (OSError, TypeError):
        pass
    finally:
        close = getattr(cache_file, "close", None)
        if callable(close):
            close()
    return ""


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
        if IS_WINDOWS:
            for config_name in BUILD_CONFIG_DIRS:
                config_dir = os.path.join(perf_dir, config_name)
                if os.path.isdir(config_dir):
                    return config_dir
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
    build_root = derive_cmake_build_dir(build_dir) or os.path.abspath(build_dir)

    core_build_root = read_cmake_cache_value(
        build_root,
        "ZLINK_C_CORE_BUILD_DIR",
    )
    if core_build_root:
        core_candidates = []
        if IS_WINDOWS:
            for config_name in BUILD_CONFIG_DIRS:
                core_candidates.extend(
                    [
                        os.path.join(core_build_root, "bin", config_name),
                        os.path.join(core_build_root, "lib", config_name),
                    ]
                )
        core_candidates.extend(
            [
                os.path.join(core_build_root, "bin"),
                os.path.join(core_build_root, "lib"),
            ]
        )
        for candidate in core_candidates:
            if os.path.isfile(os.path.join(candidate, "zlink.dll")):
                return os.path.abspath(candidate)
            if os.path.isfile(os.path.join(candidate, "libzlink.so")):
                return os.path.abspath(candidate)
            if os.path.isfile(os.path.join(candidate, "libzlink.dylib")):
                return os.path.abspath(candidate)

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
    current = abs_path
    while True:
        if has_cmake_cache(current):
            return current
        parent = os.path.dirname(current)
        if parent == current:
            break
        current = parent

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


def core_build_directory(cmake_dir: str) -> str:
    if not cmake_dir:
        return ""
    if read_cmake_cache_value(cmake_dir, "CMAKE_PROJECT_NAME") == "zlink":
        return cmake_dir
    return read_cmake_cache_value(cmake_dir, "ZLINK_C_CORE_BUILD_DIR")


def detect_build_type(cmake_dir: str, core_dir: str) -> str:
    if not core_dir:
        return "unknown"
    runtime = read_cmake_cache_value(cmake_dir, "_core_lib") or env_get("PERF_CORE_RUNTIME")
    runtime_config = ""
    if runtime:
        # Match the actual library to the package's CMake configuration export.
        try:
            runtime_path = Path(runtime).resolve().relative_to(Path(core_dir).resolve())
        except (OSError, ValueError):
            return "unknown"
        package_cmake = Path(core_dir) / "lib" / "cmake" / "zlink"
        for config in BUILD_CONFIG_DIRS:
            targets = package_cmake / f"zlinkTargets-{config.lower()}.cmake"
            location = f'IMPORTED_LOCATION_{config.upper()} "${{_IMPORT_PREFIX}}/{runtime_path.as_posix()}"'
            try:
                with targets.open(encoding="utf-8") as stream:
                    if any(line.strip() == location for line in stream):
                        return config
            except (OSError, UnicodeError):
                continue
        runtime_dir = runtime_path.parent
        if runtime_dir.name in BUILD_CONFIG_DIRS and runtime_dir.parent.name in ("bin", "lib"):
            runtime_config = runtime_dir.name
    if not read_cmake_cache_value(core_dir, "CMAKE_CONFIGURATION_TYPES"):
        config = read_cmake_cache_value(core_dir, "CMAKE_BUILD_TYPE")
        if config:
            return config
    return runtime_config or "unknown"


def detect_core_revision(core_dir: str) -> str:
    revision = env_get("PERF_CORE_REVISION").strip()
    if revision and revision.lower() != "unknown":
        return revision
    if not core_dir:
        return "unknown"
    manifest = os.path.join(core_dir, "share", "zlink", "core-package-provenance.json")
    if os.path.isfile(manifest):
        try:
            with open(manifest, encoding="utf-8") as stream:
                source = json.load(stream).get("source", {})
                revision = source.get("revision")
                if isinstance(revision, str) and revision.strip().lower() not in ("", "unknown"):
                    return revision.strip() + ("-dirty" if source.get("dirty") is True else "")
        except (OSError, ValueError, AttributeError):
            pass
        return "unknown"

    core_source = read_cmake_cache_value(core_dir, "CMAKE_HOME_DIRECTORY")
    if core_source:
        git = ["git", "-C", core_source]
        try:
            revision = subprocess.check_output(
                [*git, "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL,
            ).strip()
        except (OSError, subprocess.CalledProcessError):
            return "unknown"
        try:
            changes = subprocess.check_output(
                [*git, "status", "--porcelain", "--untracked-files=normal"],
                text=True, stderr=subprocess.DEVNULL,
            )
        except (OSError, subprocess.CalledProcessError):
            changes = ""
        return revision + ("-dirty" if changes else "")
    return "unknown"


def windows_ipc(transport: str) -> bool:
    return IS_WINDOWS and transport == "ipc"


def select_transports(pattern: str) -> List[str]:
    base = (
        DEFAULT_STREAM_TRANSPORTS
        if pattern in STREAM_TRANSPORT_PATTERNS
        else DEFAULT_SOCKET_TRANSPORTS
    )
    env_transports = parse_env_list("PERF_TRANSPORTS", str)
    if not env_transports:
        return [t for t in base if not windows_ipc(t)]
    return [t for t in base if t in env_transports]


def default_msg_sizes_for_pattern(pattern: str) -> List[int]:
    if pattern in STREAM_SIZE_PATTERNS:
        return list(DEFAULT_MSG_SIZES_STREAM)
    return list(DEFAULT_MSG_SIZES_STANDARD)


def msg_sizes_for_pattern(pattern: str) -> List[int]:
    value = env_get("PERF_MSG_SIZES")
    return [int(size) for size in value.split(",")] if value else default_msg_sizes_for_pattern(pattern)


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
        value_text = parts[6].strip()
        value = (
            float("nan")
            if value_text.startswith("invalid:")
            else float(value_text)
        )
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
    # case. The runner records each outcome for the shared renderer.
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
    socket_options = parse_socket_options(stderr)
    stderr = "\n".join(
        line for line in stderr.splitlines() if line.split(",", 1)[0] != "SOCKET_OPTIONS"
    )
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
            reason="timeout; " + process_failure_reason(
                sampled.get("returncode"), stderr
            ),
            warnings=warnings or None,
            stderr=stderr,
            socket_options=socket_options,
        )

    special = detect_special_status(stdout, lib_name, pattern, transport)
    return_code = int(sampled.get("returncode") or 0)
    if return_code != 0:
        return RunOutcome(
            status="fail",
            reason=process_failure_reason(return_code, stderr),
            warnings=warnings or None,
            stderr=stderr,
            socket_options=socket_options,
        )

    if len(metrics) == REQUIRED_RESULT_METRIC_COUNT:
        return RunOutcome(
            status="success",
            throughput=metrics["throughput"],
            bandwidth=metrics["bandwidth"],
            latency=metrics["latency"],
            latency_p95=metrics[LATENCY_P95_METRIC],
            latency_p99=metrics[LATENCY_P99_METRIC],
            warnings=warnings or None,
            stderr=stderr,
            socket_options=socket_options,
        )

    if special == "unsupported" and not metrics:
        return RunOutcome(
            status="unsupported",
            reason="unsupported",
            warnings=warnings or None,
            stderr=stderr,
            socket_options=socket_options,
        )
    if special == "skip" and not metrics:
        return RunOutcome(
            status="skip",
            reason="skip",
            warnings=warnings or None,
            stderr=stderr,
            socket_options=socket_options,
        )

    return RunOutcome(
        status="fail",
        reason="no_data",
        warnings=warnings or None,
        stderr=stderr,
        socket_options=socket_options,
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
    args: argparse.Namespace,
    result_file: str,
    patterns: List[str],
    transports: List[str],
    sizes: List[int],
    case_rows: List[tuple],
    metric_rows: List[tuple],
    socket_option_rows: List[tuple],
    timeout_sec: int,
    build_dir: str,
) -> int:
    result_file = os.path.abspath(result_file)
    output_file = os.path.abspath(args.output) if args.output else ""
    if output_file == result_file:
        print("Error: --output cannot point to the same file as result output.", file=sys.stderr)
        return 2
    os.makedirs(os.path.dirname(result_file), exist_ok=True)
    cmake_dir = derive_cmake_build_dir(build_dir)
    core_dir = core_build_directory(cmake_dir)
    command = [
        sys.executable, PERF_REPORT_PATH, "render-single",
        "--report", result_file,
        "--lang", RESULT_LANG,
        "--patterns", ",".join(patterns),
        "--transports", ",".join(transports),
        "--msg-sizes", ",".join(map(str, sizes)),
        "--runs", str(args.runs),
        "--duration", str(args.duration),
        "--timeout-seconds", str(timeout_sec),
        "--build-type", detect_build_type(cmake_dir, core_dir),
        "--core-revision", detect_core_revision(core_dir),
        "--sndtimeo-ms", str(args.sndtimeo_ms),
        "--rcvtimeo-ms", str(args.rcvtimeo_ms),
        "--pubsub-rcvtimeo-ms", str(args.pubsub_rcvtimeo_ms),
        "--warmup-ms", str(SINGLE_WARMUP_MS),
        "--results-tag", args.results_tag,
        "--fail-fast", str(int(FAIL_FAST)),
        "--pin-cpu", str(int(args.pin_cpu)),
        "--io-threads", str(max(1, parse_env_int("PERF_IO_THREADS", 1))),
        "--batch", env_get("PERF_SINGLE_BATCH"),
    ]
    if output_file:
        os.makedirs(os.path.dirname(output_file), exist_ok=True)
        command.extend(["--output", output_file])
    if env_flag_enabled("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES"):
        hwm = parse_env_int("PERF_SINGLE_HWM", 0)
        command.extend([
            "--allow-manual-socket-overrides",
            "--hwm", str(hwm),
            "--send-hwm", str(parse_env_int("PERF_SINGLE_SNDHWM", hwm)),
            "--recv-hwm", str(parse_env_int("PERF_SINGLE_RCVHWM", hwm)),
            "--sndbuf", env_get("PERF_SINGLE_SNDBUF"),
            "--rcvbuf", env_get("PERF_SINGLE_RCVBUF"),
        ])

    with tempfile.TemporaryDirectory(prefix="zlink-perf-c-single-") as tmp_dir:
        for name, rows in (
            ("cases", case_rows),
            ("metrics", metric_rows),
            ("socket-options", socket_option_rows),
        ):
            path = os.path.join(tmp_dir, f"{name}.csv")
            with open(path, "w", encoding="utf-8", newline="") as stream:
                csv.writer(stream).writerows(rows)
            command.extend([f"--{name}", path])
        return subprocess.run(command, cwd=ROOT_DIR, check=False).returncode


def positive_batch(value: str) -> int:
    digits = value.lstrip("0")
    if not digits.isascii() or not digits.isdecimal():
        raise argparse.ArgumentTypeError("batch must be a positive integer")
    try:
        return int(digits)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error



def parse_socket_timeout(parser: argparse.ArgumentParser, name: str, default: int) -> int:
    value = env_get(name)
    if not value:
        return default
    try:
        timeout = positive_batch(value)
    except argparse.ArgumentTypeError:
        timeout = 0
    if not 1 <= timeout <= INT_MAX:
        parser.error(f"{name} must be an integer from 1 to {INT_MAX}")
    return timeout


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Measure current zlink single-pattern benchmarks from bindings/c/build."
    )
    parser.add_argument("pattern", nargs="?", default="ALL")
    parser.add_argument("--runs", type=int, default=None)
    parser.add_argument("--duration", type=int,
                        default=env_get("PERF_SINGLE_DURATION_SECONDS") or "5",
                        help="active duration (also PERF_SINGLE_DURATION_SECONDS)")
    parser.add_argument(
        "--batch", type=positive_batch, default=env_get("PERF_SINGLE_BATCH") or None,
        help="positive diagnostic batch size (also PERF_SINGLE_BATCH). "
             "Defaults: doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3. "
             "The report shows the applied batch per case. "
             "See §7.1 for transport cooldown.",
    )
    parser.add_argument("--build-dir", default="")
    parser.add_argument("--pin-cpu", action="store_true")
    parser.add_argument("--results-dir", default=DEFAULT_RESULTS_DIR)
    parser.add_argument("--results-tag", default="")
    parser.add_argument("--result-file", default="")
    parser.add_argument("--output", default="", help="Save a copy of the report to PATH.")
    args = parser.parse_args()
    if args.duration < 1:
        parser.error("--duration / PERF_SINGLE_DURATION_SECONDS must be >= 1")
    sizes = env_get("PERF_MSG_SIZES")
    if sizes and any(not size.isascii() or not size.isdecimal() for size in sizes.split(",")):
        parser.error("PERF_MSG_SIZES must be a comma-separated list of unsigned decimal integers")
    args.sndtimeo_ms = parse_socket_timeout(
        parser, "PERF_SINGLE_SNDTIMEO_MS", SINGLE_DEFAULT_SOCKET_TIMEOUT_MS
    )
    args.rcvtimeo_ms = parse_socket_timeout(
        parser, "PERF_SINGLE_RCVTIMEO_MS", SINGLE_DEFAULT_SOCKET_TIMEOUT_MS
    )
    args.pubsub_rcvtimeo_ms = parse_socket_timeout(
        parser, "PERF_SINGLE_PUBSUB_RCVTIMEO_MS", args.rcvtimeo_ms
    )
    if args.batch is not None:
        os.environ["PERF_SINGLE_BATCH"] = str(args.batch)
    return args


def main() -> int:
    args = parse_args()

    if not args.results_tag:
        args.results_tag = env_get("PERF_RESULTS_TAG").strip()

    if args.runs is None:
        args.runs = 1
    if args.runs < 1:
        print("Error: --runs must be >= 1.", file=sys.stderr)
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

    pattern_transports = {pattern: select_transports(pattern) for pattern in patterns}
    runnable_patterns = [
        pattern for pattern, transports in pattern_transports.items()
        if any(not windows_ipc(transport) for transport in transports)
    ]
    missing_patterns = collect_missing_patterns(build_dir, runnable_patterns)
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

            targets = collect_missing_build_targets(build_dir, runnable_patterns)
        build_rc = run_cmake_build(cmake_build_dir, targets)
        if build_rc != 0:
            print(f"Error: auto-build failed with exit code {build_rc}", file=sys.stderr)
            return build_rc

    missing_patterns = collect_missing_patterns(build_dir, runnable_patterns)
    if missing_patterns:
        print(
            "Error: current benchmark binaries are missing for patterns: "
            + ", ".join(missing_patterns),
            file=sys.stderr,
        )
        return 1

    results_root = os.path.abspath(args.results_dir)
    result_dir = single_result_dir(results_root)
    result_file = args.result_file
    if not result_file:
        result_file = os.path.join(
            result_dir, build_result_filename(args.results_tag)
        )
    pattern_sizes = {
        pattern: list(dict.fromkeys(msg_sizes_for_pattern(pattern)))
        for pattern in patterns
    }
    cases = {
        (pattern, transport, size): (
            ("skip", "skip: Windows ipc") if windows_ipc(transport)
            else ("fail", "stopped by fail-fast")
        )
        for pattern in patterns
        for transport in pattern_transports[pattern]
        for size in pattern_sizes[pattern]
    }
    if not cases:
        print("Error: no benchmark combinations selected.", file=sys.stderr)
        return 2

    metric_rows = []
    socket_option_rows = []
    transport_transition_ms = max(0, parse_env_int("PERF_TRANSPORT_TRANSITION_MS", 3000))
    abort = False

    for pattern in runnable_patterns:
        binary_name = resolve_binary_name(pattern)
        transports = [transport for transport in pattern_transports[pattern]
                      if not windows_ipc(transport)]
        sizes = pattern_sizes[pattern]

        for transport_idx, transport in enumerate(transports):
            print(f"Running {pattern} over {transport}", file=sys.stderr, flush=True)
            samples = {size: [] for size in sizes}
            failures = {}
            transport_outcome = None

            for run_no in range(1, args.runs + 1):
                for size in sizes:
                    outcome = run_single_test(
                        build_dir,
                        current_lib_dir,
                        binary_name,
                        "current",
                        pattern,
                        transport,
                        size,
                        timeout_sec,
                        args.pin_cpu,
                    )
                    socket_option_rows.extend(
                        (pattern, transport, size, run_no, "SOCKET_OPTIONS", *row)
                        for row in outcome.socket_options
                    )
                    label = f"{pattern} {transport} {size}B run#{run_no}"
                    for warning in outcome.warnings or ():
                        print(f"{label}: {warning}", file=sys.stderr)

                    if outcome.status == "success":
                        samples[size].append(outcome)
                        continue
                    if outcome.status in ("unsupported", "skip"):
                        transport_outcome = outcome
                        break

                    failures[size] = outcome.reason or "fail"
                    print(f"{label}: {failures[size]}", file=sys.stderr, flush=True)
                    if outcome.stderr.strip():
                        print(outcome.stderr, file=sys.stderr, flush=True)
                    if FAIL_FAST:
                        abort = True
                        break

                if abort or transport_outcome is not None:
                    break

            for size in sizes:
                key = (pattern, transport, size)
                if size in failures:
                    cases[key] = ("fail", failures[size])
                elif transport_outcome is not None:
                    cases[key] = (transport_outcome.status, transport_outcome.reason)
                elif len(samples[size]) == args.runs:
                    cases[key] = ("success", "")
                    for run_no, outcome in enumerate(samples[size], start=1):
                        metric_rows.extend(
                            (*key, run_no, metric, getattr(outcome, metric))
                            for metric in REQUIRED_RESULT_METRICS
                        )

            if abort:
                break
            if transport_idx + 1 < len(transports):
                cooldown_ms = transport_transition_ms
                next_transport = transports[transport_idx + 1]
                if next_transport == "inproc" and transport in ("ws", "wss"):
                    cooldown_ms = max(cooldown_ms, SINGLE_WS_TO_INPROC_COOLDOWN_MS)
                if cooldown_ms > 0:
                    print(f"Transport cooldown {cooldown_ms} ms", file=sys.stderr, flush=True)
                    time.sleep(cooldown_ms / 1000.0)
        if abort:
            break

    rc = render_single_report(
        args,
        result_file,
        patterns,
        list(dict.fromkeys(transport for _, transport, _ in cases)),
        sorted({size for _, _, size in cases}),
        [(*key, *status) for key, status in cases.items()],
        metric_rows,
        socket_option_rows,
        timeout_sec,
        build_dir,
    )
    if rc in (0, 1):
        enforce_file_retention(os.path.dirname(os.path.abspath(result_file)))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
