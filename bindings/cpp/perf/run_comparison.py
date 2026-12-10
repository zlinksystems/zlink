#!/usr/bin/env python3
"""
bindings/cpp/perf - zlink benchmark runner
"""
import datetime
import collections
import os
import platform
import queue
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time

# Environment helpers
IS_WINDOWS = os.name == "nt"
IS_LINUX = platform.system() == "Linux"
EXE_SUFFIX = ".exe" if IS_WINDOWS else ""
SCRIPT_DIR = os.path.abspath(os.path.dirname(__file__))
ROOT_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "..", ".."))
BUILD_CONFIG_DIRS = ("Release", "Debug", "RelWithDebInfo", "MinSizeRel")
RUN_STARTED_AT = time.time()
RESULT_LANG = "cpp"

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
PATTERN_SEPARATOR = "==============================================================================="
STREAM_VARIANT_PATTERNS = ("STREAM",)
STREAM_FAILURE_LINES = {
    f"multi_server_error:stream_echo:{reason}": reason
    for reason in ("stream_route_overflow", "stream_stop_undelivered")
}
DEFAULT_SERVER_SHUTDOWN_TIMEOUT_MS = 5000
# C parity: bindings/c/perf/run_comparison.py:39. No multi pattern uses a
# control plane today; the empty tuple keeps select_transports() identical.
CONTROL_PLANE_PATTERNS = ()
MULTI_PATTERN_ALIASES = {
    "DEALER_ROUTER": ("DEALER_ROUTER_SENDSEND",),
    "ROUTER_ROUTER": ("ROUTER_ROUTER_SENDSEND",),
    "STREAM": ("STREAM",),
    "STREAMS": STREAM_VARIANT_PATTERNS,
}
STREAM_SHARED_CLIENT_BINARY = "perf_stream_client"
STREAM_SERVER_BINARY_BY_PATTERN = {
    "STREAM": "comp_src_stream_server",
}
PATTERN_SUFFIX = {
    "DEALER_DEALER": "dealer_dealer",
    "DEALER_ROUTER_SENDSEND": "dealer_router",
    "DEALER_ROUTER_REQREP": "dealer_router_reqrep",
    "ROUTER_ROUTER_SENDSEND": "router_router",
    "ROUTER_ROUTER_REQREP": "router_router_reqrep",
    "PUBSUB": "pubsub",
    "STREAM": "stream",
}
ECHO_PATTERNS = {
    "DEALER_ROUTER_SENDSEND",
    "DEALER_ROUTER_REQREP",
    "ROUTER_ROUTER_SENDSEND",
    "ROUTER_ROUTER_REQREP",
    "STREAM",
}
# PERF_POLICY.md:483-486 / PERF_MULTI_TEST_POLICY.md:379-381,386-388: the
# request/reply client keeps its completion target sockets open after
# CLIENT_DONE. The runner stops the server first and only then sends STOP to
# the client (bindings/c/perf/run_comparison.py:66-69, :2653-2658).
SOCKET_REQREP_PATTERNS = {
    "DEALER_ROUTER_REQREP",
    "ROUTER_ROUTER_REQREP",
}


def report_callback_error(context, exc):
    print(f"[runner-warning] {context} callback failed: {exc}", file=sys.stderr)


def report_runner_warning(context, exc):
    print(f"[runner-warning] {context} failed: {exc}", file=sys.stderr)


SINGLE_ECHO_PATTERNS = set()
PERF_MODE = os.environ.get("PERF_MODE", "single").strip().lower()
if PERF_MODE not in {"single", "multi"}:
    raise ValueError("PERF_MODE must be 'single' or 'multi'")
IS_MULTI_MODE = PERF_MODE == "multi"
SINGLE_COMPARISONS = [
    ("cpp_perf_pair", "PAIR"),
    ("cpp_perf_pubsub", "PUBSUB"),
    ("cpp_perf_dealer_dealer", "DEALER_DEALER"),
    ("cpp_perf_dealer_router", "DEALER_ROUTER"),
    ("cpp_perf_router_router", "ROUTER_ROUTER"),
]
MULTI_COMPARISONS = [
    ("cpp_comp_src_dealer_dealer_client", "DEALER_DEALER"),
    ("cpp_comp_src_dealer_router_client", "DEALER_ROUTER_SENDSEND"),
    ("cpp_comp_src_dealer_router_reqrep_client", "DEALER_ROUTER_REQREP"),
    ("cpp_comp_src_router_router_client", "ROUTER_ROUTER_SENDSEND"),
    ("cpp_comp_src_router_router_reqrep_client", "ROUTER_ROUTER_REQREP"),
    ("cpp_comp_src_pubsub_client", "PUBSUB"),
    ("perf_stream_client", "STREAM"),
]
MULTI_PATTERN_NAMES = {pattern for _, pattern in MULTI_COMPARISONS}
SUPPORTED_MULTI_RECV_MODES = {
    "DEALER_DEALER": ("recv",),
    "DEALER_ROUTER_SENDSEND": ("recv",),
    "DEALER_ROUTER_REQREP": ("recv",),
    "ROUTER_ROUTER_SENDSEND": ("recv",),
    "ROUTER_ROUTER_REQREP": ("recv",),
    "PUBSUB": ("recv",),
    "STREAM": ("recv",),
}

MULTI_ENV_ALIAS_MAP = {
    "PERF_STREAM_MSG_SIZES": "PERF_MULTI_STREAM_MSG_SIZES",
    "PERF_PATTERN": "PERF_MULTI_PATTERN",
    "PERF_CLIENTS": "PERF_MULTI_CLIENTS",
    "PERF_HWM": "PERF_MULTI_HWM",
    "PERF_DURATION_SECONDS": "PERF_MULTI_DURATION_SECONDS",
    "PERF_SNDTIMEO_MS": "PERF_MULTI_SNDTIMEO_MS",
    "PERF_RCVTIMEO_MS": "PERF_MULTI_RCVTIMEO_MS",
    "PERF_CONNECT_CONCURRENCY": "PERF_MULTI_CONNECT_CONCURRENCY",
    "PERF_CONNECT_READY_TIMEOUT_MS": "PERF_MULTI_CONNECT_READY_TIMEOUT_MS",
    "PERF_MONITOR_HWM_BYTES": "PERF_MULTI_MONITOR_HWM_BYTES",
    "PERF_SERVER_READY_TIMEOUT_MS": "PERF_MULTI_SERVER_READY_TIMEOUT_MS",
    "PERF_SERVER_SHUTDOWN_TIMEOUT_MS": "PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS",
    "PERF_SERVER_BIND_PORT": "PERF_MULTI_SERVER_BIND_PORT",
    "PERF_SERVER_IO_THREADS": "PERF_MULTI_SERVER_IO_THREADS",
    "PERF_CLIENT_IO_THREADS": "PERF_MULTI_CLIENT_IO_THREADS",
    "PERF_STREAM_SERVER_IO_THREADS": "PERF_MULTI_STREAM_SERVER_IO_THREADS",
    "PERF_STREAM_CLIENT_IO_THREADS": "PERF_MULTI_STREAM_CLIENT_IO_THREADS",
    "PERF_DEFAULT_IO_THREADS": "PERF_MULTI_DEFAULT_IO_THREADS",
    "PERF_TIMEOUT_SECONDS": "PERF_MULTI_TIMEOUT_SECONDS",
    "PERF_RUN_COOLDOWN_MS": "PERF_MULTI_RUN_COOLDOWN_MS",
    "PERF_TRANSPORT_TRANSITION_MS": "PERF_MULTI_TRANSPORT_TRANSITION_MS",
    "PERF_PATTERN_TRANSITION_MS": "PERF_MULTI_PATTERN_TRANSITION_MS",
    "PERF_SERVICE_CLIENTS": "PERF_MULTI_SERVICE_CLIENTS",
    "PERF_SNDHWM": "PERF_MULTI_SNDHWM",
    "PERF_RCVHWM": "PERF_MULTI_RCVHWM",
    "PERF_SNDBUF": "PERF_MULTI_SNDBUF",
    "PERF_RCVBUF": "PERF_MULTI_RCVBUF",
    "PERF_PUBSUB_XPUB_NODROP": "PERF_MULTI_PUBSUB_XPUB_NODROP",
}


class TeeStream:
    def __init__(self, *streams):
        self._streams = streams

    def write(self, data):
        for stream in self._streams:
            stream.write(data)
            stream.flush()
        return len(data)

    def flush(self):
        for stream in self._streams:
            stream.flush()


def normalize_pattern_name(pattern_name):
    return (pattern_name or "").strip().upper()


def display_pattern_name(pattern_name):
    return normalize_pattern_name(pattern_name)


def display_pattern_label(label):
    raw = (label or "").strip()
    if not raw:
        return raw
    if " " not in raw:
        return display_pattern_name(raw)
    head, tail = raw.split(" ", 1)
    return f"{display_pattern_name(head)} {tail}"


def is_echo_pattern(pattern_name):
    pattern = normalize_pattern_name(pattern_name)
    if IS_MULTI_MODE:
        return pattern in ECHO_PATTERNS
    return pattern in SINGLE_ECHO_PATTERNS


def expand_pattern_aliases(requested_patterns):
    expanded = set()
    for pattern in requested_patterns:
        normalized = normalize_pattern_name(pattern)
        if not normalized:
            continue
        alias_members = MULTI_PATTERN_ALIASES.get(normalized) if IS_MULTI_MODE else None
        if alias_members:
            expanded.update(alias_members)
            continue
        expanded.add(normalized)
    return expanded


def expand_pattern_aliases_ordered(requested_patterns):
    expanded = []
    seen = set()
    for pattern in requested_patterns:
        normalized = normalize_pattern_name(pattern)
        if not normalized:
            continue
        alias_members = MULTI_PATTERN_ALIASES.get(normalized) if IS_MULTI_MODE else None
        members = alias_members if alias_members else (normalized,)
        for member in members:
            if member in seen:
                continue
            seen.add(member)
            expanded.append(member)
    return expanded


def resolve_stream_server_binary(pattern_name):
    pattern = normalize_pattern_name(pattern_name)
    return STREAM_SERVER_BINARY_BY_PATTERN.get(pattern, "")


def resolve_required_binaries(current_bin, pattern_name):
    pattern = normalize_pattern_name(pattern_name)
    if IS_MULTI_MODE:
        if pattern in STREAM_VARIANT_PATTERNS:
            server_binary = resolve_stream_server_binary(pattern)
            if not server_binary:
                return []
            return [server_binary, STREAM_SHARED_CLIENT_BINARY]
        bins = resolve_split_required_binaries(pattern)
        if bins:
            return bins
    return [current_bin]


def collect_unsupported_patterns(pattern_names, recv_mode):
    if not IS_MULTI_MODE:
        return []

    unsupported = []
    for pattern in pattern_names:
        normalized = normalize_pattern_name(pattern)
        supported_modes = SUPPORTED_MULTI_RECV_MODES.get(normalized, ())
        if recv_mode not in supported_modes:
            unsupported.append(display_pattern_name(normalized))
    return unsupported


def resolve_split_required_binaries(pattern_name):
    pattern = normalize_pattern_name(pattern_name)
    suffix = PATTERN_SUFFIX.get(pattern)
    if not suffix:
        return []
    return [
        f"cpp_comp_src_{suffix}_server",
        f"cpp_comp_src_{suffix}_client",
    ]


def pattern_direction_label(pattern_name):
    return "echo" if is_echo_pattern(pattern_name) else "one-way"


def compute_bandwidth_mb_s(pattern_name, size, throughput):
    direction_factor = 2.0 if is_echo_pattern(pattern_name) else 1.0
    return (float(throughput) * float(size) * direction_factor) / 1000000.0


def resolve_latency_triplet(latency, latency_p95, latency_p99):
    mean = latency
    p95 = latency_p95 if latency_p95 is not None else mean
    if p95 is None:
        p95 = mean
    p99 = latency_p99 if latency_p99 is not None else p95
    if p99 is None:
        p99 = p95 if p95 is not None else mean
    return mean, p95, p99


def resolve_linux_paths():
    """Return binding-local C++ perf runtime paths."""
    suite = PERF_MODE
    runtime_root = os.path.join(
        ROOT_DIR, "bindings", "cpp", "perf", ".runtime", suite
    )
    build_dir = normalize_build_dir(os.path.join(runtime_root, "bin"))
    current_lib_dir = derive_current_lib_dir(build_dir)
    return build_dir, current_lib_dir


def normalize_build_dir(path):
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


def derive_current_lib_dir(build_dir):
    build_root = build_dir
    discovered_root = find_cmake_build_root(build_root)
    if discovered_root:
        build_root = discovered_root
    base = os.path.basename(build_root)
    if base in BUILD_CONFIG_DIRS:
        bin_root = os.path.dirname(build_root)
        if os.path.basename(bin_root) == "bin":
            build_root = os.path.dirname(bin_root)
    elif base == "bin":
        build_root = os.path.dirname(build_root)
    direct_lib = os.path.join(build_root, "libzlink.so")
    direct_lib_dylib = os.path.join(build_root, "libzlink.dylib")
    direct_lib_dll = os.path.join(build_root, "zlink.dll")
    if os.path.isfile(direct_lib) or os.path.isfile(direct_lib_dylib) or os.path.isfile(direct_lib_dll):
        return os.path.abspath(build_root)
    return os.path.abspath(os.path.join(build_root, "lib"))


def has_cmake_cache(path):
    return os.path.isfile(os.path.join(path, "CMakeCache.txt"))


def find_cmake_build_root(path):
    current = os.path.abspath(path)
    while True:
        if has_cmake_cache(current):
            return current
        parent = os.path.dirname(current)
        if parent == current:
            return ""
        current = parent


def derive_cmake_build_dir(runtime_build_dir):
    if not runtime_build_dir:
        return ""

    abs_path = os.path.abspath(runtime_build_dir)
    if not os.path.isdir(abs_path):
        return ""
    discovered_root = find_cmake_build_root(abs_path)
    if discovered_root:
        return discovered_root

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


if IS_WINDOWS:
    _suite = PERF_MODE
    BUILD_DIR = normalize_build_dir(
        os.path.join(ROOT_DIR, "bindings", "cpp", "perf", ".runtime", _suite, "bin")
    )
    CURRENT_LIB_DIR = derive_current_lib_dir(BUILD_DIR)
else:
    BUILD_DIR, CURRENT_LIB_DIR = resolve_linux_paths()

DEFAULT_NUM_RUNS = 1


def _read_env_value(name, *fallback_names):
    keys = []
    for key in (name,) + fallback_names:
        if IS_MULTI_MODE:
            alias = MULTI_ENV_ALIAS_MAP.get(key)
            if alias:
                keys.append(alias)
        keys.append(key)

    seen = set()
    for key in keys:
        if not key or key in seen:
            continue
        seen.add(key)
        val = os.environ.get(key)
        if val:
            return val
    return None


def parse_env_list(name, cast_fn, *fallback_names):
    val = _read_env_value(name, *fallback_names)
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


def parse_env_int(name, default, *fallback_names):
    val = _read_env_value(name, *fallback_names)
    if not val:
        return default
    try:
        return int(val)
    except ValueError:
        return default


def resolve_output_capture_limit():
    return max(1024, parse_env_int("PERF_CAPTURE_MAX_BYTES", 4 * 1024 * 1024))


class BoundedTextBuffer:
    def __init__(self, limit):
        self._limit = max(1024, int(limit))
        self._chunks = collections.deque()
        self._size = 0
        self._truncated = False

    def append(self, text):
        if not text:
            return

        if len(text) >= self._limit:
            self._chunks.clear()
            tail = text[-self._limit :]
            self._chunks.append(tail)
            self._size = len(tail)
            self._truncated = True
            return

        self._chunks.append(text)
        self._size += len(text)
        while self._size > self._limit and self._chunks:
            removed = self._chunks.popleft()
            self._size -= len(removed)
            self._truncated = True

    def text(self):
        out = "".join(self._chunks)
        if not self._truncated:
            return out
        return "[output truncated]\n" + out


def run_command_with_metrics(
    cmd,
    env,
    timeout_sec,
    on_stdout_line=None,
    on_stderr_line=None,
    on_sample=None,
    on_process_start=None,
):
    started = time.monotonic()
    proc = subprocess.Popen(
        cmd,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    if on_process_start is not None:
        try:
            on_process_start(proc)
        except Exception as exc:
            report_callback_error("process-start", exc)
    out_queue = queue.Queue()
    capture_limit = resolve_output_capture_limit()
    stdout_buffer = BoundedTextBuffer(capture_limit)
    stderr_buffer = BoundedTextBuffer(capture_limit)
    stream_done = {"stdout": False, "stderr": False}

    def _reader(pipe, stream_name):
        try:
            for line in iter(pipe.readline, ""):
                out_queue.put((stream_name, line))
        except Exception as exc:
            report_runner_warning(f"{stream_name}-reader", exc)
        finally:
            out_queue.put((stream_name, None))

    reader_threads = [
        threading.Thread(target=_reader, args=(proc.stdout, "stdout"), daemon=True),
        threading.Thread(target=_reader, args=(proc.stderr, "stderr"), daemon=True),
    ]
    for t in reader_threads:
        t.start()

    def _drain_output_queue(block_timeout=0.0):
        while True:
            try:
                if block_timeout and block_timeout > 0:
                    stream_name, line = out_queue.get(timeout=block_timeout)
                    block_timeout = 0.0
                else:
                    stream_name, line = out_queue.get_nowait()
            except queue.Empty:
                break

            if line is None:
                stream_done[stream_name] = True
                continue

            if stream_name == "stdout":
                stdout_buffer.append(line)
                if on_stdout_line is not None:
                    try:
                        on_stdout_line(line)
                    except Exception as exc:
                        report_callback_error("stdout-line", exc)
            else:
                stderr_buffer.append(line)
                if on_stderr_line is not None:
                    try:
                        on_stderr_line(line)
                    except Exception as exc:
                        report_callback_error("stderr-line", exc)

    timed_out = False

    try:
        while True:
            _drain_output_queue()
            rc = proc.poll()

            if on_sample is not None:
                try:
                    on_sample(None, None)
                except Exception as exc:
                    report_callback_error("sample", exc)

            if rc is not None and stream_done["stdout"] and stream_done["stderr"]:
                break
            if (time.monotonic() - started) > timeout_sec:
                timed_out = True
                proc.kill()
                break
            time.sleep(0.02)

        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            timed_out = True

        for t in reader_threads:
            try:
                t.join(timeout=1.0)
            except Exception as exc:
                report_runner_warning("reader-thread-join", exc)
        _drain_output_queue(block_timeout=0.01)
    finally:
        if proc.poll() is None:
            proc.kill()
            try:
                proc.wait(timeout=1.0)
            except subprocess.TimeoutExpired as exc:
                report_runner_warning("process-kill-wait", exc)

    return {
        "returncode": proc.returncode,
        "stdout": stdout_buffer.text(),
        "stderr": stderr_buffer.text(),
        "timed_out": timed_out,
    }


# Settings for loop
_env_transports = parse_env_list("PERF_TRANSPORTS", str)

# Default transports for ZMP sockets (non-STREAM)
TRANSPORTS = ["tcp", "tls", "ws", "wss", "inproc"]
if not IS_WINDOWS:
    TRANSPORTS.append("ipc")

# Default transports for multi non-service patterns.
NON_SERVICE_TRANSPORTS = ["tcp", "tls", "ws", "wss"]
if not IS_WINDOWS:
    NON_SERVICE_TRANSPORTS.append("ipc")

# STREAM socket uses different transports (raw TCP/TLS/WS/WSS)
STREAM_TRANSPORTS = ["tcp", "tls", "ws", "wss"]
FAIL_FAST = os.environ.get("PERF_FAIL_FAST", "0") == "1"


def is_pattern(pattern_name):
    if not IS_MULTI_MODE:
        return False
    pattern = (pattern_name or "").strip().upper()
    return pattern in MULTI_PATTERN_NAMES


def select_transports(pattern_name):
    # C parity: bindings/c/perf/run_comparison.py select_transports (667-685).
    # A user-supplied --transports/PERF_TRANSPORTS list keeps ITS order (case
    # order drives transport_transition_ms cooldown and TIME_WAIT state,
    # PERF_MULTI_TEST_POLICY.md § 8.1); the base list only filters it.
    service_or_stream = (
        pattern_name in STREAM_VARIANT_PATTERNS
        or pattern_name in CONTROL_PLANE_PATTERNS
    )
    if service_or_stream:
        base = STREAM_TRANSPORTS
    elif is_pattern(pattern_name):
        base = NON_SERVICE_TRANSPORTS
    else:
        base = TRANSPORTS
    if not _env_transports:
        return list(base)

    selected = []
    for transport in _env_transports:
        if transport in base and transport not in selected:
            selected.append(transport)
    return selected


_env_sizes = parse_env_list("PERF_MSG_SIZES", int)
DEFAULT_MSG_SIZES = [64, 256, 1024, 4096, 16384, 65536]
DEFAULT_MULTI_MSG_SIZES = [64, 256, 1024, 4096, 16384, 65536]
DEFAULT_MULTI_STREAM_MSG_SIZES = [64, 256, 1024, 65536]
if _env_sizes:
    MSG_SIZES = _env_sizes
elif IS_MULTI_MODE:
    MSG_SIZES = DEFAULT_MULTI_MSG_SIZES
else:
    MSG_SIZES = DEFAULT_MSG_SIZES

_env_stream_sizes = parse_env_list(
    "PERF_STREAM_MSG_SIZES",
    int,
)
if _env_stream_sizes:
    STREAM_MSG_SIZES = _env_stream_sizes
else:
    STREAM_MSG_SIZES = DEFAULT_MULTI_STREAM_MSG_SIZES

DEFAULT_RUN_COOLDOWN_MS = max(
    0,
    parse_env_int(
        "PERF_RUN_COOLDOWN_MS",
        3000,
    ),
)

base_env = os.environ.copy()

ENV_ALIAS_KEYS = (
    "PERF_TRANSPORTS",
    "PERF_MSG_SIZES",
    "PERF_STREAM_MSG_SIZES",
    "PERF_PATTERN",
    "PERF_CLIENTS",
    "PERF_HWM",
    "PERF_DURATION_SECONDS",
    "PERF_SNDTIMEO_MS",
    "PERF_RCVTIMEO_MS",
    "PERF_CONNECT_CONCURRENCY",
    "PERF_CONNECT_READY_TIMEOUT_MS",
    "PERF_MONITOR_HWM_BYTES",
    "PERF_SERVER_READY_TIMEOUT_MS",
    "PERF_SERVER_SHUTDOWN_TIMEOUT_MS",
    "PERF_SERVER_BIND_PORT",
    "PERF_SERVER_IO_THREADS",
    "PERF_CLIENT_IO_THREADS",
    "PERF_STREAM_SERVER_IO_THREADS",
    "PERF_STREAM_CLIENT_IO_THREADS",
    "PERF_IO_THREADS",
    "PERF_DEFAULT_IO_THREADS",
    "PERF_MAX_SOCKETS",
    "PERF_LAT_COUNT",
    "PERF_LAT_TIMEOUT_MS",
    "PERF_STREAM_NON_TCP_CLIENTS_MAX",
    "PERF_STREAM_SEND_BATCH",
    "PERF_STREAM_SEND_WORKERS",
    "PERF_STREAM_DRAIN_IDLE_MS",
    "PERF_STREAM_DRAIN_MAX_MS",
    "PERF_STREAM_DRAIN_RELAY_BUDGET",
)
def env_pair_value(env, key):
    if IS_MULTI_MODE:
        alias = MULTI_ENV_ALIAS_MAP.get(key)
        if alias:
            value = env.get(alias, "").strip()
            if value:
                return value
    return env.get(key, "").strip()


def set_env_pair(env, key, value):
    env[key] = str(value)
    if IS_MULTI_MODE:
        alias = MULTI_ENV_ALIAS_MAP.get(key)
        if alias:
            env[alias] = str(value)


def get_env_for_lib(_lib_name):
    env = base_env.copy()
    if IS_WINDOWS:
        env["PATH"] = f"{CURRENT_LIB_DIR};{env.get('PATH', '')}"
    else:
        env["LD_LIBRARY_PATH"] = f"{CURRENT_LIB_DIR}:{env.get('LD_LIBRARY_PATH', '')}"
    return env


def collect_missing_patterns(comparisons, requested):
    missing_current = []
    for current_bin, p_name in comparisons:
        if requested is not None and p_name not in requested:
            continue

        required_bins = resolve_required_binaries(current_bin, p_name)

        missing = False
        for bin_name in required_bins:
            current_path = os.path.join(BUILD_DIR, bin_name + EXE_SUFFIX)
            if not os.path.exists(current_path):
                missing = True
                break
        if missing:
            missing_current.append(p_name)

    return sorted(set(missing_current))


def collect_missing_build_targets(comparisons, requested):
    targets = []
    for current_bin, p_name in comparisons:
        if requested is not None and p_name not in requested:
            continue

        required_bins = resolve_required_binaries(current_bin, p_name)

        for bin_name in required_bins:
            current_path = os.path.join(BUILD_DIR, bin_name + EXE_SUFFIX)
            if not os.path.exists(current_path) and bin_name not in targets:
                targets.append(bin_name)

    return targets


def run_cmake_build(cmake_build_dir, targets):
    cmd = ["cmake", "--build", cmake_build_dir]
    if IS_WINDOWS:
        cmd.extend(["--config", "Release"])
    if targets:
        cmd.append("--target")
        cmd.extend(targets)

    print(f"  > Auto-building missing benchmark binaries in {cmake_build_dir}", flush=True)
    print(f"  > Build command: {' '.join(cmd)}", flush=True)

    try:
        return subprocess.run(cmd).returncode
    except FileNotFoundError:
        print("Error: cmake not found in PATH.", file=sys.stderr)
        return 127


class InvalidMetric(float):
    def __new__(cls, reason):
        value = super().__new__(cls, float("nan"))
        value.reason = reason
        return value


def median_metric(values):
    invalid = next((value for value in values if isinstance(value, InvalidMetric)), None)
    return invalid if invalid is not None else statistics.median(values)


def parse_result_line(line, transport, expected_sizes):
    if not line.startswith("RESULT,"):
        return None, None
    parts = line.strip().split(",")
    if len(parts) != 7:
        return None, f"ignored malformed RESULT line (field_count={len(parts)}): {line.strip()}"
    try:
        line_transport = parts[3].strip().lower()
        line_size = int(parts[4].strip())
        metric = parts[5].strip().lower()
        value_text = parts[6].strip()
        value = (InvalidMetric(value_text[len("invalid:"):])
                 if value_text.startswith("invalid:") else float(value_text))
    except ValueError:
        return None, f"ignored malformed RESULT numeric field: {line.strip()}"

    if line_transport != transport.lower() or line_size not in expected_sizes:
        return None, None

    if metric not in (
        "throughput",
        "bandwidth",
        "latency",
        LATENCY_P95_METRIC,
        LATENCY_P99_METRIC,
    ):
        return None, f"ignored unknown RESULT metric '{metric}': {line.strip()}"

    warning = (f"invalid RESULT metric '{metric}': {value.reason}"
               if isinstance(value, InvalidMetric) else None)
    return (line_transport, line_size, metric, value), warning


_AUTO_HWM_DETAIL_SEEN = set()
_AUTO_HWM_DETAIL_ROWS = []
_AUTO_HWM_DETAIL_TABLE_SEEN = set()


def emit_auto_hwm_detail_line(line):
    stripped = (line or "").strip()
    if not stripped.startswith("AUTO_HWM_DETAIL,"):
        return
    fields = {}
    for item in stripped.split(",")[1:]:
        if "=" not in item:
            continue
        key, value = item.split("=", 1)
        fields[key.strip()] = value.strip()

    dedup_key = (
        fields.get("pattern", ""),
        fields.get("transport", ""),
        fields.get("component", ""),
        fields.get("label", ""),
        fields.get("msg_size", ""),
        fields.get("source", ""),
        fields.get("role", ""),
        fields.get("managed_connections", ""),
        fields.get("active_connections", ""),
        fields.get("scope", ""),
        fields.get("scope_count", ""),
        fields.get("sndhwm", ""),
        fields.get("rcvhwm", ""),
        fields.get("effective_sndbuf", ""),
        fields.get("effective_rcvbuf", ""),
        fields.get("socket_message_slots", ""),
        fields.get("auto_buffer_bytes", ""),
        fields.get("manual_buffer_bytes", ""),
        fields.get("unit_budget_bytes", ""),
    )
    if dedup_key in _AUTO_HWM_DETAIL_SEEN:
        return
    _AUTO_HWM_DETAIL_SEEN.add(dedup_key)
    fields["_dedup_key"] = dedup_key
    _AUTO_HWM_DETAIL_ROWS.append(fields)


def _auto_hwm_cell_widths(rows, columns):
    widths = []
    for header, key in columns:
        width = len(header)
        for fields in rows:
            width = max(width, len(str(fields.get(key, "?"))))
        widths.append(width)
    return widths


def _auto_hwm_emit_markdown_table(emit, indent, columns, rows):
    widths = _auto_hwm_cell_widths(rows, columns)
    header_cells = [
        f" {header:<{widths[index]}} "
        for index, (header, _key) in enumerate(columns)
    ]
    sep_cells = ["-" * (width + 2) for width in widths]
    emit(f"{indent}|" + "|".join(header_cells) + "|")
    emit(f"{indent}|" + "|".join(sep_cells) + "|")
    for fields in rows:
        cells = [
            f" {str(fields.get(key, '?')):<{widths[index]}} "
            for index, (_header, key) in enumerate(columns)
        ]
        emit(f"{indent}|" + "|".join(cells) + "|")


def _auto_hwm_parse_int(value, default=0):
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default


def _auto_hwm_bytes_to_kb_display(value):
    parsed = _auto_hwm_parse_int(value, -1)
    if parsed < 0:
        return ""
    return str(parsed // 1024)


def _auto_hwm_bytes_to_mb_display(value):
    parsed = _auto_hwm_parse_int(value, -1)
    if parsed < 0:
        return ""
    return str(parsed // (1024 * 1024))


def _auto_hwm_select_display_rows(rows):
    selected = {}
    for fields in rows:
        logical_key = (
            fields.get("msg_size", ""),
            fields.get("component", ""),
            fields.get("socket_type", ""),
            fields.get("unit_budget_bytes", ""),
        )
        selected[logical_key] = fields
    return list(selected.values())


def emit_auto_hwm_detail_table(emit, pattern_name):
    pattern = normalize_pattern_name(pattern_name)
    rows = []
    for fields in _AUTO_HWM_DETAIL_ROWS:
        row_pattern = normalize_pattern_name(fields.get("pattern", ""))
        if row_pattern != pattern:
            continue
        dedup_key = fields.get("_dedup_key")
        table_key = (pattern, dedup_key)
        if table_key in _AUTO_HWM_DETAIL_TABLE_SEEN:
            continue
        rows.append(fields)
    if not rows:
        return False

    rows = [
        fields
        for fields in rows
        if fields.get("msg_size", "") and fields.get("msg_size", "") != "0"
    ]
    if not rows:
        return False
    rows.sort(
        key=lambda fields: (
            _auto_hwm_parse_int(fields.get("msg_size", ""), 0),
            fields.get("component", ""),
            fields.get("socket_type", ""),
        )
    )

    emit("    Auto-HWM detail:")
    display_rows = []
    seen_display_rows = set()
    for fields in _auto_hwm_select_display_rows(rows):
        display = dict(fields)
        display["type"] = fields.get("socket_type", "")
        msg_size = fields.get("msg_size", "")
        display["msg_size_display"] = msg_size if msg_size and msg_size != "0" else "?"
        display["unit_budget_kb"] = _auto_hwm_bytes_to_kb_display(
            fields.get("unit_budget_bytes", "")
        )
        display["effective_sndbuf_kb"] = _auto_hwm_bytes_to_kb_display(
            fields.get("effective_sndbuf", "")
        )
        display["effective_rcvbuf_kb"] = _auto_hwm_bytes_to_kb_display(
            fields.get("effective_rcvbuf", "")
        )
        display_key = tuple(
            display.get(name, "")
            for name in (
                "msg_size_display",
                "component",
                "type",
                "unit_budget_kb",
                "sndhwm",
                "rcvhwm",
                "effective_sndbuf_kb",
                "effective_rcvbuf_kb",
            )
        )
        if display_key in seen_display_rows:
            continue
        seen_display_rows.add(display_key)
        display_rows.append(display)
    _auto_hwm_emit_markdown_table(
        emit,
        "      ",
        (
            ("Size(B)", "msg_size_display"),
            ("Component", "component"),
            ("Type", "type"),
            ("UnitBudget(KB)", "unit_budget_kb"),
            ("SNDHWM", "sndhwm"),
            ("RCVHWM", "rcvhwm"),
            ("SNDBUF(KB)", "effective_sndbuf_kb"),
            ("RCVBUF(KB)", "effective_rcvbuf_kb"),
        ),
        display_rows,
    )
    for fields in rows:
        _AUTO_HWM_DETAIL_TABLE_SEEN.add((pattern, fields.get("_dedup_key")))
    return True


def _emit_result_metric_callback(
    result_line_callback, line_transport, line_size, metric_name, value
):
    if result_line_callback is None:
        return
    try:
        result_line_callback(line_transport, line_size, metric_name, value)
    except Exception as exc:
        report_callback_error("result-line", exc)


def emit_result_metrics_from_line(
    line, transport, expected_sizes, result_line_callback
):
    stripped = (line or "").strip()
    if stripped.startswith((
        "BENCH_DIAG,", "PACED_DIAG,", "MATCHED_DIAG,", "REFERENCE,",
        "PUBSUB_CATCHUP_DIAG,", "PUBSUB_CATCHUP_PROGRESS,", "PUBSUB_LATENCY_DIAG,",
    )):
        print(stripped, flush=True)
    if result_line_callback is None:
        return

    parsed_line, _ = parse_result_line(line, transport, expected_sizes)
    if parsed_line:
        line_transport, line_size, metric, value = parsed_line
        _emit_result_metric_callback(
            result_line_callback, line_transport, line_size, metric, value
        )
        return

    return


def parse_special_token(line):
    stripped = line.strip()
    if stripped.startswith("UNSUPPORTED,"):
        parts = stripped.split(",", 4)
        if len(parts) >= 4:
            return (
                "unsupported",
                parts[1].strip(),
                normalize_pattern_name(parts[2].strip()),
                parts[3].strip().lower(),
            )
    if stripped.startswith("SKIP,"):
        parts = stripped.split(",", 5)
        if len(parts) >= 5:
            reason = parts[4].strip() if len(parts) >= 5 else ""
            return (
                "skip",
                parts[1].strip(),
                normalize_pattern_name(parts[2].strip()),
                parts[3].strip().lower(),
                reason,
            )
    return None


def detect_special_status(stdout, expected_lib, expected_pattern, expected_transport):
    expected_pattern = normalize_pattern_name(expected_pattern)
    expected_transport = expected_transport.lower()
    for raw in stdout.splitlines():
        token = parse_special_token(raw)
        if not token:
            continue
        token_status = token[0]
        token_lib = token[1]
        token_pattern = token[2]
        token_transport = token[3]
        if (
            token_lib == expected_lib
            and token_pattern == expected_pattern
            and token_transport == expected_transport
        ):
            if token_status == "skip":
                reason = token[4] if len(token) > 4 else ""
                return token_status, reason
            return token_status, ""
    return "", ""


def pattern_default_clients(pattern_name, transport=None):
    if pattern_name in STREAM_VARIANT_PATTERNS:
        base = 100
        tr = (transport or "").strip().lower()
        if tr in ("tls", "ws", "wss"):
            non_tcp_cap = max(
                1, parse_env_int("PERF_STREAM_NON_TCP_CLIENTS_MAX", 10000)
            )
            return min(base, non_tcp_cap)
        return base
    return 100


def pattern_default_hwm(pattern_name):
    return 0


def pattern_default_io_threads(pattern_name):
    if pattern_name in STREAM_VARIANT_PATTERNS:
        return 4
    return max(1, parse_env_int("PERF_DEFAULT_IO_THREADS", 4))


def resolve_pattern_connect_concurrency(clients):
    if clients >= 10000:
        return 1024
    return 128


def should_warn_duplicate_metric(metric_name):
    return True


def resolve_binary_names(pattern_name):
    suffix = PATTERN_SUFFIX.get(pattern_name)
    if not suffix:
        return None
    return {
        "server": f"cpp_comp_src_{suffix}_server",
        "client": f"cpp_comp_src_{suffix}_client",
    }


def parse_ready_endpoint(line):
    stripped = line.strip()
    if not stripped.startswith("READY,"):
        return ""
    parts = stripped.split(",", 1)
    if len(parts) != 2:
        return ""
    return parts[1].strip()


def parse_control_ready_endpoint(line):
    stripped = line.strip()
    if not stripped.startswith("CONTROL_READY,"):
        return ""
    parts = stripped.split(",", 1)
    if len(parts) != 2:
        return ""
    return parts[1].strip()


def parse_client_ready_size(line):
    stripped = line.strip()
    if not stripped.startswith("CLIENT_READY,"):
        return None
    parts = stripped.split(",", 1)
    if len(parts) != 2:
        return None
    try:
        size_value = int(parts[1].strip())
    except (TypeError, ValueError):
        return None
    return size_value if size_value > 0 else None


def parse_server_start_ready_size(line):
    stripped = line.strip()
    if not stripped.startswith("SERVER_START_READY,"):
        return None
    parts = stripped.split(",", 1)
    if len(parts) != 2:
        return None
    try:
        size_value = int(parts[1].strip())
    except (TypeError, ValueError):
        return None
    return size_value if size_value > 0 else None


_STREAM_START_STATE_LOCK = threading.Lock()


def request_stream_server_start(
    server_proc,
    size_value,
    requested_sizes,
    requested_start_times=None,
    state_lock=None,
):
    if (
        size_value is None
        or not server_proc
        or not server_proc.stdin
    ):
        return False

    lock = state_lock or _STREAM_START_STATE_LOCK
    with lock:
        if size_value in requested_sizes:
            return False
        # Make an immediate server ACK observe one complete request state. Keep
        # the lock through flush so a failed write can roll that state back.
        requested_sizes.add(size_value)
        if requested_start_times is not None:
            requested_start_times[size_value] = time.monotonic()
        try:
            server_proc.stdin.write(f"START,{size_value}\n")
            server_proc.stdin.flush()
            return True
        except Exception:
            requested_sizes.discard(size_value)
            if requested_start_times is not None:
                requested_start_times.pop(size_value, None)
            return False


def forward_stream_start_ack(
    client_proc,
    line,
    pending_ready_sizes,
    requested_sizes,
    requested_start_times=None,
    state_lock=None,
):
    ready_size = parse_server_start_ready_size(line)
    if (
        ready_size is None
        or not client_proc
        or not client_proc.stdin
    ):
        return False

    lock = state_lock or _STREAM_START_STATE_LOCK
    with lock:
        if (
            ready_size not in pending_ready_sizes
            or ready_size not in requested_sizes
        ):
            return False
        try:
            client_proc.stdin.write(f"START,{ready_size}\n")
            client_proc.stdin.flush()
        except Exception:
            return False
        pending_ready_sizes.discard(ready_size)
        requested_sizes.discard(ready_size)
        if requested_start_times is not None:
            requested_start_times.pop(ready_size, None)
        return True


def parse_client_endpoint(line):
    stripped = line.strip()
    if not stripped.startswith("CLIENT_CONTROL_ENDPOINT,"):
        return None
    parts = stripped.split(",", 1)
    if len(parts) != 2:
        return None
    endpoint = parts[1].strip()
    return endpoint or None


def parse_control_connected_endpoint(line):
    stripped = line.strip()
    if not stripped.startswith("CONTROL_CONNECTED,"):
        return None
    parts = stripped.split(",", 1)
    if len(parts) != 2:
        return None
    endpoint = parts[1].strip()
    return endpoint or None


def forward_multi_phase(line, source, pattern, server, client, expected_sizes):
    """Forward one-way phase gates to the process that owns the next phase."""
    if pattern not in ("DEALER_DEALER", "PUBSUB"):
        return False
    token, separator, size_text = line.strip().partition(",")
    if not separator or token not in (
        "PHASE_DRAINED", "PHASE_COMPLETE", "PHASE_DONE", "PHASE_CATCHUP"
    ):
        return False
    if token in ("PHASE_DRAINED", "PHASE_COMPLETE"):
        size_text, separator, count_text = size_text.partition(",")
        if not separator or not count_text.isascii() or not count_text.isdecimal():
            return False
        try:
            received = int(count_text)
        except ValueError:
            return False
        if not (0 if token == "PHASE_COMPLETE" else 1) <= received <= (1 << 64) - 1:
            return False
    if token == "PHASE_DONE":
        if pattern != "PUBSUB":
            return False
        size_text, separator, phase_text = size_text.partition(",")
        if not separator or phase_text not in ("1", "3"):
            return False
    try:
        size = int(size_text)
    except ValueError:
        return False
    if size <= 0 or size not in expected_sizes:
        return False
    sender_role = "server" if pattern == "PUBSUB" else "client"
    receiver_role = "client" if sender_role == "server" else "server"
    expected_source = "server" if token == "PHASE_DONE" else receiver_role
    if source != expected_source:
        return False
    target = client if source == "server" else server
    if target is None or target.stdin is None:
        return False
    try:
        forwarded_token = "PHASE_PACED" if token == "PHASE_DRAINED" else token
        forwarded_line = f"{forwarded_token},{size}"
        if token in ("PHASE_DRAINED", "PHASE_COMPLETE"):
            forwarded_line += f",{count_text}"
        if token == "PHASE_DONE":
            forwarded_line += f",{phase_text}"
        target.stdin.write(forwarded_line + "\n")
        target.stdin.flush()
    except (BrokenPipeError, OSError, ValueError):
        return False
    return True



def multi_latency_phase_seconds(duration_seconds):
    latency_duration = parse_env_int("PERF_MULTI_LATENCY_DURATION_SECONDS", duration_seconds)
    return 2 * max(1, latency_duration)


def parse_client_done_size(line):
    stripped = line.strip()
    if not stripped.startswith("CLIENT_DONE,"):
        return None
    parts = stripped.split(",", 1)
    if len(parts) != 2:
        return None
    try:
        size_value = int(parts[1].strip())
    except (TypeError, ValueError):
        return None
    return size_value if size_value > 0 else None


def summarize_server_startup_detail(stdout_text, stderr_text, max_len=180):
    def pick_detail(text):
        if not text:
            return ""
        fallback = ""
        for raw in reversed(text.splitlines()):
            line = raw.strip()
            if not line:
                continue
            if line.startswith("READY,"):
                continue
            if not fallback:
                fallback = line
            lower = line.lower()
            if (
                "[multi-" in line
                or " t+" in line
                or "failed" in lower
                or "error" in lower
                or "timeout" in lower
            ):
                return line
        return fallback

    detail = pick_detail(stderr_text) or pick_detail(stdout_text)
    if not detail:
        return ""
    detail = detail.replace("\r", " ").replace("\n", " ").strip()
    if len(detail) > max_len:
        detail = detail[:max_len]
    return detail


def _pipe_reader(pipe, stream_name, out_queue):
    try:
        for line in iter(pipe.readline, ""):
            out_queue.put((stream_name, line))
    except Exception as exc:
        report_runner_warning(f"{stream_name}-pipe-reader", exc)
    finally:
        out_queue.put((stream_name, None))


def build_bench_cmd(binary_path, args):
    if IS_WINDOWS:
        return [binary_path] + list(args)
    if os.environ.get("PERF_TASKSET") == "1":
        return ["taskset", "-c", "1", binary_path] + list(args)
    return [binary_path] + list(args)


def stream_drain_timeout_ms():
    path = os.path.join(SCRIPT_DIR, "multi", "stream_drain_timeout_ms.txt")
    with open(path, encoding="ascii") as source:
        default_ms = int(source.read())
    override = parse_env_int("PERF_SERVER_SHUTDOWN_TIMEOUT_MS", default_ms)
    return min(default_ms, override) if override >= 0 else default_ms


def _resolve_server_timeouts(pattern_name, transport, ready_timeout_ms, shutdown_timeout_ms):
    del pattern_name, transport
    return ready_timeout_ms, shutdown_timeout_ms


def _resolve_io_threads(env, io_key, pattern_name):
    io_value = env_pair_value(env, io_key)
    if not io_value and pattern_name in STREAM_VARIANT_PATTERNS:
        if io_key == "PERF_SERVER_IO_THREADS":
            io_value = env_pair_value(env, "PERF_STREAM_SERVER_IO_THREADS")
        elif io_key == "PERF_CLIENT_IO_THREADS":
            io_value = env_pair_value(env, "PERF_STREAM_CLIENT_IO_THREADS")
    if not io_value:
        io_value = env_pair_value(env, "PERF_IO_THREADS")
    if not io_value:
        io_value = str(pattern_default_io_threads(pattern_name))
    try:
        return max(1, int(io_value))
    except (TypeError, ValueError):
        return pattern_default_io_threads(pattern_name)


def _prepare_case_env(
    lib_name,
    transport,
    sizes,
    pattern_name,
    force_stream_sizes=False,
):
    env = get_env_for_lib(lib_name)
    size_csv = ",".join(str(sz) for sz in sizes)
    set_env_pair(env, "PERF_MSG_SIZES", size_csv)
    set_env_pair(env, "PERF_PATTERN", pattern_name)
    if force_stream_sizes or pattern_name in STREAM_VARIANT_PATTERNS:
        set_env_pair(env, "PERF_STREAM_MSG_SIZES", size_csv)

    clients_value = env_pair_value(env, "PERF_CLIENTS")
    if not clients_value:
        clients_value = str(pattern_default_clients(pattern_name, transport))
    set_env_pair(env, "PERF_CLIENTS", clients_value)
    try:
        clients_int = max(1, int(clients_value))
    except ValueError:
        clients_int = pattern_default_clients(pattern_name, transport)

    connect_value = env_pair_value(env, "PERF_CONNECT_CONCURRENCY")
    if not connect_value:
        connect_value = str(resolve_pattern_connect_concurrency(clients_int))
    set_env_pair(env, "PERF_CONNECT_CONCURRENCY", connect_value)

    if pattern_name in STREAM_VARIANT_PATTERNS:
        stream_timeout_ms = parse_env_int("PERF_STREAM_TIMEOUT_MS", 0)
        if stream_timeout_ms <= 0:
            if transport in ("ws", "wss"):
                stream_timeout_ms = 20000
            else:
                stream_timeout_ms = 5000
        set_env_pair(env, "PERF_STREAM_TIMEOUT_MS", stream_timeout_ms)

    server_io_threads_int = _resolve_io_threads(
        env, "PERF_SERVER_IO_THREADS", pattern_name
    )
    client_io_threads_int = _resolve_io_threads(
        env, "PERF_CLIENT_IO_THREADS", pattern_name
    )
    return env, size_csv, clients_int, server_io_threads_int, client_io_threads_int


def run_sizes_test_stream_shared(
    server_binary_name,
    lib_name,
    transport,
    sizes,
    pattern_name,
    result_line_callback=None,
):
    if len(sizes) > 1:
        size_transition_ms = max(
            0, parse_env_int("PERF_STREAM_SIZE_TRANSITION_MS", 3000)
        )
        merged = {
            "status": "success",
            "parsed": {},
            "timed_out": False,
            "returncode": 0,
            "reason": "",
            "warnings": [],
        }
        failure_reasons = []
        for size in sizes:
            outcome = run_sizes_test_stream_shared(
                server_binary_name,
                lib_name,
                transport,
                [size],
                pattern_name,
                result_line_callback=result_line_callback,
            )
            merged["parsed"].update(outcome.get("parsed", {}) or {})
            merged["warnings"].extend(outcome.get("warnings", []) or [])
            merged["returncode"] = max(
                int(merged.get("returncode", 0) or 0),
                int(outcome.get("returncode", 0) or 0),
            )
            merged["timed_out"] = bool(merged["timed_out"] or outcome.get("timed_out"))

            status = outcome.get("status", "fail")
            if status != "success":
                merged["status"] = "fail"
                reason = (outcome.get("reason", "") or "").strip() or f"size_{size}_failed"
                failure_reasons.append(f"{size}:{reason}")

            if size_transition_ms > 0 and size != sizes[-1]:
                time.sleep(size_transition_ms / 1000.0)

        if failure_reasons:
            merged["reason"] = ";".join(failure_reasons)
        return merged

    server_binary_path = os.path.join(BUILD_DIR, server_binary_name + EXE_SUFFIX)
    shared_client_path = os.path.join(BUILD_DIR, STREAM_SHARED_CLIENT_BINARY + EXE_SUFFIX)
    if not os.path.exists(server_binary_path) or not os.path.exists(shared_client_path):
        return {
            "status": "fail",
            "parsed": {},
            "timed_out": False,
            "returncode": -1,
            "reason": "missing_stream_shared_binaries",
            "warnings": [],
        }

    duration_seconds = max(1, parse_env_int("PERF_DURATION_SECONDS", 5))
    timeout_override = parse_env_int("PERF_TIMEOUT_SECONDS", 0)
    if timeout_override > 0:
        timeout_sec = timeout_override
    else:
        timeout_sec = max(60, duration_seconds * max(1, len(sizes)) * 4 + 30)
        timeout_sec += multi_latency_phase_seconds(duration_seconds) * max(1, len(sizes))
    ready_timeout_ms = max(0, parse_env_int("PERF_SERVER_READY_TIMEOUT_MS", 10000))
    connect_ready_timeout_ms = max(
        0, parse_env_int("PERF_MULTI_CONNECT_READY_TIMEOUT_MS", 10000)
    )
    shutdown_timeout_ms = max(
        0,
        parse_env_int("PERF_SERVER_SHUTDOWN_TIMEOUT_MS", DEFAULT_SERVER_SHUTDOWN_TIMEOUT_MS),
    )
    ready_timeout_ms, shutdown_timeout_ms = _resolve_server_timeouts(
        pattern_name, transport, ready_timeout_ms, shutdown_timeout_ms
    )
    drain_timeout_ms = stream_drain_timeout_ms()
    # Give the server time to observe STOP in its poll loop and exit.
    shutdown_grace_ms = max(shutdown_timeout_ms, drain_timeout_ms + 1000)
    bind_port = max(0, parse_env_int("PERF_SERVER_BIND_PORT", 0))
    expected_sizes = set(sizes)

    (
        env,
        size_csv,
        clients_int,
        server_io_threads_int,
        client_io_threads_int,
    ) = _prepare_case_env(
        lib_name,
        transport,
        sizes,
        pattern_name,
        force_stream_sizes=True,
    )

    set_env_pair(env, "PERF_SERVER_READY_TIMEOUT_MS", ready_timeout_ms)
    set_env_pair(env, "PERF_SERVER_SHUTDOWN_TIMEOUT_MS", shutdown_timeout_ms)
    set_env_pair(env, "PERF_SERVER_BIND_PORT", bind_port)
    server_cmd = build_bench_cmd(
        server_binary_path, [lib_name, transport, str(sizes[0] if sizes else 64)]
    )
    shared_client_args = [
        "--transport",
        transport,
        "--pattern",
        pattern_name,
        "--sizes",
        size_csv,
        "--runs",
        "1",
        "--duration",
        str(duration_seconds),
        "--completion-wait-ms",
        str(max(1000, shutdown_timeout_ms)),
        "--ccu",
        str(clients_int),
        "--io-threads",
        str(client_io_threads_int),
        "--print-perf-result",
        "1",
        "--send-stop-token",
        "0",
        "--start-gate",
        "1",
    ]
    client_cmd = build_bench_cmd(shared_client_path, shared_client_args)
    server_env = env.copy()
    client_env = env.copy()
    server_env["PERF_MULTI_COMPONENT"] = "server"
    client_env["PERF_MULTI_COMPONENT"] = "client"
    set_env_pair(server_env, "PERF_SERVER_SHUTDOWN_TIMEOUT_MS", drain_timeout_ms)
    server_env["PERF_MULTI_TRANSPORT"] = transport
    client_env["PERF_MULTI_TRANSPORT"] = transport
    set_env_pair(server_env, "PERF_IO_THREADS", server_io_threads_int)
    set_env_pair(client_env, "PERF_IO_THREADS", client_io_threads_int)
    if pattern_name == "PUBSUB":
        set_env_pair(client_env, "PERF_WAIT_SERVER_STOP_AFTER_CLIENT_DONE", 1)
    server_proc = None
    close_server_sampler = None
    capture_limit = resolve_output_capture_limit()
    server_stdout_buffer = BoundedTextBuffer(capture_limit)
    server_stderr_buffer = BoundedTextBuffer(capture_limit)
    server_failure_reason = ""
    out_queue = queue.Queue()
    reader_threads = []
    debug_transitions = os.getenv("PERF_DEBUG_TRANSITIONS") is not None
    # No pattern currently runs over a control-plane connection; keep the
    # flag (rather than deleting every branch it guards) so a future
    # control-plane pattern can flip it back on without re-deriving the
    # surrounding wiring.
    use_control_plane = False
    control_connected = [not use_control_plane]
    pending_ready_sizes = set()
    requested_start_sizes = set()
    requested_start_times = {}
    stream_start_state_lock = threading.Lock()
    stream_handshake_errors = []
    pending_phase_active_sizes = set()
    client_proc = [None]
    client_started_at = [None]
    client_ready_seen = [False]

    def stop_stream_client(warning_label):
        if not client_proc[0] or not client_proc[0].stdin:
            return
        try:
            client_proc[0].stdin.write("STOP\n")
            client_proc[0].stdin.flush()
        except Exception as exc:
            report_runner_warning(warning_label, exc)

    def maybe_send_phase_active(size_value):
        try:
            size_int = int(size_value)
        except (TypeError, ValueError):
            return False
        if size_int <= 0:
            return False
        if not client_proc[0] or not client_proc[0].stdin:
            pending_phase_active_sizes.add(size_int)
            return False
        try:
            client_proc[0].stdin.write(f"PHASE_ACTIVE,{size_int}\n")
            client_proc[0].stdin.flush()
            pending_phase_active_sizes.discard(size_int)
            return True
        except Exception as exc:
            report_runner_warning("send-phase-active", exc)
            pending_phase_active_sizes.add(size_int)
            return False

    def flush_pending_phase_active():
        if not pending_phase_active_sizes:
            return
        for size_int in list(pending_phase_active_sizes):
            maybe_send_phase_active(size_int)

    def append_server_stdout_line(line):
        server_stdout_buffer.append(line)
        emit_auto_hwm_detail_line(line)
        server_ready_size = parse_server_start_ready_size(line)
        if line.strip().startswith("SERVER_START_READY,") and server_ready_size is None:
            stream_handshake_errors.append("server_start_ready_malformed")
            stop_stream_client("stop-client-after-malformed-start-ack")
            return
        if server_ready_size is not None:
            if not forward_stream_start_ack(
                client_proc[0],
                line,
                pending_ready_sizes,
                requested_start_sizes,
                requested_start_times,
                stream_start_state_lock,
            ):
                stream_handshake_errors.append(
                    f"server_start_ready_mismatch_{server_ready_size}"
                )
                stop_stream_client("stop-client-after-bad-start-ack")
        if pattern_name == "PUBSUB" and line.startswith("PHASE_ACTIVE,"):
            try:
                phase_size = int(line.split(",", 1)[1])
            except (TypeError, ValueError, IndexError):
                phase_size = 0
            if phase_size > 0:
                pending_phase_active_sizes.add(phase_size)
                maybe_send_phase_active(phase_size)
        if use_control_plane and parse_control_connected_endpoint(line):
            control_connected[0] = True
            try:
                if client_proc[0] and client_proc[0].stdin:
                    client_proc[0].stdin.write(line)
                    client_proc[0].stdin.flush()
            except Exception as exc:
                report_runner_warning("forward-control-connected", exc)
        emit_result_metrics_from_line(
            line, transport, expected_sizes, result_line_callback
        )

    def append_server_stderr_line(line):
        nonlocal server_failure_reason
        if not server_failure_reason:
            server_failure_reason = STREAM_FAILURE_LINES.get(line.rstrip("\n"), "")
        server_stderr_buffer.append(line)
        if debug_transitions:
            sys.stderr.write(f"[server] {line}")

    def stop_server():
        nonlocal server_proc
        if not server_proc:
            return
        if server_proc.poll() is None:
            try:
                if server_proc.stdin:
                    try:
                        server_proc.stdin.write("STOP\n")
                        server_proc.stdin.flush()
                    except Exception as exc:
                        report_runner_warning("server-stop-write", exc)
                    try:
                        server_proc.stdin.close()
                    except Exception as exc:
                        report_runner_warning("server-stdin-close", exc)
            except Exception as exc:
                report_runner_warning("server-stop", exc)
            wait_sec = shutdown_grace_ms / 1000.0
            try:
                server_proc.wait(timeout=wait_sec)
            except subprocess.TimeoutExpired:
                try:
                    server_proc.terminate()
                except Exception as exc:
                    report_runner_warning("server-terminate", exc)
                try:
                    server_proc.wait(timeout=max(1.0, wait_sec))
                except Exception as exc:
                    report_runner_warning("server-terminate-wait", exc)
                    try:
                        server_proc.kill()
                    except Exception as kill_exc:
                        report_runner_warning("server-kill", kill_exc)
                    try:
                        server_proc.wait(timeout=2)
                    except Exception as wait_exc:
                        report_runner_warning("server-kill-wait", wait_exc)

    def drain_server_output():
        for t in reader_threads:
            try:
                t.join(timeout=1.0)
            except Exception as exc:
                report_runner_warning("reader-thread-join", exc)

        while True:
            try:
                stream_name, line = out_queue.get_nowait()
            except queue.Empty:
                break
            if line is None:
                continue
            if stream_name == "stdout":
                append_server_stdout_line(line)
            else:
                append_server_stderr_line(line)

    def pump_server_output_nonblocking():
        while True:
            try:
                stream_name, line = out_queue.get_nowait()
            except queue.Empty:
                break
            if line is None:
                continue
            if stream_name == "stdout":
                append_server_stdout_line(line)
            else:
                append_server_stderr_line(line)

    try:
        server_proc = subprocess.Popen(
            server_cmd,
            env=server_env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        reader_threads = [
            threading.Thread(
                target=_pipe_reader,
                args=(server_proc.stdout, "stdout", out_queue),
                daemon=True,
            ),
            threading.Thread(
                target=_pipe_reader,
                args=(server_proc.stderr, "stderr", out_queue),
                daemon=True,
            ),
        ]
        for t in reader_threads:
            t.start()

        endpoint = ""
        control_endpoint = ""
        early_status = ""
        early_reason = ""
        ready_deadline = time.monotonic() + (ready_timeout_ms / 1000.0)
        while (
            not endpoint or (use_control_plane and not control_endpoint)
        ) and time.monotonic() <= ready_deadline:
            try:
                stream_name, line = out_queue.get(timeout=0.05)
            except queue.Empty:
                if server_proc.poll() is not None:
                    break
                continue
            if line is None:
                continue
            if stream_name == "stdout":
                append_server_stdout_line(line)
                token = parse_special_token(line)
                if token:
                    token_status = token[0]
                    token_lib = token[1]
                    token_pattern = token[2]
                    token_transport = token[3]
                    if (
                        token_lib == lib_name
                        and token_pattern == pattern_name
                        and token_transport == transport
                    ):
                        early_status = token_status
                        early_reason = token[4] if len(token) > 4 else token_status
                        break
                parsed_ep = parse_ready_endpoint(line)
                if parsed_ep:
                    endpoint = parsed_ep
                parsed_ctrl_ep = parse_control_ready_endpoint(line)
                if use_control_plane and parsed_ctrl_ep:
                    control_endpoint = parsed_ctrl_ep
            else:
                append_server_stderr_line(line)

        if early_status in ("unsupported", "skip"):
            stop_server()
            drain_server_output()
            return {
                "status": early_status,
                "parsed": {},
                "timed_out": False,
                "returncode": 0,
                "reason": early_reason or early_status,
                "warnings": [],
            }

        if not endpoint or (use_control_plane and not control_endpoint):
            pump_server_output_nonblocking()
            was_running_before_stop = server_proc and server_proc.poll() is None
            stop_server()
            drain_server_output()
            reason = "server_ready_timeout"
            if (
                server_proc
                and not was_running_before_stop
                and server_proc.poll() is not None
            ):
                reason = f"server_exit_before_ready_{server_proc.returncode}"
            startup_detail = summarize_server_startup_detail(
                server_stdout_buffer.text(), server_stderr_buffer.text()
            )
            if startup_detail:
                reason = f"{reason}::{startup_detail}"
            if server_proc.returncode not in (0, None) and server_failure_reason:
                reason = server_failure_reason
            return {
                "status": "fail",
                "parsed": {},
                "timed_out": False,
                "returncode": server_proc.returncode if server_proc else -1,
                "reason": reason,
                "warnings": [],
            }

        final_size = sizes[-1] if sizes else fallback_size
        close_server_sampler = lambda: None

        def maybe_send_size_start(size_value):
            if size_value is None:
                return
            if use_control_plane and not control_connected[0]:
                return
            if request_stream_server_start(
                server_proc,
                size_value,
                requested_start_sizes,
                requested_start_times,
                stream_start_state_lock,
            ):
                return
            with stream_start_state_lock:
                request_is_pending = size_value in requested_start_sizes
            if not request_is_pending:
                stream_handshake_errors.append(
                    f"server_start_request_failed_{size_value}"
                )
                stop_stream_client("stop-client-after-start-request-failure")

        def expire_server_start_requests():
            if stream_handshake_errors:
                return
            now = time.monotonic()
            timeout_seconds = max(1, connect_ready_timeout_ms) / 1000.0
            with stream_start_state_lock:
                expired = [
                    size_value
                    for size_value, requested_at in requested_start_times.items()
                    if now - requested_at >= timeout_seconds
                ]
            if not expired:
                return
            stream_handshake_errors.append(
                f"server_start_ready_timeout_{expired[0]}"
            )
            stop_stream_client("stop-client-after-start-timeout")

        def wait_for_control_connected_forward(timeout_ms):
            if not use_control_plane or control_connected[0]:
                return True
            deadline = time.monotonic() + (max(1, timeout_ms) / 1000.0)
            while time.monotonic() < deadline and not control_connected[0]:
                try:
                    stream_name, queued_line = out_queue.get(timeout=0.02)
                except queue.Empty:
                    if server_proc.poll() is not None:
                        break
                    continue
                if queued_line is None:
                    continue
                if stream_name == "stdout":
                    append_server_stdout_line(queued_line)
                else:
                    append_server_stderr_line(queued_line)
            return control_connected[0]

        def on_client_stdout_line(line):
            pump_server_output_nonblocking()
            emit_auto_hwm_detail_line(line)
            client_endpoint = parse_client_endpoint(line)
            if use_control_plane and client_endpoint:
                try:
                    if server_proc.stdin:
                        server_proc.stdin.write(
                            f"CONNECT_CONTROL,{client_endpoint}\n"
                        )
                        server_proc.stdin.flush()
                except Exception as exc:
                    report_runner_warning("send-connect-control", exc)
                if not wait_for_control_connected_forward(ready_timeout_ms):
                    report_runner_warning(
                        "control-connected-forward",
                        TimeoutError("server did not emit CONTROL_CONNECTED"),
                    )
                return
            ready_size = parse_client_ready_size(line)
            if line.strip().startswith("CLIENT_READY,"):
                if ready_size is None or ready_size not in expected_sizes:
                    stream_handshake_errors.append("client_ready_size_mismatch")
                    stop_stream_client("stop-client-after-ready-mismatch")
                    return
                client_ready_seen[0] = True
                with stream_start_state_lock:
                    pending_ready_sizes.add(ready_size)
                maybe_send_size_start(ready_size)
                return
            emit_result_metrics_from_line(
                line, transport, expected_sizes, result_line_callback
            )
            with stream_start_state_lock:
                next_pending_size = next(iter(pending_ready_sizes), None)
            if control_connected[0] and next_pending_size is not None:
                maybe_send_size_start(next_pending_size)

        def on_client_sample(_sample_cpu, _sample_mem):
            pump_server_output_nonblocking()
            if (
                not client_ready_seen[0]
                and not stream_handshake_errors
                and client_started_at[0] is not None
                and time.monotonic() - client_started_at[0]
                >= max(1, connect_ready_timeout_ms) / 1000.0
            ):
                stream_handshake_errors.append("client_ready_timeout")
                stop_stream_client("stop-client-after-ready-timeout")
            with stream_start_state_lock:
                start_request_pending = bool(requested_start_sizes)
            if (
                start_request_pending
                and not stream_handshake_errors
                and server_proc.poll() is not None
            ):
                stream_handshake_errors.append("server_exit_before_start_ready")
                stop_stream_client("stop-client-after-server-exit")
            expire_server_start_requests()
            with stream_start_state_lock:
                next_pending_size = next(iter(pending_ready_sizes), None)
            if control_connected[0] and next_pending_size is not None:
                maybe_send_size_start(next_pending_size)

        client_run_cmd = client_cmd + ["--endpoint", endpoint]
        if use_control_plane:
            client_run_cmd = client_run_cmd + [
                "--control-endpoint",
                control_endpoint,
            ]
        sampled = run_command_with_metrics(
            client_run_cmd,
            client_env,
            timeout_sec,
            on_stdout_line=on_client_stdout_line,
            on_sample=on_client_sample,
            on_process_start=lambda proc: (
                client_proc.__setitem__(0, proc),
                client_started_at.__setitem__(0, time.monotonic()),
            ),
        )
        pump_server_output_nonblocking()
        client_stdout = sampled.get("stdout", "") or ""
        client_stderr = sampled.get("stderr", "") or ""
        if debug_transitions and client_stderr:
            sys.stderr.write(client_stderr)
        progress_meta = {
            "server_endpoint": endpoint,
            "client_stderr": client_stderr,
        }
        if use_control_plane:
            progress_meta["server_control_endpoint"] = control_endpoint

        stop_server()
        drain_server_output()
        server_rc = server_proc.returncode if server_proc else 0

        combined_stdout = server_stdout_buffer.text() + client_stdout
        combined_stderr = server_stderr_buffer.text() + client_stderr
        stderr_lower = combined_stderr.lower()

        parsed = {}
        warnings = []
        for line in combined_stdout.splitlines():
            parsed_line, warning = parse_result_line(line, transport, expected_sizes)
            if warning:
                warnings.append(warning)
            if not parsed_line:
                continue

            line_transport, line_size, metric, value = parsed_line
            key = f"{line_transport}|{line_size}|{metric}"
            if key in parsed:
                if should_warn_duplicate_metric(metric):
                    warnings.append(
                        "duplicate RESULT metric detected; keeping last value: "
                        f"{pattern_name} {transport} {line_size}B {metric}"
                    )
            parsed[key] = value

        token_status, token_reason = detect_special_status(
            combined_stdout, lib_name, pattern_name, transport
        )

        with stream_start_state_lock:
            start_barrier_incomplete = bool(
                pending_ready_sizes or requested_start_sizes
            )
        reason = ""
        timed_out = False
        returncode = sampled.get("returncode", -1)
        if server_rc not in (0, None) and server_failure_reason:
            reason = server_failure_reason
            parsed.clear()
            returncode = server_rc
        elif stream_handshake_errors or start_barrier_incomplete:
            reason = (
                stream_handshake_errors[0]
                if stream_handshake_errors
                else "stream_start_barrier_incomplete"
            )
            timed_out = bool(sampled.get("timed_out", False))
        elif sampled.get("timed_out", False):
            reason = "timeout"
            timed_out = True
        elif sampled.get("returncode", 0) != 0:
            # Server protocol lines in client output are diagnostic noise.
            detail = summarize_server_startup_detail(
                *(
                    "\n".join(
                        line for line in output.splitlines()
                        if line.strip() not in STREAM_FAILURE_LINES
                    )
                    for output in (client_stdout, client_stderr)
                )
            )
            reason = f"non_zero_exit_{returncode}"
            if detail:
                reason = f"{reason}_{detail}"
        elif server_rc not in (0, None):
            detail = summarize_server_startup_detail(
                server_stdout_buffer.text(), server_stderr_buffer.text()
            )
            reason = f"server_non_zero_exit_{server_rc}"
            if detail:
                reason = f"{reason}::{detail}"
            returncode = server_rc

        if reason:
            return {
                "status": "fail",
                "parsed": parsed,
                "timed_out": timed_out,
                "returncode": returncode,
                "reason": reason,
                "warnings": warnings,
                **progress_meta,
            }

        if parsed:
            return {
                "status": "success",
                "parsed": parsed,
                "timed_out": False,
                "returncode": 0,
                "reason": "",
                "warnings": warnings,
                **progress_meta,
            }
        if token_status in ("unsupported", "skip"):
            return {
                "status": token_status,
                "parsed": {},
                "timed_out": False,
                "returncode": 0,
                "reason": token_reason if token_reason else token_status,
                "warnings": warnings,
                **progress_meta,
            }
        if "protocol not supported" in stderr_lower:
            return {
                "status": "unsupported",
                "parsed": {},
                "timed_out": False,
                "returncode": 0,
                "reason": "unsupported",
                "warnings": warnings,
                **progress_meta,
            }
        return {
            "status": "fail",
            "parsed": {},
            "timed_out": False,
            "returncode": sampled.get("returncode", -1),
            "reason": "no_data",
            "warnings": warnings,
            **progress_meta,
        }
    except Exception as exc:
        stop_server()
        return {
            "status": "fail",
            "parsed": {},
            "timed_out": False,
            "returncode": -1,
            "reason": f"exception:{exc}",
            "warnings": [f"exception:{exc}"],
        }
    finally:
        if close_server_sampler is not None:
            close_server_sampler()

    return {
        "status": "fail",
        "parsed": {},
        "timed_out": False,
        "returncode": -1,
        "reason": "no_data",
        "warnings": [],
    }


def run_sizes_test_split(
    server_binary_name,
    client_binary_name,
    lib_name,
    transport,
    sizes,
    pattern_name,
    result_line_callback=None,
    extra_env=None,
):
    server_binary_path = os.path.join(BUILD_DIR, server_binary_name + EXE_SUFFIX)
    client_binary_path = os.path.join(BUILD_DIR, client_binary_name + EXE_SUFFIX)
    fallback_size = sizes[0] if sizes else 64
    duration_seconds = max(1, parse_env_int("PERF_DURATION_SECONDS", 5))
    timeout_override = parse_env_int("PERF_TIMEOUT_SECONDS", 0)
    if timeout_override > 0:
        timeout_sec = timeout_override
    else:
        size_count = max(1, len(sizes))
        has_large_payload = any(sz >= 131072 for sz in sizes)
        is_secure_transport = transport in ("tls", "wss")
        if pattern_name == "DEALER_DEALER":
            # DEALER_DEALER recv sweeps can spend a long time draining and
            # shutting down after the first size finishes. Keep a larger
            # budget here so a 64 -> 256 sweep can complete without the
            # wrapper timing out before the next isolated case starts.
            timeout_sec = max(240, duration_seconds * size_count * 12 + 120)
        elif is_secure_transport and has_large_payload:
            timeout_sec = max(240, duration_seconds * size_count * 12 + 60)
        else:
            timeout_sec = max(45, duration_seconds * size_count * 3 + 20)
        timeout_sec += multi_latency_phase_seconds(duration_seconds) * size_count
        if pattern_name == "PUBSUB":
            # PERF_MULTI_TEST_POLICY.md §5.1: allow both receive drains per size.
            timeout_sec += 120 * size_count

    ready_timeout_ms = max(0, parse_env_int("PERF_SERVER_READY_TIMEOUT_MS", 10000))
    shutdown_timeout_ms = max(
        0,
        parse_env_int("PERF_SERVER_SHUTDOWN_TIMEOUT_MS", DEFAULT_SERVER_SHUTDOWN_TIMEOUT_MS),
    )
    ready_timeout_ms, shutdown_timeout_ms = _resolve_server_timeouts(
        pattern_name, transport, ready_timeout_ms, shutdown_timeout_ms
    )
    bind_port = max(0, parse_env_int("PERF_SERVER_BIND_PORT", 0))
    expected_sizes = set(sizes)

    (
        env,
        size_csv,
        clients_int,
        server_io_threads_int,
        client_io_threads_int,
    ) = _prepare_case_env(
        lib_name,
        transport,
        sizes,
        pattern_name,
    )

    set_env_pair(env, "PERF_SERVER_READY_TIMEOUT_MS", ready_timeout_ms)
    set_env_pair(env, "PERF_SERVER_SHUTDOWN_TIMEOUT_MS", shutdown_timeout_ms)
    set_env_pair(env, "PERF_SERVER_BIND_PORT", bind_port)
    server_cmd = build_bench_cmd(
        server_binary_path, [lib_name, transport, str(fallback_size)]
    )
    client_cmd = build_bench_cmd(
        client_binary_path, [lib_name, transport, str(fallback_size)]
    )
    server_env = env.copy()
    client_env = env.copy()
    server_env["PERF_MULTI_COMPONENT"] = "server"
    client_env["PERF_MULTI_COMPONENT"] = "client"
    server_env["PERF_MULTI_TRANSPORT"] = transport
    client_env["PERF_MULTI_TRANSPORT"] = transport
    if extra_env:
        for key, value in extra_env.items():
            server_env[str(key)] = str(value)
            client_env[str(key)] = str(value)
    set_env_pair(server_env, "PERF_IO_THREADS", server_io_threads_int)
    set_env_pair(client_env, "PERF_IO_THREADS", client_io_threads_int)
    if pattern_name == "DEALER_DEALER":
        set_env_pair(client_env, "PERF_WAIT_SERVER_STOP_AFTER_CLIENT_DONE", 1)

    server_proc = None
    close_server_sampler = None
    capture_limit = resolve_output_capture_limit()
    server_stdout_buffer = BoundedTextBuffer(capture_limit)
    server_stderr_buffer = BoundedTextBuffer(capture_limit)
    out_queue = queue.Queue()
    reader_threads = []
    debug_transitions = os.getenv("PERF_DEBUG_TRANSITIONS") is not None
    # No pattern currently runs over a control-plane connection; keep the
    # flag (rather than deleting every branch it guards) so a future
    # control-plane pattern can flip it back on without re-deriving the
    # surrounding wiring.
    use_control_plane = False
    control_connected = [not use_control_plane]
    pending_ready_sizes = set()
    pending_phase_active_sizes = set()
    client_proc = [None]
    server_result_metrics = set()
    dealer_dealer_completed_sizes = set()

    def maybe_release_dealer_dealer_client():
        if pattern_name != "DEALER_DEALER" or not expected_sizes:
            return
        for size_value in expected_sizes:
            if size_value not in dealer_dealer_completed_sizes:
                return
            for metric_name in REQUIRED_RESULT_METRICS:
                if (size_value, metric_name) not in server_result_metrics:
                    return
        try:
            if client_proc[0] and client_proc[0].stdin:
                client_proc[0].stdin.write("STOP\n")
                client_proc[0].stdin.flush()
        except (BrokenPipeError, OSError, ValueError):
            pass
        except Exception as exc:
            report_runner_warning("dealer-dealer-client-release", exc)

    def maybe_send_phase_active(size_value):
        try:
            size_int = int(size_value)
        except (TypeError, ValueError):
            return False
        if size_int <= 0:
            return False
        if not client_proc[0] or not client_proc[0].stdin:
            pending_phase_active_sizes.add(size_int)
            return False
        try:
            client_proc[0].stdin.write(f"PHASE_ACTIVE,{size_int}\n")
            client_proc[0].stdin.flush()
            pending_phase_active_sizes.discard(size_int)
            return True
        except Exception as exc:
            report_runner_warning("send-phase-active", exc)
            pending_phase_active_sizes.add(size_int)
            return False

    def flush_pending_phase_active():
        if not pending_phase_active_sizes:
            return
        for size_int in list(pending_phase_active_sizes):
            maybe_send_phase_active(size_int)

    def append_server_stdout_line(line):
        server_stdout_buffer.append(line)
        emit_auto_hwm_detail_line(line)
        if pattern_name in ("DEALER_DEALER", "PUBSUB"):
            forward_multi_phase(
                line, "server", pattern_name, server_proc,
                client_proc[0], expected_sizes,
            )
        if pattern_name == "DEALER_DEALER" and line.startswith("PHASE_COMPLETE,"):
            try:
                dealer_dealer_completed_sizes.add(int(line.split(",", 2)[1]))
            except (ValueError, IndexError):
                pass
            maybe_release_dealer_dealer_client()
        if pattern_name in ("PUBSUB", "DEALER_DEALER") and line.startswith("PHASE_ACTIVE,"):
            try:
                phase_size = int(line.split(",", 1)[1])
            except (TypeError, ValueError, IndexError):
                phase_size = 0
            if phase_size > 0:
                pending_phase_active_sizes.add(phase_size)
                maybe_send_phase_active(phase_size)
        if use_control_plane and parse_control_connected_endpoint(line):
            control_connected[0] = True
            try:
                if client_proc[0] and client_proc[0].stdin:
                    client_proc[0].stdin.write(line)
                    client_proc[0].stdin.flush()
            except Exception as exc:
                report_runner_warning("forward-control-connected", exc)
        emit_result_metrics_from_line(
            line, transport, expected_sizes, result_line_callback
        )
        if pattern_name == "DEALER_DEALER":
            parsed_line, _warning = parse_result_line(
                line, transport, expected_sizes
            )
            if parsed_line:
                line_transport, line_size, metric, _value = parsed_line
                if line_transport == transport and line_size in expected_sizes:
                    server_result_metrics.add((line_size, metric))
                    maybe_release_dealer_dealer_client()

    def stop_client():
        # PERF_MULTI_TEST_POLICY.md:381 — request/reply client teardown STOP,
        # sent only after the server exit is confirmed.
        proc = client_proc[0]
        if not proc or proc.poll() is not None or not proc.stdin:
            return
        try:
            proc.stdin.write("STOP\n")
            proc.stdin.flush()
        except (BrokenPipeError, OSError, ValueError):
            pass
        except Exception as exc:
            report_runner_warning("client-stop-write", exc)

    def stop_server():
        nonlocal server_proc
        if not server_proc:
            return
        if server_proc.poll() is None:
            try:
                if server_proc.stdin:
                    try:
                        server_proc.stdin.write("STOP\n")
                        server_proc.stdin.flush()
                    except Exception as exc:
                        report_runner_warning("server-stop-write", exc)
                    try:
                        server_proc.stdin.close()
                    except Exception as exc:
                        report_runner_warning("server-stdin-close", exc)
            except Exception as exc:
                report_runner_warning("server-stop", exc)
            wait_sec = shutdown_timeout_ms / 1000.0
            if wait_sec <= 0:
                wait_sec = 0.1
            try:
                server_proc.wait(timeout=wait_sec)
            except subprocess.TimeoutExpired:
                try:
                    server_proc.terminate()
                except Exception as exc:
                    report_runner_warning("server-terminate", exc)
                try:
                    server_proc.wait(timeout=max(1.0, wait_sec))
                except Exception as exc:
                    report_runner_warning("server-terminate-wait", exc)
                    try:
                        server_proc.kill()
                    except Exception as kill_exc:
                        report_runner_warning("server-kill", kill_exc)
                    try:
                        server_proc.wait(timeout=2)
                    except Exception as wait_exc:
                        report_runner_warning("server-kill-wait", wait_exc)

    def drain_server_output():
        for t in reader_threads:
            try:
                t.join(timeout=1.0)
            except Exception as exc:
                report_runner_warning("reader-thread-join", exc)

        while True:
            try:
                stream_name, line = out_queue.get_nowait()
            except queue.Empty:
                break
            if line is None:
                continue
            if stream_name == "stdout":
                append_server_stdout_line(line)
            else:
                server_stderr_buffer.append(line)
                if debug_transitions:
                    sys.stderr.write(f"[server] {line}")

    def pump_server_output_nonblocking():
        while True:
            try:
                stream_name, line = out_queue.get_nowait()
            except queue.Empty:
                break
            if line is None:
                continue
            if stream_name == "stdout":
                append_server_stdout_line(line)
            else:
                server_stderr_buffer.append(line)
                if debug_transitions:
                    sys.stderr.write(f"[server] {line}")

    try:
        server_proc = subprocess.Popen(
            server_cmd,
            env=server_env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        reader_threads = [
            threading.Thread(
                target=_pipe_reader,
                args=(server_proc.stdout, "stdout", out_queue),
                daemon=True,
            ),
            threading.Thread(
                target=_pipe_reader,
                args=(server_proc.stderr, "stderr", out_queue),
                daemon=True,
            ),
        ]
        for t in reader_threads:
            t.start()

        endpoint = ""
        control_endpoint = ""
        early_status = ""
        early_reason = ""
        ready_deadline = time.monotonic() + (ready_timeout_ms / 1000.0)
        while (
            not endpoint or (use_control_plane and not control_endpoint)
        ) and time.monotonic() <= ready_deadline:
            try:
                stream_name, line = out_queue.get(timeout=0.05)
            except queue.Empty:
                if server_proc.poll() is not None:
                    break
                continue
            if line is None:
                continue
            if stream_name == "stdout":
                append_server_stdout_line(line)
                token = parse_special_token(line)
                if token:
                    token_status = token[0]
                    token_lib = token[1]
                    token_pattern = token[2]
                    token_transport = token[3]
                    if (
                        token_lib == lib_name
                        and token_pattern == pattern_name
                        and token_transport == transport
                    ):
                        early_status = token_status
                        early_reason = token[4] if len(token) > 4 else token_status
                        break
                parsed_ep = parse_ready_endpoint(line)
                if parsed_ep:
                    endpoint = parsed_ep
                parsed_ctrl_ep = parse_control_ready_endpoint(line)
                if use_control_plane and parsed_ctrl_ep:
                    control_endpoint = parsed_ctrl_ep
            else:
                server_stderr_buffer.append(line)

        if early_status in ("unsupported", "skip"):
            stop_server()
            drain_server_output()
            return {
                "status": early_status,
                "parsed": {},
                "timed_out": False,
                "returncode": 0,
                "reason": early_reason or early_status,
                "warnings": [],
            }

        if not endpoint or (use_control_plane and not control_endpoint):
            pump_server_output_nonblocking()
            was_running_before_stop = server_proc and server_proc.poll() is None
            stop_server()
            drain_server_output()
            reason = "server_ready_timeout"
            if (
                server_proc
                and not was_running_before_stop
                and server_proc.poll() is not None
            ):
                reason = f"server_exit_before_ready_{server_proc.returncode}"
            startup_detail = summarize_server_startup_detail(
                server_stdout_buffer.text(), server_stderr_buffer.text()
            )
            if startup_detail:
                reason = f"{reason}::{startup_detail}"
            return {
                "status": "fail",
                "parsed": {},
                "timed_out": False,
                "returncode": server_proc.returncode if server_proc else -1,
                "reason": reason,
                "warnings": [],
            }

        final_size = sizes[-1] if sizes else fallback_size
        close_server_sampler = lambda: None
        stop_requested_sizes = set()

        def maybe_send_size_start(size_value):
            if size_value is None:
                return
            if use_control_plane and not control_connected[0]:
                return
            try:
                if server_proc.stdin:
                    server_proc.stdin.write(f"START,{size_value}\n")
                    server_proc.stdin.flush()
                sent_to_client = False
                if client_proc[0] and client_proc[0].stdin:
                    client_proc[0].stdin.write(f"START,{size_value}\n")
                    client_proc[0].stdin.flush()
                    sent_to_client = True
                if sent_to_client:
                    pending_ready_sizes.discard(size_value)
                    flush_pending_phase_active()
            except Exception as exc:
                report_runner_warning("send-size-start", exc)

        def wait_for_control_connected_forward(timeout_ms):
            if not use_control_plane or control_connected[0]:
                return True
            deadline = time.monotonic() + (max(1, timeout_ms) / 1000.0)
            while time.monotonic() < deadline and not control_connected[0]:
                try:
                    stream_name, queued_line = out_queue.get(timeout=0.02)
                except queue.Empty:
                    if server_proc.poll() is not None:
                        break
                    continue
                if queued_line is None:
                    continue
                if stream_name == "stdout":
                    append_server_stdout_line(queued_line)
                else:
                    server_stderr_buffer.append(queued_line)
                    if debug_transitions:
                        sys.stderr.write(f"[server] {queued_line}")
            return control_connected[0]

        def wait_for_server_result_lines():
            # DEALER_DEALER is the only multi pattern whose server is the
            # measuring receiver; STOP must not be sent until all of the
            # server's RESULT metrics for every size are captured. Mirrors the
            # C reference (bindings/c/perf/run_comparison.py:2645-2691, called
            # at 2815) so cpp does not race STOP ahead of the server metrics.
            if normalize_pattern_name(pattern_name) != "DEALER_DEALER":
                return
            if not expected_sizes:
                return

            deadline = time.monotonic() + max(
                0.1, timeout_sec, shutdown_timeout_ms / 1000.0
            )

            def has_expected_results():
                seen = set()
                for buffered_line in server_stdout_buffer.text().splitlines():
                    parsed_line, _warning = parse_result_line(
                        buffered_line, transport, expected_sizes
                    )
                    if not parsed_line:
                        continue
                    line_transport, line_size, metric, _value = parsed_line
                    if line_transport == transport and line_size in expected_sizes:
                        seen.add((line_size, metric))
                for size_value in expected_sizes:
                    for metric_name in REQUIRED_RESULT_METRICS:
                        if (size_value, metric_name) not in seen:
                            return False
                return True

            while (
                server_proc
                and server_proc.poll() is None
                and time.monotonic() < deadline
            ):
                pump_server_output_nonblocking()
                if has_expected_results():
                    return
                try:
                    stream_name, line = out_queue.get(timeout=0.02)
                except queue.Empty:
                    continue
                if line is None:
                    continue
                if stream_name == "stdout":
                    append_server_stdout_line(line)
                else:
                    server_stderr_buffer.append(line)
                    if debug_transitions:
                        sys.stderr.write(f"[server] {line}")

        def on_client_stdout_line(line):
            pump_server_output_nonblocking()
            emit_auto_hwm_detail_line(line)
            if pattern_name in ("DEALER_DEALER", "PUBSUB"):
                forward_multi_phase(
                    line, "client", pattern_name, server_proc,
                    client_proc[0], expected_sizes,
                )
            client_endpoint = parse_client_endpoint(line)
            if use_control_plane and client_endpoint:
                try:
                    if server_proc.stdin:
                        server_proc.stdin.write(
                            f"CONNECT_CONTROL,{client_endpoint}\n"
                        )
                        server_proc.stdin.flush()
                except Exception as exc:
                    report_runner_warning("send-connect-control", exc)
                if not wait_for_control_connected_forward(ready_timeout_ms):
                    report_runner_warning(
                        "control-connected-forward",
                        TimeoutError("server did not emit CONTROL_CONNECTED"),
                    )
                return
            ready_size = parse_client_ready_size(line)
            if ready_size is not None:
                pending_ready_sizes.add(ready_size)
                maybe_send_size_start(ready_size)
                return
            done_size = parse_client_done_size(line)
            if done_size is not None:
                if normalize_pattern_name(pattern_name) in SOCKET_REQREP_PATTERNS:
                    if (
                        done_size == final_size
                        and done_size not in stop_requested_sizes
                    ):
                        stop_requested_sizes.add(done_size)
                        stop_server()
                        stop_client()
                    return
                if (
                    normalize_pattern_name(pattern_name) != "DEALER_DEALER"
                    and done_size == final_size
                    and done_size not in stop_requested_sizes
                ):
                    try:
                        if server_proc.stdin:
                            server_proc.stdin.write("STOP\n")
                            server_proc.stdin.flush()
                            stop_requested_sizes.add(done_size)
                    except (BrokenPipeError, OSError, ValueError):
                        # Server already finished/closed its stdin before we
                        # could send the post-done STOP. This is benign (the
                        # phase is already complete) and the C runner has no
                        # equivalent write, so stay silent to keep report
                        # output byte-identical with bindings/c/perf.
                        stop_requested_sizes.add(done_size)
                    except Exception as exc:
                        report_runner_warning("send-stop-after-done", exc)
                return
            emit_result_metrics_from_line(
                line, transport, expected_sizes, result_line_callback
            )
            if control_connected[0] and pending_ready_sizes:
                maybe_send_size_start(next(iter(pending_ready_sizes)))

        client_cmd = client_cmd + ["--endpoint", endpoint]
        if use_control_plane:
            client_cmd = client_cmd + [
                "--control-endpoint",
                control_endpoint,
            ]
        sampled = run_command_with_metrics(
            client_cmd,
            client_env,
            timeout_sec,
            on_stdout_line=on_client_stdout_line,
            on_sample=lambda _sample_cpu, _sample_mem: (
                pump_server_output_nonblocking(),
                maybe_send_size_start(next(iter(pending_ready_sizes)))
                if control_connected[0] and pending_ready_sizes
                else None,
            ),
            on_process_start=lambda proc: client_proc.__setitem__(0, proc),
        )
        pump_server_output_nonblocking()
        client_stdout = sampled.get("stdout", "") or ""
        client_stderr = sampled.get("stderr", "") or ""
        if debug_transitions and client_stderr:
            sys.stderr.write(client_stderr)
        progress_meta = {
            "server_endpoint": endpoint,
            "client_stderr": client_stderr,
        }
        if use_control_plane:
            progress_meta["server_control_endpoint"] = control_endpoint

        wait_for_server_result_lines()
        stop_server()
        drain_server_output()
        server_rc = server_proc.returncode if server_proc else 0

        combined_stdout = server_stdout_buffer.text() + client_stdout
        combined_stderr = server_stderr_buffer.text() + client_stderr
        stderr_lower = combined_stderr.lower()

        parsed = {}
        warnings = []
        for line in combined_stdout.splitlines():
            parsed_line, warning = parse_result_line(line, transport, expected_sizes)
            if warning:
                warnings.append(warning)
            if not parsed_line:
                continue
            line_transport, line_size, metric, value = parsed_line
            key = f"{line_transport}|{line_size}|{metric}"
            if key in parsed:
                if should_warn_duplicate_metric(metric):
                    warnings.append(
                        "duplicate RESULT metric detected; keeping last value: "
                        f"{pattern_name} {transport} {line_size}B {metric}"
                    )
            parsed[key] = value

        token_status, token_reason = detect_special_status(
            combined_stdout, lib_name, pattern_name, transport
        )

        if sampled.get("timed_out", False):
            return {
                "status": "fail",
                "parsed": parsed,
                "timed_out": True,
                "returncode": sampled.get("returncode", -1),
                "reason": "timeout",
                "warnings": warnings,
                **progress_meta,
            }
        if sampled.get("returncode", 0) != 0:
            detail = summarize_server_startup_detail(client_stdout, client_stderr)
            reason = f"non_zero_exit_{sampled.get('returncode', -1)}"
            if detail:
                reason = f"{reason}_{detail}"
            return {
                "status": "fail",
                "parsed": parsed,
                "timed_out": False,
                "returncode": sampled.get("returncode", -1),
                "reason": reason,
                "warnings": warnings,
                **progress_meta,
            }
        if server_rc not in (0, None):
            detail = summarize_server_startup_detail(
                server_stdout_buffer.text(), server_stderr_buffer.text()
            )
            reason = f"server_non_zero_exit_{server_rc}"
            if detail:
                reason = f"{reason}::{detail}"
            return {
                "status": "fail",
                "parsed": parsed,
                "timed_out": False,
                "returncode": server_rc,
                "reason": reason,
                "warnings": warnings,
                **progress_meta,
            }

        if parsed:
            return {
                "status": "success",
                "parsed": parsed,
                "timed_out": False,
                "returncode": 0,
                "reason": "",
                "warnings": warnings,
                **progress_meta,
            }
        if token_status in ("unsupported", "skip"):
            return {
                "status": token_status,
                "parsed": {},
                "timed_out": False,
                "returncode": 0,
                "reason": token_reason if token_reason else token_status,
                "warnings": warnings,
                **progress_meta,
            }
        if "protocol not supported" in stderr_lower:
            return {
                "status": "unsupported",
                "parsed": {},
                "timed_out": False,
                "returncode": 0,
                "reason": "unsupported",
                "warnings": warnings,
                **progress_meta,
            }
        return {
            "status": "fail",
            "parsed": {},
            "timed_out": False,
            "returncode": sampled.get("returncode", -1),
            "reason": "no_data",
            "warnings": warnings,
            **progress_meta,
        }
    except Exception as exc:
        stop_server()
        return {
            "status": "fail",
            "parsed": {},
            "timed_out": False,
            "returncode": -1,
            "reason": f"exception:{exc}",
            "warnings": [f"exception:{exc}"],
        }
    finally:
        if close_server_sampler is not None:
            close_server_sampler()

    return {
        "status": "fail",
        "parsed": {},
        "timed_out": False,
        "returncode": -1,
        "reason": "no_data",
        "warnings": [],
    }


def run_sizes_test(
    _binary_name,
    lib_name,
    transport,
    sizes,
    pattern_name,
    result_line_callback=None,
    size_start_callback=None,
    size_result_callback=None,
):
    # Multi policy invariant:
    # each pattern/transport/size case runs in its own isolated server/client
    # process lifecycle. Do not batch multiple sizes into one process pair.
    size_list = list(sizes) if sizes else [64]

    if pattern_name in STREAM_VARIANT_PATTERNS:
        server_binary = resolve_stream_server_binary(pattern_name)
        if not server_binary:
            return {
                "status": "fail",
                "parsed": {},
                "timed_out": False,
                "returncode": -1,
                "reason": "invalid_stream_server_pattern",
                "warnings": [],
            }

        def run_one_size_case(case_size):
            return run_sizes_test_stream_shared(
                server_binary,
                lib_name,
                transport,
                [case_size],
                pattern_name,
                result_line_callback=result_line_callback,
            )

    else:
        names = resolve_binary_names(pattern_name)
        if not names:
            return {
                "status": "fail",
                "parsed": {},
                "timed_out": False,
                "returncode": -1,
                "reason": "invalid_pattern",
                "warnings": [],
            }

        server_path = os.path.join(BUILD_DIR, names["server"] + EXE_SUFFIX)
        client_path = os.path.join(BUILD_DIR, names["client"] + EXE_SUFFIX)
        if not os.path.exists(server_path) or not os.path.exists(client_path):
            return {
                "status": "fail",
                "parsed": {},
                "timed_out": False,
                "returncode": -1,
                "reason": "missing_split_binaries",
                "warnings": [],
            }

        def run_one_size_case(case_size):
            return run_sizes_test_split(
                names["server"],
                names["client"],
                lib_name,
                transport,
                [case_size],
                pattern_name,
                result_line_callback=result_line_callback,
            )

    merged = {
        "status": "success",
        "parsed": {},
        "timed_out": False,
        "returncode": 0,
        "reason": "",
        "warnings": [],
    }
    for size in size_list:
        isolated = None
        if size_start_callback is not None:
            try:
                size_start_callback(transport, size)
            except Exception as exc:
                report_callback_error("size-start", exc)
        isolated = run_one_size_case(size)
        merged["warnings"].extend(isolated.get("warnings", []))
        merged["parsed"].update(isolated.get("parsed", {}))

        if isolated.get("status") != "success":
            reason = isolated.get("reason", "size_case_failed")
            if pattern_name in STREAM_VARIANT_PATTERNS and reason in STREAM_FAILURE_LINES.values():
                merged.setdefault("stream_failures", {})[size] = reason
                if FAIL_FAST:
                    break
                continue
            merged["status"] = isolated.get("status", "fail")
            merged["timed_out"] = isolated.get("timed_out", False)
            merged["returncode"] = isolated.get("returncode", -1)
            merged["reason"] = f"{reason}_size_{size}"
            return merged

        if size_result_callback is not None:
            try:
                size_result_callback(transport, size, isolated)
            except Exception as exc:
                report_callback_error("size-result", exc)

    return merged


def defer_live_multi_rows(pattern_name):
    # STREAM can fail after the client has already printed all its metrics.
    return pattern_name in STREAM_VARIANT_PATTERNS


def run_single_test(binary_name, lib_name, transport, size, pattern_name=""):
    """Runs a single binary for one specific config."""
    binary_path = os.path.join(BUILD_DIR, binary_name + EXE_SUFFIX)
    timeout_sec = 60
    if is_pattern(pattern_name):
        timeout_sec = max(
            60,
            parse_env_int("PERF_DURATION_SECONDS", 5)
            + 30,
        )
    if pattern_name in STREAM_VARIANT_PATTERNS:
        timeout_sec = max(
            120,
            parse_env_int("PERF_DURATION_SECONDS", 5)
            + 90,
        )

    env = get_env_for_lib(lib_name)
    if is_pattern(pattern_name):
        set_env_pair(env, "PERF_PATTERN", pattern_name)
    try:
        if IS_WINDOWS:
            cmd = [binary_path, lib_name, transport, str(size)]
        elif os.environ.get("PERF_TASKSET") == "1":
            cmd = ["taskset", "-c", "1", binary_path, lib_name, transport, str(size)]
        else:
            cmd = [binary_path, lib_name, transport, str(size)]

        sampled = run_command_with_metrics(cmd, env, timeout_sec)
        if sampled.get("timed_out", False):
            return None

        stderr = (sampled.get("stderr", "") or "").lower()
        if "protocol not supported" in stderr:
            return [{"metric": "_unsupported_transport_", "value": 1.0}]
        if sampled.get("returncode", 0) != 0:
            return []

        parsed = []
        for line in (sampled.get("stdout", "") or "").splitlines():
            if line.startswith("RESULT,"):
                p = line.split(",")
                if len(p) >= 7:
                    try:
                        metric = p[5].strip().lower()
                        parsed.append({"metric": metric, "value": float(p[6])})
                    except ValueError:
                        continue
        seen = {entry.get("metric", "").strip().lower() for entry in parsed}
        if parsed:
            return parsed
        return []
    except Exception:
        return []


def _table_header_line(is_multi):
    size_w = 8
    tp_w = 18
    bw_w = 14
    lat_w = 13
    lat95_w = 13
    lat99_w = 13
    label_mean = "Lat.Mean(ms)"
    label_p95 = "Lat.P95(ms)"
    label_p99 = "Lat.P99(ms)"
    return (
        f"| {'Size':<{size_w}} | {'Throughput':>{tp_w}} | {'Bandwidth':>{bw_w}} | "
        f"{label_mean:>{lat_w}} | {label_p95:>{lat95_w}} | {label_p99:>{lat99_w}} |"
    )


def _table_separator_line(is_multi):
    size_w = 8
    tp_w = 18
    bw_w = 14
    lat_w = 13
    lat95_w = 13
    lat99_w = 13
    return (
        f"|{'-' * (size_w + 2)}|{'-' * (tp_w + 2)}|{'-' * (bw_w + 2)}|"
        f"{'-' * (lat_w + 2)}|{'-' * (lat95_w + 2)}|{'-' * (lat99_w + 2)}|"
    )


def _emit_table_header(emit, is_multi, indent):
    emit(f"{indent}{_table_header_line(is_multi)}")
    emit(f"{indent}{_table_separator_line(is_multi)}")


def _emit_table_row(
    emit,
    pattern_name,
    is_multi,
    indent,
    size,
    status,
    throughput=None,
    bandwidth=None,
    latency=None,
    latency_p95=None,
    latency_p99=None,
):
    size_w = 8
    tp_w = 16
    bw_w = 12
    lat_w = 12
    lat95_w = 12
    lat99_w = 12
    if status == "success":
        latency_mean, latency_p95_value, latency_p99_value = resolve_latency_triplet(
            latency, latency_p95, latency_p99
        )
        tp_s = format_throughput(pattern_name, throughput if throughput is not None else 0.0)
        bw_s = format_bandwidth(bandwidth if bandwidth is not None else 0.0)
        lat_s = ("INVALID" if isinstance(latency_mean, InvalidMetric) else
                 f"{(latency_mean if latency_mean is not None else 0.0):9.3f} ms")
        lat95_s = ("INVALID" if isinstance(latency_p95_value, InvalidMetric) else
                   f"{(latency_p95_value if latency_p95_value is not None else 0.0):9.3f} ms")
        lat99_s = ("INVALID" if isinstance(latency_p99_value, InvalidMetric) else
                   f"{(latency_p99_value if latency_p99_value is not None else 0.0):9.3f} ms")
    else:
        token = "UNSUPPORTED" if status == "unsupported" else "FAIL"
        tp_s = token
        bw_s = token
        lat_s = token
        lat95_s = token
        lat99_s = token
    row_line = (
        f"| {f'{size}B':<{size_w}} | {tp_s:>{tp_w}} | {bw_s:>{bw_w}} | "
        f"{lat_s:>{lat_w}} | {lat95_s:>{lat95_w}} | {lat99_s:>{lat99_w}} |"
    )
    emit(f"{indent}{row_line}")


def collect_data(binary_name, lib_name, pattern_name, num_runs, transports=None, table_lines=None):
    # Runner policy invariant:
    # collect_data owns transport/run aggregation and human-readable reporting,
    # while each benchmark subprocess still executes one size case at a time.
    def emit(line):
        print(line, flush=True)
        if table_lines is not None:
            table_lines.append(line)

    final_stats = {}
    failures = []
    benchmark_header_emitted = False

    def emit_benchmark_header():
        nonlocal benchmark_header_emitted
        if benchmark_header_emitted:
            return
        emit(f"  > Benchmarking {lib_name} for {display_pattern_name(pattern_name)}...")
        benchmark_header_emitted = True

    if transports is None:
        transports = TRANSPORTS

    run_cooldown_ms = max(
        0, parse_env_int("PERF_RUN_COOLDOWN_MS", DEFAULT_RUN_COOLDOWN_MS)
    )
    transport_transition_ms = max(
        0, parse_env_int("PERF_TRANSPORT_TRANSITION_MS", 3000)
    )

    is_multi = is_pattern(pattern_name)
    sizes = STREAM_MSG_SIZES if pattern_name in STREAM_VARIANT_PATTERNS else MSG_SIZES
    transport_headers_emitted = set()

    if not is_multi:
        emit_benchmark_header()

    for tr_idx, tr in enumerate(transports):
        has_next_transport = (tr_idx + 1) < len(transports)

        def maybe_transport_cooldown():
            if not is_multi or transport_transition_ms <= 0 or not has_next_transport:
                return
            emit(f"    [transport cooldown {transport_transition_ms}ms]")
            time.sleep(transport_transition_ms / 1000.0)

        if is_multi:
            pattern_runs = num_runs

            show_run_labels = pattern_runs > 1

            def emit_transport_header():
                if tr in transport_headers_emitted:
                    return
                emit_benchmark_header()
                emit(f"    Testing {tr}:")
                if not show_run_labels:
                    _emit_table_header(emit, True, "      ")
                transport_headers_emitted.add(tr)

            expected_keys = []
            for sz in sizes:
                expected_keys.append(f"{tr}|{sz}|throughput")
                expected_keys.append(f"{tr}|{sz}|bandwidth")
                expected_keys.append(f"{tr}|{sz}|latency")
                expected_keys.append(f"{tr}|{sz}|{LATENCY_P95_METRIC}")
                expected_keys.append(f"{tr}|{sz}|{LATENCY_P99_METRIC}")

            metrics_raw = {}
            run_failed_sizes = set()
            tr_unsupported = False
            tr_skipped = False
            skip_reason = "skip"
            emitted_size_sections = set()

            def emit_size_section(sz):
                if sz in emitted_size_sections:
                    return
                emit_transport_header()
                emit(f"    Testing {tr} | {sz}B:")
                emitted_size_sections.add(sz)

            def emit_size_row(sz, status, **kwargs):
                emit_size_section(sz)
                _emit_table_row(
                    emit,
                    pattern_name,
                    True,
                    row_indent,
                    sz,
                    status,
                    **kwargs,
                )

            for run_idx in range(pattern_runs):
                run_no = run_idx + 1
                has_next_run = (run_idx + 1) < pattern_runs

                def maybe_cooldown():
                    if run_cooldown_ms <= 0 or not has_next_run:
                        return
                    emit(f"      [cooldown {run_cooldown_ms}ms]")
                    time.sleep(run_cooldown_ms / 1000.0)

                if show_run_labels:
                    emit(f"      run {run_no}/{pattern_runs}:")
                    _emit_table_header(emit, True, "        ")
                    row_indent = "        "
                else:
                    row_indent = "      "

                live_metrics = {}
                live_emitted_sizes = set()

                def maybe_emit_live_row(sz):
                    tp_key = f"{tr}|{sz}|throughput"
                    bw_key = f"{tr}|{sz}|bandwidth"
                    lat_key = f"{tr}|{sz}|latency"
                    lat95_key = f"{tr}|{sz}|{LATENCY_P95_METRIC}"
                    lat99_key = f"{tr}|{sz}|{LATENCY_P99_METRIC}"
                    tp_value = live_metrics.get(tp_key)
                    bw_value = live_metrics.get(bw_key)
                    lat_value = live_metrics.get(lat_key)
                    lat95_value = live_metrics.get(lat95_key)
                    lat99_value = live_metrics.get(lat99_key)
                    if sz in live_emitted_sizes:
                        return

                    if (
                        tp_value is None
                        or bw_value is None
                        or lat_value is None
                    ):
                        return
                    if lat95_value is None or lat99_value is None:
                        return
                    _lat_mean, lat95_value, lat99_value = resolve_latency_triplet(
                        lat_value, lat95_value, lat99_value
                    )

                    emit_size_row(
                        sz,
                        "success",
                        throughput=tp_value,
                        bandwidth=bw_value,
                        latency=lat_value,
                        latency_p95=lat95_value,
                        latency_p99=lat99_value,
                    )
                    live_emitted_sizes.add(sz)

                def on_result_metric(line_transport, line_size, metric_name, value):
                    if line_transport != tr.lower() or line_size not in sizes:
                        return
                    key = f"{line_transport}|{line_size}|{metric_name}"
                    live_metrics[key] = value
                    maybe_emit_live_row(line_size)

                defer_rows = defer_live_multi_rows(pattern_name)
                live_result_callback = None if defer_rows else on_result_metric

                def on_size_result(line_transport, line_size, size_outcome):
                    if not defer_rows:
                        return
                    if line_transport != tr.lower() or line_size not in sizes:
                        return
                    if line_size in live_emitted_sizes:
                        return
                    if size_outcome.get("status") != "success":
                        return
                    parsed = size_outcome.get("parsed", {}) or {}
                    tp_key = f"{tr}|{line_size}|throughput"
                    bw_key = f"{tr}|{line_size}|bandwidth"
                    lat_key = f"{tr}|{line_size}|latency"
                    lat95_key = f"{tr}|{line_size}|{LATENCY_P95_METRIC}"
                    lat99_key = f"{tr}|{line_size}|{LATENCY_P99_METRIC}"
                    if (
                        tp_key not in parsed
                        or bw_key not in parsed
                        or lat_key not in parsed
                        or lat95_key not in parsed
                        or lat99_key not in parsed
                    ):
                        return
                    emit_size_row(
                        line_size,
                        "success",
                        throughput=parsed.get(tp_key, 0.0),
                        bandwidth=parsed.get(bw_key, 0.0),
                        latency=parsed.get(lat_key, 0.0),
                        latency_p95=parsed.get(lat95_key),
                        latency_p99=parsed.get(lat99_key),
                    )
                    live_emitted_sizes.add(line_size)

                try:
                    outcome = run_sizes_test(
                        binary_name,
                        lib_name,
                        tr,
                        sizes,
                        pattern_name,
                        result_line_callback=live_result_callback,
                        size_start_callback=lambda _tr, sz: emit_size_section(sz),
                        size_result_callback=on_size_result,
                    )
                except TypeError as exc:
                    if (
                        "size_start_callback" not in str(exc)
                        and "size_result_callback" not in str(exc)
                    ):
                        raise
                    outcome = run_sizes_test(
                        binary_name,
                        lib_name,
                        tr,
                        sizes,
                        pattern_name,
                        result_line_callback=live_result_callback,
                    )
                rc = outcome.get("returncode", 0)
                for warning in outcome.get("warnings", []) or []:
                    print(f"warning: {warning}", file=sys.stderr)

                outcome_status = outcome.get("status", "fail")
                if outcome_status == "unsupported":
                    tr_unsupported = True
                    for sz in sizes:
                        if sz in live_emitted_sizes:
                            continue
                        emit_size_row(sz, "unsupported")
                    break

                if outcome_status == "skip":
                    tr_skipped = True
                    skip_reason = outcome.get("reason", "skip")
                    for sz in sizes:
                        if sz in live_emitted_sizes:
                            continue
                        emit_size_row(sz, "fail")
                    break

                parsed = outcome.get("parsed", {}) or {}
                for key, value in parsed.items():
                    metrics_raw.setdefault(key, []).append(value)

                stream_failures = outcome.get("stream_failures", {})
                for sz, reason in stream_failures.items():
                    failures.append((pattern_name, lib_name, tr, sz, reason))
                    run_failed_sizes.add(sz)
                    emit_size_row(sz, "fail")
                if stream_failures and FAIL_FAST:
                    return final_stats, failures
                remaining_sizes = [sz for sz in sizes if sz not in stream_failures]
                if not remaining_sizes:
                    maybe_cooldown()
                    continue

                timed_out_run = outcome.get("timed_out", False)
                if timed_out_run and not parsed:
                    for sz in remaining_sizes:
                        if sz in live_emitted_sizes:
                            continue
                        failures.append((pattern_name, lib_name, tr, sz, "timeout"))
                        run_failed_sizes.add(sz)
                        emit_size_row(sz, "fail")
                    if FAIL_FAST:
                        return final_stats, failures
                    maybe_cooldown()
                    continue

                if not parsed:
                    base_reason = outcome.get("reason", "")
                    reason = base_reason if base_reason else (
                        f"no_data_rc_{rc}" if rc not in (0, None) else "no_data"
                    )
                    for sz in remaining_sizes:
                        if sz in live_emitted_sizes:
                            continue
                        failures.append((pattern_name, lib_name, tr, sz, reason))
                        run_failed_sizes.add(sz)
                        emit_size_row(sz, "fail")
                    if FAIL_FAST:
                        return final_stats, failures
                    maybe_cooldown()
                    continue

                for sz in remaining_sizes:
                    tp_key = f"{tr}|{sz}|throughput"
                    bw_key = f"{tr}|{sz}|bandwidth"
                    lat_key = f"{tr}|{sz}|latency"
                    lat95_key = f"{tr}|{sz}|{LATENCY_P95_METRIC}"
                    lat99_key = f"{tr}|{sz}|{LATENCY_P99_METRIC}"

                    missing = []
                    if tp_key not in parsed:
                        missing.append("throughput")
                    if bw_key not in parsed:
                        missing.append("bandwidth")
                    if lat_key not in parsed:
                        missing.append("latency")
                    if lat95_key not in parsed:
                        missing.append(LATENCY_P95_METRIC)
                    if lat99_key not in parsed:
                        missing.append(LATENCY_P99_METRIC)

                    if missing:
                        run_failed_sizes.add(sz)
                        outcome_reason = (outcome.get("reason", "") or "").strip()
                        for metric in missing:
                            if timed_out_run:
                                reason = f"timeout_missing_{metric}"
                            else:
                                if outcome_reason:
                                    reason = f"missing_{metric}_{outcome_reason}"
                                else:
                                    suffix = f"_rc_{rc}" if rc not in (0, None) else ""
                                    reason = f"missing_{metric}{suffix}"
                            failures.append((pattern_name, lib_name, tr, sz, reason))
                        if sz not in live_emitted_sizes:
                            emit_size_row(sz, "fail")
                        if FAIL_FAST:
                            return final_stats, failures
                        continue

                    if sz in live_emitted_sizes:
                        continue
                    emit_size_row(
                        sz,
                        "success",
                        throughput=parsed.get(tp_key, 0.0),
                        bandwidth=parsed.get(bw_key, 0.0),
                        latency=parsed.get(lat_key, 0.0),
                        latency_p95=parsed.get(lat95_key),
                        latency_p99=parsed.get(lat99_key),
                    )
                    live_emitted_sizes.add(sz)

                if tr_unsupported or tr_skipped:
                    break
                maybe_cooldown()

            if tr_unsupported:
                for sz in sizes:
                    final_stats[f"{tr}|{sz}|throughput"] = 0
                    final_stats[f"{tr}|{sz}|bandwidth"] = 0
                    final_stats[f"{tr}|{sz}|latency"] = 0
                    final_stats[f"{tr}|{sz}|{LATENCY_P95_METRIC}"] = 0
                    final_stats[f"{tr}|{sz}|{LATENCY_P99_METRIC}"] = 0
                    final_stats[f"{tr}|{sz}|unsupported"] = 1
                if show_run_labels:
                    emit("      median:")
                    _emit_table_header(emit, True, "        ")
                    for sz in sizes:
                        emit_size_row(sz, "unsupported")
                emit(f"    Testing {tr}: Done")
                maybe_transport_cooldown()
                continue

            if tr_skipped:
                for sz in sizes:
                    final_stats[f"{tr}|{sz}|throughput"] = 0
                    final_stats[f"{tr}|{sz}|bandwidth"] = 0
                    final_stats[f"{tr}|{sz}|latency"] = 0
                    final_stats[f"{tr}|{sz}|{LATENCY_P95_METRIC}"] = 0
                    final_stats[f"{tr}|{sz}|{LATENCY_P99_METRIC}"] = 0
                    final_stats[f"{tr}|{sz}|skip"] = 1
                    final_stats[f"{tr}|{sz}|skip_reason"] = skip_reason
                if show_run_labels:
                    emit("      median:")
                    _emit_table_header(emit, True, "        ")
                    for sz in sizes:
                        emit_size_row(sz, "fail")
                emit(f"    Testing {tr}: Done")
                maybe_transport_cooldown()
                continue

            for key in expected_keys:
                vals = metrics_raw.get(key, [])
                final_stats[key] = median_metric(vals) if vals else 0
            if show_run_labels:
                emit("      median:")
                _emit_table_header(emit, True, "        ")
                for sz in sizes:
                    tp_key = f"{tr}|{sz}|throughput"
                    bw_key = f"{tr}|{sz}|bandwidth"
                    lat_key = f"{tr}|{sz}|latency"
                    lat95_key = f"{tr}|{sz}|{LATENCY_P95_METRIC}"
                    lat99_key = f"{tr}|{sz}|{LATENCY_P99_METRIC}"
                    if sz in run_failed_sizes or not (
                        metrics_raw.get(tp_key)
                        and metrics_raw.get(bw_key)
                        and metrics_raw.get(lat_key)
                        and metrics_raw.get(lat95_key)
                        and metrics_raw.get(lat99_key)
                    ):
                        emit_size_row(sz, "fail")
                        continue
                    emit_size_row(
                        sz,
                        "success",
                        throughput=final_stats.get(tp_key, 0.0),
                        bandwidth=final_stats.get(bw_key, 0.0),
                        latency=final_stats.get(lat_key, 0.0),
                        latency_p95=final_stats.get(lat95_key),
                        latency_p99=final_stats.get(lat99_key),
                    )

            emit(f"    Testing {tr}: Done")
            maybe_transport_cooldown()
            continue

        emit(f"    Testing {tr}:")
        show_run_labels = num_runs > 1
        if not show_run_labels:
            _emit_table_header(emit, False, "      ")

        metrics_raw = {}
        tr_unsupported = False
        run_failed_sizes = set()

        for run_idx in range(num_runs):
            run_no = run_idx + 1
            if tr_unsupported:
                break

            if show_run_labels:
                emit(f"      run {run_no}/{num_runs}:")
                _emit_table_header(emit, False, "        ")
                row_indent = "        "
            else:
                row_indent = "      "

            for sz_idx, sz in enumerate(sizes):
                results = run_single_test(binary_name, lib_name, tr, sz, pattern_name)
                if results is None:
                    failures.append((pattern_name, lib_name, tr, sz, "timeout"))
                    run_failed_sizes.add(sz)
                    _emit_table_row(
                        emit,
                        pattern_name,
                        False,
                        row_indent,
                        sz,
                        "fail",
                    )
                    if FAIL_FAST:
                        return final_stats, failures
                    continue

                if not results:
                    failures.append((pattern_name, lib_name, tr, sz, "no_data"))
                    run_failed_sizes.add(sz)
                    _emit_table_row(
                        emit,
                        pattern_name,
                        False,
                        row_indent,
                        sz,
                        "fail",
                    )
                    if FAIL_FAST:
                        return final_stats, failures
                    continue

                if len(results) == 1 and results[0].get("metric") == "_unsupported_transport_":
                    tr_unsupported = True
                    for rem_sz in sizes[sz_idx:]:
                        _emit_table_row(
                            emit,
                            pattern_name,
                            False,
                            row_indent,
                            rem_sz,
                            "unsupported",
                        )
                    break

                result_by_metric = {}
                for r in results:
                    metric = r.get("metric", "").strip().lower()
                    try:
                        value = float(r.get("value"))
                    except (TypeError, ValueError):
                        continue
                    result_by_metric[metric] = value

                latency_value = result_by_metric.get("latency")
                if latency_value is not None:
                    _, lat95_value, lat99_value = resolve_latency_triplet(
                        latency_value,
                        result_by_metric.get(LATENCY_P95_METRIC),
                        result_by_metric.get(LATENCY_P99_METRIC),
                    )
                    result_by_metric.setdefault(LATENCY_P95_METRIC, lat95_value)
                    result_by_metric.setdefault(LATENCY_P99_METRIC, lat99_value)

                for metric, value in result_by_metric.items():
                    metrics_raw.setdefault(f"{tr}|{sz}|{metric}", []).append(value)

                missing = []
                for metric in REQUIRED_RESULT_METRICS:
                    if metric not in result_by_metric:
                        missing.append(metric)
                if missing:
                    run_failed_sizes.add(sz)
                    for metric in missing:
                        failures.append((pattern_name, lib_name, tr, sz, f"missing_{metric}"))
                    _emit_table_row(
                        emit,
                        pattern_name,
                        False,
                        row_indent,
                        sz,
                        "fail",
                    )
                    if FAIL_FAST:
                        return final_stats, failures
                    continue

                _emit_table_row(
                    emit,
                    pattern_name,
                    False,
                    row_indent,
                    sz,
                    "success",
                    throughput=result_by_metric.get("throughput"),
                    bandwidth=result_by_metric.get("bandwidth"),
                    latency=result_by_metric.get("latency"),
                    latency_p95=result_by_metric.get(LATENCY_P95_METRIC),
                    latency_p99=result_by_metric.get(LATENCY_P99_METRIC),
                )

        if tr_unsupported:
            for sz in sizes:
                final_stats[f"{tr}|{sz}|throughput"] = 0
                final_stats[f"{tr}|{sz}|bandwidth"] = 0
                final_stats[f"{tr}|{sz}|latency"] = 0
                final_stats[f"{tr}|{sz}|{LATENCY_P95_METRIC}"] = 0
                final_stats[f"{tr}|{sz}|{LATENCY_P99_METRIC}"] = 0
                final_stats[f"{tr}|{sz}|unsupported"] = 1
            if show_run_labels:
                emit("      median:")
                _emit_table_header(emit, False, "        ")
                for sz in sizes:
                    _emit_table_row(
                        emit,
                        pattern_name,
                        False,
                        "        ",
                        sz,
                        "unsupported",
                    )
            emit(f"    Testing {tr}: Done")
            continue

        for key, vals in metrics_raw.items():
            if vals:
                final_stats[key] = median_metric(vals)

        if show_run_labels:
            emit("      median:")
            _emit_table_header(emit, False, "        ")
            for sz in sizes:
                tp_key = f"{tr}|{sz}|throughput"
                bw_key = f"{tr}|{sz}|bandwidth"
                lat_key = f"{tr}|{sz}|latency"
                lat95_key = f"{tr}|{sz}|{LATENCY_P95_METRIC}"
                lat99_key = f"{tr}|{sz}|{LATENCY_P99_METRIC}"
                if sz in run_failed_sizes or not (
                    tp_key in final_stats
                    and bw_key in final_stats
                    and lat_key in final_stats
                    and lat95_key in final_stats
                    and lat99_key in final_stats
                ):
                    _emit_table_row(
                        emit,
                        pattern_name,
                        False,
                        "        ",
                        sz,
                        "fail",
                    )
                    continue
                _emit_table_row(
                    emit,
                    pattern_name,
                    False,
                    "        ",
                    sz,
                    "success",
                    throughput=final_stats.get(tp_key),
                    bandwidth=final_stats.get(bw_key),
                    latency=final_stats.get(lat_key),
                    latency_p95=final_stats.get(lat95_key),
                    latency_p99=final_stats.get(lat99_key),
                )

        emit(f"    Testing {tr}: Done")

    emit_auto_hwm_detail_table(emit, pattern_name)
    return final_stats, failures
def format_throughput(pattern_name, throughput_per_sec):
    unit = "Kops/s" if is_echo_pattern(pattern_name) else "Kmsg/s"
    return f"{throughput_per_sec/1e3:8.3f} {unit}"


def format_bandwidth(bandwidth_mb_s):
    return f"{bandwidth_mb_s:10.3f} MB/s"


def get_os_label():
    system = platform.system()
    release = platform.release()
    if system and release:
        return f"{system} {release}"
    return platform.platform()


def get_cpu_model():
    try:
        if platform.system() == "Linux":
            with open("/proc/cpuinfo", "r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    if line.lower().startswith("model name"):
                        parts = line.split(":", 1)
                        if len(parts) == 2:
                            model = parts[1].strip()
                            if model:
                                return model
        elif platform.system() == "Darwin":
            output = subprocess.check_output(
                ["sysctl", "-n", "machdep.cpu.brand_string"],
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
            if output:
                return output
        cpu = platform.processor().strip()
        if cpu:
            return cpu
    except Exception:
        return "unknown"
    return "unknown"


def get_load_avg():
    if hasattr(os, "getloadavg"):
        try:
            vals = os.getloadavg()
            return " ".join(f"{v:.2f}" for v in vals)
        except OSError:
            return ""
    return ""


def get_commit_short_sha():
    try:
        return (
            subprocess.check_output(
                ["git", "-C", ROOT_DIR, "rev-parse", "--short", "HEAD"],
                text=True,
                stderr=subprocess.DEVNULL,
            )
            .strip()
            .strip()
        )
    except Exception:
        return "unknown"


def detect_build_type(build_dir):
    base = os.path.basename(build_dir)
    if base in BUILD_CONFIG_DIRS:
        return base

    cmake_dir = derive_cmake_build_dir(build_dir)
    if cmake_dir:
        cache = os.path.join(cmake_dir, "CMakeCache.txt")
        if os.path.isfile(cache):
            try:
                with open(cache, "r", encoding="utf-8", errors="ignore") as f:
                    for line in f:
                        if line.startswith("CMAKE_BUILD_TYPE:STRING="):
                            value = line.split("=", 1)[1].strip()
                            if value:
                                return value
            except OSError:
                return "Release"
    return "Release"


def resolve_clients_meta(selected_patterns):
    env_clients = _read_env_value("PERF_CLIENTS") or ""
    if env_clients.isdigit():
        return env_clients

    if not selected_patterns or not all(is_pattern(p) for p in selected_patterns):
        return ""

    stream_default = 100
    general_default = 100
    if len(selected_patterns) == 1 and selected_patterns[0] in STREAM_VARIANT_PATTERNS:
        return str(stream_default)
    if all(p in STREAM_VARIANT_PATTERNS for p in selected_patterns):
        return str(stream_default)
    return str(general_default)


def build_meta_items(num_runs, selected_patterns):
    meta_items = []
    meta_items.append(("os", get_os_label()))
    meta_items.append(("cpu", get_cpu_model()))
    meta_items.append(("cores", str(os.cpu_count() or 0)))
    meta_items.append(("build", detect_build_type(BUILD_DIR)))
    meta_items.append(("commit", get_commit_short_sha()))
    for key, env_name in (
        ("core_source", "PERF_CORE_SOURCE"),
        ("core_version", "PERF_CORE_VERSION"),
        ("core_runtime", "PERF_CORE_RUNTIME"),
        ("core_revision", "PERF_CORE_REVISION"),
        ("core_dirty", "PERF_CORE_DIRTY"),
        ("core_release_tag", "PERF_CORE_RELEASE_TAG"),
    ):
        value = _read_env_value(env_name)
        if value:
            meta_items.append((key, value))
    local_now = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    meta_items.append(("timestamp", local_now))
    load_avg = get_load_avg()
    if load_avg:
        meta_items.append(("load_avg", load_avg))
    meta_items.append(("runs", str(num_runs)))
    clients = resolve_clients_meta(selected_patterns)
    if clients:
        meta_items.append(("clients", clients))
    return meta_items


def print_meta_lines(meta_items):
    for key, value in meta_items:
        print(f"META,{key},{value}")


def build_effective_option_items(args, selected_patterns):
    transports = []
    sizes = []
    for pattern in selected_patterns:
        transports.extend(select_transports(pattern))
        if pattern in STREAM_VARIANT_PATTERNS:
            sizes.extend(STREAM_MSG_SIZES)
        else:
            sizes.extend(MSG_SIZES)

    unique_transports = sorted(set(transports))
    unique_sizes = sorted(set(sizes))
    num_runs = args["num_runs"]
    only = bool(selected_patterns) and all(
        is_pattern(pattern) for pattern in selected_patterns
    )

    items = [
        ("runs", str(num_runs)),
        (
            "patterns",
            ",".join(display_pattern_name(pattern) for pattern in selected_patterns)
            if selected_patterns
            else "none",
        ),
        ("transports", ",".join(unique_transports) if unique_transports else "none"),
        ("msg_sizes", ",".join(str(sz) for sz in unique_sizes) if unique_sizes else "none"),
        (
            "routed_echo_per_socket_payload",
            "tcp"
            if any(
                pattern in ("DEALER_ROUTER_SENDSEND", "ROUTER_ROUTER_SENDSEND")
                for pattern in selected_patterns
            )
            and "tcp" in unique_transports
            else "none",
        ),
    ]

    if only:
        hwm_raw = _read_env_value("PERF_HWM") or ""
        default_hwm_values = set()
        for pattern in selected_patterns:
            default_hwm_values.add(pattern_default_hwm(pattern))
        if hwm_raw:
            base_hwm = max(1, parse_env_int("PERF_HWM", 100))
            hwm_display = str(base_hwm)
        elif not default_hwm_values:
            base_hwm = 0
            hwm_display = "auto-hwm"
        elif len(default_hwm_values) == 1:
            base_hwm = next(iter(default_hwm_values))
            hwm_display = "auto-hwm" if base_hwm == 0 else f"{base_hwm} (default)"
        else:
            base_hwm = max(default_hwm_values)
            hwm_display = (
                "mixed-default("
                + ",".join(str(v) for v in sorted(default_hwm_values))
                + ")"
            )

        manual_socket_overrides = (
            (_read_env_value("PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES") or "")
            or (_read_env_value("PERF_ALLOW_MANUAL_SOCKET_OVERRIDES") or "")
        ) == "1"
        sndhwm = parse_env_int("PERF_SNDHWM", base_hwm) if manual_socket_overrides else 0
        rcvhwm = parse_env_int("PERF_RCVHWM", base_hwm) if manual_socket_overrides else 0
        sndbuf = (_read_env_value("PERF_SNDBUF") or "") if manual_socket_overrides else ""
        rcvbuf = (_read_env_value("PERF_RCVBUF") or "") if manual_socket_overrides else ""
        sndhwm_display = "auto-hwm" if sndhwm <= 0 else str(sndhwm)
        rcvhwm_display = "auto-hwm" if rcvhwm <= 0 else str(rcvhwm)
        if not manual_socket_overrides or not (_read_env_value("PERF_SNDHWM") or ""):
            sndhwm_display = hwm_display
        if not manual_socket_overrides or not (_read_env_value("PERF_RCVHWM") or ""):
            rcvhwm_display = hwm_display
        timeout_override = parse_env_int("PERF_TIMEOUT_SECONDS", 0)
        service_clients = parse_env_int("PERF_SERVICE_CLIENTS", 0)
        default_clients = 100
        default_stream_clients = 100
        explicit_server_io = _read_env_value("PERF_SERVER_IO_THREADS") or ""
        explicit_client_io = _read_env_value("PERF_CLIENT_IO_THREADS") or ""
        explicit_stream_server_io = (
            _read_env_value("PERF_STREAM_SERVER_IO_THREADS") or ""
        )
        explicit_stream_client_io = (
            _read_env_value("PERF_STREAM_CLIENT_IO_THREADS") or ""
        )
        explicit_perf_io = _read_env_value("PERF_IO_THREADS") or ""
        if explicit_server_io:
            server_io_threads = max(1, parse_env_int("PERF_SERVER_IO_THREADS", 4))
            server_io_display = str(server_io_threads)
        elif (
            explicit_stream_server_io
            and selected_patterns
            and all(p in STREAM_VARIANT_PATTERNS for p in selected_patterns)
        ):
            server_io_threads = max(
                1, parse_env_int("PERF_STREAM_SERVER_IO_THREADS", 4)
            )
            server_io_display = f"{server_io_threads} (stream override)"
        elif explicit_perf_io:
            server_io_threads = max(1, parse_env_int("PERF_IO_THREADS", 4))
            server_io_display = f"{server_io_threads} (from PERF_IO_THREADS)"
        else:
            default_server_io_values = {
                pattern_default_io_threads(pattern)
                for pattern in selected_patterns
            }
            if len(default_server_io_values) == 1:
                server_io_threads = next(iter(default_server_io_values))
                server_io_display = f"{server_io_threads} (default)"
            else:
                server_io_threads = max(default_server_io_values)
                server_io_display = (
                    "mixed-default("
                    + ",".join(str(v) for v in sorted(default_server_io_values))
                    + ")"
                )

        if explicit_client_io:
            client_io_threads = max(1, parse_env_int("PERF_CLIENT_IO_THREADS", 4))
            client_io_display = str(client_io_threads)
        elif (
            explicit_stream_client_io
            and selected_patterns
            and all(p in STREAM_VARIANT_PATTERNS for p in selected_patterns)
        ):
            client_io_threads = max(
                1, parse_env_int("PERF_STREAM_CLIENT_IO_THREADS", 4)
            )
            client_io_display = f"{client_io_threads} (stream override)"
        elif explicit_perf_io:
            client_io_threads = max(1, parse_env_int("PERF_IO_THREADS", 4))
            client_io_display = f"{client_io_threads} (from PERF_IO_THREADS)"
        else:
            default_client_io_values = {
                pattern_default_io_threads(pattern)
                for pattern in selected_patterns
            }
            if len(default_client_io_values) == 1:
                client_io_threads = next(iter(default_client_io_values))
                client_io_display = f"{client_io_threads} (default)"
            else:
                client_io_threads = max(default_client_io_values)
                client_io_display = (
                    "mixed-default("
                    + ",".join(str(v) for v in sorted(default_client_io_values))
                    + ")"
                )

        clients_meta = resolve_clients_meta(selected_patterns) or "100"
        try:
            clients_for_connect = max(1, int(clients_meta))
        except ValueError:
            clients_for_connect = 100

        connect_raw = _read_env_value("PERF_CONNECT_CONCURRENCY") or ""
        connect_display = (
            connect_raw
            if connect_raw
            else f"{resolve_pattern_connect_concurrency(clients_for_connect)} (default)"
        )

        items.extend(
            [
                ("duration_seconds", str(parse_env_int("PERF_DURATION_SECONDS", 5))),
                ("clients", clients_meta),
                ("default_clients", str(default_clients)),
                ("default_stream_clients", str(default_stream_clients)),
                (
                    "service_clients",
                    str(service_clients) if service_clients > 0 else "auto",
                ),
                ("server_io_threads", server_io_display),
                ("client_io_threads", client_io_display),
                ("hwm", hwm_display),
                ("sndhwm", sndhwm_display),
                ("rcvhwm", rcvhwm_display),
                ("sndbuf", sndbuf or "-1"),
                ("rcvbuf", rcvbuf or "-1"),
                (
                    "ctx_auto_hwm_enable",
                    _read_env_value("PERF_CTX_AUTO_HWM_ENABLE") or "core-default",
                ),
                (
                    "ctx_auto_hwm_profile",
                    _read_env_value("PERF_CTX_AUTO_HWM_PROFILE") or "balanced",
                ),
                ("sndtimeo_ms", str(parse_env_int("PERF_SNDTIMEO_MS", 200))),
                ("rcvtimeo_ms", str(parse_env_int("PERF_RCVTIMEO_MS", 200))),
                ("connect_concurrency", connect_display),
                (
                    "connect_ready_timeout_ms",
                    str(parse_env_int("PERF_CONNECT_READY_TIMEOUT_MS", 5000)),
                ),
                (
                    "monitor_hwm_bytes",
                    str(parse_env_int("PERF_MONITOR_HWM_BYTES", 4096000)),
                ),
                ("server_ready_timeout_ms", str(args["server_ready_timeout_ms"])),
                (
                    "server_shutdown_timeout_ms",
                    str(
                        args["server_shutdown_timeout_ms"]
                        if args["server_shutdown_timeout_ms"] is not None
                        else DEFAULT_SERVER_SHUTDOWN_TIMEOUT_MS
                    ),
                ),
                ("server_bind_port", str(args["server_bind_port"])),
                ("transport_transition_ms", str(args["transport_transition_ms"])),
                ("pattern_transition_ms", str(args["pattern_transition_ms"])),
                (
                    "lat_timeout_ms",
                    str(parse_env_int("PERF_LAT_TIMEOUT_MS", 5000)),
                ),
                (
                    "stream_non_tcp_clients_max",
                    str(parse_env_int("PERF_STREAM_NON_TCP_CLIENTS_MAX", 10000)),
                ),
                (
                    "disable_resource_metrics",
                    str(max(0, parse_env_int("PERF_DISABLE_RESOURCE_METRICS", 0))),
                ),
                (
                    "timeout_seconds",
                    str(timeout_override) if timeout_override > 0 else "auto",
                ),
            ]
        )
    else:
        base_hwm = parse_env_int("PERF_SINGLE_HWM", 1000)
        sndhwm = parse_env_int("PERF_SINGLE_SNDHWM", base_hwm)
        rcvhwm = parse_env_int("PERF_SINGLE_RCVHWM", base_hwm)
        duration_seconds = args["single_duration_seconds"]
        if duration_seconds is None:
            duration_seconds = parse_env_int("PERF_SINGLE_DURATION_SECONDS", 5)
        timeout_override = parse_env_int("PERF_SINGLE_TIMEOUT_SECONDS", 0)
        items.extend(
            [
                ("single_duration_seconds", str(duration_seconds)),
                ("single_hwm", str(base_hwm)),
                ("single_sndhwm", str(sndhwm)),
                ("single_rcvhwm", str(rcvhwm)),
                (
                    "single_timeout_seconds",
                    str(timeout_override) if timeout_override > 0 else "auto",
                ),
            ]
        )

    if any(pattern in STREAM_VARIANT_PATTERNS for pattern in selected_patterns):
        items.append(("stream_drain_timeout_ms", str(stream_drain_timeout_ms())))
    return items


def print_effective_options(label, option_items):
    print(f"\n## Effective Options ({label})")
    print(f"- lang: {RESULT_LANG}")
    print(f"- suite: {PERF_MODE}")
    for key, value in option_items:
        print(f"- {key}: {value}")


def resolve_results_root(configured=""):
    if configured:
        return os.path.abspath(configured)
    env_configured = os.environ.get("PERF_RESULTS_DIR", "").strip()
    if env_configured:
        return os.path.abspath(env_configured)
    return os.path.join(SCRIPT_DIR, "results")


def resolve_results_dirs(results_root):
    root = os.path.join(results_root, "multi")
    return {
        "root": root,
        "report": os.path.join(root, "report"),
    }


def parse_raw_csv_list(value, cast_fn=str):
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


def is_default_full_matrix(args, selected_patterns):
    if args["pattern_request"].upper() != "ALL" and os.getenv("PERF_FULL_MATRIX", "") != "1":
        return False
    env_transports = os.environ.get("PERF_TRANSPORTS", "").strip()
    if env_transports and parse_raw_csv_list(env_transports) != ["tcp", "tls", "ws", "wss"]:
        return False
    env_msg_sizes = os.environ.get("PERF_MSG_SIZES", "").strip()
    if env_msg_sizes and parse_raw_csv_list(env_msg_sizes, int) != DEFAULT_MULTI_MSG_SIZES:
        return False
    env_stream_msg_sizes = os.environ.get("PERF_STREAM_MSG_SIZES", "").strip()
    if env_stream_msg_sizes and parse_raw_csv_list(env_stream_msg_sizes, int) != DEFAULT_MULTI_STREAM_MSG_SIZES:
        return False
    expected_patterns = [pattern for _, pattern in MULTI_COMPARISONS]
    return list(selected_patterns) == expected_patterns


def copy_successful_full_run_to_baseline(result_file):
    baseline_dir = os.path.join(SCRIPT_DIR, "baseline")
    os.makedirs(baseline_dir, exist_ok=True)
    baseline_file = os.path.join(baseline_dir, os.path.basename(result_file))
    shutil.copy2(result_file, baseline_file)
    return baseline_file


def resolve_results_max_files():
    raw = os.environ.get("PERF_RESULTS_MAX_FILES", "").strip()
    if not raw:
        return 100
    try:
        value = int(raw)
    except ValueError:
        return 100
    if value < 1:
        return 100
    return value


def prune_result_files(dir_path, max_files, exclude_names=None):
    if max_files < 1 or not os.path.isdir(dir_path):
        return

    excludes = set(exclude_names or [])
    candidates = []
    for entry in os.listdir(dir_path):
        if entry in excludes:
            continue
        if not entry.startswith(f"perf_{RESULT_LANG}_"):
            continue
        if not entry.endswith(".txt"):
            continue
        path = os.path.join(dir_path, entry)
        if not os.path.isfile(path):
            continue
        candidates.append(entry)

    if len(candidates) <= max_files:
        return

    candidates.sort()
    remove_count = len(candidates) - max_files
    for entry in candidates[:remove_count]:
        path = os.path.join(dir_path, entry)
        try:
            os.remove(path)
        except OSError:
            continue


def build_failure_lookup(failures, pattern_name):
    lookup = {}
    for pattern, _lib_name, transport, size, reason in failures:
        if pattern != pattern_name:
            continue
        lookup.setdefault((transport, size), set()).add(reason)
    return lookup


def build_result_filename(tag=""):
    ts = datetime.datetime.now().astimezone().strftime("%Y%m%d_%H%M%S")
    platform_tag = platform.system().strip().lower() or "unknown"
    if platform_tag.startswith("darwin"):
        platform_tag = "macos"
    elif platform_tag.startswith("windows"):
        platform_tag = "windows"
    elif platform_tag.startswith("linux"):
        platform_tag = "linux"
    suite = PERF_MODE
    name = f"perf_{RESULT_LANG}_{suite}_{platform_tag}_{ts}"
    clean_tag = re.sub(r"[^A-Za-z0-9._-]+", "_", (tag or "").strip())
    if clean_tag:
        name = f"{name}_{clean_tag}"
    return f"{name}.txt"


def emit_result_lines(result_map):
    for key in sorted(result_map.keys()):
        pattern, transport, size, metric = key
        value = result_map[key]
        precision = 6 if metric.startswith("latency") else 3
        value_text = (f"invalid:{value.reason}" if isinstance(value, InvalidMetric)
                      else f"{value:.{precision}f}")
        print(
            f"RESULT,current,{display_pattern_name(pattern)},"
            f"{transport},{size},{metric},{value_text}"
        )


def parse_args():
    mode_scope = f"{PERF_MODE} patterns"
    usage = (
        "Usage: run_comparison.py [PATTERN] [options]\n\n"
        "Measure current zlink benchmarks.\n\n"
        f"Note: PATTERN=ALL includes {mode_scope} by default.\n\n"
        "Options:\n"
        "  --runs N                     Iterations per configuration (default: 1)\n"
        "  --duration N                 Override PERF_SINGLE_DURATION_SECONDS (single patterns)\n"
        "  --latency-duration N         Multi latency seconds (default: throughput duration)\n"
        "  --monitor-hwm-bytes BYTES    Monitor queue limit in bytes\n"
        "  --build-dir PATH             Binding-local runtime bin directory (default: bindings/cpp/perf/.runtime/<suite>/bin)\n"
        "  --pin-cpu                    Pin CPU core during benchmarks (Linux taskset)\n"
        "  --results-dir PATH           Results root directory (default: bindings/cpp/perf/results)\n"
        "  --results-tag NAME           Optional suffix tag for saved filenames\n"
        "  --result-file PATH           Explicit result file path\n"
        "  --multi-transport-transition-ms N  Transport transition cooldown (ms)\n"
        "  --multi-pattern-transition-ms N    Pattern transition cooldown (ms)\n"
        "  --multi-server-ready-timeout-ms N  Server READY wait timeout (ms)\n"
        "  --multi-server-shutdown-timeout-ms N  Server shutdown wait timeout (ms)\n"
        "  --multi-server-bind-port N    Server bind port (0=auto)\n"
        "  -h, --help                   Show this help\n"
        "  Missing benchmark binaries are auto-built via cmake --build.\n"
    )
    p_req = "ALL"
    num_runs = DEFAULT_NUM_RUNS
    single_duration_seconds = None
    latency_duration_seconds = None
    monitor_hwm_bytes = None
    build_dir = ""
    pin_cpu = False

    results_dir = os.environ.get("PERF_RESULTS_DIR", "").strip()
    results_tag = os.environ.get("PERF_RESULTS_TAG", "").strip()
    result_file = ""
    recv_mode = "recv"
    transport_transition_ms = max(
        0, parse_env_int("PERF_TRANSPORT_TRANSITION_MS", 3000)
    )
    pattern_transition_ms = max(
        0, parse_env_int("PERF_PATTERN_TRANSITION_MS", 3000)
    )
    server_ready_timeout_ms = max(
        0, parse_env_int("PERF_SERVER_READY_TIMEOUT_MS", 10000)
    )
    server_shutdown_timeout_ms = parse_env_int("PERF_SERVER_SHUTDOWN_TIMEOUT_MS", None)
    if server_shutdown_timeout_ms is not None:
        server_shutdown_timeout_ms = max(0, server_shutdown_timeout_ms)
    server_bind_port = max(0, parse_env_int("PERF_SERVER_BIND_PORT", 0))

    i = 1
    while i < len(sys.argv):
        arg = sys.argv[i]
        if arg in ("-h", "--help"):
            print(usage)
            sys.exit(0)
        if arg == "--pin-cpu":
            pin_cpu = True
        elif arg == "--runs":
            if i + 1 >= len(sys.argv):
                print("Error: --runs requires a value.", file=sys.stderr)
                sys.exit(1)
            try:
                num_runs = int(sys.argv[i + 1])
            except ValueError:
                print("Error: --runs must be an integer.", file=sys.stderr)
                sys.exit(1)
            i += 1
        elif arg.startswith("--runs="):
            try:
                num_runs = int(arg.split("=", 1)[1])
            except ValueError:
                print("Error: --runs must be an integer.", file=sys.stderr)
                sys.exit(1)
        elif arg == "--duration":
            if i + 1 >= len(sys.argv):
                print("Error: --duration requires a value.", file=sys.stderr)
                sys.exit(1)
            try:
                single_duration_seconds = int(sys.argv[i + 1])
            except ValueError:
                print("Error: --duration must be an integer.", file=sys.stderr)
                sys.exit(1)
            i += 1
        elif arg.startswith("--duration="):
            try:
                single_duration_seconds = int(arg.split("=", 1)[1])
            except ValueError:
                print("Error: --duration must be an integer.", file=sys.stderr)
                sys.exit(1)
        elif arg in ("--latency-duration", "--monitor-hwm-bytes"):
            if i + 1 >= len(sys.argv):
                print(f"Error: {arg} requires a value.", file=sys.stderr)
                sys.exit(1)
            value = sys.argv[i + 1]
            try:
                parsed = int(value)
            except ValueError:
                print(f"Error: {arg} must be an integer.", file=sys.stderr)
                sys.exit(1)
            if arg == "--latency-duration":
                latency_duration_seconds = parsed
            else:
                monitor_hwm_bytes = parsed
            i += 1
        elif arg.startswith(("--latency-duration=", "--monitor-hwm-bytes=")):
            option, value = arg.split("=", 1)
            try:
                parsed = int(value)
            except ValueError:
                print(f"Error: {option} must be an integer.", file=sys.stderr)
                sys.exit(1)
            if option == "--latency-duration":
                latency_duration_seconds = parsed
            else:
                monitor_hwm_bytes = parsed
        elif arg == "--build-dir":
            if i + 1 >= len(sys.argv):
                print("Error: --build-dir requires a value.", file=sys.stderr)
                sys.exit(1)
            build_dir = sys.argv[i + 1]
            i += 1
        elif arg == "--results-dir":
            if i + 1 >= len(sys.argv):
                print("Error: --results-dir requires a value.", file=sys.stderr)
                sys.exit(1)
            results_dir = sys.argv[i + 1].strip()
            i += 1
        elif arg == "--results-tag":
            if i + 1 >= len(sys.argv):
                print("Error: --results-tag requires a value.", file=sys.stderr)
                sys.exit(1)
            results_tag = sys.argv[i + 1].strip()
            i += 1
        elif arg.startswith("--results-tag="):
            results_tag = arg.split("=", 1)[1].strip()
        elif arg == "--result-file":
            if i + 1 >= len(sys.argv):
                print("Error: --result-file requires a value.", file=sys.stderr)
                sys.exit(1)
            result_file = sys.argv[i + 1].strip()
            i += 1
        elif arg == "--multi-transport-transition-ms":
            if i + 1 >= len(sys.argv):
                print(
                    "Error: --multi-transport-transition-ms requires a value.",
                    file=sys.stderr,
                )
                sys.exit(1)
            try:
                transport_transition_ms = int(sys.argv[i + 1])
            except ValueError:
                print(
                    "Error: --multi-transport-transition-ms must be an integer.",
                    file=sys.stderr,
                )
                sys.exit(1)
            i += 1
        elif arg == "--multi-pattern-transition-ms":
            if i + 1 >= len(sys.argv):
                print(
                    "Error: --multi-pattern-transition-ms requires a value.",
                    file=sys.stderr,
                )
                sys.exit(1)
            try:
                pattern_transition_ms = int(sys.argv[i + 1])
            except ValueError:
                print(
                    "Error: --multi-pattern-transition-ms must be an integer.",
                    file=sys.stderr,
                )
                sys.exit(1)
            i += 1
        elif arg == "--multi-server-ready-timeout-ms":
            if i + 1 >= len(sys.argv):
                print(
                    "Error: --multi-server-ready-timeout-ms requires a value.",
                    file=sys.stderr,
                )
                sys.exit(1)
            try:
                server_ready_timeout_ms = int(sys.argv[i + 1])
            except ValueError:
                print(
                    "Error: --multi-server-ready-timeout-ms must be an integer.",
                    file=sys.stderr,
                )
                sys.exit(1)
            i += 1
        elif arg == "--multi-server-shutdown-timeout-ms":
            if i + 1 >= len(sys.argv):
                print(
                    "Error: --multi-server-shutdown-timeout-ms requires a value.",
                    file=sys.stderr,
                )
                sys.exit(1)
            try:
                server_shutdown_timeout_ms = int(sys.argv[i + 1])
            except ValueError:
                print(
                    "Error: --multi-server-shutdown-timeout-ms must be an integer.",
                    file=sys.stderr,
                )
                sys.exit(1)
            i += 1
        elif arg == "--multi-server-bind-port":
            if i + 1 >= len(sys.argv):
                print(
                    "Error: --multi-server-bind-port requires a value.",
                    file=sys.stderr,
                )
                sys.exit(1)
            try:
                server_bind_port = int(sys.argv[i + 1])
            except ValueError:
                print(
                    "Error: --multi-server-bind-port must be an integer.",
                    file=sys.stderr,
                )
                sys.exit(1)
            i += 1
        elif arg.startswith("--"):
            print(f"Error: unknown option: {arg}", file=sys.stderr)
            print("Use --help to see available options.", file=sys.stderr)
            sys.exit(1)
        elif not arg.startswith("--") and p_req == "ALL":
            p_req = arg.upper()
        elif not arg.startswith("--"):
            print(f"Error: unexpected positional argument: {arg}", file=sys.stderr)
            print("Use comma-separated PATTERN in a single positional arg.", file=sys.stderr)
            sys.exit(1)
        i += 1

    if num_runs < 1:
        print("Error: --runs must be >= 1.", file=sys.stderr)
        sys.exit(1)
    if single_duration_seconds is not None and single_duration_seconds < 1:
        print("Error: --duration must be >= 1.", file=sys.stderr)
        sys.exit(1)
    if latency_duration_seconds is not None and latency_duration_seconds < 1:
        print("Error: --latency-duration must be >= 1.", file=sys.stderr)
        sys.exit(1)
    if monitor_hwm_bytes is not None and monitor_hwm_bytes < 0:
        print("Error: --monitor-hwm-bytes must be >= 0.", file=sys.stderr)
        sys.exit(1)
    for key, value in (
        ("multi-transport-transition-ms", transport_transition_ms),
        ("multi-pattern-transition-ms", pattern_transition_ms),
        ("multi-server-ready-timeout-ms", server_ready_timeout_ms),
        ("multi-server-shutdown-timeout-ms", server_shutdown_timeout_ms),
    ):
        if value is not None and value < 0:
            print(f"Error: --{key} must be >= 0.", file=sys.stderr)
            sys.exit(1)
    if server_bind_port < 0 or server_bind_port > 65535:
        print("Error: --multi-server-bind-port must be in range 0..65535.", file=sys.stderr)
        sys.exit(1)

    return {
        "pattern_request": p_req,
        "num_runs": num_runs,
        "single_duration_seconds": single_duration_seconds,
        "latency_duration_seconds": latency_duration_seconds,
        "monitor_hwm_bytes": monitor_hwm_bytes,
        "build_dir": build_dir,
        "pin_cpu": pin_cpu,
        "results_dir": results_dir,
        "results_tag": results_tag,
        "result_file": result_file,
        "recv_mode": recv_mode,
        "transport_transition_ms": transport_transition_ms,
        "pattern_transition_ms": pattern_transition_ms,
        "server_ready_timeout_ms": server_ready_timeout_ms,
        "server_shutdown_timeout_ms": server_shutdown_timeout_ms,
        "server_bind_port": server_bind_port,
    }


def main():
    global BUILD_DIR, CURRENT_LIB_DIR, base_env

    args = parse_args()
    os.environ["PERF_RECV_MODE"] = args["recv_mode"]
    p_req = args["pattern_request"]
    num_runs = args["num_runs"]
    build_dir = args["build_dir"]
    pin_cpu = args["pin_cpu"]

    if build_dir:
        BUILD_DIR = normalize_build_dir(build_dir)
    else:
        BUILD_DIR = normalize_build_dir(BUILD_DIR)

    CURRENT_LIB_DIR = derive_current_lib_dir(BUILD_DIR)
    if pin_cpu:
        base_env["PERF_TASKSET"] = "1"
        os.environ["PERF_TASKSET"] = "1"
    if args["single_duration_seconds"] is not None:
        duration_seconds = str(args["single_duration_seconds"])
        base_env["PERF_SINGLE_DURATION_SECONDS"] = duration_seconds
        os.environ["PERF_SINGLE_DURATION_SECONDS"] = duration_seconds
    if args["latency_duration_seconds"] is not None:
        value = str(args["latency_duration_seconds"])
        base_env["PERF_MULTI_LATENCY_DURATION_SECONDS"] = value
        os.environ["PERF_MULTI_LATENCY_DURATION_SECONDS"] = value
    if args["monitor_hwm_bytes"] is not None:
        value = str(args["monitor_hwm_bytes"])
        base_env["PERF_MULTI_MONITOR_HWM_BYTES"] = value
        os.environ["PERF_MULTI_MONITOR_HWM_BYTES"] = value
    timeout_env_values = {
        "PERF_SERVER_READY_TIMEOUT_MS": str(args["server_ready_timeout_ms"]),
        "PERF_SERVER_BIND_PORT": str(args["server_bind_port"]),
    }
    for env_key, env_value in timeout_env_values.items():
        base_env[env_key] = env_value
        os.environ[env_key] = env_value
    if args["server_shutdown_timeout_ms"] is not None:
        key = "PERF_SERVER_SHUTDOWN_TIMEOUT_MS"
        set_env_pair(base_env, key, args["server_shutdown_timeout_ms"])
        set_env_pair(os.environ, key, args["server_shutdown_timeout_ms"])

    comparisons = list(MULTI_COMPARISONS if IS_MULTI_MODE else SINGLE_COMPARISONS)

    if p_req == "ALL":
        requested = None
        requested_order = None
    else:
        requested_tokens = [p.strip().upper() for p in p_req.split(",") if p.strip()]
        if not requested_tokens:
            print("Error: --pattern requires at least one value.", file=sys.stderr)
            sys.exit(1)
        requested_order = expand_pattern_aliases_ordered(requested_tokens)
        requested = set(requested_order)

    known_patterns = {p_name for _, p_name in comparisons}
    if requested is not None:
        unknown_patterns = sorted(requested - known_patterns)
        if unknown_patterns:
            print(
                "Error: unsupported patterns: " + ", ".join(unknown_patterns),
                file=sys.stderr,
            )
            sys.exit(1)

    if requested_order is None:
        selected_patterns = [p_name for _, p_name in comparisons]
    else:
        selected_patterns = list(requested_order)
    unsupported_patterns = collect_unsupported_patterns(
        selected_patterns, args["recv_mode"]
    )
    if unsupported_patterns:
        print(
            "Error: unsupported --recv mode for patterns: "
            + ", ".join(sorted(set(unsupported_patterns))),
            file=sys.stderr,
        )
        sys.exit(1)
    only_run = bool(selected_patterns) and all(is_pattern(p) for p in selected_patterns)

    results_root = resolve_results_root(args["results_dir"])
    results_layout = resolve_results_dirs(results_root)
    result_file = args["result_file"]
    if not result_file:
        tag = args["results_tag"]
        result_file = os.path.join(results_layout["report"], build_result_filename(tag))

    missing_current = collect_missing_patterns(comparisons, requested)
    skip_auto_build = (
        os.environ.get("PERF_SKIP_AUTO_BUILD", "0") == "1"
        or os.environ.get("PERF_NO_AUTOBUILD", "0") == "1"
    )
    if missing_current and not skip_auto_build:
        cmake_build_dir = derive_cmake_build_dir(BUILD_DIR)
        if not cmake_build_dir:
            print(
                f"Error: missing benchmark binaries in {BUILD_DIR} and failed to derive CMake build dir.",
                file=sys.stderr,
            )
            print(
                "Hint: run the binding wrapper so bindings/cpp/perf/.runtime/<suite>/bin is prepared, or pass that runtime bin directory with --build-dir.",
                file=sys.stderr,
            )
            if missing_current:
                print("  current missing: " + ", ".join(missing_current), file=sys.stderr)
            sys.exit(1)

        build_targets = collect_missing_build_targets(comparisons, requested)
        build_rc = run_cmake_build(cmake_build_dir, build_targets)
        if build_rc != 0:
            print(f"Error: auto-build failed with exit code {build_rc}.", file=sys.stderr)
            sys.exit(build_rc)

    missing_current = collect_missing_patterns(comparisons, requested)

    if missing_current:
        if skip_auto_build:
            print(
                "Error: benchmark binaries are missing and auto-build is disabled "
                "(PERF_SKIP_AUTO_BUILD=1 or PERF_NO_AUTOBUILD=1).",
                file=sys.stderr,
            )
        print(
            "Error: current benchmark binaries are missing for patterns: "
            + ", ".join(missing_current),
            file=sys.stderr,
        )
        if not skip_auto_build:
            print(
                "Auto-build was attempted but some current binaries are still missing.",
                file=sys.stderr,
            )
        sys.exit(1)

    result_parent = os.path.dirname(result_file)
    if result_parent:
        os.makedirs(result_parent, exist_ok=True)
    result_log_fh = open(result_file, "w", encoding="utf-8", buffering=1)
    orig_stdout = sys.stdout
    orig_stderr = sys.stderr
    sys.stdout = TeeStream(orig_stdout, result_log_fh)
    sys.stderr = TeeStream(orig_stderr, result_log_fh)

    meta_items = build_meta_items(num_runs, selected_patterns)
    print_meta_lines(meta_items)
    effective_options = build_effective_option_items(args, selected_patterns)
    print_effective_options("start", effective_options)

    all_failures = []
    all_skips = []
    status_counts = {"success": 0, "unsupported": 0, "skip": 0, "fail": 0}
    current_results = {}
    expected_result_lines = 0
    actual_result_lines = 0
    comparison_by_pattern = {p_name: current_bin for current_bin, p_name in comparisons}
    selected_comparisons = [
        (comparison_by_pattern[p_name], p_name) for p_name in selected_patterns
    ]
    pattern_transition_ms = args["pattern_transition_ms"] if only_run else 0

    for pattern_idx, (current_bin, p_name) in enumerate(selected_comparisons):
        if pattern_idx > 0:
            print("")
            print(PATTERN_SEPARATOR)
            print("")

        pattern_header = (
            f"## PATTERN: {display_pattern_name(p_name)} "
            f"({pattern_direction_label(p_name)})"
        )
        print(pattern_header)

        pattern_transports = select_transports(p_name)
        if not pattern_transports:
            print(f"  Skipping {p_name}: no matching transports.")
            all_skips.append((p_name, "no_matching_transports"))
            status_counts["skip"] += 1
            continue

        c_stats, failures = collect_data(current_bin, "current", p_name, num_runs, pattern_transports, None)
        all_failures.extend(failures)
        failure_lookup = build_failure_lookup(failures, p_name)

        # Classify statuses and collect RESULT lines.
        is_multi = is_pattern(p_name)
        sizes = STREAM_MSG_SIZES if p_name in STREAM_VARIANT_PATTERNS else MSG_SIZES
        for tr in pattern_transports:
            for sz in sizes:
                unsupported = bool(c_stats.get(f"{tr}|{sz}|unsupported", 0))
                skipped = bool(c_stats.get(f"{tr}|{sz}|skip", 0))
                reasons = set(failure_lookup.get((tr, sz), set()))

                tp_key = f"{tr}|{sz}|throughput"
                bw_key = f"{tr}|{sz}|bandwidth"
                lat_key = f"{tr}|{sz}|latency"
                lat95_key = f"{tr}|{sz}|{LATENCY_P95_METRIC}"
                lat99_key = f"{tr}|{sz}|{LATENCY_P99_METRIC}"
                has_tp = tp_key in c_stats
                has_bw = bw_key in c_stats
                has_lat = lat_key in c_stats
                if not unsupported and not skipped and (not has_tp or not has_bw or not has_lat):
                    reasons.add("missing_result")

                if unsupported:
                    status = "unsupported"
                elif skipped:
                    status = "skip"
                    skip_reason = c_stats.get(f"{tr}|{sz}|skip_reason", "skip")
                    all_skips.append((f"{p_name} {tr} {sz}B", str(skip_reason)))
                elif reasons:
                    status = "fail"
                    expected_result_lines += REQUIRED_RESULT_METRIC_COUNT
                else:
                    status = "success"
                    ct = c_stats.get(tp_key, 0)
                    cb = c_stats.get(bw_key, 0)
                    cl = c_stats.get(lat_key, 0)
                    _, cl95, cl99 = resolve_latency_triplet(
                        cl,
                        c_stats.get(lat95_key),
                        c_stats.get(lat99_key),
                    )
                    current_results[(p_name, tr, sz, "throughput")] = ct
                    current_results[(p_name, tr, sz, "bandwidth")] = cb
                    current_results[(p_name, tr, sz, "latency")] = cl
                    current_results[(p_name, tr, sz, LATENCY_P95_METRIC)] = cl95
                    current_results[(p_name, tr, sz, LATENCY_P99_METRIC)] = cl99
                    expected_result_lines += REQUIRED_RESULT_METRIC_COUNT
                    actual_result_lines += REQUIRED_RESULT_METRIC_COUNT

                status_counts[status] += 1

        if FAIL_FAST and failures:
            break

        if pattern_transition_ms > 0 and (pattern_idx + 1) < len(selected_comparisons):
            print(f"[pattern cooldown {pattern_transition_ms}ms]")
            time.sleep(pattern_transition_ms / 1000.0)

    print_effective_options("result", effective_options)
    unique_failures = sorted(
        set(all_failures), key=lambda item: (item[0], item[2], item[3], item[4])
    )
    stream_failures = [
        failure for failure in unique_failures
        if failure[0] in STREAM_VARIANT_PATTERNS and failure[4] in STREAM_FAILURE_LINES.values()
    ]
    if current_results or stream_failures:
        print("\n## Result Data")
        emit_result_lines(current_results)
        for pattern, lib_name, tr, size, reason in stream_failures:
            print(f"FAIL,{lib_name},{pattern},{tr},{size},{reason}")

    run_status = "complete" if expected_result_lines == actual_result_lines else "partial"
    should_update_baseline = run_status == "complete" and is_default_full_matrix(
        args, selected_patterns
    )
    preserve_result_file = bool(args["results_tag"] or args["result_file"])
    if not preserve_result_file:
        max_files = resolve_results_max_files()
        prune_result_files(
            os.path.dirname(result_file),
            max_files,
            exclude_names=[os.path.basename(result_file)],
        )
    print("\n## Completion")
    print(f"- success: {status_counts['success']}")
    print(f"- unsupported: {status_counts['unsupported']}")
    print(f"- skip: {status_counts['skip']}")
    print(f"- fail: {status_counts['fail']}")
    print(f"- status: {run_status}")
    print(f"- expected_result_lines: {expected_result_lines}")
    print(f"- actual_result_lines: {actual_result_lines}")

    if all_skips:
        print("\n## Skips")
        for pattern, reason in all_skips:
            print(f"- {display_pattern_label(pattern)}: {reason}")

    if all_failures:
        print("\n## Failures")
        for pattern, lib_name, tr, sz, reason in unique_failures:
            print(
                f"- {display_pattern_name(pattern)} {lib_name} "
                f"{tr} {sz}B: {reason}"
            )

    print(f"\nSaved result file: {result_file} (status={run_status})")

    sys.stdout = orig_stdout
    sys.stderr = orig_stderr
    result_log_fh.close()
    if should_update_baseline:
        baseline_file = copy_successful_full_run_to_baseline(result_file)
        print(f"Updated baseline file: {baseline_file}")
    if run_status != "complete":
        raise SystemExit(1)
    raise SystemExit(0)


if __name__ == "__main__":
    main()
