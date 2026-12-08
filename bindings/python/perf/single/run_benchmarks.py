import argparse
import csv
import json
import math
import os
import re
import subprocess
import sys
import tempfile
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
    SINGLE_WARMUP_MS,
    build_report_path,
    parse_result_lines,
    pin_current_process_cpu0,
    resolve_single_recv_timeout_ms,
    resolve_single_send_timeout_ms,
    resolve_single_timeout_seconds,
)
from perf_report import REQUIRED_METRICS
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
    socket_rows: tuple = ()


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
    try:
        args.sndtimeo_ms = resolve_single_send_timeout_ms()
        args.rcvtimeo_ms = resolve_single_recv_timeout_ms()
        args.pubsub_rcvtimeo_ms = resolve_single_recv_timeout_ms(pubsub=True)
    except ValueError as exc:
        parser.error(str(exc))
    return args


def _last_line(lines):
    return next((line.strip() for line in reversed(lines) if line.strip()), "")


def _capture_stderr(stderr, env):
    if isinstance(stderr, bytes):
        stderr = stderr.decode(errors="replace")
    socket_rows = []
    diagnostics = []
    for line in (stderr or "").splitlines():
        if line.startswith("SOCKET_OPTIONS,"):
            socket_rows.append(tuple(line.split(",")))
        else:
            diagnostics.append(line)
    if env.get("PERF_DEBUG") == "1" and diagnostics:
        print("\n".join(diagnostics), file=sys.stderr, flush=True)
    return tuple(socket_rows), diagnostics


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
    except subprocess.TimeoutExpired as exc:
        socket_rows, _ = _capture_stderr(exc.stderr, env)
        return CaseResult("FAIL", f"timeout after {timeout}s", socket_rows=socket_rows)
    socket_rows, stderr_lines = _capture_stderr(result.stderr, env)
    stdout_lines = result.stdout.splitlines()
    if result.returncode:
        details = _last_line(stderr_lines or stdout_lines)
        return CaseResult(
            "FAIL", f"rc={result.returncode} {details}".rstrip(), socket_rows=socket_rows,
        )
    for line in stdout_lines:
        token = line.partition(",")[0]
        if token in ("SKIP", "UNSUPPORTED"):
            return CaseResult(token, line, socket_rows=socket_rows)
    rows = tuple(parse_result_lines(result.stdout))
    if len(rows) != len(REQUIRED_METRICS) or {row["metric"] for row in rows} != set(REQUIRED_METRICS):
        return CaseResult("FAIL", "rc=0 incomplete RESULT metrics", socket_rows=socket_rows)
    try:
        if any(
            (row["lib"], row["pattern"], row["transport"], row["size"])
            != ("current", pattern, transport, str(msg_size))
            or not math.isfinite(float(row["value"]))
            for row in rows
        ):
            return CaseResult("FAIL", "rc=0 invalid RESULT metrics", socket_rows=socket_rows)
    except ValueError:
        return CaseResult("FAIL", "rc=0 invalid RESULT metrics", socket_rows=socket_rows)
    return CaseResult("OK", rows=rows, socket_rows=socket_rows)


def _run_cases(args, env, timeout, transition_ms, fail_fast):
    case_ordinal = 0
    for pattern in args.patterns:
        for transport_index, transport in enumerate(args.transports):
            print(f"Testing {pattern} over {transport}", file=sys.stderr, flush=True)
            for _ in range(args.runs):
                for size in args.msg_sizes:
                    case_ordinal += 1
                    case = _run_pattern(
                        env, timeout, pattern, transport, size, case_ordinal, args.duration,
                    )
                    yield (pattern, transport, size), case
                    if fail_fast and case.status == "FAIL":
                        return
            if transport_index + 1 < len(args.transports):
                cooldown_ms = transition_ms
                if transport in ("ws", "wss") and args.transports[transport_index + 1] == "inproc":
                    cooldown_ms = max(cooldown_ms, SINGLE_WS_TO_INPROC_COOLDOWN_MS)
                if cooldown_ms:
                    print(f"    [transport cooldown {cooldown_ms}ms]", file=sys.stderr, flush=True)
                    time.sleep(cooldown_ms / 1000)


def _case_status(cases, runs):
    for run, case in enumerate(cases, 1):
        if case.status == "FAIL":
            reason = f"run {run}/{runs}: {case.reason}" if runs > 1 else case.reason
            return "fail", reason
    if len(cases) < runs:
        return "fail", "not run after fail-fast"
    if all(case.status == "OK" for case in cases):
        return "success", ""
    if all(case.status == "UNSUPPORTED" for case in cases):
        return "unsupported", cases[0].reason
    if all(case.status == "SKIP" for case in cases):
        return "skip", cases[0].reason
    return "fail", "inconsistent status across runs"


def _write_report_inputs(outcomes, runs, metrics_path, cases_path, sockets_path):
    with metrics_path.open("w", encoding="utf-8", newline="") as metrics_file, \
            cases_path.open("w", encoding="utf-8", newline="") as cases_file, \
            sockets_path.open("w", encoding="utf-8", newline="") as sockets_file:
        metrics = csv.writer(metrics_file)
        cases = csv.writer(cases_file)
        sockets = csv.writer(sockets_file)
        for key, attempts in outcomes.items():
            status, reason = _case_status(attempts, runs)
            cases.writerow((*key, status, reason))
            for run, attempt in enumerate(attempts, 1):
                sockets.writerows((*key, run, *row) for row in attempt.socket_rows)
                if status == "success":
                    metrics.writerows(
                        (*key, run, row["metric"], row["value"]) for row in attempt.rows
                    )


def _core_metadata(runtime_info):
    runtime_path = Path(runtime_info.path)
    core_path = REPO_ROOT / "core"
    if core_path in runtime_path.parents:
        def git(*args):
            return subprocess.check_output(
                ["git", "-C", str(core_path), *args], text=True, stderr=subprocess.DEVNULL,
            ).strip()

        try:
            revision = git("rev-parse", "HEAD")
            if git("status", "--porcelain"):
                revision += "-dirty"
        except (OSError, subprocess.CalledProcessError):
            revision = "unknown"
        for build_dir in runtime_path.parents:
            if build_dir == core_path:
                break
            try:
                cache = (build_dir / "CMakeCache.txt").read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                continue
            match = re.search(r"^CMAKE_BUILD_TYPE:[^=]+=(.*)$", cache, re.MULTILINE)
            return revision, (match[1].strip() if match else "") or "unknown"
        return revision, "unknown"

    # Tie package metadata to the actual library by its SHA-256.
    package_prefix = runtime_path.parent.parent
    manifest = package_prefix / "share" / "zlink" / "core-package-provenance.json"
    try:
        provenance = json.loads(manifest.read_text(encoding="utf-8"))
        if provenance["runtime"]["sha256"] != runtime_info.sha256:
            return "unknown", "unknown"
        source = provenance["source"]
        recorded_revision = source["revision"]
    except (OSError, ValueError, KeyError, TypeError):
        return "unknown", "unknown"
    revision = recorded_revision.strip() if isinstance(recorded_revision, str) else ""
    revision = revision or "unknown"
    if source.get("dirty") is True and revision != "unknown":
        revision += "-dirty"

    # An installed CMake configuration can identify the build of this exact library.
    relative_runtime = runtime_path.relative_to(package_prefix).as_posix()
    location = re.compile(
        rf'\bIMPORTED_LOCATION_(\w+) "\$\{{_IMPORT_PREFIX\}}/{re.escape(relative_runtime)}"'
    )
    configurations = set()
    for targets in (package_prefix / "lib" / "cmake" / "zlink").glob("zlinkTargets-*.cmake"):
        try:
            configurations.update(location.findall(targets.read_text(encoding="utf-8")))
        except (OSError, UnicodeError):
            return revision, "unknown"
    build_types = {kind.upper(): kind for kind in ("Debug", "Release", "RelWithDebInfo", "MinSizeRel")}
    if len(configurations) == 1:
        config = configurations.pop()
        if config != "NOCONFIG":
            return revision, build_types.get(config, config)
    return revision, "unknown"


def _render_report(args, env, outcomes, start_time, fail_fast, timeout, core_revision, build_type):
    with tempfile.TemporaryDirectory(prefix="python-single-perf-") as temp_dir:
        temp_dir = Path(temp_dir)
        metrics = temp_dir / "metrics.csv"
        cases = temp_dir / "cases.csv"
        sockets = temp_dir / "socket-options.csv"
        _write_report_inputs(outcomes, args.runs, metrics, cases, sockets)

        if args.smoke:
            report = args.output or temp_dir / "report.txt"
        else:
            report = build_report_path(
                lang="python", suite="single", results_dir=args.results_dir, tag=args.results_tag,
            )
        elapsed = time.perf_counter() - start_time
        cmd = [
            sys.executable, str(PERF_DIR / "perf_report.py"), "render-single",
            "--metrics", str(metrics),
            "--cases", str(cases),
            "--socket-options", str(sockets),
            f"--report={report.absolute()}",
            "--lang", "python",
            "--patterns", ",".join(args.patterns),
            f"--transports={','.join(args.transports)}",
            "--msg-sizes", ",".join(map(str, args.msg_sizes)),
            "--runs", str(args.runs),
            "--duration", str(args.duration),
            "--sndtimeo-ms", str(args.sndtimeo_ms),
            "--rcvtimeo-ms", str(args.rcvtimeo_ms),
            "--pubsub-rcvtimeo-ms", str(args.pubsub_rcvtimeo_ms),
            "--warmup-ms", str(SINGLE_WARMUP_MS),
            "--timeout-seconds", str(timeout),
            "--build-type", build_type,
            "--core-revision", core_revision,
            f"--results-tag={args.results_tag or ''}",
            "--elapsed-seconds", str(elapsed),
            "--pin-cpu", str(int(args.pin_cpu)),
            "--io-threads", str(args.io_threads),
            "--fail-fast", str(int(fail_fast)),
        ]
        if args.output and not args.smoke:
            cmd.append(f"--output={args.output.absolute()}")
        if args.batch is not None:
            cmd.extend(("--batch", str(args.batch)))
        if env.get(SINGLE_MANUAL_OVERRIDES) == "1":
            cmd.append("--allow-manual-socket-overrides")
            for name, variable in SOCKET_OVERRIDE_ENV.items():
                value = env.get(variable)
                if value:
                    cmd.append(f"--{name.replace('_', '-')}={value}")
            if args.buf is not None:
                cmd.append(f"--buf={args.buf}")
        return subprocess.run(cmd, cwd=REPO_ROOT, env=env).returncode


def main(argv=None):
    start_time = time.perf_counter()
    args = parse_args(argv)
    if args.pin_cpu and not pin_current_process_cpu0():
        print("warning: cpu pinning requested but could not pin to cpu 0", file=sys.stderr)
    env = dict(os.environ)
    runtime_info = configure_runtime(env, REPO_ROOT)
    require_binding_runtime(args.build_dir)
    env.setdefault("PERF_CORE_RUNTIME", str(runtime_info.path))
    core_revision, build_type = _core_metadata(runtime_info)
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
    fail_fast = env.get("PERF_FAIL_FAST") == "1"
    outcomes = {
        (pattern, transport, size): []
        for pattern in args.patterns
        for transport in args.transports
        for size in args.msg_sizes
    }
    for key, case in _run_cases(args, env, timeout, transition_ms, fail_fast):
        outcomes[key].append(case)

    exit_code = _render_report(args, env, outcomes, start_time, fail_fast, timeout, core_revision, build_type)
    if args.smoke and exit_code in (0, 1):
        print(f"Smoke completion: status={'complete' if exit_code == 0 else 'partial'}", flush=True)
    elapsed = int(time.perf_counter() - start_time)
    print(f"Total benchmark time: {elapsed}s ({elapsed}s, exit={exit_code})", flush=True)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
