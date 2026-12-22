#!/usr/bin/env python3
"""Run one same-language DEALER/ROUTER comparison cell."""
import argparse
import json
import os
from pathlib import Path
import re
import select
import shlex
import signal
import subprocess
import sys
import tempfile
from provenance import sha256, verify_runtime_hashes

ROOT = Path(__file__).resolve().parents[3]
_RUNNER_DIR = str(ROOT / "framework/perf/runner")
if _RUNNER_DIR not in sys.path:
    sys.path.append(_RUNNER_DIR)
from cpuset import CpusetMismatchError, parse_role_cpusets, taskset_command, verify_process_cpuset  # noqa: E402

LANGUAGES = ("cpp", "dotnet", "node", "java", "kotlin")
TARGET_HANDLINGS = ("receive-thread", "workers")
# The sources that take the target's structure as their last argument and check replies the same way.
SOURCE_HANDLING_LANGUAGES = ("cpp",)
TARGET_HANDLING_FILE = Path(__file__).with_name("target_handling.json")
PEER_METRIC_FIELDS = ("peerMeasurementSeconds", "peerCpuCores", "peerFramesReceived",
                      "peerFramesTotal",
                      "peerBytesReceived", "peerFramesPerSecond", "peerBytesPerSecond")
DRAIN_SOURCE = ROOT / "bindings/cpp/perf/multi/common/perf_common_multi.hpp"


def drain_timeout_ms():
    match = re.search(r"default_send_drain_timeout_ms\s*=\s*(\d+)", DRAIN_SOURCE.read_text())
    if match is None:
        raise ValueError("missing comparison drain limit")
    return int(match.group(1))


def configured_target_handling(language, mode):
    """The structure fixed for this language and mode; None when its target takes no handling argument."""
    modes = json.loads(TARGET_HANDLING_FILE.read_text()).get(language)
    return None if modes is None else modes[mode]


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--language", choices=LANGUAGES, required=True)
    parser.add_argument("--launcher", type=Path, required=True)
    parser.add_argument("--peer-binary", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--build-provenance", type=Path, required=True)
    parser.add_argument("--mode", choices=("send", "request"), required=True)
    parser.add_argument("--target-handling", choices=TARGET_HANDLINGS,
                        help=f"target structure (default: {TARGET_HANDLING_FILE.name})")
    parser.add_argument("--payload-size", type=int, choices=(1024, 4096), required=True)
    parser.add_argument("--concurrency", type=int, required=True)
    parser.add_argument("--warmup-seconds", type=int, required=True)
    parser.add_argument("--duration-seconds", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--cell-id", required=True)
    args = parser.parse_args(argv)
    if not args.run_id.strip() or not args.cell_id.strip():
        parser.error("--run-id and --cell-id must be nonempty")
    if args.concurrency < 1 or args.warmup_seconds < 0 or args.duration_seconds < 1:
        parser.error("invalid comparison cell")
    for path in (args.launcher, args.binary, args.build_provenance, args.peer_binary):
        if not path.is_file():
            parser.error(f"missing executable or provenance: {path}")
    configured = configured_target_handling(args.language, args.mode)
    if configured is None and args.target_handling is not None:
        parser.error(f"the {args.language} target takes no handling argument")
    args.target_handling = args.target_handling or configured
    return args


def read_build_provenance(args):
    build = json.loads(args.build_provenance.read_text())
    expected = build.get("jarSha256") if args.language in ("java", "kotlin") else build.get("binarySha256")
    if expected != sha256(args.binary):
        raise ValueError("binary SHA differs from build provenance")
    if "binaryFile" in build and Path(build["binaryFile"]).resolve() != args.binary.resolve():
        raise ValueError("binary path differs from build provenance")
    if (not isinstance(build.get("sourceCommit"), str)
            or len(build["sourceCommit"]) != 40
            or type(build.get("sourceDirty")) is not bool):
        raise ValueError("invalid build source provenance")
    verify_runtime_hashes(build)
    if args.language == "node":
        for script in (ROOT / "bindings/node/perf/comparison/client.js", args.peer_binary):
            if build["runtimeSha256"].get(str(script.resolve())) != sha256(script):
                raise ValueError("Node role script differs from build provenance")
    return build


def runtime_provenance(args, build, ready):
    record = {}
    suffixes = {
        "cpp": ("/libzlink.so.0", "/" + args.binary.name),
        "dotnet": ("/libzlink.so.0", "/Systems.Zlink.dll"),
        "node": ("/libzlink.so.0", "/zlink.node"),
        "java": ("/libzlink.so.0", "/zlink-java-perf.jar"),
        "kotlin": ("/libzlink.so.0", "/zlink-java-perf.jar"),
    }[args.language]
    for kind, suffix in zip(("Core", "Binding"), suffixes):
        key = f"loaded{kind}File"
        path = Path(ready[key]).resolve(strict=True)
        digest = sha256(path)
        expected = {value for name, value in build["runtimeSha256"].items()
                    if name.endswith(suffix)}
        if not expected and kind == "Core":
            expected = {value for name, value in build["runtimeSha256"].items()
                        if Path(name).name.startswith("libzlink.so.")}
        if digest not in expected:
            raise ValueError(f"loaded {kind} SHA differs from build provenance: {path}")
        record.update({key: str(path), f"loaded{kind}Sha256": digest})
    return record


def role_provenance(artifact, runtime):
    return {**runtime, "sourceFile": str(artifact.resolve()), "artifactSha256": sha256(artifact)}


def target_handling_fields(args, target):
    """The structure the target reports, which must be the requested one."""
    if args.target_handling is None:
        return {}
    fields = {key: target[key] for key in ("targetHandling", "targetWorkers", "targetQueueLimit")}
    if fields["targetHandling"] != args.target_handling:
        raise ValueError("artifact targetHandling does not match the requested cell")
    workers, limit = fields["targetWorkers"], fields["targetQueueLimit"]
    if args.target_handling == "receive-thread":
        valid = type(workers) is int and workers == 0 and limit is None
    else:
        valid = type(workers) is int and workers > 0 and type(limit) is int and limit > 0
    if not valid:
        raise ValueError("artifact targetWorkers or targetQueueLimit does not fit targetHandling")
    return fields


def source_worker_fields(args, observation):
    """The threads a source used to check replies; only a request has a reply to hand over."""
    if args.language not in SOURCE_HANDLING_LANGUAGES:
        return {}
    workers = observation.get("sourceWorkers")
    hands_over = args.target_handling == "workers" and args.mode == "request"
    if type(workers) is not int or workers < 0 or (workers > 0) != hands_over:
        raise ValueError("artifact sourceWorkers does not fit the requested cell")
    return {"sourceWorkers": workers}


def cpu_seconds_per_operation(observation, target):
    """Each role's CPU seconds in its measured span, per message it finished in that span."""
    source_cpu = observation.get("sourceCpuSeconds")
    if type(source_cpu) not in (int, float) or not 0 <= source_cpu < float("inf"):
        raise ValueError("artifact sourceCpuSeconds must be finite and nonnegative")
    if target["peerFramesReceived"] <= 0:
        raise ValueError("artifact peerFramesReceived must be positive")
    return {"cpuSecondsPerOperation": {
        "source": source_cpu / observation["completed"],
        "target": target["peerCpuCores"] * target["peerMeasurementSeconds"] / target["peerFramesReceived"],
    }}


def result_from_artifacts(args, command, source_artifact, target_artifact, source_runtime, target_runtime):
    observation = json.loads(source_artifact.read_bytes())
    target = json.loads(target_artifact.read_bytes())
    if observation["errors"] or observation["completed"] <= 0:
        raise ValueError("binding comparison did not complete successfully")
    for key, expected in (
        ("mode", args.mode), ("payloadSize", args.payload_size),
        ("concurrency", args.concurrency), ("warmupSeconds", args.warmup_seconds),
        ("durationSeconds", args.duration_seconds),
        ("drainTimeoutMs", drain_timeout_ms()),
        ("completionBoundary", "send-admission" if args.mode == "send" else "typed-echo"),
    ):
        if observation[key] != expected:
            raise ValueError(f"artifact {key} does not match the requested cell")
    submitted = observation.get("submitted")
    if type(submitted) is not int or submitted < observation["completed"]:
        raise ValueError("artifact submitted count is invalid")
    peak_limit = submitted if args.mode == "request" else args.concurrency
    peak = observation.get("peakInFlight")
    if type(peak) is not int or not 0 < peak <= peak_limit:
        raise ValueError(f"artifact peakInFlight is outside the range 1..{peak_limit}")
    if type(target.get("peerFramesTotal")) is not int or target["peerFramesTotal"] != observation["submitted"]:
        raise ValueError("peer received count differs from client submitted count")
    for role, record in (("source", observation), ("target", target)):
        hwm = record.get("sendHwmBytes")
        if type(hwm) is not int or hwm <= 0:
            raise ValueError(f"{role} artifact sendHwmBytes must be positive")
        applied = record.get("appliedHwmBytes")
        if type(applied) is not int or applied < 0:
            raise ValueError(f"{role} artifact appliedHwmBytes must be nonnegative")
    for key in PEER_METRIC_FIELDS:
        value = target.get(key)
        if type(value) not in (int, float) or not 0 <= value < float("inf"):
            raise ValueError(f"artifact {key} must be finite and nonnegative")
    for seconds in (target["peerMeasurementSeconds"], observation["measuredSeconds"]):
        if type(seconds) not in (int, float) or not 0 < seconds < float("inf"):
            raise ValueError("measured seconds must be finite and positive")
    provenance = {
        "command": shlex.join(command),
        "source": role_provenance(source_artifact, source_runtime),
        "target": role_provenance(target_artifact, target_runtime),
    }
    for role, record in (("source", observation), ("target", target)):
        for key in ("gc", "nodeRuntime"):
            if key in record:
                provenance[role][key] = record[key]
    result = {
        "transport": "DEALER-ROUTER", "language": args.language, "mode": args.mode,
        "runId": args.run_id, "cellId": args.cell_id,
        "payloadSize": args.payload_size, "concurrency": args.concurrency,
        "warmupSeconds": args.warmup_seconds, "durationSeconds": args.duration_seconds,
        "completionBoundary": observation["completionBoundary"], "unit": "operations/s",
        "operationsPerSecond": observation["completed"] / observation["measuredSeconds"],
        "submitted": observation["submitted"],
        "provenance": provenance,
    }
    if "metrics" in observation:
        result["metrics"] = observation["metrics"]
    for key in PEER_METRIC_FIELDS:
        result[key] = target[key]
    result["sourceSendHwmBytes"] = observation["sendHwmBytes"]
    result["targetSendHwmBytes"] = target["sendHwmBytes"]
    result["sourceAppliedHwmBytes"] = observation["appliedHwmBytes"]
    result["targetAppliedHwmBytes"] = target["appliedHwmBytes"]
    result.update(target_handling_fields(args, target))
    result.update(source_worker_fields(args, observation))
    result.update(cpu_seconds_per_operation(observation, target))
    return result


def client_workload(args):
    return [args.mode, str(args.payload_size), str(args.concurrency),
            str(args.warmup_seconds), str(args.duration_seconds), str(drain_timeout_ms())]


def ready_record(process):
    if not select.select([process.stdout], [], [], 10)[0]:
        raise TimeoutError("binding comparison readiness deadline exceeded")
    line = process.stdout.readline()
    if not line:
        raise RuntimeError(f"comparison role exited before readiness: {process.wait()}")
    return json.loads(line)


def _record_process(output: Path, role: str, pid: int, launch_command: list[str], role_cpusets: dict[str, str]) -> None:
    if not role_cpusets:
        return  # no cpuset rule in force: launch and record exactly as before
    record_path = output.with_name(f"{output.name}.{role}-process.json")
    record = {"pid": pid, "command": launch_command}
    try:
        record.update(verify_process_cpuset(pid, role, role_cpusets, settle_seconds=0.5))
    except CpusetMismatchError as error:
        record.update(error.record)
        record_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        raise
    except Exception as error:
        record["cpusetError"] = str(error)
        record_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        raise
    record_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")


def run(args, build, source_artifact, target_artifact):
    role_cpusets = parse_role_cpusets()
    command = [str(args.launcher.resolve())]
    peer_command = [str(args.peer_binary.resolve())]
    if args.language == "node":
        command.append(str(ROOT / "bindings/node/perf/comparison/client.js"))
        peer_command.insert(0, str(args.launcher.resolve()))
    identity = [args.run_id, args.cell_id]
    peer_command += [args.mode, str(args.payload_size), *identity]
    if args.target_handling is not None:
        peer_command.append(args.target_handling)
    launch_peer_command = taskset_command(peer_command, "target", role_cpusets)
    environment = os.environ.copy()
    environment.pop("ZLINK_LIBRARY_PATH", None)
    if args.language == "dotnet":
        environment["ZLINK_LIBRARY_PATH"] = str(ROOT / "bindings/dotnet/native/linux-x64/libzlink.so.0")
    source = target = None
    with tempfile.TemporaryFile() as source_errors, tempfile.TemporaryFile() as target_errors:
        try:
            target = subprocess.Popen(launch_peer_command, stdout=subprocess.PIPE, stderr=target_errors,
                                      env=environment, start_new_session=True)
            _record_process(args.output, "target", target.pid, launch_peer_command, role_cpusets)
            target_ready = ready_record(target)
            endpoint = target_ready["endpoint"]
            if not re.fullmatch(r"tcp://127\.0\.0\.1:[1-9][0-9]*", endpoint):
                raise ValueError(f"invalid target endpoint: {endpoint}")
            target_runtime = runtime_provenance(args, build, target_ready)
            command += [*client_workload(args), endpoint, *identity]
            if args.language in SOURCE_HANDLING_LANGUAGES:
                command.append(args.target_handling)
            launch_command = taskset_command(command, "source", role_cpusets)
            source = subprocess.Popen(launch_command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=source_errors, env=environment, start_new_session=True)
            _record_process(args.output, "source", source.pid, launch_command, role_cpusets)
            source_runtime = runtime_provenance(args, build, ready_record(source))
            if source_runtime["loadedBindingSha256"] != target_runtime["loadedBindingSha256"]:
                raise ValueError("source and target loadedBindingSha256 differ")
            raw, _ = source.communicate(b"START\n", timeout=args.warmup_seconds + args.duration_seconds + 30)
            peer_raw, _ = target.communicate(timeout=12)
            if source.returncode or target.returncode:
                raise RuntimeError(f"source exit={source.returncode}; target exit={target.returncode}")
            with source_artifact.open("xb") as artifact:
                artifact.write(raw)
            with target_artifact.open("xb") as artifact:
                artifact.write(peer_raw)
            return command, source_runtime, target_runtime
        except Exception as error:
            failed = args.output.with_name(args.output.name + ".failed.artifact.json")
            with failed.open("x", encoding="utf-8") as artifact:
                json.dump({"error": str(error), "sourceStderr": os.pread(source_errors.fileno(), 65536, 0).decode(errors="replace"),
                           "targetStderr": os.pread(target_errors.fileno(), 65536, 0).decode(errors="replace")}, artifact)
            raise
        finally:
            for process in (source, target):
                if process is not None and process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()


def main(argv=None):
    args = parse_args(argv)
    build = read_build_provenance(args)
    source = args.output.with_name(args.output.name + ".source.json")
    target = args.output.with_name(args.output.name + ".target.json")
    failed = args.output.with_name(args.output.name + ".failed.artifact.json")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    if any(path.exists() for path in (args.output, source, target, failed)):
        raise FileExistsError("comparison output or original artifact already exists")
    command, source_runtime, target_runtime = run(args, build, source, target)
    verify_runtime_hashes(build)
    result = result_from_artifacts(args, command, source, target, source_runtime, target_runtime)
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(result, output, indent=2)
        output.write("\n")


if __name__ == "__main__":
    main()
