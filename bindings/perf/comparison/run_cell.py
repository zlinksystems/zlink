#!/usr/bin/env python3
"""Run one binding STREAM cell with the common peer and build provenance."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import select
import shlex
import subprocess
import tempfile
from provenance import verify_runtime_hashes

ROOT = Path(__file__).resolve().parents[3]

LANGUAGES = ("cpp", "dotnet", "node", "java", "kotlin")
# At 0.90 CPU cores, small scheduling and accounting errors can conceal one-core saturation.
PEER_CPU_SATURATION_CORES = 0.90
PEER_METRIC_FIELDS = ("peerMeasurementSeconds", "peerCpuCores", "peerFramesReceived",
                      "peerFramesTotal",
                      "peerBytesReceived", "peerFramesPerSecond", "peerBytesPerSecond")
DRAIN_SOURCE = ROOT / "bindings/cpp/perf/multi/common/perf_common_multi.hpp"


def drain_timeout_ms():
    match = re.search(r"default_send_drain_timeout_ms\s*=\s*(\d+)", DRAIN_SOURCE.read_text())
    if match is None:
        raise ValueError("missing comparison drain limit")
    return int(match.group(1))


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--language", choices=LANGUAGES, required=True)
    parser.add_argument("--launcher", type=Path, required=True)
    parser.add_argument("--peer-binary", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--build-provenance", type=Path, required=True)
    parser.add_argument("--mode", choices=("send", "request"), required=True)
    parser.add_argument("--payload-size", type=int, choices=(1024, 4096), required=True)
    parser.add_argument("--concurrency", type=int, required=True)
    parser.add_argument("--warmup-seconds", type=int, required=True)
    parser.add_argument("--duration-seconds", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.concurrency < 1 or args.warmup_seconds < 0 or args.duration_seconds < 1:
        parser.error("invalid comparison cell")
    for path in (args.launcher, args.binary, args.build_provenance, args.peer_binary):
        if not path.is_file():
            parser.error(f"missing executable or provenance: {path}")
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
    hashes = build.get("runtimeSha256", {})
    required = {
        "cpp": ("libzlink.so.0",),
        "dotnet": ("Systems.Zlink.dll", "libzlink.so.0"),
        "node": ("dist/index.js", "dist-tools/perf/multi/perf_multi_stream_frame.js", "libzlink.so.0"),
        "java": ("zlink-java-perf.jar", "!native/linux-x64/libzlink.so.0"),
        "kotlin": ("zlink-java-perf.jar", "!native/linux-x64/libzlink.so.0"),
    }[args.language]
    if (str(args.binary.resolve()) not in hashes
            or any(not any(path.endswith(suffix) for path in hashes) for suffix in required)):
        raise ValueError("runtime SHA coverage is incomplete")
    verify_runtime_hashes(build)
    peer_sidecar = args.peer_binary.with_name(args.peer_binary.name + ".build.json")
    peer_build = json.loads(peer_sidecar.read_text())
    if (peer_build.get("binarySha256") != sha256(args.peer_binary)
            or peer_build.get("sourceCommit") != build["sourceCommit"]):
        raise ValueError("peer binary SHA or source commit mismatch")
    verify_runtime_hashes(peer_build)
    build["peerBinarySha256"] = peer_build["binarySha256"]
    if args.language == "node":
        script = ROOT / "bindings/node/perf/comparison/client.js"
        if build.get("clientScriptSha256") != sha256(script):
            raise ValueError("Node client differs from build provenance")
    return build


def result_from_artifact(args, command, artifact, build):
    raw = artifact.read_bytes()
    observation = json.loads(raw)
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
    if observation.get("peakInFlight") != args.concurrency:
        raise ValueError("artifact peakInFlight differs from concurrency")
    if type(observation.get("submitted")) is not int or observation["submitted"] < observation["completed"]:
        raise ValueError("artifact submitted count is invalid")
    if type(observation.get("peerFramesTotal")) is not int or observation["peerFramesTotal"] != observation["submitted"]:
        raise ValueError("peer received count differs from client submitted count")
    if type(observation.get("sendHwmBytes")) is not int or observation["sendHwmBytes"] <= 0:
        raise ValueError("artifact sendHwmBytes must be positive")
    if args.language == "node" and Path(observation["loadedAddonFile"]).resolve() != args.binary.resolve():
        raise ValueError("Node loaded addon differs from build provenance")
    for key in PEER_METRIC_FIELDS:
        value = observation.get(key)
        if type(value) not in (int, float) or not 0 < value < float("inf"):
            raise ValueError(f"artifact {key} must be finite and positive")
    if observation["peerCpuCores"] >= PEER_CPU_SATURATION_CORES:
        raise ValueError("peer CPU saturated; comparison cell invalid")
    loaded_core = Path(observation["loadedCoreFile"]).resolve(strict=True)
    loaded_core_sha = sha256(loaded_core)
    expected_core = next(value for path, value in build["runtimeSha256"].items()
                         if path.endswith("libzlink.so.0"))
    if loaded_core_sha != expected_core:
        raise ValueError("loaded Core SHA differs from build provenance")
    provenance = {
        "command": shlex.join(command), "sourceFile": str(artifact.resolve()),
        "artifactSha256": hashlib.sha256(raw).hexdigest(),
        "binaryFile": str(args.binary.resolve()), "binarySha256": sha256(args.binary),
        "sourceCommit": build["sourceCommit"], "sourceDirty": build["sourceDirty"],
        "runtimeSha256": build["runtimeSha256"],
        "loadedCoreFile": str(loaded_core), "loadedCoreSha256": loaded_core_sha,
    }
    if args.language == "dotnet" and "gc" in observation:
        provenance["gc"] = observation["gc"]
    if args.language == "node":
        provenance["clientScriptSha256"] = build["clientScriptSha256"]
        if "nodeRuntime" in observation:
            provenance["nodeRuntime"] = observation["nodeRuntime"]
    result = {
        "transport": "STREAM", "language": args.language, "mode": args.mode,
        "payloadSize": args.payload_size, "concurrency": args.concurrency,
        "warmupSeconds": args.warmup_seconds, "durationSeconds": args.duration_seconds,
        "completionBoundary": observation["completionBoundary"], "unit": "operations/s",
        "operationsPerSecond": observation["completed"] / args.duration_seconds,
        "submitted": observation["submitted"],
        "provenance": provenance,
    }
    if "metrics" in observation:
        result["metrics"] = observation["metrics"]
    for key in PEER_METRIC_FIELDS:
        result[key] = observation[key]
    result["sendHwmBytes"] = observation["sendHwmBytes"]
    provenance["peerBinarySha256"] = build["peerBinarySha256"]
    return result


def client_workload(args):
    return [args.mode, str(args.payload_size), str(args.concurrency),
            str(args.warmup_seconds), str(args.duration_seconds), str(drain_timeout_ms())]


def run(args, peer_metrics_path):
    workload = client_workload(args)
    command = [str(args.launcher.resolve())]
    if args.language == "node":
        command.append(str(ROOT / "bindings/node/perf/comparison/client.js"))
    command += workload
    environment = os.environ.copy()
    environment.pop("ZLINK_LIBRARY_PATH", None)
    if args.language == "dotnet":
        environment["ZLINK_LIBRARY_PATH"] = str(ROOT / "bindings/dotnet/native/linux-x64/libzlink.so.0")
    client = None
    peer = None
    try:
        client = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True, env=environment)
        if not select.select([client.stdout], [], [], 10)[0]:
            raise TimeoutError("binding STREAM bind readiness deadline exceeded")
        endpoint = client.stdout.readline().strip()
        if not endpoint.startswith("tcp://127.0.0.1:"):
            raise RuntimeError(f"binding client did not bind: {endpoint}")
        port = int(endpoint.rsplit(":", 1)[1])
        peer = subprocess.Popen(
            [str(args.peer_binary.resolve()), str(port), args.mode,
             str(args.payload_size), str(args.warmup_seconds + args.duration_seconds + 20),
             str(args.duration_seconds)], stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True)
        raw, error = client.communicate(timeout=args.warmup_seconds + args.duration_seconds + 30)
        peer_raw, peer_error = peer.communicate(timeout=12)
        if client.returncode or peer.returncode:
            failed = args.output.with_name(args.output.name + ".failed.artifact.json")
            with failed.open("x", encoding="utf-8") as target:
                json.dump({"clientStdout": raw, "clientStderr": error,
                           "clientExit": client.returncode, "peerStdout": peer_raw,
                           "peerStderr": peer_error, "peerExit": peer.returncode}, target)
            raise RuntimeError(f"client exit={client.returncode}: {error}; "
                               f"peer exit={peer.returncode}: {peer_error}")
        peer_metrics_path.write_text(peer_raw)
        return raw, command
    except Exception:
        failed = args.output.with_name(args.output.name + ".failed.artifact.json")
        if not failed.exists():
            for process in (client, peer):
                if process is not None and process.poll() is None:
                    process.kill()
            client_raw, client_error = client.communicate() if client is not None else ("", "")
            peer_raw, peer_error = peer.communicate() if peer is not None else ("", "")
            with failed.open("x", encoding="utf-8") as target:
                json.dump({"clientStdout": client_raw, "clientStderr": client_error,
                           "clientExit": client.returncode if client is not None else None,
                           "peerStdout": peer_raw, "peerStderr": peer_error,
                           "peerExit": peer.returncode if peer is not None else None}, target)
        raise
    finally:
        for process in (client, peer):
            if process is not None and process.poll() is None:
                process.kill()
                process.wait()


def main(argv=None):
    args = parse_args(argv)
    build = read_build_provenance(args)
    artifact = args.output.with_name(args.output.name + ".artifact.json")
    failed = args.output.with_name(args.output.name + ".failed.artifact.json")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    if args.output.exists() or artifact.exists() or failed.exists():
        raise FileExistsError("comparison output or original artifact already exists")
    with tempfile.TemporaryDirectory() as temporary:
        peer_metrics_path = Path(temporary) / "peer-metrics.json"
        raw, command = run(args, peer_metrics_path)
        try:
            if sha256(args.peer_binary) != build["peerBinarySha256"]:
                raise ValueError("peer binary changed during comparison")
            observation = json.loads(raw)
            observation.update(json.loads(peer_metrics_path.read_text()))
            raw = json.dumps(observation, indent=2) + "\n"
        except Exception:
            with failed.open("x", encoding="utf-8") as target:
                json.dump({"clientStdout": raw,
                           "peerMetrics": peer_metrics_path.read_text()
                           if peer_metrics_path.exists() else None}, target)
            raise
    with artifact.open("x", encoding="utf-8") as target:
        target.write(raw)
    result = result_from_artifact(args, command, artifact, build)
    with args.output.open("x", encoding="utf-8") as target:
        json.dump(result, target, indent=2)
        target.write("\n")


if __name__ == "__main__":
    main()
