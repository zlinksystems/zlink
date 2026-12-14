#!/usr/bin/env python3
"""Run one binding STREAM cell with the common peer and build provenance."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import select
import shlex
import socket
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
PEER = Path(__file__).with_name("raw_peer.py")
LANGUAGES = ("cpp", "dotnet", "node", "java", "kotlin")
# At 0.90 CPU cores, small scheduling and accounting errors can conceal one-core saturation.
PEER_CPU_SATURATION_CORES = 0.90
PEER_METRIC_FIELDS = ("peerMeasurementSeconds", "peerCpuCores", "peerFramesReceived",
                      "peerBytesReceived", "peerFramesPerSecond", "peerBytesPerSecond")


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--language", choices=LANGUAGES, required=True)
    parser.add_argument("--launcher", type=Path, required=True)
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
    for path in (args.launcher, args.binary, args.build_provenance):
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
        ("completionBoundary", "send-admission" if args.mode == "send" else "typed-echo"),
    ):
        if observation[key] != expected:
            raise ValueError(f"artifact {key} does not match the requested cell")
    if "peakInFlight" in observation and observation["peakInFlight"] != args.concurrency:
        raise ValueError("artifact peakInFlight differs from concurrency")
    if args.language == "node" and Path(observation["loadedAddonFile"]).resolve() != args.binary.resolve():
        raise ValueError("Node loaded addon differs from build provenance")
    for key in PEER_METRIC_FIELDS:
        value = observation.get(key)
        if type(value) not in (int, float) or not 0 < value < float("inf"):
            raise ValueError(f"artifact {key} must be finite and positive")
    if observation["peerCpuCores"] >= PEER_CPU_SATURATION_CORES:
        raise ValueError("peer CPU saturated; comparison cell invalid")
    provenance = {
        "command": shlex.join(command), "sourceFile": str(artifact.resolve()),
        "artifactSha256": hashlib.sha256(raw).hexdigest(),
        "binaryFile": str(args.binary.resolve()), "binarySha256": sha256(args.binary),
        "sourceCommit": build["sourceCommit"], "sourceDirty": build["sourceDirty"],
    }
    if args.language == "node":
        provenance["clientScriptSha256"] = build["clientScriptSha256"]
    result = {
        "transport": "STREAM", "language": args.language, "mode": args.mode,
        "payloadSize": args.payload_size, "concurrency": args.concurrency,
        "warmupSeconds": args.warmup_seconds, "durationSeconds": args.duration_seconds,
        "completionBoundary": observation["completionBoundary"], "unit": "operations/s",
        "operationsPerSecond": observation["completed"] / args.duration_seconds,
        "provenance": provenance,
    }
    for key in PEER_METRIC_FIELDS:
        result[key] = observation[key]
    if args.language == "cpp":
        result["sendHwmBytes"] = observation["sendHwmBytes"]
    return result


def run(args, peer_metrics_path):
    workload = [args.mode, str(args.payload_size), str(args.concurrency),
                str(args.warmup_seconds), str(args.duration_seconds)]
    command = [str(args.launcher.resolve())]
    if args.language == "node":
        command.append(str(ROOT / "bindings/node/perf/comparison/client.js"))
    port = None
    if args.language in ("java", "kotlin"):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
    command += workload + ([str(port)] if port is not None else [])
    if args.language == "cpp":
        environment = {**os.environ, "ZLINK_COMPARISON_PEER": str(PEER),
                       "ZLINK_COMPARISON_PEER_METRICS": str(peer_metrics_path)}
        client = subprocess.run(command, capture_output=True, text=True, env=environment,
                                timeout=args.warmup_seconds + args.duration_seconds + 30)
        if client.returncode:
            raise RuntimeError(f"client exit={client.returncode}: {client.stderr}")
        return client.stdout, command
    peer = None
    if port is not None:
        peer = subprocess.Popen([sys.executable, str(PEER), args.language, args.mode,
                                 str(port), str(args.payload_size),
                                 str(args.warmup_seconds + args.duration_seconds + 20),
                                 str(args.duration_seconds), str(peer_metrics_path)],
                                stderr=subprocess.PIPE, text=True)
    client = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        if port is None:
            if not select.select([client.stdout], [], [], 10)[0]:
                raise TimeoutError("binding STREAM bind readiness deadline exceeded")
            endpoint = client.stdout.readline().strip()
            if not endpoint.startswith("tcp://127.0.0.1:"):
                raise RuntimeError(f"binding client did not bind: {endpoint}")
            port = int(endpoint.rsplit(":", 1)[1])
            peer = subprocess.Popen([sys.executable, str(PEER), args.language, args.mode,
                                     str(port), str(args.payload_size),
                                     str(args.warmup_seconds + args.duration_seconds + 20),
                                     str(args.duration_seconds), str(peer_metrics_path)],
                                    stderr=subprocess.PIPE, text=True)
        raw, error = client.communicate(timeout=args.warmup_seconds + args.duration_seconds + 30)
        if client.returncode:
            try:
                _, peer_error = peer.communicate(timeout=2)
            except subprocess.TimeoutExpired:
                peer_error = "peer still running"
            raise RuntimeError(f"client exit={client.returncode}: {error}; "
                               f"peer exit={peer.returncode}: {peer_error}")
        try:
            _, peer_error = peer.communicate(timeout=12)
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError("peer drain timeout") from exc
        if peer.returncode:
            raise RuntimeError(f"peer exit={peer.returncode}: {peer_error}")
        return raw, command
    finally:
        if client.poll() is None:
            client.kill()
            client.wait()
        if peer is not None and peer.poll() is None:
            peer.kill()
            peer.wait()


def main(argv=None):
    args = parse_args(argv)
    build = read_build_provenance(args)
    artifact = args.output.with_name(args.output.name + ".artifact.json")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    if args.output.exists() or artifact.exists():
        raise FileExistsError("comparison output or original artifact already exists")
    with tempfile.TemporaryDirectory() as temporary:
        peer_metrics_path = Path(temporary) / "peer-metrics.json"
        raw, command = run(args, peer_metrics_path)
        observation = json.loads(raw)
        observation.update(json.loads(peer_metrics_path.read_text()))
        raw = json.dumps(observation, indent=2) + "\n"
    with artifact.open("x", encoding="utf-8") as target:
        target.write(raw)
    result = result_from_artifact(args, command, artifact, build)
    with args.output.open("x", encoding="utf-8") as target:
        json.dump(result, target, indent=2)
        target.write("\n")


if __name__ == "__main__":
    main()
