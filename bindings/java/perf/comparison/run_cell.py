#!/usr/bin/env python3
"""Run one Java or Kotlin binding STREAM cell with build-time provenance."""
import argparse
import hashlib
import json
from pathlib import Path
import shlex
import socket
import subprocess
import sys


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--language", required=True, choices=("java", "kotlin"))
    parser.add_argument("--mode", required=True, choices=("send", "request"))
    parser.add_argument("--payload-size", required=True, type=int, choices=(1024, 4096))
    parser.add_argument("--concurrency", required=True, type=int)
    parser.add_argument("--warmup-seconds", required=True, type=int)
    parser.add_argument("--duration-seconds", required=True, type=int)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--launcher", required=True, type=Path)
    parser.add_argument("--jar", required=True, type=Path)
    args = parser.parse_args(argv)
    if args.concurrency <= 0 or args.warmup_seconds < 0 or args.duration_seconds <= 0:
        parser.error("invalid workload")
    return args


def result_from_artifact(args, command, artifact, jar, build):
    raw = artifact.read_bytes()
    observation = json.loads(raw)
    for key, expected in (("mode", args.mode), ("payloadSize", args.payload_size),
                          ("concurrency", args.concurrency), ("warmupSeconds", args.warmup_seconds),
                          ("durationSeconds", args.duration_seconds),
                          ("completionBoundary", "send-admission" if args.mode == "send" else "typed-echo")):
        if observation[key] != expected:
            raise ValueError(f"artifact {key} does not match the requested cell")
    if observation["errors"] or observation["completed"] <= 0:
        raise ValueError("comparison cell did not complete")
    return {
        "transport": "STREAM", "language": args.language, "mode": args.mode,
        "payloadSize": args.payload_size, "concurrency": args.concurrency,
        "warmupSeconds": args.warmup_seconds, "durationSeconds": args.duration_seconds,
        "completionBoundary": observation["completionBoundary"], "unit": "operations/s",
        "operationsPerSecond": observation["completed"] / args.duration_seconds,
        "provenance": {
            "command": shlex.join(command), "sourceFile": str(artifact.resolve()),
            "artifactSha256": hashlib.sha256(raw).hexdigest(),
            "binarySha256": hashlib.sha256(jar.read_bytes()).hexdigest(),
            "sourceCommit": build["sourceCommit"], "sourceDirty": build["sourceDirty"],
        },
    }


def main(argv=None):
    args = parse_args(argv)
    launcher = args.launcher.resolve(strict=True)
    jar = args.jar.resolve(strict=True)
    build = json.loads(jar.with_suffix(jar.suffix + ".source.json").read_text())
    if not isinstance(build.get("sourceCommit"), str) or type(build.get("sourceDirty")) is not bool:
        raise ValueError("invalid build provenance")
    if build.get("jarSha256") != hashlib.sha256(jar.read_bytes()).hexdigest():
        raise ValueError("jar differs from build provenance")
    artifact = args.output.with_name(args.output.name + ".artifact.json")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    if args.output.exists() or artifact.exists():
        raise FileExistsError("comparison output or artifact already exists")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    command = [str(launcher), args.mode, str(args.payload_size), str(args.concurrency),
               str(args.warmup_seconds), str(args.duration_seconds), str(port)]
    peer_command = [sys.executable, str(Path(__file__).with_name("raw_peer.py")), str(port),
                    args.mode, str((args.warmup_seconds + args.duration_seconds) * 1000 + 20000)]
    with artifact.open("xb") as output:
        peer = subprocess.Popen(peer_command, stderr=subprocess.PIPE, text=True)
        try:
            client = subprocess.run(command, stdout=output, stderr=subprocess.PIPE, text=True)
            if client.returncode:
                raise RuntimeError(f"client exit={client.returncode}: {client.stderr}")
            try:
                _, peer_error = peer.communicate(timeout=3)
            except subprocess.TimeoutExpired:
                peer.kill()
                _, peer_error = peer.communicate()
                raise RuntimeError("peer drain timeout")
            if client.returncode or peer.returncode:
                raise RuntimeError(f"client exit={client.returncode}: {client.stderr}; "
                                   f"peer exit={peer.returncode}: {peer_error}")
        finally:
            if peer.poll() is None:
                peer.kill()
                peer.wait()
    result = result_from_artifact(args, command, artifact, jar, build)
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(result, output, indent=2)
        output.write("\n")


if __name__ == "__main__":
    main()
