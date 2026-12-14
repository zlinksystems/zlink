#!/usr/bin/env python3
"""Run one .NET or Node binding STREAM comparison cell."""

import argparse
import hashlib
import json
from pathlib import Path
import shlex
import subprocess

from comparison import run


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--language", choices=("dotnet", "node"), required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--mode", choices=("send", "request"), required=True)
    parser.add_argument("--payload-size", type=int, choices=(1024, 4096), required=True)
    parser.add_argument("--concurrency", type=int, required=True)
    parser.add_argument("--warmup-seconds", type=int, required=True)
    parser.add_argument("--duration-seconds", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.concurrency < 1 or args.warmup_seconds < 0 or args.duration_seconds < 1:
        parser.error("invalid stream count or duration")
    if not args.binary.is_file():
        parser.error("binary must be an existing file")
    return args


def result_from_artifact(args, command, artifact):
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
    binary = args.binary.resolve()
    root = Path(__file__).resolve().parents[2]
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    provenance = {
        "command": shlex.join(command),
        "sourceFile": str(artifact.resolve()),
        "artifactSha256": hashlib.sha256(raw).hexdigest(),
        "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "sourceCommit": commit,
    }
    if args.language == "node":
        script = root / "bindings/node/perf/comparison/client.js"
        provenance["clientScriptSha256"] = hashlib.sha256(script.read_bytes()).hexdigest()
    return {
        "transport": "STREAM", "language": args.language, "mode": args.mode,
        "payloadSize": args.payload_size, "concurrency": args.concurrency,
        "warmupSeconds": args.warmup_seconds, "durationSeconds": args.duration_seconds,
        "completionBoundary": observation["completionBoundary"], "unit": "operations/s",
        "operationsPerSecond": observation["completed"] / args.duration_seconds,
        "provenance": provenance,
    }


def main(argv=None):
    args = parse_args(argv)
    artifact = args.output.with_name(args.output.name + ".artifact.json")
    if args.output.exists() or artifact.exists():
        raise FileExistsError("comparison output or source artifact already exists")
    raw, command = run(args.language, args.binary.resolve(),
                       [args.mode, str(args.payload_size), str(args.concurrency),
                        str(args.warmup_seconds), str(args.duration_seconds)])
    artifact.parent.mkdir(parents=True, exist_ok=True)
    with artifact.open("x", encoding="utf-8") as target:
        target.write(raw)
    result = result_from_artifact(args, command, artifact)
    with args.output.open("x", encoding="utf-8") as target:
        json.dump(result, target, indent=2)
        target.write("\n")


if __name__ == "__main__":
    main()
