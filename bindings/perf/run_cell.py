#!/usr/bin/env python3
"""Run one .NET or Node binding STREAM comparison cell."""

import argparse
import hashlib
import json
from pathlib import Path
import shlex

from comparison import run


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--language", choices=("dotnet", "node"), required=True)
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
        parser.error("invalid stream count or duration")
    if not args.binary.is_file():
        parser.error("binary must be an existing file")
    if not args.build_provenance.is_file():
        parser.error("build provenance must be an existing file")
    return args


def result_from_artifact(args, command, artifact):
    raw = artifact.read_bytes()
    observation = json.loads(raw)
    if observation["errors"] or observation["completed"] <= 0:
        raise ValueError("binding comparison did not complete successfully")
    for key, expected in (
        ("mode", args.mode), ("payloadSize", args.payload_size),
        ("concurrency", args.concurrency), ("warmupSeconds", args.warmup_seconds),
        ("peakInFlight", args.concurrency),
        ("durationSeconds", args.duration_seconds),
        ("completionBoundary", "send-admission" if args.mode == "send" else "typed-echo"),
    ):
        if observation[key] != expected:
            raise ValueError(f"artifact {key} does not match the requested cell")
    build = json.loads(args.build_provenance.read_text())
    binary = Path(build["binaryFile"]).resolve()
    binary_sha = hashlib.sha256(binary.read_bytes()).hexdigest()
    if binary_sha != build["binarySha256"]:
        raise ValueError("binding binary differs from build provenance")
    root = Path(__file__).resolve().parents[2]
    provenance = {
        "command": shlex.join(command),
        "sourceFile": str(artifact.resolve()),
        "artifactSha256": hashlib.sha256(raw).hexdigest(),
        "binaryFile": str(binary), "binarySha256": binary_sha,
        "sourceCommit": build["sourceCommit"],
        "sourceDirty": build["sourceDirty"],
    }
    if args.language == "node":
        if Path(observation["loadedAddonFile"]).resolve() != binary:
            raise ValueError("Node loaded addon differs from build provenance")
        script = root / "bindings/node/perf/comparison/client.js"
        script_sha = hashlib.sha256(script.read_bytes()).hexdigest()
        if script_sha != build["clientScriptSha256"]:
            raise ValueError("Node client script differs from build provenance")
        provenance["clientScriptSha256"] = script_sha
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
