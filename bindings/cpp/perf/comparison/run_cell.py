#!/usr/bin/env python3
"""Run one C++ binding STREAM cell and preserve its original observation."""
import argparse
import hashlib
import json
from pathlib import Path
import shlex
import subprocess


def result_from_artifact(args, command, artifact_path, binary_sha256, source_commit):
    raw = artifact_path.read_bytes()
    observation = json.loads(raw)
    if observation["errors"] or observation["completed"] <= 0:
        raise ValueError("binding comparison did not complete successfully")
    for key, expected in (("mode", args.mode), ("payloadSize", args.payload_size),
                          ("concurrency", args.concurrency), ("warmupSeconds", args.warmup_seconds),
                          ("durationSeconds", args.duration_seconds),
                          ("completionBoundary", "send-admission" if args.mode == "send" else "typed-echo")):
        if observation[key] != expected:
            raise ValueError(f"artifact {key} does not match the requested cell")
    return {
        "transport": "STREAM", "language": "cpp", "mode": args.mode,
        "payloadSize": args.payload_size, "concurrency": args.concurrency,
        "warmupSeconds": args.warmup_seconds, "durationSeconds": args.duration_seconds,
        "completionBoundary": observation["completionBoundary"], "unit": "operations/s",
        "operationsPerSecond": observation["completed"] / args.duration_seconds,
        "provenance": {"command": command, "sourceFile": str(artifact_path.resolve()),
                       "artifactSha256": hashlib.sha256(raw).hexdigest(),
                       "binarySha256": binary_sha256, "sourceCommit": source_commit},
    }


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", required=True, choices=("send", "request"))
    parser.add_argument("--payload-size", required=True, type=int, choices=(1024, 4096))
    parser.add_argument("--concurrency", required=True, type=int)
    parser.add_argument("--warmup-seconds", required=True, type=int)
    parser.add_argument("--duration-seconds", required=True, type=int)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args(argv)
    if args.concurrency <= 0 or args.warmup_seconds < 0 or args.duration_seconds <= 0:
        parser.error("concurrency and duration must be positive; warmup must be nonnegative")
    return args


def main(argv=None):
    args = parse_args(argv)
    binary = args.binary.resolve(strict=True)
    binary_sha256 = hashlib.sha256(binary.read_bytes()).hexdigest()
    source_commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=Path(__file__).resolve().parents[4],
        text=True).strip()
    command = [str(binary), args.mode, str(args.payload_size), str(args.concurrency),
               str(args.warmup_seconds), str(args.duration_seconds)]
    artifact = args.output.with_name(args.output.name + ".artifact.json")
    artifact.parent.mkdir(parents=True, exist_ok=True)
    if args.output.exists() or artifact.exists():
        raise FileExistsError("comparison output or original artifact already exists")
    with artifact.open("xb") as file:
        subprocess.run(command, stdout=file, check=True)
    result = result_from_artifact(args, shlex.join(command), artifact,
                                  binary_sha256, source_commit)
    with args.output.open("x", encoding="utf-8") as file:
        file.write(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
