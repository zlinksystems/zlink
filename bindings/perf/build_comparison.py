#!/usr/bin/env python3
"""Build a binding comparison client and record its source and binary."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("language", choices=("dotnet", "node"))
    args = parser.parse_args()
    if args.language == "dotnet":
        subprocess.run(["dotnet", "build", "bindings/dotnet/perf/comparison/Zlink.BindingComparison.csproj",
                        "-c", "Release", "--nologo"], cwd=ROOT, check=True)
        binary = ROOT / "bindings/dotnet/perf/comparison/bin/Release/net8.0/Zlink.BindingComparison.dll"
    else:
        subprocess.run(["npm", "run", "build:incremental"],
                       cwd=ROOT / "bindings/node", check=True)
        subprocess.run(["npm", "run", "rebuild-native"],
                       cwd=ROOT / "bindings/node", check=True)
        binary = ROOT / "bindings/node/build/Release/zlink.node"
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"],
                                     cwd=ROOT, text=True).strip()
    dirty = bool(subprocess.check_output(
        ["git", "status", "--porcelain", "--", f"bindings/{args.language}"],
        cwd=ROOT, text=True).strip())
    record = {"sourceCommit": commit, "sourceDirty": dirty,
              "binaryFile": str(binary.resolve()),
              "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest()}
    if args.language == "node":
        script = ROOT / "bindings/node/perf/comparison/client.js"
        record["clientScriptSha256"] = hashlib.sha256(script.read_bytes()).hexdigest()
    sidecar = binary.with_name(binary.name + ".build.json")
    sidecar.write_text(json.dumps(record, indent=2) + "\n")
    print(sidecar)


if __name__ == "__main__":
    main()
