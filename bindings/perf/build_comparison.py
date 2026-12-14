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
        subprocess.run(["node_modules/.bin/node-gyp", "clean"],
                       cwd=ROOT / "bindings/node", check=True)
        subprocess.run(["npm", "run", "rebuild-native"],
                       cwd=ROOT / "bindings/node", check=True)
        core = ROOT / "bindings/node/prebuilds/linux-x64/libzlink.so.0"
        if not core.is_file():
            raise RuntimeError("local Node Core runtime is missing")
        runtime_link = ROOT / "bindings/node/build/Release/libzlink.so.0"
        if runtime_link.is_symlink() or runtime_link.exists():
            runtime_link.unlink()
        runtime_link.symlink_to(core)
        loaded = subprocess.check_output(
            ["node", "-e", "require('./bindings/node/dist/index.js');"
             "console.log(Object.keys(require.cache).find(p => p.endsWith('/zlink.node')))"],
            cwd=ROOT, text=True).strip()
        binary = Path(loaded)
        if not binary.is_file():
            raise RuntimeError("Node binding did not report a loaded native addon")
        if binary != ROOT / "bindings/node/build/Release/zlink.node":
            raise RuntimeError("Node binding fell back to a different native addon")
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
        record["coreFile"] = str(core.resolve())
        record["coreSha256"] = hashlib.sha256(core.read_bytes()).hexdigest()
    sidecar = (binary.with_name(binary.name + ".build.json") if args.language == "dotnet"
               else ROOT / "bindings/node/build/Release/comparison.build.json")
    sidecar.write_text(json.dumps(record, indent=2) + "\n")
    print(sidecar)


if __name__ == "__main__":
    main()
