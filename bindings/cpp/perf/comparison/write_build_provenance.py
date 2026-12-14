#!/usr/bin/env python3
"""Record the source state when the comparison executable is linked."""
import hashlib
import json
from pathlib import Path
import sys
import subprocess
sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "bindings/perf/comparison"))
from provenance import source_state, runtime_hashes


binary = Path(sys.argv[1]).resolve(strict=True)
runtime_files = [binary]
if len(sys.argv) == 2:
    library = next(
        Path(line.split("=>", 1)[1].split("(", 1)[0].strip())
        for line in subprocess.check_output(["ldd", str(binary)], text=True).splitlines()
        if "libzlink.so.0 =>" in line)
    runtime_files.append(library)
elif sys.argv[2] != "--peer":
    raise ValueError("unknown provenance target")
record = {**source_state(),
          "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
          "runtimeSha256": runtime_hashes(runtime_files)}
binary.with_name(binary.name + ".build.json").write_text(json.dumps(record) + "\n")
