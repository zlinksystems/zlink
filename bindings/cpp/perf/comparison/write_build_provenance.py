#!/usr/bin/env python3
"""Record the source state when the comparison executable is linked."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys


binary = Path(sys.argv[1]).resolve(strict=True)
source_root = Path(sys.argv[2]).resolve(strict=True)
commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source_root, text=True).strip()
dirty = bool(subprocess.check_output(
    ["git", "status", "--porcelain", "--untracked-files=all"], cwd=source_root))
record = {"sourceCommit": commit, "sourceDirty": dirty,
          "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest()}
binary.with_name(binary.name + ".build.json").write_text(json.dumps(record) + "\n")
