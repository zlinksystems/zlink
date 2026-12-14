#!/usr/bin/env bash
set -euo pipefail
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
perf_dir="$(dirname "$script_dir")"
repo_dir="$(git -C "$perf_dir" rev-parse --show-toplevel)"
cd "$perf_dir"
taskset -c 8-31 nice -n 10 ../gradlew --no-daemon :comparison-java:installDist :comparison-kotlin:installDist
python3 - "$repo_dir" "$perf_dir" <<'PY'
import hashlib
import json
from pathlib import Path
import subprocess
import sys

repo = Path(sys.argv[1])
perf = Path(sys.argv[2])
commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
dirty = bool(subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=normal"], cwd=repo))
for name in ("java", "kotlin"):
    jars = list((perf / "comparison" / name / "build" / "install" /
                 f"zlink-binding-comparison-{name}" / "lib").glob("*.jar"))
    own = [jar for jar in jars if jar.name.startswith("comparison-")]
    if len(own) != 1:
        raise RuntimeError(f"expected one {name} comparison jar: {jars}")
    jar = own[0]
    jar.with_suffix(jar.suffix + ".source.json").write_text(json.dumps({
        "sourceCommit": commit, "sourceDirty": dirty,
        "jarSha256": hashlib.sha256(jar.read_bytes()).hexdigest(),
    }) + "\n")
PY
