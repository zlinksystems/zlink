#!/usr/bin/env bash
set -euo pipefail
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
perf_dir="$(dirname "$script_dir")"
repo_dir="$(git -C "$perf_dir" rev-parse --show-toplevel)"
cd "$perf_dir"
source_state_json="$(python3 - "$repo_dir" <<'PY'
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(sys.argv[1]) / "bindings/perf/comparison"))
from provenance import source_state
print(json.dumps(source_state()))
PY
)"
taskset -c 8-31 nice -n 10 ../gradlew --no-daemon :comparison-java:installDist :comparison-kotlin:installDist
python3 - "$repo_dir" "$perf_dir" "$source_state_json" <<'PY'
import hashlib
import json
from pathlib import Path
import zipfile
import sys
sys.path.insert(0, str(Path(sys.argv[1]) / "bindings/perf/comparison"))
from provenance import runtime_hashes

repo = Path(sys.argv[1])
perf = Path(sys.argv[2])
for name in ("java", "kotlin"):
    jars = list((perf / "comparison" / name / "build" / "install" /
                 f"zlink-binding-comparison-{name}" / "lib").glob("*.jar"))
    own = [jar for jar in jars if jar.name.startswith("comparison-")]
    if len(own) != 1:
        raise RuntimeError(f"expected one {name} comparison jar: {jars}")
    jar = own[0]
    binding = jar.with_name("zlink-java-perf.jar")
    with zipfile.ZipFile(binding) as archive:
        native = [f"{binding}!{name}" for name in archive.namelist()
                  if name.startswith("native/linux-") and name.endswith("/libzlink.so.0")]
    if not native:
        raise RuntimeError(f"missing Core runtime in {binding}")
    jar.with_suffix(jar.suffix + ".source.json").write_text(json.dumps({
        **json.loads(sys.argv[3]),
        "jarSha256": hashlib.sha256(jar.read_bytes()).hexdigest(),
        "runtimeSha256": runtime_hashes([*jars, *native]),
    }) + "\n")
PY
