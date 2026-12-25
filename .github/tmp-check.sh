#!/bin/bash
# Two perf scenarios: Kotlin before (Redis) and after (Location server), and Java after.
bash <<'IMAGE' || exit 8
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
export LOCATION_SERVER_VERSION=0.37.0
tag=ghcr.io/zlinksystems/zlink-location:0.37.0
mkdir -p .artifacts/go .artifacts/location-dist
time docker run --rm --name jls-go-build -u "$(id -u):$(id -g)" -v "${PWD}:/src" -w /src -e HOME=/tmp -e GOPATH=/src/.artifacts/go -e GOFLAGS=-modcacherw -e LOCATION_SERVER_VERSION -e LOCATION_DIST=/src/.artifacts/location-dist golang:1.27.5 bash scripts/location-server/build.sh linux-x64
bash scripts/location-server/image.sh "$tag" linux/amd64 .artifacts/location-dist/linux-x64
docker image inspect -f '{{.Id}} {{.Size}}' "$tag"
IMAGE
top=$(git rev-parse --show-toplevel); cd "$top"
git fetch -q --depth 2 origin "$(git rev-parse HEAD)"; git worktree add -q --detach ../base HEAD~1 && cp -r framework/runtime/wire ../base/framework/runtime/ && echo "base $(git -C ../base log -1 --format=%h)"
git apply --whitespace=nowarn - <<'PATCH'
diff --git a/framework/perf/runner/runner.py b/framework/perf/runner/runner.py
index 595bbad..bf4378c 100644
--- a/framework/perf/runner/runner.py
+++ b/framework/perf/runner/runner.py
@@ -27,7 +27,7 @@ from results import aggregate, null_reason, read_binding_result, write_json
 from roles import plan_roles
 from scenarios import (BY_NAME, CLIENT, EXECUTABLES, MODE_VALUES, OPTIONS, PAYLOADS, ROLE_KINDS, TERMINAL_VALUES,
                        TOPOLOGY_VALUES, Cell, check, expand, owner_files, selected, values)
-from store import RunStore, check_available
+from store import CellLocationServers, RunStore, check_available, open_store
 
 
 class UnsupportedCellError(RuntimeError):
@@ -269,7 +269,7 @@ class OwnedProcesses:
 
         write_json(self.cell / "cleanup.json", {"ownedProcesses": process_results,
                     "redisContainerId": self.redis_container_id,
-                    "redisReason": "Run-owned Docker Redis; removed by this container ID when the run ends (store.json)."
+                    "redisReason": "Store container of this run; removed by this container ID (store.json)."
                     if self.redis_container_id else "This scenario needs no Store."})
         for log in self.logs:
             log.close()
@@ -567,7 +567,7 @@ def is_core_library(path: str) -> bool:
     return name == "libzlink.so" or name.startswith("libzlink.so.")
 
 
-def cell_run(args: argparse.Namespace, cell_spec: Cell, env: dict, store: RunStore) -> dict:
+def cell_run(args: argparse.Namespace, cell_spec: Cell, env: dict, store: RunStore | CellLocationServers) -> dict:
     scenario, language = cell_spec.scenario, launcher(args.language)
     config = cell_configuration(args, cell_spec, env)
     if scenario.comparison and not args.defer_binding_comparison:
@@ -810,7 +810,7 @@ def cell_run(args: argparse.Namespace, cell_spec: Cell, env: dict, store: RunSto
     return result
 
 
-def run_exit_code(results: list[dict], store: RunStore) -> int:
+def run_exit_code(results: list[dict], store: RunStore | CellLocationServers) -> int:
     store_removed = store.removal is None or store.removal.get("removed") is True
     return 0 if store_removed and all(result["status"] == "valid" for result in results) else 1
 
@@ -892,13 +892,14 @@ def main(argv: list[str]) -> int:
     if args.package_source == "published" and not env["packages"]:
         raise ValueError("No restored Zlink package in the role outputs; perf must reference published packages")
     write_json(args.output / "env.json", env)
-    store = RunStore(args.run_id, args.output)
+    store = open_store(args.language, args.run_id, args.output)
     results = []
     try:
         for cell in expand(args, args.operation == "matrix"):
             if cell.scenario.store:
-                store.acquire()  # a Store cell runs only against the run's own Redis; failing to start it fails the run
+                store.acquire()  # a Store cell runs only against the run's own Store; failing to start it fails the run
             results.append(cell_run(args, cell, env, store))
+            store.finish_cell()
             # A failed cell remains a failed cell. Matrix progression does not resubmit its measured operations.
     finally:
         store.release()
diff --git a/framework/perf/runner/store.py b/framework/perf/runner/store.py
index c15208f..f09461c 100644
--- a/framework/perf/runner/store.py
+++ b/framework/perf/runner/store.py
@@ -1,5 +1,6 @@
-"""The run's Docker Redis (§20): started before the first cell that needs a Store, kept between cells, and removed
-by its exact container ID when the run ends or is interrupted. Host Redis is never used."""
+"""The Store containers of a run (§20), removed by their exact container IDs. A language with a Location server image
+gets a new Location server for every cell that needs a Store. The other languages still share one Docker Redis, started
+before the first such cell and removed when the run ends or is interrupted. A Store of the host is never used."""
 from __future__ import annotations
 
 import json
@@ -7,6 +8,7 @@ from pathlib import Path
 import re
 import socket
 import subprocess
+import tempfile
 import time
 
 IMAGE = "redis:7-alpine"
@@ -15,6 +17,8 @@ LAUNCH_TIMEOUT_SECONDS = 300
 READINESS_TIMEOUT_SECONDS = 60
 READINESS_POLL_SECONDS = 0.5
 READINESS_PROBE_TIMEOUT_SECONDS = 5
+LANGUAGES = Path(__file__).resolve().parents[2] / "languages"
+LOCATION_READY = re.compile(r'^\{"version":"([^"]*)","listen":"[^"]*"\}$', re.MULTILINE)
 
 
 def docker(*command: str, timeout: float = 30) -> str:
@@ -32,6 +36,84 @@ def check_available() -> None:
         raise ValueError("Docker is required for a scenario that needs a Store: " + str(error)) from error
 
 
+def open_store(language: str, run_id: str, output: Path) -> "RunStore | CellLocationServers":
+    image = LANGUAGES / ("java" if language == "kotlin" else language) / "location-server-image.txt"
+    if image.is_file():
+        return CellLocationServers(run_id, output, image.read_text().strip())
+    return RunStore(run_id, output)
+
+
+class CellLocationServers:
+    """One Location server for each cell: a server serves one namespace, and a cell never reuses one."""
+
+    def __init__(self, run_id: str, output: Path, image: str):
+        self.run_id = run_id
+        self.output = output
+        self.image = image
+        self.info: dict | None = None
+        self.removal: dict | None = None
+        self.cells: list[dict] = []
+
+    @property
+    def container_id(self) -> str | None:
+        return self.info["containerId"] if self.info else None
+
+    def acquire(self) -> dict:
+        """Starts the server of the next cell. The host port is chosen by Docker, so no port race exists."""
+        number = len(self.cells) + 1
+        namespace = f"zlink-perf-{self.run_id}"[:58] + f"-{number}"  # a namespace has at most 64 bytes
+        container_id = docker("create", "--name", f"zlink-perf-{self.run_id}-{number}", "-p", "127.0.0.1::2379",
+                              self.image, timeout=LAUNCH_TIMEOUT_SECONDS).splitlines()[-1]
+        if not CONTAINER_ID.match(container_id):
+            raise RuntimeError("docker create did not return a container ID: " + container_id)
+        self.info = {"containerId": container_id}  # from here on finish_cell() removes it
+        with tempfile.TemporaryDirectory() as directory:
+            config = Path(directory) / "location.json"
+            config.write_text(json.dumps({"data": "/data/store", "namespace": namespace,
+                                          "listen": "0.0.0.0:2379", "allowPlaintext": True}))
+            config.chmod(0o644)  # the server does not run as this user
+            docker("cp", str(config), container_id + ":/etc/zlink-location/location.json")
+        docker("start", container_id)
+        deadline = time.monotonic() + READINESS_TIMEOUT_SECONDS
+        while not (ready := LOCATION_READY.search(docker("logs", container_id, timeout=READINESS_PROBE_TIMEOUT_SECONDS))):
+            if time.monotonic() >= deadline or docker("inspect", "-f", "{{.State.Running}}", container_id) != "true":
+                raise RuntimeError("The Location server did not become ready: " + container_id)
+            time.sleep(READINESS_POLL_SECONDS)
+        host_port = docker("port", container_id, "2379/tcp").splitlines()[0].rsplit(":", 1)[1]
+        image = json.loads(docker("image", "inspect", self.image, "--format", "{{json .}}"))
+        self.info = {"provider": "etcd", "containerId": container_id, "image": self.image, "imageId": image["Id"],
+                     "repoDigests": image["RepoDigests"] or [], "hostPort": int(host_port),
+                     "endpoint": "http://127.0.0.1:" + host_port, "version": ready.group(1), "namespace": namespace}
+        return self.info
+
+    def config(self, config_hash: str) -> dict:
+        info = self.info
+        return {"provider": info["provider"], "endpoint": info["endpoint"], "containerId": info["containerId"],
+                "image": info["image"], "imageDigest": next(iter(info["repoDigests"]), info["imageId"]),
+                "namespace": info["namespace"]}
+
+    def finish_cell(self) -> None:
+        if self.info is None:
+            return
+        info, self.info = self.info, None
+        removal = remove(info["containerId"])
+        self.cells.append({**info, "removal": removal})
+        if self.removal is None or not removal["removed"]:
+            self.removal = removal
+        (self.output / "store.json").write_text(json.dumps({"cells": self.cells}, indent=2) + "\n")
+
+    def release(self) -> None:
+        self.finish_cell()
+
+
+def remove(container_id: str) -> dict:
+    try:
+        docker("rm", "-fv", container_id, timeout=20)
+        return {"containerId": container_id, "removed": True}
+    except (RuntimeError, subprocess.TimeoutExpired, OSError) as error:
+        return {"containerId": container_id, "removed": False, "error": str(error)}
+
+
 class RunStore:
     def __init__(self, run_id: str, output: Path):
         self.run_id = run_id
@@ -82,13 +164,11 @@ class RunStore:
                 "image": info["image"], "imageDigest": next(iter(info["repoDigests"]), info["imageId"]),
                 "namespace": f"zlink-perf:{self.run_id}:{config_hash[:12]}"}
 
+    def finish_cell(self) -> None:
+        """The run's Redis stays until the run ends."""
+
     def release(self) -> None:
         if self.info is None or self.removal is not None:
             return
-        container_id = self.info["containerId"]
-        try:
-            docker("rm", "-fv", container_id, timeout=20)
-            self.removal = {"containerId": container_id, "removed": True}
-        except (RuntimeError, subprocess.TimeoutExpired, OSError) as error:
-            self.removal = {"containerId": container_id, "removed": False, "error": str(error)}
+        self.removal = remove(self.info["containerId"])
         (self.output / "store.json").write_text(json.dumps({**self.info, "removal": self.removal}, indent=2) + "\n")
PATCH
echo "patch rc=$?"
run() { # <tree> <name> <perf dir> <scenario>
  out=$top/.artifacts/perf-$2; t=$SECONDS
  ( cd "$1/framework/languages/java" && timeout 600 bash $3/scripts/run_perf.sh --scenario $4 --package-source local --duration-seconds 5 --warmup-seconds 2 --payload-sizes 1024 --output "$out" --run-id "$2" ) > "/tmp/$2.log" 2>&1
  echo "RESULT $2 rc=$? sec=$((SECONDS-t)) $(grep -o 'status=[a-z]*' "/tmp/$2.log" | tr '\n' ' ')"
  python3 - "$out" <<'PY'
import json,sys,pathlib,textwrap
for p in pathlib.Path(sys.argv[1]).rglob("result.json"):
    d=json.loads(p.read_text())
    if d["status"]=="valid": continue
    for r in d["reasons"]:
        print("REASON", r["code"]); print("\n".join(textwrap.wrap(r["message"][:3500],240)))
    for log in sorted((p.parent/"logs").iterdir()):
        t=log.read_text(errors="replace").splitlines()
        hit=[i for i,l in enumerate(t) if "Exception" in l or "ERROR" in l or "Caused by" in l]
        print("LOG", log.name, len(t))
        for i in hit[:5]: print("\n".join(x[:240] for x in t[i:i+9]))
        if "hang" in log.name:
            print("\n".join(l[:200] for l in t if "systems.zlink" in l)[:5000])
PY
}
base=$(realpath "$top/../base")
run "$top"  jls-k-actor-after    perf/kotlin actor-no-bind-request-echo
run "$base" jls-k-actor-before   perf/kotlin actor-no-bind-request-echo
run "$top"  jls-j-actor-after    perf        actor-no-bind-request-echo
run "$top"  jls-k-session-after  perf/kotlin cs-local-session-actor-echo
run "$base" jls-k-session-before perf/kotlin cs-local-session-actor-echo
run "$top"  jls-j-session-after  perf        cs-local-session-actor-echo
docker ps -a --filter name=zlink-perf --format 'LEFT {{.Names}}'
