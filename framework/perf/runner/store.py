"""Docker Store lifecycle for perf runs (§20).

Java, Kotlin, Node and .NET use a cell-dedicated Location Server container (etcd provider,
`http://127.0.0.1:<port>`) with a cell-dedicated namespace. C++ uses a
run-owned Redis container (`127.0.0.1:<port>`) with a per-cell namespace.
Host Store instances are never used.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
import uuid

ROOT = Path(__file__).resolve().parents[3]
REDIS_IMAGE = "redis:7-alpine"
IMAGE = REDIS_IMAGE
STORE_PROVIDERS = {
    "java": "etcd",
    "kotlin": "etcd",
    "node": "etcd",
    "dotnet": "etcd",
    "cpp": "redis",
}
LOCATION_IMAGE_FILES = {
    "dotnet": ROOT / "framework/languages/dotnet/location-server-image.txt",
    "java": ROOT / "framework/languages/java/location-server-image.txt",
    "kotlin": ROOT / "framework/languages/java/location-server-image.txt",
    "node": ROOT / "framework/languages/node/location-server-image.txt",
}
CONTAINER_ID = re.compile(r"^[0-9a-f]{12,64}$")
CONTAINER_NAME = re.compile(r"[^A-Za-z0-9_.-]+")
LOCATION_NAMESPACE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
LOCATION_READY_LINE = re.compile(r'^\{"version":"[^"]*","listen":"[^"]*"\}\r?$', re.MULTILINE)
MISSING_CONTAINER = re.compile(r"\bno such (?:container|object)\b", re.IGNORECASE)
LAUNCH_TIMEOUT_SECONDS = 300
READINESS_TIMEOUT_SECONDS = 60
READINESS_POLL_SECONDS = 0.5
READINESS_PROBE_TIMEOUT_SECONDS = 5
CLEANUP_TIMEOUT_SECONDS = 20
LOG_TAIL_LINES = 40


def docker(*command: str, timeout: float = 30, merge_stderr: bool = False) -> str:
    if merge_stderr:
        result = subprocess.run(
            ["docker", *command], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=timeout
        )
        output = result.stdout.strip()
        if result.returncode:
            raise RuntimeError(f"docker {command[0]} failed: {output}")
        return output
    result = subprocess.run(["docker", *command], capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"docker {command[0]} failed: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout.strip()


def check_available() -> None:
    """Preflight: the Docker daemon must answer, or a Store cell cannot run."""
    try:
        docker("info", "--format", "{{.ServerVersion}}", timeout=15)
    except (OSError, subprocess.TimeoutExpired, RuntimeError) as error:
        raise ValueError("Docker is required for a scenario that needs a Store: " + str(error)) from error


def store_provider(language: str) -> str:
    if language not in STORE_PROVIDERS:
        raise ValueError(f"No Store provider mapping for language '{language}'")
    return STORE_PROVIDERS[language]


def location_image(language: str) -> str:
    image_file = LOCATION_IMAGE_FILES.get(language)
    if image_file is None:
        raise ValueError(f"Language '{language}' does not use a Location server image")
    if not image_file.is_file():
        raise ValueError(f"Location server image file not found: {image_file}")
    image = image_file.read_text(encoding="utf-8").strip()
    if not image:
        raise ValueError(f"Location server image file is empty: {image_file}")
    return image


def location_namespace(run_id: str, config_hash: str) -> str:
    stem = run_id if len(run_id) <= 32 else hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:16]
    namespace = f"zlink-perf-{stem}-{config_hash[:12]}"
    if not LOCATION_NAMESPACE.match(namespace):
        raise ValueError(f"Invalid Location Store namespace: {namespace!r}")
    return namespace


def _container_name(run_id: str, suffix: str | None = None) -> str:
    stem = CONTAINER_NAME.sub("-", run_id).strip(".-_")[:32] or "run"
    parts = ["zlink-perf", stem]
    if suffix:
        parts.append(CONTAINER_NAME.sub("-", suffix).strip(".-_")[:12])
    parts.append(uuid.uuid4().hex[:8])
    return "-".join(parts)


def _published_port_error(container_id: str, detail: str) -> RuntimeError:
    running = _inspect_running(container_id)
    tail = _container_logs(container_id, tail=LOG_TAIL_LINES)
    if running is False:
        state = "exited before publishing a port"
    elif running is True:
        state = "running without a valid published port"
    else:
        state = "running state unknown"
    return RuntimeError(f"Container {container_id} ({state}): {detail}\n{tail}")


def _published_port(container_id: str, container_port: str) -> str:
    try:
        raw = docker("port", container_id, container_port)
    except (RuntimeError, subprocess.TimeoutExpired, OSError) as error:
        raise _published_port_error(container_id, f"docker port {container_port} failed: {error}") from error
    lines = raw.splitlines()
    if not lines or ":" not in lines[0]:
        raise _published_port_error(container_id, f"docker port returned empty or invalid output: {raw!r}")
    port = lines[0].rsplit(":", 1)[1]
    if not port.isdigit() or not (1 <= int(port) <= 65535):
        raise _published_port_error(container_id, f"docker port returned an invalid host port: {raw!r}")
    return port


def _inspect_running(container_id: str) -> bool | None:
    try:
        state = docker("inspect", "-f", "{{.State.Running}}", container_id,
                       timeout=READINESS_PROBE_TIMEOUT_SECONDS).strip().lower()
    except (RuntimeError, subprocess.TimeoutExpired, OSError):
        return None
    if state == "true":
        return True
    if state == "false":
        return False
    return None


def _container_logs(container_id: str, *, since: str | None = None, tail: int | None = None) -> str:
    args = ["logs"]
    if since:
        args.extend(["--since", since])
    if tail is not None:
        args.extend(["--tail", str(tail)])
    args.append(container_id)
    try:
        return docker(*args, timeout=READINESS_PROBE_TIMEOUT_SECONDS, merge_stderr=True)
    except (RuntimeError, subprocess.TimeoutExpired, OSError) as error:
        return f"<unable to read container logs: {error}>"


def _tcp_reachable(host_address: str, host_port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as connection:
        connection.settimeout(READINESS_PROBE_TIMEOUT_SECONDS)
        return connection.connect_ex((host_address, host_port)) == 0


def _ensure_location_image(image: str) -> dict:
    try:
        return json.loads(docker("image", "inspect", image, "--format", "{{json .}}", timeout=15))
    except (RuntimeError, subprocess.TimeoutExpired):
        pass
    try:
        docker("pull", "--quiet", image, timeout=LAUNCH_TIMEOUT_SECONDS)
    except (RuntimeError, subprocess.TimeoutExpired, OSError) as error:
        raise RuntimeError(
            f"The Location server image {image} is not available. "
            f"In a source checkout, build it with scripts/location-server/image.sh. {error}"
        ) from error
    return json.loads(docker("image", "inspect", image, "--format", "{{json .}}", timeout=15))


@dataclass
class _TrackedContainer:
    name: str
    label: str
    provider: str
    namespace: str | None
    config_hash: str | None
    cell_dir: Path | None
    container_id: str | None = None
    info: dict | None = None
    removal: dict | None = None
    record_error: str | None = None

    def record(self) -> dict:
        base = dict(self.info) if self.info is not None else {
            "provider": self.provider,
            "containerId": self.container_id,
            "containerName": self.name,
            "label": self.label,
            "namespace": self.namespace,
        }
        base["removal"] = self.removal
        return base


class RunStore:
    def __init__(self, run_id: str, output: Path, language: str = "dotnet"):
        self.run_id = run_id
        self.output = output
        self.language = language
        self.provider = store_provider(language)
        self.info: dict | None = None
        self.removal: dict | None = None
        self._tracked: dict[str, _TrackedContainer] = {}
        self._cell_entries: dict[str, _TrackedContainer] = {}
        self._history: list[_TrackedContainer] = []
        self._record_errors: list[str] = []

    @property
    def record_errors(self) -> list[str]:
        return list(self._record_errors)

    @property
    def container_id(self) -> str | None:
        return self.info["containerId"] if self.info else None

    def acquire(self, config_hash: str | None = None, cell_dir: Path | None = None) -> dict:
        """Start (or reuse for Redis) the Store container and wait until it is ready."""
        if self.provider == "etcd":
            if not config_hash:
                raise ValueError("Location server requires a cell config_hash for its dedicated namespace")
            return self._acquire_location(config_hash, cell_dir)
        return self._acquire_redis()

    def _acquire_redis(self) -> dict:
        if self.info is not None:
            return self.info
        host_address = "127.0.0.1"
        name = _container_name(self.run_id)
        label = f"zlink.perf.store={name}"
        entry = _TrackedContainer(name=name, label=label, provider="redis", namespace=None,
                                  config_hash=None, cell_dir=None)
        self._tracked[name] = entry
        self._history.append(entry)
        try:
            container_id = docker(
                "run", "-d", "--name", name, "--label", f"zlink.perf.run={self.run_id}",
                "--label", label, "--tmpfs", "/data", "-p", f"{host_address}::6379", REDIS_IMAGE,
                timeout=LAUNCH_TIMEOUT_SECONDS,
            )
            if not CONTAINER_ID.match(container_id):
                raise RuntimeError("docker run did not return a container ID: " + container_id)
            entry.container_id = container_id
            host_port = _published_port(container_id, "6379/tcp")
            deadline = time.monotonic() + READINESS_TIMEOUT_SECONDS
            while True:
                running = _inspect_running(container_id)
                if running is False:
                    tail = _container_logs(container_id, tail=LOG_TAIL_LINES)
                    raise RuntimeError(f"Redis container {container_id} exited before becoming ready.\n{tail}")
                try:
                    if _tcp_reachable(host_address, int(host_port)) \
                            and docker("exec", container_id, "redis-cli", "ping",
                                       timeout=READINESS_PROBE_TIMEOUT_SECONDS) == "PONG":
                        break
                except (RuntimeError, subprocess.TimeoutExpired):
                    pass
                if time.monotonic() >= deadline:
                    tail = _container_logs(container_id, tail=LOG_TAIL_LINES)
                    raise RuntimeError(f"Redis published endpoint did not become ready within "
                                       f"{READINESS_TIMEOUT_SECONDS}s: {container_id}\n{tail}")
                time.sleep(READINESS_POLL_SECONDS)
            image = json.loads(docker("image", "inspect", REDIS_IMAGE, "--format", "{{json .}}"))
            entry.info = {
                "provider": "redis",
                "containerId": container_id,
                "containerName": name,
                "label": label,
                "image": REDIS_IMAGE,
                "imageId": image["Id"],
                "repoDigests": image["RepoDigests"],
                "hostPort": int(host_port),
                "endpoint": host_address + ":" + host_port,
                "version": docker("exec", container_id, "redis-server", "--version"),
            }
            self.info = entry.info
            return self.info
        except BaseException:
            self._cleanup_entry(entry)
            raise

    def _acquire_location(self, config_hash: str, cell_dir: Path | None) -> dict:
        existing = self._cell_entries.get(config_hash)
        if existing is not None and existing.info is not None and existing.name in self._tracked:
            return existing.info
        host_address = "127.0.0.1"
        namespace = location_namespace(self.run_id, config_hash)
        image = location_image(self.language)
        image_meta = _ensure_location_image(image)
        name = _container_name(self.run_id, config_hash[:12])
        label = f"zlink.perf.store={name}"
        entry = _TrackedContainer(name=name, label=label, provider="etcd", namespace=namespace,
                                  config_hash=config_hash, cell_dir=cell_dir)
        # Track unique container name and label before docker create so an interrupted create cannot leak.
        self._tracked[name] = entry
        self._cell_entries[config_hash] = entry
        self._history.append(entry)
        try:
            with tempfile.TemporaryDirectory(prefix="zlink-location-") as config_dir:
                config_path = Path(config_dir) / "location.json"
                # The port is published on 127.0.0.1 only, so the server may listen without TLS.
                config_path.write_text(
                    json.dumps({
                        "data": "/data/store",
                        "namespace": namespace,
                        "listen": "0.0.0.0:2379",
                        "allowPlaintext": True,
                    }) + "\n",
                    encoding="utf-8",
                )
                os.chmod(config_path, 0o644)
                container_id = docker(
                    "create", "--name", name, "--label", f"zlink.perf.run={self.run_id}",
                    "--label", label, "-p", f"{host_address}::2379", image,
                    timeout=LAUNCH_TIMEOUT_SECONDS,
                )
                if not CONTAINER_ID.match(container_id):
                    raise RuntimeError("docker create did not return a container ID: " + container_id)
                entry.container_id = container_id
                docker("cp", str(config_path), f"{container_id}:/etc/zlink-location/location.json",
                       timeout=LAUNCH_TIMEOUT_SECONDS)
            docker("start", container_id, timeout=LAUNCH_TIMEOUT_SECONDS)
            host_port = _published_port(container_id, "2379/tcp")
            started_at = docker("inspect", "-f", "{{.State.StartedAt}}", container_id,
                                timeout=READINESS_PROBE_TIMEOUT_SECONDS)
            ready_version = self._wait_location_ready(container_id, host_address, int(host_port), started_at)
            entry.info = {
                "provider": "etcd",
                "containerId": container_id,
                "containerName": name,
                "label": label,
                "image": image,
                "imageId": image_meta["Id"],
                "repoDigests": image_meta["RepoDigests"],
                "hostPort": int(host_port),
                "endpoint": f"http://{host_address}:{host_port}",
                "namespace": namespace,
                "version": ready_version,
            }
            self.info = entry.info
            return entry.info
        except BaseException:
            self._cleanup_entry(entry)
            raise

    def _wait_location_ready(self, container_id: str, host_address: str, host_port: int, started_at: str) -> str:
        deadline = time.monotonic() + READINESS_TIMEOUT_SECONDS
        while True:
            running = _inspect_running(container_id)
            if running is False:
                tail = _container_logs(container_id, tail=LOG_TAIL_LINES)
                raise RuntimeError(f"Location server container {container_id} exited before becoming ready.\n{tail}")
            logs_text = _container_logs(container_id, since=started_at)
            match = LOCATION_READY_LINE.search(logs_text)
            if match and running is True:
                try:
                    if _tcp_reachable(host_address, host_port):
                        return json.loads(match.group(0)).get("version", "")
                except OSError:
                    pass
            if time.monotonic() >= deadline:
                tail = _container_logs(container_id, tail=LOG_TAIL_LINES)
                raise RuntimeError(f"Location server published endpoint did not become ready within "
                                   f"{READINESS_TIMEOUT_SECONDS}s: {container_id}\n{tail}")
            time.sleep(READINESS_POLL_SECONDS)

    def config(self, config_hash: str) -> dict:
        """The Store section of a role config; every cell gets its own namespace and never reuses one."""
        info = self.acquire(config_hash)
        namespace = info["namespace"] if info["provider"] == "etcd" \
            else f"zlink-perf:{self.run_id}:{config_hash[:12]}"
        return {
            "provider": info["provider"],
            "endpoint": info["endpoint"],
            "containerId": info["containerId"],
            "image": info["image"],
            "imageDigest": next(iter(info["repoDigests"]), info["imageId"]),
            "namespace": namespace,
        }

    def _cleanup_entry(self, entry: _TrackedContainer) -> dict:
        if entry.name not in self._tracked:
            return entry.removal or {"containerName": entry.name, "containerId": entry.container_id, "removed": True}
        exact_id = entry.container_id
        if not exact_id or not CONTAINER_ID.match(exact_id):
            label_key, expected_label = entry.label.split("=", 1)
            try:
                inspected = docker(
                    "inspect", "--type", "container",
                    "-f", '{"id":{{json .Id}},"labels":{{json .Config.Labels}}}',
                    entry.name,
                    timeout=CLEANUP_TIMEOUT_SECONDS,
                )
            except (RuntimeError, subprocess.TimeoutExpired, OSError) as error:
                if MISSING_CONTAINER.search(str(error)):
                    entry.removal = {"containerName": entry.name, "containerId": None, "removed": True,
                                     "absent": True}
                    self._tracked.pop(entry.name, None)
                    self._write_cell_record(entry)
                    self._refresh_removal()
                    return entry.removal
                entry.removal = {"containerName": entry.name, "containerId": None, "removed": False,
                                 "error": str(error)}
                self._write_cell_record(entry)
                self._refresh_removal()
                return entry.removal
            try:
                metadata = json.loads(inspected)
            except json.JSONDecodeError:
                metadata = None
            inspected_id = metadata.get("id") if isinstance(metadata, dict) else None
            labels = metadata.get("labels") if isinstance(metadata, dict) else None
            actual_label = labels.get(label_key) if isinstance(labels, dict) else None
            if not isinstance(inspected_id, str) or not CONTAINER_ID.match(inspected_id):
                entry.removal = {"containerName": entry.name, "containerId": None, "removed": False,
                                 "error": f"docker inspect returned an invalid container ID for {entry.name}: {inspected}"}
                self._write_cell_record(entry)
                self._refresh_removal()
                return entry.removal
            if actual_label != expected_label:
                entry.removal = {
                    "containerName": entry.name,
                    "containerId": None,
                    "removed": False,
                    "error": (
                        f"refusing to remove {entry.name}: ownership label mismatch "
                        f"(expected {entry.label}, found {label_key}={actual_label!r})"
                    ),
                }
                self._write_cell_record(entry)
                self._refresh_removal()
                return entry.removal
            exact_id = inspected_id
            entry.container_id = exact_id
        try:
            docker("rm", "-fv", exact_id, timeout=CLEANUP_TIMEOUT_SECONDS)
            entry.removal = {"containerId": exact_id, "containerName": entry.name, "removed": True}
            self._tracked.pop(entry.name, None)
        except (RuntimeError, subprocess.TimeoutExpired, OSError) as error:
            if MISSING_CONTAINER.search(str(error)):
                entry.removal = {"containerId": exact_id, "containerName": entry.name, "removed": True,
                                 "absent": True}
                self._tracked.pop(entry.name, None)
            else:
                entry.removal = {"containerId": exact_id, "containerName": entry.name, "removed": False,
                                 "error": str(error)}
        self._write_cell_record(entry)
        self._refresh_removal()
        return entry.removal

    def _write_store_json(self, path: Path, payload: dict) -> str | None:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
            return None
        except OSError as error:
            message = f"Failed to write {path}: {error}"
            self._record_errors.append(message)
            print(message, file=sys.stderr)
            return message

    def _write_cell_record(self, entry: _TrackedContainer) -> str | None:
        if entry.cell_dir is None:
            return None
        error = self._write_store_json(entry.cell_dir / "store.json", entry.record())
        if error is not None:
            entry.record_error = error
        return error

    def _refresh_removal(self) -> None:
        if not self._history:
            self.removal = None
            return
        if self._tracked:
            errors = [
                f"{entry.container_id or entry.name}: {entry.removal.get('error', 'still tracked')}"
                for entry in self._tracked.values()
                if entry.removal is not None
            ]
            self.removal = {
                "removed": False,
                "remainingContainers": [entry.container_id or entry.name for entry in self._tracked.values()],
                "error": "; ".join(errors) if errors else "container still tracked",
            }
        else:
            last = self._history[-1].removal or {}
            if len(self._history) == 1:
                self.removal = dict(last)
            else:
                self.removal = {
                    "removed": True,
                    "containerIds": [entry.container_id for entry in self._history if entry.container_id],
                }
        if self._record_errors:
            self.removal["recordErrors"] = list(self._record_errors)

    def release_cell(self, config_hash: str) -> list[dict]:
        """Release a cell-dedicated Location Server container without masking prior failures."""
        if self.provider != "etcd":
            return []
        entry = self._cell_entries.get(config_hash)
        if entry is None:
            return []
        removal = self._cleanup_entry(entry)
        issues: list[dict] = []
        if not removal.get("removed"):
            issues.append({
                "code": "StoreCleanupFailure",
                "message": f"Failed to remove Location server container {entry.container_id or entry.name}: "
                           f"{removal.get('error', 'unknown error')}",
                "sourceFile": "store.json",
            })
        if entry.record_error is not None:
            issues.append({
                "code": "StoreRecordFailure",
                "message": entry.record_error,
                "sourceFile": "store.json",
            })
        return issues

    def release(self) -> None:
        if not self._history:
            return
        for entry in list(self._tracked.values()):
            self._cleanup_entry(entry)
        self._refresh_removal()
        if self.provider == "redis" and len(self._history) == 1:
            payload = self._history[0].record()
        else:
            payload = {
                "provider": self.provider,
                "stores": [entry.record() for entry in self._history],
                "removal": self.removal,
            }
        if self._record_errors:
            payload["recordErrors"] = list(self._record_errors)
        self._write_store_json(self.output / "store.json", payload)
        self._refresh_removal()
