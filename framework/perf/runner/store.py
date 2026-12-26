"""The run's etcd Location server (§20), shared by Store cells with an isolated namespace per cell."""
from __future__ import annotations

import json
from pathlib import Path
import re
import socket
import subprocess
import time

IMAGE = "ghcr.io/zlinksystems/zlink-location:0.37.0"
CONTAINER_ID = re.compile(r"^[0-9a-f]{12,64}$")
LAUNCH_TIMEOUT_SECONDS = 300
READINESS_TIMEOUT_SECONDS = 60
READINESS_POLL_SECONDS = 0.5
READINESS_PROBE_TIMEOUT_SECONDS = 5


def docker(*command: str, timeout: float = 30) -> str:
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


class RunStore:
    def __init__(self, run_id: str, output: Path):
        self.run_id = run_id
        self.output = output
        self.info: dict | None = None
        self.removal: dict | None = None

    @property
    def container_id(self) -> str | None:
        return self.info["containerId"] if self.info else None

    def acquire(self) -> dict:
        """Start this run's Location server for isolated etcd-backed Store cells."""
        if self.info is not None:
            return self.info
        host_address = "127.0.0.1"
        namespace = f"zlink-perf-{self.run_id}"
        config = self.output / "location-server.json"
        config.write_text(json.dumps({"data": "/data/store", "namespace": namespace,
                                      "listen": "0.0.0.0:2379", "allowPlaintext": True}) + "\n")
        container_id = docker("create", "--name", f"zlink-perf-{self.run_id}", "--tmpfs", "/data",
                              "-p", f"{host_address}::2379", IMAGE, timeout=LAUNCH_TIMEOUT_SECONDS)
        if not CONTAINER_ID.match(container_id):
            raise RuntimeError("docker create did not return a container ID: " + container_id)
        self.info = {"containerId": container_id}  # from here on release() removes it even if readiness fails
        docker("cp", str(config), f"{container_id}:/etc/zlink-location/location.json",
               timeout=LAUNCH_TIMEOUT_SECONDS)
        docker("start", container_id, timeout=LAUNCH_TIMEOUT_SECONDS)
        config.unlink(missing_ok=True)
        host_port = docker("port", container_id, "2379/tcp").splitlines()[0].rsplit(":", 1)[1]
        deadline = time.monotonic() + READINESS_TIMEOUT_SECONDS
        while True:
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as connection:
                    connection.settimeout(READINESS_PROBE_TIMEOUT_SECONDS)
                    if connection.connect_ex((host_address, int(host_port))) == 0:
                        logs = docker("logs", "--tail", "20", container_id,
                                      timeout=READINESS_PROBE_TIMEOUT_SECONDS)
                        if '"listen":"0.0.0.0:2379"' in logs:
                            break
            except (RuntimeError, subprocess.TimeoutExpired):
                pass
            if time.monotonic() >= deadline:
                raise RuntimeError(f"Location server endpoint did not become ready within "
                                   f"{READINESS_TIMEOUT_SECONDS}s: " + container_id)
            time.sleep(READINESS_POLL_SECONDS)
        image = json.loads(docker("image", "inspect", IMAGE, "--format", "{{json .}}"))
        self.info = {"provider": "etcd", "containerId": container_id, "image": IMAGE, "imageId": image["Id"],
                     "repoDigests": image["RepoDigests"], "hostPort": int(host_port),
                     "endpoint": "http://" + host_address + ":" + host_port}
        return self.info

    def config(self, config_hash: str) -> dict:
        """The Store section of a role config; every cell gets its own namespace."""
        info = self.acquire()
        return {"provider": info["provider"], "endpoint": info["endpoint"], "containerId": info["containerId"],
                "image": info["image"], "imageDigest": next(iter(info["repoDigests"]), info["imageId"]),
                "namespace": f"zlink-perf:{self.run_id}:{config_hash[:12]}"}

    def release(self) -> None:
        if self.info is None or self.removal is not None:
            return
        container_id = self.info["containerId"]
        try:
            docker("rm", "-fv", container_id, timeout=20)
            self.removal = {"containerId": container_id, "removed": True}
        except (RuntimeError, subprocess.TimeoutExpired, OSError) as error:
            self.removal = {"containerId": container_id, "removed": False, "error": str(error)}
        (self.output / "store.json").write_text(json.dumps({**self.info, "removal": self.removal}, indent=2) + "\n")
