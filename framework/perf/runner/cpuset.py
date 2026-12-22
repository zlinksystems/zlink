"""Parse per-role cpuset assignments from ZLINK_PERF_ROLE_CPUSETS and verify /proc affinity."""
from __future__ import annotations

import os
from pathlib import Path
import re
import time

ENV_VAR = "ZLINK_PERF_ROLE_CPUSETS"
PROC_ROOT = Path("/proc")
_VALID_ROLES = frozenset({"source", "target", "other"})
_RANGE_RE = re.compile(r"^\d+(?:-\d+)?$")


def expand_cpu_list(spec: str) -> tuple[int, ...]:
    """Expand a Linux cpu-list string like '8,9' or '8-10,12' into sorted unique CPU indices."""
    text = spec.strip()
    if not text:
        raise ValueError(f"Empty CPU list in {ENV_VAR}")
    cpus: set[int] = set()
    for part in text.split(","):
        token = part.strip()
        if not _RANGE_RE.fullmatch(token):
            raise ValueError(f"Invalid CPU list token {token!r} in {ENV_VAR}")
        if "-" in token:
            lo_s, hi_s = token.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
            if lo > hi:
                raise ValueError(f"Reversed CPU range {token!r} in {ENV_VAR}")
            cpus.update(range(lo, hi + 1))
        else:
            cpus.add(int(token))
    return tuple(sorted(cpus))


def format_cpu_list(cpus: tuple[int, ...] | list[int]) -> str:
    """Format CPU indices into canonical compact Linux cpu-list form (e.g. '8-9' or '8,10')."""
    if not cpus:
        return ""
    ordered = sorted(set(cpus))
    ranges: list[str] = []
    start = prev = ordered[0]
    for cpu in ordered[1:]:
        if cpu == prev + 1:
            prev = cpu
        else:
            ranges.append(f"{start}-{prev}" if start != prev else str(start))
            start = prev = cpu
    ranges.append(f"{start}-{prev}" if start != prev else str(start))
    return ",".join(ranges)


def parse_role_cpusets(raw: str | None = None) -> dict[str, str]:
    """Parse ZLINK_PERF_ROLE_CPUSETS (e.g. 'source=8,9;target=10,11;other=13,14').

    Returns an empty dict when unset or blank. Raises ValueError on malformed entries.
    """
    value = os.environ.get(ENV_VAR) if raw is None else raw
    if value is None or not value.strip():
        return {}
    mapping: dict[str, str] = {}
    for entry in value.split(";"):
        item = entry.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"Invalid {ENV_VAR} entry {item!r}: expected role=cpus")
        role, cpus = item.split("=", 1)
        role = role.strip()
        cpus = cpus.strip()
        if role not in _VALID_ROLES:
            raise ValueError(f"Unknown role {role!r} in {ENV_VAR}; expected one of {sorted(_VALID_ROLES)}")
        if role in mapping:
            raise ValueError(f"Duplicate role {role!r} in {ENV_VAR}")
        mapping[role] = format_cpu_list(expand_cpu_list(cpus))
    if not mapping:
        raise ValueError(f"No valid role entries in {ENV_VAR}")
    return mapping


def expected_cpuset(role: str | None, role_cpusets: dict[str, str]) -> str | None:
    """Return the configured canonical cpuset string for role, or None if unset."""
    if not role_cpusets or role is None:
        return None
    if role not in role_cpusets:
        # A configured table must name every role it is used for: no silent fallback to another role's CPUs.
        raise ValueError(f"{ENV_VAR} has no cpuset for role {role!r}")
    return role_cpusets[role]


def taskset_command(command: list[str], role: str | None, role_cpusets: dict[str, str]) -> list[str]:
    """Prepend `taskset -c <cpus>` when role_cpusets configures a cpuset for role."""
    cpus = expected_cpuset(role, role_cpusets)
    if not cpus:
        return list(command)
    return ["taskset", "-c", cpus, *command]


def read_cpus_allowed_list(pid: int, proc_root: Path | None = None) -> str:
    """Read Cpus_allowed_list from <proc_root>/<pid>/status."""
    root = PROC_ROOT if proc_root is None else proc_root
    status_path = root / str(pid) / "status"
    text = status_path.read_text(encoding="utf-8")
    for line in text.splitlines():
        if line.startswith("Cpus_allowed_list:"):
            return line.split(":", 1)[1].strip()
    raise ValueError(f"Cpus_allowed_list missing from {status_path}")


class CpusetMismatchError(RuntimeError):
    """Raised when a process's Cpus_allowed_list does not match its configured cpuset."""

    def __init__(self, message: str, record: dict[str, object]):
        super().__init__(message)
        self.record = record


def verify_process_cpuset(
    pid: int,
    role: str | None,
    role_cpusets: dict[str, str],
    proc_root: Path | None = None,
    settle_seconds: float = 0.0,
) -> dict[str, object]:
    """Read and optionally check Cpus_allowed_list for a started process.

    Returns metadata suitable for writing into process record JSON.
    Raises CpusetMismatchError if an expected cpuset is configured and does not match.
    """
    expected = expected_cpuset(role, role_cpusets)
    record: dict[str, object] = {}
    if role is not None:
        record["cpusetRole"] = role
    if expected is not None:
        expected_tuple = expand_cpu_list(expected)
        record["expectedCpuset"] = expected
        deadline = time.monotonic() + settle_seconds
        while True:
            actual = read_cpus_allowed_list(pid, proc_root=proc_root)
            record["cpusAllowedList"] = actual
            if expand_cpu_list(actual) == expected_tuple:
                return record
            if time.monotonic() >= deadline:
                message = (
                    f"Process PID {pid} role={role} Cpus_allowed_list={actual!r} "
                    f"does not match expected cpuset {expected!r}"
                )
                record["cpusetError"] = message
                raise CpusetMismatchError(message, record)
            time.sleep(0.01)
    try:
        record["cpusAllowedList"] = read_cpus_allowed_list(pid, proc_root=proc_root)
    except OSError:
        record["cpusAllowedList"] = None
    return record
