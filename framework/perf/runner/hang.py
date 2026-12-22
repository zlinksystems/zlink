"""What a role process was doing when it did not end after SIGTERM, recorded before it is killed."""
from __future__ import annotations

import ctypes
import os
from pathlib import Path
import signal
import subprocess
import time

PR_SET_PTRACER = 0x59616D61
ANY_PROCESS = ctypes.c_ulong(-1).value
THREAD_DUMP_SECONDS = 2
DEBUGGER_TIMEOUT_SECONDS = 60


def allow_debugger() -> None:
    """Runs in the child before exec. With Yama's ptrace_scope 1 a sibling such as gdb could not attach."""
    ctypes.CDLL(None).prctl(PR_SET_PTRACER, ANY_PROCESS, 0, 0, 0)


def thread_states(pid: int) -> list[str]:
    lines = []
    for task in sorted(Path(f"/proc/{pid}/task").iterdir(), key=lambda path: int(path.name)):
        try:
            fields = (task / "stat").read_text().rpartition(")")[2].split()
            lines.append(f"{task.name} {(task / 'comm').read_text().strip()} state={fields[0]} "
                         f"userTicks={fields[11]} systemTicks={fields[12]} wait={(task / 'wchan').read_text()}")
        except OSError as error:
            lines.append(f"{task.name} {error}")
    return lines


def record(process: subprocess.Popen, path: Path) -> None:
    """Thread states and native stacks go to path. A JVM server also prints its Java stacks to its own log."""
    parts = []
    try:
        parts += ["== threads", *thread_states(process.pid)]
        if Path(os.readlink(f"/proc/{process.pid}/exe")).name == "java":
            process.send_signal(signal.SIGQUIT)
            time.sleep(THREAD_DUMP_SECONDS)
            parts += ["== threads after the Java thread dump", *thread_states(process.pid)]
    except OSError as error:
        parts.append(f"thread states: {error}")
    if process.poll() is not None:
        path.write_text("\n".join([*parts, f"ended by itself with code {process.returncode}"]) + "\n")
        return
    try:
        stacks = subprocess.run(["gdb", "-p", str(process.pid), "-batch", "-nx", "-ex", "thread apply all backtrace"],
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, errors="replace", timeout=DEBUGGER_TIMEOUT_SECONDS)
        parts += ["== native stacks", stacks.stdout]
    except subprocess.TimeoutExpired as error:
        partial = error.stdout.decode(errors="replace") if isinstance(error.stdout, bytes) else error.stdout or ""
        parts += [f"native stacks: {error}", partial]
    except (OSError, subprocess.SubprocessError) as error:
        parts.append(f"native stacks: {error}")
    path.write_text("\n".join(parts) + "\n")
