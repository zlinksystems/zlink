#!/usr/bin/env python3
"""Start programs, check that they work together, and stop them.

  run_apps.py --get URL TEXT program...   URL answers with TEXT
  run_apps.py --then PROGRAM program...   PROGRAM exits with 0

On Windows the programs see only the Windows folders on PATH, as on a computer without
development tools: a DLL the package misses must not come from somewhere else.
"""

import argparse
import ctypes
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

WAIT_SECONDS = 60


def environment():
    variables = dict(os.environ)
    if os.name == "nt":
        windows = os.environ["SystemRoot"]
        variables["PATH"] = os.pathsep.join([rf"{windows}\System32", windows])
        # A missing DLL ends the program instead of opening a dialog. Child processes inherit this.
        ctypes.windll.kernel32.SetErrorMode(0x8003)
    return variables


def answers(url, text):
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            return text in response.read().decode("utf-8", "replace")
    except OSError:
        return False


def exit_text(code):
    return f"0x{code & 0xFFFFFFFF:08X}" if os.name == "nt" else str(code)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--get", nargs=2, metavar=("URL", "TEXT"))
    parser.add_argument("--then", metavar="PROGRAM")
    parser.add_argument("programs", nargs="+")
    arguments = parser.parse_args()
    variables = environment()

    started, passed = [], False
    try:
        for program in arguments.programs:
            path = Path(program).resolve()
            log = path.with_suffix(".log")
            with log.open("wb") as output:
                started.append((path, log, subprocess.Popen(
                    [str(path)], env=variables, stdin=subprocess.DEVNULL, stdout=output, stderr=output)))
        deadline = time.monotonic() + WAIT_SECONDS
        while time.monotonic() < deadline and all(process.poll() is None for _, _, process in started):
            if arguments.get:
                passed = answers(*arguments.get)
            else:
                result = subprocess.run([str(Path(arguments.then).resolve())], env=variables, timeout=30,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                print(f"{Path(arguments.then).name}: exit {exit_text(result.returncode)}: "
                      + result.stdout.decode("utf-8", "replace").strip())
                passed = result.returncode == 0
            if passed:
                break
            time.sleep(1)
        # Another program on the port could have answered.
        passed = passed and all(process.poll() is None for _, _, process in started)
    finally:
        for path, log, process in started:
            early = process.poll()
            if early is None:
                process.terminate()
                try:
                    code = process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    code, passed = process.wait(), False
                    print(f"{path.name}: did not stop within 20 seconds")
                # A crash while stopping counts; ending by the signal itself does not.
                if os.name != "nt" and code not in (0, -15, 143):
                    passed = False
            print(f"{path.name}: " + (f"stopped, exit {exit_text(code)}" if early is None
                                      else f"ended by itself, exit {exit_text(early)}"))
            print(log.read_text(encoding="utf-8", errors="replace")[-4000:])
    print("passed" if passed else "failed")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
