"""Measures where a Windows build of Framework C++ spends its time. Temporary branch only.

Nothing here changes a compiler argument, so the compiler cache keys stay the same:
  process starts and stops  ETW provider Microsoft-Windows-Kernel-Process
  CPU, disk and memory      typeperf, one sample per second
  preprocessing per file    debug log of the sccache server
  targets                   .ninja_log, or the MSBuild performance summary and binary log
"""
import argparse
import bisect
import collections
import csv
import datetime
import hashlib
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORKSPACE = HERE.parent.parent
CPP = WORKSPACE / "framework/languages/cpp"
TEMP = Path(os.environ.get("RUNNER_TEMP", "."))
OUT = TEMP / "build-time"
TOOLS = TEMP / "build-time-tools"
PARALLEL = os.environ.get("BUILD_PARALLEL", "4")
JOB_LIMIT_MINUTES = 340
TRACE = "zlinkbuildtime"

DOWNLOADS = {
    "ccache": (
        "https://github.com/ccache/ccache/releases/download/v4.14.4/ccache-4.14.4-windows-x86_64.zip",
        "e3084bd3660319dd27d561edb95e33a926b11ca1617985ea50ed8a2ec24fe80e"),
    "sccache022": (
        "https://github.com/mozilla/sccache/releases/download/v0.22.0/sccache-v0.22.0-x86_64-pc-windows-msvc.zip",
        "4a66f4175d9492f1b8912113713a4656521f90b9b3cd0189e2ce0f5ccd16ce7d"),
}

# One changed line per case. {n} differs for every build, so no build finds the edit in the cache.
EDITS = {
    "product": (
        CPP / "framework/src/runtime/timers/timer_runtime.cpp",
        rb"bool timer_t::is_disposed \(\) const noexcept\r?\n\{\r?\n",
        "    static volatile int zlink_build_time_edit = {n}; (void) zlink_build_time_edit;"),
    "test": (
        CPP / "tests/Zlink.Framework.UnitTests/test_cpp_framework_fanout_subscription.cpp",
        rb"\nnamespace\r?\n\{\r?\n",
        "[[maybe_unused]] volatile int zlink_build_time_edit = {n};"),
    "header": (
        CPP / "framework/include/zlink/framework/contracts/configuration/app.hpp",
        rb"\nnamespace zlink::framework\r?\n\{\r?\n",
        "inline constexpr int zlink_build_time_edit = {n};"),
}

RELINK = ["test_cpp_framework_fanout_subscription", "test_cpp_framework_executor_owner",
          "test_cpp_framework_listener_identity", "test_cpp_framework_fanout_admission"]


def emit(text):
    print(text, flush=True)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as stream:
            stream.write(text + "\n")


def iso(seconds):
    return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def quiet(command, **options):
    """Runs a helper. Output goes to a file, never a pipe: the sccache server would keep a pipe open."""
    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / "helpers.log", "ab") as log:
        return subprocess.run(command, stdin=subprocess.DEVNULL, stdout=log, stderr=log, **options).returncode


def capture(command, **options):
    done = subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True, **options)
    return done.stdout.decode("utf-8", "replace")


# ---- build scripts -------------------------------------------------------------------------

def replace_once(text, pattern, replacement):
    changed, count = re.subn(pattern, lambda _: replacement, text)
    if count != 1:
        raise SystemExit(f"build-windows.ps1: expected one match, found {count}: {pattern}")
    return changed


def build_script_text(kind):
    """The arguments come from build-windows.ps1 itself, so only the named parts can differ."""
    text = (CPP / "build-windows.ps1").read_text(encoding="utf-8-sig")
    last_argument = r'"--parallel", "\$Parallel"(?=\s*\r?\n\s*\))'
    if kind == "msbuild":
        return replace_once(text, last_argument,
                            '"--parallel", "$Parallel", "--", "-clp:PerformanceSummary", "-bl:$env:ZLINK_PROBE_BINLOG"')
    text = replace_once(text, r'"-G", "Visual Studio 17 2022", "-A", "x64",', (
        '"-G", "Ninja", "-DCMAKE_BUILD_TYPE=$Configuration", "-DVCPKG_TARGET_TRIPLET=x64-windows",\n'
        '    "-DCMAKE_C_COMPILER=cl", "-DCMAKE_CXX_COMPILER=cl", "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON",\n'
        '    "-DCMAKE_C_COMPILER_LAUNCHER=$env:ZLINK_PROBE_LAUNCHER",\n'
        '    "-DCMAKE_CXX_COMPILER_LAUNCHER=$env:ZLINK_PROBE_LAUNCHER",'))
    configure = 'Invoke-ZlinkCMake -FailureMessage "C++ Framework configure failed" -Arguments $ConfigureArguments'
    text = replace_once(text, re.escape(configure),
                        configure + "\nif ($env:ZLINK_PROBE_CONFIGURE_ONLY) { return }")
    text = replace_once(text, re.escape('"ALL_BUILD.vcxproj"'), '"build.ninja"')
    text = replace_once(text, re.escape(r'"\$_.vcxproj"'), '"build ${_}: phony"')
    # -k 0: one target that Ninja cannot build must not hide the time of the others.
    return replace_once(text, last_argument, '"--parallel", "$Parallel", "--", "-k", "0"')


def build_command(kind, build_dir):
    script = CPP / "build-windows.ps1"
    if kind != "as-is":
        script = CPP / f"build-windows-{kind}.generated.ps1"
        script.write_text(build_script_text(kind), encoding="utf-8")
    return ["pwsh", "-NoProfile", "-File", str(script), "-BuildDir", str(build_dir),
            "-LocalPackageRoot", os.environ["ZLINK_LOCAL_PACKAGE_ROOT"],
            "-CorePackagePrefix", os.environ["ZLINK_CORE_PACKAGE_PREFIX"],
            "-VcpkgInstalledDir", os.environ["VCPKG_INSTALLED_DIR"],
            "-Configuration", "Release", "-Parallel", PARALLEL, "-IncludeTests"]


# ---- source edits --------------------------------------------------------------------------

def edited(kind, number):
    path, anchor, line = EDITS[kind]
    original = OUT / "originals" / path.name
    if not original.exists():
        original.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, original)
    data = original.read_bytes()
    match = re.search(anchor, data)
    if not match:
        raise SystemExit(f"no place to edit in {path.name}")
    newline = b"\r\n" if match.group(0).endswith(b"\r\n") else b"\n"
    return data[:match.end()] + line.format(n=number).encode() + newline + data[match.end():]


def set_sources(kind, number):
    """Leaves only the named edit in the tree. Files that already match keep their timestamps."""
    for name, (path, _, _) in EDITS.items():
        changed = edited(name, number)
        wanted = changed if name == kind else (OUT / "originals" / path.name).read_bytes()
        if path.read_bytes() != wanted:
            path.write_bytes(wanted)


# ---- probes --------------------------------------------------------------------------------

class Probe:
    COUNTERS = [r"\Processor(_Total)\% Processor Time", r"\PhysicalDisk(_Total)\Disk Read Bytes/sec",
                r"\PhysicalDisk(_Total)\Disk Write Bytes/sec", r"\PhysicalDisk(_Total)\Current Disk Queue Length",
                r"\Memory\Available MBytes"]

    def __init__(self, folder):
        self.etl, self.csv, self.cpu = folder / "processes.etl", folder / "processes.csv", folder / "cpu.csv"

    def __enter__(self):
        quiet(["logman", "stop", TRACE, "-ets"])
        for path in (self.etl, self.csv, self.cpu):
            path.unlink(missing_ok=True)
        if quiet(["logman", "start", TRACE, "-p", "Microsoft-Windows-Kernel-Process", "0x10", "0x5",
                  "-o", str(self.etl), "-bs", "1024", "-nb", "32", "128", "-ets"]):
            raise SystemExit("the process trace did not start; see helpers.log")
        self.sampler = subprocess.Popen(["typeperf", *self.COUNTERS, "-si", "1", "-f", "CSV", "-o", str(self.cpu), "-y"],
                                        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return self

    def __exit__(self, *_):
        time.sleep(1.5)
        self.sampler.terminate()
        self.sampler.wait()
        quiet(["logman", "stop", TRACE, "-ets"])

    def read(self):
        quiet(["pwsh", "-NoProfile", "-File", str(HERE / "etl-to-csv.ps1"), "-Etl", str(self.etl), "-Csv", str(self.csv)])
        self.etl.unlink(missing_ok=True)
        with open(self.csv, encoding="utf-8") as stream:
            return read_processes(csv.DictReader(stream)), read_cpu(self.cpu)


def read_processes(rows):
    live, found = {}, []
    for row in rows:
        when = datetime.datetime.fromisoformat(row["Time"]).timestamp()
        pid = int(row["ProcessID"], 0)
        if row["Id"] == "1":
            process = {"name": re.split(r"[\\/]", row["ImageName"])[-1].lower(), "start": when, "end": None,
                       "parent": live.get(int(row["ParentProcessID"], 0)), "children": [], "cycles": 0, "read_kb": 0}
            if process["parent"]:
                process["parent"]["children"].append(process)
            live[pid] = process
            found.append(process)
        elif pid in live:
            process = live.pop(pid)
            process["end"] = when
            process["cycles"] = int(row["CPUCycleCount"] or "0", 0)
            process["read_kb"] = int(row["ReadTransferKiloBytes"] or "0", 0)
    return [process for process in found if process["end"]]


def read_cpu(path):
    samples = []
    if not path.exists():
        return samples
    with open(path, encoding="utf-8", errors="replace") as stream:
        for row in csv.reader(stream):
            try:
                when = datetime.datetime.strptime(row[0], "%m/%d/%Y %H:%M:%S.%f").timestamp()
                samples.append((when, float(row[1]), float(row[2]), float(row[5])))
            except (ValueError, IndexError):
                continue
    return samples


def classify(processes, tool):
    """Groups the processes of one build. Spans of one group may overlap: four run side by side."""
    groups = collections.defaultdict(list)
    cache = "ccache.exe" if tool == "ccache" else "sccache.exe"
    for process in processes:
        name, parent = process["name"], process["parent"]
        above = parent["name"] if parent else ""
        children = [child["name"] for child in process["children"]]
        if tool == "msbuild" and name == "cmd.exe" and cache in children:
            groups["request"].append(process)
        elif tool != "msbuild" and name == cache and above in ("ninja.exe", "cmd.exe"):
            groups["request"].append(process)
        elif name == cache and tool == "msbuild" and above == "cmd.exe":
            groups["client"].append(process)
        elif name == "cl.exe":
            groups["cl"].append(process)
        elif name == "lib.exe" or (name == "link.exe" and above in ("ninja.exe", "cmd.exe")):
            groups["lib"].append(process)
        # A reused MSBuild node started before the trace, so its children have no known parent.
        elif name in ("link.exe", "lld-link.exe") and above in ("cmake.exe", "msbuild.exe", ""):
            groups["link"].append(process)
        elif name in ("powershell.exe", "pwsh.exe") and above == "cmd.exe":
            groups["applocal"].append(process)
        elif name in ("protoc.exe", "python.exe", "python3.exe", "rc.exe", "mt.exe"):
            groups["other"].append(process)
    if tool == "ccache":
        # A miss runs cl twice: first the preprocessor, then the compiler.
        for request in groups["request"]:
            runs = [child for child in request["children"] if child["name"] == "cl.exe" and child["end"]]
            groups["preprocess"] += runs[:1]
            groups["compile"] += runs[1:]
    return groups


def sweep(groups, begin, end):
    """Splits the wall clock by what was running: seconds per state and per number of running jobs."""
    points = []
    for kind in ("request", "link", "lib", "applocal"):
        for process in groups.get(kind, []):
            start, stop = max(process["start"], begin), min(process["end"], end)
            if stop > start:
                points += [(start, 1, kind), (stop, -1, kind)]
    points.sort(key=lambda point: (point[0], point[1]))
    running, last, segments = collections.Counter(), begin, []
    for when, change, kind in points + [(end, 0, "")]:
        if when > last:
            compiling, linking = running["request"], running["link"] + running["lib"] + running["applocal"]
            state = ("둘 다" if linking else "컴파일만") if compiling else ("링크만" if linking else "둘 다 없음")
            segments.append((last, when, state, compiling + linking))
            last = when
        running[kind] += change
    return segments


def summarize_wall(segments, cpu):
    states, jobs = collections.Counter(), collections.Counter()
    load = collections.defaultdict(list)
    starts = [segment[0] for segment in segments]
    for start, stop, state, count in segments:
        states[state] += stop - start
        jobs[min(count, 5)] += stop - start
    for when, percent, _, _ in cpu:
        # A sample describes the second before it, so look up the middle of that second.
        index = bisect.bisect_right(starts, when - 0.5) - 1
        if index >= 0 and when - 0.5 < segments[index][1]:
            load[segments[index][2]].append(percent)
    everything = [value for values in load.values() for value in values]
    return {"states": {state: [round(seconds, 1), round(statistics.mean(load[state])) if load[state] else None]
                       for state, seconds in states.most_common()},
            "jobs": {("5+" if count == 5 else str(count)): round(jobs[count], 1) for count in sorted(jobs)},
            "cpu": round(statistics.mean(everything)) if everything else None,
            "read_mb_s": round(statistics.mean(sample[2] for sample in cpu) / 2**20) if cpu else None,
            "free_mb": round(min(sample[3] for sample in cpu)) if cpu else None}


def clock_hertz():
    import winreg
    with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0") as key:
        return winreg.QueryValueEx(key, "~MHz")[0] * 1e6


def totals(processes, hertz):
    spans = [process["end"] - process["start"] for process in processes]
    return {"n": len(spans), "sum": round(sum(spans), 1), "max": round(max(spans, default=0), 1),
            "median": round(statistics.median(spans), 2) if spans else 0,
            "cpu": round(sum(process["cycles"] for process in processes) / hertz, 1),
            "read_gb": round(sum(process["read_kb"] for process in processes) / 1048576, 1)}


def seconds_total(values):
    names = [name for name, _ in values]
    spans = [span for _, span in values]
    return {"n": len(spans), "sum": round(sum(spans), 1), "max": round(max(spans, default=0), 1),
            "name": names[spans.index(max(spans))] if spans else ""}


def read_sccache_log(path):
    pattern = re.compile(r"\[([^\]\s]+)\]: (generate_hash_key took|Compiled in) ([\d.]+) s")
    found = {"generate_hash_key took": [], "Compiled in": []}
    if path.exists():
        with open(path, encoding="utf-8", errors="replace") as stream:
            for match in map(pattern.search, stream):
                if match:
                    found[match[2]].append((match[1], float(match[3])))
    return seconds_total(found["generate_hash_key took"]), seconds_total(found["Compiled in"])


def ninja_lines(build_dir):
    path = build_dir / ".ninja_log"
    if not path.exists():
        return []
    return [line for line in path.read_text(encoding="utf-8", errors="replace").splitlines() if line.count("\t") == 4]


def read_ninja_log(lines):
    edges = {}
    for line in lines:
        start, end, _, output, command = line.split("\t")
        edges.setdefault((start, end, command), output)
    groups = collections.defaultdict(list)
    for (start, end, _), output in edges.items():
        kind = {".obj": "obj", ".exe": "exe", ".dll": "exe", ".lib": "lib"}.get(Path(output).suffix.lower(), "other")
        groups[kind].append((Path(output).name, (int(end) - int(start)) / 1000))
    return {kind: seconds_total(values) for kind, values in groups.items()}


# ---- compiler caches -----------------------------------------------------------------------

def stop_server():
    if shutil.which("sccache"):
        quiet(["sccache", "--stop-server"])


def start_server(log, program="sccache", extra=None):
    # Only the server gets the log settings. A client that logs would write into the build output.
    environment = {**os.environ, "SCCACHE_LOG": "sccache=debug", "SCCACHE_LOG_MILLIS": "1",
                   "SCCACHE_ERROR_LOG": str(log), "SCCACHE_IDLE_TIMEOUT": "0", **(extra or {})}
    for _ in range(5):  # The port of a server that has just stopped can still be taken.
        if quiet([str(program), "--start-server"], env=environment) == 0:
            return
        time.sleep(2)
    raise SystemExit("the sccache server did not start; see helpers.log")


def cache_stats(tool):
    if tool == "ccache":
        values = dict(line.split("\t")[:2] for line in capture(["ccache", "--print-stats"]).splitlines() if "\t" in line)
        direct, preprocessed = int(values.get("direct_cache_hit", 0)), int(values.get("preprocessed_cache_hit", 0))
        return {"hits": direct + preprocessed, "misses": int(values.get("cache_miss", 0)), "direct": direct, "raw": values}
    text = capture(["sccache", "--show-stats", "--stats-format", "json"])
    try:
        stats = json.loads(text)["stats"]
        return {"hits": sum(stats["cache_hits"]["counts"].values()),
                "misses": sum(stats["cache_misses"]["counts"].values()), "direct": None, "raw": stats}
    except (ValueError, KeyError, AttributeError) as error:
        return {"hits": None, "misses": None, "direct": None, "raw": f"{error}: {text[:300]}"}


# ---- one measured build --------------------------------------------------------------------

def run_logged(command, log, environment):
    begin = time.time()
    process = subprocess.Popen([str(part) for part in command], env=environment, cwd=WORKSPACE,
                               stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    lines = []

    def pump():
        with open(log, "w", encoding="utf-8", newline="\n") as stream:
            for raw in iter(process.stdout.readline, b""):
                now, text = time.time(), raw.decode("utf-8", "replace").rstrip("\r\n")
                lines.append((now, text))
                stream.write(f"{iso(now)} {text}\n")

    reader = threading.Thread(target=pump, daemon=True)
    reader.start()
    code = process.wait()
    end = time.time()
    reader.join(15)  # MSBuild nodes and the sccache server may outlive the build and hold the pipe.
    return code, begin, end, list(lines)


def measured(name, command, tool, build_dir, probe=True, extra=None):
    folder = OUT / f"{len(rows()) + 1:02d}-{tool}"
    folder.mkdir(parents=True, exist_ok=True)
    environment = {**os.environ, "ZLINK_PROBE_LAUNCHER": "" if tool == "msbuild" else tool,
                   "ZLINK_PROBE_BINLOG": str(folder / "msbuild.binlog"), **(extra or {})}
    known = collections.Counter(ninja_lines(build_dir))
    server_log = folder / "sccache-server.log"
    row = {"name": name, "tool": tool}
    if tool == "ccache":
        quiet(["ccache", "--zero-stats"])
    if probe:
        watch = Probe(folder)
        with watch:
            if tool != "ccache":
                stop_server()
                server_log.unlink(missing_ok=True)
                start_server(server_log)
            code, begin, end, lines = run_logged(command, folder / "build.log", environment)
            row["stats"] = cache_stats(tool)
    else:
        code, begin, end, lines = run_logged(command, folder / "build.log", environment)
        row["stats"] = cache_stats(tool)
    configured = next((when for when, text in lines if "Build files have been written to" in text), begin)
    row.update(code=code, wall=round(end - begin, 1), configure=round(configured - begin, 1), build=round(end - configured, 1),
               free_gb=round(shutil.disk_usage(TEMP).free / 2**30, 1))
    save(row)  # The wall clock survives even if the analysis below fails.
    if code:
        errors = [text for _, text in lines if re.search(r"error (C|LNK|MSB)\d+|fatal error|^FAILED:|CMake Error", text)]
        print("\n".join(errors[:20] or [text for _, text in lines[-20:]]))
    if tool != "msbuild":
        fresh = list((collections.Counter(ninja_lines(build_dir)) - known).elements())
        (folder / "ninja-log.txt").write_text("\n".join(fresh), encoding="utf-8")
        row["ninja"] = read_ninja_log(fresh)
    if probe:
        processes, cpu = watch.read()
        inside = [process for process in processes if process["end"] > configured and process["start"] < end]
        groups, hertz = classify(inside, tool), clock_hertz()
        row["groups"] = {kind: totals(members, hertz) for kind, members in groups.items()}
        row.update(summarize_wall(sweep(groups, configured, end), cpu))
        if tool == "ccache":
            row["preprocess"] = row["groups"].get("preprocess", {})
            row["compile"] = row["groups"].get("compile", {})
        else:
            row["preprocess"], row["compile"] = read_sccache_log(server_log)
        if tool == "msbuild":
            row["slow_links"] = name_links(groups["link"], build_dir)
            row["tasks"] = performance_summary(lines)
            save_compile_lines(folder)
    save(row)
    emit(stage_report(row))
    return row


def name_links(links, build_dir):
    """MSBuild passes the linker a response file, so match each linker exit with the .exe it had just written."""
    written = sorted((path.stat().st_mtime, path.name) for path in build_dir.rglob("*.exe"))
    named = []
    for link in links:
        near = min(written, key=lambda item: abs(item[0] - link["end"]), default=None)
        name = near[1] if near and abs(near[0] - link["end"]) < 1 else "?"
        named.append((name, round(link["end"] - link["start"], 1)))
    return sorted(named, key=lambda item: -item[1])[:5]


def save_compile_lines(folder):
    """Writes the compiler arguments MSBuild used, to compare with compile_commands.json. Best effort."""
    text = folder / "msbuild-detailed.txt"
    if not shutil.which("msbuild"):
        return
    quiet(["msbuild", str(folder / "msbuild.binlog"), "-noconlog", f"-flp:logfile={text};verbosity=detailed;encoding=UTF-8"])
    if text.exists():
        with open(text, encoding="utf-8-sig", errors="replace") as source, \
                open(folder / "compile-lines.txt", "w", encoding="utf-8") as target:
            target.writelines(line for line in source if re.search(r"(sccache-cl\.cmd|cl\.exe).* /c ", line, re.I))
        text.unlink()


def performance_summary(lines):
    result, section = {}, None
    for _, text in lines:
        heading = re.match(r"\s*(Target|Task) Performance Summary:", text)
        row = re.match(r"\s*(\d+) ms\s+(\S+)\s+(\d+) calls?", text)
        if heading:
            section = heading[1]
            result[section] = []
        elif section and row:
            result[section].append((row[2], round(int(row[1]) / 1000, 1), int(row[3])))
        elif section and text.strip():
            section = None
    return {name: sorted(rows, key=lambda item: -item[1])[:12] for name, rows in result.items()}


# ---- reports -------------------------------------------------------------------------------

HEADER = ("| 단계 | 끝 | 벽시계 초 (구성 + 빌드) | 컴파일 요청 | 맞힘 (전처리 없이) | 놓침 | 전처리 합 / 최장 | "
          "컴파일 합 / 최장 | 링크 수: 합 / 최장 | lib 합 / 최장 | DLL 복사 합 / 최장 | 그 밖 합 | CPU % |\n"
          "|---|---|---|---|---|---|---|---|---|---|---|---|---|")


def pair(values):
    return f"{values['sum']} / {values['max']}" if values and values.get("n") else "-"


def table_row(row):
    if "wall" not in row:
        return f"| {row['name']} | {row.get('note', '')} |" + " |" * 11
    groups, stats = row.get("groups", {}), row.get("stats", {})
    link = groups.get("link", {})
    direct = "" if stats.get("direct") is None else f" ({stats['direct']})"
    requests = groups.get("request", {}).get("n")
    if requests is None and stats.get("hits") is not None:
        requests = stats["hits"] + stats["misses"]
    return (f"| {row['name']} | {'성공' if row['code'] == 0 else 'exit ' + str(row['code'])} | "
            f"**{row['wall']}** ({row['configure']} + {row['build']}) | {requests} | {stats.get('hits')}{direct} | "
            f"{stats.get('misses')} | {pair(row.get('preprocess'))} | {pair(row.get('compile'))} | "
            f"{link.get('n', '-')}: {pair(link)} | {pair(groups.get('lib'))} | {pair(groups.get('applocal'))} | "
            f"{groups.get('other', {}).get('sum', '-')} | {row.get('cpu', '-')} |")


def stage_report(row):
    text = [f"### {row['name']}", "", HEADER, table_row(row), ""]
    # "링크만" and "둘 다" count linking, archiving and the DLL copy that follows a link.
    if row.get("states"):
        text.append("벽시계에서 돌던 것 (구성 뒤): " + ", ".join(
            f"{state} {seconds}초(CPU {load}%)" for state, (seconds, load) in row["states"].items()))
        text.append("")
        text.append("한꺼번에 돌던 일의 수별 초: " + ", ".join(f"{count}개 {seconds}" for count, seconds in row["jobs"].items()))
        text += ["", f"디스크 읽기 평균 {row['read_mb_s']} MB/s, 가장 적게 남은 메모리 {row['free_mb']} MB, 남은 디스크 {row['free_gb']} GB"]
        text += ["", "| 묶음 | 수 | 합 초 | 가운데 | 최장 | CPU 초(어림) | 읽은 GB |", "|---|---|---|---|---|---|---|"]
        text += [f"| {kind} | {v['n']} | {v['sum']} | {v['median']} | {v['max']} | {v['cpu']} | {v['read_gb']} |"
                 for kind, v in row["groups"].items()]
        text.append("")
    if row.get("ninja"):
        text.append("Ninja 기록: " + ", ".join(
            f"{kind} {v['n']}개 합 {v['sum']}초 최장 {v['max']}초({v['name']})" for kind, v in row["ninja"].items()))
    if row.get("slow_links"):
        text.append("오래 걸린 링크: " + ", ".join(f"{name} {span}초" for name, span in row["slow_links"]))
    for kind, rows in (row.get("tasks") or {}).items():
        text += ["", f"MSBuild {kind} 합계(겹친 시간 포함): " + ", ".join(f"{n} {s}초/{c}회" for n, s, c in rows)]
    if row.get("note"):
        text += ["", row["note"]]
    return "\n".join(text) + "\n"


def rows():
    path = OUT / "rows.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else []


def save(row):
    OUT.mkdir(parents=True, exist_ok=True)
    everything = [old for old in rows() if old["name"] != row["name"]] + [row]
    (OUT / "rows.json").write_text(json.dumps(everything, ensure_ascii=False, indent=1), encoding="utf-8")


def count_results(build_dir, name):
    listing = capture(["ctest", "--test-dir", str(build_dir), "-C", "Release", "-N"])
    chosen = capture(["ctest", "--test-dir", str(build_dir), "-C", "Release", "-N", "-L", "^(unit|contract)$"])
    executables = [path for path in build_dir.rglob("*.exe") if "CMakeFiles" not in path.parts]
    (OUT / f"{name}-tests.txt").write_text("\n".join(sorted(re.findall(r"Test +#\d+: (\S+)", listing))), encoding="utf-8")
    (OUT / f"{name}-executables.txt").write_text("\n".join(sorted(path.name for path in executables)), encoding="utf-8")
    number = [re.search(r"Total Tests:\s*(\d+)", text) for text in (listing, chosen)]
    library = next(iter(build_dir.rglob("zlink_framework.lib")), None)
    emit(f"만든 것 ({name}): ctest 시험 {number[0] and number[0][1]}개, 그 가운데 unit·contract {number[1] and number[1][1]}개, "
         f"실행 파일 {len(executables)}개({sum(path.stat().st_size for path in executables) / 2**30:.2f} GB), "
         f"zlink_framework.lib {library.stat().st_size / 2**30 if library else 0:.2f} GB\n")


# ---- steps ---------------------------------------------------------------------------------

def remove_tree(path):
    for _ in range(5):
        if not path.exists():
            return
        subprocess.run(["cmd", "/c", "rd", "/s", "/q", str(path)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(2)
    if path.exists():
        raise SystemExit(f"could not delete {path.name}")


def fresh_processes():
    """MSBuild nodes and the cache server of the step before would make the next build start warm."""
    if os.environ.get("GITHUB_ACTIONS") == "true":
        quiet(["taskkill", "/F", "/IM", "MSBuild.exe"])
    stop_server()


def ninja_build(build_dir, parallel=PARALLEL, targets=()):
    chosen = ["--target", *targets] if targets else []
    return ["cmake", "--build", build_dir, "--config", "Release", "--parallel", parallel, *chosen, "--", "-k", "0"]


def step_stage(options):
    build_dir = TEMP / options.dir
    elapsed = (time.time() - float(os.environ.get("ZLINK_PROBE_JOB_START", time.time()))) / 60
    if elapsed + options.need > JOB_LIMIT_MINUTES:
        row = {"name": options.name, "note": f"건너뜀: {elapsed:.0f}분이 지나 {options.need}분이 남지 않았다"}
        save(row)
        emit(row["name"] + " - " + row["note"])
        return 0
    if options.tool == "msbuild":
        fresh_processes()
    else:
        set_sources(options.edit, options.number)
    if options.keep:
        command = ninja_build(build_dir)
    else:
        remove_tree(build_dir)
        kind = ("msbuild" if options.probe else "as-is") if options.tool == "msbuild" else "ninja"
        command = build_command(kind, build_dir)
    time.sleep(3)  # The caches do not trust a source that is as new as the compile itself.
    row = measured(options.name, command, options.tool, build_dir, probe=options.probe)
    if (build_dir / "compile_commands.json").exists():
        shutil.copyfile(build_dir / "compile_commands.json", OUT / "compile_commands.json")
    if options.edit == "header":
        emit(f"고친 헤더를 읽는 소스: {header_readers(build_dir)}개\n")
    if options.count:
        count_results(build_dir, options.tool)
    return row["code"]


def header_readers(build_dir):
    wanted = str(EDITS["header"][0].relative_to(CPP)).replace("\\", "/").lower()
    readers, current = set(), None
    for line in capture(["ninja", "-C", str(build_dir), "-t", "deps"]).splitlines():
        if line[:1].strip():
            current = line.split(": #deps")[0]
        elif line.strip().replace("\\", "/").lower().endswith(wanted):
            readers.add(current)
    return len(readers)


def step_relink(options):
    """Links the same programs alone and side by side: does a link wait for the CPU, or for another link?"""
    build_dir, code = TEMP / options.dir, 0
    for name, targets, parallel in (("링크 1개만", RELINK[:1], "1"), ("같은 링크 1개 다시", RELINK[:1], "1"),
                                    ("링크 4개를 차례로", RELINK, "1"), ("링크 4개를 한꺼번에", RELINK, "4")):
        for target in targets:
            (build_dir / f"{target}.exe").unlink(missing_ok=True)
        code |= measured(name, ninja_build(build_dir, parallel, targets), options.tool, build_dir)["code"]
    return code


def step_fetch(options):
    for name in options.names:
        url, digest = DOWNLOADS[name]
        folder = TOOLS / name
        folder.mkdir(parents=True, exist_ok=True)
        archive = TOOLS / f"{name}.zip"
        urllib.request.urlretrieve(url, archive)
        actual = hashlib.sha256(archive.read_bytes()).hexdigest()
        if actual != digest:
            raise SystemExit(f"{name}: sha256 {actual} is not {digest}")
        with zipfile.ZipFile(archive) as content:
            content.extractall(folder)
        program = find_tool(name)
        print(capture([str(program), "--version"]).splitlines()[0])
        if name == "ccache":  # sccache 0.22.0 must not shadow the pinned 0.19.0.
            with open(os.environ["GITHUB_PATH"], "a", encoding="utf-8") as stream:
                stream.write(f"{program.parent}\n")
    return 0


def find_tool(name):
    return next((TOOLS / name).rglob("ccache.exe" if name == "ccache" else "sccache.exe"))


def step_selftest(options):
    """Runs every probe on a two-file project first: a broken probe must fail here, not after a 100-minute build."""
    for kind in EDITS:
        edited(kind, 1)
    for kind in ("msbuild", "ninja"):
        build_script_text(kind)
    toy, build_dir = TEMP / "toy", TEMP / "toy-build"
    toy.mkdir(exist_ok=True)
    (toy / "CMakeLists.txt").write_text("cmake_minimum_required(VERSION 3.20)\nproject(toy CXX)\nadd_library(part STATIC part.cpp)\n"
                                        "add_executable(toy main.cpp)\ntarget_link_libraries(toy PRIVATE part)\n")
    (toy / "part.cpp").write_text("#include <vector>\nint part () { return (int) std::vector<int> (3).size (); }\n")
    (toy / "main.cpp").write_text("#include <string>\nint part ();\nint main () { return part () - 3; }\n")
    generator = ["-G", "Visual Studio 17 2022", "-A", "x64"]
    if options.tool != "msbuild":
        generator = ["-G", "Ninja", "-DCMAKE_BUILD_TYPE=Release", "-DCMAKE_CXX_COMPILER=cl",
                     f"-DCMAKE_CXX_COMPILER_LAUNCHER={options.tool}"]
    for turn in (1, 2):
        remove_tree(build_dir)
        if quiet(["cmake", "-S", str(toy), "-B", str(build_dir), *generator]):
            raise SystemExit("the toy project did not configure; see helpers.log")
        command = ["cmake", "--build", build_dir, "--config", "Release", "--parallel", PARALLEL]
        row = measured(f"연습 {turn}", command, options.tool, build_dir)
    problems = [text for text, good in {
        "exit code": row["code"] == 0,
        "compile requests": row["groups"].get("request", {}).get("n") == 2,
        "links": row["groups"].get("link", {}).get("n", 0) >= 1,
        "lib": row["groups"].get("lib", {}).get("n", 0) >= 1,
        "cache hits": row["stats"]["hits"] == 2,
        "preprocessing": options.tool == "ccache" or row["preprocess"]["n"] == 2,
        "direct mode": options.tool != "ccache" or row["stats"]["direct"] == 2,
        "linker CPU time": row["groups"].get("link", {}).get("cpu", 0) > 0,
        "ninja log": options.tool == "msbuild" or row["ninja"].get("obj", {}).get("n") == 2,
    }.items() if not good]
    print(json.dumps(row, ensure_ascii=False, indent=1))
    if row.get("cpu") is None:
        print("no CPU sample: the toy build may be shorter than the one-second interval")
        print("\n".join((OUT / f"02-{options.tool}" / "cpu.csv").read_text(errors="replace").splitlines()[:6]))
    (OUT / "rows.json").unlink()
    for turn in (1, 2):
        shutil.rmtree(OUT / f"{turn:02d}-{options.tool}")
    fresh_processes()
    remove_tree(build_dir)
    if problems:
        raise SystemExit("probes that do not work: " + ", ".join(problems))
    return 0


# ---- single files --------------------------------------------------------------------------

def median_seconds(command, folder, environment=None, times=3, check=True):
    spans = []
    for _ in range(times):
        begin = time.perf_counter()
        code = subprocess.run(command, cwd=folder, env=environment, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL).returncode
        spans.append(time.perf_counter() - begin)
        if check and code:
            raise SystemExit(f"exit {code}: {' '.join(map(str, command))}")
    return statistics.median(spans)


def step_files(options):
    build_dir, work = TEMP / "files-build", TEMP / "files-work"
    remove_tree(build_dir)
    work.mkdir(exist_ok=True)
    fresh_processes()
    configure = {**os.environ, "ZLINK_PROBE_LAUNCHER": "", "ZLINK_PROBE_CONFIGURE_ONLY": "1"}
    if quiet(build_command("ninja", build_dir), env=configure):
        raise SystemExit("configure failed; see helpers.log")
    if quiet(["cmake", "--build", str(build_dir), "--parallel", PARALLEL, "--target", "zlink_framework_service_wire_proto",
              "zlink_framework_channel_header_proto", "zlink_framework_bingo_proto"]):
        raise SystemExit("the generated headers did not build; see helpers.log")
    cl = shutil.which("cl")
    sources = {}
    for entry in json.loads((build_dir / "compile_commands.json").read_text(encoding="utf-8")):
        path = Path(entry["file"])
        if path.suffix == ".cpp" and CPP in path.parents:
            sources.setdefault(path, entry)
    ordered = sorted(sources, key=lambda path: (path.stat().st_size, str(path)))
    chosen = []
    for step in range(options.files):
        # Evenly spaced by source size. A file whose generated headers are missing gives way to the next one.
        for path in ordered[step * (len(ordered) - 1) // (options.files - 1):]:
            if path in [item["path"] for item in chosen]:
                continue
            entry = sources[path]
            arguments = re.sub(r'^("[^"]*"|\S+)\s+', "", entry["command"])
            plain = re.sub(r'(^|\s)([/-]Fo\S+|[/-]Fd\S+|[/-]c|[/-]FS|[/-]showIncludes)(?=\s|$)', " ", arguments)
            compile_file, print_file = work / f"{len(chosen)}.rsp", work / f"{len(chosen)}-ep.rsp"
            compile_file.write_text(arguments, encoding="utf-8")
            print_file.write_text("/EP " + plain, encoding="utf-8")
            done = subprocess.run([cl, f"@{print_file}"], cwd=entry["directory"], stdin=subprocess.DEVNULL, capture_output=True)
            if done.returncode == 0:
                for output in re.findall(r"[/-]F[od](\S+)", arguments):  # Ninja makes these folders only when it builds.
                    (Path(entry["directory"]) / output).parent.mkdir(parents=True, exist_ok=True)
                chosen.append({"path": path, "folder": entry["directory"], "compile": f"@{compile_file}", "print": f"@{print_file}",
                               "source_kb": path.stat().st_size / 1024, "text_mb": len(done.stdout) / 2**20})
                break
    empty = work / "empty.cpp"
    empty.write_text("")
    hook = WORKSPACE / ".github/actions/msvc-sccache/sccache-cl.cmd"
    emit("### 띄우기만 하는 시간 (초, 10번의 가운데)\n")
    for name, command in (("cl (인자 없음)", [cl, "/nologo"]), ("cl로 빈 파일 전처리", [cl, "/nologo", "/EP", str(empty)]),
                          ("cmd /c exit", ["cmd", "/c", "exit"]), ("sccache --version", ["sccache", "--version"]),
                          ("ccache --version", ["ccache", "--version"])):
        emit(f"- {name}: {median_seconds(command, work, times=10, check=False):.3f}")
    old, new, ccache = shutil.which("sccache"), str(find_tool("sccache022")), str(find_tool("ccache"))
    variants = {"sccache 0.19": (old, {}, "4231"), "sccache 0.22": (new, {"SCCACHE_DIRECT": "true"}, "4232"),
                "sccache 0.22 direct 끔": (new, {"SCCACHE_DIRECT": "false"}, "4233"), "ccache 4.14": (ccache, None, "")}
    launches = {}
    for name, (program, settings, port) in variants.items():
        folder = work / re.sub(r"\W+", "-", name)
        environment = {**os.environ, "CCACHE_DIR": str(folder)}
        if settings is not None:
            environment.update(settings, SCCACHE_DIR=str(folder), SCCACHE_SERVER_PORT=port)
            start_server(OUT / f"files-{folder.name}.log", program, environment)
        for item in chosen:
            item[name + " 놓침"] = median_seconds([program, cl, item["compile"]], item["folder"], environment, 1)
        trace = OUT / f"files-{folder.name}"
        trace.mkdir(exist_ok=True)
        with Probe(trace) as watch:
            for item in chosen:
                item[name] = median_seconds([program, cl, item["compile"]], item["folder"], environment)
        launches[name] = sum(process["name"] == "cl.exe" for process in watch.read()[0])
        if name == "sccache 0.19":
            for item in chosen:
                item["cmd 거침"] = median_seconds(["cmd", "/c", str(hook), item["compile"]], item["folder"],
                                                {**environment, "ZLINK_SCCACHE_CL": cl})
        if settings is not None:
            quiet([program, "--stop-server"], env=environment)
    for item in chosen:
        item["전처리"] = median_seconds([cl, item["print"]], item["folder"])
    columns = ["sccache 0.19 놓침", "전처리", "sccache 0.19", "cmd 거침", "sccache 0.22 direct 끔", "sccache 0.22", "ccache 4.14"]
    emit(f"\n### 파일 {len(chosen)}개, 하나씩 (초, 3번의 가운데. '놓침'은 1번)\n\n"
         "전처리는 `cl /EP`. 나머지는 캐시를 맞혔을 때이고, 'cmd 거침'은 sccache 0.19를 `sccache-cl.cmd`로 부른 것\n")
    emit("| 소스 | 소스 KB | 전처리 뒤 MB | " + " | ".join(columns) + " |\n" + "|---" * (len(columns) + 3) + "|")
    for item in chosen:
        emit(f"| {item['path'].name} | {item['source_kb']:.0f} | {item['text_mb']:.1f} | "
             + " | ".join(f"{item[column]:.2f}" for column in columns) + " |")
    emit("| **합** | | | " + " | ".join(f"{sum(item[column] for item in chosen):.1f}" for column in columns) + " |\n")
    emit(f"캐시를 맞히는 동안 뜬 cl.exe 수 (파일 {len(chosen)}개 x 3번 = {len(chosen) * 3}번 부름): "
         + ", ".join(f"{name} {count}개" for name, count in launches.items()) + "\n")
    remove_tree(build_dir)
    return 0


def step_summary(_):
    emit("## 모은 표\n\n" + HEADER + "\n" + "\n".join(table_row(row) for row in rows()))
    return 0


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser()
    steps = parser.add_subparsers(dest="step", required=True)
    stage = steps.add_parser("stage")
    stage.add_argument("name")
    stage.add_argument("--tool", choices=("msbuild", "sccache", "ccache"), required=True)
    stage.add_argument("--dir", default="zb")
    stage.add_argument("--edit", choices=tuple(EDITS))
    stage.add_argument("--number", type=int, default=0)
    stage.add_argument("--keep", action="store_true", help="keep the build folder and only run the build")
    stage.add_argument("--no-probe", dest="probe", action="store_false")
    stage.add_argument("--count", action="store_true")
    stage.add_argument("--need", type=int, default=0, help="minutes this stage may take")
    relink = steps.add_parser("relink")
    selftest = steps.add_parser("selftest")
    for step in (relink, selftest):
        step.add_argument("--tool", choices=("msbuild", "sccache", "ccache"), required=True)
        step.add_argument("--dir", default="zb")
    steps.add_parser("fetch").add_argument("names", nargs="+", choices=tuple(DOWNLOADS))
    steps.add_parser("files").add_argument("--files", type=int, default=20)
    steps.add_parser("summary")
    options = parser.parse_args()
    return globals()[f"step_{options.step}"](options)


if __name__ == "__main__":
    sys.exit(main())
