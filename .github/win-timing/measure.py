"""Times rebuilding Framework C++ on Windows in a folder that is already built. Temporary branch only.

  selftest <job>   runs every probe and check below on a small project first
  run <job>        builds once, then edits and rebuilds in the same folder
  report [files]   prints the tables from rows.json files

An edit is never undone: the next edit changes the number in the same line again, so there is no
rebuild that puts a source back and no such rebuild can leak into the next measurement. The number
is the current time, so no compiler cache can hold the result of a build after an edit.
"""
import collections
import csv
import datetime
import json
import os
import re
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORKSPACE = HERE.parent.parent
CPP = WORKSPACE / "framework/languages/cpp"
TEMP = Path(os.environ.get("RUNNER_TEMP", "."))
OUT = TEMP / "win-incremental"
PARALLEL = os.environ.get("BUILD_PARALLEL", "4")
TRACE = "zlinkincremental"
TURNS = 3
PASS_SECONDS = 60
LAST_MINUTE = 330  # The job stops at 350, and the upload needs a few minutes.

PROGRAM = "zlink_cpp_framework_tests"
SMALL = ("none", "test", "product")
# A phase is (what is built, the edits measured with it). The single test program comes first, so
# its times are saved even when the default build does not finish.
JOBS = {
    "A": ("msbuild-sccache", [("one", SMALL), ("all", SMALL + ("header",))]),
    "B": ("msbuild", [("one", SMALL), ("all", SMALL)]),
    "B-header": ("msbuild", [("all", ("header",))]),
    "C": ("ninja", [("one", SMALL), ("all", SMALL + ("header",))]),
}
TOOL_NAMES = {"msbuild-sccache": "MSBuild + sccache", "msbuild": "MSBuild만", "ninja": "Ninja + sccache"}
CASE_NAMES = {"none": "고친 것 없음", "test": "시험 .cpp 하나", "product": "제품 .cpp 하나", "header": "널리 쓰는 헤더 하나",
              "product-plain": "제품 .cpp 하나 (재는 장치 없이)"}
TARGET_NAMES = {"one": "시험 하나만", "all": "전체", "library": "제품 lib만"}


class Project:
    """What is built and edited. The selftest swaps in a small project and runs the same code."""
    program, listing = PROGRAM, ["test_cpp_framework_fanout_subscription", "--gtest_list_tests"]
    # source, the place to insert one line, that line
    edits = {
        "product": (CPP / "framework/src/runtime/timers/timer_runtime.cpp",
                    rb"bool timer_t::is_disposed \(\) const noexcept\r?\n\{\r?\n",
                    b"    static volatile int zlink_build_time_edit = 0; (void) zlink_build_time_edit;"),
        "test": (CPP / "tests/Zlink.Framework.UnitTests/test_cpp_framework_fanout_subscription.cpp",
                 rb"\nnamespace\r?\n\{\r?\n",
                 b"[[maybe_unused]] volatile int zlink_build_time_edit = 0;"),
        "header": (CPP / "framework/include/zlink/framework/contracts/configuration/app.hpp",
                   rb"\nnamespace zlink::framework\r?\n\{\r?\n",
                   b"inline constexpr int zlink_build_time_edit = 0;"),
    }

    def command(self, tool, build_dir, target):
        script = CPP / "build-windows.ps1"
        if tool == "ninja":
            script = CPP / "build-windows-ninja.generated.ps1"
            script.write_text(ninja_script_text(), encoding="utf-8")
        chosen = {"all": [], "one": ["-Target", self.program], "library": ["-Target", "zlink_framework"]}[target]
        return ["pwsh", "-NoProfile", "-File", script, "-BuildDir", build_dir,
                "-LocalPackageRoot", os.environ["ZLINK_LOCAL_PACKAGE_ROOT"],
                "-CorePackagePrefix", os.environ["ZLINK_CORE_PACKAGE_PREFIX"],
                "-VcpkgInstalledDir", os.environ["VCPKG_INSTALLED_DIR"],
                "-Configuration", "Release", "-Parallel", PARALLEL, "-IncludeTests", *chosen]


class ToyProject(Project):
    program, listing = "toy", []

    def __init__(self):
        self.root = TEMP / "toy"
        self.root.mkdir(exist_ok=True)
        for name, text in {
            "CMakeLists.txt": "cmake_minimum_required(VERSION 3.20)\nproject(toy CXX)\nset(CMAKE_CXX_STANDARD 20)\nadd_library(part STATIC part.cpp)\n"
                              "add_executable(toy main.cpp)\ntarget_link_libraries(toy PRIVATE part)\n",
            "part.hpp": "#pragma once\nint part ();\n",
            "part.cpp": "#include \"part.hpp\"\n#include <regex>\nint part ()\n{\n    return (int) std::regex (\"a\").flags ();\n}\n",
            "main.cpp": "#include \"part.hpp\"\n#include <iostream>\nint main ()\n{\n    std::cout << \"suite.\\n  case\" << part () << \"\\n\";\n}\n",
        }.items():
            (self.root / name).write_text(text, encoding="utf-8", newline="\n")
        self.edits = {"product": (self.root / "part.cpp", rb"int part \(\)\n\{\n", b"    static volatile int edit = 0; (void) edit;"),
                      "test": (self.root / "main.cpp", rb"int main \(\)\n\{\n", b"    static volatile int edit = 0; (void) edit;"),
                      "header": (self.root / "part.hpp", rb"#pragma once\n", b"inline constexpr int edit_of_header = 0;")}

    def command(self, tool, build_dir, target):
        generator = "-G 'Visual Studio 17 2022' -A x64"
        if tool == "ninja":
            generator = "-G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER_LAUNCHER=sccache"
        return ["pwsh", "-NoProfile", "-Command",
                f"cmake -S '{self.root}' -B '{build_dir}' {generator}; if ($LASTEXITCODE) {{ exit 1 }}; "
                f"cmake --build '{build_dir}' --config Release --parallel {PARALLEL}; exit $LASTEXITCODE"]


def replace_once(text, old, new):
    if text.count(old) != 1:
        raise SystemExit(f"build-windows.ps1: expected one match, found {text.count(old)}: {old}")
    return text.replace(old, new)


def ninja_script_text():
    """build-windows.ps1 with another generator. Every other argument stays the one it passes."""
    text = (CPP / "build-windows.ps1").read_text(encoding="utf-8-sig").replace("\r\n", "\n")
    # The compiler comes from CC and CXX: MinGW is also on the PATH of the runner.
    text = replace_once(text, '"-G", "Visual Studio 17 2022", "-A", "x64",',
                        '"-G", "Ninja", "-DCMAKE_BUILD_TYPE=$Configuration", "-DVCPKG_TARGET_TRIPLET=x64-windows",\n'
                        '    "-DCMAKE_C_COMPILER_LAUNCHER=sccache", "-DCMAKE_CXX_COMPILER_LAUNCHER=sccache",')
    text = replace_once(text, '"ALL_BUILD.vcxproj"', '"build.ninja"')
    text = replace_once(text, r'"\$_.vcxproj"', '"build ${_}: phony"')
    # -k 0 shows every target that Ninja cannot build at once. The build still fails.
    text = replace_once(text, '    ) + $Target\n', '    ) + $Target + @("--", "-k", "0")\n')
    return replace_once(text, '"--parallel", "$Parallel"\n', '"--parallel", "$Parallel", "--", "-k", "0"\n')


# ---- helpers ---------------------------------------------------------------------------------

def quiet(command, **options):
    """Runs a helper. Output goes to a file, never a pipe: the sccache server would keep a pipe open."""
    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / "helpers.log", "ab") as log:
        return subprocess.run([str(part) for part in command], stdin=subprocess.DEVNULL, stdout=log, stderr=log, **options).returncode


def capture(command):
    done = subprocess.run([str(part) for part in command], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    return done.returncode, done.stdout.decode("utf-8", "replace")


def start_cache_server():
    quiet(["sccache", "--stop-server"])
    for _ in range(5):  # The port of a server that has just stopped can still be taken.
        if quiet(["sccache", "--start-server"]) == 0:
            return
        time.sleep(2)
    raise SystemExit("the sccache server did not start; see helpers.log")


def cache_counts():
    code, text = capture(["sccache", "--show-stats", "--stats-format", "json"])
    if code:
        raise SystemExit(f"sccache statistics failed: {text[:300]}")
    stats = json.loads(text)["stats"]
    return {name: sum(stats[f"cache_{name}"]["counts"].values()) for name in ("hits", "misses")}


def load_rows(path):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else []


def save(row):
    rows = [old for old in load_rows(OUT / "rows.json") if old["id"] != row["id"]] + [row]
    (OUT / "rows.json").write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")


def apply_edit(source, anchor, line):
    """Puts the line in, or changes its number when an earlier edit already did."""
    old, number = source.read_bytes(), str(int(time.time())).encode()
    name = re.search(rb"(\w+) = 0;", line)[1]
    new, count = re.subn(rb"\b" + name + rb" = \d+;", name + b" = " + number + b";", old)
    if count == 0:
        place = re.search(anchor, old)
        if not place:
            raise SystemExit(f"no place to edit in {source.name}")
        newline = b"\r\n" if place[0].endswith(b"\r\n") else b"\n"
        new = old[:place.end()] + line.replace(b" = 0;", b" = " + number + b";") + newline + old[place.end():]
    elif count != 1:
        raise SystemExit(f"{count} places to edit in {source.name}")
    if new == old:
        raise SystemExit(f"the edit did not change {source.name}")
    source.write_bytes(new)


def outputs(build_dir):
    """Every object, static library and program with what changes when a tool writes it again."""
    found = {}
    for folder, _, names in os.walk(build_dir):
        if re.search(r"CMakeScratch|CMakeTmp|CompilerId", folder):
            continue
        for name in names:
            stem, suffix = os.path.splitext(name)
            if suffix in (".obj", ".exe") or (suffix == ".lib" and f"{stem}.exp" not in names):
                path = os.path.join(folder, name)
                state = os.stat(path)
                found[os.path.relpath(path, build_dir)] = (state.st_mtime_ns, state.st_size, state.st_ino)
    return found


# ---- process trace ---------------------------------------------------------------------------

class Trace:
    def __init__(self, folder):
        self.etl, self.csv = folder / "processes.etl", folder / "processes.csv"

    def __enter__(self):
        quiet(["logman", "stop", TRACE, "-ets"])
        if quiet(["logman", "start", TRACE, "-p", "Microsoft-Windows-Kernel-Process", "0x10", "0x5",
                  "-o", self.etl, "-bs", "1024", "-nb", "32", "128", "-ets"]):
            raise SystemExit("the process trace did not start; see helpers.log")
        return self

    def __exit__(self, *_):
        quiet(["logman", "stop", TRACE, "-ets"])

    def read(self):
        if quiet(["pwsh", "-NoProfile", "-File", HERE / "etl-to-csv.ps1", "-Etl", self.etl, "-Csv", self.csv]):
            raise SystemExit("the process trace could not be read; see helpers.log")
        self.etl.unlink()
        return read_processes(self.csv)


def read_processes(path):
    live, found = {}, []
    with open(path, encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            when, pid = datetime.datetime.fromisoformat(row["Time"]).timestamp(), int(row["ProcessID"], 0)
            if row["Id"] == "1":
                parent = live.get(int(row["ParentProcessID"], 0))
                process = {"name": re.split(r"[\\/]", row["ImageName"])[-1].lower(), "start": when, "end": None,
                           "above": parent["name"] if parent else "", "children": []}
                if parent:
                    parent["children"].append(process["name"])
                live[pid] = process
                found.append(process)
            elif pid in live:
                live.pop(pid)["end"] = when
    return [process for process in found if process["end"]]


def kind_of(process):
    """compile, lib or link; None for the rest. The parent is unknown for a child of a reused MSBuild
    node, and it is tracker.exe when MSBuild tracks files, so only the archiver is told by its parent."""
    name, above = process["name"], process["above"]
    if name in ("cl.exe", "sccache.exe") or (name == "cmd.exe" and "sccache.exe" in process["children"]):
        return "compile"
    if name == "lib.exe" or (name == "link.exe" and above in ("lib.exe", "ninja.exe", "cmd.exe")):
        return "lib"
    if name in ("link.exe", "lld-link.exe", "cvtres.exe", "mt.exe", "rc.exe"):
        return "link"
    return None


def split_time(processes, begin, end):
    """Splits begin..end. A moment with several kinds running is shared equally among those kinds,
    so the parts add up to the whole. "other" is the time when none of the three was running."""
    points = [(end, 0, None)]
    for process in processes:
        kind = kind_of(process)
        start, stop = max(process["start"], begin), min(process["end"], end)
        if kind and stop > start:
            points += [(start, 1, kind), (stop, -1, kind)]
    parts, running, last = collections.Counter(compile=0, lib=0, link=0, other=0), collections.Counter(), begin
    for when, change, kind in sorted(points, key=lambda point: point[:2]):
        active = [name for name, count in running.items() if count] or ["other"]
        for name in active:
            parts[name] += (when - last) / len(active)
        last = when
        if kind:
            running[kind] += change
    return {name: round(seconds, 3) for name, seconds in parts.items()}


def spans(processes, begin, end):
    """Per program: how many ran, their seconds added up, and the longest. These do overlap."""
    groups = collections.defaultdict(list)
    for process in processes:
        if process["end"] > begin and process["start"] < end:
            groups[process["name"]].append(process["end"] - process["start"])
    return {name: {"n": len(times), "sum": round(sum(times), 1), "max": round(max(times), 1)}
            for name, times in sorted(groups.items(), key=lambda item: -sum(item[1]))[:15]}


# ---- one build -------------------------------------------------------------------------------

def run_logged(command, log, environment):
    begin = time.time()
    process = subprocess.Popen([str(part) for part in command], env=environment, cwd=WORKSPACE,
                               stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    lines = []

    def pump():
        with open(log, "w", encoding="utf-8", newline="\n", buffering=1) as stream:
            for raw in iter(process.stdout.readline, b""):
                lines.append((time.time(), raw.decode("utf-8", "replace").rstrip("\r\n")))
                stream.write(f"{lines[-1][0] - begin:8.2f} {lines[-1][1]}\n")

    reader = threading.Thread(target=pump, daemon=True)
    reader.start()
    code = process.wait()
    end = time.time()
    reader.join(5)  # An MSBuild node outlives the build and can hold the pipe.
    return code, begin, end, list(lines)


class Runner:
    def __init__(self, job, project):
        self.job, (self.tool, self.phases), self.project = job, JOBS[job], project
        self.build_dir = TEMP / ("toy-build" if isinstance(project, ToyProject) else "framework-cpp-windows-build")
        self.cached = self.tool != "msbuild"
        if self.build_dir.exists():
            raise SystemExit(f"{self.build_dir.name} already exists: the first build must start empty")
        if self.cached:
            start_cache_server()

    def build(self, target, case, turn, edit=None, trace=True, extra=None):
        """case names the row; edit is the source to change first. Returns the row of a valid build."""
        row = {"id": f"{self.job}/{target}/{case}/{turn}", "job": self.job, "tool": self.tool, "target": target, "case": case, "turn": turn}
        folder = OUT / re.sub(r"\W+", "-", row["id"])
        folder.mkdir(parents=True, exist_ok=True)
        try:
            self.timed(row, folder, target, edit, trace, extra)
        except SystemExit as error:
            for name in ("total", "configure", "parts"):  # A build that does not count leaves no time behind.
                row.pop(name, None)
            row["note"] = f"무효: {error}"
            save(row)
            raise
        save(row)
        print(json.dumps({name: value for name, value in row.items() if name not in ("spans", "linked", "libs")}, ensure_ascii=False), flush=True)
        return row

    def timed(self, row, folder, target, edit, trace, extra):
        if edit:
            apply_edit(*self.project.edits[edit])
            time.sleep(3)  # sccache does not trust a source that is as new as the compile itself.
        before = outputs(self.build_dir)
        if self.cached:
            quiet(["sccache", "--zero-stats"])
        command = self.project.command(self.tool, self.build_dir, target)
        environment = {**os.environ, **({"CC": "cl", "CXX": "cl"} if self.tool == "ninja" else {}), **(extra or {})}
        watch = Trace(folder)
        if trace:
            with watch:
                code, begin, end, lines = run_logged(command, folder / "build.log", environment)
        else:
            code, begin, end, lines = run_logged(command, folder / "build.log", environment)
        if code:
            errors = [text for _, text in lines if re.search(r"error (C|LNK|MSB)\d+|fatal error|^FAILED:|CMake Error|ninja: error", text)]
            print("\n".join(errors[:60] + ["---"] + [text for _, text in lines[-25:]]), flush=True)
            raise SystemExit(f"빌드 실패 (exit {code})")
        configured = next((when for when, text in lines if "Build files have been written to" in text), None)
        if configured is None:
            raise SystemExit("구성이 끝난 때를 로그에서 찾지 못했다")
        after = outputs(self.build_dir)
        changed = collections.defaultdict(list)
        for name in sorted(after):
            if after[name] != before.get(name):
                changed[Path(name).suffix].append(name)
        (folder / "changed.json").write_text(json.dumps(changed, indent=1), encoding="utf-8")
        row.update(total=round(end - begin, 1), configure=round(configured - begin, 1), objects=len(changed[".obj"]),
                   libs=[Path(name).name for name in changed[".lib"]], linked=[Path(name).name for name in changed[".exe"]])
        if self.cached:
            row.update(cache_counts())
        # Without a cache every object that was written again was compiled.
        row["compiled"] = row["misses"] if self.cached else row["objects"]
        self.check(row, edit, changed[".obj"], list(after))
        if trace:
            processes = watch.read()
            row.update(parts=split_time(processes, configured, end), spans=spans(processes, configured, end))

    def check(self, row, edit, objects, everything):
        """A build after an edit counts only when the edit was compiled and the test program is new and runs."""
        if edit:
            source = self.project.edits[edit][0]
            rebuilt = [name for name in objects if source.suffix == ".hpp" or Path(name).name.split(".")[0] == source.stem]
            if not rebuilt or not row["compiled"]:
                raise SystemExit(f"{source.name}를 고쳤는데 컴파일하지 않았다 (.obj {len(rebuilt)}개, 컴파일 {row['compiled']}개)")
            if f"{self.project.program}.exe" not in row["linked"]:
                raise SystemExit(f"{self.project.program}.exe가 새로 만들어지지 않았다")
        if row["target"] == "library":
            return
        program = next((name for name in everything if Path(name).name == f"{self.project.program}.exe"), None)
        if not program:
            raise SystemExit(f"{self.project.program}.exe가 없다")
        code, text = capture([self.build_dir / program, *self.project.listing])
        row["listed"] = len(re.findall(r"^  \S", text, re.M))
        if code or not row["listed"]:
            print(text[-2000:], flush=True)
            raise SystemExit(f"{self.project.program}.exe가 시험을 늘어놓지 못했다 (exit {code})")


# ---- steps -----------------------------------------------------------------------------------

def step_run(job):
    runner = Runner(job, Project())
    started = float(os.environ.get("ZLINK_JOB_START", time.time()))
    skipped = 0
    if runner.tool == "msbuild":
        # Without the hook MSBuild compiles one file of a project at a time. Use every core for the
        # product library of the first build only. cl reads _CL_ itself, so MSBuild does not record it
        # and the measured builds are not affected.
        runner.build("library", "first", 1, trace=False, extra={"_CL_": f"/MP{PARALLEL}"})
    for target, cases in runner.phases:
        runner.build(target, "first", 1, trace=False)
        for case in cases:
            expected = 60 if case == "header" else 10
            for turn in range(1, TURNS + 1):
                elapsed = (time.time() - started) / 60
                if elapsed + expected > LAST_MINUTE:
                    skipped += 1
                    save({"id": f"{job}/{target}/{case}/{turn}", "job": job, "tool": runner.tool, "target": target, "case": case,
                          "turn": turn, "note": f"건너뜀: {elapsed:.0f}분이 지나 {expected:.0f}분이 남지 않았다"})
                    continue
                row = runner.build(target, case, turn, edit=None if case == "none" else case)
                expected = row["total"] / 60 * 1.2 + 1
            if (target, case) == ("one", "product"):
                runner.build(target, "product-plain", 1, edit="product", trace=False)  # What the trace costs.
    if skipped:
        raise SystemExit(f"시간이 모자라 {skipped}번을 재지 못했다")


def step_selftest(job):
    """Fails here, within minutes, when a probe or a check does not work."""
    global OUT  # Times of the small project must never reach the tables.
    OUT = OUT.with_name("win-incremental-selftest")
    project = Project()
    for source, anchor, line in project.edits.values():  # The real sources: is there a place to edit?
        original = source.read_bytes()
        apply_edit(source, anchor, line)
        source.write_bytes(original)
    ninja_script_text()
    runner = Runner(job, ToyProject())
    runner.build("all", "first", 1, trace=False)
    rows = {case: runner.build("all", case, 1, edit=None if case == "none" else case) for case in ("none", "test", "product", "header")}
    print(f"연습: 고친 것이 없을 때 다시 만든 .obj {rows['none']['objects']}개")
    product, problems = rows["product"], []
    if product["libs"] != ["part.lib"] or product["linked"] != ["toy.exe"]:
        problems.append(f"libs {product['libs']}, linked {product['linked']}")
    if min(product["parts"][name] for name in ("compile", "lib", "link")) <= 0:
        problems.append(f"parts {product['parts']}")
    if rows["header"]["compiled"] < 2:
        problems.append(f"the header edit compiled {rows['header']['compiled']}")
    runner.project.edits["product"] = (runner.project.root / "unused.cpp", rb"^", b"int unused = 0;")
    (runner.project.root / "unused.cpp").write_text("")
    try:  # A source that no target compiles stands for an edit that did not reach the build.
        runner.build("all", "must-be-rejected", 1, edit="product", trace=False)
        problems.append("a build that compiled nothing was accepted")
    except SystemExit as error:
        print(f"연습: 컴파일하지 않은 빌드를 물리쳤다 - {error}")
        if "컴파일하지 않았다" not in str(error):
            problems.append(f"rejected for another reason: {error}")
    if problems:
        raise SystemExit("probes that do not work: " + "; ".join(problems))


def middle(rows):
    """The run with the median total. Its parts add up, unlike a median of each part."""
    return sorted(rows, key=lambda row: row["total"])[(len(rows) - 1) // 2]


def report_text(rows):
    groups = collections.OrderedDict()
    for row in sorted(rows, key=lambda row: (row["job"], list(TARGET_NAMES).index(row["target"]))):
        groups.setdefault((row["tool"], row["target"], row["case"]), []).append(row)
    text = ["## 고친 뒤 같은 폴더에서 다시 빌드하는 시간 (초)", "",
            f"전체는 세 번의 가운데 값이고, 나눔은 그 가운데 한 번의 것이다. 구성 + 컴파일 + lib + 링크 + 그 밖 = 전체. "
            f"둘 이상이 겹쳐 돈 때는 돌던 갈래끼리 똑같이 나눴다. 판정은 '시험 하나만'에서 {PASS_SECONDS}초 안이다.", "",
            "| 방법 | 빌드 대상 | 고친 것 | 세 번 | **전체** | 구성 | 컴파일 | lib | 링크 | 그 밖 | 다시 만든 .obj | 그중 컴파일 | lib 수 | 링크한 실행 파일 | 판정 |",
            "|" + "---|" * 15]
    names, notes = [], []
    for (tool, target, case), members in groups.items():
        notes += [f"- {row['id']}: {row['note']}" for row in members if "note" in row]
        timed = [row for row in members if "total" in row]
        if not timed:
            continue
        if case == "first":
            notes.append(f"- 처음 빌드 {timed[0]['id']}: {timed[0]['total']}초, 컴파일 {timed[0]['compiled']}개")
            continue
        row, verdict = middle(timed), ""
        if case in ("test", "product") and len(timed) < TURNS:
            verdict = "세 번이 안 됨"
        elif case in ("test", "product"):
            verdict = ("통과" if row["total"] <= PASS_SECONDS else "**넘음**") if target == "one" else "(참고)"
        parts = row.get("parts") or dict.fromkeys(("compile", "lib", "link", "other"), "-")
        text.append("| " + " | ".join(map(str, (
            TOOL_NAMES[tool], TARGET_NAMES[target], CASE_NAMES[case], " / ".join(str(item["total"]) for item in timed),
            f"**{row['total']}**", row["configure"], parts["compile"], parts["lib"], parts["link"], parts["other"],
            row["objects"], row["compiled"], len(row["libs"]), len(row["linked"]), verdict))) + " |")
        names.append(f"- {TOOL_NAMES[tool]}, {TARGET_NAMES[target]}, {CASE_NAMES[case]}: {len(row['linked'])}개 {', '.join(row['linked'])}")
    text += ["", "<details><summary>링크한 실행 파일의 이름</summary>", "", *names, "", "</details>", "", "### 처음 빌드와 재지 못한 것", "", *notes, ""]
    return "\n".join(text)


def step_report(*files):
    text = report_text([row for path in files or [OUT / "rows.json"] for row in load_rows(Path(path))])
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as stream:
            stream.write(text)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    {"run": step_run, "selftest": step_selftest, "report": step_report}[sys.argv[1]](*sys.argv[2:])
