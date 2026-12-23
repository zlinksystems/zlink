"""Links the objects of every test program into a few programs. Temporary branch only.

/FORCE:MULTIPLE keeps the first of each repeated symbol (every test has its own main), so the
programs are not runnable; only the time, the memory and the size of the link are measured.
"""
import ctypes
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import xml.etree.ElementTree as ET
from ctypes import wintypes
from pathlib import Path

TEMP = Path(os.environ["RUNNER_TEMP"])
BUILD = TEMP / "framework-cpp-windows-build"
OUT = TEMP / "merged-link"
NS = {"m": "http://schemas.microsoft.com/developer/msbuild/2003"}
kernel = ctypes.WinDLL("kernel32")
psapi = ctypes.WinDLL("psapi")


class Memory(ctypes.Structure):
    _fields_ = [("cb", wintypes.DWORD), ("faults", wintypes.DWORD)] + [
        (name, ctypes.c_size_t) for name in ("peak_ws", "ws", "a", "b", "c", "d", "pagefile", "peak_pagefile")]


def emit(text):
    print(text, flush=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as stream:
        stream.write(text + "\n")


def finish(process, begin):
    process.wait()
    wall, handle = time.time() - begin, wintypes.HANDLE(int(process._handle))
    memory, times = Memory(cb=ctypes.sizeof(Memory)), [ctypes.c_ulonglong() for _ in range(4)]
    psapi.GetProcessMemoryInfo(handle, ctypes.byref(memory), memory.cb)
    kernel.GetProcessTimes(handle, *[ctypes.byref(item) for item in times])
    return wall, (times[2].value + times[3].value) / 1e7, memory.peak_ws / 2**30


class Programs:
    def __init__(self):
        self.tests = {}
        for project in sorted(BUILD.glob("test_*.vcxproj")):
            root = ET.parse(project).getroot()
            group = [node for node in root.findall("m:ItemDefinitionGroup", NS) if "Release|x64" in node.get("Condition", "")]
            link = group[0].find("m:Link", NS) if group else None
            objects = sorted((BUILD / f"{project.stem}.dir" / "Release").glob("*.obj"))
            if link is None or not objects or not (BUILD / "Release" / f"{project.stem}.exe").exists():
                continue
            libraries = [part for part in link.findtext("m:AdditionalDependencies", "", NS).split(";") if part and not part.startswith("%")]
            folders = [part for part in link.findtext("m:AdditionalLibraryDirectories", "", NS).split(";") if part and not part.startswith("%")]
            self.tests[project.stem] = (objects, libraries, folders)

    def start(self, label, names, extra=()):
        objects, libraries, folders = [], [], []
        for name in names:
            for target, source in ((objects, self.tests[name][0]), (libraries, self.tests[name][1]), (folders, self.tests[name][2])):
                target += [item for item in source if item not in target]
        response = OUT / f"{label}.rsp"
        exe = OUT / f"{label}.exe"
        exe.unlink(missing_ok=True)
        lines = [f'/OUT:"{exe}"', "/NOLOGO", "/MACHINE:X64", "/SUBSYSTEM:CONSOLE", "/INCREMENTAL:NO", "/FORCE:MULTIPLE", *extra]
        lines += [f'/LIBPATH:"{folder}"' for folder in folders]
        lines += [f'"{item}"' for item in [*objects, *libraries]]
        response.write_text("\n".join(lines), encoding="utf-8")
        log = open(OUT / f"{label}.log", "wb")
        return subprocess.Popen([LINK, f"@{response}"], cwd=BUILD, stdin=subprocess.DEVNULL, stdout=log, stderr=log), time.time(), exe, len(objects)

    def run(self, title, groups, extra=()):
        begin = time.time()
        running = [self.start(f"g{index}", names, extra) for index, names in enumerate(groups)]
        results = [None] * len(running)

        def wait(index):
            results[index] = finish(running[index][0], running[index][1])
        threads = [threading.Thread(target=wait, args=(index,)) for index in range(len(running))]
        [thread.start() for thread in threads]
        [thread.join() for thread in threads]
        wall = time.time() - begin
        size = [item[2].stat().st_size / 2**20 if item[2].exists() else 0 for item in running]
        # /FORCE exits with 0 or 1 and still writes the program; a missing file is the failure.
        state = "성공" if all(size) else "**실패**"
        emit(f"| {title} | {state} | {len(groups)} | {'+'.join(str(item[3]) for item in running)} | {wall:.1f} | "
             f"{max(item[0] for item in results):.1f} | {sum(item[1] for item in results):.1f} | "
             f"{sum(item[2] for item in results):.2f} | {'+'.join(f'{value:.0f}' for value in size)} |")
        if not all(size):
            for index in range(len(running)):
                print((OUT / f"g{index}.log").read_text(errors="replace")[-3000:])


def split(names, count, weight):
    groups, loads = [[] for _ in range(count)], [0] * count
    for name in sorted(names, key=weight, reverse=True):
        index = loads.index(min(loads))
        groups[index].append(name)
        loads[index] += weight(name)
    return groups


def links():
    programs = Programs()
    weight = lambda name: sum(item.stat().st_size for item in programs.tests[name][0])
    names = list(programs.tests)
    emit(f"### 시험 {len(names)}개의 목적 파일을 묶기 (`{Path(LINK).name}`)\n")
    emit(f"시험 자신의 목적 파일 합 {sum(map(weight, names)) / 2**20:.0f} MB, `zlink_framework.lib` "
         f"{(BUILD / 'Release/zlink_framework.lib').stat().st_size / 2**30:.2f} GB\n")
    emit("| 경우 | 끝 | 실행 파일 | 목적 파일 | 벽시계 초 | 가장 긴 링크 | CPU 초 | 최대 메모리 합 GB | 크기 MB |")
    emit("|---|---|---|---|---|---|---|---|---|")
    one = "test_cpp_framework_fanout_subscription"
    ordered = sorted(names, key=weight)
    middle = ordered[len(ordered) // 2 - 2:len(ordered) // 2 + 2]
    programs.run("시험 하나 (버리는 값)", [[one]])
    programs.run("시험 하나", [[one]])
    programs.run("시험 하나, /OPT:NOICF", [[one]], ["/OPT:NOICF"])
    programs.run("시험 하나, /OPT:NOREF,NOICF", [[one]], ["/OPT:NOREF,NOICF"])
    programs.run("중간 크기 넷을 나란히", [[name] for name in middle])
    programs.run("모두 하나로", [names])
    programs.run("모두 하나로, 다시", [names])
    programs.run("모두 하나로, /OPT:NOICF", [names], ["/OPT:NOICF"])
    programs.run("모두 하나로, /OPT:NOREF,NOICF", [names], ["/OPT:NOREF,NOICF"])
    for count in (2, 4, 8):
        groups = split(names, count, weight)
        programs.run(f"{count}개로, 그 가운데 하나만", groups[:1])
        if count <= 4:
            programs.run(f"{count}개로, 나란히", groups)
        else:
            programs.run(f"{count}개로, 넷씩 (앞)", groups[:4])
            programs.run(f"{count}개로, 넷씩 (뒤)", groups[4:])


def objects():
    emit("\n### 최적화 옵션과 목적 파일 크기\n")
    emit("| 소스 | " + " | ".join(f"`{name}` MB / 초" for name in ("/Od", "/Od /Ob1", "/O1")) + " |\n|---|---|---|---|")
    totals = [[0.0, 0.0] for _ in range(3)]
    for line in Path(__file__).with_name("compile-lines.txt").read_text(encoding="utf-8").splitlines():
        arguments = line.split("sccache-cl.cmd", 1)[1]
        arguments = re.sub(r'/F[od]"[^"]*"|/F[od]\S+', "", arguments)
        cells = []
        for index, option in enumerate(("/Od", "/Od /Ob1", "/O1")):
            target = OUT / "size.obj"
            target.unlink(missing_ok=True)
            response = OUT / "cl.rsp"
            response.write_text(arguments.replace("/Od", option) + f' /Fo"{target}"', encoding="utf-8")
            begin = time.time()
            done = subprocess.run([shutil.which("cl"), f"@{response}"], cwd=BUILD, capture_output=True)
            seconds = time.time() - begin
            if done.returncode:
                print(done.stdout.decode("utf-8", "replace")[-1500:])
                cells.append("실패")
                continue
            size = target.stat().st_size / 2**20
            totals[index][0] += size
            totals[index][1] += seconds
            cells.append(f"{size:.1f} / {seconds:.1f}")
        source = re.search(r'([\w.]+\.cpp)"?\s*$', line)
        emit(f"| {source[1] if source else '?'} | " + " | ".join(cells) + " |")
    emit("| **합** | " + " | ".join(f"{size:.1f} / {seconds:.1f}" for size, seconds in totals) + " |")


LINK = shutil.which("link")
if "Git" in LINK or "VC" not in LINK:  # Git has a link.exe of its own.
    LINK = str(Path(shutil.which("cl")).with_name("link.exe"))
OUT.mkdir(exist_ok=True)
{"links": links, "objects": objects}[sys.argv[1]]()
