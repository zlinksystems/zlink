#!/usr/bin/env python3
"""임시 도구다. main에 합치지 않는다. probe.sh가 남긴 결과를 Markdown 표로 찍는다.

  summary.py cpp <결과 폴더> <플랫폼>
  summary.py java <결과 폴더> <플랫폼> <framework/languages/java>

돌린 시험(통과 + 실패)이 0개이면 1로 끝난다. 실패한 시험의 수로는 끝내지 않는다.
"""

from collections import Counter
from pathlib import Path
import os
import re
import sys
import xml.etree.ElementTree as ElementTree

STAGES = {
    "cpp-deps": "vcpkg 의존성", "cpp-inputs": "Core·binding·UDP issuer", "cpp-build": "시험 빌드", "cpp-test": "시험 실행",
    "java-binding": "Java binding", "java-test": "컴파일과 시험 실행",
}
COMPILE_ERROR = re.compile(
    r"error:|^CMake Error|undefined reference|^Undefined symbols|^ld: |multiple definition|^e: |> Compilation (failed|error)")


def lines(path):
    return path.read_text(encoding="utf-8", errors="replace").splitlines() if path.is_file() else []


def table(header, rows):
    print(f"\n| {' | '.join(header)} |\n|{'|'.join('---' if i == 0 else '---:' for i in range(len(header)))}|")
    for row in rows:
        print(f"| {' | '.join(str(cell).replace('|', chr(92) + '|').replace('<', '&lt;') for cell in row)} |")


def listing(title, items, block=False):
    items = list(items)
    print(f"\n### {title}: {len(items)}\n")
    if items and block:
        print("```\n" + "\n".join(line[:300].replace("```", "'''") for line in items) + "\n```")
    else:
        print("\n".join(f"- {str(item).replace('<', '&lt;')}" for item in items))


def print_times(out):
    started, rows = {}, []
    for line in lines(out / "times.tsv"):
        stage, event, second = line.split("\t")
        if event == "start":
            started[stage] = int(second)
        else:
            seconds = int(second) - started.pop(stage)
            rows.append((STAGES[stage], f"{seconds // 60}분 {seconds % 60}초", "" if event == "0" else f"종료 코드 {event}"))
    rows += [(STAGES[stage], "", "도중에 강제로 끝남") for stage in started]
    table(("단계", "시간", "비고"), rows)


def finish(ran, failed):
    if ran == 0:
        print("\n**돌린 시험이 0개다.**")
        sys.exit("no test ran")
    if failed:
        print(f"::warning::{failed} test(s) failed", file=sys.stderr)


# --- C++ -----------------------------------------------------------------------------------

RESULT = re.compile(r"^ *\d+/\d+ Test +#(\d+): (\S+) [. ]*(.*?) +([\d.]+) sec")


def read_ctest(log):
    """시험 번호마다 (이름, 상태, 초, 건너뛴 case, 통과한 case, SKIP이라고 적은 줄)."""
    skipped, passed, notes, results = Counter(), Counter(), Counter(), {}
    for line in lines(log):
        if match := RESULT.match(line):
            results[match[1]] = (match[2], match[3], float(match[4]))
        elif match := re.match(r"^(\d+): (.*)", line):
            number, text = match.groups()
            if count := re.match(r"\[  SKIPPED \] (\d+) tests?, listed below", text):
                skipped[number] += int(count[1])
            elif count := re.match(r"\[  PASSED  \] (\d+) tests?\.", text):
                passed[number] += int(count[1])
            elif re.match(r"SKIP[ :]", text):
                notes[number] += 1
    return {number: (*result, skipped[number], passed[number], notes[number]) for number, result in results.items()}


def cpp(out):
    sets = (("unit-contract", "unit·contract", int(os.environ["X64_UNIT_CONTRACT"])),
            ("extra", "따로 고른 것", int(os.environ["X64_EXTRA"])))
    rows, failures, skips, partial, not_built, unreported = [], [], [], [], [], []
    for key, title, baseline in sets:
        registered = {match[1]: match[2] for line in lines(out / f"registered-{key}.txt")
                      if (match := re.match(r"^ *Test +#(\d+): (\S+)", line))}
        results = read_ctest(out / f"ctest-{key}.log")
        counts = Counter()
        for number, (name, status, seconds, skipped, passed, notes) in results.items():
            if status == "Passed" and skipped and not passed or "Skipped" in status or "Disabled" in status:
                kind = "건너뜀"
                skips.append(f"{name} (case {skipped}개)" if skipped else name)
            elif status == "Passed":
                kind = "통과"
                if skipped or notes:
                    partial.append(f"{name}: case {skipped}개" + (f", SKIP이라고 적은 줄 {notes}개" if notes else ""))
            elif "Not Run" in status:
                kind = "못 만듦"
                not_built.append(name)
            else:
                kind = "실패"
                failures.append(f"{name} — {status.replace('***', ' ').strip()}, {seconds:.1f}초")
            counts[kind] += 1
        missing = [name for number, name in registered.items() if number not in results]
        unreported += missing
        rows.append([title, baseline, len(registered), baseline - len(registered),
                     *(counts[kind] for kind in ("통과", "실패", "건너뜀", "못 만듦")), len(missing)])
    total = [sum(column) for column in list(zip(*rows))[1:]]
    table(("ctest 시험", "x64 Linux", "등록", "등록되지 않음", "통과", "실패", "건너뜀", "실행 파일 없음", "결과 없음"),
          [*rows, ["합계", *total]])
    print("\n등록되지 않음은 x64 Linux의 수에서 이 플랫폼의 등록 수를 뺀 것이다. "
          "건너뜀은 모든 case가 건너뛴 시험이고, 결과 없음은 도중에 끝나 돌지 못한 시험이다.")
    features = (out / "features").read_text(encoding="utf-8").split() if (out / "features").is_file() else None
    dropped = [name for name in ("etcd", "postgresql") if features is not None and name not in features]
    if dropped:
        print(f"\n**vcpkg에서 만들지 못해 뺀 의존성: {', '.join(dropped)}.** 이것을 쓰는 시험은 등록되지 않았다.")
    print_times(out)
    listing("실패한 시험", failures)
    listing("건너뛴 시험", skips)
    listing("통과했지만 일부 case를 건너뛴 시험", partial)
    listing("실행 파일이 없어 못 돌린 시험", not_built)
    listing("결과가 없는 시험", unreported)
    built = "".join(lines(out / "built-executables")) or "0"
    listing(f"만들지 못한 실행 파일(만든 것은 {built}개)", lines(out / "missing-executables.txt"))
    errors = [line for name in ("deps.log", "build.log") for line in lines(out / name) if COMPILE_ERROR.search(line)]
    listing(f"처음 나온 빌드 오류(모두 {len(errors)}줄 중)", errors[:20], block=True)
    finish(total[3] + total[4], total[4])


# --- Java ----------------------------------------------------------------------------------

LEAF = ("method:", "test-template-invocation:", "dynamic-test:")


def read_xml(folder):
    counts, seconds, failures, skips = Counter(), 0.0, [], Counter()
    for file in sorted(folder.glob("*.xml")):
        suite = ElementTree.parse(file).getroot()
        for case in suite.iter("testcase"):
            seconds += float(case.get("time", 0))
            name = f"{case.get('classname')}.{case.get('name')}"
            if case.find("failure") is not None or case.find("error") is not None:
                counts["실패"] += 1
                failures.append(name)
            elif (skip := case.find("skipped")) is not None:
                counts["건너뜀"] += 1
                reason = (skip.get("message") or "").splitlines()
                skips[case.get("classname") + (f" — {reason[0][:160]}" if reason else "")] += 1
            else:
                counts["통과"] += 1
    return counts, seconds, failures, skips


def read_events(file):
    """XML은 task가 끝나야 써진다. JVM이 죽거나 시간이 다 된 task는 시험이 바로바로 적은 기록으로 센다."""
    counts, failures, open_tests = Counter(), [], {}
    for line in lines(file):
        fields = line.split("\t")
        if len(fields) != 5 or not fields[2].rsplit("/[", 1)[-1].startswith(LEAF):
            continue
        _, event, identity, _, result = fields
        name = re.sub(r"\[engine:[^\]]*\]/", "", identity)
        if event == "STARTED":
            open_tests[identity] = name
            continue
        open_tests.pop(identity, None)
        kind = {"SUCCESSFUL": "통과", "FAILED": "실패"}.get(result, "건너뜀")
        counts[kind] += 1
        if kind == "실패":
            failures.append(name)
    return counts, failures, list(open_tests.values())


def java(out, root):
    tasks = lines(out / "tasks.txt")
    rows, failures, skips, unfinished, broken, empty = [], [], Counter(), [], [], []
    totals = Counter()
    for task in tasks:
        _, module, name = task.split(":")
        build = root / module / "build"
        counts, seconds, failed, skipped = read_xml(build / "test-results" / name)
        if not counts:
            counts, failed, still_open = read_events(build / "test-events" / f"{name}.log")
            unfinished += [f"{task} {test}" for test in still_open]
            (broken if counts or still_open else empty).append(task)
        failures += [f"{task} {test}" for test in failed]
        skips.update(skipped)
        totals.update(counts)
        rows.append((task, sum(counts.values()), counts["통과"], counts["실패"], counts["건너뜀"], round(seconds)))
    with_results = len(tasks) - len(empty)
    table(("", "x64 Linux", "이 플랫폼"),
          [("시험 task", len(tasks), f"{with_results} (결과 없음 {len(empty)})"),
           ("시험", f"{os.environ['X64_MIN_TESTS']} 이상(workflow의 하한)", sum(totals.values())),
           *((kind, "", totals[kind]) for kind in ("통과", "실패", "건너뜀"))])
    print_times(out)
    table(("task", "시험", "통과", "실패", "건너뜀", "시험 시간의 합(초)"), rows)
    listing("실패한 시험", failures)
    listing("건너뛴 시험이 있는 class와 까닭", [f"{name}: {count}개" for name, count in sorted(skips.items())])
    listing("끝까지 돌지 못해 기록으로 센 task", broken)
    listing("시작했지만 끝나지 않은 시험", unfinished)
    listing("결과가 없는 task(컴파일 실패 등)", empty)
    errors = [line for line in lines(out / "gradle.log") if re.search(r"\.java:\d+: error:|^e: |^Execution failed for task .*[cC]ompile", line)]
    listing(f"처음 나온 컴파일 오류(모두 {len(errors)}줄 중)", errors[:20], block=True)
    finish(totals["통과"] + totals["실패"], totals["실패"])


def main():
    language, out, platform, *rest = sys.argv[1:]
    print(f"## {'C++' if language == 'cpp' else 'Java·Kotlin'} 시험: {platform}")
    if language == "cpp":
        cpp(Path(out))
    else:
        java(Path(out), Path(rest[0]))


main()
