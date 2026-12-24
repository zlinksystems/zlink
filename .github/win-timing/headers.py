"""What reading the headers costs in every compile of Framework C++ on Windows. Temporary branch only.

  samples   a few sources alone, two and four at a time, and with a precompiled header of outside headers
  all       every source once with /Bt+ /d1reportTime, and what each one includes (ninja -t deps)
"""
import collections
import concurrent.futures
import gzip
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import measure

BUILD = measure.TEMP / "framework-cpp-windows-build"
OUT = measure.TEMP / "header-cost"
PART_TIME = r"time\(.*?(c1xx|c2)\.dll\)=([\d.]+)s"
SAMPLES = """framework/src/runtime/timers/timer_runtime.cpp
framework/src/runtime/spots/spot_runtime.cpp
framework/src/runtime/host/app.cpp
framework/src/runtime/host/app_actor_gateway.cpp
framework/src/runtime/host/app_framework_assembly_setup.cpp
framework/src/runtime/protocol/service_wire_codec.cpp
tests/Zlink.Framework.UnitTests/test_cpp_framework_di.cpp
tests/Zlink.Framework.UnitTests/test_cpp_framework_fanout_subscription.cpp
tests/Zlink.Framework.UnitTests/test_cpp_framework_sync_submit.cpp
tests/Zlink.Framework.UnitTests/test_cpp_framework_session_seal_relay.cpp
tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_outage_retention.cpp
tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_recovery.cpp
tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_host_readiness.cpp
tests/support/actor_maintenance_join_stream_fixture.cpp""".splitlines()
# Only headers that nobody edits here, so an edit of ours never makes the precompiled header old.
OUTSIDE = ("algorithm atomic chrono condition_variable coroutine cstdint exception functional future limits map memory mutex "
           "optional set stop_token string string_view thread tuple type_traits unordered_map unordered_set utility variant vector "
           "nlohmann/json.hpp boost/asio/awaitable.hpp boost/asio/thread_pool.hpp opentelemetry/metrics/noop.h google/protobuf/message_lite.h").split()


def prepare():
    script = measure.ninja_script_text()
    script = measure.replace_once(script, '"-DCMAKE_C_COMPILER_LAUNCHER=sccache", "-DCMAKE_CXX_COMPILER_LAUNCHER=sccache",',
                                  '"-DCMAKE_EXPORT_COMPILE_COMMANDS=ON",')
    path = measure.CPP / "build-windows-headers.generated.ps1"
    path.write_text(script, encoding="utf-8")
    subprocess.run(["pwsh", "-NoProfile", "-File", str(path), "-BuildDir", str(BUILD),
                    "-LocalPackageRoot", os.environ["ZLINK_LOCAL_PACKAGE_ROOT"],
                    "-CorePackagePrefix", os.environ["ZLINK_CORE_PACKAGE_PREFIX"],
                    "-VcpkgInstalledDir", os.environ["VCPKG_INSTALLED_DIR"], "-Configuration", "Release", "-Parallel", "4",
                    "-IncludeTests", "-Target", "zlink_framework_service_wire_proto"],
                   env={**os.environ, "CC": "cl", "CXX": "cl"}, check=True)
    subprocess.run(["ninja", "-C", str(BUILD), "zlink_framework_channel_header_proto", "zlink_framework_bingo_proto"], check=True)


def compile_one(entry, name, extra="", source=None):
    """Runs the command CMake recorded for a source, with another object file. Returns seconds and output."""
    command, count = re.subn(r"[/-]Fo\S+", lambda _: f'/Fo"{OUT / (name + ".obj")}"', entry["command"])
    if count != 1:
        raise SystemExit(f"no object file in the command: {command[:400]}")
    head, found, tail = command.rpartition(" -c ")
    if not found:
        head, found, tail = command.rpartition(" /c ")
    if not found:
        raise SystemExit(f"no source in the command: {command[-400:]}")
    begin = time.time()
    done = subprocess.run(f"{head} {extra} /Bt+ -c {source or tail}", cwd=entry["directory"], stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    seconds, text = time.time() - begin, done.stdout.decode("utf-8", "replace")
    parts = {part: float(value) for part, value in re.findall(PART_TIME, text)}
    return {"seconds": round(seconds, 2), "exit": done.returncode, **parts}, text


def step_samples():
    OUT.mkdir(parents=True, exist_ok=True)
    prepare()
    entries = {}
    for entry in json.loads((BUILD / "compile_commands.json").read_text(encoding="utf-8")):
        path = entry["file"].replace("\\", "/")
        for sample in SAMPLES:
            if path.endswith("/languages/cpp/" + sample):
                entries.setdefault(sample, entry)
    missing = [sample for sample in SAMPLES if sample not in entries]
    print("not found:", missing, flush=True)
    result = {"rows": {}, "missing": missing}

    # Does the report of cl look the way it is read below? Stop here when it does not.
    row, text = compile_one(entries[SAMPLES[0]], "probe", "/d1reportTime")
    (OUT / "probe.txt").write_text(text, encoding="utf-8")
    parsed = parse_report(text.splitlines())
    print("probe", row, parsed["totals"], len(parsed["headers"]), flush=True)
    if row["exit"] or "c1xx" not in row or len(parsed["headers"]) < 20:
        print(text[:6000])
        raise SystemExit("the time report of cl was not understood")

    stable = OUT / "outside.hpp"
    stable.write_text("#pragma once\n" + "".join(f"#include <{name}>\n" for name in OUTSIDE), encoding="utf-8")
    (OUT / "outside.cpp").write_text("", encoding="utf-8")
    for number, (sample, entry) in enumerate(entries.items()):
        rows = result["rows"][sample] = {}
        rows["alone"], _ = compile_one(entry, f"s{number}")
        pch = f'/Fp"{OUT / f"s{number}.pch"}" /FI"{stable}"'
        rows["make"], text = compile_one(entry, f"p{number}", f'/Yc"{stable}" {pch}', f'"{OUT / "outside.cpp"}"')
        if rows["make"]["exit"]:
            rows["make"]["error"] = text[-600:]
        else:
            rows["make"]["megabytes"] = round((OUT / f"s{number}.pch").stat().st_size / 1e6)
            rows["with"], text = compile_one(entry, f"u{number}", f'/Yu"{stable}" {pch}')
            if rows["with"]["exit"]:
                rows["with"]["error"] = text[-600:]
            (OUT / f"s{number}.pch").unlink()
        print(sample, json.dumps(rows), flush=True)
        (OUT / "samples.json").write_text(json.dumps(result, indent=1), encoding="utf-8")
    for workers in (2, 4):
        begin = time.time()
        with concurrent.futures.ThreadPoolExecutor(workers) as pool:
            jobs = {sample: pool.submit(compile_one, entry, f"w{workers}-{number}")
                    for number, (sample, entry) in enumerate(entries.items())}
            for sample, job in jobs.items():
                result["rows"][sample][f"by{workers}"] = job.result()[0]
        result[f"wall{workers}"] = round(time.time() - begin, 1)
        print(workers, "at a time:", result[f"wall{workers}"], flush=True)
        (OUT / "samples.json").write_text(json.dumps(result, indent=1), encoding="utf-8")
    for path in OUT.glob("*.obj"):
        path.unlink()


def parse_report(lines):
    """Per header: seconds without the headers it includes, and with them. And the totals of the three lists."""
    totals, own_seconds, inclusive = {}, collections.Counter(), {}
    section, stack, tree = None, [], False

    def close(depth):
        while stack and stack[-1][0] >= depth:
            _, name, own = stack.pop()
            own_seconds[name] += own

    for line in lines:
        title = re.match(r"\s*(Include Headers|Class Definitions|Function Definitions):", line)
        if title:
            close(0)
            section, tree = title[1], False
            continue
        if section is None:
            continue
        total = re.match(r"\s+Total:\s+([\d.]+)s", line)
        if total:
            close(0)
            totals[section] = float(total[1])
            tree = False
        elif re.match(r"\s+Count:", line):
            tree = True
        elif re.match(r"\s+Top \d+", line):
            close(0)
            tree = False
        elif tree and section == "Include Headers":
            item = re.match(r"(\s+)(\S.*): ([\d.]+)s", line)
            if item:
                depth, name, seconds = len(item[1]), item[2].lower().replace("\\", "/"), float(item[3])
                close(depth)
                if stack:
                    stack[-1][2] -= seconds
                stack.append([depth, name, seconds])
                inclusive[name] = max(inclusive.get(name, 0), seconds)
    close(0)
    return {"totals": totals, "headers": {name: [round(own, 5), round(inclusive[name], 5)] for name, own in own_seconds.items()}}


def step_all():
    OUT.mkdir(parents=True, exist_ok=True)
    environment = {**os.environ, "_CL_": "/Bt+ /d1reportTime"}
    begin = time.time()
    process = subprocess.Popen(["ninja", "-C", str(BUILD), "-j", "4", "-k", "0"], env=environment, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    current, lines, count = None, [], 0
    with gzip.open(OUT / "report.txt.gz", "wt", encoding="utf-8", compresslevel=4) as raw, \
            gzip.open(OUT / "sources.jsonl.gz", "wt", encoding="utf-8") as parsed:
        def finish():
            nonlocal count
            if not current:
                return
            row = {"object": current, "at": round(time.time() - begin, 2)}
            for line in lines:
                part = re.search(PART_TIME, line)
                if part:
                    row[part[1]] = float(part[2])
            row.update(parse_report(lines))
            parsed.write(json.dumps(row) + "\n")
            count += 1
            if count % 25 == 0:
                print(f"{time.time() - begin:7.0f}s {count} {current} c1xx {row.get('c1xx')} c2 {row.get('c2')} {row['totals']}", flush=True)

        for line in iter(process.stdout.readline, b""):
            line = line.decode("utf-8", "replace").rstrip("\r\n")
            raw.write(line + "\n")
            step = re.match(r"\[\d+/\d+\] (.*)", line)
            if step:
                finish()
                source = re.match(r"Building CX?X? object (.*)", step[1])
                current, lines = (source[1] if source else None), []
            else:
                lines.append(line)
                if re.search(r"error (C|LNK)\d+|FAILED:|fatal error", line):
                    print(line, flush=True)
        finish()
    code = process.wait()
    print(f"ninja exit {code}, {count} sources, {time.time() - begin:.0f}s", flush=True)
    with gzip.open(OUT / "deps.txt.gz", "wb") as stream:
        stream.write(subprocess.run(["ninja", "-C", str(BUILD), "-t", "deps"], stdout=subprocess.PIPE).stdout)
    (OUT / "ninja_log.txt").write_bytes((BUILD / ".ninja_log").read_bytes())
    if code or count < 700:
        raise SystemExit("the build did not finish; the files above hold what was measured")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    {"samples": step_samples, "all": step_all}[sys.argv[1]]()
