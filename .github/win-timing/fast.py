"""Times rebuilding Framework C++ after an edit of an internal header. Temporary branch only.

  fast.py <job>   full-<KB>[-test] | linux-<KB>[-test] | pick-<KB>[-<KB>...]     KB 0: not batched; pch<KB>: with precompiled headers; od<KB>: without optimization
Every row goes to rows.json at once, so a job that ends early keeps what it measured.
"""
import collections, json, os, platform, re, subprocess, sys, threading, time
from pathlib import Path
import psutil

ROOT = Path(__file__).resolve().parents[2]
CPP = ROOT / "framework/languages/cpp"
TEMP = Path(os.environ["RUNNER_TEMP"])
OUT = TEMP / "fast"
WINDOWS = os.name == "nt"
CORES = os.cpu_count() if os.name == "nt" else 2
COMPILERS = ("cl.exe", "cc1plus")
HEADERS = {"app": "framework/include/zlink/framework/contracts/configuration/app.hpp",
           "spot_runtime": "framework/src/runtime/spots/spot_runtime.hpp",
           "public_host_runtime": "framework/src/runtime/stateful/public_host_runtime.hpp",
           "location_repository": "framework/src/runtime/locations/location_repository.hpp"}
TEST = "test_cpp_framework_fanout_subscription"
TEST_SOURCE = f"tests/Zlink.Framework.UnitTests/{TEST}.cpp"
PRODUCT = ["zlink_framework", "zlink_http_client", "zlink_stream_connector"]
START, LAST_MINUTE = time.time(), 275


def run(command, log=None, **options):
    print("+", " ".join(map(str, command))[:600], flush=True)
    if log:
        with open(OUT / log, "ab") as stream:
            return subprocess.run(list(map(str, command)), stdin=subprocess.DEVNULL, stdout=stream, stderr=stream, **options).returncode
    return subprocess.run(list(map(str, command)), stdin=subprocess.DEVNULL, **options).returncode


def configure(name, kb, only=""):
    """The configure step a developer runs, without its build step."""
    build = TEMP / name
    begin = time.time()
    if WINDOWS:
        text = (CPP / "build-windows.ps1").read_text(encoding="utf-8-sig").replace("\r\n", "\n")
        end = '"C++ Framework configure failed" -Arguments $ConfigureArguments\n'
        assert text.count(end) == 1
        script = CPP / "build-windows-configure.generated.ps1"
        script.write_text(text[:text.index(end) + len(end)], encoding="utf-8")
        code = run(["pwsh", "-NoProfile", "-File", script, "-BuildDir", build, "-LocalPackageRoot", os.environ["ZLINK_LOCAL_PACKAGE_ROOT"],
                    "-CorePackagePrefix", os.environ["ZLINK_CORE_PACKAGE_PREFIX"], "-VcpkgInstalledDir", os.environ["VCPKG_INSTALLED_DIR"],
                    "-Configuration", "Release", "-IncludeTests", "-BatchKB", kb] + (["-OnlyTests", only] if only else []))
    else:
        triplet = os.environ["ZLINK_VCPKG_TRIPLET"]
        code = run(["cmake", "--preset", "linux-ninja-release", "-B", build, "-DVCPKG_MANIFEST_FEATURES=etcd;postgresql",
                    f"-DVCPKG_TARGET_TRIPLET={triplet}", f"-DVCPKG_HOST_TRIPLET={triplet}", f"-DVCPKG_OVERLAY_TRIPLETS={CPP}/cmake/vcpkg-triplets",
                    "-DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON", "-DZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL=ON", "-DZLINK_FRAMEWORK_CPP_TEST_PROBES=ON",
                    "-DZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=OFF", f"-DCMAKE_TOOLCHAIN_FILE={ROOT}/.github/workflows/framework-cpp-system-toolchain.cmake",
                    "-DZLINK_FRAMEWORK_CPP_BUILD_SAMPLES=OFF", "-DZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE=OFF",
                    f"-DZLINK_FRAMEWORK_CPP_BATCH_KB={kb}", f"-DZLINK_FRAMEWORK_CPP_ONLY_TESTS={only}"], cwd=CPP)
    if code:
        raise SystemExit(f"configure of {name} failed")
    save({"id": f"{name}/configure", "seconds": round(time.time() - begin, 1)})
    return build


def save(row):
    path = OUT / "rows.json"
    rows = json.loads(path.read_text(encoding="utf-8")) if path.exists() else []
    path.write_text(json.dumps([r for r in rows if r["id"] != row["id"]] + [row], indent=1), encoding="utf-8")
    print("ROW", json.dumps({k: v for k, v in row.items() if k not in ("edges", "source_mb")}), flush=True)


def source_of(command):
    """The source a compiler process compiles, as target/file."""
    for word in command:
        if word.endswith((".cpp", ".cxx", ".cc")) and not word.startswith(("/F", "-F")):
            parts = word.replace("\\", "/").split("/")
            return "/".join(part for part in parts[-3:] if part != "Unity")
    return ""


class Memory(threading.Thread):
    """The peak of every compiler process, the largest sum of them, and the least memory left."""
    def __init__(self):
        super().__init__(daemon=True)
        self.over, self.peak, self.source, self.sum, self.left = threading.Event(), {}, {}, 0, 1 << 60

    def run(self):
        while not self.over.wait(1):
            total = 0
            for process in psutil.process_iter(["name"]):
                if process.info["name"] in COMPILERS:
                    try:
                        info, key = process.memory_info(), (process.pid, process.create_time())
                        if not self.source.get(key):
                            self.source[key] = source_of(process.cmdline())
                    except psutil.Error:
                        continue
                    self.peak[key] = max(self.peak.get(key, 0), getattr(info, "peak_wset", info.rss))
                    total += info.rss
            self.sum, self.left = max(self.sum, total), min(self.left, psutil.virtual_memory().available)

    def sources(self):
        found = {}
        for key, peak in list(self.peak.items()):
            name = self.source.get(key) or "?"
            found[name] = max(found.get(name, 0), peak >> 20)
        return dict(sorted(found.items(), key=lambda item: -item[1])[:150])


def log_lines(build):
    log = build / ".ninja_log"
    return log.read_text(encoding="utf-8").splitlines() if log.exists() else []


def edges(build, before):
    """What Ninja ran since then: object or program, seconds."""
    before, found = set(before), {}
    for line in log_lines(build):
        if line in before:
            continue
        part = line.split("\t")
        if len(part) == 5:
            found[part[3].replace("\\", "/")] = (int(part[1]) - int(part[0])) / 1000
    return found


def build(folder, label, targets=(), parallel=CORES, keep_going=False):
    before = log_lines(folder)
    memory = Memory(); memory.start()
    begin = time.time()
    name = re.sub(r"\W+", "-", label) + ".log"
    code = run(["ninja", "-C", folder, "-j", parallel, *(["-k", "0"] if keep_going else []), *targets], log=name)
    seconds = time.time() - begin
    memory.over.set(); memory.join()
    done = edges(folder, before)
    objects = {k: v for k, v in done.items() if k.endswith((".obj", ".o"))}
    row = {"id": label, "seconds": round(seconds, 1), "exit": code, "objects": len(objects), "compile_sum": round(sum(objects.values())),
           "longest": max(objects.values(), default=0), "longest_name": max(objects, key=objects.get, default=""), "parallel": parallel,
           "compiler_mb": max(memory.peak.values(), default=0) >> 20, "compilers_mb": memory.sum >> 20, "memory_left_mb": memory.left >> 20,
           "edges": {k: round(v, 1) for k, v in done.items()}, "source_mb": memory.sources()}
    save(row)
    if code:
        text = (OUT / name).read_text(encoding="utf-8", errors="replace")
        errors = [line for line in text.splitlines() if re.search(r"error( C|:| LNK)|fatal|unresolved|undefined reference|FAILED", line)]
        print(f"{len(errors)} error lines"); print("\n".join(dict.fromkeys(line[:400] for line in errors[:4000])), flush=True)
    return row


def edit(path):
    """Changes the number in a comment at the end of the file."""
    source = CPP / path
    text = source.read_bytes().split(b"\n// fast.py ")[0]
    source.write_bytes(text + b"\n// fast.py %d\n" % time.time_ns())


def measured(folder, label, path, targets=(), **options):
    if time.time() - START > LAST_MINUTE * 60:
        save({"id": label, "skipped": "no time left"}); return
    edit(path)
    row = build(folder, label, targets, **options)
    if row["exit"] or not row["objects"]:
        save({**row, "invalid": "failed" if row["exit"] else "nothing was compiled"})


def list_tests(folder):
    """Every CTest name with its labels, and every GoogleTest case each test of the shared programs holds."""
    text = subprocess.run(["ctest", "--test-dir", folder, "--show-only=json-v1"], stdout=subprocess.PIPE).stdout
    tests = {t["name"]: {p["name"]: p["value"] for p in t["properties"] if p["name"] in ("LABELS", "TIMEOUT", "DISABLED")} for t in json.loads(text)["tests"]}
    cases = {}
    names = sorted(set(re.findall(r"ZLINK_TEST_PROGRAM_ENTRY \((\w+), nullptr", "".join(p.read_text() for p in folder.glob("test-programs/*/test_programs.inc")))))
    environment = dict(os.environ)
    if WINDOWS:
        environment["PATH"] = ";".join([os.environ["VCPKG_INSTALLED_DIR"] + "\\x64-windows\\bin", os.environ["ZLINK_LOCAL_PACKAGE_ROOT"] + "\\install\\zlink-udp-issuer\\bin",
                                        os.environ["PATH"]])
    for program in ("zlink_cpp_framework_tests", "zlink_cpp_framework_allocation_tests"):
        table = (folder / f"test-programs/{program}/test_programs.inc").read_text()
        for name in names:
            if f"({name}," in table:
                done = subprocess.run([str(folder / program), name, "--gtest_list_tests"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=environment)
                cases[name] = done.stdout.decode("utf-8", "replace").replace("\r", "").splitlines() if done.returncode == 0 else [f"exit {done.returncode}"]
    (OUT / f"tests-{folder.name}.json").write_text(json.dumps({"ctest": tests, "cases": cases}, indent=1), encoding="utf-8")
    print(folder.name, "ctest names", len(tests), "gtest tests", len(cases), "case lines", sum(map(len, cases.values())), flush=True)


def batch_list(folder):
    """What is in every batch, to read the times of the batches with."""
    found = {str(p.relative_to(folder)).replace("\\", "/"): re.findall(r'#include "([^"]+)"', p.read_text(encoding="utf-8", errors="replace"))
             for p in folder.rglob("unity_*.cxx")}
    found |= {str(p.relative_to(folder)).replace("\\", "/"): p.read_text(encoding="utf-8").splitlines() for p in folder.glob("test-programs/*/batch_*.cpp.txt")}
    (OUT / f"batches-{folder.name}.json").write_text(json.dumps(found, indent=1), encoding="utf-8")


def full(kb, test):
    folder = configure(f"full{kb}", kb)
    batch_list(folder)
    first = build(folder, f"full{kb}/first", keep_going=True)
    if first["exit"]:
        raise SystemExit("the first build failed")
    list_tests(folder)
    failed = 0
    if test:
        failed = run(["ctest", "--test-dir", folder, "--output-on-failure", "--no-tests=error", "-L", "^(unit|contract)$"], log="ctest.log")
        print((OUT / "ctest.log").read_text(encoding="utf-8", errors="replace")[-6000:], flush=True)
        save({"id": f"full{kb}/ctest", "exit": failed})
    if kb:
        for turn in (1, 2):
            measured(folder, f"full{kb}/test-source/{turn}", TEST_SOURCE, ["zlink_cpp_framework_tests"])
        for name, path in HEADERS.items():
            measured(folder, f"full{kb}/{name}/product", path, PRODUCT)
            build(folder, f"full{kb}/{name}/rest-after-product")
            measured(folder, f"full{kb}/{name}/all", path)
        measured(folder, f"full{kb}/app/all-again", HEADERS["app"])
    else:
        for name in ("spot_runtime", "location_repository", "public_host_runtime"):
            measured(folder, f"full0/{name}/all", HEADERS[name])
    if failed:
        raise SystemExit("tests failed")


PCH = """
target_precompile_headers(%s PRIVATE <algorithm> <any> <array> <atomic> <charconv> <chrono> <condition_variable> <coroutine>
  <cstdint> <deque> <exception> <functional> <future> <iostream> <limits> <map> <memory> <mutex> <optional> <set> <span> <sstream>
  <stdexcept> <stop_token> <string> <string_view> <thread> <tuple> <type_traits> <typeindex> <unordered_map> <unordered_set> <utility>
  <variant> <vector> <nlohmann/json.hpp>)
"""


def pick(sizes):
    broken = []
    for size in sizes:
        kb = int(re.sub(r"\D", "", size))
        if size.startswith("pch"):
            with open(CPP / "CMakeLists.txt", "a", encoding="utf-8") as stream:
                stream.writelines(PCH % name for name in ("zlink_framework", "zlink_framework_m6a_objects", "zlink_framework_m6b_objects"))
        folder = configure(f"pick{size}", kb, f"^{TEST}$")
        if size.startswith("od") and run(["cmake", folder, "-DCMAKE_CXX_FLAGS_RELEASE=/MD /Od /Ob0 /DNDEBUG"]):
            raise SystemExit("configure without optimization failed")
        batch_list(folder)
        targets = PRODUCT + ["zlink_cpp_picked_tests"]
        if build(folder, f"pick{size}/first", targets, keep_going=True)["exit"]:
            broken.append(size); continue
        for name, path in HEADERS.items():
            if size == sizes[0]:
                measured(folder, f"pick{size}/{name}/product", path, PRODUCT)
                build(folder, f"pick{size}/{name}/test-after-product", targets)
            measured(folder, f"pick{size}/{name}/product+test", path, targets)
        for turn in (1, 2, 3):
            measured(folder, f"pick{size}/test-source/{turn}", TEST_SOURCE, targets)
        # Without the compilers taking memory and memory speed from each other: what a PC with more of both comes near.
        if size == sizes[0]:
            for name in ("spot_runtime", "location_repository"):
                measured(folder, f"pick{size}/{name}/one-at-a-time", HEADERS[name], targets, parallel=1)
    if broken:
        raise SystemExit(f"did not build: {broken}")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    OUT.mkdir(parents=True, exist_ok=True)
    print(platform.platform(), platform.processor(), CORES, "cores", psutil.virtual_memory().total >> 20, "MB", flush=True)
    kind, *rest = sys.argv[1].split("-")
    if kind == "pick":
        pick(rest)
    else:
        full(int(rest[0]), "test" in rest)
