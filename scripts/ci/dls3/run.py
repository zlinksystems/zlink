#!/usr/bin/env python3
"""Temporary runner for the lease branch: related tests, repetitions and one-by-one reverts."""
import hashlib, os, re, subprocess, sys, time
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path("framework/languages/dotnet")
RT = ROOT / "src/Zlink.Framework/Runtime"
TESTS = ROOT / "tests/Zlink.Framework.UnitTests"
PROJECT = os.environ["FRAMEWORK_UNIT_TESTS"]
C, F = os.environ["C"], os.environ["F"]
OUT = Path(os.environ["RUNNER_TEMP"]) / "dls3"
NS = "{http://microsoft.com/schemas/VisualStudio/TeamTest/2010}"
LR = "FullyQualifiedName~LocationRuntimeTests."
NEW = "|".join([LR + "Recovery_", LR + "NewOwnerToken_", LR + "LateRenewal_", LR + "Discarding",
                LR + "SecondOutage_AfterDiscard", LR + "Discard_", LR + "Actor_Discard", "FullyQualifiedName~PausedSerialExecutionTests",
                "FullyQualifiedName~HeldWorkResumeTests"])
FOCUS = "|".join(LR + n for n in (
    "NewOwnerToken_", "Recovery_SameTokenRenewal", "Recovery_RetentionEnds", "Recovery_NewClaimKeeps",
    "Recovery_WaitsForAMembership", "Discard_WhenTheReply", "Actor_Discard_Fails"))
STREAM = "FullyQualifiedName~StreamDiagnosticDeliveryTests"


def start(filter_, name):
    folder = OUT / name
    folder.mkdir(parents=True, exist_ok=True)
    log = open(folder / "log.txt", "w", encoding="utf-8")
    return folder, subprocess.Popen(
        ["dotnet", "test", PROJECT, "-c", C, "-f", F, "--no-build", "--filter", filter_,
         "--logger", "trx;LogFileName=t.trx", "--results-directory", str(folder),
         "--blame-hang", "--blame-hang-timeout", os.environ.get("HANG", "4m"), "--blame-hang-dump-type", "none",
         "--", "RunConfiguration.TreatNoTestsAsError=true"], stdout=log, stderr=subprocess.STDOUT)


def finish(job, label, show=60):
    folder, process = job
    rc = process.wait()
    ran, failed = 0, []
    trx = folder / "t.trx"
    if trx.exists():
        for r in ET.parse(trx).getroot().iter(NS + "UnitTestResult"):
            if r.get("outcome") == "NotExecuted":
                continue
            ran += 1
            if r.get("outcome") != "Passed":
                message = " ".join((r.findtext(f".//{NS}Message") or "").split())[:420]
                stack = r.findtext(f".//{NS}StackTrace") or ""
                line = re.search(r"in .*?([^/\\\s]+\.cs):line (\d+)", stack)
                failed.append((r.get("testName").replace("Zlink.Framework.UnitTests.", ""),
                               f"{line[1]}:{line[2]}" if line else "?", message))
    print(f"@@RESULT {label} rc={rc} ran={ran} failed={len(failed)}", flush=True)
    for name, line, message in sorted(failed)[:show]:
        print(f"@@FAIL {label} | {name} | {line} | {message}", flush=True)
    if rc and not failed:
        text = (folder / "log.txt").read_text(encoding="utf-8", errors="replace")
        for found in re.findall(r"running when the crash occurred:?\s*((?:.*\n){1,4})", text):
            print(f"@@HANG {label} | {' '.join(found.split())[:500]}", flush=True)
        for sequence in folder.rglob("Sequence*.xml"):
            for test in ET.parse(sequence).getroot().iter("Test"):
                if test.get("Completed") == "False":
                    print(f"@@HANG {label} | {test.get('DisplayName') or test.get('Name')}", flush=True)
    if not trx.exists():
        print((folder / "log.txt").read_text(encoding="utf-8", errors="replace")[-3000:])
    return rc, ran, failed


def related():
    import importlib.util
    spec = importlib.util.spec_from_file_location("parts", "scripts/ci/dotnet-test-parts.py")
    parts = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(parts)
    words = re.compile("Location|Recovery|Lease|Admission|Discard|Relocat|Handoff|Session")
    classes = set()
    for path in TESTS.rglob("*.cs"):
        text = path.read_text(encoding="utf-8-sig")
        if "obj" in path.parts or not (words.search(path.name) or words.search(text)):
            continue
        ns = re.search(r"^namespace ([\w.]+)", text, re.M)
        if not ns or not re.search(r"\[[A-Za-z]*(Fact|Theory)\b", text):
            continue
        for name in re.findall(r"^(?:public|internal) (?:sealed |abstract |static |partial )*class (\w+)", text, re.M):
            classes.add(f"{ns[1]}.{name}")
    count = 4
    alone = "".join(f"&FullyQualifiedName!={n}" for n in sorted(parts.ALONE))
    jobs = []
    for part in range(count):
        own = [c for c in sorted(classes) if int(hashlib.sha256(c.encode()).hexdigest(), 16) % count == part]
        own = "|".join(f"FullyQualifiedName~{c}." for c in own)
        jobs.append(start(f"(native!=true)&({own}){alone}", f"part{part}"))
    results = [finish(job, f"related-part{i}") for i, job in enumerate(jobs)]
    single = [n for n in sorted(parts.ALONE) if n.rpartition(".")[0] in classes]
    if single:
        results.append(finish(start("|".join(f"FullyQualifiedName={n}" for n in single), "alone"), "related-alone"))
    print(f"@@TOTAL related {C} {F} classes={len(classes)} ran={sum(r[1] for r in results)} "
          f"failed={sum(len(r[2]) for r in results)}")
    return int(any(r[0] for r in results))


def repeat(filter_, label, times):
    total = bad = 0
    per_test = {}
    for i in range(times):
        rc, ran, failed = finish(start(filter_, f"{label}{i}"), f"{label}#{i + 1}", 8)
        total += ran
        bad += bool(rc)
        for name, *_ in failed:
            per_test[name] = per_test.get(name, 0) + 1
    print(f"@@TOTAL {label} rounds={times} bad={bad} ran={total} {per_test}")
    return bad


S = RT / "Actors/ZLinkActorSessionManager.cs"
H = RT / "Host/ZLinkStandaloneActorRelocationRuntime.cs"
L, D, R = (RT / "Locations" / f"ZLinkLocationRuntime{s}.cs" for s in ("", ".Discarded", ".Recovery"))
KEEP = "                    renewingOwner == owner\n                    && outage is { Discarded: false }"
STEADY = "                discarded.Add(execution);\n        }\n        DiscardExecutionsOnLane(discarded"
MUTATIONS = {
    "ga-original-file": [(D, None, "D.base.txt")],
    "ga-drop-turn-does-not-fence": [(D, "                FenceReopeningOnLane(reopening);\n        var discarded",
                                     "                _ = reopening;\n        var discarded")],
    "ga-first-check-removed": [(D, "                if (IsOwnerReplacedOnLane(execution, recorded))\n                    FenceReopeningOnLane",
                                "                if (recorded is { OwnerId: null })\n                    FenceReopeningOnLane")],
    "ga-fenced-object-not-discarded": [(D, "                    if (reopening.Fenced)\n", "                    if (reopening.Fenced && execution is null)\n")],
    "na-source-always-retired": [(H, "        if (actorState.ContextInvalidated)\n        {\n            await RejectHeldRelocationFramesAsync",
                                  "        if (actorState is not null)\n        {\n            await RejectHeldRelocationFramesAsync")],
    "na-held-requests-not-answered": [(H, "        await RejectRelocationFramesAsync(actorState, source, frames).ConfigureAwait(false);\n    }",
                                       "        await Task.CompletedTask;\n    }")],
    "da-reply-failure-ends-cleanup": [(S, "                catch (Exception failure)\n                {\n                    // A lost reply",
                                       "                catch (Exception failure) when (failure is OutOfMemoryException)\n                {\n                    // A lost reply")],
    "da-original-file": [(S, None, "S.base.txt")],
    "da-failed-step-ends-cleanup": [(S, "await failures.CaptureAsync(DestroyNativeActorAsync).ConfigureAwait(false);",
                                     "await DestroyNativeActorAsync().ConfigureAwait(false);")],
    "2a-T-not-restarted": [(L, KEEP, KEEP.replace("renewingOwner == owner", "leaseOperationStartedAt < 0"))],
    "2b-new-claim-extends-T": [(L, KEEP + "\n                    && outage.Owner == owner\n",
                                "                    outage is { Discarded: false }\n")],
    "5a-new-token-keeps-steady-objects": [(D, STEADY, STEADY.replace("discarded.Add(execution);", "_ = execution;", 1))],
    "10-pending-write-ignored": [(R, "&& await isWriting(writer).ConfigureAwait(false)",
         "&& await isWriting(writer).ConfigureAwait(false)\n                        && !IsSteady(execution)")],
    "11-held-request-dropped": [(S, "? runtime.RejectHeldRelocationFramesAsync(state, source, onlyIfCapturing: true).AsTask()",
         "? Task.CompletedTask")],
    "13-fenced-source-reopens-its-queue": [(H, "            actorState.ExecutionStatus != ZLinkObjectExecutionStatus.OwnershipLost\n",
         "            actorState.ExecutionStatus >= 0\n")],
}


def apply(edits):
    saved = {}
    for path, old, new in edits:
        text = path.read_bytes().decode()
        saved.setdefault(path, text)
        if old is None:
            path.write_bytes((Path("scripts/ci/dls3") / new).read_bytes())
            continue
        if text.count(old) != 1:
            raise SystemExit(f"{path}: {text.count(old)} matches for {old!r}")
        path.write_bytes(text.replace(old, new).encode())
    return saved


def restore(saved):
    for path, text in saved.items():
        path.write_bytes(text.encode())


def build():
    r = subprocess.run(["dotnet", "build", PROJECT, "-c", C, "-f", F, "--no-restore", "-v", "q", "-clp:ErrorsOnly"],
                       capture_output=True, text=True)
    if r.returncode:
        print(r.stdout[-3000:])
    return r.returncode


def mutate(index, count):
    status = int(finish(start(NEW, "none"), "revert=none")[0] != 0)
    for name in list(MUTATIONS)[index::count]:
        saved = apply(MUTATIONS[name])
        began = time.time()
        if build():
            print(f"@@REVERT {name} BUILD FAILED")
            status = 1
        else:
            failed = finish(start(NEW, name), f"revert={name}", 30)[2]
            print(f"@@REVERT {name} {'caught' if failed else 'NO FAILED ASSERTION'} {time.time() - began:.0f}s", flush=True)
            status |= not failed
        restore(saved)
    return status


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "check":
        for edits in MUTATIONS.values():
            restore(apply(edits))
        print("reverts apply:", len(MUTATIONS))
    elif mode == "related":
        sys.exit(related())
    elif mode == "new":
        sys.exit(int(finish(start(NEW, "new"), "new")[0] != 0))
    elif mode == "stress":
        # Four processes at a time, so the repetition also runs under load.
        times, total, bad, per_test = int(sys.argv[2]), 0, 0, {}
        for i in range(0, times, 4):
            jobs = [start(FOCUS, f"s{i + k}") for k in range(min(4, times - i))]
            for k, job in enumerate(jobs):
                rc, ran, failed = finish(job, f"stress#{i + k + 1}", 5)
                total += ran
                bad += bool(rc)
                for name, *_ in failed:
                    per_test[name] = per_test.get(name, 0) + 1
        print(f"@@TOTAL stress {C} {F} rounds={times} bad={bad} ran={total} {per_test}")
        sys.exit(int(bad != 0))
    elif mode == "hang":
        # Why the Spot test does not end when the reopening Spot is not fenced.
        restore_later = apply(MUTATIONS["ga-original-file"])
        (TESTS / "Runtime/LocationRuntimeTests.RecoveryAdmission.cs").write_bytes(Path("scripts/ci/dls3/T.hang.txt").read_bytes())
        if build():
            sys.exit(1)
        subprocess.run(["dotnet", "tool", "install", "-g", "dotnet-dump"])
        subprocess.run(["dotnet", "tool", "install", "-g", "dotnet-stack"])
        tools = Path.home() / ".dotnet/tools"
        folder, process = start(LR + "NewOwnerToken_ReplacedWhileARelocatedSpotOpens", "hang")
        time.sleep(75)
        if process.poll() is None:
            found = subprocess.run(["pgrep", "-f", "testhost"], capture_output=True, text=True).stdout.split()
            print("@@HANGING", found)
            for pid in found[-2:]:
                subprocess.run([str(tools / "dotnet-dump"), "collect", "-p", pid, "-o", f"/tmp/h{pid}.dmp"])
                subprocess.run([str(tools / "dotnet-dump"), "analyze", f"/tmp/h{pid}.dmp", "-c", "dumpasync --fields", "-c", "exit"],
                               stdout=open(f"/tmp/h{pid}.txt", "w"), stderr=subprocess.STDOUT)
                text = open(f"/tmp/h{pid}.txt", errors="replace").read()
                print(text[:60000])
            process.kill()
        else:
            finish((folder, process), "hang")
    elif mode == "mutate":
        sys.exit(int(mutate(int(sys.argv[2]), int(sys.argv[3]))))
