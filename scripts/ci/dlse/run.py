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
OUT = Path(os.environ["RUNNER_TEMP"]) / "dlse"
NS = "{http://microsoft.com/schemas/VisualStudio/TeamTest/2010}"
LR = "FullyQualifiedName~LocationRuntimeTests."
NEW = "|".join([LR + "Recovery_", LR + "NewOwnerToken_", LR + "LateRenewal_", LR + "Discarding",
                LR + "SecondOutage_AfterDiscard", "FullyQualifiedName~PausedSerialExecutionTests",
                "FullyQualifiedName~HeldWorkResumeTests"])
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
    words = re.compile("Location|Lease|Recovery|Outage|Authority|Discard|Held|Resume|SerialExecution|Relocat|StreamDiagnostic")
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


L, D, R = (RT / "Locations" / f"ZLinkLocationRuntime{s}.cs" for s in ("", ".Discarded", ".Recovery"))
KEEP = "                    renewingOwner == owner\n                    && outage is { Discarded: false }"
SAME = "                if (HasSameContent(recorded, stored, owner))\n                    break;"
STEADY = "                discarded.Add(execution);\n        }\n        DiscardExecutionsOnLane(discarded"
MUTATIONS = {
    "1a-gate-without-deadline": [
        (L, "is { RecoveryOwner: not null, AdmissionExpired: true };", "is { RecoveryOwner: not null };")],
    "1b-late-deadline-not-recorded": [
        (L, "                ScheduleOwnerDeadlinesOnLane();\n                var owner = RequireOwnerTokenOnLane();",
         "                var owner = RequireOwnerTokenOnLane();")],
    "2a-T-not-restarted": [
        (L, KEEP, KEEP.replace("renewingOwner == owner", "leaseOperationStartedAt < 0"))],
    "2b-new-claim-extends-T": [
        (L, KEEP + "\n                    && outage.Owner == owner\n",
         "                    outage is { Discarded: false }\n")],
    "3a-compare-version-only": [
        (R, SAME, "                if (stored?.StoreVersion != preserved.StoreVersion)\n"
                  "                    return RecoveryDecision.OwnerChanged;\n" + SAME)],
    "3b-difference-is-final-while-closing": [
        (R, "return steady ? RecoveryDecision.OwnerChanged", "return steady || !steady ? RecoveryDecision.OwnerChanged")],
    "3c-close-not-resumed": [
        (R, "if (execution is ZLinkSpotActivation { IsDisposed: false })",
         "if (execution is ZLinkSpotActivation { IsDisposed: true })")],
    "3d-older-read-replaces-record": [
        (R, "await apply(execution, stored, recorded.StoreVersion)", "await apply(execution, stored, null)")],
    "4a-open-aggregate-ignored": [
        (R, "            is { HasOpenAggregate: true }\n                or { Relocation", "            is { Relocation")],
    "4b-aborted-relocation-counts-as-open": [
        (R, "            && execution is ZLinkActorRuntimeState actor\n            && IsRelocationLifecycleOwned(actor);",
         "            && execution is ZLinkActorRuntimeState;")],
    "5a-new-token-keeps-steady-objects": [
        (D, STEADY, STEADY.replace("discarded.Add(execution);", "_ = execution;", 1))],
    "5b-reopened-object-not-judged": [
        (D, "        recorded is not null\n        && _heartbeatCts is not null",
         "        recorded is not null\n        && _heartbeatCts is null")],
    "5c-confirmed-object-keeps-old-token": [
        (D, "        outage?.RequireReplacement();\n", "")],
    "6-no-discard-warning": [
        (D, "        if (reported.Length != 0)", "        if (reported.Length < 0)")],
    "7-resumed-turn-keeps-its-lane": [
        (RT / "Execution/ZLinkSerialExecutionQueue.cs", "            if (!unstartedLifecycle && !item.ReservationHeld)\n",
         "            if (!unstartedLifecycle && !item.ReservationHeld && item.Lane < 0)\n")],
    "8a-first-message-spot-not-closed": [
        (D, "                spot.StartsClosed = true;\n", "")],
    "8b-started-turn-cannot-resume": [
        (RT / "Spots/ZLinkSpotActivation.cs", "? ZLinkObjectExecutionStatus.Settling",
         "? ZLinkObjectExecutionStatus.OwnershipLost")],
    "9-member-of-moving-shell-kept": [
        (D, "actor.Activation is { ExecutionMode: ZLinkUserSpotExecutionMode.SpotWide } parent",
         "actor.Activation is { } parent")],
    "10-pending-write-ignored": [
        (R, "&& await isWriting(writer).ConfigureAwait(false)",
         "&& await isWriting(writer).ConfigureAwait(false)\n                        && !IsSteady(execution)")],
    "11-held-request-dropped": [
        (RT / "Actors/ZLinkActorSessionManager.cs", "? runtime.RejectHeldRelocationFramesAsync(state, source, onlyIfCapturing: true).AsTask()",
         "? Task.CompletedTask")],
    "13-fenced-source-reopens-its-queue": [
        (RT / "Host/ZLinkStandaloneActorRelocationRuntime.cs", "== ZLinkObjectExecutionStatus.OwnershipLost\n                    && actorState.NativeActorRef is { } source",
         "< 0\n                    && actorState.NativeActorRef is { } source")],
    "12-discarded-outage-refuses-moves": [
        (L, "if (GetHealthSnapshot().StoreOutage is { Discarded: false })\n            throw",
         "if (GetHealthSnapshot().StoreOutage is not null)\n            throw")],
}


def apply(edits):
    saved = {}
    for path, old, new in edits:
        text = path.read_bytes().decode()
        saved.setdefault(path, text)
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
    elif mode == "repeat":
        sys.exit(min(1, repeat(NEW, "new", 20) + repeat(STREAM, "stream", 20)))
    elif mode == "probe":
        for i in range(5):
            finish(start(LR + "Probe_", f"probe{i}"), f"probe#{i + 1}")
    elif mode == "stress":
        total = bad = 0
        for i in range(int(sys.argv[2])):
            jobs = [start(LR + "NewOwnerToken_", f"s{i}-{k}") for k in range(4)]
            for k, job in enumerate(jobs):
                rc, ran, _ = finish(job, f"stress#{i}-{k}", 5)
                total += ran
                bad += bool(rc)
        print(f"@@TOTAL stress processes={4 * int(sys.argv[2])} bad={bad} ran={total}")
        sys.exit(int(bad != 0))
    elif mode == "only":
        rc = 0
        for i in range(int(sys.argv[2])):
            rc |= finish(start(NEW, f"only{i}"), f"only#{i + 1}")[0]
        sys.exit(int(rc != 0))
    elif mode == "named":
        for name in list(MUTATIONS):
            if name not in sys.argv[2:]:
                del MUTATIONS[name]
        sys.exit(int(mutate(0, 1)))
    elif mode == "mutate":
        sys.exit(int(mutate(int(sys.argv[2]), int(sys.argv[3]))))
    elif mode == "stream-base":
        base = Path("scripts/ci/dlse/Stream.base.txt").read_bytes()
        (TESTS / "Runtime/StreamDiagnosticDeliveryTests.cs").write_bytes(base)
        if build():
            sys.exit(1)
        repeat(STREAM, "stream-base", 20)
