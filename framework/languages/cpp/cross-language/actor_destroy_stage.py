# SPDX-License-Identifier: Elastic-2.0
"""Drive the actors through the shared file protocol and check provider/API evidence."""

import json
import os
from pathlib import Path
import select
import signal
import sys
import time
from urllib.parse import unquote


def expect(actual, expected, context):
    if actual != expected:
        raise ValueError(f"{context}: expected {expected!r}, got {actual!r}")


def event_diagnostics(event):
    fields = ("message", "errorClass", "errorKind", "causeClass", "causeKind",
              "causeMessage", "causeChain", "storeStatus", "errorCode",
              "errorCategory", "category", "kind", "reason")
    return " ".join(f"{key}={event[key]!r}" for key in fields
                    if key in event and event[key] is not None)


class Host:
    def __init__(self, root, run_id, role, control):
        self.prefix = root / f"{run_id}.{role}"
        self.events = Path(f"{self.prefix}.events")
        self.wire = Path(f"{self.prefix}.wire")
        self.command = control / f"{run_id}.{role}.command"
        self.run_id = run_id
        self.sequence = 0
        self.role = role

    def read(self):
        # A host can be appending the next line while this file is read.
        return self.rows(self.events) + self.rows(self.wire)

    def rows(self, path):
        lines = path.read_text(encoding="utf-8").split("\n")[:-1] if path.exists() else []
        prefix = f"actor-destroy|run={self.run_id}|"
        return [{key: unquote(value) for key, value in
                 (field.split("=", 1) for field in line[len(prefix):].split("|"))}
                for line in lines if line.startswith(prefix)]

    def wait(self, name, *, before=None, **fields):
        limit = time.monotonic() + 90
        while time.monotonic() < limit:
            events = self.read()
            for event in events:
                if event["event"] == "error":
                    raise ValueError(f"{self.role}: {event_diagnostics(event)}")
            for event in events:
                if event["event"] == name and all(event.get(k) == v for k, v in fields.items()):
                    return event
            if before is not None:
                host, terminal, match = before
                for row in events if host is self else host.read():
                    if row["event"] == "error":
                        raise ValueError(f"{host.role}: {event_diagnostics(row)}")
                    if row["event"] == terminal and all(row.get(k) == v for k, v in match.items()):
                        details = event_diagnostics(row)
                        raise ValueError(f"{host.role}: {terminal} before {name}: {details}")
            time.sleep(0.02)
        raise ValueError(f"{self.role}: timed out waiting for {name} {fields}")

    def send(self, command, *args):
        self.sequence += 1
        temporary = self.command.with_suffix(".next")
        temporary.write_text("\t".join((self.run_id, str(self.sequence), command, *args)) + "\n",
                             encoding="utf-8")
        temporary.replace(self.command)
        self.wait("ack", seq=str(self.sequence))

    def result(self, command, event, label, **fields):
        self.send(command, label)
        value = self.wait(event, label=label)
        diagnostics = event_diagnostics(value)
        for key, expected in fields.items():
            expect(value.get(key), expected, f"{self.role} {label} {key} {diagnostics}")
        return value

    def count(self, event, expected, *, after=0, **fields):
        actual = sum(row["event"] == event and int(row["timeUs"]) > after
                     and all(row.get(k) == v for k, v in fields.items())
                     for row in self.read())
        expect(actual, expected, f"{self.role} count {event}")


def snapshot(host, label):
    return {key: value for key, value in host.result("authority", "authority", label).items()
            if key not in ("event", "timeUs", "label")}


def event_name(row):
    # These events identify the request by label in all four hosts.
    return {
        ("destroyReturned", "retry"): "retryDestroyReturned",
        ("probeReturned", "pending-cas"): "pendingCasProbeReturned",
        ("probeHandled", "retry"): "retryProbeHandled",
        ("probeReturned", "post-commit"): "postCommitProbeReturned",
    }.get((row["event"], row.get("label")), row["event"])


def caller_order(fixture, caller):
    # One host appends its events in the order they happen; no clock is compared.
    names = [event_name(row) for row in caller.rows(caller.events)]
    for earlier, later in fixture["requiredCallerOrder"]:
        if earlier not in names or later not in names or names.index(earlier) >= names.index(later):
            raise ValueError(f"requiredCallerOrder: {earlier} must precede {later}")


def order(fixture, *hosts):
    observed = {}
    for host in hosts:
        for row in host.read():
            name = event_name(row)
            timestamp = int(row["timeUs"])
            observed[name] = min(observed.get(name, timestamp), timestamp)
    for earlier, later in fixture["requiredOrder"]:
        left, right = observed.get(earlier), observed.get(later)
        if left is None or right is None or left >= right:
            raise ValueError(f"requiredOrder: {earlier} must precede {later}")


def verify_ready(row, owner, run_id, fixture):
    expect(row["read"], "Found", "Ready authority")
    expect(row["owner"], f"actor-destroy-{owner}", "Ready owner")
    expect(row["actorId"], run_id, "Ready ActorId")
    expect(row["actorType"], "cross-lang-actor-destroy-type", "Ready Actor type")
    expect(row["spotKind"], "entry", "Ready Spot kind")
    if not row["spot"]:
        raise ValueError("Ready Actor has no Entry Spot")
    expected = fixture["wire"]["actorAuthorityPayload"]["Ready"]
    expect(row["state"], str(expected["object.state"]), "Ready state")
    expect(row["operationKind"], str(expected["operationKind"]), "Ready operation")


def verify_closing(row, ready, fixture):
    state = fixture["wire"]["actorAuthorityPayload"]["Closing"]
    expected = dict(ready, state=str(state["object.state"]), operationKind=str(state["operationKind"]))
    if row.get("version") == ready["version"]:
        raise ValueError("Closing must publish a new StoreVersion")
    expect(row, dict(expected, version=row.get("version")), "Closing authority")


def verify_new(caller, ready, fixture, expected_kind):
    result = caller.wait("getOrCreateReturned")
    diagnostics = event_diagnostics(result)
    expect(result["kind"], expected_kind, f"GetOrCreate result {diagnostics}")
    generation = result["generation"]
    if int(generation) <= int(ready["generation"]):
        raise ValueError(f"recreation must advance object generation: {ready['generation']} -> {generation}")
    replacement = snapshot(caller, "replacement")
    verify_ready(replacement, "caller", caller.run_id, fixture)
    expect(replacement["generation"], generation, "new authority generation")
    caller.result("find", "found", "replacement", generation=generation)
    caller.count("newFactoryStarted", 1)
    return replacement


def wire(host, ready, run_id, sent, *, after=0):
    all_rows = host.read()
    rows = [row for row in all_rows if int(row["timeUs"]) > after]
    expect(sum(row["event"] == "wireObserved" for row in all_rows), 1,
           f"{run_id} {host.role} transport observation")
    expect(sum(row["event"] == "replyRecognized" for row in all_rows), 1,
           f"{run_id} {host.role} reply recognition")
    commands = [row for row in rows if row["event"] == "command27Sent"]
    expect(len(commands), sent, "command 27 sends")
    expect(sum(row["event"] == "command27Reply" for row in rows), 0, "command 27 replies")
    for command in commands:
        for key in ("generation", "owner", "nodeGeneration", "ownerGeneration", "leaseGeneration"):
            expect(command[key], ready[key], f"command 27 {key}")
        expect(command["actorId"], run_id, "command 27 actor ID")
        expect(command["transportKind"], "0", "command 27 transport kind")
        expect(command["payloadBytes"], "0", "command 27 payload bytes")
        if int(command["correlation"]) == 0:
            raise ValueError("command 27 correlation is zero")


def verify_wire_readable(host):
    # The observer reports an error to both hosts, but wait() does not see one after its event.
    for row in host.rows(host.wire):
        if row["event"] == "error":
            raise ValueError(event_diagnostics(row))


def verify_release(caller, closing, expected, **wait):
    evidence = {
        "vClosing": ("version", closing["version"]),
        "invalidLeaseForOriginalOwnerToken": ("invalidLease", "true"),
        "ownerDescriptorState": ("descriptorCondition", "true"),
        "ownerCapacityRecord": ("capacityCondition", "true"),
        "missingIsolationMarker": ("isolationCondition", "true"),
    }
    release = caller.wait("releaseCommitted", **wait)
    fields = dict(evidence[condition] for condition in expected["conditions"])
    fields.update(membershipRemoved=str(expected["oldMembershipRemoved"]).lower(),
                  capacityDelta=str(expected["oldActiveActorCapacityDelta"]),
                  otherConditions=",".join(expected["otherConditions"]))
    for key, value in fields.items():
        expect(release.get(key), value, f"release batch {key}")
    caller.count("releaseCommitted", 1)


def verify_held_admission(caller, started, returned, owner_rid):
    events = caller.read()
    closed = {row["connection"]: int(row["timeUs"]) for row in events
              if row["event"] == "admissionDisconnected"}
    if not any(int(row["timeUs"]) <= started and closed.get(row["connection"], returned + 1) > returned
               for row in events if row["event"] == "admissionHeld"
               and row["sender"] == owner_rid and row["action"] == "hold"
               and row["reason"] == "admissionCheck"):
        raise ValueError("no connected route held A's ADMIT through the Destroy call")


def stop_owner(owner):
    pid = int(owner.wait("hostReady")["pid"])
    if pid <= 1:
        raise ValueError(f"invalid owner PID {pid}")
    # Keep the process identity and confirm exit before sampling its still-live lease.
    with os.fdopen(os.pidfd_open(pid), "rb") as process:
        signal.pidfd_send_signal(process.fileno(), signal.SIGKILL)
        waited = select.poll()
        waited.register(process, select.POLLIN)
        if not waited.poll(5000):
            raise ValueError(f"owner process {pid} did not exit")


def run(fixture, root, run_id, scenario, control, caller_language):
    owner = Host(root, run_id, "owner", control)
    caller = Host(root, run_id, "caller", control)
    case = dict(zip("abcdef", fixture["scenarios"]))
    case["admissionCheck"] = fixture["admissionCheck"]
    steps = [step["expect"] for step in case[scenario]["steps"]]
    owner.send("placement", "100")
    caller.send("placement", "0")
    owner.send("peer-placement", "0")
    owner.send("create")
    created = owner.wait("created")
    ready = snapshot(owner, "initial")
    verify_ready(ready, "owner", run_id, fixture)
    expect(created["generation"], ready["generation"], "initial generation")
    caller.result("find", "found", "initial", generation=ready["generation"])

    if scenario == "admissionCheck":
        caller.wait("admissionHeld")
        writes = [sum(row["event"] == "authorityWritten" for row in host.read())
                  for host in (owner, caller)]
        started = time.time_ns() // 1000
        result = caller.result("destroy", "destroyReturned", "admission",
                               kind=steps[0]["kind"])
        verify_held_admission(caller, started, int(result["timeUs"]), ready["owner"])
        expect(snapshot(caller, "after-admission-destroy"), ready, "admission authority")
        if caller_language == "node":
            # The Node host observes the binding call as well as transmitted frames.
            caller.count("submissionObserverReady", 1)
            caller.count("submissionRecognized", 1)
            caller.count("command27Submitted", steps[0]["command27Submissions"])
        for host, before in zip((owner, caller), writes):
            host.count("authorityWritten", before)
        caller.send("allow-admission")
        caller.wait("admissionAllowed")
        caller.send("peer")
        # An immediate return is compared with the same API deadline used by the host.
        if int(result["timeUs"]) >= int(caller.wait("destroyDeadline")["timeUs"]):
            raise ValueError("admission rejection reached the request deadline")
    elif scenario == "e":
        owner.send("hold-cas")
        owner.send("destroy", "fail")
        owner.wait("closingCasHeld", before=(owner, "failedDestroyReturned", {"label": "fail"}))
        expect(snapshot(owner, "cas-held"), ready, "held CAS authority")
        owner.count("closingCommitted", steps[0]["closingCommitsByA"])
        owner.result("probe", "probeReturned", "pending-cas", kind=steps[1]["kind"])
        owner.count("probeHandled", steps[1]["probeHandlerCallsForRequest"], label="pending-cas")
        owner.send("fail-cas")
        failed = owner.wait("failedDestroyReturned", label="fail")
        diagnostics = event_diagnostics(failed)
        expect(failed["kind"], steps[2]["kind"], f"failed Destroy result {diagnostics}")
        expect(failed.get("reason"), steps[2]["errorSource"],
               f"Closing CAS failure source {diagnostics}")
        expect(snapshot(owner, "cas-failed"), ready, "failed CAS authority")
        owner.count("closingCommitted", steps[2]["closingCommitsByA"])
        retry_probe = owner.result("probe", "probeReturned", "retry")
        diagnostics = event_diagnostics(retry_probe)
        expect(retry_probe["kind"] == steps[3]["kind"], steps[1]["retryable"],
               f"probe retry after Closing CAS failure {diagnostics}")
        expect(retry_probe["generation"], ready["generation"],
               f"retry probe generation {diagnostics}")
        owner.count("probeHandled", steps[3]["probeHandlerCallsForRequest"], label="retry")
        owner.send("hold-delete")
        owner.result("destroy", "destroyReturned", "retry", kind=str(steps[4]["value"]).lower())
        owner.wait("ownerDeleteHeld")
        verify_closing(snapshot(owner, "cas-retry"), ready, fixture)
        owner.result("probe", "probeReturned", "post-commit", kind=steps[5]["kind"])
        owner.count("probeHandled", 0, label="post-commit")
        owner.send("resume-delete")
        owner.wait("ownerDeleteCommitted")
        expect(snapshot(owner, "deleted"), {"read": "Missing"}, "retry Delete")
        owner.count("closingCommitted", steps[4]["closingCommitsByA"])
        owner.count("ownerDeleteCommitted", steps[6]["ownerDeleteCommitsByA"])
    else:
        caller.send("peer")
        owner.send("peer")
        if scenario in ("a", "d"):
            owner.send("placement", "0")
            caller.send("placement", "100")
            caller.send("peer-placement", "0")
        owner.send("hold-delete")
        accepted = steps[1 if scenario == "a" else 0]
        caller.result("destroy", "destroyReturned", "remote", kind=str(accepted["value"]).lower())
        owner.wait("ownerDeleteHeld")
        closing = snapshot(caller, "closing")
        verify_closing(closing, ready, fixture)
        owner.count("closingCommitted", 1)
        if scenario in ("a", "b"):
            caller.result("lease", "lease", "closing", kind=case[scenario]["given"]["ownerLease"])
        if scenario == "a":
            caller.result("find", "found", "closing", generation="none")
            caller.send("get-or-create")
            caller.wait("createObservedClosing", before=(caller, "getOrCreateReturned", {}))
            caller.send("pending-create")
            expect(caller.wait("createPending")["value"], "true", "GetOrCreate while Closing")
            caller.count("newFactoryStarted", 0)
        if scenario == "b":
            owner.result("destroy", "ownerDuplicateReturned", "duplicate",
                         kind=str(steps[0]["value"]).lower())
        if scenario in ("a", "b"):
            owner.count("ownerDeleteCommitted", 0)
            owner.send("resume-delete")
            owner.wait("ownerDeleteCommitted")
            owner.count("ownerDeleteCommitted",
                        steps[4 if scenario == "a" else 1]["ownerDeleteCommitsByA"])
            caller.count("releaseCommitted", 0)
        if scenario == "a":
            replacement = verify_new(caller, ready, fixture, steps[4]["value"]["getOrCreate"]["kind"])
            order(case["a"], owner, caller)
            wire(caller, ready, run_id, steps[4]["command27Sends"])
            print(f"{run_id}: PASS", flush=True)
            try:
                stale_begin = verify_stale(owner, caller, replacement, case["c"])
            except (ValueError, OSError, KeyError) as error:
                raise ValueError(f"c: {error}") from error
        if scenario == "b":
            expect(snapshot(caller, "deleted"), {"read": "Missing"}, "duplicate Delete")
            owner.count("closingCommitted", steps[1]["closingCommitsByA"])
            owner.wait("cleanup")
            owner.count("cleanup", steps[1]["cleanupCallsByA"])
        if scenario == "d":
            caller.result("lease", "lease", "before-exit", kind="valid")
            stop_owner(owner)
            caller.result("lease", "lease", "after-exit", kind="valid")
            expect(snapshot(caller, "after-exit"), closing, "authority after exit")
            caller.send("wait-lease-expired")
            caller.wait("ownerLeaseExpired")
            caller.result("find", "found", "expired", generation="none")
            expect(snapshot(caller, "expired"), closing, "Find preserves expired authority")
            caller.count("releaseCommitted", 0)
            caller.send("get-or-create")
            verify_release(caller, closing, steps[4]["releaseBatch"],
                           before=(caller, "getOrCreateReturned", {}))
            verify_new(caller, ready, fixture, steps[5]["value"]["getOrCreate"]["kind"])
            owner.count("ownerDeleteCommitted", steps[4]["ownerDeleteCommitsByA"])
        if scenario == "f":
            caller.wait("callerObservedClosingWithValidLease")
            owner.send("end-lease")
            owner.wait("ownerLeaseEnded")
            expect(snapshot(caller, "lease-ended"), closing, "authority after lease end")
            caller.count("releaseCommitted", steps[1]["releaseCommitsByB"])
            caller.result("destroy", "destroyReturned", "retry",
                          kind=str(steps[2]["value"]).lower())
            # Destroy starts the release; the contract does not order its commit with the return.
            caller_order(case["f"], caller)
            verify_release(caller, closing, steps[2]["releaseBatch"])
            owner.count("ownerLeaseEnded", 1)
            caller.count("ownerLeaseEnded", 0)
            expect(snapshot(caller, "released"), {"read": "Missing"}, "release removes authority")
            owner.count("ownerDeleteCommitted", steps[2]["ownerDeleteCommitsByA"])

    if scenario != "d":
        owner.send("finish")
    caller.send("finish")
    if scenario != "admissionCheck":
        # Count again after finish so that a late duplicate commit fails too.
        owner.count("ownerDeleteCommitted", 0 if scenario in ("d", "f") else 1)
        caller.count("releaseCommitted", 1 if scenario in ("d", "f") else 0)
    if scenario == "a":
        try:
            for host, step in zip((caller, owner), case["c"]["steps"][1:3]):
                wire(host, replacement, run_id, step["expect"]["command27Sends"],
                     after=stale_begin)
        except (ValueError, OSError, KeyError) as error:
            raise ValueError(f"c: {error}") from error
    else:
        order(case[scenario], owner, caller)
    if scenario not in ("a", "e"):
        wire(caller, ready, run_id, steps[0].get("command27Sends", 1))
        if scenario == "b":
            owner.count("command27Sent", 0)
    verify_wire_readable(caller)
    print(f"{run_id}{' c' if scenario == 'a' else ''}: PASS", flush=True)


def verify_stale(owner, caller, replacement, case):
    owner.result("find", "found", "replacement", generation=replacement["generation"])
    owner.send("peer")
    started = time.time_ns() // 1000
    for host, step in zip((caller, owner), case["steps"][1:3]):
        host.result("destroy", "destroyReturned", "stale", kind=step["expect"]["kind"])
    caller.result("find", "found", "after-stale", generation=replacement["generation"])
    caller.result("probe", "probeReturned", "after-stale", kind="return",
                  generation=replacement["generation"])
    caller.count("probeHandled", 1, label="after-stale")
    expect(snapshot(caller, "after-stale"), replacement, "stale Destroy authority")
    for host, step in zip((caller, owner), case["steps"][1:3]):
        host.count("authorityWritten", step["expect"]["authorityWrites"], after=started)
    return started


if __name__ == "__main__":
    fixture_path, root, run_id, scenario, control, caller_language = sys.argv[1:]
    try:
        run(json.loads(Path(fixture_path).read_text(encoding="utf-8")), Path(root),
            run_id, scenario, Path(control), caller_language)
    except ValueError as error:
        print(f"{run_id}: {error}", file=sys.stderr)
        sys.exit(2)
    except (OSError, KeyError) as error:
        sys.exit(f"{run_id}: {error}")
