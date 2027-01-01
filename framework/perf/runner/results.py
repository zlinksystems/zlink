"""Canonical histogram and owner aggregation; no averaging of process percentiles."""
from __future__ import annotations

import copy
import hashlib
import json
import math
from pathlib import Path

BOUNDS = json.loads((Path(__file__).resolve().parents[1] / "schema/histogram-bounds.json").read_text())
OUTCOMES = ("sent", "completed", "failed", "timeout", "cancelled", "inflightAtEnd")
MAX_U64 = 18446744073709551615
NULL_REASON_CODES = {
    "NOT_APPLICABLE", "PUBLIC_OBSERVATION_UNSUPPORTED", "RUNTIME_METRIC_UNSUPPORTED", "CLOCK_DOMAIN_UNVERIFIED",
    "NO_SAMPLES", "HISTOGRAM_OVERFLOW", "ZERO_DENOMINATOR", "MULTIPLE_OWNERS", "PHASE_NOT_STARTED", "COLLECTION_FAILED",
}


def null_reason(code: str, reason: str, owner: str | None = None, lower_bound_ms: float | None = None) -> dict:
    return {"code": code, "reason": reason, "owner": owner or "perf/runner", "lowerBoundMs": lower_bound_ms}


def u64(value: str) -> int:
    if not isinstance(value, str) or not value.isascii() or not value.isdecimal() or str(int(value)) != value:
        raise ValueError("SchemaMismatch: noncanonical U64")
    integer = int(value)
    if integer > MAX_U64:
        raise ValueError("SchemaMismatch: U64 overflow")
    return integer


def count_text(value: int) -> str:
    if not 0 <= value <= MAX_U64:
        raise ValueError("SchemaMismatch: aggregate count overflow")
    return str(value)


def histogram_merge(values: list[dict]) -> dict:
    if not values:
        raise ValueError("CollectionFailure: no histogram owners")
    result = {"unit": "ms", "ticksUnit": "ns", "bounds": BOUNDS, "counts": ["0"] * len(BOUNDS),
              "overflow": "0", "count": "0", "sumNs": "0", "maxNs": None,
              "percentileMethod": "nearest-rank-bucket-upper-bound-capped-by-max"}
    for value in values:
        if any(value[key] != result[key] for key in ("unit", "ticksUnit", "bounds", "percentileMethod")):
            raise ValueError("SchemaMismatch: histogram units, bounds or percentile method differ")
        if len(value["counts"]) != len(BOUNDS) or sum(map(u64, value["counts"])) + u64(value["overflow"]) != u64(value["count"]):
            raise ValueError("SchemaMismatch: histogram count does not reconcile")
        if not isinstance(value["sumNs"], str) or not value["sumNs"].isascii() or not value["sumNs"].isdecimal() or str(int(value["sumNs"])) != value["sumNs"]:
            raise ValueError("SchemaMismatch: sumNs is not arbitrary-precision decimal text")
        result["counts"] = [count_text(u64(a) + u64(b)) for a, b in zip(result["counts"], value["counts"])]
        for key in ("count", "overflow"):
            result[key] = count_text(u64(result[key]) + u64(value[key]))
        result["sumNs"] = str(int(result["sumNs"]) + int(value["sumNs"]))
        if value["maxNs"] is not None:
            result["maxNs"] = str(max(u64(value["maxNs"]), u64(result["maxNs"] or "0")))
        elif u64(value["count"]):
            raise ValueError("SchemaMismatch: nonempty histogram has null max")
    return result


def export_latency(histogram: dict, prefix: str, histogram_key: str, metrics: dict, reasons: dict) -> None:
    count = u64(histogram["count"])
    for suffix in ("meanMs", "p50Ms", "p95Ms", "p99Ms", "maxMs"):
        pointer = "/metrics/" + prefix + "." + suffix
        reasons.pop(pointer, None)
        value = None
        if count:
            if suffix == "meanMs":
                value = int(histogram["sumNs"]) / count / 1e6
            elif suffix == "maxMs":
                value = u64(histogram["maxNs"]) / 1e6
            else:
                rank = (int(suffix[1:3]) * count + 99) // 100
                cumulative = 0
                for bound, bucket in zip(BOUNDS, histogram["counts"]):
                    cumulative += u64(bucket)
                    if cumulative >= rank:
                        value = min(bound, u64(histogram["maxNs"]) / 1e6)
                        break
        metrics[prefix + "." + suffix] = value
        if value is None:
            reasons[pointer] = null_reason("NO_SAMPLES" if not count else "HISTOGRAM_OVERFLOW",
                                           "No successful samples." if not count else "Nearest rank is above the final bucket.",
                                           "perf/README.ko.md §15.3", BOUNDS[-1] if count else None)
    pointer = "/histograms/" + histogram_key + "/maxNs"
    reasons.pop(pointer, None)
    if not count:
        reasons[pointer] = null_reason("NO_SAMPLES", "No successful samples.")


def write_json(path: Path, value: object) -> None:
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False, allow_nan=False)
        stream.write("\n")


def sequence_ranges(value: object, where: str) -> list[tuple[int, int]]:
    """A §15.4 Range[]: canonical U64 text, both ends inclusive, ascending, maximal (never overlapping or adjacent)."""
    if not isinstance(value, list):
        raise ValueError(f"SchemaMismatch: {where} is not a range list")
    parsed: list[tuple[int, int]] = []
    for item in value:
        first, last = u64(item["first"]), u64(item["last"])
        if first > last or (parsed and first <= parsed[-1][1] + 1):
            raise ValueError(f"SchemaMismatch: {where} ranges are not ascending maximal intervals")
        parsed.append((first, last))
    return parsed


def range_size(ranges: list[tuple[int, int]]) -> int:
    return sum(last - first + 1 for first, last in ranges)


def range_intersection_size(left: list[tuple[int, int]], right: list[tuple[int, int]]) -> int:
    total = i = j = 0
    while i < len(left) and j < len(right):
        low, high = max(left[i][0], right[j][0]), min(left[i][1], right[j][1])
        if low <= high:
            total += high - low + 1
        if left[i][1] < right[j][1]:
            i += 1
        else:
            j += 1
    return total


def ranges_are_subset(subset: list[tuple[int, int]], superset: list[tuple[int, int]]) -> bool:
    """Return whether every inclusive sequence interval in subset is covered by superset."""
    index = 0
    for first, last in subset:
        while index < len(superset) and superset[index][1] < first:
            index += 1
        if index == len(superset) or superset[index][0] > first or superset[index][1] < last:
            return False
    return True


def read_sequences(cell: Path, name: str, config: dict, keys: tuple[str, ...]) -> tuple[dict, dict]:
    value = json.loads((cell / name).read_text())
    if (any(value.get(key) != config[key] for key in ("runId", "cellId")) or value.get("resetSeq") != "1"
            or value.get("phase") != "measured"):
        raise ValueError(f"SchemaMismatch: {name} identity differs from the measured epoch")
    return value, {key: sequence_ranges(value[key], f"{name}/{key}") for key in keys}


def _json_pointer_value(document: dict, pointer: str) -> object:
    if not isinstance(pointer, str) or not pointer.startswith("/"):
        raise ValueError(f"SchemaMismatch: null reason key {pointer!r} is not a JSON pointer")
    value = document
    for raw_segment in pointer[1:].split("/"):
        segment = ""
        index = 0
        while index < len(raw_segment):
            if raw_segment[index] != "~":
                segment += raw_segment[index]
                index += 1
                continue
            if index + 1 >= len(raw_segment) or raw_segment[index + 1] not in "01":
                raise ValueError(f"SchemaMismatch: null reason key {pointer!r} has an invalid JSON pointer escape")
            segment += "~" if raw_segment[index + 1] == "0" else "/"
            index += 2
        if isinstance(value, dict) and segment in value:
            value = value[segment]
        elif isinstance(value, list) and segment.isascii() and segment.isdecimal() and str(int(segment)) == segment and int(segment) < len(value):
            value = value[int(segment)]
        else:
            raise ValueError(f"SchemaMismatch: null reason key {pointer!r} does not resolve")
    return value


def _validate_null_reasons(name: str, original: dict) -> None:
    if not isinstance(original.get("nullReasons"), dict):
        raise ValueError(f"SchemaMismatch: {name} nullReasons is not an object")
    for pointer, reason in original["nullReasons"].items():
        if not isinstance(reason, dict) or "lowerBoundMs" not in reason:
            raise ValueError(f"SchemaMismatch: {name} null reason {pointer} has no lowerBoundMs")
        code = reason.get("code")
        if not isinstance(code, str) or code not in NULL_REASON_CODES:
            raise ValueError(f"SchemaMismatch: {name} null reason {pointer} has an unrecognized code")
        if _json_pointer_value(original, pointer) is not None:
            raise ValueError(f"SchemaMismatch: {name} null reason {pointer} does not point to null")


def fanout_aggregate(cell: Path, config: dict, originals: dict, owners: list[str], metrics: dict, histograms: dict, reasons: dict) -> dict:
    """§15.4 PS: intersect each subscriber's first receipts with the publisher's window-success set.
    owners[0] is the publisher original (already the metrics template); the rest are the subscribers."""
    publisher_file, subscriber_files = owners[0], owners[1:]
    publisher = originals[publisher_file]
    _, published = read_sequences(cell, "publisher-sequences.json", config, ("attemptedRanges", "windowSuccessRanges"))
    attempted = published["attemptedRanges"]
    window_success = published["windowSuccessRanges"]
    if not ranges_are_subset(window_success, attempted):
        raise ValueError("SchemaMismatch: publisher window-success ranges are not a subset of attempted ranges")
    in_window = range_size(window_success)
    counts = {key: u64(publisher["metrics"]["messages." + key]) for key in
              ("sent", "publishedInWindow", "failed", "timeout", "cancelled", "inflightAtEnd")}
    if counts["publishedInWindow"] != in_window:
        raise ValueError("SchemaMismatch: publisher window-success counter differs from its success ranges")
    if counts["sent"] != range_size(attempted):
        raise ValueError("SchemaMismatch: publisher sent differs from its attempted range")
    if counts["sent"] != counts["publishedInWindow"] + counts["failed"] + counts["timeout"] + counts["cancelled"] + counts["inflightAtEnd"]:
        raise ValueError("SchemaMismatch: publish cohort does not reconcile")
    if len(subscriber_files) != config["subscriberCount"]:
        raise ValueError("CollectionFailure: subscriber originals differ from the configured subscriber count")
    per_subscriber: dict[str, dict] = {}
    subscriber_ids: set[int] = set()
    for name in subscriber_files:
        original = originals[name]
        role_instance = original.get("roleInstance")
        if original.get("role") != "subscriber" or type(role_instance) is not int or role_instance < 0:
            raise ValueError(f"SchemaMismatch: {name} does not identify a subscriber role instance")
        if role_instance in subscriber_ids:
            raise ValueError(f"SchemaMismatch: {name} duplicates subscriber roleInstance {role_instance}")
        subscriber_ids.add(role_instance)
        document, received = read_sequences(cell, f"subscriber-{role_instance}-sequences.json", config, ("windowRanges",))
        if type(document.get("subscriberId")) is not int or document["subscriberId"] != role_instance:
            raise ValueError(f"SchemaMismatch: {name} subscriberId differs from its original roleInstance")
        duplicates = u64(document["duplicateEvents"])
        if duplicates != u64(original["metrics"]["fanout.duplicateEvents"]):
            raise ValueError(f"SchemaMismatch: {name} duplicate count differs between original and sequence file")
        delivered_window = range_intersection_size(received["windowRanges"], window_success)
        per_subscriber[name] = {
            "subscriberId": role_instance, "deliveredInWindow": delivered_window,
            "outOfCohortEvents": range_size(received["windowRanges"]) - delivered_window,
            "duplicateEvents": duplicates, "measuredSeconds": original["window"]["measuredSeconds"]}
    total = lambda key: sum(entry[key] for entry in per_subscriber.values())  # noqa: E731
    for key, value in (("subscriberCount", len(per_subscriber)), ("deliveredInWindow", total("deliveredInWindow")),
                       ("duplicateEvents", total("duplicateEvents")), ("outOfCohortEvents", total("outOfCohortEvents"))):
        metrics["fanout." + key] = count_text(value)
        reasons.pop("/metrics/fanout." + key, None)
    metrics["fanout.publishOpsPerSec"] = in_window / publisher["window"]["measuredSeconds"]
    metrics["fanout.deliveryOpsPerSec"] = sum(e["deliveredInWindow"] / e["measuredSeconds"] for e in per_subscriber.values())
    for key in ("publishOpsPerSec", "deliveryOpsPerSec"):
        reasons.pop("/metrics/fanout." + key, None)
    if in_window:
        metrics["fanout.deliveryRatio"] = min(e["deliveredInWindow"] / in_window for e in per_subscriber.values())
        reasons.pop("/metrics/fanout.deliveryRatio", None)
    else:
        metrics["fanout.deliveryRatio"] = None
        reasons["/metrics/fanout.deliveryRatio"] = null_reason("ZERO_DENOMINATOR", "The publisher has no window-success publish.",
                                                               "perf/README.ko.md §15.4")
    # Delivery latency needs a verified shared clock domain; the subscribers' originals carry the reason (§15.2).
    first = originals[subscriber_files[0]]["nullReasons"]
    for suffix in ("meanMs", "p50Ms", "p95Ms", "p99Ms", "maxMs"):
        pointer = "/metrics/fanout.deliveryLatency." + suffix
        metrics["fanout.deliveryLatency." + suffix] = None
        reasons[pointer] = first[pointer]
    histograms["fanoutDeliveryLatencyMs"] = None
    reasons["/histograms/fanoutDeliveryLatencyMs"] = first["/histograms/fanoutDeliveryLatencyMs"]
    return per_subscriber


def _cell_status(issues: list[dict]) -> str:
    return (
        "unsupported" if any(issue["code"] == "PublicContractMismatch" for issue in issues) else
        "invalid" if any(
            issue["code"] in ("InvalidSetup", "SchemaMismatch", "OwnedProcessFailure")
            for issue in issues
        ) else "failed" if issues else "valid"
    )


def _process_provenance(name: str, value: dict, binding: dict | None,
                        loaded_core_hashes: dict[str, list[str]] | None) -> dict:
    provenance = {}
    if "gc" in value["provenance"]:
        provenance["gc"] = value["provenance"]["gc"]
    if binding is not None and loaded_core_hashes is not None:
        hashes = sorted(set(loaded_core_hashes.get(name.removesuffix(".json"), [])))
        if hashes:
            provenance["loadedCoreSha256"] = hashes[0] if len(hashes) == 1 else hashes
    return {"provenance": provenance} if provenance else {}


def aggregate(cell: Path, config: dict, client_files: list[str], server_files: list[str], issues: list[dict], owners: list[str],
              aggregation: str = "echo", binding: dict | None = None,
              loaded_core_hashes: dict[str, list[str]] | None = None, deferred: bool = False, setup_seconds: float | None = None) -> dict:
    originals = {}
    templates = {}
    for name in client_files + server_files:
        try:
            value = json.loads((cell / name).read_text())
            if value["schemaVersion"] != 2 or any(value[key] != config[key] for key in ("runId", "cellId", "configHash")):
                raise ValueError("SchemaMismatch: original identity differs")
            templates[name] = value
            if value["resetSeq"] != "1" or value["phase"] != "complete":
                raise ValueError("PhaseMismatch: original has no completed measured reset epoch")
            seconds = value["window"]["measuredSeconds"]
            if not isinstance(seconds, (float, int)) or not math.isfinite(seconds) or seconds <= 0:
                raise ValueError("SchemaMismatch: no finite positive owner window")
            if not math.isclose(seconds, (int(value["window"]["endTicks"]) - int(value["window"]["startTicks"])) / 1e9, rel_tol=0, abs_tol=1e-9):
                raise ValueError("SchemaMismatch: owner monotonic window disagrees with seconds")
            for group in ("metrics", "histograms"):
                for key, item in value[group].items():
                    if item is None and not value["nullReasons"].get(f"/{group}/{key}", {}).get("reason"):
                        raise ValueError("SchemaMismatch: null has no reason")
            _validate_null_reasons(name, value)
            originals[name] = value
        except (OSError, KeyError, ValueError, TypeError) as error:
            issues.append({"code": "SchemaMismatch" if str(error).startswith("SchemaMismatch:") else "CollectionFailure",
                           "message": str(error), "sourceFile": name})
    selected = [originals[name] for name in owners if name in originals]
    ps = aggregation == "fanout-sequences"
    delivery: dict = {}
    for name, value in templates.items():
        observed_errors = {key: value["metrics"][key] for key in ("errors.byKind", "errors.harness", "errors.language")}
        if value["resetSeq"] != "1" and any(observed_errors.values()):
            issues.append({"code": "PreMeasurementFailure", "message": "Setup/warmup errors: " + json.dumps(observed_errors, sort_keys=True),
                           "sourceFile": name, "resetSeq": value["resetSeq"], "errorCounts": observed_errors})
    if len(selected) != len(owners):
        issues.append({"code": "CollectionFailure", "message": "Missing primary owner original.", "sourceFile": ",".join(owners)})
    template = selected[0] if selected else next(iter(templates.values()), {})
    metrics = copy.deepcopy(template.get("metrics", {}))
    histograms = copy.deepcopy(template.get("histograms", {}))
    reasons = {key: copy.deepcopy(value) for key, value in (selected[0]["nullReasons"].items() if selected else [])
               if key.startswith(("/metrics/", "/histograms/"))}
    if not selected:
        for group, values in (("metrics", metrics), ("histograms", histograms)):
            for key in values:
                if group == "metrics" and key.startswith("errors."):
                    continue
                values[key] = None
                reasons[f"/{group}/{key}"] = null_reason("PHASE_NOT_STARTED", "No completed measured owner window is available.")
    if selected:
        try:
            if ps:
                delivery = fanout_aggregate(cell, config, originals, owners, metrics, histograms, reasons)
            else:
                for owner in selected:
                    counts = {key: u64(owner["metrics"]["messages." + key]) for key in OUTCOMES}
                    if counts["sent"] != sum(value for key, value in counts.items() if key != "sent"):
                        raise ValueError("SchemaMismatch: echo cohort does not reconcile")
                    if u64(owner["histograms"]["latencyMs"]["count"]) != counts["completed"]:
                        raise ValueError("SchemaMismatch: successful count and histogram differ")
                for key in OUTCOMES:
                    metrics["messages." + key] = count_text(sum(u64(value["metrics"]["messages." + key]) for value in selected))
                key = "latencyMs"
                histograms[key] = histogram_merge([value["histograms"][key] for value in selected])
                export_latency(histograms[key], "latency", key, metrics, reasons)
                metrics["throughput.kops"] = sum(u64(value["metrics"]["messages.completed"]) / value["window"]["measuredSeconds"] / 1000 for value in selected)
            participants = [value for name, value in originals.items() if name in server_files or name in owners]
            for direction in ("request", "send", "reply", "event"):
                for group in ("applicationMessages", "applicationPayloadBytes"):
                    key = group + "." + direction
                    metrics[key] = count_text(sum(u64(value["metrics"][key]) for value in participants))
            for key in ("throughput.messagesPerSec", "throughput.megabytesPerSec"):
                metrics[key] = sum(value["metrics"][key] for value in participants)
            for family in ("errors.byKind", "errors.harness", "errors.language"):
                combined = {}
                for value in selected:
                    for key, count in value["metrics"][family].items():
                        combined[key] = count_text(u64(combined.get(key, "0")) + u64(count))
                metrics[family] = combined
            if owners == client_files:  # CS: the connector pool belongs to the client owners
                for key in ("requested", "connected", "failed"):
                    metrics["connections." + key] = count_text(sum(u64(value["metrics"]["connections." + key]) for value in selected))
            if len(selected) > 1 and not ps:
                metrics["load.inflight.max"] = None
                reasons["/metrics/load.inflight.max"] = null_reason(
                    "MULTIPLE_OWNERS", "Separate process maxima have no verified simultaneous global observation; see owner originals.")
                metrics["load.inflight.mean"] = None
                reasons["/metrics/load.inflight.mean"] = null_reason(
                    "MULTIPLE_OWNERS", "Separate process means have no verified common measurement window; see owner originals.")
            for name, original in originals.items():
                if any(original["metrics"][key] for key in ("errors.byKind", "errors.harness", "errors.language")):
                    issues.append({"code": "PublicOrApplicationFailure", "message": "See original error namespaces and firstErrors evidence.", "sourceFile": name})
            for key in ("failed", "timeout", "cancelled"):
                if u64(metrics["messages." + key]):
                    issues.append({"code": "EchoOutcomeFailure", "message": key + "=" + metrics["messages." + key], "sourceFile": ",".join(owners)})
            for key in ("process.cpuPercent", "process.rssMb", "process.allocatedMb", "gc.gen0", "gc.gen1", "gc.gen2"):
                metrics[key] = None
                reasons["/metrics/" + key] = null_reason(
                    "MULTIPLE_OWNERS", "Resource observations belong to individual processes; see processes and originals.")
        except (KeyError, TypeError, ValueError, OverflowError) as error:
            issues.append({"code": "CounterOverflow" if "overflow" in str(error) else "SchemaMismatch",
                           "message": str(error), "sourceFile": ",".join(owners)})
    seconds = selected[0]["window"]["measuredSeconds"] if len(selected) == 1 else None
    if seconds is None:
        reasons["/measuredSeconds"] = null_reason("MULTIPLE_OWNERS" if len(selected) > 1 else "COLLECTION_FAILED",
                                                   "A single primary owner window is not available.")
    if not ps:
        reasons["/aggregation/fanoutDeliveryRateMethod"] = null_reason("NOT_APPLICABLE", "Request baseline has no fanout.")
    status = _cell_status(issues)
    if not issues and not u64(metrics.get("messages.publishedInWindow" if ps else "messages.completed", "0")):
        status = "invalid"
        issues.append({"code": "ZeroDenominator" if ps else "NoCompletedEcho",
                       "message": "No window publish success." if ps else "No window echo success.", "sourceFile": ",".join(owners)})
    shutdown_by_source, shutdown_by_pid = _load_cleanup_shutdown_durations(cell)

    def _shutdown_fields(source_file: str, pid: object) -> dict:
        if source_file in shutdown_by_source:
            return {"shutdownDurationMs": shutdown_by_source[source_file]}
        if isinstance(pid, int) and pid in shutdown_by_pid:
            return {"shutdownDurationMs": shutdown_by_pid[pid]}
        return {}

    result = {
        "schemaVersion": 2, **{key: config[key] for key in ("runId", "cellId", "configHash", "scenario")},
        "language": config["language"], "configFile": "config.json", "endpointsFile": "endpoints.json",
        "status": status, "baselineEligible": status == "valid" and config.get("diagnostics", "Off") == "Off"
            and config.get("packageSource", "published") == "published", "reasons": issues,
        "metricOwners": owners, "ownerWindows": {name: originals[name]["window"] for name in owners if name in originals},
        "measuredSeconds": seconds, "setupSeconds": setup_seconds, "aggregation": {"rateMethod": "sum-owner-rates" if len(owners) > 1 and not ps else "single-owner",
            "applicationRateMethod": "sum-role-rates", "fanoutDeliveryRateMethod": "sum-subscriber-rates" if ps else None},
        "metrics": metrics, "histograms": histograms, "nullReasons": reasons,
        "clients": client_files, "servers": server_files,
        "processes": [{"sourceFile": name, "pid": value["provenance"]["pid"], "clock": value["clock"],
                       "resources": {key: value["metrics"][key] for key in value["metrics"] if key.startswith(("process.", "gc."))},
                       "publicStatusFile": name,
                       **_shutdown_fields(name, value["provenance"]["pid"]),
                       **_process_provenance(name, value, binding, loaded_core_hashes),
                       **({"nodeRuntime": value["provenance"]["nodeRuntime"]}
                          if "nodeRuntime" in value["provenance"] else {}),
                       **({"fanoutDelivery": delivery[name]} if name in delivery else {})}
                      for name, value in originals.items()],
    }
    if binding is not None:
        attach_binding_comparison(result, binding)
    if deferred:
        result["bindingComparisonDeferred"] = True
    write_json(cell / "result.json", result)
    summary = {key: result[key] for key in ("schemaVersion", "runId", "cellId", "scenario", "status", "baselineEligible", "reasons", "metricOwners", "ownerWindows", "setupSeconds")}
    summary.update({"payloadSize": config["workload"]["payloadSize"], "topology": config["topology"],
                    "diagnostics": config.get("diagnostics", "Off"),
                    "metrics": {key: value for key, value in metrics.items() if key.startswith(("throughput.", "latency.", "messages.", "errors.", "connections.", "fanout."))},
                    "processes": [{"sourceFile": p["sourceFile"], "pid": p["pid"], "resources": p["resources"],
                                   **({"shutdownDurationMs": p["shutdownDurationMs"]} if "shutdownDurationMs" in p else {})}
                                  for p in result["processes"]],
                    "limitations": ["Percentiles are nearest-rank bucket upper-bound estimates, not exact observations.",
                        "Same-host loopback includes CPU competition. Process CPU is one-core=100%.",
                        "Unobservable internal metrics and serialized byte sizes remain null with reasons in result.json."],
                    "nullReasons": {key: value for key, value in reasons.items() if key.startswith("/metrics/latency.")}})
    if binding is not None:
        summary["bindingComparison"] = result["bindingComparison"]
    if deferred:
        summary["bindingComparisonDeferred"] = True
    write_json(cell / "summary.json", summary)
    head = f"{config['scenario']} payload={config['workload']['payloadSize']} topology={config['topology']} status={result['status']} baselineEligible={result['baselineEligible']}"
    tail = (f"publishOps/s={metrics.get('fanout.publishOpsPerSec')} deliveryOps/s={metrics.get('fanout.deliveryOpsPerSec')} deliveryRatio={metrics.get('fanout.deliveryRatio')}" if ps else
            f"KOPS={metrics.get('throughput.kops')} p50/p95/p99={metrics.get('latency.p50Ms')}/{metrics.get('latency.p95Ms')}/{metrics.get('latency.p99Ms')} ms")
    comparison_text = (f" bindingRatio={result['bindingComparison']['ratio']} meets95Percent={result['bindingComparison']['meets95Percent']}"
                       if binding is not None else "")
    (cell / "summary.txt").write_text(f"{head} {tail}{comparison_text}\n", encoding="utf-8")
    return result


BINDING_HWM_MINIMUMS = {
    "sourceSendHwmBytes": 1,
    "targetSendHwmBytes": 1,
    "sourceAppliedHwmBytes": 0,
    "targetAppliedHwmBytes": 0,
}

# When saturated, each stream has one call awaiting admission; request also waits for replies so it
# reaches or exceeds the stream count, while send falls slightly below due to the gap before the next call.
QUEUE_SATURATION_FRACTION = {
    "send": 0.95,
    "request": 1.0,
}


def _load_cleanup_shutdown_durations(cell: Path) -> tuple[dict[str, float | None], dict[int, float | None]]:
    path = cell / "cleanup.json"
    if not path.exists():
        return {}, {}
    try:
        cleanup = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}, {}
    by_source: dict[str, float | None] = {}
    by_pid: dict[int, float | None] = {}
    for entry in cleanup.get("ownedProcesses", ()):
        if not isinstance(entry, dict) or "shutdownDurationMs" not in entry:
            continue
        duration = entry["shutdownDurationMs"]
        name = entry.get("name")
        if isinstance(name, str) and name:
            by_source[name + ".json"] = duration
        pid = entry.get("pid")
        if isinstance(pid, int):
            by_pid[pid] = duration
    return by_source, by_pid


def _finite_nonnegative(value: object) -> int | float | None:
    if type(value) in (int, float) and math.isfinite(value) and value >= 0:
        return value
    return None


def _provenance_text(value: object) -> str | None:
    """One comparable and printable form of a provenance value; None when a process did not report it."""
    if not value:
        return None
    return value if isinstance(value, str) else json.dumps(value, sort_keys=True)


def _check_matching_provenance(
    result: dict,
    binding_values: dict[str, object],
    role_key: str,
    code_prefix: str,
    label: str,
    source_file: str,
) -> tuple[dict, dict | None]:
    processes = {entry["sourceFile"]: entry for entry in result.get("processes", ())}
    framework_values = {
        role_file.removesuffix(".json"): (
            processes[role_file].get("provenance", {}).get(role_key)
            if role_file in processes
            else None
        )
        for role_file in result.get("servers", ())
    }
    texts = {
        **{f"binding.{name}": _provenance_text(value) for name, value in binding_values.items()},
        **{f"framework.{name}": _provenance_text(value) for name, value in framework_values.items()},
    }
    missing = not framework_values or None in texts.values()
    matched = not missing and len(set(texts.values())) == 1
    check = {
        "matched": matched,
        "binding": dict(binding_values),
        "frameworkRoles": framework_values,
    }
    if matched:
        return check, None
    parts = [f"{owner}={text or 'missing'}" for owner, text in texts.items()]
    if not framework_values:
        parts.append("framework=missing")
    return check, {
        "code": code_prefix + ("Missing" if missing else "Mismatch"),
        "message": f"{label} {'missing' if missing else 'differs'}: " + " ".join(parts),
        "sourceFile": source_file,
    }


def read_binding_result(path: Path, language: str, mode: str, workload: dict) -> dict:
    """Validate the comparison workload and both binding roles before starting the cell."""
    raw = path.read_bytes()
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("binding result must be an object")
    expected = {"transport": "DEALER-ROUTER", "language": language, "mode": mode,
                "payloadSize": workload["payloadSize"], "concurrency": workload["logicalStreams"],
                "warmupSeconds": workload["warmupSeconds"], "durationSeconds": workload["durationSeconds"],
                "completionBoundary": "send-admission" if mode == "send" else "typed-echo",
                "unit": "operations/s"}
    for key, wanted in expected.items():
        observed = value.get(key)
        same_type = (type(observed) in (int, float) and math.isfinite(observed)
                     if type(wanted) in (int, float) else type(observed) is type(wanted))
        if not same_type or observed != wanted:
            raise ValueError(f"binding result {key} must equal {wanted!r}")
    rate = value.get("operationsPerSecond")
    if type(rate) not in (int, float) or not math.isfinite(rate) or rate <= 0:
        raise ValueError("binding result operationsPerSecond must be finite and positive")
    metrics = value.get("metrics")
    if _finite_nonnegative(metrics.get("load.inflight.mean") if isinstance(metrics, dict) else None) is None:
        raise ValueError("binding result requires finite nonnegative metrics['load.inflight.mean']")
    for key, minimum in BINDING_HWM_MINIMUMS.items():
        if type(value.get(key)) is not int or value[key] < minimum:
            raise ValueError(f"binding result {key} must be an integer >= {minimum}")
    provenance = value.get("provenance")
    if not isinstance(provenance, dict) or not isinstance(provenance.get("command"), str) or not provenance["command"]:
        raise ValueError("binding result requires command provenance")
    for name in ("source", "target"):
        role = provenance.get(name)
        if not isinstance(role, dict) or not isinstance(role.get("sourceFile"), str) or not role["sourceFile"]:
            raise ValueError(f"binding result requires {name} sourceFile provenance")
        for key in ("artifactSha256", "loadedCoreSha256", "loadedBindingSha256"):
            digest = role.get(key)
            if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                raise ValueError(f"binding result requires {name} {key} provenance")
    if provenance["source"]["loadedBindingSha256"] != provenance["target"]["loadedBindingSha256"]:
        raise ValueError("binding result source and target loadedBindingSha256 differ")
    return {"observation": value, "inputSha256": hashlib.sha256(raw).hexdigest()}


def attach_binding_comparison(result: dict, binding: dict) -> dict:
    """Keep the two original rates, saturation/Core/GC checks, and the 95% calculation in the cell result."""
    baseline = binding["observation"]
    provenance = baseline["provenance"]
    reasons = result.setdefault("reasons", [])
    new_issues = []
    core_check, core_issue = _check_matching_provenance(
        result,
        {"source": provenance["source"]["loadedCoreSha256"],
         "target": provenance["target"]["loadedCoreSha256"]},
        "loadedCoreSha256", "CoreHash", "Loaded Core SHA-256", "loaded-artifacts.json",
    )
    if core_issue is not None:
        new_issues.append(core_issue)
    gc_check = None
    if baseline["language"] == "dotnet":
        gc_check, gc_issue = _check_matching_provenance(
            result, {role: provenance[role].get("gc") for role in ("source", "target")},
            "gc", "GcMode", ".NET GC mode", "result.json",
        )
        if gc_issue is not None:
            new_issues.append(gc_issue)
    if new_issues:
        reasons.extend(new_issues)
        result["status"] = _cell_status(reasons)
        result["baselineEligible"] = False

    framework_rate = result["metrics"].get("throughput.kops")
    framework_ops = (framework_rate * 1000
                     if result["status"] == "valid"
                     and type(framework_rate) in (int, float) and math.isfinite(framework_rate)
                     else None)
    mode = baseline["mode"]
    concurrency = baseline["concurrency"]
    min_fraction = QUEUE_SATURATION_FRACTION[mode]
    threshold = concurrency * min_fraction
    binding_mean = baseline["metrics"]["load.inflight.mean"]
    framework_mean = _finite_nonnegative(result["metrics"].get("load.inflight.mean"))
    binding_saturated = binding_mean >= threshold
    framework_saturated = None if framework_mean is None else framework_mean >= threshold
    both_saturated = binding_saturated and framework_saturated is True

    if result["status"] != "valid":
        ratio_null_reason = "FRAMEWORK_NOT_VALID"
    elif not result["baselineEligible"]:
        ratio_null_reason = "NOT_BASELINE_ELIGIBLE"
    elif framework_ops is None:
        ratio_null_reason = "FRAMEWORK_RATE_MISSING"
    elif framework_mean is None:
        ratio_null_reason = "FRAMEWORK_INFLIGHT_MEAN_MISSING"
    elif not both_saturated:
        ratio_null_reason = "QUEUE_NOT_SATURATED"
    else:
        ratio_null_reason = None

    ratio = framework_ops / baseline["operationsPerSecond"] if ratio_null_reason is None else None
    comparison = {"binding": {"transport": baseline["transport"], "operationsPerSecond": baseline["operationsPerSecond"],
                               "unit": baseline["unit"], "provenance": provenance,
                               "inputSha256": binding["inputSha256"]},
                  "framework": {"topology": "clientserver",
                                "operationsPerSecond": framework_ops,
                                "unit": "operations/s", "resultFile": "result.json"},
                  "ratio": ratio, "meets95Percent": ratio >= 0.95 if ratio is not None else None,
                  "ratioNullReason": ratio_null_reason,
                  "queueSaturation": {
                      "mode": mode,
                      "concurrency": concurrency,
                      "minFraction": min_fraction,
                      "threshold": threshold,
                      "bindingMeanInflight": binding_mean,
                      "frameworkMeanInflight": framework_mean,
                      "bindingSaturated": binding_saturated,
                      "frameworkSaturated": framework_saturated,
                      "saturated": both_saturated,
                  },
                  "coreVerification": core_check,
                  "completionBoundary": baseline["completionBoundary"],
                  "conditions": {key: baseline[key] for key in
                                 ("language", "mode", "payloadSize", "concurrency", "warmupSeconds", "durationSeconds")}}
    if gc_check is not None:
        comparison["gcComparison"] = gc_check
    comparison["binding"].update({key: baseline[key] for key in BINDING_HWM_MINIMUMS})
    result["bindingComparison"] = comparison
    return result
