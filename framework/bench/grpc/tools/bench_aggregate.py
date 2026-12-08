#!/usr/bin/env python3
"""Aggregate with-grpc bench runs into one report.

The language harnesses measure. This tool owns everything derived from what they
measured: medians, G5 reproducibility, the spec 7.2 ratios, and the decision
about whether a ratio may be published at all. It reads only
``<run directory>/<cell directory>/results.json`` (README section 11).

    bench_aggregate.py --lang dotnet \\
        --runs-glob 'framework/bench/grpc/log/<stamp>/c/run*' \\
        --runs-glob 'framework/bench/grpc/log/<stamp>/dotnet/run*'

Runs given in one invocation form one comparison. Each run contributes only the
implementations it measured, so the C reference runs and the language runs are
passed together and the ratio ``zlink-<lang> / zlink-c`` spans both.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from collections import defaultdict
from dataclasses import asdict
from math import isfinite
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from benchagg.analysis import (  # noqa: E402
    build_rows,
    judge_language,
    language_verdict,
    ordered_keys,
)
from benchagg import quick  # noqa: E402
from benchagg.model import PATTERNS  # noqa: E402
from benchagg.quick import LayerMeasurement  # noqa: E402
from benchagg.model import PAYLOAD_SIZES  # noqa: E402
from benchagg.readers import ReportError, discover_run_dirs, read_runs  # noqa: E402
from benchagg.render import (  # noqa: E402
    render_excluded,
    render_companion_table,
    render_diagnostics_table,
    render_doc_table,
    render_g5_note,
    render_g5_table,
    render_judgement_table,
    render_median_table,
    render_incomplete,
    render_result_lines,
    render_spec4_table,
)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--quick-measure", nargs=2, metavar=("PREVIOUS_DIR", "CURRENT_DIR"),
        help="compare two adjacent ladder layers with matching recorded conditions (README §8.4)",
    )
    parser.add_argument("--run", action="append", default=[], help="a run directory")
    parser.add_argument("--runs-glob", action="append", default=[], help="glob of run directories")
    parser.add_argument("--lang", default="dotnet", help="language under judgement")
    parser.add_argument("--baseline", default="zlink-c", help="denominator of formula 1")
    parser.add_argument(
        "--payload-sizes",
        default=",".join(str(size) for size in PAYLOAD_SIZES),
        help="comma separated payload sizes",
    )
    parser.add_argument(
        "--min-runs",
        type=int,
        default=3,
        help="runs a row needs before G5 can pass it (plan 6 fixes 3)",
    )
    parser.add_argument("--json-out", help="write the normalized cells and verdicts here")
    parser.add_argument(
        "--format",
        choices=("full", "spec4", "result", "judgement", "doc-table"),
        default="full",
        help="which sections to print",
    )
    args = parser.parse_args(argv)
    if args.quick_measure and (args.run or args.runs_glob or args.format != "full"):
        parser.error("--quick-measure takes two layer directories and uses the full report format")
    return args


def collect_run_dirs(args) -> list[str]:
    dirs: list[str] = []
    for pattern in args.runs_glob:
        dirs.extend(sorted(path for path in glob.glob(pattern) if os.path.isdir(path)))
    for path in args.run:
        if not os.path.isdir(path):
            raise ReportError(f"{path}: not a run directory")
        dirs.append(path)
    seen, unique = set(), []
    for path in dirs:
        key = os.path.abspath(path)
        if key not in seen:
            seen.add(key)
            unique.append(path)
    return unique


def build(args):
    run_dirs = collect_run_dirs(args)
    if not run_dirs:
        raise ReportError("no run directories given")
    run_set = read_runs(run_dirs)
    if any(cell.quick_repetitions is not None for cell in run_set.cells):
        raise ReportError("quick measurements require --quick-measure")
    rows = build_rows(run_set, min_runs_for_g5=args.min_runs)
    sizes = tuple(int(part) for part in args.payload_sizes.split(","))
    judgements = judge_language(rows, args.lang, args.baseline, sizes)
    return run_set, rows, sizes, judgements


def summarize_layer(root: str) -> dict[tuple[str, int], LayerMeasurement]:
    """Classify a layer's measurement and select its §8.4 or §8.2 representative."""
    groups = defaultdict(list)
    cells = read_runs(discover_run_dirs(root)).cells
    for cell in cells:
        if cell.key.pattern in PATTERNS:
            groups[cell.key.pattern, cell.key.payload_size].append(cell)
    if not groups:
        raise ReportError(f"{root}: no measurement cells found")

    measurements = {}
    layer_repetitions = set()
    for key, samples in groups.items():
        label = f"{root}: {key[0]}@{key[1]}"
        implementations = {cell.key.implementation for cell in samples}
        run_dirs = {Path(cell.source).parent.parent for cell in samples}
        if len(implementations) != 1:
            raise ReportError(f"{label}: expected one implementation per layer")
        if len(run_dirs) != len(samples):
            raise ReportError(f"{label}: multiple results for the same cell in a run")
        if any(cell.excluded_from_aggregation or not cell.complete for cell in samples):
            raise ReportError(f"{label}: contains incomplete or excluded results")
        warmups = {cell.warmup_seconds for cell in samples}
        if len(warmups) != 1 or None in warmups:
            raise ReportError(f"{label}: expected one recorded warmup")
        warmup = warmups.pop()
        quick_samples = [cell for cell in samples if cell.quick_repetitions is not None]
        if quick_samples:
            repetitions = 1
            if (len(samples) != repetitions or any(
                    cell.quick_repetitions != repetitions for cell in samples)):
                raise ReportError(f"{label}: quick measurement requires repetitions {repetitions}")
            mode = "quick"
        elif len(samples) == 3 and warmup == 30:
            repetitions = 3
            recorded = {cell.measurement_repetitions for cell in samples}
            if recorded not in ({None}, {repetitions}):
                raise ReportError(f"{label}: recorded repetitions do not match 3 runs")
            mode = "full"
        else:
            if len(samples) == 1 and not quick_samples:
                raise ReportError(f"{label}: result is not marked as a quick measurement")
            raise ReportError(f"{label}: expected §8.4 quick (1 run) or §8.2 full (3 runs, 30s warmup)")
        layer_repetitions.add(repetitions)
        if not isfinite(warmup) or warmup <= 0:
            raise ReportError(f"{label}: expected one recorded warmup")
        throughputs = [cell.throughput_per_second for cell in samples]
        if any(value is None or not isfinite(value) or value < 0 for value in throughputs):
            raise ReportError(f"{label}: invalid throughput")
        representative = min(throughputs) if mode == "full" else throughputs[0]
        measurements[key] = LayerMeasurement(
            implementations.pop(), warmup, repetitions, representative
        )
    if len(layer_repetitions) != 1:
        raise ReportError(f"{root}: measurement type does not match across cells")
    return measurements


def emit(args, run_set, rows, sizes, judgements) -> str:
    out: list[str] = []
    if args.format == "doc-table":
        return render_doc_table(rows, sizes, args.lang)
    if args.format in ("full", "spec4"):
        out.append("## Report table (spec 4)\n")
        out.append(render_spec4_table(rows, sizes))
    if args.format in ("full", "result"):
        out.append("## RESULT lines (spec 4; throughput in completions per second)\n")
        out.append(render_result_lines(rows, sizes))
        out.append("")
    if args.format == "full":
        out.append("\n## Medians across runs\n")
        out.append(render_median_table(rows, sizes))
        out.append("\n## Diagnostics (FB-008, FB-017, G6, G8)\n")
        out.append(render_diagnostics_table(rows, sizes))
        out.append("\n## Server-driven companion information (spec 7.1)\n")
        out.append(render_companion_table(rows, sizes))
        out.append("\n## G5 reproducibility\n")
        out.append(render_g5_note())
        out.append("")
        out.append(render_g5_table(rows, sizes))
        out.append("\n## Excluded cells (FB-008, excluded from tables and judgement)\n")
        out.append(render_excluded(run_set.excluded()))
        out.append("\n## Incomplete server-driven cells (excluded from tables and judgement)\n")
        out.append(render_incomplete(run_set.incomplete()))
    if args.format in ("full", "judgement"):
        out.append("\n## Judgement (spec 7.2)\n")
        out.append(render_judgement_table(judgements))
        status, reason = language_verdict(judgements)
        out.append(f"\n**{args.lang}: {status}** — {reason}")
    if args.format == "full" and run_set.notes:
        out.append("\n## Notes\n")
        out.extend(f"- {note}" for note in run_set.notes)
    return "\n".join(out)


def as_json(args, run_set, rows, sizes, judgements) -> dict:
    return {
        "schema": "with-grpc-aggregate-v1",
        "language": args.lang,
        "baseline": args.baseline,
        "runs": run_set.runs,
        "notes": run_set.notes,
        "rows": [
            {
                "implementation": key.implementation,
                "pattern": key.pattern,
                "payload_size": key.payload_size,
                "runs": rows[key].run_count,
                "median": rows[key].values,
                "g5_spread_percent": rows[key].spread_percent,
                "g5_status": rows[key].g5_status,
                "warmup_seconds": rows[key].warmup_seconds,
                "peak_in_flight": rows[key].peak_in_flight,
                "peak_in_flight_min": rows[key].peak_in_flight_min,
                "request_window": rows[key].request_window,
                "abandoned": rows[key].abandoned,
                "in_flight_depth": rows[key].in_flight_depth,
                "client_cores": rows[key].values.get("client_cores"),
                "client_parallelism_ceiling": rows[key].client_parallelism_ceiling,
                "execution_model_ceiling": rows[key].execution_model_ceiling,
                "client_saturated": rows[key].client_saturated,
                "execution_model_ceiling_reached": rows[key].execution_model_ceiling_reached,
                "g6_excluded": rows[key].g6_excluded,
                "g6_status": rows[key].saturation_text(),
                "saturation_evaluated": rows[key].saturation_evaluated,
                "drain_bound_hit": rows[key].drain_bound_hit,
                "target_errors": rows[key].target_errors,
                "errors": rows[key].errors,
                "send_throughput_server_counted": rows[key].send_server_counted,
                "excluded_runs": rows[key].excluded_runs,
                "incomplete_runs": rows[key].incomplete_runs,
                "incomplete_reasons": rows[key].incomplete_reasons,
                "streams": (
                    {
                        "count": rows[key].stream_count,
                        "inFlightPerStream": rows[key].in_flight_per_stream,
                    }
                    if rows[key].streams_reported
                    else None
                ),
            }
            for key in ordered_keys(rows, sizes)
        ],
        "contaminated": [
            {"run": cell.run, "cell": str(cell.key), "reason": cell.contamination_reason}
            for cell in run_set.contaminated()
        ],
        "incomplete": [
            {
                "run": cell.run,
                "cell": str(cell.key),
                "runId": cell.run_id,
                "cellId": cell.cell_id,
                "reason": cell.incomplete_reason,
            }
            for cell in run_set.incomplete()
        ],
        "judgements": [
            {
                "formula": judgement.formula,
                "pattern": judgement.numerator.pattern,
                "threshold": judgement.threshold,
                "payload_size": judgement.payload_size,
                "value": judgement.value,
                "status": judgement.status,
                "verdict": judgement.verdict,
                "reason": judgement.reason,
            }
            for judgement in judgements
        ],
        "language_verdict": dict(zip(("status", "reason"), language_verdict(judgements))),
    }


def main(argv=None) -> int:
    args = parse_args(argv)
    try:
        if args.quick_measure:
            previous, current = args.quick_measure
            comparisons = quick.compare_layers(previous, current, summarize_layer)
            report = quick.render(comparisons, previous, current)
            if args.json_out:
                data = {
                    "schema": "with-grpc-quick-comparison-v1",
                    "measurement_mode": "quick",
                    "previous": previous,
                    "current": current,
                    "comparisons": [asdict(row) for row in comparisons],
                }
        else:
            run_set, rows, sizes, judgements = build(args)
            report = emit(args, run_set, rows, sizes, judgements)
            if args.json_out:
                data = as_json(args, run_set, rows, sizes, judgements)
    except ReportError as error:
        print(f"bench_aggregate: {error}", file=sys.stderr)
        return 2
    print(report)
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as handle:
            json.dump(data, handle, indent=2)
            handle.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
