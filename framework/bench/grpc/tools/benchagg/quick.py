"""Compare throughput across two adjacent ladder layers (§8.4)."""

from collections import defaultdict
from dataclasses import asdict, dataclass
from math import isfinite
from pathlib import Path
from typing import Literal

from .model import FULL_REPETITIONS, FULL_WARMUP_SECONDS, PATTERNS, QUICK_REPETITIONS
from .readers import ReportError, discover_run_dirs, read_runs


@dataclass(frozen=True)
class LayerMeasurement:
    implementation: str
    warmup_seconds: float
    repetitions: int
    throughput: float
    mode: Literal["quick", "full"]


@dataclass(frozen=True)
class LayerComparison:
    pattern: str
    payload_size: int
    previous: LayerMeasurement
    current: LayerMeasurement
    ratio: float
    loss_percent: float


def summarize_layer(root: str) -> dict[tuple[str, int], LayerMeasurement]:
    """Classify each cell's measurement and select its representative."""
    groups = defaultdict(list)
    cells = read_runs(discover_run_dirs(root)).cells
    for cell in cells:
        if cell.key.pattern in PATTERNS:
            groups[cell.key.pattern, cell.key.payload_size].append(cell)
    if not groups:
        raise ReportError(f"{root}: no measurement cells found")

    measurements = {}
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

        quick_repetitions = {cell.quick_repetitions for cell in samples}
        if quick_repetitions != {None}:
            if len(samples) != QUICK_REPETITIONS or quick_repetitions != {QUICK_REPETITIONS}:
                raise ReportError(
                    f"{label}: quick measurement requires repetitions {QUICK_REPETITIONS}"
                )
            mode = "quick"
        elif len(samples) == FULL_REPETITIONS and warmup == FULL_WARMUP_SECONDS:
            recorded = {cell.measurement_repetitions for cell in samples}
            if recorded not in ({None}, {FULL_REPETITIONS}):
                raise ReportError(
                    f"{label}: recorded repetitions do not match {FULL_REPETITIONS} runs"
                )
            mode = "full"
        elif len(samples) == QUICK_REPETITIONS:
            raise ReportError(f"{label}: result is not marked as a quick measurement")
        else:
            raise ReportError(
                f"{label}: expected §8.4 quick ({QUICK_REPETITIONS} run) or §8.2 full "
                f"({FULL_REPETITIONS} runs, {FULL_WARMUP_SECONDS}s warmup)"
            )

        if not isfinite(warmup) or warmup <= 0:
            raise ReportError(f"{label}: expected one recorded warmup")
        throughputs = [cell.throughput_per_second for cell in samples]
        if any(value is None or not isfinite(value) or value < 0 for value in throughputs):
            raise ReportError(f"{label}: invalid throughput")
        measurements[key] = LayerMeasurement(
            implementations.pop(), warmup, len(samples), min(throughputs), mode,
        )
    return measurements


def compare_layers(previous_root: str, current_root: str) -> list[LayerComparison]:
    previous_path, current_path = Path(previous_root).resolve(), Path(current_root).resolve()
    if (previous_path == current_path or previous_path in current_path.parents
            or current_path in previous_path.parents):
        raise ReportError("expected two distinct layer directories")
    previous = summarize_layer(previous_root)
    current = summarize_layer(current_root)
    if previous.keys() != current.keys():
        raise ReportError("pattern/payload cells do not match between layers")

    comparisons = []
    for pattern, size in sorted(previous):
        before, after = previous[pattern, size], current[pattern, size]
        label = f"{pattern}@{size}"
        if before.mode != after.mode:
            raise ReportError(f"{label}: measurement type does not match between layers")
        if before.warmup_seconds != after.warmup_seconds:
            raise ReportError(f"{label}: warmup does not match "
                              f"({before.warmup_seconds:g}s vs {after.warmup_seconds:g}s)")
        if before.throughput == 0:
            raise ReportError(f"{label}: previous layer throughput is zero")
        ratio = after.throughput / before.throughput
        comparisons.append(LayerComparison(pattern, size, before, after, ratio, (1 - ratio) * 100))
    return comparisons


def _report_mode(comparisons: list[LayerComparison]) -> str:
    modes = {row.previous.mode for row in comparisons}
    return modes.pop() if len(modes) == 1 else "mixed"


def as_json(comparisons: list[LayerComparison], previous: str, current: str) -> dict:
    return {
        "schema": "with-grpc-quick-comparison-v1",
        "measurement_mode": _report_mode(comparisons),
        "previous": previous,
        "current": current,
        "comparisons": [
            {**asdict(row), "measurement_mode": row.previous.mode}
            for row in comparisons
        ],
    }


def render(comparisons: list[LayerComparison], previous: str, current: str) -> str:
    title = {
        "quick": "Quick measurement (§8.4)",
        "full": "Full measurement (§8.2)",
        "mixed": "Mixed measurements (§8.4 and §8.2)",
    }[_report_mode(comparisons)]
    lines = [
        f"# {title}",
        "",
        f"Previous layer: `{previous}`  ",
        f"Current layer: `{current}`",
        "",
        "| Pattern | Payload (B) | Warmup (s) | Repetitions | Previous representative ops/s "
        "| Current representative ops/s | Ratio | Loss | Measurement mode |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for row in comparisons:
        lines.append(
            f"| {row.pattern} | {row.payload_size} | {row.previous.warmup_seconds:g} | "
            f"{row.previous.repetitions} | {row.previous.throughput:g} | {row.current.throughput:g} | "
            f"{row.ratio:.3f} | {row.loss_percent:.2f}% | {row.previous.mode} |"
        )
    return "\n".join(lines)
