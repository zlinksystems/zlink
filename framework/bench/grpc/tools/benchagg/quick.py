"""Compare throughput across two adjacent ladder layers (§8.4)."""

from collections import defaultdict
from dataclasses import dataclass
from math import isfinite
from pathlib import Path

from .model import PATTERNS, Cell
from .readers import ReportError, discover_run_dirs, read_runs

#: §8.4 repetitions; every layer is measured once, so both layers always match.
QUICK_REPETITIONS = 1


@dataclass(frozen=True)
class LayerMeasurement:
    implementation: str
    warmup_seconds: float
    repetitions: int
    throughput: float


@dataclass(frozen=True)
class LayerComparison:
    pattern: str
    payload_size: int
    previous: LayerMeasurement
    current: LayerMeasurement
    ratio: float
    loss_percent: float


def _measure_layer(root: str) -> dict[tuple[str, int], LayerMeasurement]:
    groups: dict[tuple[str, int], list[Cell]] = defaultdict(list)
    for cell in read_runs(discover_run_dirs(root)).cells:
        if cell.key.pattern in PATTERNS:
            groups[cell.key.pattern, cell.key.payload_size].append(cell)
    if not groups:
        raise ReportError(f"{root}: no measurement cells found")

    measurements = {}
    for key, cells in groups.items():
        label = f"{root}: {key[0]}@{key[1]}"
        implementations = {cell.key.implementation for cell in cells}
        if len(implementations) != 1:
            raise ReportError(f"{label}: expected one implementation per layer")
        run_dirs = {Path(cell.source).parent.parent for cell in cells}
        if len(run_dirs) != len(cells):
            raise ReportError(f"{label}: multiple results for the same cell in a run")
        if any(cell.excluded_from_aggregation or not cell.complete for cell in cells):
            raise ReportError(f"{label}: contains incomplete or excluded results")

        if any(cell.quick_repetitions is None for cell in cells):
            raise ReportError(f"{label}: result is not marked as a quick measurement")
        if len(cells) != QUICK_REPETITIONS or any(
                cell.quick_repetitions != QUICK_REPETITIONS for cell in cells):
            raise ReportError(f"{label}: quick measurement requires repetitions {QUICK_REPETITIONS}")
        cell, = cells
        warmup = cell.warmup_seconds
        if warmup is None or not isfinite(warmup) or warmup <= 0:
            raise ReportError(f"{label}: expected one recorded warmup")

        throughput = cell.throughput_per_second
        if throughput is None or not isfinite(throughput) or throughput < 0:
            raise ReportError(f"{label}: invalid throughput")
        measurements[key] = LayerMeasurement(
            implementations.pop(), warmup, QUICK_REPETITIONS, throughput
        )
    return measurements


def compare_layers(previous_root: str, current_root: str) -> list[LayerComparison]:
    previous_path, current_path = Path(previous_root).resolve(), Path(current_root).resolve()
    if (previous_path == current_path or previous_path in current_path.parents
            or current_path in previous_path.parents):
        raise ReportError("expected two distinct layer directories")
    previous = _measure_layer(previous_root)
    current = _measure_layer(current_root)
    if previous.keys() != current.keys():
        raise ReportError("pattern/payload cells do not match between layers")

    comparisons = []
    for pattern, size in sorted(previous):
        before, after = previous[pattern, size], current[pattern, size]
        label = f"{pattern}@{size}"
        if before.warmup_seconds != after.warmup_seconds:
            raise ReportError(f"{label}: warmup does not match "
                              f"({before.warmup_seconds:g}s vs {after.warmup_seconds:g}s)")
        if before.throughput == 0:
            raise ReportError(f"{label}: previous layer throughput is zero")
        ratio = after.throughput / before.throughput
        comparisons.append(LayerComparison(pattern, size, before, after, ratio, (1 - ratio) * 100))
    return comparisons


def render(comparisons: list[LayerComparison], previous: str, current: str) -> str:
    lines = [
        "# Quick measurement (§8.4)",
        "",
        f"Previous layer: `{previous}`  ",
        f"Current layer: `{current}`",
        "",
        "| Pattern | Payload (B) | Warmup (s) | Repetitions | Previous ops/s | Current ops/s | Ratio | Loss |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for row in comparisons:
        lines.append(
            f"| {row.pattern} | {row.payload_size} | {row.previous.warmup_seconds:g} | "
            f"{row.previous.repetitions} | {row.previous.throughput:g} | {row.current.throughput:g} | "
            f"{row.ratio:.3f} | {row.loss_percent:.2f}% |"
        )
    return "\n".join(lines)
