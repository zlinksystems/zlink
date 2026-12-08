"""Compare throughput across two adjacent ladder layers (§8.4)."""

from dataclasses import dataclass
from pathlib import Path

from .readers import ReportError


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


def compare_layers(previous_root: str, current_root: str, summarize_layer) -> list[LayerComparison]:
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
        if before.repetitions != after.repetitions:
            raise ReportError(f"{label}: measurement type does not match between layers")
        if before.warmup_seconds != after.warmup_seconds:
            raise ReportError(f"{label}: warmup does not match "
                              f"({before.warmup_seconds:g}s vs {after.warmup_seconds:g}s)")
        if before.throughput == 0:
            raise ReportError(f"{label}: previous layer throughput is zero")
        ratio = after.throughput / before.throughput
        comparisons.append(LayerComparison(pattern, size, before, after, ratio, (1 - ratio) * 100))
    return comparisons


def render(comparisons: list[LayerComparison], previous: str, current: str) -> str:
    full = bool(comparisons) and comparisons[0].previous.repetitions == 3
    title = "Full measurement (§8.2)" if full else "Quick measurement (§8.4)"
    lines = [
        f"# {title}",
        "",
        f"Previous layer: `{previous}`  ",
        f"Current layer: `{current}`",
        "",
        "| Pattern | Payload (B) | Warmup (s) | Repetitions | Previous representative ops/s | Current representative ops/s | Ratio | Loss |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for row in comparisons:
        lines.append(
            f"| {row.pattern} | {row.payload_size} | {row.previous.warmup_seconds:g} | "
            f"{row.previous.repetitions} | {row.previous.throughput:g} | {row.current.throughput:g} | "
            f"{row.ratio:.3f} | {row.loss_percent:.2f}% |"
        )
    return "\n".join(lines)
