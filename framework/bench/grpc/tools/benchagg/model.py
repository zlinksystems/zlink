"""Normalized schema shared by every with-grpc bench language.

A language process emits one cell record per (implementation, pattern, payload).
Everything derived from those records -- medians, reproducibility spread, ratios,
publication verdicts -- belongs to this package, never to a language harness.

Units are fixed here so that no consumer has to know which runner produced a row:

  throughput_per_second   completions per second (request patterns) or
                          server-received messages per second (send-saturation)
  latency_*_ms            milliseconds
  bandwidth_mb_s          megabytes (10^6 bytes) per second
  *_cpu_percent           percent of the whole machine (all logical cores)
  *_memory_mb             resident set in megabytes
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

#: Patterns the bench spec defines. A runner may emit more (the C bench emits
#: ``request-saturation`` and ``send-blocking``); those are outside the spec and
#: are dropped with a note rather than silently folded into a table.
PATTERNS: tuple[str, ...] = (
    "request-serial",
    "request-backpressure",
    "send-saturation",
)

#: Old reports remain readable so the normalizer can diagnose archived runs,
#: but these patterns are never rendered or used by the current bench grid.
LEGACY_INPUT_PATTERNS: tuple[str, ...] = ("request-window",)
INPUT_PATTERNS: tuple[str, ...] = PATTERNS + LEGACY_INPUT_PATTERNS

#: Payload sizes the spec fixes (spec 2, spec 3).
PAYLOAD_SIZES: tuple[int, ...] = (1024, 4096)

#: The nine metric names spec 4 fixes for ``RESULT`` lines, in output order.
RESULT_METRICS: tuple[str, ...] = (
    "throughput",
    "bandwidth",
    "latency",
    "latency_p95",
    "latency_p99",
    "client_cpu_percent",
    "client_memory_mb",
    "server_cpu_percent",
    "server_memory_mb",
)

#: Ladder comparison conditions from spec 8.2 and 8.4.
QUICK_REPETITIONS = 1
FULL_REPETITIONS = 3
FULL_WARMUP_SECONDS = 30

#: G5 (plan 6): each run within +-10% of the median of the runs.
G5_SPREAD_LIMIT_PERCENT = 10.0

#: spec 7.2 binding judgement: one backpressure ratio per payload at 0.80.
BINDING_JUDGEMENT = (0.80, ("request-backpressure",))

#: spec 7.2 framework judgement: all three patterns per payload at 0.60.
FRAMEWORK_JUDGEMENT = (0.60, PATTERNS)

#: spec 10.5: languages whose cells are supplementary only (no spec 7.2 judgement).
SUPPLEMENTARY_LANGUAGES = ("kotlin",)

#: spec 5.1 / G6: at this fraction of the client parallelism ceiling the cell
#: measured the client runtime, not the transport, so it may not decide a
#: throughput comparison. The ceiling is declared per language, not assumed: a
#: percentage of every logical core cannot express the saturation of a
#: single-threaded client, which tops out near 5% on a 20-core machine.
CLIENT_SATURATION_FRACTION = 0.95


def saturation_evaluated(
    reading: float | None,
    declared_ceiling: float | None,
    execution_model_ceiling: float | None,
) -> bool:
    return reading is not None and bool(declared_ceiling or execution_model_ceiling)


def client_saturated(
    reading: float | None,
    declared_ceiling: float | None,
    execution_model_ceiling: float | None,
) -> bool:
    ceiling = declared_ceiling or execution_model_ceiling
    return (
        reading is not None
        and saturation_evaluated(reading, declared_ceiling, execution_model_ceiling)
        and ceiling is not None
        and reading >= CLIENT_SATURATION_FRACTION * ceiling
    )



@dataclass(frozen=True, order=True)
class CellKey:
    """One cell of the current grid: implementation, pattern, payload size."""

    implementation: str
    pattern: str
    payload_size: int

    def scenario(self) -> str:
        """The ``<implementation>-<pattern>`` name spec 4 puts in RESULT lines."""
        return f"{self.implementation}-{self.pattern}"

    def __str__(self) -> str:
        return f"{self.scenario()}@{self.payload_size}"


@dataclass
class Cell:
    """One measured cell from one run, in normalized units."""

    key: CellKey
    run: str
    source: str = ""

    #: ``None`` is the client-driven shape (C). ``"source"`` is a server-driven
    #: cell identified by ``run_id`` / ``cell_id`` from its trigger.
    role: str | None = None
    run_id: str | None = None
    cell_id: str | None = None
    trigger: dict[str, Any] = field(default_factory=dict)
    #: Warmup duration normalized to seconds; missing is never inferred.
    warmup_seconds: float | None = None
    #: Present for raw cells explicitly recorded in quick measurement mode.
    quick_repetitions: int | None = None
    #: Repetition count recorded by the measurement producer, if present.
    measurement_repetitions: int | None = None
    streams: dict[str, Any] = field(default_factory=dict)
    submit_concurrency: int | None = None
    target_stats: dict[str, Any] = field(default_factory=dict)

    #: A server-driven source is complete only when the runner embedded its
    #: ``target_stats``. Incomplete records remain visible but never contribute to medians or judgements.
    status: str = "complete"
    incomplete_reason: str | None = None

    throughput_per_second: float | None = None
    bandwidth_mb_s: float | None = None
    latency_mean_ms: float | None = None
    latency_p95_ms: float | None = None
    latency_p99_ms: float | None = None
    client_cpu_percent: float | None = None
    client_memory_mb: float | None = None
    server_cpu_percent: float | None = None
    server_memory_mb: float | None = None

    #: spec 5.1: CPU the client used, expressed as cores rather than as a share
    #: of the machine, and the parallelism ceiling the harness declared for that
    #: client. Both are needed to judge saturation; neither substitutes for the
    #: other.
    client_cores: float | None = None
    client_parallelism_ceiling: float | None = None
    execution_model_ceiling: float | None = None

    #: FB-023: the saturation instrument this harness DECLARES, and its reading.
    #: Process cores are the right instrument only where user code runs on the
    #: threads being counted. In Node it does not: the binding's native I/O
    #: threads push process CPU to 1.3-1.4 cores while the JS thread -- the thing
    #: that actually limits the client -- may be far from its limit, so counting
    #: cores against a ceiling of 1 marks every cell and the mark stops carrying
    #: information. Node therefore declares ``event_loop_utilization`` (ceiling
    #: 1.0); java declares ``jvm_thread_cores``; the remaining core-counting
    #: languages declare ``client_cores``. A cell that
    #: names no metric is read as ``client_cores``, which is what every result
    #: predating this decision meant.
    #: The java row's instrument: CPU charged to the JVM threads this harness runs
    #: its SUBMIT loop on, divided by elapsed time, against the submit parallelism
    #: it declares (1 for the serial and window drivers, the send concurrency for
    #: the send driver). Process cores are wrong for java for the same reason they
    #: are wrong for node and for a reason of their own. 94% of the process CPU of
    #: a ``zlink-java`` send cell is Core's native I/O threads running no user code
    #: against 3% for ``grpc-java``, so ``client_cores`` divides unlike quantities
    #: between the two rows a judgement compares; and on a 20-core ceiling the
    #: largest reading observed was 0.154 of it, so the mark could never fire.
    #: Counting only the submit threads keeps the instrument commensurate with the
    #: ceiling: both are "the threads this harness offers its own submit path".
    #: GC and JIT threads are not JVM threads and never appear in ThreadMXBean, so
    #: they cannot inflate it.
    #: The cpp row declares ``submit_thread_cores``: summed CPU charged to its
    #: dedicated submit threads (CLOCK_THREAD_CPUTIME_ID), against their count.
    #: Earlier single-submitter results declared a ceiling of 1 (FB-037). Measured,
    #: ``zlink-cpp`` request-window reads 0.955 submit cores against 1.92 process
    #: cores -- the difference is Core's native I/O threads -- while ``grpc-cpp``
    #: reads 0.695 against 0.698. Process cores would divide unlike quantities
    #: between exactly the two rows a spec 7.2 judgement compares.
    #:
    #: Across the campaign this is now a language-neutral result rather than three
    #: coincidences: node's process CPU counted native I/O threads, java's counted
    #: GC and JIT threads, cpp's counts binding I/O threads. Three languages,
    #: three different reasons, the same wrong answer -- which is why spec 5.1
    #: makes the instrument a per-language DECLARATION instead of fixing one.
    client_saturation_metric: str | None = None
    event_loop_utilization: float | None = None
    jvm_thread_cores: float | None = None
    submit_thread_cores: float | None = None

    # Diagnostics. FB-017 (depth), FB-008 (drain), spec 5 / G3 (server-counted
    # send throughput). ``None`` means the runner did not report the value, which
    # is not the same as zero and is never rendered as one.
    peak_in_flight: int | None = None
    request_window: int | None = None
    abandoned: int | None = None
    drain_ms: float | None = None
    drain_bound_hit: bool | None = None
    server_received_at_close: int | None = None
    target_errors: int | None = None

    contaminated: bool = False
    contamination_reason: str | None = None

    #: Runner-specific fields kept verbatim (submitted, completed, errors, ...).
    #: ``errors`` also excludes failed cells from throughput judgement.
    extra: dict[str, float] = field(default_factory=dict)

    @property
    def in_flight_depth(self) -> float | None:
        """Requests actually outstanding, from Little's law.

        FB-010/FB-016: a configured ``request_window`` of 100 against a measured
        depth of 8 means the two sides of a ratio ran different experiments. This
        is why the value is computed for every cell and not only on demand.
        """
        if self.throughput_per_second is None or not self.latency_mean_ms:
            # A zero mean latency means the runner did not measure one -- the C
            # bench prints 0.000 for every send cell -- and multiplying by it
            # would render "the pipe was empty" instead of "not measured".
            return None
        return self.throughput_per_second * self.latency_mean_ms / 1000.0

    @property
    def saturation_metric(self) -> str:
        """FB-023: the declared instrument, defaulting to cores for old results."""
        return self.client_saturation_metric or "client_cores"

    @property
    def saturation_value(self) -> float | None:
        """The reading of the declared instrument, or ``None`` if absent."""
        return getattr(self, self.saturation_metric, None)

    @property
    def saturation_evaluated(self) -> bool:
        """Whether spec 5.1 could be applied at all to this cell."""
        return saturation_evaluated(
            self.saturation_value,
            self.client_parallelism_ceiling,
            self.execution_model_ceiling,
        )

    @property
    def client_saturated(self) -> bool:
        """spec 5.1: the client runtime, not the transport, set this ceiling.

        When the driver declares no ceiling, the execution-model ceiling is used
        to identify saturation; G6 then excludes that cell because the driver
        did not establish its capacity.
        """
        return client_saturated(
            self.saturation_value,
            self.client_parallelism_ceiling,
            self.execution_model_ceiling,
        )

    @property
    def send_throughput_server_counted(self) -> bool | None:
        """G3: whether a ``send-saturation`` throughput came from the server.

        ``None`` for request patterns, where the question does not apply. For a
        send cell the answer is decided by evidence in the run artefacts: a
        runner that never reports what the server received cannot have counted
        it, so the cell is unverified rather than assumed good (FB-014).
        """
        if self.key.pattern != "send-saturation":
            return None
        return self.server_received_at_close is not None

    @property
    def excluded_from_aggregation(self) -> bool:
        """Whether this cell is omitted from every table and judgement."""
        return (self.contaminated or self.drain_bound_hit is True
                or (self.abandoned or 0) != 0
                or self.extra.get("errors", 0) != 0
                or (self.target_errors or 0) != 0)

    @property
    def complete(self) -> bool:
        return self.status == "complete"

    @property
    def stream_count(self) -> int | None:
        return self.streams.get("count")

    @property
    def in_flight_per_stream(self) -> int | None:
        return self.streams.get("inFlightPerStream")


@dataclass
class RunSet:
    """Every cell read for one comparison, across runs and across runners."""

    cells: list[Cell] = field(default_factory=list)
    runs: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    def add(self, cell: Cell) -> None:
        self.cells.append(cell)
        if cell.run not in self.runs:
            self.runs.append(cell.run)

    def for_key(self, key: CellKey) -> list[Cell]:
        """Complete run copies, excluding contaminated, drain-bound, and incomplete cells."""
        return [
            c for c in self.cells
            if c.key == key and not c.excluded_from_aggregation and c.complete
        ]

    def excluded(self) -> list[Cell]:
        return [c for c in self.cells if c.excluded_from_aggregation]

    def contaminated(self) -> list[Cell]:
        return [c for c in self.cells if c.contaminated]

    def incomplete(self) -> list[Cell]:
        return [c for c in self.cells if not c.complete]

    def keys(self) -> list[CellKey]:
        return sorted({c.key for c in self.cells})

    def implementations(self) -> list[str]:
        return sorted({c.key.implementation for c in self.cells})
