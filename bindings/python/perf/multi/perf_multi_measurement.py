import os
import queue
import sys
import threading
import time

from perf_metrics import HEADER_MAGIC, HEADER_SIZE, _decode_header_fields

MAX_BURST_PER_SENDER = 64
SETTLE_SECONDS = 0.5
CATCH_UP_WINDOW_SECONDS = 0.5
RECEIVE_QUANTUM = 1
RECHECK_BELOW_MS = 1
MAX_WAIT_MS = 50
PHASE_WARMUP = 0
PHASE_ACTIVE = 1
PHASE_LATENCY = 3
NS_PER_SECOND = 1_000_000_000
NS_PER_MS = 1_000_000
# PERF_MULTI_TEST_POLICY.md §5.1: Multi PUBSUB receive drain watchdog.
PUBSUB_DRAIN_LIMIT_SECONDS = 60


def wait_ms(now, until):
    remaining_ns = round(until * NS_PER_SECOND) - round(now * NS_PER_SECOND)
    remaining_ms = remaining_ns // NS_PER_MS
    if remaining_ms < RECHECK_BELOW_MS:
        return 0
    return min(MAX_WAIT_MS, remaining_ms)


def active_receive(observed_ns, deadline_ns):
    return observed_ns < deadline_ns


def latency_duration(active_seconds):
    try:
        seconds = int(os.environ.get("PERF_MULTI_LATENCY_DURATION_SECONDS", "0"))
    except ValueError:
        seconds = 0
    return seconds if seconds > 0 else active_seconds


class Schedule:
    def __init__(self, epoch, received, duration):
        self.epoch = epoch
        self.rate = received / duration * 0.8
        self.accepted = 0
        self.late = 0

    def next(self):
        return self.epoch + (self.accepted / self.rate if self.rate else 0)

    def due(self, now):
        return self.rate > 0 and now >= self.next()

    def admit(self, now):
        due = self.next()
        self.accepted += 1
        if now - due > 0.001:
            self.late += 1

    def phase(self, now):
        return PHASE_WARMUP if now < self.epoch + SETTLE_SECONDS else PHASE_LATENCY

    def scheduled(self, elapsed):
        return int(self.rate * max(0, elapsed))

    def print(self, pattern, args, active_sends, received, paced_received, caught_up=None):
        print(
            f"BENCH_DIAG,{pattern},{args.msg_size},active_sender_rate,{active_sends / args.duration:.12g}"
            f",target_sender_rate,{self.rate:.12g},latency_sends,{self.accepted}"
            f",late_sends_gt_1ms,{self.late},received_rate,{received / args.duration:.12g}"
            f",paced_received_rate,{paced_received / latency_duration(args.duration):.12g}"
            f",caught_up,{'yes' if caught_up is not None else 'no'}"
            f",catch_up_seconds,{caught_up if caught_up is not None else -1:.12g}",
            flush=True,
        )


class CatchUp:
    def __init__(self):
        self.received = ()
        self.scheduled = 0
        self.start = 0
        self.start_in_flight = 0
        self.in_flight = 0

    def observe(self, elapsed, received, scheduled, target_rate):
        if target_rate <= 0 or not received:
            return False
        self.in_flight = max(0, scheduled - min(received))
        if self.received and self.in_flight <= self.start_in_flight:
            if elapsed - self.start < CATCH_UP_WINDOW_SECONDS:
                return False
            expected = scheduled - self.scheduled
            if all(
                count - initial + RECEIVE_QUANTUM >= expected
                for count, initial in zip(received, self.received)
            ):
                return True
        self.received = tuple(received)
        self.scheduled = scheduled
        self.start = elapsed
        self.start_in_flight = self.in_flight
        return False


def metric_header(data, size, run_id, *, marker=False):
    if len(data) != (HEADER_SIZE if marker else max(size, HEADER_SIZE)):
        return None
    fields = _decode_header_fields(data)
    if fields is None:
        return None
    magic, header_run_id, phase, msg_size, seq, sent_ts_ns = fields
    if magic != HEADER_MAGIC or header_run_id != run_id or msg_size != size:
        return None
    return phase, seq, sent_ts_ns


def record_receive(data, size, run_id, observed, deadline, sampler, divisor=1, *, sample_start=None, window_time=None, header=None):
    if header is None:
        header = metric_header(data, size, run_id)
    if header is None:
        return False
    phase, _seq, sent_ts_ns = header
    in_window = active_receive(observed if window_time is None else window_time, deadline)
    if sampler is None:
        return phase == PHASE_ACTIVE and in_window and (divisor == 1 or 0 < sent_ts_ns <= observed)
    if (
        phase == PHASE_LATENCY and 0 < sent_ts_ns <= observed
        and (divisor == 1 or sample_start <= sent_ts_ns < deadline)
    ):
        sampler.add((observed - sent_ts_ns) / divisor)
    return (
        phase in (PHASE_WARMUP, PHASE_LATENCY) and sample_start <= observed and in_window
    )


def read_phase_count(command, size):
    prefix = f"{command},{size},"
    for line in sys.stdin:
        if line.startswith(prefix):
            return int(line.removeprefix(prefix))
        if line.strip() in {"STOP", "QUIT"}:
            break
    raise RuntimeError(f"missing phase control {command}")


def phase_commands():
    commands = queue.SimpleQueue()

    def read():
        for line in sys.stdin:
            text = line.strip()
            commands.put((text, time.monotonic()))
            if text in {"STOP", "QUIT"}:
                return

    threading.Thread(target=read, daemon=True).start()
    return commands
