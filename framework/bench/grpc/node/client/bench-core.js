// SPDX-License-Identifier: MPL-2.0
'use strict';

const os = require('node:os');
const { performance } = require('node:perf_hooks');
const header = require('../shared/bench-metric-header');

const LOGICAL_CORES = os.cpus().length;
const CLIENT_SATURATION_METRIC = 'event_loop_utilization';
const CLIENT_PARALLELISM_CEILING = 1.0;
const ERROR_KIND_LIMIT = 8;
const ERROR_MESSAGE_LIMIT = 200;
// Maximum wait before the completion poll returns to recheck completion or its deadline.
const COMPLETION_POLL_INTERVAL_MS = 50;

class ResourceSample {
  constructor() {
    this.cpuStart = process.cpuUsage();
    this.eluStart = performance.eventLoopUtilization();
    this.startNs = header.nowNs();
  }

  finish() {
    const cpu = process.cpuUsage(this.cpuStart);
    const elu = performance.eventLoopUtilization(this.eluStart);
    const elapsedSeconds = Number(header.nowNs() - this.startNs) / 1e9;
    const cpuSeconds = (cpu.user + cpu.system) / 1e6;
    const cores = elapsedSeconds > 0 ? cpuSeconds / elapsedSeconds : 0;
    return {
      cpuSeconds,
      elapsedSeconds,
      cores,
      cpuPercent: (cores / LOGICAL_CORES) * 100,
      eventLoopUtilization: elu.utilization,
      memoryMb: process.memoryUsage().rss / 1024 / 1024
    };
  }
}

class SourceMetrics {
  constructor(sampleLimit) {
    this.sampleLimit = sampleLimit;
    this.reset();
  }

  reset(deadline, phase = header.PHASE_ACTIVE) {
    this.phase = phase;
    this.deadline = deadline;
    this.completedAtClose = 0;
    this.submitted = 0;
    this.completed = 0;
    this.errors = 0;
    this.inFlight = 0;
    // Indexed by stream number; plain arrays keep the per-message cost a slot write.
    this.streamInFlight = [];
    this.streamPeakInFlight = [];
    this.terminalSnapshot = null;
    this.sampleCount = 0;
    this.sampleSumMicros = 0;
    this.samples = [];
    this.errorSummary = new Map();
    this.otherErrors = 0;
  }

  begin(stream = 0) {
    const now = header.nowNs();
    this.submitted += 1;
    this.inFlight += 1;
    const depth = (this.streamInFlight[stream] ?? 0) + 1;
    this.streamInFlight[stream] = depth;
    if (depth > (this.streamPeakInFlight[stream] ?? 0)) this.streamPeakInFlight[stream] = depth;
    return now;
  }

  complete(started, success, error = null, stream = 0) {
    if (this.terminalSnapshot !== null) return;
    const now = header.nowNs();
    const micros = Number(now - started) / 1000;
    this.inFlight -= 1;
    this.streamInFlight[stream] -= 1;
    if (success) this.completed += 1;
    else {
      this.errors += 1;
      if (error !== null) this.recordError(error);
    }
    if (now < this.deadline) {
      if (success) this.completedAtClose += 1;
      this.sampleCount += 1;
      this.sampleSumMicros += micros;
      if (this.samples.length < this.sampleLimit) this.samples.push(micros);
    }
  }

  recordError(error) {
    const type = error && error.name ? String(error.name) : typeof error;
    let message = error && error.message !== undefined ? String(error.message) : String(error);
    message = message.replace(/[\r\n]/g, ' ').slice(0, ERROR_MESSAGE_LIMIT);
    const key = JSON.stringify([type, message]);
    const existing = this.errorSummary.get(key);
    if (existing !== undefined) {
      existing.count += 1;
    } else if (this.errorSummary.size < ERROR_KIND_LIMIT) {
      this.errorSummary.set(key, { type, message, count: 1 });
    } else {
      this.otherErrors += 1;
    }
  }

  freezeTerminal() {
    this.terminalSnapshot ??= { ...this.result(), abandoned: this.inFlight };
  }

  snapshot() {
    const terminal = this.terminalSnapshot;
    return {
      submitted: this.submitted,
      completed: terminal?.completed ?? this.completed,
      errors: terminal?.errors ?? this.errors,
      received: 0,
      inFlight: terminal?.inFlight ?? this.inFlight,
      peakInFlight: this.peakInFlight
    };
  }

  result() {
    if (this.terminalSnapshot !== null) return this.terminalSnapshot;
    const sorted = this.samples.slice().sort((a, b) => a - b);
    return {
      completed: this.completed,
      completedAtClose: this.completedAtClose,
      errors: this.errors,
      inFlight: this.inFlight,
      peakInFlight: this.peakInFlight,
      abandoned: 0,
      clientErrorSummary: [...this.errorSummary.values()],
      clientErrorOtherCount: this.otherErrors,
      meanMicros: this.sampleCount === 0 ? 0 : this.sampleSumMicros / this.sampleCount,
      p95Micros: percentile(sorted, 0.95),
      p99Micros: percentile(sorted, 0.99)
    };
  }

  get peakInFlight() {
    let total = 0;
    for (const peak of this.streamPeakInFlight) total += peak ?? 0;
    return total;
  }
}

function percentile(sorted, fraction) {
  if (sorted.length === 0) return 0;
  const index = Math.ceil(fraction * sorted.length) - 1;
  return sorted[Math.min(Math.max(index, 0), sorted.length - 1)];
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function sleepImmediate() {
  return new Promise((resolve) => setImmediate(resolve));
}

function pollTimeoutUntil(deadline, maxWaitMs) {
  const remainingNs = deadline - header.nowNs();
  if (remainingNs <= 0n) return 0;
  const remainingMs = Number(remainingNs / 1_000_000n);
  return Math.min(maxWaitMs, Math.max(1, remainingMs));
}

async function resetTarget(statsUrl) {
  const response = await fetch(`${statsUrl}/bench/reset`, { method: 'POST' });
  if (!response.ok) throw new Error(`target reset failed: ${response.status}`);
}

async function targetStats(statsUrl) {
  const response = await fetch(`${statsUrl}/bench/stats`);
  if (!response.ok) throw new Error(`target stats failed: ${response.status}`);
  return response.json();
}

async function waitForRouteReady(probe, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  let last = null;
  while (Date.now() < deadline) {
    try {
      await probe();
      return;
    } catch (error) {
      last = error;
      await delay(20);
    }
  }
  throw new Error(
    `target route did not become ready within ${timeoutMs}ms: ${last && last.message}`
  );
}

function headerRunId(runId) {
  let hash = 2166136261;
  for (const value of Buffer.from(runId, 'utf8')) {
    hash = Math.imul(hash ^ value, 16777619) >>> 0;
  }
  return hash === 0 ? 1 : hash;
}

async function runActive(transport, metrics, options, trigger) {
  await resetTarget(options.targetStatsUrl);
  const resources = new ResourceSample();
  const deadline = header.nowNs() + BigInt(Math.round(trigger.durationMs * 1e6));
  metrics.reset(deadline, trigger.phase === 'warmup' ? header.PHASE_WARMUP : header.PHASE_ACTIVE);
  const runId = headerRunId(trigger.runId);
  const createPayload = transport.createPayload || header.createPayloadBytes;
  let sequence = 0;
  const nextSequence = () => sequence++;
  const boundary = delay(Math.ceil(Number(deadline - header.nowNs()) / 1e6)).then(async () => {
    const usage = resources.finish();
    const target = await targetStats(options.targetStatsUrl);
    return { usage, target };
  });

  let running;
  if (trigger.pattern === 'request-serial') {
    running = requestWorkers(
      1,
      transport,
      metrics,
      trigger,
      runId,
      nextSequence,
      deadline,
      createPayload
    );
  } else if (trigger.pattern === 'request-window') {
    running = requestWorkers(
      trigger.requestWindow,
      transport,
      metrics,
      trigger,
      runId,
      nextSequence,
      deadline,
      createPayload
    );
  } else if (trigger.pattern === 'request-backpressure') {
    running = requestBackpressure(
      trigger.submitConcurrency,
      transport,
      metrics,
      options,
      trigger,
      runId,
      nextSequence,
      deadline,
      createPayload
    );
  } else if (trigger.pattern === 'send-saturation') {
    running = sendWorkers(
      trigger.submitConcurrency,
      transport,
      metrics,
      trigger,
      runId,
      nextSequence,
      deadline,
      createPayload
    );
  } else {
    throw new Error(`unsupported pattern ${trigger.pattern}`);
  }

  const terminal = running.then(() => metrics.freezeTerminal());
  const [active] = await Promise.all([boundary, terminal]);
  const { usage, target } = active;
  const source = metrics.result();
  const send = trigger.pattern === 'send-saturation';
  const completed = send ? target.received : source.completedAtClose;
  const seconds = trigger.durationMs / 1000;
  const meanMicros = send ? target.meanMicros : source.meanMicros;
  const p95Micros = send ? target.p95Micros : source.p95Micros;
  const p99Micros = send ? target.p99Micros : source.p99Micros;
  const throughput = completed / Math.max(0.001, seconds);
  return {
    submitted: metrics.submitted,
    completed: source.completed,
    completed_at_close: source.completedAtClose,
    active_elapsed_ms: trigger.durationMs,
    errors: source.errors,
    client_error_summary: source.clientErrorSummary,
    client_error_other_count: source.clientErrorOtherCount,
    server_errors: target.errors,
    throughput_per_second: throughput,
    bandwidth_mb_s: (throughput * trigger.payloadBytes) / 1_000_000,
    latency_mean_ms: meanMicros / 1000,
    latency_p95_ms: p95Micros / 1000,
    latency_p99_ms: p99Micros / 1000,
    client_cpu_percent: usage.cpuPercent,
    client_memory_mb: usage.memoryMb,
    server_cpu_percent: (target.cpuSeconds / Math.max(0.001, seconds) / LOGICAL_CORES) * 100,
    server_memory_mb: target.workingSetMb,
    client_cores: usage.cores,
    client_parallelism_ceiling: CLIENT_PARALLELISM_CEILING,
    execution_model_ceiling: CLIENT_PARALLELISM_CEILING,
    client_saturation_metric: CLIENT_SATURATION_METRIC,
    event_loop_utilization: usage.eventLoopUtilization,
    peak_in_flight: source.peakInFlight,
    request_window: trigger.pattern === 'request-window' ? trigger.requestWindow : null,
    abandoned: source.abandoned,
    server_received_at_close: send ? target.received : null
  };
}

async function requestWorkers(
  count,
  transport,
  metrics,
  trigger,
  runId,
  nextSequence,
  deadline,
  createPayload
) {
  const workers = Array.from({ length: count }, () =>
    (async () => {
      while (header.nowNs() < deadline) {
        await executeRequest(transport, metrics, trigger, runId, 0, nextSequence(), createPayload);
      }
    })()
  );
  await Promise.all(workers);
}

async function requestBackpressure(
  count,
  transport,
  metrics,
  options,
  trigger,
  runId,
  nextSequence,
  deadline,
  createPayload
) {
  await Promise.all(
    Array.from({ length: count }, (_, stream) =>
      requestBackpressureStream(
        stream,
        transport,
        metrics,
        options,
        trigger,
        runId,
        nextSequence,
        deadline,
        createPayload
      )
    )
  );
}

async function requestBackpressureStream(
  stream,
  transport,
  metrics,
  options,
  trigger,
  runId,
  nextSequence,
  deadline,
  createPayload
) {
  if (typeof transport.requestSubmission === 'function') {
    const pending = new Set();
    const completionPump = transport.requestCompletionPump;
    let blocked = null;
    while (header.nowNs() < deadline) {
      // A backpressured socket skips this sweep only. Its admission task is
      // observed separately so the completion pump and other event-loop work
      // continue to make progress.
      if (blocked === null) {
        const sequence = nextSequence();
        const payload = createPayload(trigger.payloadBytes, runId, metrics.phase, sequence);
        const started = metrics.begin(stream);
        let submission;
        try {
          submission = transport.queuedSubmit
            ? await transport.requestSubmission(stream, payload)
            : transport.requestSubmission(stream, payload);
        } catch (error) {
          metrics.complete(started, false, error, stream);
        }
        if (submission !== undefined) {
          const reply = (async () => {
            try {
              const value = await submission.reply;
              validateReply(value, runId, metrics.phase, trigger.payloadBytes, sequence, transport);
              metrics.complete(started, true, null, stream);
            } catch (error) {
              metrics.complete(started, false, error, stream);
            }
          })();
          pending.add(reply);
          reply.finally(() => pending.delete(reply));
          if (completionPump === undefined || submission.result === transport.backpressuredResult) {
            blocked = submission.admitted.catch(() => {});
            blocked.finally(() => {
              blocked = null;
            });
          }
        }
      }
      if (completionPump !== undefined) {
        completionPump.poll(
          blocked === null ? 0 : pollTimeoutUntil(deadline, COMPLETION_POLL_INTERVAL_MS)
        );
        await sleepImmediate();
      } else {
        if (blocked !== null) await blocked;
        // Yield to the event loop every iteration as the binding path above does. An already
        // resolved admission only runs microtasks, so without this the loop never reaches the
        // poll phase and replies wait until Core capacity fills (~14k requests in flight).
        await sleepImmediate();
      }
    }

    const drainDeadline = header.nowNs() + BigInt(options.drainBoundMs) * 1_000_000n;
    while ((pending.size > 0 || blocked !== null) && header.nowNs() < drainDeadline) {
      completionPump?.poll(pollTimeoutUntil(drainDeadline, COMPLETION_POLL_INTERVAL_MS));
      await sleepImmediate();
    }
    return;
  }

  const pending = new Set();
  let issuedSinceYield = 0;
  while (header.nowNs() < deadline) {
    const operation = executeRequest(
      transport,
      metrics,
      trigger,
      runId,
      stream,
      nextSequence(),
      createPayload
    );
    pending.add(operation);
    operation.finally(() => pending.delete(operation));
    issuedSinceYield += 1;
    if (issuedSinceYield === 256) {
      issuedSinceYield = 0;
      await new Promise((resolve) => setImmediate(resolve));
    }
  }
  if (pending.size === 0) return;
  await Promise.race([Promise.all([...pending]), delay(options.drainBoundMs)]);
}

async function sendWorkers(
  count,
  transport,
  metrics,
  trigger,
  runId,
  nextSequence,
  deadline,
  createPayload
) {
  const workers = Array.from({ length: count }, (_, stream) =>
    (async () => {
      while (header.nowNs() < deadline) {
        const sequence = nextSequence();
        const payload = createPayload(trigger.payloadBytes, runId, metrics.phase, sequence);
        const started = metrics.begin(stream);
        try {
          if (typeof transport.sendSubmission === 'function') {
            const submission = transport.sendSubmission(stream, payload);
            if (submission.result === transport.backpressuredResult) {
              await transport.awaitSendCompletion(submission.admitted);
            }
          } else {
            await transport.send(stream, payload);
          }
          metrics.complete(started, true, null, stream);
        } catch (error) {
          metrics.complete(started, false, error, stream);
        }
        // Keep all logical send streams and completion callbacks runnable when
        // a normal submission does not otherwise await anything.
        await sleepImmediate();
      }
    })()
  );
  await Promise.all(workers);
}

async function executeRequest(transport, metrics, trigger, runId, stream, sequence, createPayload) {
  const payload = createPayload(trigger.payloadBytes, runId, metrics.phase, sequence);
  const started = metrics.begin(stream);
  try {
    const reply = await transport.request(stream, payload);
    validateReply(reply, runId, metrics.phase, trigger.payloadBytes, sequence, transport);
    metrics.complete(started, true, null, stream);
  } catch (error) {
    metrics.complete(started, false, error, stream);
  }
}

function validateReply(reply, runId, phase, payloadBytes, sequence, transport) {
  if (typeof transport.validateReply === 'function') {
    transport.validateReply(reply, runId, phase, payloadBytes, sequence);
    return;
  }
  const decoded = header.decode(reply);
  if (!header.isExpected(decoded, runId, phase, payloadBytes, sequence)) {
    throw new Error('echo reply did not carry the expected metric header');
  }
}

function streamDescription(pattern, requestWindow, submitConcurrency) {
  if (pattern === 'request-serial') {
    return { count: 1, inFlightPerStream: 1, implementation: 'Node Promise; one sequential loop' };
  }
  if (pattern === 'request-window') {
    return {
      count: 1,
      inFlightPerStream: requestWindow,
      implementation: `Node event loop; ${requestWindow} Promises share one logical-stream window`
    };
  }
  if (pattern === 'request-backpressure') {
    return {
      count: submitConcurrency,
      inFlightPerStream: null,
      implementation:
        'Node event loop; one submit loop per logical stream; reply stages separate; pause each stream only on BACKPRESSURED admission'
    };
  }
  if (pattern === 'send-saturation') {
    return {
      count: submitConcurrency,
      inFlightPerStream: 1,
      implementation: 'Node loop per logical stream; pause only on BACKPRESSURED admission'
    };
  }
  throw new Error(`unknown pattern ${pattern}`);
}

module.exports = {
  LOGICAL_CORES,
  CLIENT_SATURATION_METRIC,
  CLIENT_PARALLELISM_CEILING,
  COMPLETION_POLL_INTERVAL_MS,
  SourceMetrics,
  delay,
  sleepImmediate,
  pollTimeoutUntil,
  waitForRouteReady,
  headerRunId,
  runActive,
  streamDescription
};
