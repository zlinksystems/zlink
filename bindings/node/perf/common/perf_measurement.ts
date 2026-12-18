// SPDX-License-Identifier: MPL-2.0

'use strict';

const { isInvalidMetric } = require('./perf_c_format');

const METRIC_MAGIC = 0x5a4c4e4b;
const HEADER_SIZE = 29;
const PRIMARY_METRICS = ['throughput', 'bandwidth', 'latency', 'latency_p95', 'latency_p99'];
const { isEchoPattern } = require('./perf_pattern');

function warnResultLine(message) {
  console.error(`warning: ${message}`);
}

// PERF_POLICY.md 1.1: every runner reads elapsed time, active deadlines,
// timeouts, drain limits and the metric header `sent_ts_ns` from one monotonic
// clock; wall clock is only for report timestamps. `process.hrtime.bigint()` is
// libuv `uv_hrtime()`, which is `clock_gettime(CLOCK_MONOTONIC)` on Linux, so
// the epoch is boot time and is shared by every perf process on the host — a
// client stamp stays comparable against a server clock. No `Date.now()` anchor
// is applied. This mirrors the C reference
// (bindings/c/perf/multi/common/perf_multi_metric_header.hpp now_ns,
// std::chrono::steady_clock).
function currentEpochNs() {
  return process.hrtime.bigint();
}

// Monotonic milliseconds, for deadline/timeout bookkeeping that needs a Number.
function monotonicMs() {
  return Number(process.hrtime.bigint() / 1_000_000n);
}

function createPayload(size) {
  if (!Number.isInteger(size) || size < HEADER_SIZE) {
    throw new Error(`invalid payload size: ${size}`);
  }
  const payload = Buffer.alloc(size);
  for (let i = HEADER_SIZE; i < payload.length; i += 1) {
    payload[i] = 0x61 + (i % 23);
  }
  return payload;
}

function stampPayload(buffer, values) {
  const sentTsNs = values.sentTsNs ?? currentEpochNs();
  writeMetricHeaderFields(buffer, values);
  writeMetricHeaderTiming(buffer, BigInt(values.seq ?? 0), BigInt(sentTsNs));
}

function writeMetricHeaderFields(buffer, values) {
  buffer.writeUInt32LE(METRIC_MAGIC, 0);
  buffer.writeUInt32LE(values.runId >>> 0, 4);
  buffer.writeUInt8(values.phase & 0xff, 8);
  buffer.writeUInt32LE(values.msgSize >>> 0, 9);
}

function writeMetricHeaderTiming(buffer, seq, sentTsNs) {
  buffer.writeBigUInt64LE(seq, 13);
  buffer.writeBigInt64LE(sentTsNs, 21);
}

function copyMetricHeader(part, scratch, expectedSize?) {
  if (!part) return null;
  const size = part.size();
  if (size < HEADER_SIZE || (expectedSize !== undefined && size !== expectedSize)) return null;
  part.copyTo(scratch, 0, 0, HEADER_SIZE);
  return scratch;
}

function decodeMetricHeader(buffer, header = null) {
  if (!Buffer.isBuffer(buffer) || buffer.length < HEADER_SIZE) {
    return null;
  }
  if (buffer.readUInt32LE(0) !== METRIC_MAGIC) {
    return null;
  }
  const decoded = header ?? {};
  decoded.magic = METRIC_MAGIC;
  decoded.runId = buffer.readUInt32LE(4);
  decoded.phase = buffer.readUInt8(8);
  decoded.msgSize = buffer.readUInt32LE(9);
  decoded.seq = buffer.readBigUInt64LE(13);
  decoded.sentTsNs = buffer.readBigInt64LE(21);
  return decoded;
}

// C parity: bindings/c/perf/single/common/perf_single_one_way.hpp
// recv_single_part_header_flags (~95-113) and perf_single_metric_header.hpp
// decode_header (~106-119) decode the metric header strictly at byte 0 of
// the first part and reject any payload whose size does not match the
// expected payload size. No magic scanning / offset search. The same
// strict contract applies to multi PUBSUB
// (perf_multi_client_helpers.hpp recv_one_message_header ~621-624 decodes
// at offset 0; the capture scan is STREAM-raw-only and unused here).
function decodeMetricHeaderFromParts(parts, expectedSize) {
  const enforceSize = Number.isFinite(expectedSize) && expectedSize > 0;
  for (const part of parts || []) {
    if (!part || typeof part.data !== 'function') {
      continue;
    }
    const data = part.data();
    if (enforceSize && data.length !== expectedSize) {
      return null;
    }
    const header = decodeMetricHeader(data);
    if (header) {
      return header;
    }
  }
  return null;
}

function latencyNsFromPayload(buffer, receivedAtNs = currentEpochNs()) {
  const header = decodeMetricHeader(buffer);
  if (!header) {
    return 0;
  }
  return Number(receivedAtNs - header.sentTsNs);
}

function percentile(sortedValues, q) {
  if (sortedValues.length === 0) {
    return 0;
  }
  const position = (sortedValues.length - 1) * q;
  const lower = Math.floor(position);
  const upper = Math.min(sortedValues.length - 1, lower + 1);
  const fraction = position - lower;
  return sortedValues[lower]
    + (sortedValues[upper] - sortedValues[lower]) * fraction;
}

function computeMetrics(
  latenciesNs,
  durationSeconds,
  msgSize,
  bandwidthMultiplier = 1,
  throughputCount = latenciesNs.length,
  latencyCount = latenciesNs.length,
  latencySumNs = latenciesNs.reduce((sum, value) => sum + value, 0)
) {
  const count = Number.isFinite(latencyCount) && latencyCount >= 0
    ? latencyCount
    : latenciesNs.length;
  const effectiveCount = Number.isFinite(throughputCount) && throughputCount >= 0
    ? throughputCount
    : count;
  const throughput = durationSeconds > 0 ? effectiveCount / durationSeconds : 0;
  const bandwidth = throughput * msgSize * bandwidthMultiplier / 1_000_000;
  const sorted = latenciesNs.slice().sort((a, b) => a - b);
  const latency = count > 0 ? latencySumNs / count : 0;
  const latencyP95 = sorted.length > 0 ? percentile(sorted, 0.95) : latency;
  const latencyP99 = sorted.length > 0 ? percentile(sorted, 0.99) : latency;

  return {
    throughput,
    bandwidth,
    latency: latency / 1_000_000,
    latency_p95: latencyP95 / 1_000_000,
    latency_p99: latencyP99 / 1_000_000
  };
}

function median(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  if ((sorted.length % 2) === 0) {
    return (sorted[mid - 1] + sorted[mid]) / 2;
  }
  return sorted[mid];
}

function medianMetrics(metricsList) {
  return Object.fromEntries(PRIMARY_METRICS.map((metric) => {
    const values = metricsList.map((item) => item[metric]);
    return [metric, values.find(isInvalidMetric) ?? median(values)];
  }));
}

function summarizeMetrics(
  pattern,
  transport,
  msgSize,
  latenciesNs,
  durationSeconds,
  libName = 'current',
  throughputCount = latenciesNs.length,
  exactLatencyMeanNs = null,
  suite = 'single'
) {
  if (!Number.isFinite(throughputCount) || throughputCount <= 0
      || (latenciesNs.length === 0 && !Number.isFinite(exactLatencyMeanNs))) {
    throw new Error(`no measured messages for ${pattern} ${transport} ${msgSize}B`);
  }
  const metrics = computeMetrics(
    latenciesNs,
    durationSeconds,
    msgSize,
    suite === 'multi' && isEchoPattern(pattern, suite) ? 2 : 1,
    throughputCount
  );
  if (Number.isFinite(exactLatencyMeanNs)) {
    metrics.latency = exactLatencyMeanNs / 1_000_000;
    if (latenciesNs.length === 0) {
      metrics.latency_p95 = metrics.latency;
      metrics.latency_p99 = metrics.latency;
    }
  }
  return Object.entries(metrics).map(([metric, value]) => {
    const formatted = value.toFixed(metric.startsWith('latency') ? 6 : 3);
    return `RESULT,${libName},${pattern},${transport},${msgSize},${metric},${formatted}`;
  });
}

function metricLines(pattern, transport, msgSize, metrics, libName = 'current') {
  return PRIMARY_METRICS.map((metric) => {
    const value = metrics[metric];
    if (typeof value !== 'number') {
      throw new Error(`missing metric ${metric} for ${pattern} ${transport} ${msgSize}B`);
    }
    const precision = metric.startsWith('latency') ? 6 : 3;
    return `RESULT,${libName},${pattern},${transport},${msgSize},${metric},${value.toFixed(precision)}`;
  });
}

function collectPrimaryMetrics(pattern, msgSize, lines) {
  const metrics = {};
  for (const line of lines) {
    if (!line.startsWith('RESULT,')) {
      continue;
    }
    const parts = line.split(',');
    if (parts.length !== 7) {
      warnResultLine(`ignoring malformed RESULT line: ${line}`);
      continue;
    }
    if (parts[2] !== pattern || Number(parts[4]) !== msgSize) {
      continue;
    }
    if (PRIMARY_METRICS.includes(parts[5])) {
      if (Object.prototype.hasOwnProperty.call(metrics, parts[5])) {
        warnResultLine(
          `duplicate RESULT metric for ${pattern} ${msgSize}B ${parts[5]}; using last value`
        );
      }
      const metric = parts[5];
      const value = parts[6];
      metrics[metric] = metric.startsWith('latency') && isInvalidMetric(value)
        ? value : Number(value);
    }
  }

  return metrics;
}

function hasPrimaryMetricsFromResultLines(pattern, msgSize, lines) {
  const metrics = collectPrimaryMetrics(pattern, msgSize, lines);
  return PRIMARY_METRICS.every((metric) => metrics[metric] !== undefined);
}

function primaryMetricsFromResultLines(pattern, msgSize, lines) {
  const metrics = collectPrimaryMetrics(pattern, msgSize, lines);

  if (PRIMARY_METRICS.some((metric) => metrics[metric] === undefined)) {
    throw new Error(`missing primary metrics for ${pattern} size ${msgSize}`);
  }

  return metrics;
}

function sleepImmediate() {
  return new Promise((resolve) => setImmediate(resolve));
}

function sleepMillis(ms) {
  return new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));
}

function createRunId(caseOrdinal = 1) {
  if (!Number.isInteger(caseOrdinal) || caseOrdinal <= 0) {
    throw new Error(`invalid run id ordinal: ${caseOrdinal}`);
  }
  return caseOrdinal >>> 0;
}

function createMetricCollector(config) {
  const latenciesNs = [];
  const runId = config.runId >>> 0;
  const msgSize = config.msgSize >>> 0;
  const activeStartNs = config.activeStartNs === undefined
    ? 0n
    : BigInt(config.activeStartNs);
  const activeStopNs = config.activeStopNs === undefined
    ? BigInt('0xffffffffffffffff')
    : BigInt(config.activeStopNs);
  const rttDivisor = config.roundTrip ? 2n : 1n;
  const sampleCapEnv = config.suite === 'multi'
    ? process.env.PERF_MULTI_LATENCY_SAMPLE_CAP
    : process.env.PERF_SINGLE_LATENCY_SAMPLE_CAP;
  const defaultSampleCap = config.suite === 'multi' ? 65_536 : 1_000_000;
  const parsedSampleCap = Number(config.latencySampleCap ?? sampleCapEnv);
  const latencySampleCap = Number.isFinite(parsedSampleCap) && parsedSampleCap >= 0
    ? Math.trunc(parsedSampleCap)
    : defaultSampleCap;
  const acceptDrainCompletions = config.acceptDrainCompletions === true;
  let accepted = 0;
  let rejected = 0;
  let latencyCount = 0;
  let latencySumNs = 0;
  let latencyRng = 0xa341316c;
  let closed = false;

  function addLatency(latencyNs) {
    latencyCount += 1;
    latencySumNs += latencyNs;
    if (latencySampleCap === 0) {
      return;
    }
    if (latenciesNs.length < latencySampleCap) {
      latenciesNs.push(latencyNs);
      return;
    }
    latencyRng = (Math.imul(latencyRng, 1664525) + 1013904223) >>> 0;
    const slot = latencyRng % latencyCount;
    if (slot < latencySampleCap) {
      latenciesNs[slot] = latencyNs;
    }
  }

  function isWithinMeasurementBounds(sentTsNs, recvTsNs) {
    if (recvTsNs < sentTsNs) {
      return false;
    }
    if (acceptDrainCompletions) {
      return sentTsNs >= activeStartNs && sentTsNs <= activeStopNs;
    }
    return sentTsNs > 0n && sentTsNs >= activeStartNs && recvTsNs < activeStopNs;
  }

  return {
    recordPayload(buffer, receivedAtNs) {
      if (closed || !Buffer.isBuffer(buffer)
          || buffer.length !== Math.max(msgSize, HEADER_SIZE)) {
        return;
      }
      if (buffer.readUInt32LE(0) !== METRIC_MAGIC) {
        return;
      }
      if ((buffer.readUInt32LE(4) >>> 0) !== runId
          || (buffer.readUInt32LE(9) >>> 0) !== msgSize) {
        rejected += 1;
        return;
      }
      if (buffer.readUInt8(8) !== 1) {
        return;
      }
      const recvTsNs = BigInt(receivedAtNs);
      const sentTsNs = buffer.readBigInt64LE(21);
      if (!isWithinMeasurementBounds(sentTsNs, recvTsNs)) {
        if (recvTsNs < sentTsNs) rejected += 1;
        return;
      }
      accepted += 1;
      addLatency(Number((recvTsNs - sentTsNs) / rttDivisor));
    },
    record(header, receivedAtNs) {
      if (!header || closed) {
        return;
      }
      if ((header.runId >>> 0) !== runId || (header.msgSize >>> 0) !== msgSize) {
        rejected += 1;
        return;
      }
      if (header.phase !== 1) {
        return;
      }
      const sentTsNs = BigInt(header.sentTsNs);
      const recvTsNs = BigInt(receivedAtNs);
      if (!isWithinMeasurementBounds(sentTsNs, recvTsNs)) {
        if (recvTsNs < sentTsNs) rejected += 1;
        return;
      }
      accepted += 1;
      addLatency(Number((recvTsNs - sentTsNs) / rttDivisor));
    },
    recordLatencyNs(latencyNs) {
      if (closed || typeof latencyNs !== 'number' || latencyNs < 0) {
        return;
      }
      accepted += 1;
      addLatency(latencyNs / Number(rttDivisor));
    },
    async finish() {
      closed = true;
      return {
        latenciesNs,
        latencyMeanNs: latencyCount > 0
          ? latencySumNs / latencyCount
          : null,
        accepted,
        rejected
      };
    },
    close() {
      closed = true;
      return Promise.resolve();
    }
  };
}

module.exports = {
  HEADER_SIZE,
  METRIC_MAGIC,
  PRIMARY_METRICS,
  computeMetrics,
  createMetricCollector,
  createPayload,
  createRunId,
  copyMetricHeader,
  decodeMetricHeader,
  decodeMetricHeaderFromParts,
  currentEpochNs,
  latencyNsFromPayload,
  monotonicMs,
  medianMetrics,
  percentile,
  metricLines,
  hasPrimaryMetricsFromResultLines,
  primaryMetricsFromResultLines,
  sleepImmediate,
  sleepMillis,
  stampPayload,
  writeMetricHeaderFields,
  writeMetricHeaderTiming,
  summarizeMetrics
};
