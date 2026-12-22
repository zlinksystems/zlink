'use strict';

const fs = require('node:fs');
const { isMainThread, parentPort, threadId } = require('node:worker_threads');
const { trace, metrics } = require('@opentelemetry/api');
const { logs, createNoopLogger } = require('@opentelemetry/api-logs');
const mode = process.env.ZLINK_TEST_TELEMETRY_CASE;
const recordPath = process.env.ZLINK_TEST_TELEMETRY_RECORDS;
if (!isMainThread && mode === 'throwing-preload') throw new Error('telemetry preload failed');

function record(kind, value) {
  fs.appendFileSync(recordPath, JSON.stringify({ kind, thread: isMainThread ? 'main' : 'worker', value }) + '\n');
}

function barrier(path) {
  const deadline = Date.now() + 15000;
  while (!fs.existsSync(path)) {
    if (Date.now() >= deadline) throw new Error('Telemetry fixture barrier was not released.');
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5);
  }
}

if (mode === 'blocked' || mode === 'blocked-trace' || mode === 'overflow-width' || mode === 'diagnostic-overflow') {
  metrics.setGlobalMeterProvider({ getMeter(meterName) { return {
    createCounter(name, options) { return { add(value, attributes) {
      record('metric', { meterName, name, unit: options.unit, value, attributes });
    } }; }
  }; } });
}

if (!isMainThread && mode === 'bootstrap') {
  record('bootstrap-entered');
  parentPort.postMessage('unrelated application preload message');
  barrier(process.env.ZLINK_TEST_TELEMETRY_GATE);
}

if (mode !== 'none' && mode !== 'diagnostic-progress' && mode !== 'common-helper' && !(mode === 'main-only' && !isMainThread)) {
  if (mode !== 'trace' && mode !== 'blocked-trace' && mode !== 'trace-init-failure') {
    if (mode === 'error-filter') {
      const { LoggerProvider } = require('@opentelemetry/sdk-logs');
      const provider = new LoggerProvider({ processors: [{
        enabled(options) { return options.severityNumber >= 17; },
        onEmit(value) { record('log', { eventName: value.eventName, attributes: value.attributes, body: value.body }); },
        forceFlush() { return Promise.resolve(); }, shutdown() { return Promise.resolve(); }
      }] });
      logs.setGlobalLoggerProvider(provider);
      record('unspecified-enabled', logs.getLogger('filter-control').enabled());
    } else {
      logs.setGlobalLoggerProvider({ getLogger() {
        if (mode === 'logger-init-failure') throw new TypeError('logger initialization failed');
        if (mode === 'registered-noop') return createNoopLogger();
        return {
        enabled() { return mode !== 'false-enabled'; },
        emit(value) {
          if (!isMainThread && mode === 'worker-exit') process.exit(23);
          if (mode === 'failures' || mode === 'role-counter-width' || mode === 'fallback-failure') throw new TypeError('logger provider failed');
          record('log', value);
          if (!isMainThread && (mode === 'blocked' || mode === 'overflow-width')) barrier(process.env.ZLINK_TEST_TELEMETRY_GATE);
        }
      }; } });
    }
  }
  if (mode === 'trace' || mode === 'blocked-trace' || mode === 'both' || mode === 'failures' || mode === 'role-counter-width' || mode === 'fallback-failure' || mode === 'trace-init-failure') {
    trace.setGlobalTracerProvider({ getTracer() {
      if (mode === 'trace-init-failure') throw new RangeError('trace initialization failed');
      return { startSpan(eventName, options) {
      if (mode === 'failures' || mode === 'role-counter-width' || mode === 'fallback-failure') throw new RangeError('trace provider failed');
      record('span', { eventName, attributes: options.attributes });
      if (!isMainThread && mode === 'blocked-trace') barrier(process.env.ZLINK_TEST_TELEMETRY_GATE);
      return { setStatus() {}, end() {} };
    } }; } });
  }
}

if (!isMainThread && (mode === 'failures' || mode === 'role-counter-width' || mode === 'fallback-failure')) {
  process.stderr.write = function (message) {
    record('fallback', message);
    if (mode === 'fallback-failure') throw new Error('fallback failed');
    return true;
  };
}


if (!isMainThread && (mode === 'diagnostic-progress' || mode === 'diagnostic-overflow')) {
  const write = fs.writeSync;
  let refusals = mode === 'diagnostic-overflow' ? 3 : 0;
  fs.writeSync = function (fd, chunk, offset, length, ...rest) {
    if (fd !== 2 || !Buffer.isBuffer(chunk)) return write.apply(this, arguments);
    const text = chunk.toString('utf8', offset, offset + length);
    if (text.startsWith('[diagnostic.blocked]')) {
      record('diagnostic-entered');
      barrier(process.env.ZLINK_TEST_TELEMETRY_GATE);
    }
    // A full non-blocking stderr pipe refuses a write; the worker must retry, not drop the record.
    if (text.startsWith('[diagnostic.survivor]') && refusals > 0) {
      refusals -= 1;
      throw Object.assign(new Error('EAGAIN: resource temporarily unavailable, write'), { code: 'EAGAIN' });
    }
    const started = performance.now();
    if (mode === 'diagnostic-progress') Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 500);
    const elapsed = performance.now() - started;
    // The main thread exits once it sees the records, so record a write only after it is done.
    const written = write.call(this, fd, chunk, offset, length, ...rest);
    record('diagnostic-write', { text, threadId, elapsed });
    return written;
  };
}
