// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  createMetricCollector,
  createRunId,
  currentEpochNs,
  decodeMetricHeader,
  HEADER_SIZE
} = require('../common/perf_metrics');
const { configureTlsServer } = require('../common/perf_tls');
const { parseMultiArgs } = require('./perf_multi_common');
const {
  POLLIN,
  applyContextPolicy,
  applySocketPolicy,
  emitMultiSocketHwmDetail,
  measurementPayload,
  pollEvents,
  waitPollerOne
} = require('./perf_multi_runtime');
const { isStopTokenParts } = require('../perf_stop_token');
const {
  PHASE_WARMUP,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  SETTLE_NS,
  latencySampleNs,
  pacedLatencySeconds,
  summarizePacedMetrics
} = require('./perf_multi_measurement');

const LARGE_MESSAGE_BYTES = 64 * 1024;
const LARGE_ACTIVE_DRAIN_MIN_SECONDS = 10;
const ACTIVE_DRAIN_MIN_SECONDS = 2;
const LARGE_ACTIVE_DRAIN_DURATION_FACTOR = 2;

// The stop token from each sender marks the end of its ordered stream for
// either phase. The receive deadline bounds the count window and its drain.
function runReceiveWindow({
  server, poller, pollBuffer, timer, received, options, runId, phase, windowNs, onFrame
}) {
  const stopNs = currentEpochNs() + windowNs;
  const payloadSize = Math.max(options.msgSize, HEADER_SIZE);
  const drainNs = options.msgSize >= LARGE_MESSAGE_BYTES
    ? BigInt(LARGE_ACTIVE_DRAIN_DURATION_FACTOR) * windowNs : windowNs;
  const minNs = BigInt(options.msgSize >= LARGE_MESSAGE_BYTES
    ? LARGE_ACTIVE_DRAIN_MIN_SECONDS : ACTIVE_DRAIN_MIN_SECONDS) * 1_000_000_000n;
  const drainStopNs = stopNs + (drainNs > minNs ? drainNs : minNs);
  const sampleStartNs = stopNs - windowNs + SETTLE_NS;
  // A single expiration wakes an idle receiver if a peer never sends STOP.
  timer.start(drainStopNs - currentEpochNs(), 1n);
  const header = {};
  let stopped = 0;
  while (true) {
    const before = currentEpochNs();
    if (before >= drainStopNs) return false;
    if (!server.recv(received, zlink.RecvFlags.DontWait)) {
      waitPollerOne(poller, pollBuffer, -1);
      continue;
    }

    const parts = received.parts;
    if (isStopTokenParts(parts)) {
      if (++stopped === options.clients) {
        timer.stop();
        return true;
      }
      continue;
    }
    const data = measurementPayload(parts)?.data();
    if (!data || data.length !== payloadSize) continue;
    const decoded = decodeMetricHeader(data, header);
    if (decoded?.runId === runId && decoded.msgSize === options.msgSize
        && (decoded.phase === phase || (phase === PHASE_LATENCY && decoded.phase === PHASE_WARMUP))) {
      const now = currentEpochNs();
      onFrame(decoded, now, before < stopNs && (phase === PHASE_ACTIVE || now >= sampleStartNs));
    }
  }
}

async function main() {
  const options = parseMultiArgs(process.argv.slice(2));
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'server', 'DEALER_DEALER');
  const server = zlink.createDealerSocket(ctx);
  const poller = zlink.createPoller();
  const timer = zlink.createTimer();
  const received = new zlink.Received();
  let pollBuffer = null;
  let rl = null;

  try {
    applySocketPolicy(server, { transport: options.transport });
    configureTlsServer(server, options.transport);
    server.bind(options.endpoint);
    ctx.recalculateAutoHwm();
    poller.add(server, pollEvents(POLLIN), 0);
    poller.add(timer, 1);
    pollBuffer = zlink.createPollEvents(2);
    console.log(`READY,${options.endpoint}`);

    rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    for await (const line of rl) {
      if (line !== `START,${options.msgSize}`) {
        if (line === 'STOP' || line === 'QUIT') {
          break;
        }
        continue;
      }

      const runId = createRunId();
      const window = { server, poller, pollBuffer, timer, received, options, runId };
      let activeReceived = 0;
      let detailEmitted = false;
      const activeDrained = runReceiveWindow({
        ...window,
        phase: PHASE_ACTIVE,
        windowNs: BigInt(Math.floor(options.duration * 1_000_000_000)),
        onFrame(_header, _now, inWindow) {
          if (inWindow) activeReceived += 1;
          if (!detailEmitted) {
            emitMultiSocketHwmDetail(server, 'endpoint', options.transport, options.msgSize);
            detailEmitted = true;
          }
        }
      });
      if (!activeDrained) throw new Error('DEALER_DEALER active stop token drain timed out');
      if (activeReceived === 0) throw new Error('multi dealer-dealer received no active messages');
      console.log(`PHASE_DRAINED,${options.msgSize},${activeReceived}`);

      const latencySeconds = pacedLatencySeconds(options.duration);
      const latencyCollector = createMetricCollector({
        suite: 'multi', runId, msgSize: options.msgSize, roundTrip: false
      });
      let pacedReceived = 0;
      const drained = runReceiveWindow({
        ...window,
        phase: PHASE_LATENCY,
        windowNs: SETTLE_NS + BigInt(Math.floor(latencySeconds * 1_000_000_000)),
        onFrame(header, now, inWindow) {
          if (inWindow) pacedReceived += 1;
          // The sender stamps PHASE_LATENCY only inside its shared schedule's
          // sample window. The receiver starts waiting before that epoch.
          const sampleNs = latencySampleNs(header, now);
          if (sampleNs === null) return;
          latencyCollector.recordLatencyNs(Number(sampleNs));
        }
      });
      const result = await latencyCollector.finish();
      if (drained && !result.latenciesNs.length && !result.accepted) throw new Error('DEALER_DEALER received no paced latency messages');
      for (const line of summarizePacedMetrics('DEALER_DEALER', options, result, activeReceived, drained)) {
        console.log(line);
      }
      console.log(`PHASE_COMPLETE,${options.msgSize},${pacedReceived}`);
      console.log(`CLIENT_DONE,${options.msgSize}`);
      break;
    }
  } finally {
    rl?.close();
    received.close();
    pollBuffer?.close();
    poller.close();
    timer.close();
    server.close();
    ctx.close();
  }
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}
