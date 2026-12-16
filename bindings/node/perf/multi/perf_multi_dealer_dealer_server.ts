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
  waitPollerOne,
  waitForConnectionReadyCount
} = require('./perf_multi_runtime');
const { isStopTokenParts } = require('../perf_stop_token');
const {
  MULTI_DRAIN_LIMIT_NS,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  RECEIVE_POLL_LIMIT_MS,
  SETTLE_NS,
  latencySampleNs,
  pacedLatencySeconds,
  pollTimeoutUntil,
  summarizePacedMetrics
} = require('./perf_multi_measurement');

const LARGE_MESSAGE_BYTES = 64 * 1024;
const LARGE_ACTIVE_DRAIN_MIN_SECONDS = 10;
const ACTIVE_DRAIN_MIN_SECONDS = 2;
const LARGE_ACTIVE_DRAIN_DURATION_FACTOR = 2;

// The stop token from each sender marks the end of its ordered stream for
// either phase. The receive deadline bounds the count window and its drain.
function runReceiveWindow({
  server, poller, pollBuffer, received, options, runId, phase, windowNs, drainNs, onFrame
}) {
  const stopNs = currentEpochNs() + windowNs;
  const payloadSize = Math.max(options.msgSize, HEADER_SIZE);
  const drainStopNs = stopNs + drainNs;
  const header = {};
  let stopped = 0;
  while (true) {
    const hasFrame = server.recv(received, zlink.RecvFlags.DontWait);
    const now = currentEpochNs();
    if (now >= drainStopNs) return false;
    if (!hasFrame) {
      const waitMs = pollTimeoutUntil(drainStopNs, RECEIVE_POLL_LIMIT_MS, now);
      waitPollerOne(poller, pollBuffer, waitMs);
      continue;
    }

    const parts = received.parts;
    if (isStopTokenParts(parts)) {
      if (++stopped === options.clients) return true;
      continue;
    }
    const data = measurementPayload(parts)?.data();
    if (!data || data.length !== payloadSize) continue;
    const decoded = decodeMetricHeader(data, header);
    if (decoded?.runId === runId && decoded.msgSize === options.msgSize && decoded.phase === phase) {
      onFrame(decoded, now, stopNs);
    }
  }
}

async function main() {
  const options = parseMultiArgs(process.argv.slice(2));
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'server', 'DEALER_DEALER');
  const server = zlink.createDealerSocket(ctx);
  const poller = zlink.createPoller();
  const received = new zlink.Received();
  let pollBuffer = null;
  let rl = null;

  try {
    applySocketPolicy(server, { transport: options.transport });
    configureTlsServer(server, options.transport);
    server.bind(options.endpoint);
    ctx.recalculateAutoHwm();
    poller.add(server, pollEvents(POLLIN), 0);
    pollBuffer = zlink.createPollEvents(1);
    const readyBarrier = waitForConnectionReadyCount(server, options.clients);
    console.log(`READY,${options.endpoint}`);

    rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    for await (const line of rl) {
      if (line !== `START,${options.msgSize}`) {
        if (line === 'STOP' || line === 'QUIT') {
          break;
        }
        continue;
      }

      await readyBarrier;
      const runId = createRunId();
      const window = { server, poller, pollBuffer, received, options, runId };
      const activeDrainSeconds = options.msgSize >= LARGE_MESSAGE_BYTES
        ? Math.max(LARGE_ACTIVE_DRAIN_MIN_SECONDS, options.duration * LARGE_ACTIVE_DRAIN_DURATION_FACTOR)
        : Math.max(ACTIVE_DRAIN_MIN_SECONDS, options.duration);
      let activeReceived = 0;
      let detailEmitted = false;
      const activeDrained = runReceiveWindow({
        ...window,
        phase: PHASE_ACTIVE,
        windowNs: BigInt(Math.floor(options.duration * 1_000_000_000)),
        drainNs: BigInt(Math.floor(activeDrainSeconds * 1_000_000_000)),
        onFrame(_header, now, stopNs) {
          if (now < stopNs) activeReceived += 1;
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
        drainNs: MULTI_DRAIN_LIMIT_NS,
        onFrame(header, now) {
          // The sender stamps PHASE_LATENCY only inside its shared schedule's
          // sample window. The receiver starts waiting before that epoch.
          const sampleNs = latencySampleNs(header, now);
          if (sampleNs === null) return;
          latencyCollector.recordLatencyNs(Number(sampleNs));
          pacedReceived += 1;
        }
      });
      const result = await latencyCollector.finish();
      if (drained && pacedReceived === 0) throw new Error('DEALER_DEALER received no paced latency messages');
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
