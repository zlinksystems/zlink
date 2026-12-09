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
  SETTLE_NS,
  pacedLatencySeconds,
  summarizePacedMetrics
} = require('./perf_multi_measurement');

// The stop token from each sender marks the end of its ordered stream for
// either phase. The receive deadline bounds the count window and its drain.
function runReceiveWindow({
  server, poller, pollBuffer, received, options, runId, phase, windowNs, drainNs, onFrame
}) {
  const stopNs = currentEpochNs() + windowNs;
  const payloadSize = Math.max(options.msgSize, HEADER_SIZE);
  const drainStopNs = stopNs + drainNs;
  let stopped = 0;
  while (true) {
    const hasFrame = server.recv(received, zlink.RecvFlags.DontWait);
    const now = currentEpochNs();
    if (now >= drainStopNs) return false;
    if (!hasFrame) {
      const waitMs = Math.ceil(Number(drainStopNs - now) / 1_000_000);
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
    const header = decodeMetricHeader(data);
    if (header?.runId === runId && header.msgSize === options.msgSize && header.phase === phase) {
      onFrame(header, now, stopNs);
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
      const activeDrainSeconds = options.msgSize >= 65536
        ? Math.max(10, options.duration * 2)
        : Math.max(2, options.duration);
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
          if (header.seq === 0n || header.sentTsNs <= 0n || header.sentTsNs > now) return;
          latencyCollector.recordLatencyNs(Number(now - header.sentTsNs));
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

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
