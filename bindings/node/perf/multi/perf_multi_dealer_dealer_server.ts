// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  createMetricCollector,
  createRunId,
  currentEpochNs,
  decodeMetricHeader,
  HEADER_SIZE,
  summarizeMetrics
} = require('../common/perf_metrics');
const { configureTlsServer } = require('../common/perf_tls');
const { parseMultiArgs } = require('./perf_multi_common');
const {
  POLLIN,
  applyContextPolicy,
  applySocketPolicy,
  emitMultiSocketHwmDetail,
  pollEvents,
  pollEventHas,
  waitPollerOne,
  waitForConnectionReadyCount
} = require('./perf_multi_runtime');
const { isStopToken } = require('../perf_stop_token');
const {
  MULTI_DRAIN_LIMIT_SECONDS,
  SETTLE_NS,
  isLatencySamplePhase,
  targetRate
} = require('./perf_multi_pubsub_measurement');

// Read once per process: the runner fixes PERF_PART_COUNT before launching
// this process, and this is on the per-message recv path. A per-message
// `process.env` lookup puts harness instrumentation inside the measured path.
const MEASUREMENT_PART_COUNT = process.env.PERF_PART_COUNT === '1' ? 1 : 2;

// DEALER_DEALER server == RECEIVER / MEASURER.
//
// C parity: bindings/c/perf/multi/src/perf_multi_dealer_dealer_server.cpp
// is the DEALER(bind,1) RECEIVER that runs the deadline-bounded receive
// window (run_receive_window ~208-301) and prints RESULT
// (run_one_size_benchmark ~371-455: throughput = recv_count / duration).
// The matching SENDER is perf_multi_dealer_dealer_client.cpp (N DEALER
// sockets, per-socket stop token ~290-293). Node previously had these
// roles inverted; this file now measures, the client now sends. Cross-
// checked against the already-fixed cpp
// bindings/cpp/perf/multi/src/perf_dealer_dealer_server.cpp ("Measurement
// role: drain incoming payloads"). Handshake (PERF_MULTI § 1.5 / 201):
// server prints READY,<endpoint>; runner spawns client; client prints
// CLIENT_READY,<size>; runner sends START,<size> to BOTH; server runs the
// measured receive window; the per-socket stop tokens wake the `-1`
// poller wait but the duration deadline bounds the phase (C ignores
// expected_stop_count, line 299).
async function main() {
  const options = parseMultiArgs(process.argv.slice(2));
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'server', 'DEALER_DEALER');
  const server = zlink.createDealerSocket(ctx);
  const poller = zlink.createPoller();
  const payloadSize = Math.max(options.msgSize, HEADER_SIZE);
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
      const activeStartNs = currentEpochNs();
      const activeStopNs = activeStartNs
        + BigInt(Math.floor(options.duration * 1_000_000_000));
      let activeReceived = 0;

      // C receive window: drain DONTWAIT and count active frames only before
      // the duration deadline. Stop tokens wake the poller but do not define
      // the throughput boundary.
      const received = new zlink.Received();
      let autoHwmDetailEmitted = false;
      while (currentEpochNs() < activeStopNs) {
        const ready = waitPollerOne(poller, pollBuffer, process.platform === 'win32' ? 50 : -1);
        if (!ready || !pollEventHas(ready, POLLIN)) {
          continue;
        }
        while (true) {
          if (!server.recv(received, zlink.RecvFlags.DontWait)) {
            break;
          }
          const parts = received.parts;
          const expectedParts = MEASUREMENT_PART_COUNT;
          if (parts.length !== expectedParts || (expectedParts === 2 && parts[1].data().length !== 0)) {
            received.close();
            continue;
          }
          const data = parts[0].data();
          const receivedBytes = data.length;
          if (isStopToken(data)) {
            continue;
          }
          if (receivedBytes === payloadSize) {
            const header = decodeMetricHeader(data);
            if (header && header.runId === 1 && header.phase === 1
                && header.msgSize === options.msgSize && currentEpochNs() < activeStopNs) {
              activeReceived += 1;
            }
            // PERF_MULTI_TEST_POLICY § 1.6: the Core monitor snapshot falls
            // back to the raw ZLINK_OPT_SNDHWM/RCVHWM default (4,096,000)
            // while the socket still has no attached application pipe
            // (core/src/runtime/sockets/common/socket_base_monitor.cpp:116-123).
            // Take it on the first valid active message like the C reference
            // (bindings/c/perf/multi/src/perf_multi_dealer_dealer_server.cpp:136-142).
            if (!autoHwmDetailEmitted) {
              emitMultiSocketHwmDetail(server, 'endpoint', options.transport, options.msgSize);
              autoHwmDetailEmitted = true;
            }
          }
        }
      }

      // C parity: bindings/c/perf/multi/src/perf_multi_dealer_dealer_server
      // .cpp run_one_size_benchmark (~413-424) drains the tail with
      // drain_phase_until_idle (~303-369, 2.0s max / 50ms idle) AFTER the
      // measure window. This consumes the in-flight payload tail AND the
      // per-socket stop tokens so the SENDER (client)'s blocking per-socket
      // stop-token send completes — without it the sender backpressures
      // forever (server stopped reading) and the runner kills it before
      // the RESULT is collected. The drain does NOT count (window closed).
      const tailMaxNs = 2_000_000_000n;
      const idleNs = 50_000_000n;
      const tailDeadlineNs = currentEpochNs() + tailMaxNs;
      let idleDeadlineNs = currentEpochNs() + idleNs;
      const tailReceived = new zlink.Received();
      while (currentEpochNs() < tailDeadlineNs && currentEpochNs() < idleDeadlineNs) {
        let drained = false;
        while (true) {
          if (!server.recv(tailReceived, zlink.RecvFlags.DontWait)) {
            break;
          }
          drained = true;
        }
        if (drained) {
          idleDeadlineNs = currentEpochNs() + idleNs;
          continue;
        }
        const ready = waitPollerOne(poller, pollBuffer, 50);
        if (ready && pollEventHas(ready, POLLIN)) {
          idleDeadlineNs = currentEpochNs() + idleNs;
        }
      }

      if (activeReceived === 0) throw new Error('multi dealer-dealer received no active messages');
      console.log(`PHASE_DRAINED,${options.msgSize},${activeReceived}`);
      const latencySeconds = Math.max(1,
        Number(process.env.PERF_MULTI_LATENCY_DURATION_SECONDS) || options.duration);
      const latencyStartNs = currentEpochNs();
      const latencyStopNs = latencyStartNs + SETTLE_NS
        + BigInt(Math.floor(latencySeconds * 1_000_000_000));
      const latencyCollector = createMetricCollector({
        suite: 'multi',
        runId: 1,
        msgSize: options.msgSize,
        roundTrip: false
      });
      const pacedStorage = new zlink.Received();
      let pacedReceived = 0;
      const recordPaced = (data, receivedAtNs) => {
        const header = data && decodeMetricHeader(data);
        if (!header || header.runId !== 1 || header.msgSize !== options.msgSize
            || !isLatencySamplePhase(header.phase) || header.seq === 0n
            || header.sentTsNs <= 0n || header.sentTsNs > receivedAtNs) return;
        latencyCollector.recordLatencyNs(Number(receivedAtNs - header.sentTsNs));
        pacedReceived += 1;
      };
      while (currentEpochNs() < latencyStopNs) {
        const ready = waitPollerOne(poller, pollBuffer, 50);
        if (!ready || !pollEventHas(ready, POLLIN)) continue;
        while (server.recv(pacedStorage, zlink.RecvFlags.DontWait)) {
          const data = pacedStorage.parts[0]?.data();
          recordPaced(data, currentEpochNs());
        }
      }
      const pacedDrainStopNs = latencyStopNs
        + BigInt(MULTI_DRAIN_LIMIT_SECONDS) * 1_000_000_000n;
      const pacedIdleNs = 50_000_000n;
      let pacedIdleDeadlineNs = currentEpochNs() + pacedIdleNs;
      while (currentEpochNs() < pacedDrainStopNs
             && currentEpochNs() < pacedIdleDeadlineNs) {
        let drained = false;
        while (server.recv(pacedStorage, zlink.RecvFlags.DontWait)) {
          drained = true;
          recordPaced(pacedStorage.parts[0]?.data(), currentEpochNs());
        }
        if (drained) {
          pacedIdleDeadlineNs = currentEpochNs() + pacedIdleNs;
          continue;
        }
        const ready = waitPollerOne(poller, pollBuffer, 50);
        if (ready && pollEventHas(ready, POLLIN)) {
          pacedIdleDeadlineNs = currentEpochNs() + pacedIdleNs;
        }
      }
      const latencyResult = await latencyCollector.finish();
      const target = targetRate(activeReceived, options.duration);
      console.log(
        `BENCH_DIAG,DEALER_DEALER,${options.msgSize}`
        + `,active_received_rate,${(activeReceived / options.duration).toPrecision(12)}`
        + `,target_sender_rate,${target.toPrecision(12)}`
        + `,paced_received_rate,${(pacedReceived / latencySeconds).toPrecision(12)}`
        + `,latency_samples,${pacedReceived}`
      );
      console.log(`PHASE_COMPLETE,${options.msgSize},${pacedReceived}`);

      for (const resultLine of summarizeMetrics(
        'DEALER_DEALER',
        options.transport,
        options.msgSize,
        latencyResult.latenciesNs,
        options.duration,
        'current',
        activeReceived,
        latencyResult.latencyMeanNs,
        'multi'
      )) {
        console.log(resultLine);
      }
      console.log(`CLIENT_DONE,${options.msgSize}`);
      break;
    }
  } finally {
    rl?.close();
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
