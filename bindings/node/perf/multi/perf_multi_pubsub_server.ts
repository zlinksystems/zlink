// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  createPayload,
  createRunId,
  HEADER_SIZE,
  sleepImmediate,
  stampPayload
} = require('../common/perf_metrics');
const { configureTlsServer } = require('../common/perf_tls');
const { resolveMultiConnectReadyTimeoutMs } = require('../common/perf_args');
const { parseMultiArgs } = require('./perf_multi_common');
const {
  applyContextPolicy,
  applySocketPolicy,
  emitMultiSocketHwmDetail,
  measurementParts,
  trySocketPublish
} = require('./perf_multi_runtime');
const {
  MAX_BURST_PER_SENDER,
  PHASE_ACTIVE,
  PHASE_LATENCY,
  PHASE_WARMUP,
  MULTI_DRAIN_LIMIT_NS,
  SharedSchedule,
  pacedLatencySeconds,
  printDiagnostic,
  targetRate
} = require('./perf_multi_measurement');
const TOPIC = 'bench';
const monotonicNs = () => process.hrtime.bigint();

async function main() {
  const options = parseMultiArgs(process.argv.slice(2));
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'server', 'PUBSUB');
  const pub = zlink.createPubSocket(ctx);
  const payload = createPayload(options.msgSize);
  const measurementRecord = measurementParts(payload);
  let rl = null;

  try {
    applySocketPolicy(pub, {
      noDrop: Number(process.env.PERF_MULTI_PUBSUB_XPUB_NODROP ?? 0) !== 0
    });
    configureTlsServer(pub, options.transport);
    pub.bind(options.endpoint);
    ctx.recalculateAutoHwm();
    emitMultiSocketHwmDetail(pub, 'endpoint', options.transport, options.msgSize);
    console.log(`READY,${options.endpoint}`);

    let activeDone = false;
    let catchUpReceiptNs = 0n;
    const commandQueue = [];
    const commandWaiters = [];
    let inputClosed = false;
    rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    rl.on('line', (line) => {
      if (line === `PHASE_CATCHUP,${options.msgSize}`) {
        if (catchUpReceiptNs === 0n) catchUpReceiptNs = monotonicNs();
        return;
      }
      const resolve = commandWaiters.shift();
      if (resolve) resolve(line);
      else commandQueue.push(line);
    });
    rl.on('close', () => {
      inputClosed = true;
      while (commandWaiters.length > 0) commandWaiters.shift()(null);
    });
    const nextCommand = () => commandQueue.length > 0
      ? Promise.resolve(commandQueue.shift())
      : inputClosed ? Promise.resolve(null)
        : new Promise((resolve) => commandWaiters.push(resolve));
    const waitForPhaseCommand = async (phase, timeoutMs, parse) => {
      let timer;
      const waitForCommand = async () => {
        while (true) {
          const command = await nextCommand();
          if (command === null || command === 'STOP' || command === 'QUIT') return null;
          const value = parse(command);
          if (value !== null) return value;
        }
      };
      try {
        return await Promise.race([
          waitForCommand(),
          new Promise((_, reject) => {
            timer = setTimeout(() => reject(new Error(`PUBSUB timed out waiting for ${phase}`)),
              timeoutMs);
          })
        ]);
      } finally {
        clearTimeout(timer);
      }
    };
    const drainWaitMs = Number(MULTI_DRAIN_LIMIT_NS) / 1e6 + resolveMultiConnectReadyTimeoutMs();
    while (true) {
      const line = await nextCommand();
      if (line === null) break;
      if (line !== `START,${options.msgSize}` || activeDone) {
        if (line === 'STOP' || line === 'QUIT') {
          break;
        }
        continue;
      }

      const runId = createRunId(1);
      const activeStopNs = process.hrtime.bigint() + BigInt(Math.floor(options.duration * 1_000_000_000));
      let seq = 1n;
      while (process.hrtime.bigint() < activeStopNs) {
        stampPayload(payload, { phase: PHASE_ACTIVE, runId, msgSize: options.msgSize, seq });
        while (!trySocketPublish(pub, TOPIC, measurementRecord)) {
          await sleepImmediate();
        }
        seq += 1n;
      }
      const activeSends = Number(seq - 1n);
      const activeMarker = createPayload(HEADER_SIZE);
      stampPayload(activeMarker, {
        phase: PHASE_ACTIVE, runId, msgSize: options.msgSize, seq: 0n, sentTsNs: 0n
      });
      while (!trySocketPublish(pub, TOPIC, measurementParts(activeMarker))) {
        await sleepImmediate();
      }
      console.log(`PHASE_DONE,${options.msgSize},${PHASE_ACTIVE}`);
      const activeReceived = await waitForPhaseCommand('PHASE_PACED', drainWaitMs, (command) => {
        const match = /^PHASE_PACED,([0-9]+),([0-9]+)$/.exec(command);
        return match && Number(match[1]) === options.msgSize ? Number(match[2]) : null;
      });
      if (activeReceived === null) return;

      const latencySeconds = pacedLatencySeconds(options.duration);
      const rate = targetRate(activeReceived, options.duration);
      if (rate <= 0) throw new Error('PUBSUB active receiver count is zero');
      const schedule = new SharedSchedule(monotonicNs(), rate);
      const epochNs = schedule.epochNs;
      const latencyDurationNs = BigInt(Math.floor(latencySeconds * 1e9));
      const catchUpDeadlineNs = epochNs + latencyDurationNs;
      const phaseDeadlineNs = catchUpDeadlineNs + latencyDurationNs;
      let pacedSeq = 1n;
      let caughtUp = false;
      while (monotonicNs() < phaseDeadlineNs) {
        const nowNs = monotonicNs();
        caughtUp = catchUpReceiptNs >= epochNs && catchUpReceiptNs <= catchUpDeadlineNs;
        const endNs = caughtUp ? catchUpReceiptNs + latencyDurationNs : phaseDeadlineNs;
        if (nowNs >= endNs) break;
        if (!schedule.due(nowNs)) {
          const waitMs = schedule.waitMs(nowNs, endNs);
          if (waitMs > 0) {
            await new Promise((resolve) => setTimeout(resolve, waitMs));
          }
          continue;
        }
        stampPayload(payload, {
          phase: caughtUp && nowNs >= catchUpReceiptNs ? PHASE_LATENCY : PHASE_WARMUP,
          runId,
          msgSize: options.msgSize,
          seq: pacedSeq
        });
        while (!trySocketPublish(pub, TOPIC, measurementRecord)) await sleepImmediate();
        pacedSeq += 1n;
        schedule.accepted(monotonicNs());
        // stdin delivers catch-up on the same event loop even when every send is due.
        if (!caughtUp && schedule.acceptedCount % MAX_BURST_PER_SENDER === 0) await sleepImmediate();
      }
      const latencyMarker = createPayload(HEADER_SIZE);
      stampPayload(latencyMarker, {
        phase: PHASE_LATENCY, runId, msgSize: options.msgSize, seq: 0n, sentTsNs: 0n
      });
      while (!trySocketPublish(pub, TOPIC, measurementParts(latencyMarker))) await sleepImmediate();
      console.log(`PHASE_DONE,${options.msgSize},${PHASE_LATENCY}`);
      const pacedReceived = await waitForPhaseCommand('PHASE_COMPLETE', drainWaitMs + latencySeconds * 1000,
        (command) => {
          const match = /^PHASE_COMPLETE,([0-9]+),([0-9]+)$/.exec(command);
          return match && Number(match[1]) === options.msgSize ? Number(match[2]) : null;
        }
      );
      if (pacedReceived === null) return;
      printDiagnostic({
        pattern: 'PUBSUB', options, activeSends, activeReceived, schedule, pacedReceived,
        latencySeconds, catchUpSeconds: caughtUp ? Number(catchUpReceiptNs - epochNs) / 1e9 : -1
      });
      if (schedule.lateCount) {
        console.log(`REFERENCE,current,PUBSUB,${options.transport},${options.msgSize},sender_late,${schedule.lateCount}`);
      }
      activeDone = true;
    }
  } finally {
    rl?.close();
    pub.close();
    ctx.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
