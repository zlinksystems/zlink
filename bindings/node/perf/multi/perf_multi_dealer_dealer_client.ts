// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  currentEpochNs,
  createPayload,
  createRunId,
  sleepImmediate,
  stampPayload,
} = require('../common/perf_metrics');
const { configureTlsClient } = require('../common/perf_tls');
const { parseMultiArgs } = require('./perf_multi_common');
const {
  POLLCOMPLETION,
  applyContextPolicy,
  applySocketPolicy,
  emitMultiSocketHwmDetail,
  measurementParts,
  pollEvents,
  sendRouted,
  connectClients,
  waitPollerOne
} = require('./perf_multi_runtime');
const { STOP_TOKEN_BYTES } = require('../perf_stop_token');
const {
  MAX_BURST_PER_SENDER,
  pollTimeoutUntil,
  MAX_PACED_WAIT_MS,
  SenderRotation,
  SETTLE_NS,
  SharedSchedule,
  pacedLatencySeconds,
  printDiagnostic,
  targetRate
} = require('./perf_multi_measurement');

const RETAINED_DRAIN_NS = 5_000_000_000n;
const STOP_DRAIN_NS = 10_000_000_000n;

async function drainAdmissions(senders, poll, yieldTurn) {
  const deadline = currentEpochNs() + RETAINED_DRAIN_NS;
  while (senders.blockedCount > 0) {
    senders.checkFailure();
    const waitMs = pollTimeoutUntil(deadline, MAX_PACED_WAIT_MS, currentEpochNs());
    if (!waitMs) throw new Error('DEALER_DEALER admission drain timed out');
    poll?.(waitMs);
    await yieldTurn();
  }
  senders.checkFailure();
}

async function runDealerDealerSendRounds({
  dealers,
  payloads,
  msgSize,
  activeStopNs,
  runId = createRunId(),
  burst = 1,
  maxTurns = Number.POSITIVE_INFINITY,
  submit = sendRouted,
  drainCompletions = null,
  yieldTurn = sleepImmediate
}) {
  let seq = 1n;
  let turns = 0;
  const records = payloads.map(measurementParts);
  const senders = new SenderRotation(null, activeStopNs, dealers.length, currentEpochNs);
  const send = (index, phase) => {
    stampPayload(payloads[index], { phase, runId, msgSize, seq: seq++ });
    return submit(dealers[index], records[index]);
  };

  while (turns < maxTurns && currentEpochNs() < activeStopNs) {
    const submitted = senders.submitDue(send, burst);
    turns += 1;
    drainCompletions?.(senders.waitMs(submitted));
    if (!drainCompletions || senders.blockedCount) await yieldTurn();
  }
  await drainAdmissions(senders, drainCompletions, yieldTurn);
  return { turns, sent: seq - 1n, accepted: senders.acceptedCount };
}

async function main() {
  const options = parseMultiArgs(process.argv.slice(2));
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'client', 'DEALER_DEALER');
  const dealers = [];
  const poller = zlink.createPoller();
  const pollEventsBuffer = zlink.createPollEvents(Math.max(1, options.clients));
  let rl = null;

  try {
    for (let i = 0; i < options.clients; i += 1) {
      const dealer = zlink.createDealerSocket(ctx);
      applySocketPolicy(dealer, { transport: options.transport });
      configureTlsClient(dealer, options.transport);
      dealers.push(dealer);
    }
    await connectClients(dealers, options.endpoint);
    for (let i = 0; i < dealers.length; i += 1) {
      poller.add(dealers[i], pollEvents(POLLCOMPLETION), i);
    }
    ctx.recalculateAutoHwm();
    for (const dealer of dealers) {
      emitMultiSocketHwmDetail(dealer, 'endpoint', options.transport, options.msgSize);
    }

    console.log(`CLIENT_READY,${options.msgSize}`);
    rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    const commands = [];
    let inputClosed = false;
    let pendingCommand = null;
    rl.on('line', (line) => {
      if (pendingCommand) {
        pendingCommand.resolve(line);
        pendingCommand = null;
      } else {
        commands.push(line);
      }
    });
    const closedError = () => new Error('runner closed stdin before DEALER_DEALER finished');
    rl.on('close', () => {
      inputClosed = true;
      pendingCommand?.reject(closedError());
      pendingCommand = null;
    });
    const nextCommand = async () => {
      if (commands.length > 0) return commands.shift();
      if (inputClosed) throw closedError();
      return new Promise((resolve, reject) => { pendingCommand = { resolve, reject }; });
    };
    while (true) {
      const line = await nextCommand();
      if (line === `START,${options.msgSize}`) break;
      if (line === 'STOP' || line === 'QUIT') return;
    }

    const runId = createRunId();
    const payloads = dealers.map(() => createPayload(options.msgSize));
    const poll = (timeoutMs) => waitPollerOne(poller, pollEventsBuffer, timeoutMs);
    const activeStopNs = currentEpochNs() + BigInt(Math.floor(options.duration * 1_000_000_000));
    const activeSendResult = await runDealerDealerSendRounds({
      dealers,
      payloads,
      msgSize: options.msgSize,
      activeStopNs,
      runId,
      burst: MAX_BURST_PER_SENDER,
      drainCompletions: poll
    });
    const sendStops = async () => {
      for (const dealer of dealers) {
        const submission = sendRouted(dealer, [STOP_TOKEN_BYTES]);
        if (submission.result === zlink.SubmitResult.Ok) continue;
        if (submission.result !== zlink.SubmitResult.Backpressured) {
          throw new Error(`DEALER_DEALER stop send rejected: ${submission.result}`);
        }
        let done = false;
        let failure;
        submission.admitted.then(() => { done = true; }, error => { failure = error; });
        const deadline = currentEpochNs() + STOP_DRAIN_NS;
        while (!done && !failure) {
          const waitMs = pollTimeoutUntil(deadline, MAX_PACED_WAIT_MS);
          if (!waitMs) throw new Error('DEALER_DEALER stop send timed out');
          poll(waitMs);
          await sleepImmediate();
        }
        if (failure) throw failure;
      }
    };
    const readPhaseCount = async (token) => {
      const line = await nextCommand();
      const [command, size, count, extra] = line.split(',');
      if (command !== token || size !== String(options.msgSize)
          || !/^[0-9]+$/.test(count) || extra !== undefined) {
        throw new Error(`unexpected ${token} control: ${line}`);
      }
      return Number(count);
    };

    await sendStops();
    const activeReceived = await readPhaseCount('PHASE_PACED');
    const rate = targetRate(activeReceived, options.duration);
    if (!(rate > 0)) throw new Error('DEALER_DEALER active receiver count is zero');
    const latencySeconds = pacedLatencySeconds(options.duration);
    const schedule = new SharedSchedule(currentEpochNs(), rate);
    const pacedStopNs = schedule.epochNs + SETTLE_NS
      + BigInt(Math.floor(latencySeconds * 1_000_000_000));
    const senders = new SenderRotation(schedule, pacedStopNs, dealers.length, currentEpochNs);
    const records = payloads.map((payload) => measurementParts(payload));
    let pacedSeq = activeSendResult.sent + 1n;
    const submitPaced = (index, phase, sentTsNs) => {
      stampPayload(payloads[index], {
        phase, runId, msgSize: options.msgSize, seq: pacedSeq, sentTsNs
      });
      pacedSeq += 1n;
      return sendRouted(dealers[index], records[index]);
    };
    while (currentEpochNs() < pacedStopNs) {
      senders.submitDue(submitPaced);
      poll(schedule.waitMs(currentEpochNs(), pacedStopNs));
      if (senders.blockedCount) await sleepImmediate();
    }
    await drainAdmissions(senders, poll, sleepImmediate);
    await sendStops();

    const pacedReceived = await readPhaseCount('PHASE_COMPLETE');
    printDiagnostic({
      pattern: 'DEALER_DEALER', options, activeSends: activeSendResult.accepted,
      activeReceived, schedule, pacedReceived, latencySeconds
    });
    console.log(`CLIENT_DONE,${options.msgSize}`);
  } finally {
    rl?.close();
    pollEventsBuffer.close();
    poller.close();
    for (const dealer of dealers) {
      dealer.close();
    }
    ctx.close();
  }
}

module.exports = { runDealerDealerSendRounds };

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}
