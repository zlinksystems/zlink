// SPDX-License-Identifier: MPL-2.0

'use strict';

const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const { configureTlsServer } = require('../common/perf_tls');
const { packetFrame } = require('./perf_multi_stream_frame');
const {
  parseMultiArgs
} = require('./perf_multi_common');
const {
  POLLIN, POLLCOMPLETION, pollEvents, waitPollerOne,
  applyContextPolicy,
  applySocketPolicy,
  emitMultiSocketHwmDetail,
  waitForConnectionReadyCount,
} = require('./perf_multi_runtime');

function sleepImmediate() {
  return new Promise((resolve) => setImmediate(resolve));
}

function streamStartTimeoutMs(environment = process.env) {
  for (const name of [
    'PERF_MULTI_CONNECT_READY_TIMEOUT_MS',
    'PERF_CONNECT_READY_TIMEOUT_MS'
  ]) {
    const value = Number(environment[name]);
    if (Number.isFinite(value) && value > 0) {
      return Math.trunc(value);
    }
  }
  return 10_000;
}

function createStreamControlBarrier(rl, msgSize, timeoutMs = streamStartTimeoutMs()) {
  const expected = `START,${msgSize}`;
  let phase = 'waiting';
  let stopRequested = false;
  let resolveStart;
  let rejectStart;
  const start = new Promise<void>((resolve, reject) => {
    resolveStart = resolve;
    rejectStart = reject;
  });
  const timer = setTimeout(() => {
    if (phase === 'waiting') {
      phase = 'failed';
      rejectStart(new Error(`stream server timeout waiting for ${expected}`));
    }
  }, timeoutMs);
  const onLine = (rawLine) => {
    const line = String(rawLine).trim();
    if (!line) {
      return;
    }
    if (phase === 'waiting') {
      clearTimeout(timer);
      if (line === expected) {
        phase = 'active';
        resolveStart();
      } else {
        phase = 'failed';
        rejectStart(new Error(
          `stream server token mismatch: got ${line}, expected ${expected}`
        ));
      }
      return;
    }
    if (phase === 'active' && (line === 'STOP' || line === 'QUIT')) {
      stopRequested = true;
    }
  };
  rl.on('line', onLine);
  return {
    start,
    stopRequested: () => stopRequested,
    close() {
      clearTimeout(timer);
      rl.off('line', onLine);
    }
  };
}

async function main() {
  const options = parseMultiArgs(process.argv.slice(2));
  const ctx = zlink.createContext();
  applyContextPolicy(ctx, 'server', 'STREAM');
  const stream = zlink.createStreamSocket(ctx);
  const packet = new zlink.StreamPacket();
  let rl = null;
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(1);

  try {
    applySocketPolicy(stream);
    stream.options.recvMode = zlink.StreamRecvMode.Packet;
    configureTlsServer(stream, options.transport);
    let bindCompleted = false;
    let bindError = null;
    const connectionsReady = waitForConnectionReadyCount(
      stream,
      options.clients,
      () => {
        try {
          stream.bind(options.endpoint);
          bindCompleted = true;
        } catch (error) {
          bindError = error;
          throw error;
        }
      },
      streamStartTimeoutMs()
    ).then(
      () => null,
      (error) => error
    );
    if (!bindCompleted) {
      const connectionError = bindError || await connectionsReady;
      throw connectionError
        || new Error('stream server failed to bind before connection barrier');
    }
    rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    const control = createStreamControlBarrier(rl, options.msgSize);
    console.log(`READY,${options.endpoint}`);
    try {
      await control.start;
      const connectionError = await connectionsReady;
      if (connectionError) {
        throw connectionError;
      }
      ctx.recalculateAutoHwm();
      emitMultiSocketHwmDetail(
        stream,
        'server-connected',
        options.transport,
        options.msgSize
      );
      console.log(`SERVER_START_READY,${options.msgSize}`);

      const receive = pollEvents(POLLIN | POLLCOMPLETION);
      const completion = pollEvents(POLLCOMPLETION);
      poller.add(stream, receive, 0);
      while (!control.stopRequested()) {
        const ready = waitPollerOne(poller, events, 100);
        if (ready && (ready.revents & POLLIN)) {
          while (stream.recvPacket(packet, zlink.RecvFlags.DontWait)) {
            const frame = packetFrame(packet.header.data(), packet.body.data());
            const submission = stream.send(packet.routingId).message(frame).submit();
            packet.close();
            if (submission.result === zlink.SubmitResult.Ok) continue;
            if (submission.result !== zlink.SubmitResult.Backpressured) {
              throw new Error(`STREAM echo rejected: ${submission.result}`);
            }

            // The shared raw peer has one unresolved packet per connection.
            // The C server suspends all reads while its single echo is retained.
            let admitted = false;
            let failure;
            let deadline = 0n;
            submission.admitted.then(() => { admitted = true; }, error => { failure = error; });
            poller.modify(stream, completion);
            while (!admitted && !failure) {
              await sleepImmediate();
              if (admitted || failure) break;
              if (control.stopRequested()) {
                const now = process.hrtime.bigint();
                if (!deadline) deadline = now + 10_000_000_000n;
                if (now >= deadline) throw new Error('stream_stop_undelivered');
              }
              waitPollerOne(poller, events, 100);
            }
            if (failure) throw failure;
            poller.modify(stream, receive);
            break;
          }
        }
        await sleepImmediate();
      }
    } finally {
      control.close();
    }
  } finally {
    events.close();
    poller.close();
    rl?.close();
    packet.close();
    stream.close();
    ctx.close();
  }
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}

module.exports = {
  createStreamControlBarrier,
  streamStartTimeoutMs
};
