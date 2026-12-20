// SPDX-License-Identifier: MPL-2.0
"use strict";

const { createInterface } = require("node:readline");
const {
  zlink,
  createContext,
  runtime,
  payloadPattern,
  streamRequest,
  startRequest,
  request,
  print,
  ticks,
} = require("./common");
const { nsPerMs, withDeadline, runWindow } = require("./window");

async function run(
  mode,
  size,
  concurrency,
  warmupSeconds,
  durationSeconds,
  drainTimeoutMs,
  endpoint,
  runId,
  cellId,
) {
  const context = createContext();
  const socket = zlink.createDealerSocket(context);
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(1);
  poller.add(socket, [zlink.PollEventFlag.PollCompletion], 0);
  try {
    socket.connect(endpoint);
    // The binding wakes this completion poll when the socket has progress.
    socket.setReadableHandler(() => poller.wait(events, 0));
    print(runtime());
    const input = createInterface({ input: process.stdin });
    const { value: start } = await input[Symbol.asyncIterator]().next();
    input.close();
    if (start !== "START")
      throw new Error("comparison start was not authorized");

    const payload = payloadPattern(size);
    const sequences = Array(concurrency).fill(0);
    const streamRequests = sequences.map((_, clientId) =>
      streamRequest(runId, cellId, clientId, payload),
    );
    let submitted = 0;
    let peakInFlight = 0;
    const drainNs = BigInt(drainTimeoutMs) * nsPerMs;

    async function barrier(body) {
      if (
        (await withDeadline(
          request(socket, body, drainTimeoutMs),
          ticks() + drainNs,
        )) !== "OK"
      )
        throw new Error("invalid comparison barrier reply");
    }

    await barrier(["!start", runId, concurrency].join(" "));

    async function window(phase, duration) {
      const result = await runWindow({
        mode,
        phase,
        durationNs: BigInt(duration) * 1000000000n,
        drainNs,
        drainTimeoutMs,
        appliedHwmBytes: Number(
          context.getCoreHwmBudgetSnapshot().totalAppliedHwmBytes,
        ),
        streamRequests,
        sequences,
        submitRequest: (body, timeout) => startRequest(socket, body, timeout),
        submitSend: (body) =>
          socket.send().message(Buffer.from(body)).submit().admitted,
      });
      submitted += result.submitted;
      peakInFlight = Math.max(peakInFlight, result.peak);
      return result.window;
    }

    await window("warmup", warmupSeconds);
    await barrier("!reset " + submitted);
    const measured = await window("measured", durationSeconds);
    await barrier("!stop " + submitted);
    print({
      ...measured,
      mode,
      payloadSize: size,
      concurrency,
      warmupSeconds,
      durationSeconds,
      drainTimeoutMs,
      submitted,
      peakInFlight,
      nodeRuntime: {
        nodeVersion: process.version,
        v8Version: process.versions.v8,
        execArgv: process.execArgv,
        nodeOptions: process.env.NODE_OPTIONS ?? null,
        uvThreadpoolSize: process.env.UV_THREADPOOL_SIZE ?? null,
      },
      errors: 0,
      sendHwmBytes: Number(socket.options.sendHwm),
      completionBoundary: mode === "send" ? "send-admission" : "typed-echo",
    });
  } finally {
    events.close();
    poller.close();
    socket.close();
    context.close();
  }
}

const args = process.argv.slice(2);
const [
  mode,
  size,
  streams,
  warmup,
  duration,
  timeout,
  endpoint,
  runId,
  cellId,
] = args;
if (args.length !== 9 || !runId.trim() || !cellId.trim())
  throw new Error("expected source workload arguments with run and cell IDs");
run(
  mode,
  ...[size, streams, warmup, duration, timeout].map(Number),
  endpoint,
  runId,
  cellId,
).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
