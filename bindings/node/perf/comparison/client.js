// SPDX-License-Identifier: MPL-2.0
"use strict";

const { randomUUID } = require("node:crypto");
const { createInterface } = require("node:readline");
const { setTimeout: delay } = require("node:timers/promises");
const {
  zlink,
  createContext,
  runtime,
  payloadPattern,
  identity,
  validateIdentity,
  validTicks,
  request,
  print,
  clockDomainId,
  ticks,
  seconds,
} = require("./common");

async function run(
  mode,
  size,
  concurrency,
  warmupSeconds,
  durationSeconds,
  drainTimeoutMs,
  endpoint,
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

    const runId = randomUUID();
    const cellId = [mode, size].join("-");
    const payload = payloadPattern(size);
    const sequences = Array(concurrency).fill(0);
    let submitted = 0;
    let peakInFlight = 0;
    const nsPerMs = 1000000n;
    const drainNs = BigInt(drainTimeoutMs) * nsPerMs;
    async function withDeadline(work, deadline) {
      const timer = new AbortController();
      const remaining = deadline - ticks();
      try {
        return await Promise.race([
          work,
          delay(Number((remaining + nsPerMs - 1n) / nsPerMs), undefined, {
            signal: timer.signal,
          }).then(() => {
            throw new Error("comparison drain timed out");
          }),
        ]);
      } finally {
        timer.abort();
      }
    }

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
      let completed = 0;
      let depthArea = 0n;
      let active = 0;
      let peak = 0;
      const start = ticks();
      const end = start + BigInt(duration) * 1000000000n;
      const deadline = end + drainNs;
      const appliedHwmBytes = Number(
        context.getCoreHwmBudgetSnapshot().totalAppliedHwmBytes,
      );
      const lanes = sequences.map(async (_, clientId) => {
        for (let issued = ticks(); issued < end; issued = ticks()) {
          const message = {
            ...identity(
              runId,
              cellId,
              phase,
              clientId,
              String(++sequences[clientId]),
            ),
            sentTicks: String(issued),
            clockDomainId,
            returnSpotId: null,
            returnChannel: null,
            payload,
          };
          const body = JSON.stringify(message);
          peak = Math.max(peak, ++active);
          submitted++;
          try {
            if (mode === "request") {
              const echo = JSON.parse(
                await request(socket, body, drainTimeoutMs),
              );
              validateIdentity(message, echo);
              if (
                echo.payload !== message.payload ||
                typeof echo.clockDomainId !== "string" ||
                !echo.clockDomainId ||
                !validTicks(echo.receivedTicks)
              )
                throw new Error("invalid reply payload or fields");
            } else {
              await socket.send().message(Buffer.from(body)).submit().admitted;
            }
            const terminal = ticks();
            if (terminal >= deadline)
              throw new Error("comparison drain timed out");
            if (terminal < end) completed++;
            depthArea += (terminal < end ? terminal : end) - issued;
          } finally {
            active--;
          }
        }
      });
      for (const result of await withDeadline(
        Promise.allSettled(lanes),
        deadline,
      )) {
        if (result.status === "rejected") throw result.reason;
      }
      peakInFlight = Math.max(peakInFlight, peak);
      return {
        completed,
        appliedHwmBytes,
        measuredSeconds: seconds(end - start),
        metrics: {
          "load.inflight.max": String(peak),
          "load.inflight.mean": Number(depthArea) / Number(end - start),
        },
      };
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

const [mode, size, streams, warmup, duration, timeout, endpoint] =
  process.argv.slice(2);
run(
  mode,
  ...[size, streams, warmup, duration, timeout].map(Number),
  endpoint,
).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
