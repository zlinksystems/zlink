// SPDX-License-Identifier: MPL-2.0
"use strict";

const { createInterface } = require("node:readline");
const { setTimeout: delay } = require("node:timers/promises");
const {
  zlink,
  createContext,
  runtime,
  payloadPattern,
  streamRequest,
  setPhase,
  encodeOperation,
  validateIdentity,
  validTicks,
  startRequest,
  request,
  print,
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
      let firstError;
      let drainResolve;
      let completedInRound = 0;
      let yieldTurn;
      const start = ticks();
      const end = start + BigInt(duration) * 1000000000n;
      const deadline = end + drainNs;
      const appliedHwmBytes = Number(
        context.getCoreHwmBudgetSnapshot().totalAppliedHwmBytes,
      );
      function recordFailure(error) {
        if (firstError === undefined) firstError = error;
      }
      function finishOperation() {
        if (--active === 0 && drainResolve !== undefined) {
          const resolve = drainResolve;
          drainResolve = undefined;
          resolve();
        }
      }
      // Yield once per round of admissions so immediate completions cannot starve reply polling.
      function yieldAfterRound() {
        if (firstError !== undefined || ticks() >= end) return undefined;
        if (yieldTurn !== undefined) return yieldTurn;
        if (++completedInRound < concurrency) return undefined;
        completedInRound = 0;
        yieldTurn = new Promise((resolve) =>
          setImmediate(() => {
            yieldTurn = undefined;
            resolve();
          }),
        );
        return yieldTurn;
      }
      const lanes = sequences.map(async (_, clientId) => {
        const message = streamRequests[clientId];
        setPhase(message, phase);
        for (
          let issued = ticks();
          issued < end && firstError === undefined;
          issued = ticks()
        ) {
          const body = encodeOperation(message, ++sequences[clientId], issued);
          peak = Math.max(peak, ++active);
          submitted++;
          if (mode === "request") {
            // Capture per-call identity before the stream reuses message for the next operation.
            const expectedSequence = message.sequence;
            const expectedCorrelationId = message.correlationId;
            let operation;
            try {
              operation = startRequest(socket, body, drainTimeoutMs);
            } catch (error) {
              recordFailure(error);
              finishOperation();
              throw error;
            }
            operation.reply.then(
              (text) => {
                try {
                  const echo = JSON.parse(text);
                  validateIdentity(
                    message,
                    echo,
                    expectedSequence,
                    expectedCorrelationId,
                  );
                  if (
                    echo.payload !== message.payload ||
                    typeof echo.clockDomainId !== "string" ||
                    !echo.clockDomainId ||
                    !validTicks(echo.receivedTicks)
                  )
                    throw new Error("invalid reply payload or fields");
                  const terminal = ticks();
                  if (terminal >= deadline)
                    throw new Error("comparison drain timed out");
                  if (terminal < end) completed++;
                  depthArea += (terminal < end ? terminal : end) - issued;
                } catch (error) {
                  recordFailure(error);
                } finally {
                  finishOperation();
                }
              },
              (error) => {
                recordFailure(error);
                finishOperation();
              },
            );
            await operation.admitted;
            const pause = yieldAfterRound();
            if (pause !== undefined) await pause;
          } else {
            try {
              await socket.send().message(Buffer.from(body)).submit().admitted;
              const terminal = ticks();
              if (terminal >= deadline)
                throw new Error("comparison drain timed out");
              if (terminal < end) completed++;
              depthArea += (terminal < end ? terminal : end) - issued;
            } finally {
              active--;
            }
          }
        }
      });
      const laneResults = await withDeadline(
        Promise.allSettled(lanes),
        deadline,
      );
      // Admission ends a lane; replies of its last requests may still be outstanding.
      if (active > 0) {
        await withDeadline(
          new Promise((resolve) => {
            drainResolve = resolve;
          }),
          deadline,
        );
      }
      if (firstError !== undefined) throw firstError;
      for (const result of laneResults) {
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
