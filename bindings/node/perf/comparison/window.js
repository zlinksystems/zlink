// SPDX-License-Identifier: MPL-2.0
"use strict";

const { setTimeout: delay } = require("node:timers/promises");
const {
  setPhase,
  encodeOperation,
  validateIdentity,
  validTicks,
  ticks,
  seconds,
} = require("./common");

const nsPerMs = 1000000n;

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

async function runWindow({
  mode,
  phase,
  durationNs,
  drainNs,
  drainTimeoutMs,
  appliedHwmBytes,
  streamRequests,
  sequences,
  submitRequest,
  submitSend,
}) {
  const concurrency = sequences.length;
  let submitted = 0;
  let completed = 0;
  let depthArea = 0n;
  let active = 0;
  let peak = 0;
  let failed = false;
  let fail;
  let drainResolve;
  let completedInRound = 0;
  let yieldTurn;
  const start = ticks();
  const end = start + durationNs;
  const deadline = end + drainNs;
  const cpuStart = process.cpuUsage();
  // Read when the duration ends, before the drain, like the Framework's ProcessSampler.
  const cpuUsed = delay(Number(durationNs / nsPerMs)).then(() =>
    process.cpuUsage(cpuStart),
  );
  // The first failure ends the window at once instead of hiding behind the drain deadline.
  const failure = new Promise((_, reject) => {
    fail = (error) => {
      failed = true;
      reject(error);
    };
  });
  failure.catch(() => undefined);
  function finishOperation() {
    if (--active === 0 && drainResolve !== undefined) {
      const resolve = drainResolve;
      drainResolve = undefined;
      resolve();
    }
  }
  // Yield once per round of admissions so immediate completions cannot starve reply polling.
  function yieldAfterRound() {
    if (failed || ticks() >= end) return undefined;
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
    for (let issued = ticks(); issued < end && !failed; issued = ticks()) {
      const body = encodeOperation(message, ++sequences[clientId], issued);
      peak = Math.max(peak, ++active);
      submitted++;
      if (mode === "request") {
        // Capture per-call identity before the stream reuses message for the next operation.
        const expectedSequence = message.sequence;
        const expectedCorrelationId = message.correlationId;
        let operation;
        try {
          operation = submitRequest(body, drainTimeoutMs);
        } catch (error) {
          fail(error);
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
              fail(error);
            } finally {
              finishOperation();
            }
          },
          (error) => {
            fail(error);
            finishOperation();
          },
        );
        await operation.admitted;
        const pause = yieldAfterRound();
        if (pause !== undefined) await pause;
      } else {
        try {
          await submitSend(body);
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
  await withDeadline(Promise.race([Promise.all(lanes), failure]), deadline);
  // Admission ends a lane; replies of its last requests may still be outstanding.
  if (active > 0) {
    const drained = new Promise((resolve) => {
      drainResolve = resolve;
    });
    await withDeadline(Promise.race([drained, failure]), deadline);
  }
  if (failed) await failure;
  const cpu = await cpuUsed;
  return {
    submitted,
    peak,
    window: {
      completed,
      appliedHwmBytes,
      measuredSeconds: seconds(end - start),
      sourceCpuSeconds: (cpu.user + cpu.system) / 1e6,
      metrics: {
        "load.inflight.max": String(peak),
        "load.inflight.mean": Number(depthArea) / Number(end - start),
      },
    },
  };
}

module.exports = { nsPerMs, withDeadline, runWindow };
