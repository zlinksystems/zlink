// SPDX-License-Identifier: MPL-2.0
"use strict";

const { performance } = require("node:perf_hooks");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const zlink = require("../../dist/index.js");
const {
  packetFrame,
} = require("../../dist-tools/perf/multi/perf_multi_stream_frame.js");

// The multi STREAM server owns the finite shutdown drain limit.
const streamDrainLimitMs = Number(
  readFileSync(
    path.join(__dirname, "../../../cpp/perf/multi/stream_drain_timeout_ms.txt"),
    "utf8",
  ),
);
const readyTimeoutMs = Number(
  process.env.PERF_MULTI_CONNECT_READY_TIMEOUT_MS ||
    process.env.PERF_CONNECT_READY_TIMEOUT_MS ||
    10000,
);
const drainTimeoutMs = streamDrainLimitMs;
// bindings/cpp/perf/multi/common/perf_stream_frame.hpp:14 (stream_poll_interval).
const STREAM_POLL_INTERVAL_MS = 10;
const yieldToCallbacks = () => new Promise((resolve) => setImmediate(resolve));

function payloadPattern(size) {
  const bytes = Buffer.allocUnsafe(size);
  for (let i = 0; i < size; i += 1)
    bytes[i] = (31 * i + 17 * Math.floor(i / 251) + 29) % 256;
  return bytes.toString("base64");
}

async function run(mode, size, concurrency, warmupSeconds, durationSeconds) {
  if (
    !["send", "request"].includes(mode) ||
    ![1024, 4096].includes(size) ||
    !Number.isSafeInteger(concurrency) ||
    concurrency < 1 ||
    !Number.isSafeInteger(warmupSeconds) ||
    warmupSeconds < 0 ||
    !Number.isSafeInteger(durationSeconds) ||
    durationSeconds < 1 ||
    !Number.isFinite(readyTimeoutMs) ||
    readyTimeoutMs < 1 ||
    !Number.isFinite(drainTimeoutMs) ||
    drainTimeoutMs < 1
  )
    throw new Error("invalid comparison cell");

  const ctx = zlink.createContext();
  const stream = zlink.createStreamSocket(ctx);
  const packet = new zlink.StreamPacket();
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(1);
  const ready = [];
  const pending = new Map();
  const admissions = new Set();
  const sequences = new Array(concurrency).fill(0);
  const payload = payloadPattern(size);
  let inFlight = 0;
  let peakInFlight = 0;
  let completed = 0;
  let warmupCompleted = 0;
  let failure = null;
  try {
    stream.options.recvMode = zlink.StreamRecvMode.Packet;
    stream.options.tcpNoDelay = true;
    poller.add(
      stream,
      [zlink.PollEventFlag.PollIn, zlink.PollEventFlag.PollCompletion],
      0,
    );
    stream.bind("tcp://127.0.0.1:*");
    process.stdout.write(`${stream.options.lastEndpoint}\n`);

    // The raw peer sends one framed READY packet. Its binding routing id is
    // the exact target used by every client-to-server submission.
    const readyDeadline = performance.now() + readyTimeoutMs;
    while (!stream.recvPacket(packet, zlink.RecvFlags.DontWait)) {
      if (performance.now() >= readyDeadline)
        throw new Error("STREAM peer readiness timed out");
      poller.wait(events, STREAM_POLL_INTERVAL_MS);
      await yieldToCallbacks();
    }
    if (!packet.routingId || packet.body?.data().toString("utf8") !== "READY")
      throw new Error("invalid STREAM peer readiness packet");
    const route = zlink.RoutingId.from(packet.routingId.toBytes());
    packet.close();
    ctx.recalculateAutoHwm();
    const sendHwmBytes = Number(stream.options.sendHwm);

    // All logical slots exist before the warmup clock starts.
    for (let clientId = 0; clientId < concurrency; clientId += 1)
      ready.push(clientId);
    const started = performance.now();
    const measureStart = started + warmupSeconds * 1000;
    const measureEnd = measureStart + durationSeconds * 1000;

    function submit(clientId) {
      const now = performance.now();
      const sequence = ++sequences[clientId];
      const request = {
        runId: "binding-comparison",
        cellId: `${mode}-${size}`,
        resetSeq: now < measureStart ? "0" : "1",
        phase: now < measureStart ? "warmup" : "measured",
        clientId,
        sequence: String(sequence),
        correlationId: `${mode}-${size}/${now < measureStart ? "warmup" : "measured"}/${clientId}/${sequence}`,
        sentTicks: String(Date.now() * 1000000),
        clockDomainId: "binding-node-unix",
        returnSpotId: null,
        returnChannel: null,
        payload,
      };
      const submission = stream
        .send(route)
        .message(
          packetFrame(Buffer.alloc(0), Buffer.from(JSON.stringify(request))),
        )
        .submit();
      admissions.add(submission.admitted);
      submission.admitted.then(
        () => admissions.delete(submission.admitted),
        () => admissions.delete(submission.admitted),
      );
      inFlight += 1;
      peakInFlight = Math.max(peakInFlight, inFlight);
      if (mode === "request") pending.set(request.correlationId, request);
      submission.admitted.then(
        () => {
          if (mode !== "send") return;
          inFlight -= 1;
          const finished = performance.now();
          if (
            request.phase === "measured" &&
            finished >= measureStart &&
            finished < measureEnd
          )
            completed += 1;
          else if (request.phase === "warmup" && finished < measureStart)
            warmupCompleted += 1;
          ready.push(clientId);
        },
        (error) => {
          failure ??= error;
        },
      );
    }

    let drainDeadline = null;
    while (true) {
      const now = performance.now();
      if (failure) throw failure;
      poller.wait(events, 0);
      let progressed = false;
      if (mode === "request") {
        while (stream.recvPacket(packet, zlink.RecvFlags.DontWait)) {
          progressed = true;
          try {
            if (!packet.routingId?.equals(route))
              throw new Error("reply routing id mismatch");
            const reply = JSON.parse(packet.body.data().toString("utf8"));
            const request = pending.get(reply.correlationId);
            if (!request) throw new Error("unknown reply correlation");
            for (const key of [
              "runId",
              "cellId",
              "resetSeq",
              "phase",
              "clientId",
              "sequence",
              "correlationId",
            ]) {
              if (reply[key] !== request[key])
                throw new Error(`reply ${key} mismatch`);
            }
            if (
              reply.payload !== payload ||
              !reply.clockDomainId ||
              !/^\d+$/.test(reply.receivedTicks)
            )
              throw new Error("reply payload or timestamp mismatch");
            pending.delete(reply.correlationId);
            inFlight -= 1;
            const finished = performance.now();
            if (
              request.phase === "measured" &&
              finished >= measureStart &&
              finished < measureEnd
            )
              completed += 1;
            else if (request.phase === "warmup" && finished < measureStart)
              warmupCompleted += 1;
            ready.push(request.clientId);
          } finally {
            packet.close();
          }
        }
      }
      if (now < measureEnd) {
        progressed ||= ready.length > 0;
        for (let next = 0; next < ready.length; next += 1) submit(ready[next]);
        ready.length = 0;
      } else if (drainDeadline === null) {
        drainDeadline = now + drainTimeoutMs;
      }
      if (now >= measureEnd && inFlight === 0) break;
      if (drainDeadline !== null && performance.now() >= drainDeadline)
        throw new Error("STREAM completion drain timed out");
      if (!progressed) poller.wait(events, STREAM_POLL_INTERVAL_MS);
      await yieldToCallbacks();
    }
    if (peakInFlight !== concurrency)
      throw new Error(
        `in-flight peak ${peakInFlight} differs from concurrency ${concurrency}`,
      );
    return {
      mode,
      payloadSize: size,
      concurrency,
      warmupSeconds,
      durationSeconds,
      completed,
      warmupCompleted,
      errors: 0,
      completionBoundary: mode === "send" ? "send-admission" : "typed-echo",
      peakInFlight,
      sendHwmBytes,
      loadedAddonFile: Object.keys(require.cache).find((file) =>
        file.endsWith("/zlink.node"),
      ),
    };
  } finally {
    packet.close();
    events.close();
    poller.close();
    let timer;
    try {
      await Promise.race([
        Promise.allSettled(admissions),
        new Promise((_, reject) => {
          timer = setTimeout(
            () => reject(new Error("STREAM admission drain timed out")),
            drainTimeoutMs,
          );
        }),
      ]);
    } finally {
      clearTimeout(timer);
      stream.close();
      ctx.close();
    }
  }
}

if (require.main === module) {
  const [mode, size, concurrency, warmupSeconds, durationSeconds] =
    process.argv.slice(2);
  run(mode, ...[size, concurrency, warmupSeconds, durationSeconds].map(Number))
    .then((artifact) => process.stdout.write(`${JSON.stringify(artifact)}\n`))
    .catch((error) => {
      process.stderr.write(`${error.stack || error}\n`);
      process.exitCode = 1;
    });
}

module.exports = { run };
