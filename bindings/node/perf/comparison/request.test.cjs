// SPDX-License-Identifier: MPL-2.0
"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");
const {
  clockDomainId,
  encodeOperation,
  identity,
  payloadPattern,
  reply,
  setPhase,
  streamRequest,
} = require("./common");
const { runWindow } = require("./window");

test("binding comparison reuses the request with identical JSON across phases", () => {
  const payload = payloadPattern(1024);
  const request = streamRequest("run", "cell", 3, payload);
  for (const [phase, sequence, ticks] of [
    ["warmup", 7, 101],
    ["measured", 8, 202],
  ]) {
    const fresh = {
      ...identity("run", "cell", phase, 3, String(sequence)),
      sentTicks: String(ticks),
      clockDomainId,
      returnSpotId: null,
      returnChannel: null,
      payload,
    };
    setPhase(request, phase);
    assert.deepEqual(
      Buffer.from(encodeOperation(request, sequence, ticks)),
      Buffer.from(JSON.stringify(fresh)),
    );
  }
});

test("binding comparison request JSON equals the Framework runner's", () => {
  // perf.test.cjs in framework/languages/node/perf checks the same text.
  const request = streamRequest("run", "cell", 3, payloadPattern(3));
  request.clockDomainId = "clock";
  setPhase(request, "measured");
  assert.equal(
    encodeOperation(request, 8, 202),
    '{"runId":"run","cellId":"cell","resetSeq":"1","phase":"measured","clientId":3,"sequence":"8","correlationId":"cell/measured/3/8","sentTicks":"202","clockDomainId":"clock","returnSpotId":null,"returnChannel":null,"payload":"HTxb"}',
  );
});

test("binding comparison send submits on every stream when admitted immediately", async () => {
  const streams = 1000;
  const payload = payloadPattern(16);
  const sequences = Array(streams).fill(0);
  const streamRequests = sequences.map((_, clientId) =>
    streamRequest("run", "cell", clientId, payload),
  );
  const { window } = await runWindow({
    mode: "send",
    phase: "measured",
    durationNs: 500_000_000n,
    drainNs: 5_000_000_000n,
    drainTimeoutMs: 5000,
    appliedHwmBytes: 0,
    streamRequests,
    sequences,
    submitRequest: () => {
      throw new Error("unused");
    },
    submitSend: () => Promise.resolve(),
  });
  assert.ok(window.sourceCpuSeconds > 0);
  const zeroStreams = sequences.filter((count) => count === 0).length;
  assert.equal(
    zeroStreams,
    0,
    `${zeroStreams} of ${streams} streams never submitted`,
  );
});

test("binding comparison request submits on every stream when completed immediately", async () => {
  const streams = 1000;
  const payload = payloadPattern(16);
  const sequences = Array(streams).fill(0);
  const streamRequests = sequences.map((_, clientId) =>
    streamRequest("run", "cell", clientId, payload),
  );
  await runWindow({
    mode: "request",
    phase: "measured",
    durationNs: 500_000_000n,
    drainNs: 5_000_000_000n,
    drainTimeoutMs: 5000,
    appliedHwmBytes: 0,
    streamRequests,
    sequences,
    submitRequest: (body) => ({
      admitted: Promise.resolve(),
      reply: Promise.resolve(JSON.stringify(reply(JSON.parse(body), "123"))),
    }),
    submitSend: () => {
      throw new Error("unused");
    },
  });
  const zeroStreams = sequences.filter((count) => count === 0).length;
  assert.equal(
    zeroStreams,
    0,
    `${zeroStreams} of ${streams} streams never submitted`,
  );
});
