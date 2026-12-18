// SPDX-License-Identifier: MPL-2.0
"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");
const {
  clockDomainId,
  encodeOperation,
  identity,
  payloadPattern,
  setPhase,
  streamRequest,
} = require("./common");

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
