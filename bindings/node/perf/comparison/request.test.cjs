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
