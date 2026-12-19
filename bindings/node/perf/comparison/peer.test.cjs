// SPDX-License-Identifier: MPL-2.0
"use strict";

const assert = require("node:assert/strict");
const { spawn, spawnSync } = require("node:child_process");
const { once } = require("node:events");
const path = require("node:path");
const { createInterface } = require("node:readline");
const { test } = require("node:test");
const { identity, payloadPattern, request, zlink } = require("./common");
const cellId = "stream-clientserver-comparison/1024/send-echo-test-cell";

test("source and target require both identity arguments before readiness", () => {
  for (const [script, workload] of [
    ["peer.js", ["send", "1024"]],
    [
      "client.js",
      ["send", "1024", "1", "1", "1", "30000", "tcp://127.0.0.1:1"],
    ],
  ]) {
    for (const supplied of [[], ["test"]]) {
      const child = spawnSync(
        process.execPath,
        [path.join(__dirname, script), ...workload, ...supplied],
        { encoding: "utf8", input: "", timeout: 3000 },
      );
      assert.ifError(child.error);
      assert.equal(child.status, 1, child.stderr);
      assert.equal(child.stdout, "");
      assert.match(child.stderr, /run and cell IDs/);
    }
  }
});

async function withPeer(run) {
  const peer = spawn(process.execPath, [
    path.join(__dirname, "peer.js"),
    "send",
    "1024",
    "test",
    cellId,
  ]);
  const exit = once(peer, "exit");
  const input = createInterface({ input: peer.stdout });
  const lines = input[Symbol.asyncIterator]();
  let errors = "";
  peer.stderr.setEncoding("utf8").on("data", (data) => {
    errors += data;
  });
  const context = zlink.createContext();
  const socket = zlink.createDealerSocket(context);
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(1);
  poller.add(socket, [zlink.PollEventFlag.PollCompletion], 0);
  try {
    const { value } = await lines.next();
    socket.connect(JSON.parse(value).endpoint);
    socket.setReadableHandler(() => poller.wait(events, 0));
    assert.equal(await request(socket, "!start test 1", 2000), "OK");
    await run(socket, lines, exit, () => errors);
  } finally {
    if (peer.exitCode === null) peer.kill();
    await exit;
    input.close();
    events.close();
    poller.close();
    socket.close();
    context.close();
  }
}

function operation(patch = {}) {
  return Buffer.from(
    JSON.stringify({
      ...identity("test", cellId, "warmup", 0, "1"),
      sentTicks: "1",
      clockDomainId: "test-clock",
      returnSpotId: null,
      returnChannel: null,
      payload: payloadPattern(1024),
      ...patch,
    }),
  );
}

for (const [patch, reason] of [
  [{ sentTicks: "-0" }, /invalid request payload or fields/],
  [{ clientId: undefined }, /invalid stream identity/],
  [{ correlationId: "wrong" }, /correlationId mismatch/],
  [
    { payload: payloadPattern(1024).replace(/^./, "A") },
    /invalid request payload/,
  ],
]) {
  test("target rejects " + Object.keys(patch)[0], { timeout: 8000 }, () =>
    withPeer(async (socket, _lines, exit, errors) => {
      await socket.send().message(operation(patch)).submit().admitted;
      assert.equal((await exit)[0], 1);
      assert.match(errors(), reason);
    }),
  );
}

test("one-way workload completes without a reply", { timeout: 8000 }, () =>
  withPeer(async (socket, lines, exit) => {
    await socket.send().message(operation()).submit().admitted;
    assert.equal(await request(socket, "!reset 1", 2000), "OK");
    const result = new zlink.Received();
    try {
      assert.equal(socket.recv(result, zlink.RecvFlags.DontWait), false);
    } finally {
      result.close();
    }
    assert.equal(await request(socket, "!stop 1", 2000), "OK");
    assert.equal(JSON.parse((await lines.next()).value).peerFramesTotal, 1);
    assert.equal((await exit)[0], 0);
  }),
);

test("target rejects a reply token on a send workload", { timeout: 8000 }, () =>
  withPeer(async (socket, _lines, exit, errors) => {
    const pending = socket
      .request()
      .message(operation())
      .timeout(2000)
      .submit();
    void pending.reply.catch(() => undefined);
    await pending.admitted;
    assert.equal((await exit)[0], 1);
    assert.match(errors(), /unexpected workload operation kind/);
  }),
);

test(
  "target rejects a count below its validated total",
  { timeout: 8000 },
  () =>
    withPeer(async (socket, _lines, exit, errors) => {
      await socket.send().message(operation()).submit().admitted;
      assert.equal(await request(socket, "!reset 1", 2000), "OK");
      await assert.rejects(request(socket, "!stop 0", 2000));
      assert.equal((await exit)[0], 1);
      assert.match(errors(), /more operations than source submitted/);
    }),
);
