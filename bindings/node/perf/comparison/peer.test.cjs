// SPDX-License-Identifier: MPL-2.0
"use strict";

const assert = require("node:assert/strict");
const { spawn, spawnSync } = require("node:child_process");
const { once } = require("node:events");
const path = require("node:path");
const { createInterface } = require("node:readline");
const { test } = require("node:test");
const { identity, payloadPattern, reply, request, zlink } = require("./common");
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
  [{ runId: "wrong" }, /invalid request identity/],
  [{ cellId: "wrong" }, /invalid request identity/],
  [{ resetSeq: "1" }, /invalid request identity/],
  [{ phase: "measured" }, /invalid request identity/],
  [{ sequence: "2" }, /invalid request identity/],
  [{ sentTicks: "-0" }, /invalid request payload or fields/],
  [{ clientId: undefined }, /invalid stream identity/],
  [{ correlationId: "wrong" }, /invalid request identity/],
  [{ clockDomainId: "" }, /invalid request payload or fields/],
  [{ returnSpotId: "spot" }, /invalid request payload or fields/],
  [{ returnChannel: "channel" }, /invalid request payload or fields/],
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

async function withFakeTarget(streams, warmup, duration, timeout, run) {
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  router.bind("tcp://127.0.0.1:*");
  const endpoint = router.options.lastEndpoint;
  const client = spawn(process.execPath, [
    path.join(__dirname, "client.js"),
    "request",
    "1024",
    String(streams),
    String(warmup),
    String(duration),
    String(timeout),
    endpoint,
    "test",
    cellId,
  ]);
  const exit = once(client, "exit");
  const input = createInterface({ input: client.stdout });
  const lines = input[Symbol.asyncIterator]();
  let errors = "";
  client.stderr.setEncoding("utf8").on("data", (data) => {
    errors += data;
  });
  try {
    await lines.next();
    client.stdin.write("START\n");
    const startMsg = receiveOne(router, 2000);
    assert.ok(startMsg, "client did not send !start");
    try {
      const text = startMsg.singlePartOrThrow().data().toString("utf8");
      assert.equal(text, `!start test ${streams}`);
      startMsg.reply().message(Buffer.from("OK")).submit();
    } finally {
      startMsg.close();
    }
    await run(router, lines, exit, () => errors);
  } finally {
    if (client.exitCode === null) client.kill();
    await exit;
    input.close();
    router.close();
    context.close();
  }
}

function receiveOne(router, timeoutMs) {
  router.options.recvTimeout = timeoutMs;
  const msg = new zlink.Received();
  try {
    if (router.recv(msg)) return msg;
  } catch (error) {
    // A receive timeout is an error with the NoData result.
    if (error.result !== zlink.RecvResult.NoData) throw error;
  }
  msg.close();
  return null;
}

function parseOperation(msg) {
  return JSON.parse(msg.singlePartOrThrow().data().toString("utf8"));
}

function sendEcho(msg, body, override = {}) {
  msg
    .reply()
    .message(Buffer.from(JSON.stringify(reply({ ...body, ...override }, 1n))))
    .submit();
}

function drainTarget(router, initialValidated, deadlineMs) {
  let validated = initialValidated;
  let barrier = null;
  while (Date.now() < deadlineMs) {
    const msg = receiveOne(router, 200);
    if (!msg) continue;
    const text = msg.singlePartOrThrow().data().toString("utf8");
    if (text.startsWith("!")) {
      const [command, first] = text.split(" ");
      barrier = { msg, command, total: Number(first) };
      if (validated === barrier.total) {
        barrier.msg.reply().message(Buffer.from("OK")).submit();
        barrier.msg.close();
        if (command === "!stop") return validated;
        barrier = null;
      }
      continue;
    }
    const body = JSON.parse(text);
    sendEcho(msg, body);
    msg.close();
    validated++;
    if (barrier && validated === barrier.total) {
      barrier.msg.reply().message(Buffer.from("OK")).submit();
      barrier.msg.close();
      if (barrier.command === "!stop") return validated;
      barrier = null;
    }
  }
  if (barrier) barrier.msg.close();
  throw new Error("timed out draining target");
}

test(
  "client advances a request stream after admission without waiting for reply",
  { timeout: 10000 },
  () =>
    withFakeTarget(1, 1, 1, 4000, async (router, lines, exit) => {
      const first = receiveOne(router, 2000);
      assert.ok(first, "did not receive first request");
      const firstBody = parseOperation(first);
      const second = receiveOne(router, 500);
      try {
        assert.ok(
          second,
          "second request did not arrive before first reply",
        );
        const secondBody = parseOperation(second);
        assert.equal(secondBody.clientId, firstBody.clientId);
        assert.equal(secondBody.sequence, "2");
        sendEcho(first, firstBody);
        sendEcho(second, secondBody);
      } finally {
        first.close();
        if (second) second.close();
      }
      drainTarget(router, 2, Date.now() + 8000);
      const summary = JSON.parse((await lines.next()).value);
      assert.equal(summary.errors, 0);
      assert.equal((await exit)[0], 0);
    }),
);

test(
  "client does not issue a second request while admission is pending",
  { timeout: 8000 },
  async () => {
    const commonPath = path.join(__dirname, "common.js");
    const clientPath = path.join(__dirname, "client.js");
    const wrapper = `
const Module = require("node:module");
const path = require("node:path");
const commonPath = path.resolve(process.argv[1]);
const clientPath = path.resolve(process.argv[2]);
const realCommon = require(commonPath);
let issued = 0;
let releaseAdmit;
const fakeSocket = {
  options: { sendHwm: 0 },
  connect() {},
  setReadableHandler() {},
  close() {},
  request() {
    return {
      message() { return this; },
      timeout() { return this; },
      submit() {
        issued++;
        const current = issued;
        const admitted = new Promise((resolve) => {
          if (current === 1) releaseAdmit = resolve;
          else resolve();
        });
        const reply = new Promise(() => {});
        process.send({ type: "issued", count: current });
        return { admitted, reply };
      },
    };
  },
  send() {
    return {
      message() { return this; },
      submit() { return { admitted: Promise.resolve() }; },
    };
  },
};
const patchedCommon = {
  ...realCommon,
  runtime: () => ({ loadedCoreFile: "stub", loadedBindingFile: "stub" }),
  createContext: () => ({
    options: {},
    getCoreHwmBudgetSnapshot: () => ({ totalAppliedHwmBytes: 0 }),
    close() {},
  }),
  zlink: {
    ...realCommon.zlink,
    createDealerSocket: () => fakeSocket,
    createPoller: () => ({ add() {}, wait() {}, close() {} }),
    createPollEvents: () => ({ close() {} }),
  },
  request: (socket, body, timeout) =>
    typeof body === "string" && body.startsWith("!")
      ? Promise.resolve("OK")
      : realCommon.request(socket, body, timeout),
};
const origLoad = Module._load;
Module._load = function (request, parent) {
  if (
    request === "./common" &&
    parent &&
    path.resolve(parent.filename) === clientPath
  ) {
    return patchedCommon;
  }
  return origLoad.apply(this, arguments);
};
process.on("message", (msg) => {
  if (msg === "check") {
    setImmediate(() => process.send({ type: "count", count: issued }));
  } else if (msg === "release" && releaseAdmit) {
    releaseAdmit();
  }
});
process.argv = [process.argv[0], clientPath, ...process.argv.slice(3)];
require(clientPath);
`;
    const child = spawn(
      process.execPath,
      [
        "-e",
        wrapper,
        commonPath,
        clientPath,
        "request",
        "1024",
        "1",
        "1",
        "1",
        "5000",
        "tcp://127.0.0.1:1",
        "test",
        cellId,
      ],
      { stdio: ["pipe", "pipe", "pipe", "ipc"] },
    );
    const exit = once(child, "exit");
    const input = createInterface({ input: child.stdout });
    const lines = input[Symbol.asyncIterator]();
    const waitMessage = (expectedType) =>
      new Promise((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error(`timed out waiting for ${expectedType}`)),
          3000,
        );
        const onMessage = (msg) => {
          if (msg && msg.type === expectedType) {
            clearTimeout(timer);
            child.off("message", onMessage);
            resolve(msg);
          }
        };
        child.on("message", onMessage);
      });
    try {
      await lines.next();
      const firstIssued = waitMessage("issued");
      child.stdin.write("START\n");
      assert.equal((await firstIssued).count, 1);
      const countReply = waitMessage("count");
      child.send("check");
      assert.equal((await countReply).count, 1);
    } finally {
      if (child.exitCode === null) child.kill();
      await exit;
      input.close();
    }
  },
);

test(
  "client validates out-of-order replies by original sequence",
  { timeout: 10000 },
  () =>
    withFakeTarget(1, 1, 1, 4000, async (router, lines, exit) => {
      const first = receiveOne(router, 2000);
      assert.ok(first, "did not receive first request");
      const firstBody = parseOperation(first);
      const second = receiveOne(router, 500);
      try {
        assert.ok(
          second,
          "second request did not arrive before first reply",
        );
        const secondBody = parseOperation(second);
        sendEcho(second, secondBody);
        sendEcho(first, firstBody);
      } finally {
        first.close();
        if (second) second.close();
      }
      drainTarget(router, 2, Date.now() + 8000);
      const summary = JSON.parse((await lines.next()).value);
      assert.equal(summary.errors, 0);
      assert.ok(summary.peakInFlight >= 2);
      assert.equal((await exit)[0], 0);
    }),
);

test(
  "client fails when a reply carries a mismatched sequence",
  { timeout: 10000 },
  () =>
    withFakeTarget(1, 1, 1, 4000, async (router, _lines, exit, errors) => {
      const first = receiveOne(router, 2000);
      assert.ok(first, "did not receive first request");
      const firstBody = parseOperation(first);
      const second = receiveOne(router, 500);
      try {
        assert.ok(
          second,
          "second request did not arrive before first reply",
        );
        const secondBody = parseOperation(second);
        sendEcho(first, firstBody, { sequence: secondBody.sequence });
        sendEcho(second, secondBody);
      } finally {
        first.close();
        if (second) second.close();
      }
      assert.equal((await exit)[0], 1);
      assert.match(errors(), /sequence mismatch/);
    }),
);

test(
  "client completes warmup only after a withheld reply arrives",
  { timeout: 10000 },
  () =>
    withFakeTarget(1, 1, 1, 5000, async (router, lines, exit) => {
      const first = receiveOne(router, 2000);
      assert.ok(first, "did not receive first warmup request");
      const firstBody = parseOperation(first);
      let seen = 1;
      try {
        const deadline = Date.now() + 5000;
        while (Date.now() < deadline) {
          const msg = receiveOne(router, 200);
          if (!msg) break;
          const text = msg.singlePartOrThrow().data().toString("utf8");
          if (text.startsWith("!")) {
            msg.close();
            assert.fail(
              "client sent " + text + " while a warmup reply was still pending",
            );
          }
          sendEcho(msg, JSON.parse(text));
          msg.close();
          seen++;
        }
        sendEcho(first, firstBody);
      } finally {
        first.close();
      }
      const resetMsg = receiveOne(router, 2000);
      assert.ok(resetMsg, "client did not send !reset after warmup reply");
      try {
        assert.equal(
          resetMsg.singlePartOrThrow().data().toString("utf8"),
          `!reset ${seen}`,
        );
        resetMsg.reply().message(Buffer.from("OK")).submit();
      } finally {
        resetMsg.close();
      }
      drainTarget(router, seen, Date.now() + 8000);
      const summary = JSON.parse((await lines.next()).value);
      assert.equal(summary.errors, 0);
      assert.equal((await exit)[0], 0);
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
