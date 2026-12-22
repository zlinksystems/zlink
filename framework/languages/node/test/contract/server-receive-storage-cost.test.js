'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('@zlink-systems/zlink');
const {
  wrapSocket
} = require('../../packages/framework/dist/runtime/backend/node/node-socket-backend-adapter');

async function waitForRecord(router, timeoutMs = 5000) {
  const deadline = performance.now() + timeoutMs;
  for (;;) {
    const received = router.recv(zlink.RecvFlags.DontWait);
    if (received !== undefined) return received;
    if (performance.now() >= deadline) throw new Error('Timed out waiting for router.recv');
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function readPayloadBytes(received) {
  if (received.payload !== undefined) return received.payload;
  return received.parts[0].data();
}

test('wrapSocket reuses one native Received across 100 receives and skips RoutingId.fromHex on reply', async (t) => {
  const fromHexMock = t.mock.method(zlink.RoutingId, 'fromHex');

  const ctx = zlink.createContext();
  const nativeRouter = zlink.createRouterSocket(ctx);
  const storage = new Set();
  const origRecv = nativeRouter.recv;
  t.mock.method(nativeRouter, 'recv', function (received, flags) {
    storage.add(received);
    return origRecv.call(this, received, flags);
  });

  const router = wrapSocket(nativeRouter, false);
  const dealer = wrapSocket(zlink.createDealerSocket(ctx), true);
  const endpoint = `inproc://c11-reuse-${process.pid}-${Date.now()}`;
  router.bind(endpoint);
  dealer.connect(endpoint);
  t.after(async () => {
    await dealer.dispose();
    await router.dispose();
    ctx.close();
  });

  const COUNT = 100;
  for (let i = 0; i < COUNT; i += 1) {
    const msg = Buffer.from(`req-${i}`);
    const pendingReply = dealer.request(msg, 5000);
    const received = await waitForRecord(router);
    try {
      const payload = readPayloadBytes(received);
      assert.equal(payload.toString('utf8'), `req-${i}`);
      const replyMsg = zlink.Message.from(Buffer.from(`rep-${i}`));
      try {
        router.reply(received.routingId, received.replyToken, replyMsg);
      } finally {
        replyMsg.close();
      }
    } finally {
      received.close();
    }
    const replyParts = await pendingReply;
    try {
      assert.equal(replyParts[0].data().toString('utf8'), `rep-${i}`);
    } finally {
      for (const part of replyParts) part.close();
    }
  }

  // Drain check must also not allocate a new Received envelope.
  assert.equal(router.recv(zlink.RecvFlags.DontWait), undefined);
  t.diagnostic(`Received envelopes across ${COUNT} requests + drain: ${storage.size}, fromHex: ${fromHexMock.mock.callCount()}`);
  assert.equal(storage.size, 1, 'wrapSocket must reuse a single native Received');
  assert.equal(fromHexMock.mock.callCount(), 0, 'reply with native RoutingId must not call fromHex');
});

test('held first received payload and replyToken survive receiving and replying to a second request', async (t) => {
  const ctx = zlink.createContext();
  const router = wrapSocket(zlink.createRouterSocket(ctx), false);
  const dealer = wrapSocket(zlink.createDealerSocket(ctx), true);
  const endpoint = `inproc://c11-async-hold-${process.pid}-${Date.now()}`;
  router.bind(endpoint);
  dealer.connect(endpoint);
  t.after(async () => {
    await dealer.dispose();
    await router.dispose();
    ctx.close();
  });

  const p1 = dealer.request(Buffer.from('first-payload-1111'), 5000);
  const r1 = await waitForRecord(router);
  const payload1 = readPayloadBytes(r1);
  const rid1 = r1.routingId;
  const tok1 = r1.replyToken;

  const p2 = dealer.request(Buffer.from('second-payload-2222'), 5000);
  const r2 = await waitForRecord(router);
  const payload2 = readPayloadBytes(r2);

  // Reply to #2 first
  const rep2 = zlink.Message.from(Buffer.from(`echo:${payload2.toString('utf8')}`));
  try {
    router.reply(r2.routingId, r2.replyToken, rep2);
  } finally {
    rep2.close();
    r2.close();
  }
  const res2 = await p2;
  try {
    assert.equal(res2[0].data().toString('utf8'), 'echo:second-payload-2222');
  } finally {
    for (const part of res2) part.close();
  }

  // Verify #1 payload was not overwritten and reply #1 still routes properly
  assert.equal(payload1.toString('utf8'), 'first-payload-1111');
  const rep1 = zlink.Message.from(Buffer.from(`echo:${payload1.toString('utf8')}`));
  try {
    router.reply(rid1, tok1, rep1);
  } finally {
    rep1.close();
    r1.close();
  }
  const res1 = await p1;
  try {
    assert.equal(res1[0].data().toString('utf8'), 'echo:first-payload-1111');
  } finally {
    for (const part of res1) part.close();
  }
});
