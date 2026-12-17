// SPDX-License-Identifier: MPL-2.0

import assert from 'node:assert/strict';
import path from 'node:path';
import test from 'node:test';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';

const addonPath = path.resolve(__dirname, '../../build/Release/zlink.node');
const addon = require(addonPath);
let nativeCloses = 0;
let lastSendResult: number | undefined;
const native = Object.create(addon, {
  messageFrameClose: {
    value(handle: unknown) {
      ++nativeCloses;
      return addon.messageFrameClose(handle);
    },
  },
  socketSubmitSend: {
    value(...args: unknown[]) {
      const result = addon.socketSubmitSend(...args);
      lastSendResult = result.result;
      return result;
    },
  },
});
require.cache[addonPath]!.exports = native;

const z = require('@zlink-systems/zlink') as typeof import('../dist/index');
const peer = z.RoutingId.from('send-frame-peer');

function routed(label: string, body: (
  router: ReturnType<typeof z.createRouterSocket>,
  dealer: ReturnType<typeof z.createDealerSocket>,
  incoming: InstanceType<typeof z.Received>,
  echo: InstanceType<typeof z.Received>,
) => void, backpressure = false): void {
  const context = z.createContext();
  const router = z.createRouterSocket(context);
  const dealer = z.createDealerSocket(context);
  const incoming = new z.Received();
  const echo = new z.Received();
  try {
    if (backpressure) {
      context.options.autoHwmEnabled = false;
      router.options.sendHwm = 512n;
      dealer.options.recvHwm = 512n;
      router.options.mandatory = true;
    }
    dealer.setRoutingId(peer);
    router.bind(`inproc://send-frame-${label}`);
    dealer.connect(router.options.lastEndpoint);
    dealer.send().message('ready').submit_sync();
    assert.equal(router.recv(incoming), true);
    assert.ok(incoming.routingId?.equals(peer));
    body(router, dealer, incoming, echo);
  } finally {
    echo.close(); incoming.close(); dealer.close(); router.close(); context.close();
  }
}

test('accepted ROUTER echo consumes the Message and repeated close is safe', () => {
  routed('consume', (router, dealer, incoming, echo) => {
    const part = incoming.singlePartOrThrow();
    incoming.send().message(part).submit_sync();
    assert.equal(part.size(), 0);
    assert.throws(() => router.send(peer).message(part).submit_sync(),
      { result: z.SubmitResult.InvalidHandle });
    assert.equal(dealer.recv(echo), true);
    assert.equal(echo.singlePartOrThrow().getString(), 'ready');
    assert.equal(dealer.recv(echo, z.RecvFlags.DontWait), false);
    part.close();
    part.close();
  });
});

test('native WouldBlock preserves caller payload and its Buffer view', () => {
  routed('blocked', (router, dealer, _incoming, echo) => {
    const part = z.Message.from(Buffer.alloc(64, 0x68));
    const view = part.data();
    const expected = Buffer.from(view);
    try {
      let sent = 0;
      for (; sent < 512; ++sent) {
        try {
          router.send(peer).message(expected).submit();
        } catch (error) {
          assert.ok(error instanceof z.SubmitError);
          assert.equal(error.result, z.SubmitResult.InvalidState);
          assert.equal(lastSendResult, z.SubmitResult.Backpressured);
          break;
        }
      }
      assert.ok(sent > 0 && sent < 512, 'fixture must fill the inproc HWM');
      const before = nativeCloses;
      assert.throws(() => router.send(peer).message(part).submit(),
        { result: z.SubmitResult.InvalidState });
      assert.equal(lastSendResult, z.SubmitResult.Backpressured);
      assert.equal(nativeCloses - before, 0);
      assert.equal(part.data(), view);
      assert.deepEqual(view, expected);
      for (let i = 0; i < sent; ++i) {
        assert.equal(dealer.recv(echo), true);
        assert.deepEqual(echo.singlePartOrThrow().data(), expected);
      }
      assert.equal(dealer.recv(echo, z.RecvFlags.DontWait), false);
      router.send(peer).message(part).submit_sync();
      assert.equal(dealer.recv(echo), true);
      assert.deepEqual(echo.singlePartOrThrow().data(), expected);
    } finally {
      part.close();
    }
  }, true);
});

test('accepted SEND detaches a read native Buffer and its aliases', async () => {
  const context = z.createContext();
  const sender = z.createPairSocket(context);
  const receiver = z.createPairSocket(context);
  const result = new z.Received();
  const part = z.Message.from(Buffer.alloc(1024, 0x5a));
  const view = part.data();
  const alias = view.subarray(1);
  try {
    receiver.bind('inproc://send-frame-detach');
    sender.connect(receiver.options.lastEndpoint);
    const send = sender.send().message(part);
    await send.submit().admitted;
    assert.equal(view.buffer.byteLength, 0);
    assert.equal(view.length, 0);
    assert.equal(alias.length, 0);
    assert.equal(part.size(), 0);
    assert.equal(receiver.recv(result), true);
    assert.deepEqual(result.singlePartOrThrow().data(), Buffer.alloc(1024, 0x5a));
  } finally {
    part.close(); result.close(); receiver.close(); sender.close(); context.close();
  }
});

test('ROUTER echo preserves retained managed Buffers across GC and 64 refills', () => {
  setFlagsFromString('--expose_gc');
  const gc = runInNewContext('gc') as () => void;
  setFlagsFromString('--no-expose_gc');
  routed('refill', (router, dealer, incoming, echo) => {
    const retained = incoming.singlePartOrThrow().data();
    const previous: Array<{ view: Buffer; byte: number }> = [];
    for (let i = 0; i < 64; ++i) {
      const payload = Buffer.alloc(64, i);
      let send = dealer.send().message(payload);
      for (let j = 1; j < 9; ++j) send = send.message(payload);
      send.submit_sync();
      assert.equal(router.recv(incoming), true);
      let reply = incoming.send().message(incoming.parts[0]);
      const exposed = z.Message.from(payload);
      previous.push({ view: exposed.data(), byte: i });
      for (const part of incoming.parts.slice(1)) reply = reply.message(part);
      reply.message(exposed).submit_sync();
      if (i % 8 === 0) {
        const pressure = Array.from({ length: 256 }, () => Buffer.alloc(4096));
        gc();
        assert.equal(pressure.length, 256);
      }
      assert.equal(dealer.recv(echo), true);
      assert.equal(echo.parts.length, 10);
      for (const part of echo.parts) assert.deepEqual(part.data(), payload);
      exposed.close();
      assert.equal(retained.toString(), 'ready');
    }
    gc();
    for (const { view, byte } of previous) {
      assert.equal(view.buffer.byteLength, 0, `native view from refill ${byte}`);
    }
  });
});

test('accepted two-part ROUTER echo makes no JS-to-native frame close calls', () => {
  routed('close-count', (router, dealer, incoming, echo) => {
    dealer.send().message(Buffer.alloc(64, 0x44)).message(Buffer.alloc(0)).submit_sync();
    assert.equal(router.recv(incoming), true);
    const before = nativeCloses;
    incoming.send().message(incoming.parts[0]).message(incoming.parts[1]).submit_sync();
    const closes = nativeCloses - before;
    assert.equal(dealer.recv(echo), true);
    assert.deepEqual(echo.parts.map(part => part.data()), [Buffer.alloc(64, 0x44), Buffer.alloc(0)]);
    assert.equal(closes, 0, 'redundant native frame close calls after SEND');
  });
});

test('accepted multipart REQUEST and REPLY make no JS-to-native frame close calls', async () => {
  const context = z.createContext();
  const router = z.createRouterSocket(context);
  const dealer = z.createDealerSocket(context);
  const poller = z.createPoller();
  const events = z.createPollEvents(1);
  const incoming = new z.Received();
  const body = z.Message.from(Buffer.alloc(1024, 0x44));
  const tail = z.Message.from(Buffer.alloc(0));
  try {
    router.bind('inproc://request-reply-frame-close-count');
    dealer.connect(router.options.lastEndpoint);
    poller.add(dealer, [z.PollEventFlag.PollCompletion], 0);

    const beforeRequest = nativeCloses;
    const submission = dealer.request().message(body).message(tail).timeout(1000).submit();
    const requestCloses = nativeCloses - beforeRequest;
    assert.equal(submission.result, z.SubmitResult.Ok);
    assert.equal(router.recv(incoming), true);

    const beforeReply = nativeCloses;
    incoming.reply().message(incoming.parts[0]!).message(incoming.parts[1]!).submit();
    const replyCloses = nativeCloses - beforeReply;
    assert.ok(poller.wait(events, 1000) > 0);
    const reply = await submission.reply;
    try {
      assert.deepEqual(reply.map(part => part.data()), [Buffer.alloc(1024, 0x44), Buffer.alloc(0)]);
      assert.deepEqual({ requestCloses, replyCloses }, { requestCloses: 0, replyCloses: 0 });
    } finally {
      reply.forEach(part => part.close());
    }
  } finally {
    body.close(); tail.close(); incoming.close();
    events.close(); poller.close(); dealer.close(); router.close(); context.close();
  }
});
