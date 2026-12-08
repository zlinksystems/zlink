// SPDX-License-Identifier: MPL-2.0

import test from 'node:test';
import assert from 'node:assert/strict';

const zlink = require('@zlink-systems/zlink');
import { CompletionPollerDriver } from './completion_poller';

for (const count of [2, 17]) {
  test(`routed ${count}-part reply preserves bytes and consumption`, async () => {
    const context = zlink.createContext();
    const router = zlink.createRouterSocket(context);
    const dealer = zlink.createDealerSocket(context);
    const received = new zlink.Received();
    const poller = zlink.createPoller();
    const events = zlink.createPollEvents(2);
    const payloads = Array.from({ length: count }, (_, index) =>
      Buffer.alloc(index === count - 1 ? 0 : index === 0 ? 65536 : index, index + 1));
    try {
      dealer.setRoutingId(zlink.RoutingId.from(Buffer.from('multipart-relay')));
      router.bind(`inproc://multipart-hot-path-${count}`);
      dealer.connect(`inproc://multipart-hot-path-${count}`);
      poller.add(router, [zlink.PollEventFlag.PollIn], 0);
      poller.add(dealer, [zlink.PollEventFlag.PollCompletion], 1);
      let operation = dealer.request().timeout(1000);
      for (const payload of payloads) operation = operation.message(payload);
      const pending = operation.submit().reply;
      // Admission may await WRITABLE. The public owner must keep progressing
      // it while the receiver waits; blocking recv alone cannot run JS retry.
      while (!router.recv(received, zlink.RecvFlags.DontWait)) {
        assert.ok(poller.wait(events, 1000) > 0);
      }
      assert.equal(received.parts.length, count);
      assert.equal(received.routingId?.toString(), 'multipart-relay');
      let reply = received.reply();
      for (let index = 0; index < count; ++index) {
        const part = received.parts[index];
        assert.equal(part.size(), payloads[index].length);
        reply = reply.message(part);
      }
      reply.submit();
      for (const part of received.parts) assert.equal(part.size(), 0);
      received.close();
      assert.ok(poller.wait(events, 1000) > 0);
      const parts = await pending;
      try {
        assert.deepEqual(parts.map((part: any) => part.data()), payloads);
      } finally {
        for (const part of parts) part.close();
      }
    } finally {
      received.close(); events.close(); poller.close();
      dealer.close(); router.close(); context.close();
    }
  });
}

test('observed multipart data survives receive reuse and reply consumption', async () => {
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const completions = new CompletionPollerDriver(context, dealer);
  const received = new zlink.Received();
  try {
    router.bind('inproc://multipart-observed-data');
    dealer.connect('inproc://multipart-observed-data');
    for (let round = 0; round < 2; ++round) {
      const pending = dealer.request().message('before').message('').timeout(1000).submit().reply;
      assert.equal(router.recv(received), true);
      const view = received.parts[0].data();
      view.write('edited');
      received.reply().message(received.parts[0]).message(received.parts[1]).submit();
      received.close();
      const parts = await completions.settle<any[]>(pending);
      assert.equal(parts[0].getString(), 'edited');
      for (const part of parts) part.close();
      assert.equal(view.toString(), 'edited');
    }
  } finally {
    completions.close(); received.close(); dealer.close(); router.close(); context.close();
  }
});

test('observed routed multipart data preserves routing id on the next refill', async () => {
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const received = new zlink.Received();
  try {
    dealer.setRoutingId(zlink.RoutingId.from(Buffer.from('multipart-reader')));
    router.bind('inproc://multipart-observed-refill');
    dealer.connect('inproc://multipart-observed-refill');

    dealer.send().message('first').message('').submit_sync();
    assert.equal(router.recv(received), true);
    const firstViews = received.parts.map((part: any) => part.data());

    dealer.send().message('second').message('tail').submit_sync();
    assert.equal(router.recv(received), true);
    assert.deepEqual(firstViews, [Buffer.from('first'), Buffer.alloc(0)]);
    assert.deepEqual(received.parts.map((part: any) => part.data()),
      [Buffer.from('second'), Buffer.from('tail')]);
    assert.equal(received.routingId?.toString(), 'multipart-reader');
    assert.equal(received.replyToken, null);
  } finally {
    received.close(); dealer.close(); router.close(); context.close();
  }
});

test('checking an empty routed part with size selects managed storage on refill', () => {
  const { canShareNativeMessage } = require('../../dist/zlink/contracts/messaging/message');
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const received = new zlink.Received();
  try {
    router.bind('inproc://multipart-size-reader');
    dealer.connect('inproc://multipart-size-reader');

    dealer.send().message('first').message('').submit_sync();
    assert.equal(router.recv(received), true);
    assert.equal(canShareNativeMessage(received.parts[1]), true);
    assert.equal(received.parts[1].size(), 0);
    assert.equal(canShareNativeMessage(received.parts[1]), true);
    const view = received.parts[0].data();

    dealer.send().message('second').message('').submit_sync();
    assert.equal(router.recv(received), true);
    assert.equal(canShareNativeMessage(received.parts[0]), false);
    assert.equal(canShareNativeMessage(received.parts[1]), false);
    assert.equal(received.parts[1].size(), 0);
    assert.equal(received.parts[0].getString(), 'second');
    assert.equal(view.toString(), 'first');

    const large = Buffer.alloc(65536, 0x5a);
    dealer.send().message(large).message('').submit_sync();
    assert.equal(router.recv(received), true);
    assert.equal(canShareNativeMessage(received.parts[0]), true);
    assert.equal(received.parts[0].size(), large.length);
    assert.deepEqual(received.parts[0].data(), large);
  } finally {
    received.close(); dealer.close(); router.close(); context.close();
  }
});

test('managed receive storage follows the live Buffer pool threshold', () => {
  const { canShareNativeMessage } = require('../../dist/zlink/contracts/messaging/message');
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const received = new zlink.Received();
  const savedPoolSize = Buffer.poolSize;
  const receiveOne = (payload: Buffer) => {
    dealer.send().message(payload).message('').submit_sync();
    assert.equal(router.recv(received), true);
    const shared = canShareNativeMessage(received.parts[0]);
    assert.deepEqual(received.parts[0].data(), payload);
    assert.equal(received.parts[1].size(), 0);
    return shared;
  };
  try {
    router.bind('inproc://multipart-pool-threshold');
    dealer.connect('inproc://multipart-pool-threshold');
    const payload = Buffer.alloc(40, 0x33);
    // The first receive is unread and native; it selects managed storage next.
    assert.equal(receiveOne(payload), true);
    assert.equal(receiveOne(payload), false);
    // 40 B is at or above the pooled limit (poolSize >>> 1 = 32 B): stay native.
    Buffer.poolSize = 64;
    assert.equal(receiveOne(payload), true);
    assert.equal(receiveOne(payload), true);
    Buffer.poolSize = savedPoolSize;
    assert.equal(receiveOne(payload), false);
  } finally {
    Buffer.poolSize = savedPoolSize;
    received.close(); dealer.close(); router.close(); context.close();
  }
});

for (const payloadSize of [512, 65536]) test(`routed relay keeps size-checked and unread nonempty parts native (${payloadSize} B)`, () => {
  const { canShareNativeMessage } = require('../../dist/zlink/contracts/messaging/message');
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const received = new zlink.Received();
  const forwarded = new zlink.Received();
  const payload = Buffer.alloc(payloadSize, 0xa5);
  try {
    router.bind(`inproc://multipart-size-relay-${payloadSize}`);
    dealer.connect(`inproc://multipart-size-relay-${payloadSize}`);
    for (let round = 0; round < 3; ++round) {
      const header = Buffer.from(`header-${round}`);
      const middle = Buffer.from(`middle-${round}`);
      dealer.send().message(header).message(payload).message(middle).message('').submit_sync();
      assert.equal(router.recv(received), true);
      const [head, body, unread, tail] = received.parts;
      assert.deepEqual(head.data(), header);
      assert.equal(body.size(), payload.length);
      assert.equal(tail.size(), 0);
      for (const part of [body, unread, tail]) {
        assert.equal(canShareNativeMessage(part), true);
      }
      if (round === 0) assert.equal(unread.size(), middle.length);
      // Refill once with these parts still open, so successful forwarding
      // cannot mask a change in storage selection by consuming the parts.
      if (round < 2) continue;
      received.send().message(head).message(body).message(unread).message(tail).submit_sync();
      for (const part of received.parts) assert.equal(part.size(), 0);
      assert.equal(dealer.recv(forwarded), true);
      assert.deepEqual(forwarded.parts.map((part: any) => part.data()),
        [header, payload, middle, Buffer.alloc(0)]);
    }
  } finally {
    forwarded.close(); received.close(); dealer.close(); router.close(); context.close();
  }
});

test('mixed multipart normalization preserves prefixes and input buffers', async () => {
  const context = zlink.createContext();
  const left = zlink.createPairSocket(context);
  const right = zlink.createPairSocket(context);
  const received = new zlink.Received();
  try {
    left.bind('inproc://multipart-conversion');
    right.connect('inproc://multipart-conversion');
    const prefix = Buffer.from('prefix');
    const bytes = new Uint8Array([1, 2, 3, 4]).subarray(1, 3);
    const owned = zlink.Message.from('owned');
    await right.send().message(prefix).message('text').message(bytes).message(owned).submit().admitted;
    assert.equal(owned.size(), 0);
    assert.equal(prefix.toString(), 'prefix');
    assert.equal(left.recv(received), true);
    assert.deepEqual(received.parts.map((part: any) => part.data()),
      [prefix, Buffer.from('text'), Buffer.from([2, 3]), Buffer.from('owned')]);
  } finally {
    received.close(); right.close(); left.close(); context.close();
  }
});

test('successful submit consumes Message parts but never Buffer parts', async () => {
  const context = zlink.createContext();
  const left = zlink.createPairSocket(context);
  const right = zlink.createPairSocket(context);
  const received = new zlink.Received();
  const owner = zlink.Message.allocate(5);
  try {
    left.bind('inproc://multipart-buffer-part');
    right.connect('inproc://multipart-buffer-part');
    owner.data().write('owner');
    // Native submit copies a Buffer part as bytes. A property with the
    // snapshot field name must not make submit consume another Message.
    const bytes: Buffer & { nativeMessage?: unknown } = Buffer.from('bytes');
    bytes.nativeMessage = owner._nativeMessage;
    const moved = zlink.Message.allocate(4);
    const view = moved.data();
    view.write('move');
    await right.send().message(bytes).message(moved).submit().admitted;
    assert.equal(view.byteLength, 0);
    assert.equal(moved.size(), 0);
    assert.equal(left.recv(received), true);
    assert.deepEqual(received.parts.map((part: any) => part.data().toString()), ['bytes', 'move']);
    // The untouched owner still sends its own native frame.
    await right.send().message(owner).submit().admitted;
    assert.equal(left.recv(received), true);
    assert.deepEqual(received.parts.map((part: any) => part.data().toString()), ['owner']);
  } finally {
    owner.close(); received.close(); right.close(); left.close(); context.close();
  }
});
