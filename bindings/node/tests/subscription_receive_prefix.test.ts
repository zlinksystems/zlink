// SPDX-License-Identifier: MPL-2.0

import assert from 'node:assert/strict';
import test from 'node:test';

const zlink: typeof import('../src') = require('@zlink-systems/zlink');

test('subscription prefixes leave payloads native until data is exposed', () => {
  const context = zlink.createContext();
  const publisher = zlink.createXPubSocket(context);
  const subscriber = zlink.createXSubSocket(context);
  const received = new zlink.TopicMessage();
  const event = new zlink.SubscriptionEvent();
  const payload = Buffer.alloc(65536, 0x42);
  const prefix = Buffer.alloc(29);
  const original = Buffer.allocUnsafe;
  let fullAllocations = 0;
  try {
    publisher.bind('inproc://subscription-prefix');
    subscriber.connect('inproc://subscription-prefix');
    subscriber.setSubscription('prefix');
    publisher.options.recvTimeout = 1000;
    subscriber.options.recvTimeout = 1000;
    assert.equal(publisher.receiveSubscriptionEvent(event), true);
    Buffer.allocUnsafe = (size) => {
      if (size === payload.length) fullAllocations++;
      return original(size);
    };
    for (let index = 0; index < 8; index++) {
      const operation = publisher.publish('prefix').message(payload);
      (index % 2 === 0 ? operation : operation.message('')).submit();
      assert.equal(subscriber.subscribe(received), true);
      assert.equal(received.topic, 'prefix');
      assert.equal(received.parts[0].copyTo(prefix, 0, 0, prefix.length), prefix.length);
      assert.deepEqual(prefix, payload.subarray(0, prefix.length));
    }
    assert.equal(fullAllocations, 0);
    const view = received.parts[0].data();
    assert.equal(view, received.parts[0].data());
    view[0] = 0x17;
    received.close();
    assert.equal(view[0], 0x17);
  } finally {
    Buffer.allocUnsafe = original;
    received.close();
    subscriber.close();
    publisher.close();
    context.close();
  }
});

test('copy and move expose writable storage isolated from other subscribers', () => {
  const context = zlink.createContext();
  const publisher = zlink.createXPubSocket(context);
  const first = zlink.createXSubSocket(context);
  const second = zlink.createXSubSocket(context);
  const firstResult = new zlink.TopicMessage();
  const secondResult = new zlink.TopicMessage();
  const event = new zlink.SubscriptionEvent();
  const moved = zlink.Message.allocate(0);
  const payload = Buffer.alloc(65536, 0x42);
  try {
    publisher.bind('inproc://subscription-prefix-ownership');
    publisher.options.recvTimeout = 1000;
    for (const [socket, prefix] of [[first, 'p'], [second, 'pr']] as const) {
      socket.connect('inproc://subscription-prefix-ownership');
      socket.setSubscription(prefix);
      socket.options.recvTimeout = 1000;
      assert.equal(publisher.receiveSubscriptionEvent(event), true);
    }
    publisher.publish('prefix').message(payload).submit();
    assert.equal(first.subscribe(firstResult), true);
    assert.equal(second.subscribe(secondResult), true);
    const copied = firstResult.parts[0].copy();
    try {
      copied.data()[0] = 0x17;
      assert.equal(firstResult.parts[0].data()[0], 0x17);
      assert.equal(secondResult.parts[0].data()[0], 0x42);
    } finally {
      copied.close();
    }

    publisher.publish('prefix').message(payload).submit();
    assert.equal(first.subscribe(firstResult), true);
    assert.equal(second.subscribe(secondResult), true);
    firstResult.parts[0].move(moved);
    moved.data()[0] = 0x18;
    assert.equal(firstResult.parts[0].size(), 0);
    assert.equal(secondResult.parts[0].data()[0], 0x42);
  } finally {
    moved.close();
    secondResult.close();
    firstResult.close();
    second.close();
    first.close();
    publisher.close();
    context.close();
  }
});
