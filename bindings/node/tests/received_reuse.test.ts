// SPDX-License-Identifier: MPL-2.0

import test from 'node:test';
import assert from 'node:assert/strict';
const zlink = require('@zlink-systems/zlink');
import type { Message } from '../dist/index';

const wrapperPoolCapacity = 64;

for (const [name, count, closedIndex, fillPool] of [
  ['single part with an empty pool', 1, 0, false],
  ['middle part of a multipart record', 3, 1, false],
  ['last part of a multipart record with a full pool', wrapperPoolCapacity, 63, true],
] as const) {
  test(`Received reuse preserves every new payload after closing the ${name}`, () => {
    const context = zlink.createContext();
    const receiver = zlink.createPairSocket(context);
    const sender = zlink.createPairSocket(context);
    const received = new zlink.Received();
    // Hold enough standalone wrappers to drain the isolate pool.
    const held = Array.from({ length: wrapperPoolCapacity }, () => zlink.Message.allocate(0));
    const send = (payloads: Buffer[]) => {
      const operation = sender.send();
      for (const payload of payloads) operation.message(payload);
      operation.submit_sync();
    };

    try {
      receiver.bind('inproc://received-reuse-after-part-close');
      sender.connect('inproc://received-reuse-after-part-close');
      const first = Array.from({ length: count }, (_, index) => Buffer.from(`first-${index}`));
      const second = Array.from({ length: count }, (_, index) => Buffer.from(`second-${index}`));
      send(first);
      assert.equal(receiver.recv(received), true);
      assert.deepEqual(received.parts.map((part: Message) => part.data()), first);

      received.parts[closedIndex].close();
      if (fillPool) {
        // Fill the pool without clearing the output. On the buggy path the
        // closed part occupies the bottom slot and the new multipart drains it.
        for (const message of held.splice(0)) message.close();
      }
      assert.equal(receiver.recv(received, zlink.RecvFlags.DontWait), false);
      send(second);
      assert.equal(receiver.recv(received), true);
      assert.deepEqual(received.parts.map((part: Message) => part.data().toString()), second.map(String));
    } finally {
      received.close();
      for (const message of held) message.close();
      sender.close();
      receiver.close();
      context.close();
    }
  });
}

test('a closed Received part stays out of the pool until its envelope releases it', () => {
  const context = zlink.createContext();
  const receiver = zlink.createPairSocket(context);
  const sender = zlink.createPairSocket(context);
  const received = new zlink.Received();
  try {
    receiver.bind('inproc://received-part-pool-release');
    sender.connect('inproc://received-part-pool-release');
    sender.send().message(Buffer.from('first')).submit_sync();
    assert.equal(receiver.recv(received), true);

    const part: Message = received.parts[0];
    part.close();
    const independent: Message = zlink.Message.from('independent');
    try {
      received.close();
      assert.equal(independent.data().toString(), 'independent');
      const recycled: Message = zlink.Message.from('recycled');
      try {
        assert.strictEqual(recycled, part);
        assert.equal(recycled.data().toString(), 'recycled');
      } finally {
        recycled.close();
      }
    } finally {
      independent.close();
    }
  } finally {
    received.close();
    sender.close();
    receiver.close();
    context.close();
  }
});
