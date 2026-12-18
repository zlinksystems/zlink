// SPDX-License-Identifier: MPL-2.0

import assert from 'node:assert/strict';
import test from 'node:test';

const zlink: typeof import('../src') = require('@zlink-systems/zlink');
const { canShareNativeMessage } = require('../../dist/zlink/contracts/messaging/message');

test('routed prefix reads retain native payload storage until data is exposed', () => {
  const context = zlink.createContext();
  const receiver = zlink.createRouterSocket(context);
  const sender = zlink.createDealerSocket(context);
  const received = new zlink.Received();
  const payload = Buffer.alloc(65536, 0x42);
  payload[5] = 0x81;
  const destination = new Uint8Array(34).fill(0xff);
  const prefix = destination.subarray(2, -2);
  let materializations = 0;
  try {
    receiver.bind('inproc://routed-receive-prefix');
    sender.connect('inproc://routed-receive-prefix');
    for (let index = 0; index < 8; index++) {
      sender.send().message(payload).message('').submit_sync();
      assert.equal(receiver.recv(received), true);
      const part = received.parts[0];
      assert.ok(canShareNativeMessage(part));
      assert.equal(part.copyTo(prefix, 5, 1, 29), 29);
      assert.deepEqual(Buffer.from(prefix.subarray(1)), payload.subarray(5, 34));
      assert.equal(prefix[0], 0xff);
      assert.equal(destination[1], 0xff);
      assert.equal(destination[32], 0xff);
      assert.throws(() => part.copyTo(prefix, payload.length, 0, 1), RangeError);
      if (!canShareNativeMessage(part)) materializations++;
      if (index === 7) {
        const view = part.data();
        assert.equal(view, part.data());
        view[5] = 0x17;
        assert.equal(part.data()[5], 0x17);
        received.close();
        assert.equal(view[5], 0x17);
      } else {
        received.close();
      }
    }
    assert.equal(materializations, 0);
  } finally {
    received.close();
    sender.close();
    receiver.close();
    context.close();
  }
});
