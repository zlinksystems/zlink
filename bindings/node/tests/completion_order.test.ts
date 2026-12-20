// SPDX-License-Identifier: MPL-2.0

import test from 'node:test';
import assert from 'node:assert/strict';

const zlink = require('@zlink-systems/zlink');
import { CompletionPollerDriver } from './completion_poller';

for (const transport of ['inproc', 'tcp']) {
  test(`one socket preserves multipart send and completion order (${transport})`, async () => {
    const ctx = zlink.createContext();
    const router = zlink.createRouterSocket(ctx);
    const dealer = zlink.createDealerSocket(ctx);
    const completions = new CompletionPollerDriver(ctx, dealer);
    const received = new zlink.Received();
    const readiness = zlink.createPoller();
    const events = zlink.createPollEvents(1);
    router.bind(transport === 'tcp' ? 'tcp://127.0.0.1:*' : 'inproc://completion-order');
    dealer.connect(router.options.lastEndpoint);
    try {
      // Complete the handshake before submitting a burst on this socket.
      await completions.settle(dealer.send().message('ready').submit().admitted);
      assert.equal(router.recv(received), true);
      received.close();
      const expected = Array.from({ length: 128 }, (_, index) => index);
      const completed: number[] = [];
      const pending = expected.map(index => dealer.send()
        .message(Buffer.from(String(index)))
        .message(Buffer.from(`payload-${index}`))
        .submit().admitted.then(() => { completed.push(index); }));
      for (const index of expected) {
        while (!router.recv(received, zlink.RecvFlags.DontWait)) completions.wait();
        assert.deepEqual(received.parts.map(part => part.getString()),
          [String(index), `payload-${index}`]);
        received.close();
      }
      await Promise.all(pending);
      assert.deepEqual(completed, expected);

      // Queue replies in request submission order and observe public-poller
      // completion delivery.
      completed.length = 0;
      readiness.add(router, [zlink.PollEventFlag.PollIn], 0);
      const requests = expected.map(index => dealer.request()
        .message(String(index)).timeout(1000).submit().reply.then(parts => {
          try {
            assert.equal(parts[0].getString(), String(index));
            completed.push(index);
          } finally {
            parts.forEach(part => part.close());
          }
        }));
      const replies: Promise<unknown>[] = [];
      for (const index of expected) {
        while (!router.recv(received, zlink.RecvFlags.DontWait)) {
          assert.equal(readiness.wait(events, 1000), 1);
        }
        assert.equal(received.parts[0].getString(), String(index));
        replies.push(received.reply().message(String(index)).submit());
        received.close();
      }
      await completions.settle(Promise.all([...requests, ...replies]));
      assert.deepEqual(completed, expected);
    } finally {
      readiness.close();
      events.close();
      completions.close(); received.close(); dealer.close(); router.close(); ctx.close();
    }
  });
}
