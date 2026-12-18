// SPDX-License-Identifier: MPL-2.0

import assert from 'node:assert/strict';
import test from 'node:test';

const zlink = require('@zlink-systems/zlink') as typeof import('../dist/index');

for (const kind of ['PUB', 'XPUB'] as const) {
  for (const noWait of [false, true]) {
    const mode = noWait ? 'no-wait' : 'submit';

    test(`${kind} ${mode} forwards an unread ROUTER part and consumes it once`, () => {
      const context = zlink.createContext();
      const router = zlink.createRouterSocket(context);
      const dealer = zlink.createDealerSocket(context);
      const xpub = kind === 'XPUB' ? zlink.createXPubSocket(context) : null;
      const publisher = xpub ?? zlink.createPubSocket(context);
      const subscriber = zlink.createSubSocket(context);
      const received = new zlink.Received();
      const topic = new zlink.TopicMessage();
      const payload = Buffer.alloc(16384, 42);
      try {
        context.options.autoHwmEnabled = false;
        router.options.recvTimeout = 1000;
        publisher.options.recvTimeout = 1000;
        publisher.options.sendTimeout = 0;
        subscriber.options.recvTimeout = 1000;
        if (xpub) {
          xpub.options.noDrop = true;
          xpub.options.sendHwm = 1n;
          subscriber.options.recvHwm = 1n;
        }
        router.bind('inproc://publish-native-source');
        dealer.connect('inproc://publish-native-source');
        publisher.bind('inproc://publish-native-destination');
        subscriber.connect('inproc://publish-native-destination');
        subscriber.setSubscription('topic');

        // The no-wait binding entry point is internal to the runtime.
        const runtime = publisher as unknown as {
          publishDirect(topic: string, part: Buffer | InstanceType<typeof zlink.Message>, flags: number): boolean;
        };
        const publish = (part: typeof payload | InstanceType<typeof zlink.Message>) => {
          if (noWait) return runtime.publishDirect('topic', part, zlink.SendFlags.DontWait);
          publisher.publish('topic').message(part).submit();
          return true;
        };

        if (xpub) assert.equal(xpub.receiveSubscriptionEvent(new zlink.SubscriptionEvent()), true);

        dealer.send().message(payload).submit_sync();
        assert.equal(router.recv(received), true);
        const part = received.singlePartOrThrow();

        if (kind === 'XPUB') {
          const filler = Buffer.from('fill');
          let queued = 0;
          const tryFill = () => runtime.publishDirect('topic', filler, zlink.SendFlags.DontWait);
          while (queued < 128 && tryFill()) queued += 1;
          assert.ok(queued > 0 && queued < 128, 'subscriber queue must exert backpressure');
          if (noWait) {
            assert.equal(publish(part), false);
          } else {
            assert.throws(() => publish(part), (error: unknown) =>
              error instanceof zlink.SubmitError && error.result === zlink.SubmitResult.Backpressured);
          }
          assert.equal(part.size(), payload.length, 'failed publish retains caller ownership');
          for (let index = 0; index < queued; ++index) {
            assert.equal(subscriber.subscribe(topic), true);
            assert.deepEqual(topic.singlePartOrThrow().data(), filler);
          }
        }

        assert.equal(publish(part), true);
        assert.equal(subscriber.subscribe(topic), true);
        assert.deepEqual(topic.singlePartOrThrow().data(), payload);
        assert.equal(part.size(), 0, 'successful publish consumes the part');
        part.close();
        part.close();
        received.close();
        assert.equal(publish(Buffer.from('next')), true);
        assert.equal(subscriber.subscribe(topic), true);
        assert.equal(topic.singlePartOrThrow().getString(), 'next');
      } finally {
        received.close(); topic.close();
        subscriber.close(); publisher.close(); dealer.close(); router.close(); context.close();
      }
    });
  }
}

