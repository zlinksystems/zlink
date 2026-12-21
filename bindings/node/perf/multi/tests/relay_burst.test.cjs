// SPDX-License-Identifier: MPL-2.0

'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const zlink = require('../../../dist');
const { MAX_BURST_PER_SENDER } = require('../../../dist-tools/perf/multi/perf_multi_measurement');
const { drainServerRecvBurst } = require('../../../dist-tools/perf/multi/perf_multi_routed_sendsend');
const { POLLIN, POLLCOMPLETION, pollEvents, waitPollerOne } = require('../../../dist-tools/perf/multi/perf_multi_runtime');

test('routed relay recv burst yields at MAX_BURST_PER_SENDER so WRITABLE completes', async () => {
  const ctx = zlink.createContext();
  ctx.options.autoHwmEnabled = false;
  const router = zlink.createRouterSocket(ctx);
  const blocked = zlink.createDealerSocket(ctx);
  const burst = zlink.createDealerSocket(ctx);
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(1);
  const received = new zlink.Received();
  const echoed = new zlink.Received();
  const pendingTasks = new Set();
  let failure = null;
  const onFailure = (error) => { failure ??= error; };
  const shouldStop = () => false;

  try {
    const endpoint = `inproc://perf-node-routed-relay-burst-${process.pid}-${Date.now()}`;
    router.options.linger = 0;
    router.options.sendHwm = 1n;
    router.options.recvHwm = 65536n;
    router.options.recvTimeout = 2000;
    router.options.mandatory = true;
    blocked.options.linger = 0;
    blocked.options.recvHwm = 1n;
    blocked.options.sendHwm = 65536n;
    blocked.options.recvTimeout = 2000;
    blocked.setRoutingId(zlink.RoutingId.from(Buffer.from('blocked-peer', 'ascii')));
    burst.options.linger = 0;
    burst.options.recvHwm = 65536n;
    burst.options.sendHwm = 65536n;
    burst.options.recvTimeout = 2000;
    burst.setRoutingId(zlink.RoutingId.from(Buffer.from('burst-peer', 'ascii')));

    router.bind(endpoint);
    blocked.connect(endpoint);
    burst.connect(endpoint);
    poller.add(router, pollEvents(POLLIN | POLLCOMPLETION), 0);

    const empty = Buffer.alloc(0);
    for (let i = 0; i < 4; i += 1) {
      blocked.send().message(Buffer.from(`b${i}`, 'ascii')).message(empty).submit();
    }
    assert.ok(waitPollerOne(poller, events, 1000));
    assert.equal(drainServerRecvBurst({ router, received, pendingTasks, shouldStop, onFailure }), true);
    assert.ok(pendingTasks.size > 0);

    const burstTotal = MAX_BURST_PER_SENDER + 5;
    for (let i = 0; i < burstTotal; i += 1) {
      burst.send().message(Buffer.from(`q${i}`, 'ascii')).message(empty).submit();
    }
    assert.ok(waitPollerOne(poller, events, 1000));
    // Must yield after MAX_BURST_PER_SENDER so poller.wait drains WRITABLE before receiving more.
    assert.equal(drainServerRecvBurst({ router, received, pendingTasks, shouldStop, onFailure }), false);
    assert.ok(pendingTasks.size > 0);

    let receivedBlocked = 0;
    for (let turn = 0; turn < 16 && receivedBlocked < 4; turn += 1) {
      while (blocked.recv(echoed, zlink.RecvFlags.DontWait)) {
        receivedBlocked += 1;
      }
      if (receivedBlocked === 4) break;
      waitPollerOne(poller, events, 1000);
      await new Promise((resolve) => setImmediate(resolve));
      if (failure) throw failure;
    }
    assert.equal(receivedBlocked, 4);
    assert.equal(pendingTasks.size, 0);

    assert.equal(drainServerRecvBurst({ router, received, pendingTasks, shouldStop, onFailure }), true);
    assert.equal(failure, null);
  } finally {
    echoed.close();
    received.close();
    events.close();
    poller.close();
    burst.close();
    blocked.close();
    router.close();
    ctx.close();
  }
});
