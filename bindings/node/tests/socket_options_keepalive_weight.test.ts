// SPDX-License-Identifier: MPL-2.0

'use strict';

import test from 'node:test';
import assert from 'node:assert/strict';

const zlink = require('@zlink-systems/zlink');

for (const kind of ['dealer', 'router'] as const) {
  test(`${kind} TCP keepalive and maxrt options round-trip through Core`, () => {
    const context = zlink.createContext();
    const socket = kind === 'dealer'
      ? zlink.createDealerSocket(context)
      : zlink.createRouterSocket(context);
    try {
      assert.equal(typeof socket.options.tcpKeepalive, 'number');
      assert.equal(typeof socket.options.tcpKeepaliveIdle, 'number');
      assert.equal(typeof socket.options.tcpKeepaliveInterval, 'number');
      assert.equal(typeof socket.options.tcpKeepaliveCount, 'number');
      assert.equal(typeof socket.options.tcpMaxrt, 'number');

      socket.options.tcpKeepalive = 1;
      socket.options.tcpKeepaliveIdle = 5;
      socket.options.tcpKeepaliveInterval = 5;
      socket.options.tcpKeepaliveCount = 2;
      socket.options.tcpMaxrt = 15000;

      assert.equal(Object.hasOwn(socket.options, 'tcpKeepaliveIdle'), false);
      assert.equal(Object.hasOwn(socket.options, 'tcpKeepaliveInterval'), false);
      assert.equal(Object.hasOwn(socket.options, 'tcpKeepaliveCount'), false);
      assert.equal(Object.hasOwn(socket.options, 'tcpMaxrt'), false);

      assert.equal(socket.options.tcpKeepalive, 1);
      assert.equal(socket.options.tcpKeepaliveIdle, 5);
      assert.equal(socket.options.tcpKeepaliveInterval, 5);
      assert.equal(socket.options.tcpKeepaliveCount, 2);
      assert.equal(socket.options.tcpMaxrt, 15000);

      socket.options.tcpKeepalive = 0;
      socket.options.tcpMaxrt = 0;
      assert.equal(socket.options.tcpKeepalive, 0);
      assert.equal(socket.options.tcpMaxrt, 0);

      assert.throws(() => { socket.options.tcpKeepaliveIdle = -2; }, zlink.ConfigError);
      assert.throws(() => { socket.options.tcpKeepaliveInterval = -2; }, zlink.ConfigError);
      assert.throws(() => { socket.options.tcpKeepaliveCount = -2; }, zlink.ConfigError);
      assert.throws(() => { socket.options.tcpMaxrt = -1; }, zlink.ConfigError);
    } finally {
      socket.close();
      context.close();
    }
  });

  test(`${kind} peerWeight accepts 0..10000 and rejects out-of-range values`, () => {
    const context = zlink.createContext();
    const socket = kind === 'dealer'
      ? zlink.createDealerSocket(context)
      : zlink.createRouterSocket(context);
    try {
      for (const weight of [0, 100, 300, 10000]) {
        socket.options.peerWeight = weight;
        assert.equal(socket.options.peerWeight, weight);
      }
      assert.throws(() => { socket.options.peerWeight = -1; }, zlink.ConfigError);
      assert.throws(() => { socket.options.peerWeight = 10001; }, zlink.ConfigError);
    } finally {
      socket.close();
      context.close();
    }
  });
}
