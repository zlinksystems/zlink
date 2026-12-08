// SPDX-License-Identifier: MPL-2.0

import {
  appendMeasurement, connectSockets, runCase, runOneWay, withSockets, type SingleOptions
} from './perf_single_common';

const zlink: typeof import('../../src') = require('@zlink-systems/zlink');

export function runRouterRouterBenchmark(msgSize: number, options: SingleOptions) {
  return withSockets(zlink.createRouterSocket, zlink.createRouterSocket, async (sender, receiver) => {
    const receiverId = zlink.RoutingId.from('ROUTER1');
    sender.setRoutingId(zlink.RoutingId.from('ROUTER2'));
    sender.options.setConnectRoutingId(receiverId);
    sender.options.mandatory = true;
    receiver.setRoutingId(receiverId);
    await connectSockets(receiver, sender, options.transport, 'router-router', [sender, receiver]);
    const message = new zlink.Received();
    try {
      return await runOneWay(msgSize, options, sender, receiver, message,
        payload => appendMeasurement(sender.send(receiverId), payload).submit_sync(),
        flags => receiver.recv(message, flags));
    } finally {
      message.close();
    }
  });
}

if (require.main === module) void runCase('ROUTER_ROUTER', runRouterRouterBenchmark);
