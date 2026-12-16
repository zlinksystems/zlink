// SPDX-License-Identifier: MPL-2.0

import {
  appendMeasurement, connectSockets, runCase, runOneWay, withSockets, type SingleOptions
} from './perf_single_common';

const zlink: typeof import('../../src') = require('@zlink-systems/zlink');

export function runDealerRouterBenchmark(msgSize: number, options: SingleOptions) {
  return withSockets(zlink.createDealerSocket, zlink.createRouterSocket, async (sender, receiver) => {
    const senderId = zlink.RoutingId.from('SENDER');
    sender.setRoutingId(senderId);
    await connectSockets(receiver, sender, options.transport, 'dealer-router', [receiver]);
    const message = new zlink.Received();
    try {
      return await runOneWay(msgSize, options, sender, receiver, message,
        payload => appendMeasurement(sender.send(), payload).submit_sync(),
        flags => receiver.recv(message, flags), false, senderId);
    } finally {
      message.close();
    }
  });
}

if (require.main === module) void runCase('DEALER_ROUTER', runDealerRouterBenchmark);
