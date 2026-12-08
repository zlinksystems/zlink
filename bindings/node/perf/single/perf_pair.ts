// SPDX-License-Identifier: MPL-2.0

import {
  appendMeasurement, connectSockets, runCase, runOneWay, withSockets, type SingleOptions
} from './perf_single_common';

const zlink: typeof import('../../src') = require('@zlink-systems/zlink');

export function runPairBenchmark(msgSize: number, options: SingleOptions) {
  return withSockets(zlink.createPairSocket, zlink.createPairSocket, async (sender, receiver) => {
    await connectSockets(receiver, sender, options.transport, 'pair');
    const message = new zlink.Received();
    try {
      return await runOneWay(msgSize, options, sender, receiver, message,
        payload => appendMeasurement(sender.send(), payload).submit_sync(),
        flags => receiver.recv(message, flags));
    } finally {
      message.close();
    }
  });
}

if (require.main === module) void runCase('PAIR', runPairBenchmark);
