// SPDX-License-Identifier: MPL-2.0

import {
  appendMeasurement, connectSockets, runCase, runOneWay, withSockets, type SingleOptions
} from './perf_single_common';

const zlink: typeof import('../../src') = require('@zlink-systems/zlink');
const { integerEnv, sleepMillis } = require('../common/perf_metrics');

const TOPIC = 'bench';

export function runPubSubBenchmark(msgSize: number, options: SingleOptions) {
  return withSockets(zlink.createPubSocket, zlink.createSubSocket, async (sender, receiver) => {
    sender.options.noDrop = process.env.PERF_SINGLE_PUBSUB_XPUB_NODROP !== '0';
    receiver.setSubscription('');
    await connectSockets(sender, receiver, options.transport, 'pubsub');
    await sleepMillis(integerEnv('PERF_SINGLE_PUBSUB_READY_SETTLE_MS', 1000));
    const message = new zlink.TopicMessage();
    try {
      return await runOneWay(msgSize, options, sender, receiver, message,
        payload => appendMeasurement(sender.publish(TOPIC), payload).submit(),
        flags => {
          if (!receiver.subscribe(message, flags)) return false;
          if (message.topic !== TOPIC) throw new Error('unexpected subscription topic');
          return true;
        }, true);
    } finally {
      message.close();
    }
  });
}

if (require.main === module) void runCase('PUBSUB', runPubSubBenchmark);
