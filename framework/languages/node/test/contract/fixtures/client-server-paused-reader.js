'use strict';

// A ClientServer Client that sends its requests and then does not read until `gate[0]` is 1.
// The value 2, or a message 'close' later, closes it.
const { parentPort, workerData } = require('node:worker_threads');
const zlink = require('@zlink-systems/zlink');
const {
  closeMessages,
  decodeChannelReply,
  encodeChannelRecordBufferAtDeadline
} = require('../../../packages/framework/dist/runtime/channels/channel-envelope');
const { ownCompletions } = require('../helpers/completion-poller');

const REQUEST_TIMEOUT_MS = 30_000;
const { endpoint, channelName, packetName, count, deadlineUnixMs, gate } = workerData;
const context = zlink.createContext();
const dealer = zlink.createDealerSocket(context);
dealer.options.linger = 0;
dealer.setRoutingId(zlink.RoutingId.from(workerData.routingId));
const completions = ownCompletions(context, dealer);
dealer.connect(endpoint);

async function request(id) {
  const record = encodeChannelRecordBufferAtDeadline(
    1,
    channelName,
    packetName,
    { id },
    deadlineUnixMs,
    undefined,
    undefined,
    undefined,
    false,
    new Map()
  );
  try {
    const submission = dealer.request().message(record).timeout(REQUEST_TIMEOUT_MS).submit();
    const [, parts] = await Promise.all([submission.admitted, submission.reply]);
    try {
      const reply = decodeChannelReply(parts, undefined, undefined, undefined, true);
      parentPort.postMessage({ id: reply.id, bytes: reply.body?.length ?? 0 });
    } finally {
      closeMessages(parts);
    }
  } catch (error) {
    const failed = error.kind ?? `${error.name} ${error.result} errno ${error.nativeErrno}`;
    parentPort.postMessage({ id, failed });
  }
}

const first = Promise.all(Array.from({ length: count }, (_, id) => request(id)));

/** The thread must not end while its sockets are open. */
function close() {
  completions.close();
  dealer.close();
  context.close();
  parentPort.close();
}

parentPort.once('message', (command) => {
  if (command === 'close') {
    close();
    return;
  }
  parentPort.on('message', (message) => {
    if (message === 'close') close();
    else void request(message);
  });
  parentPort.postMessage('paused');
  Atomics.wait(gate, 0, 0);
  if (Atomics.load(gate, 0) === 2) {
    close();
    return;
  }
  void first.then(() => parentPort.postMessage('done'));
});
