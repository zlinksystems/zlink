'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { encodeChannelHeader } = require('./helpers/protobuf-channel-header');
const {
  ZLinkChannelReceiveLoop
} = require('../../packages/framework/dist/runtime/channels/channel-receive-loops');
const {
  ZLinkChannelRequestDispatcher
} = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  encodeChannelEnvelopeParts,
  decodeChannelReply
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const CHANNEL_KIND_REQUEST = 1;
const CHANNEL_KIND_COMMAND = 3;
const recordEnvelope = require('../../packages/framework/dist/runtime/foundation/record-envelope');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/contracts');

function makeSilentErrorReporter() {
  return {
    errors: [],
    reporter: new ZLinkDispatchErrorReporter()
  };
}

function makeFakeRecord(parts, routingId, replyToken) {
  return {
    parts,
    routingId,
    replyToken,
    close() {}
  };
}

test('server receive loop decodes each application record once and reuses permit storage across batches', async (t) => {
  const decodeSpy = t.mock.method(recordEnvelope, 'validateRecordHeadEnd');
  const BATCH = 64;
  const TOTAL = BATCH * 2;
  // The second batch arrives after the first one's handlers finished, so the permits that the
  // first batch returned are there for it.
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: BigInt(BATCH) }, () => 1n)
  );
  const distinctPermits = new Set();
  const origCreateRotation = queue.createReceiveRotation.bind(queue);
  t.mock.method(queue, 'createReceiveRotation', (...args) => {
    const rotation = origCreateRotation(...args);
    const origTake = rotation.take.bind(rotation);
    rotation.take = () => {
      const permit = origTake();
      if (permit !== undefined) distinctPermits.add(permit);
      return permit;
    };
    return rotation;
  });

  const messages = [];
  for (let i = 0; i < TOTAL; i += 1) {
    const parts = encodeChannelEnvelopeParts(
      CHANNEL_KIND_COMMAND,
      'orders',
      'ping',
      { seq: i },
      undefined,
      undefined,
      undefined,
      undefined,
      false,
      undefined,
      'record'
    );
    messages.push(makeFakeRecord([ZLinkBufferMessage.fromOwned(parts[0])], `peer-${i % 4}`, null));
  }

  const records = messages.splice(0, BATCH);

  let handled = 0;
  let batchDone;
  const { reporter } = makeSilentErrorReporter();
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: reporter,
    handlers: new Map(),
    sendHandlers: new Map([
      [
        'ping',
        {
          handler: {
            handle() {
              handled += 1;
              if (handled % BATCH === 0) batchDone();
            }
          }
        }
      ]
    ])
  });

  const router = {
    recv() {
      return records.shift();
    },
    reply() {
      throw new Error('unexpected reply');
    }
  };
  let waiterResolve;
  const poller = {
    wait() {
      return records.length > 0;
    },
    waitForReadable(signal) {
      if (signal.aborted) return Promise.resolve(false);
      if (records.length > 0) return Promise.resolve(true);
      return new Promise((resolve) => {
        waiterResolve = resolve;
        signal.addEventListener('abort', () => resolve(false), { once: true });
      });
    },
    markDrained() {},
    dispose() {
      waiterResolve?.(false);
    }
  };

  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    () => false,
    poller,
    queue
  );
  const firstDone = new Promise((resolve) => (batchDone = resolve));
  const running = loop.run();
  await firstDone;
  // The handlers that ran in this turn return their permits before the next one.
  await new Promise(setImmediate);
  assert.ok(distinctPermits.size <= BATCH);
  const secondDone = new Promise((resolve) => (batchDone = resolve));
  records.push(...messages);
  waiterResolve?.(true);
  await secondDone;
  await loop.stop();
  await running;

  assert.equal(handled, TOTAL);
  assert.equal(
    decodeSpy.mock.callCount(),
    TOTAL,
    `expected 1 decodeRecord per application message, got ${decodeSpy.mock.callCount()} for ${TOTAL}`
  );
  assert.ok(
    distinctPermits.size <= BATCH,
    `expected permit storage reuse (<= ${BATCH} distinct permits across ${TOTAL} messages), got ${distinctPermits.size}`
  );
  assert.equal(queue.snapshot().permitsInUse, 0n);
});

test('0x01 control record goes to infrastructure handler while malformed 0x02 request gets ProtocolError reply', async () => {
  const queue = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 32n }, () => 1n)
  );
  const probeBuf = Buffer.from([0x01, 0, 0, 0, 1, 0x07]);
  const controlRec = makeFakeRecord([ZLinkBufferMessage.from(probeBuf)], 'client-1', 'tok-ctrl');

  // Construct a malformed 0x02 record with valid protobuf head carrying correlationId but invalid kind=99
  const badHead = encodeChannelHeader({
    kind: 99,
    channelName: 'orders',
    messageName: 'echo',
    contentType: 'application/json',
    correlationId: '0123456789abcdef0123456789abcdef',
    metadata: []
  });
  const badBuf = Buffer.allocUnsafe(5 + badHead.length + 2);
  badBuf[0] = 0x02;
  badBuf.writeUInt32BE(badHead.length, 1);
  badHead.copy(badBuf, 5);
  badBuf.write('{}', 5 + badHead.length, 'utf8');
  const badRec = makeFakeRecord([ZLinkBufferMessage.from(badBuf)], 'client-1', 'tok-bad');

  const records = [controlRec, badRec];
  const controlSeen = [];
  const replies = [];
  let badDoneResolve;
  const badDone = new Promise((resolve) => {
    badDoneResolve = resolve;
  });

  const { reporter } = makeSilentErrorReporter();
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'orders',
    dispatchErrors: reporter,
    handlers: new Map([
      [
        'echo',
        {
          handler: {
            handle() {
              throw new Error('malformed must not reach handler');
            }
          }
        }
      ]
    ])
  });

  const router = {
    recv() {
      return records.shift();
    },
    reply(rid, tok) {
      const msgs = [];
      return {
        message(m) {
          msgs.push(m);
          return this;
        },
        submit() {
          replies.push({ rid, tok, msgs });
          badDoneResolve();
        }
      };
    }
  };
  let waiterResolve;
  const poller = {
    wait() {
      return records.length > 0;
    },
    waitForReadable(signal) {
      if (signal.aborted) return Promise.resolve(false);
      return new Promise((resolve) => {
        waiterResolve = resolve;
        signal.addEventListener('abort', () => resolve(false), { once: true });
      });
    },
    markDrained() {},
    dispose() {
      waiterResolve?.(false);
    }
  };

  const loop = new ZLinkChannelReceiveLoop(
    'orders',
    router,
    dispatcher,
    undefined,
    (rec) => {
      controlSeen.push(rec);
      return true;
    },
    poller,
    queue
  );
  const running = loop.run();
  await badDone;
  await loop.stop();
  await running;

  assert.equal(
    controlSeen.length,
    1,
    '0x01 control record must be routed to infrastructureHandler'
  );
  assert.equal(
    replies.length,
    1,
    'malformed 0x02 request with correlationId must receive ProtocolError reply'
  );
  assert.throws(
    () => decodeChannelReply(replies[0].msgs, undefined, undefined, undefined, true),
    (err) => err.kind === ZLinkFrameworkErrorKind.ProtocolError
  );
  assert.equal(queue.snapshot().permitsInUse, 0n);
});
