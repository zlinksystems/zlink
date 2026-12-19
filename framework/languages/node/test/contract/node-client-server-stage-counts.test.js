'use strict';
// SPDX-License-Identifier: Elastic-2.0

const assert = require('node:assert/strict');
const { test } = require('node:test');
const zlink = require('@zlink-systems/zlink');
const { ZLinkEncodedPayload } = require('../../packages/framework/dist/contracts');
const {
  allocateNativeRecordMessage
} = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');
const {
  ZLinkNodeEventLoopPoller
} = require('../../packages/framework/dist/runtime/backend/node/node-event-loop-poller');
const {
  ZLinkDealerChannelClientTransport
} = require('../../packages/framework/dist/runtime/backend/node/node-dealer-channel-client-transport');
const {
  ZLinkChannelRequestDispatcher
} = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
const {
  decodeChannelEnvelope,
  decodeChannelPayload,
  decodeChannelReply,
  encodeChannelEnvelopeParts,
  encodeChannelReplyParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { allocateRecordBuffer } = require('./helpers/framework-record');
const {
  ZLinkNodeRawBindingPort
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-binding-port');
const {
  encodeServiceRecord
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  encodeStatefulReply
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  RawServiceMeshRuntime
} = require('../../packages/framework/dist/runtime/foundation/raw-service-mesh-runtime');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  decodeRecord
} = require('../../packages/framework/dist/runtime/foundation/record-envelope');

const RECORD_KIND_SERVICE = 1;
const RECORD_KIND_CHANNEL = 2;
const CHANNEL_KIND_REQUEST = 1;
const CHANNEL_KIND_COMMAND = 3;
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');

const BODY_BYTES = 1024;
const CONTENT_TYPE = 'application/x-stage-count-test';

function makeJsonPayload(marker) {
  const padding = 'x'.repeat(BODY_BYTES - 32);
  return { marker, padding };
}

async function trackLargeBufferAllocationsAsync(fn) {
  const origAlloc = Buffer.alloc;
  const origAllocUnsafe = Buffer.allocUnsafe;
  const origAllocUnsafeSlow = Buffer.allocUnsafeSlow;
  const origFrom = Buffer.from;
  let largeAllocations = 0;
  const count = (size) => {
    if (size >= BODY_BYTES) largeAllocations += 1;
  };
  Buffer.alloc = function (size, fill, encoding) {
    count(size);
    return origAlloc.call(this, size, fill, encoding);
  };
  Buffer.allocUnsafe = function (size) {
    count(size);
    return origAllocUnsafe.call(this, size);
  };
  Buffer.allocUnsafeSlow = function (size) {
    count(size);
    return origAllocUnsafeSlow.call(this, size);
  };
  Buffer.from = function (value, encodingOrOffset, length) {
    if (typeof value === 'string') {
      count(Buffer.byteLength(value, encodingOrOffset));
    } else if (value instanceof Uint8Array || Array.isArray(value)) {
      count(value.byteLength ?? value.length);
    }
    return origFrom.call(this, value, encodingOrOffset, length);
  };
  try {
    const result = await fn();
    return { result, largeAllocations };
  } finally {
    Buffer.alloc = origAlloc;
    Buffer.allocUnsafe = origAllocUnsafe;
    Buffer.allocUnsafeSlow = origAllocUnsafeSlow;
    Buffer.from = origFrom;
  }
}

function trackLargeBufferAllocations(fn) {
  const origAlloc = Buffer.alloc;
  const origAllocUnsafe = Buffer.allocUnsafe;
  const origAllocUnsafeSlow = Buffer.allocUnsafeSlow;
  const origFrom = Buffer.from;
  let largeAllocations = 0;
  const count = (size) => {
    if (size >= BODY_BYTES) largeAllocations += 1;
  };
  Buffer.alloc = function (size, fill, encoding) {
    count(size);
    return origAlloc.call(this, size, fill, encoding);
  };
  Buffer.allocUnsafe = function (size) {
    count(size);
    return origAllocUnsafe.call(this, size);
  };
  Buffer.allocUnsafeSlow = function (size) {
    count(size);
    return origAllocUnsafeSlow.call(this, size);
  };
  Buffer.from = function (value, encodingOrOffset, length) {
    if (typeof value === 'string') {
      count(Buffer.byteLength(value, encodingOrOffset));
    } else if (
      value instanceof Uint8Array ||
      Array.isArray(value)
    ) {
      count(value.byteLength ?? value.length);
    }
    return origFrom.call(this, value, encodingOrOffset, length);
  };
  try {
    return { result: fn(), get largeAllocations() { return largeAllocations; } };
  } finally {
    Buffer.alloc = origAlloc;
    Buffer.allocUnsafe = origAllocUnsafe;
    Buffer.allocUnsafeSlow = origAllocUnsafeSlow;
    Buffer.from = origFrom;
  }
}

async function withLoopbackPair(run) {
  const ctx = zlink.createContext();
  const router = zlink.createRouterSocket(ctx);
  const dealer = zlink.createDealerSocket(ctx);
  router.options.linger = 0;
  dealer.options.linger = 0;
  let dealerPoller;
  try {
    router.bind('tcp://127.0.0.1:*');
    const endpoint = router.options.lastEndpoint;
    dealer.connect(endpoint);
    dealerPoller = new ZLinkNodeEventLoopPoller(dealer, true, () => {});
    await run({ router, dealer, dealerPoller });
  } finally {
    dealerPoller?.dispose();
    dealer.close();
    router.close();
    ctx.close();
  }
}

async function recvNext(router) {
  const received = new zlink.Received();
  for (let i = 0; i < 400; i += 1) {
    if (router.recv(received, zlink.RecvFlags.DontWait)) return received;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  received.close();
  throw new Error('Timed out waiting for RouterSocket record.');
}

async function recvNextData(router) {
  for (;;) {
    const received = await recvNext(router);
    if (received.parts.length === 1 && received.parts[0].data().byteLength === 0) {
      received.close();
      continue;
    }
    return received;
  }
}

test('ClientServer send and request/reply use 1 Core part per direction', async () => {
  await withLoopbackPair(async ({ router, dealer }) => {
    const transport = new ZLinkDealerChannelClientTransport(dealer);
    const sendPartsPromise = transport.send('stage', 'Notice', makeJsonPayload('send'));
    const sent = await recvNext(router);
    try {
      assert.equal(sent.parts.length, 1, 'send must use 1 Core part');
      const decoded = decodeRecord(sent.parts, RECORD_KIND_CHANNEL);
      assert.equal(decoded.kind, RECORD_KIND_CHANNEL);
    } finally {
      sent.close();
    }
    await sendPartsPromise;

    const req = transport.request('stage', 'Ask', makeJsonPayload('req'), 5000);
    const inbound = await recvNext(router);
    try {
      assert.equal(inbound.parts.length, 1, 'request must use 1 Core part');
      const envelope = decodeChannelEnvelope(inbound.parts, undefined, true, true);
      const replyParts = encodeChannelReplyParts(
        envelope.header,
        makeJsonPayload('reply'),
        undefined,
        allocateNativeRecordMessage
      );
      assert.equal(replyParts.length, 1, 'reply must use 1 Core part');
      assert.ok(replyParts[0] instanceof zlink.Message, 'reply must write directly into native Message');
      router.reply(inbound.routingId, inbound.replyToken).message(replyParts[0]).submit();
    } finally {
      inbound.close();
    }
    const reply = await req.pending;
    assert.equal(reply.marker, 'reply');
  });
});

test('ClientServer server dispatcher writes 1-part native Message reply', async () => {
  let replyCount = 0;
  let allocatedBytes = 0;
  let sentPart;
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'stage',
    handlers: new Map([
      [
        'Ask',
        {
          decodePayload: (envelope) => decodeChannelPayload(envelope),
          handler: {
            async handle(payload) {
              assert.equal(payload.marker, 'req');
              return makeJsonPayload('rep');
            }
          }
        }
      ]
    ]),
    dispatchErrors: {
      flow: {
        flowCreationEnabled: () => false,
        begin: () => undefined,
        beginInbound: () => undefined,
        beginOutbound: () => undefined
      },
      report() {}
    }
  });
  const reqParts = encodeChannelEnvelopeParts(
    CHANNEL_KIND_REQUEST,
    'stage',
    'Ask',
    makeJsonPayload('req'),
    5000,
    undefined,
    undefined,
    undefined,
    false,
    undefined,
    allocateRecordBuffer
  );
  const tracked = await trackLargeBufferAllocationsAsync(() =>
    dispatcher.dispatch(
      {
        parts: reqParts,
        routingId: Buffer.from('peer'),
        replyToken: 1n
      },
      {
        allocateRecord(byteLength) {
          allocatedBytes = byteLength;
          return allocateNativeRecordMessage(byteLength);
        },
        reply() {
          const op = {
            message(part) {
              sentPart = part;
              return op;
            },
            submit() {
              replyCount += 1;
            }
          };
          return op;
        }
      }
    )
  );
  assert.equal(replyCount, 1);
  assert.ok(allocatedBytes > BODY_BYTES, 'reply must allocate native Message directly');
  assert.ok(sentPart instanceof zlink.Message, 'reply must submit native Message without Buffer copy');
  assert.equal(tracked.largeAllocations, 0, 'default JSON reply must not allocate intermediate >=1KB Buffer');
  sentPart.close();
});

test('default JSON outbound writes directly into native Message without intermediate Buffer copy', () => {
  let allocations = 0;
  let lastSize = 0;
  const origAllocate = zlink.Message.allocate;
  const allocate = (size) => {
    allocations += 1;
    lastSize = size;
    return origAllocate.call(zlink.Message, size);
  };
  const origStringify = JSON.stringify;
  let stringifyCalls = 0;
  JSON.stringify = function (...args) {
    stringifyCalls += 1;
    return origStringify.apply(this, args);
  };
  const body = makeJsonPayload('direct');
  let parts;
  let largeAllocations;
  try {
    ({ result: parts, largeAllocations } = trackLargeBufferAllocations(() =>
      encodeChannelEnvelopeParts(
        CHANNEL_KIND_COMMAND,
        'stage',
        'Notice',
        body,
        undefined,
        undefined,
        undefined,
        undefined,
        false,
        undefined,
        allocate
      )
    ));
  } finally {
    JSON.stringify = origStringify;
  }
  try {
    assert.equal(parts.length, 1);
    assert.ok(parts[0] instanceof zlink.Message, 'outbound record must be a native zlink.Message');
    assert.equal(allocations, 1, 'must allocate native Message once');
    assert.equal(lastSize, parts[0].data().byteLength);
    assert.equal(largeAllocations, 0, 'must not allocate intermediate >=1KB JS Buffer');
    assert.equal(stringifyCalls, 1, 'default JSON must serialize once');
  } finally {
    parts[0].close();
  }
});

test('inbound default JSON and binary payloads read without intermediate Buffer copy', () => {
  const binary = Buffer.alloc(BODY_BYTES, 0x42);
  const binRecord = encodeChannelEnvelopeParts(
    CHANNEL_KIND_COMMAND,
    'stage',
    'Raw',
    binary,
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    undefined,
    allocateRecordBuffer
  );
  const binWire = binRecord[0].data();
  const binEnv = decodeChannelEnvelope([binRecord[0]], undefined, false, true);
  const binDecoded = decodeChannelPayload(binEnv);
  assert.equal(binDecoded.buffer, binWire.buffer, 'binary payload must share backing store');
  assert.equal(binDecoded.byteOffset, binWire.byteOffset + 5 + binWire.readUInt32BE(1));

  const jsonRecord = encodeChannelEnvelopeParts(
    CHANNEL_KIND_COMMAND,
    'stage',
    'Json',
    makeJsonPayload('in'),
    undefined,
    undefined,
    undefined,
    undefined,
    false,
    undefined,
    allocateRecordBuffer
  );
  const { result: jsonDecoded, largeAllocations } = trackLargeBufferAllocations(() => {
    const env = decodeChannelEnvelope([jsonRecord[0]], undefined, false, true);
    return decodeChannelPayload(env);
  });
  assert.equal(jsonDecoded.marker, 'in');
  assert.equal(largeAllocations, 0, 'JSON decode must not allocate intermediate >=1KB Buffer');

  const replyRecord = encodeChannelReplyParts(
    {
      kind: CHANNEL_KIND_REQUEST,
      channelName: 'stage',
      messageName: 'Ask',
      contentType: 'application/json',
      correlationId: '0123456789abcdef0123456789abcdef',
      deadline: null,
      topic: null,
      metadata: {}
    },
    makeJsonPayload('rep'),
    undefined,
    allocateRecordBuffer
  );
  const replyRun = trackLargeBufferAllocations(() =>
    decodeChannelReply([replyRecord[0]], undefined, undefined, undefined, true)
  );
  assert.equal(replyRun.result.marker, 'rep');
  assert.equal(replyRun.largeAllocations, 0, 'JSON reply decode must not allocate intermediate >=1KB Buffer');
});

test('custom serializer runs once per send and twice per request/reply round trip', () => {
  let serializeCount = 0;
  let deserializeCount = 0;
  const codecs = {
    serializers: new Map([
      [
        CONTENT_TYPE,
        {
          serialize(value) {
            serializeCount += 1;
            return ZLinkEncodedPayload.from(Buffer.from(JSON.stringify(value)));
          },
          deserialize(payload) {
            deserializeCount += 1;
            const bytes = payload.view();
            return JSON.parse(
              Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('utf8')
            );
          }
        }
      ]
    ])
  };

  // Send: 1 serialize + 1 deserialize
  const sendParts = encodeChannelEnvelopeParts(
    CHANNEL_KIND_COMMAND,
    'stage',
    'Notice',
    makeJsonPayload('s'),
    undefined,
    undefined,
    codecs,
    undefined,
    false,
    undefined,
    allocateRecordBuffer
  );
  const sendEnv = decodeChannelEnvelope([sendParts[0]], undefined, false, true);
  assert.equal(decodeChannelPayload(sendEnv, codecs).marker, 's');
  assert.equal(serializeCount, 1);
  assert.equal(deserializeCount, 1);

  // Request/reply: +2 serialize +2 deserialize => totals 3/3 (2/2 for this round trip)
  serializeCount = 0;
  deserializeCount = 0;
  const reqParts = encodeChannelEnvelopeParts(
    CHANNEL_KIND_REQUEST,
    'stage',
    'Ask',
    makeJsonPayload('q'),
    5000,
    undefined,
    codecs,
    undefined,
    false,
    undefined,
    allocateRecordBuffer
  );
  const reqEnv = decodeChannelEnvelope([reqParts[0]], undefined, false, true);
  assert.equal(decodeChannelPayload(reqEnv, codecs).marker, 'q');
  const repParts = encodeChannelReplyParts(reqEnv.header, makeJsonPayload('a'), codecs, allocateRecordBuffer);
  const rep = decodeChannelReply([repParts[0]], codecs, undefined, undefined, true);
  assert.equal(rep.marker, 'a');
  assert.equal(serializeCount, 2);
  assert.equal(deserializeCount, 2);
});

test('RouteMesh send, request, and reply write 1-part native Message without intermediate Buffer copy', async () => {
  const ctx = zlink.createContext();
  const port = new ZLinkNodeRawBindingPort(ctx);
  const peer = zlink.createRouterSocket(ctx);
  peer.options.linger = 0;
  peer.options.probe = true;
  peer.setRoutingId(zlink.RoutingId.from('peer'));
  peer.bind('tcp://127.0.0.1:*');
  const endpoint = peer.options.lastEndpoint;
  const runtime = new RawServiceMeshRuntime({
    descriptor: {
      meshName: 'stage',
      nodeRoutingId: 'source',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      advertisedEndpoint: 'tcp://127.0.0.1:0',
      channels: [],
      state: 'serving',
      securityIdentity: 'test',
      applicationVersion: 0n,
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      objectRole: 'server',
      placementWeight: 1,
      activeCapacityLimit: 10,
      pendingCapacityLimit: 10,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    },
    applicationJobQueue: new ApplicationJobQueue(resolveApplicationJobQueueConfiguration()),
    bindingPort: port
  });
  try {
    runtime.start();
    const router = runtime.requireStarted();
    router.connectToRoutingId('peer', endpoint);
    for (let i = 0; i < 400; i += 1) {
      if (router.routesSnapshot().some((route) => route.routingId === 'peer')) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }

    const payload = Buffer.alloc(BODY_BYTES, 0x55);
    const sendHead = encodeServiceRecord('nodeSend', {
      payloadDescriptor: { packetName: 'Echo', contentType: 'application/octet-stream' }
    });
    const origAllocate = zlink.Message.allocate;
    let allocCalls = 0;
    zlink.Message.allocate = function (size) {
      allocCalls += 1;
      return origAllocate.call(this, size);
    };
    let sendOk;
    let sendAlloc;
    try {
      const tracked = await trackLargeBufferAllocationsAsync(() =>
        runtime.sendService('peer', [sendHead, payload])
      );
      sendOk = tracked.result;
      sendAlloc = tracked.largeAllocations;
    } finally {
      zlink.Message.allocate = origAllocate;
    }
    assert.equal(sendOk, true);
    assert.equal(allocCalls, 1, 'RouteMesh send must allocate native Message once');
    assert.equal(sendAlloc, 0, 'RouteMesh send must not allocate intermediate >=1KB Buffer');

    const receivedSend = await recvNextData(peer);
    try {
      assert.equal(receivedSend.parts.length, 1, 'RouteMesh send must use 1 Core part');
      const decoded = decodeRecord(receivedSend.parts, RECORD_KIND_SERVICE);
      assert.deepEqual(decoded.payload, payload);
    } finally {
      receivedSend.close();
    }

    const reqHead = encodeServiceRecord('nodeRequest', {
      correlation: 7n,
      payloadDescriptor: { packetName: 'Ask', contentType: 'application/octet-stream' }
    });
    allocCalls = 0;
    zlink.Message.allocate = function (size) {
      allocCalls += 1;
      return origAllocate.call(this, size);
    };
    let reqPromise;
    let reqAlloc;
    try {
      const tracked = trackLargeBufferAllocations(() =>
        runtime.requestService('peer', [reqHead, payload], 5000)
      );
      reqPromise = tracked.result;
      reqAlloc = tracked.largeAllocations;
    } finally {
      zlink.Message.allocate = origAllocate;
    }
    assert.equal(allocCalls, 1, 'RouteMesh request must allocate native Message once');
    assert.equal(reqAlloc, 0, 'RouteMesh request must not allocate intermediate >=1KB Buffer');

    const receivedReq = await recvNextData(peer);
    try {
      assert.equal(receivedReq.parts.length, 1, 'RouteMesh request must use 1 Core part');
      const replyHead = encodeStatefulReply(7n, 0, 0, undefined, {
        packetName: 'Ask',
        contentType: 'application/octet-stream',
        payload
      });
      const replyWire = allocateNativeRecordMessage(5 + replyHead.byteLength + payload.byteLength);
      replyWire.data()[0] = RECORD_KIND_SERVICE;
      replyWire.data().writeUInt32BE(replyHead.byteLength, 1);
      replyWire.data().set(replyHead, 5);
      replyWire.data().set(payload, 5 + replyHead.byteLength);
      peer.reply(receivedReq.routingId, receivedReq.replyToken).message(replyWire).submit();
    } finally {
      receivedReq.close();
    }
    const replyFields = await reqPromise;
    assert.deepEqual(replyFields[1], payload);

    // Server-side RouteMesh reply via runtime.reply()
    let replySubmitted;
    allocCalls = 0;
    zlink.Message.allocate = function (size) {
      allocCalls += 1;
      return origAllocate.call(this, size);
    };
    let srvReplyAlloc;
    try {
      const tracked = trackLargeBufferAllocations(() => {
        runtime.reply(
          {
            correlation: 9n,
            reply: (parts) => {
              replySubmitted = parts;
            }
          },
          {
            packetName: 'Ask',
            contentType: 'application/octet-stream',
            payload
          }
        );
      });
      srvReplyAlloc = tracked.largeAllocations;
    } finally {
      zlink.Message.allocate = origAllocate;
    }
    assert.equal(allocCalls, 1, 'RouteMesh reply must allocate native Message once');
    assert.equal(srvReplyAlloc, 0, 'RouteMesh reply must not allocate intermediate >=1KB Buffer');
    assert.equal(replySubmitted.length, 1, 'RouteMesh reply must produce 1 Core part');
    assert.ok(replySubmitted[0] instanceof zlink.Message, 'RouteMesh reply must be native Message');
    assert.deepEqual(decodeRecord(replySubmitted, RECORD_KIND_SERVICE).payload, payload);
    replySubmitted[0].close();
  } finally {
    runtime.close();
    peer.close();
    ctx.close();
  }
});
