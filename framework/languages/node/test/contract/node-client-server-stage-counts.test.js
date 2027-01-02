'use strict';
// SPDX-License-Identifier: Elastic-2.0

const assert = require('node:assert/strict');
const { test } = require('node:test');
const zlink = require('@zlink-systems/zlink');
const { ZLinkEncodedPayload } = require('../../packages/framework/dist/contracts');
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
    } else if (value instanceof Uint8Array || Array.isArray(value)) {
      count(value.byteLength ?? value.length);
    }
    return origFrom.call(this, value, encodingOrOffset, length);
  };
  try {
    return {
      result: fn(),
      get largeAllocations() {
        return largeAllocations;
      }
    };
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

test('ClientServer send and request/reply use 1 Core part per direction with 0 native Message allocations', async (t) => {
  const allocSpy = t.mock.method(zlink.Message, 'allocate');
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
        'record'
      );
      assert.equal(replyParts.length, 1, 'reply must use 1 Core part');
      assert.ok(Buffer.isBuffer(replyParts[0]), 'reply must write into final Buffer');
      router.reply(inbound.routingId, inbound.replyToken).message(replyParts[0]).submit();
    } finally {
      inbound.close();
    }
    const reply = await req.pending;
    assert.equal(reply.marker, 'reply');
    assert.equal(allocSpy.mock.callCount(), 0, 'ClientServer must not call Message.allocate');
  });
});

test('ClientServer server dispatcher writes 1-part Buffer reply with 0 native allocations', async (t) => {
  const allocSpy = t.mock.method(zlink.Message, 'allocate');
  let replyCount = 0;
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
    'record'
  );
  const tracked = await trackLargeBufferAllocationsAsync(() =>
    dispatcher.dispatch(
      {
        parts: reqParts,
        routingId: Buffer.from('peer'),
        replyToken: 1n
      },
      {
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
  assert.equal(allocSpy.mock.callCount(), 0, 'reply must not call Message.allocate');
  assert.ok(Buffer.isBuffer(sentPart), 'reply must submit final Buffer directly');
  assert.equal(
    tracked.largeAllocations,
    1,
    'default JSON reply must allocate only the single final record Buffer'
  );
});

test('default JSON outbound writes once into a single final Buffer with 0 native allocations', (t) => {
  const allocSpy = t.mock.method(zlink.Message, 'allocate');
  let markerReads = 0;
  const padding = 'x'.repeat(BODY_BYTES - 32);
  const body = {
    get marker() {
      markerReads += 1;
      return 'direct';
    },
    padding
  };
  const { result: parts, largeAllocations } = trackLargeBufferAllocations(() =>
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
      'record'
    )
  );
  assert.equal(parts.length, 1);
  assert.ok(Buffer.isBuffer(parts[0]), 'outbound record must be a single Buffer');
  assert.equal(allocSpy.mock.callCount(), 0, 'must not allocate native Message');
  assert.equal(largeAllocations, 1, 'must allocate only the single final record Buffer');
  assert.equal(markerReads, 1, 'default JSON must serialize the payload once');
  const decoded = decodeChannelPayload(decodeChannelEnvelope(parts, undefined, false, true));
  assert.equal(decoded.marker, 'direct');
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
    'record'
  );
  const binWire = binRecord[0];
  const binEnv = decodeChannelEnvelope(binRecord, undefined, false, true);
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
    'record'
  );
  const { result: jsonDecoded, largeAllocations } = trackLargeBufferAllocations(() => {
    const env = decodeChannelEnvelope(jsonRecord, undefined, false, true);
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
    'record'
  );
  const replyRun = trackLargeBufferAllocations(() =>
    decodeChannelReply(replyRecord, undefined, undefined, undefined, true)
  );
  assert.equal(replyRun.result.marker, 'rep');
  assert.equal(
    replyRun.largeAllocations,
    0,
    'JSON reply decode must not allocate intermediate >=1KB Buffer'
  );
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
    'record'
  );
  const sendEnv = decodeChannelEnvelope(sendParts, undefined, false, true);
  assert.equal(decodeChannelPayload(sendEnv, codecs).marker, 's');
  assert.equal(serializeCount, 1);
  assert.equal(deserializeCount, 1);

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
    'record'
  );
  const reqEnv = decodeChannelEnvelope(reqParts, undefined, false, true);
  assert.equal(decodeChannelPayload(reqEnv, codecs).marker, 'q');
  const repParts = encodeChannelReplyParts(reqEnv.header, makeJsonPayload('a'), codecs, 'record');
  const rep = decodeChannelReply(repParts, codecs, undefined, undefined, true);
  assert.equal(rep.marker, 'a');
  assert.equal(serializeCount, 2);
  assert.equal(deserializeCount, 2);
});

test('RouteMesh send, request, and reply write 1-part Buffer with 0 native Message allocations', async (t) => {
  const ctx = zlink.createContext();
  const port = new ZLinkNodeRawBindingPort(ctx);
  const peer = zlink.createRouterSocket(ctx);
  peer.options.linger = 0;
  peer.options.probe = true;
  peer.setRoutingId(zlink.RoutingId.from('peer'));
  peer.bind('tcp://127.0.0.1:*');
  const endpoint = peer.options.lastEndpoint;
  let capturedRouter;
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
    bindingPort: {
      createHost() {
        const host = port.createHost();
        return {
          createRouter() {
            capturedRouter = host.createRouter();
            return capturedRouter;
          },
          shutdown: () => host.shutdown(),
          close: () => host.close()
        };
      }
    }
  });
  const allocSpy = t.mock.method(zlink.Message, 'allocate');
  try {
    runtime.start();
    runtime.connectPeerByRoutingId(endpoint, 'peer');
    for (let i = 0; i < 400; i += 1) {
      if (capturedRouter.routesSnapshot().some((route) => route.routingId === 'peer')) break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }

    const payload = Buffer.alloc(BODY_BYTES, 0x55);
    const sendHead = encodeServiceRecord('nodeSend', {
      payloadDescriptor: { packetName: 'Echo', contentType: 'application/octet-stream' }
    });
    const sendBefore = allocSpy.mock.callCount();
    const { result: sendOk, largeAllocations: sendAlloc } = await trackLargeBufferAllocationsAsync(
      () => runtime.sendService('peer', [sendHead, payload])
    );
    assert.equal(sendOk, true);
    assert.equal(
      allocSpy.mock.callCount() - sendBefore,
      0,
      'RouteMesh send must not allocate native Message'
    );
    assert.equal(sendAlloc, 1, 'RouteMesh send must allocate only the single final record Buffer');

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
    const reqBefore = allocSpy.mock.callCount();
    const { result: reqPromise, largeAllocations: reqAlloc } = trackLargeBufferAllocations(() =>
      runtime.requestService('peer', [reqHead, payload], 5000)
    );
    assert.equal(
      allocSpy.mock.callCount() - reqBefore,
      0,
      'RouteMesh request must not allocate native Message'
    );
    assert.equal(
      reqAlloc,
      1,
      'RouteMesh request must allocate only the single final record Buffer'
    );

    const receivedReq = await recvNextData(peer);
    try {
      assert.equal(receivedReq.parts.length, 1, 'RouteMesh request must use 1 Core part');
      const replyHead = encodeStatefulReply(7n, 0, 0, undefined, {
        packetName: 'Ask',
        contentType: 'application/octet-stream',
        payload
      });
      const replyWire = Buffer.allocUnsafe(5 + replyHead.byteLength + payload.byteLength);
      replyWire[0] = RECORD_KIND_SERVICE;
      replyWire.writeUInt32BE(replyHead.byteLength, 1);
      replyHead.copy(replyWire, 5);
      payload.copy(replyWire, 5 + replyHead.byteLength);
      peer.reply(receivedReq.routingId, receivedReq.replyToken).message(replyWire).submit();
    } finally {
      receivedReq.close();
    }
    const replyFields = await reqPromise;
    assert.deepEqual(replyFields[1], payload);

    let replySubmitted;
    const srvBefore = allocSpy.mock.callCount();
    const { largeAllocations: srvReplyAlloc } = trackLargeBufferAllocations(() => {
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
    assert.equal(
      allocSpy.mock.callCount() - srvBefore,
      0,
      'RouteMesh reply must not allocate native Message'
    );
    assert.equal(
      srvReplyAlloc,
      1,
      'RouteMesh reply must allocate only the single final record Buffer'
    );
    assert.equal(replySubmitted.length, 1, 'RouteMesh reply must produce 1 Core part');
    assert.ok(Buffer.isBuffer(replySubmitted[0]), 'RouteMesh reply must be a single Buffer');
    assert.deepEqual(decodeRecord(replySubmitted, RECORD_KIND_SERVICE).payload, payload);
  } finally {
    runtime.close();
    peer.close();
    ctx.close();
  }
});
