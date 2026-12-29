const { observeDiagnosticSubmissions, debugArguments } = require('./helpers/diagnostic-submissions.cjs');
const { identityRequestReply } = require('../../packages/framework/dist/runtime/messaging/request-result');
const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const { Message, RequestResult } = require('@zlink-systems/zlink');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { createHook } = require('node:async_hooks');
const { actorAuthorityPayload } = require('./helpers/location-aggregate-fixture');

class ActorNotify { constructor(value) { this.value = value; } }
class ActorAsk { constructor(value) { this.value = value; } }

function actorRef(actorId = 'actor-1', generation = 1n) {
  return { nodeRid: 'node-a', actorId, objectGeneration: generation, meshName: 'play-mesh' };
}

function createReplyFrame(value) {
  return [
    Message.from(Buffer.from(framework.encodeStreamFrame({
      kind: framework.ZLinkStreamMessageKind.Response,
      codec: framework.ZLinkStreamCodec.Json,
      flags: framework.ZLinkStreamHeaderFlags.None,
      name: '',
      metadata: new Map()
    }, Buffer.from(JSON.stringify(value)))))
  ];
}

function actorLocation(actorId = 'actor-1', generation = 1n, meshName = 'play-mesh') {
  const actor = actorRef(actorId, generation);
  return {
    meshName,
    actorId,
    actorType: 'Player',
    actorRef: actor,
    ownerNodeRid: actor.nodeRid,
    ownerNodeGeneration: 7n,
    spotKind: framework.ZLinkSpotKind.Entry,
    spotId: 'node-a-entry-test',
    spotGeneration: 1n,
    membershipEpoch: 1n,
    ownerId: 'owner-a',
    ownerLeaseGeneration: 3n,
    authorityOwnerGeneration: 4n,
    authorityStoreVersion: 'store-version-1',
    updatedAt: new Date()
  };
}

function createResolver(resolve = ({ actorId }) => actorLocation(actorId)) {
  return {
    async resolveDirectActorRoute(actorId, signal, deadlineMs, requestOperation) {
      // This adapter has no cache: its complete resolution is an external wait.
      const route = await Promise.resolve().then(() => resolve({ actorId }, signal));
      return route === undefined
        ? { kind: 'missing' }
        : { kind: 'ready', route };
    },
    invalidateActorRoute() {},
    invalidateActorRouteIfMatches() { return false; }
  };
}

function createStoreResolver(authority, remainingLeaseMs, onRead = () => {}) {
  const unusedStore = {};
  return new framework.ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: { async readAuthority(key) { onRead(key); return typeof authority === 'function' ? authority() : authority; } },
      locationStore: unusedStore,
      peerStore: unusedStore,
      spotStore: unusedStore,
      actorStore: unusedStore,
      routeStore: unusedStore
    },
    leaseTracker: {
      async ownerTokenLeaseDeadlineMs() { return remainingLeaseMs <= 0 ? -Infinity : performance.now() + remainingLeaseMs; }
    }
  });
}

function actorSnapshot(
  rid = 'node-a',
  version = 'v1',
  { nodeGeneration = 7n, ownerId = 'owner-a', leaseGeneration = 3n, authorityGeneration = 4n } = {}
) {
  const meshName = 'play-mesh';
  const payload = actorAuthorityPayload('actor-1', {
    meshName,
    nodeRid: rid,
    nodeLifecycleGeneration: nodeGeneration,
    owner: { ownerId, leaseGeneration }
  }, 'ready', 'Player');
  return {
    kind: 'snapshot',
    allocation: {
      objectKind: 'actor', state: 'active', stableType: 'Player',
      descriptor: { meshName, rid }, descriptorLifecycleGeneration: nodeGeneration
    },
    payload,
    objectGeneration: 1n,
    ownerId,
    ownerLeaseGeneration: leaseGeneration,
    authorityOwnerGeneration: authorityGeneration,
    storeVersion: { value: version }
  };
}

const actorReplyFixture = require('../../../../runtime/conformance/actor-reply-framing-v1.json');
for (const vector of actorReplyFixture.cases) {
  test(`Actor reply decoder follows shared framing vector ${vector.id}`, async () => {
    const client = createActorClient({
      nodeProvider: () => ({
        requestToActor() {
          return operationId;
        }
      }),
      completionTableProvider: () =>
        completionTable(
          RequestResult.Ok,
          vector.parts.map((hex) => Message.from(Buffer.from(hex, 'hex')))
        ),
      locationResolver: () => createResolver()
    });
    const reply = client.requestToActor('actor-1', new ActorAsk('ping'));
    if (vector.accepted) {
      assert.deepEqual(await reply.submit(), { value: 'pong' });
    } else {
      await assert.rejects(
        () => reply.submit(),
        (error) => error.kind === framework.ZLinkFrameworkErrorKind.ProtocolError
      );
    }
  });
}

test('Actor reply encoder returns one STREAM frame', () => {
  const { encodeActorReply } = require('../../packages/framework/dist/runtime/actors/actor-reply');
  const request = framework.encodeStreamHeader({
    kind: framework.ZLinkStreamMessageKind.Request,
    codec: framework.ZLinkStreamCodec.Json,
    flags: framework.ZLinkStreamHeaderFlags.None,
    requestSeq: 7n,
    name: 'ActorAsk',
    metadata: new Map()
  });
  for (const kind of [
    framework.ZLinkStreamMessageKind.Response,
    framework.ZLinkStreamMessageKind.Error
  ]) {
    const parts = encodeActorReply(request, kind, { value: 'pong' }, undefined, false);
    assert.equal(parts.length, 1);
    const frame = framework.tryDecodeStreamFrame(parts[0]);
    assert.ok(frame);
    const header = framework.decodeStreamHeader(frame.header);
    assert.equal(header.kind, kind);
    assert.equal(header.requestSeq, 7n);
    assert.equal(header.name, '');
    assert.deepEqual(JSON.parse(Buffer.from(frame.payload).toString()), { value: 'pong' });
  }
});

test('Actor reply encoder preserves response schema and uses default JSON for errors', () => {
  const { encodeActorReply } = require('../../packages/framework/dist/runtime/actors/actor-reply');
  const { defineZLinkPacketJsonContract } = require('../../packages/framework/dist/contracts/Handlers/JsonContract');
  defineZLinkPacketJsonContract('ActorReplyCodecContract', {
    payload: { type: 'object', properties: { ask: { type: 'string' } }, required: ['ask'] },
    reply: { type: 'object', properties: { value: { type: 'int32' } }, required: ['value'] }
  });
  const request = framework.encodeStreamHeader({
    kind: framework.ZLinkStreamMessageKind.Request,
    codec: framework.ZLinkStreamCodec.Json,
    flags: framework.ZLinkStreamHeaderFlags.None,
    requestSeq: 7n,
    name: 'ActorReplyCodecContract',
    metadata: new Map()
  });
  // A Response is checked against the request packet's reply contract, never its payload contract.
  assert.throws(() => encodeActorReply(request, framework.ZLinkStreamMessageKind.Response,
    { value: 2147483648 }, undefined, false), /int32/);
  const [response] = encodeActorReply(request, framework.ZLinkStreamMessageKind.Response,
    { value: 7 }, undefined, false);
  assert.deepEqual(JSON.parse(Buffer.from(framework.decodeStreamFrame(response).payload).toString()),
    { value: 7 });
  const serializers = new Map([['application/x-msgpack', {
    canSerialize: () => true,
    serialize() { throw new Error('Actor error must use the default JSON codec'); }
  }]]);
  const [error] = encodeActorReply(request, framework.ZLinkStreamMessageKind.Error,
    { value: 2147483648 }, serializers, false);
  const frame = framework.decodeStreamFrame(error);
  assert.equal(framework.decodeStreamHeader(frame.header).codec, framework.ZLinkStreamCodec.Json);
  assert.deepEqual(JSON.parse(Buffer.from(frame.payload).toString()), { value: 2147483648 });
  const { decodeActorCompletion } = require('../../packages/framework/dist/runtime/actors/actor-client');
  const Reply = require('protobufjs').parse('syntax = "proto3"; message Reply { int32 value = 1; }').root.lookupType('Reply').ctor;
  const protobuf = Buffer.from([0x08, 0x07]);
  const protobufSerializers = new Map([['application/x-protobuf', {
    canSerialize: () => true,
    serialize: () => framework.ZLinkEncodedPayload.from(protobuf),
    deserialize(payload) {
      assert.deepEqual(Buffer.from(payload.view()), protobuf);
      return { value: 7 };
    }
  }]]);
  const [typedReply] = encodeActorReply(request, framework.ZLinkStreamMessageKind.Response,
    { value: 7 }, protobufSerializers, false);
  assert.equal(framework.decodeStreamHeader(framework.decodeStreamFrame(typedReply).header).codec,
    framework.ZLinkStreamCodec.Protobuf);
  assert.deepEqual(decodeActorCompletion({
    terminalResult: RequestResult.Ok,
    failureCode: 0,
    parts: [Message.from(typedReply)]
  }, protobufSerializers, 'ActorReplyCodecContract', Reply), { value: 7 });
});

const actorErrorFixture = require('../../../../runtime/conformance/actor-error-payload-v1.json');
for (const vector of actorErrorFixture.cases) {
  test(`Actor Error shared vector ${vector.id}`, async () => {
    const client = createActorClient({
      nodeProvider: () => ({ requestToActor() { return operationId; } }),
      completionTableProvider: () => completionTable(RequestResult.Ok,
        vector.parts.map(hex => Message.from(Buffer.from(hex, 'hex')))),
      locationResolver: () => createResolver()
    });
    await assert.rejects(() => client.requestToActor('actor-1', new ActorAsk('ping')).submit(),
      error => error.kind === vector.expectedKind && (!vector.valid || error.message === vector.message));
    if (vector.valid) {
      const { boundSessionErrorPayload } = require('../../packages/framework/dist/runtime/streams/bound-session-response-target');
      const { encodeActorReply } = require('../../packages/framework/dist/runtime/actors/actor-reply');
      const request = framework.encodeStreamHeader({ kind: framework.ZLinkStreamMessageKind.Request,
        codec: framework.ZLinkStreamCodec.Json, flags: framework.ZLinkStreamHeaderFlags.None,
        requestSeq: 1n, name: 'ActorAsk', metadata: new Map() });
      const parts = encodeActorReply(request, framework.ZLinkStreamMessageKind.Error,
        boundSessionErrorPayload(new framework.ZLinkFrameworkException(vector.expectedKind, vector.message)),
        undefined, false);
      assert.equal(parts.length, 1);
      const frame = framework.decodeStreamFrame(parts[0]);
      assert.equal(framework.decodeStreamHeader(frame.header).codec, framework.ZLinkStreamCodec.Json);
      assert.deepEqual(JSON.parse(Buffer.from(frame.payload).toString()), { code: vector.code, message: vector.message });
    }
  });
}

test('remote bound-session Actor errors hide application exception messages', () => {
  const { boundSessionErrorPayload } = require('../../packages/framework/dist/runtime/streams/bound-session-response-target');
  assert.deepEqual(boundSessionErrorPayload(new Error('private application detail')), {
    code: 'internal_failure',
    message: 'The request failed.'
  });
  assert.deepEqual(
    boundSessionErrorPayload(
      new framework.ZLinkFrameworkException(
        framework.ZLinkFrameworkErrorKind.Rejected,
        'application refusal'
      )
    ),
    { code: 'rejected', message: 'application refusal' }
  );
});

test('cached actor requests share each reserved management visit and idle stops after one empty visit', async (t) => {
  // Submit and completion §10.1 (PR #2889): an existing reservation survives an empty index.
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 0 });
  t.mock.method(performance, 'now', () => Date.now());
  const {
    OperationRegistry
  } = require('../../packages/framework/dist/runtime/foundation/operation-registry');
  const expire = t.mock.method(OperationRegistry.prototype, 'expire');
  const startedAt = performance.now();
  const scheduled = t.mock.method(globalThis, 'setTimeout');
  const resolver = createStoreResolver(actorSnapshot(), 10000);
  assert.equal((await resolver.resolveDirectActorRoute('actor-1')).kind, 'ready');
  const client = createActorClient({
    nodeProvider: () => ({ requestToActor() { return operationId; } }),
    completionTableProvider: () => completionTable(RequestResult.Ok, createReplyFrame('pong')),
    locationResolver: () => resolver
  });
  let timers = 0;
  let promises = 0;
  const hook = createHook({ init(_id, type) {
    if (type === 'Timeout') timers++;
    if (type === 'PROMISE') promises++;
  } });
  const race = t.mock.method(Promise, 'race');
  hook.enable();
  try {
    for (let index = 0; index < 100; index++) {
      assert.equal(await client.requestToActor('actor-1', new ActorAsk('ping')).timeout(1000).submit(), 'pong');
    }
  } finally { hook.disable(); }
  console.log(
    `cached_actor_requests=100 management_timers=${scheduled.mock.callCount()} native_timeout_resources=${timers} races=${race.mock.callCount()} promises=${promises}`
  );
  assert.ok(scheduled.mock.callCount() <= Math.floor((performance.now() - startedAt) / 256) + 1);
  assert.equal(race.mock.callCount(), 0);
  const beforeIdle = expire.mock.callCount();
  t.mock.timers.tick(256);
  assert.ok(expire.mock.callCount() - beforeIdle <= 1);
  const afterEmptyVisit = expire.mock.callCount();
  t.mock.timers.tick(10 * 256);
  assert.equal(expire.mock.callCount(), afterEmptyVisit);
});

const operationId = Object.freeze({ high: 1n, low: 2n });
function createActorClient(options) {
  // Registration always supplies this default to the client.
  return new framework.DefaultZLinkActorClient({ defaultRequestTimeoutMs: 30_000, ...options });
}

function completionTable(terminalResult, parts = []) {
  return {
    submit(operation, _signal, requestOperation, receiver) {
      return deliverFixtureCompletion((async () => {
      const actualOperationId = operation();
      assert.deepEqual(actualOperationId, operationId);
      return {
        terminalResult,
        failureCode: 0,
        operationKind: 0,
        kindData: null,
        parts
      };

      })(), requestOperation, receiver);
    }
  };
}

test('local Actor sends and requests preserve the resolved canonical authority fence', async () => {
  const route = actorLocation();
  const submitted = [];
  const node = {
    status: () => ({ routingId: route.actorRef.nodeRid }),
    sendToActor(_actor, _parts, options) {
      submitted.push(options.routeFence);
      return SubmitResult.Ok;
    },
    requestToActor(_actor, _parts, options) {
      submitted.push(options.routeFence);
      return operationId;
    }
  };
  const client = createActorClient({
    nodeProvider: () => node,
    completionTableProvider: () => completionTable(RequestResult.Ok, createReplyFrame('pong')),
    locationResolver: () => createResolver(() => route)
  });
  await client.sendToActor('actor-1', new ActorNotify('ping')).submit();
  assert.equal(await client.requestToActor('actor-1', new ActorAsk('ping')).submit(), 'pong');
  const expected = {
    actor: { actorId: route.actorRef.actorId, nodeRid: route.actorRef.nodeRid, generation: route.actorRef.objectGeneration },
    targetNodeGeneration: route.ownerNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.ownerLeaseGeneration
  };
  assert.deepEqual(submitted, [expected, expected]);
});

test('actor client submit completes without exposing an admission result', async () => {
  const sends = [];
  const node = {
    sendToActor(actor, parts) {
      sends.push({ actor, parts });
      return 0;
    }
  };
  const resolver = createResolver();
  const client = createActorClient({
    nodeProvider: () => node,
    locationResolver: () => resolver
  });

  const call = client.sendToActor(
    'actor-1',
    new ActorNotify('ping')
  );
  const submitted = await call.submit();

  assert.equal(submitted, undefined);
  assert.equal(sends.length, 1);
  assert.equal(sends[0].actor.actorId, 'actor-1');
  assert.equal(sends[0].parts.length, 2);
  await assert.rejects(() => call.submit(), (error) => {
    assert.equal(error instanceof framework.ZLinkFrameworkException, true);
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.InvalidOperation);
    return true;
  });
  assert.equal(sends.length, 1);
});

test('actor one-way NOT_ADMITTED completes with Rejected for returned and thrown binding results', async () => {
  const { ZLinkBackendResultError } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  for (const sendToActor of [
    () => SubmitResult.NotAdmitted,
    () => { throw new ZLinkBackendResultError('submit', SubmitResult.NotAdmitted, 0); }
  ]) {
    const client = createActorClient({
      nodeProvider: () => ({ sendToActor }),
      locationResolver: () => createResolver()
    });
    await assert.rejects(client.sendToActor('actor-1', new ActorNotify('ping')).submit(),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.Rejected);
  }
});

test('actor client writes the selected serializer into the packet codec header', async () => {
  const sent = [];
  const serializer = {
    serialize(value) {
      return framework.ZLinkEncodedPayload.from(Buffer.from(`packed:${value.value}`));
    },
    deserialize(payload) {
      return Buffer.from(payload.data()).toString('utf8');
    }
  };
  const messageSerializers = new framework.DefaultZLinkCodecRegistryBuilder()
    .addSerializer(
      'application/x-msgpack',
      serializer,
      (declaredType) => declaredType === ActorNotify
    )
    .registeredSerializers;
  const client = createActorClient({
    nodeProvider: () => ({
      sendToActor(_actor, parts) {
        sent.push({
          header: framework.decodeStreamHeader(parts[0]),
          payload: Buffer.from(parts[1]).toString('utf8')
        });
        return 0;
      }
    }),
    locationResolver: () => createResolver(),
    messageSerializers
  });

  await client.sendToActor('actor-1', new ActorNotify('ping')).submit();

  assert.equal(sent[0].header.codec, framework.ZLinkStreamCodec.MessagePack);
  assert.equal(sent[0].payload, 'packed:ping');
});

test('actor client rejects an incomplete authority fence before transport submission', async () => {
  let sends = 0;
  const client = createActorClient({
    nodeProvider: () => ({
      sendToActor() {
        sends += 1;
        return 0;
      }
    }),
    locationResolver: () => createResolver(({ actorId }) => ({
      ...actorLocation(actorId),
      ownerLeaseGeneration: 0n
    }))
  });

  await assert.rejects(
    () => client.sendToActor('actor-1', new ActorNotify('ping')).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(sends, 0);
});

test('actor client selects the MeshNode and completion table from the current Actor authority', async () => {
  const selected = [];
  const nodes = new Map([
    ['mesh-a', {
      requestToActor() {
        selected.push('node:mesh-a');
        return operationId;
      }
    }],
    ['mesh-b', {
      requestToActor() {
        selected.push('node:mesh-b');
        return operationId;
      }
    }]
  ]);
  const completions = new Map([
    ['mesh-a', {
      submit(operation, _signal, requestOperation, receiver) {
      return deliverFixtureCompletion((async () => {
        assert.deepEqual(operation(), operationId);
        selected.push('completion:mesh-a');
        return {
          terminalResult: RequestResult.Ok,
          failureCode: 0,
          operationKind: 0,
          kindData: null,
          parts: createReplyFrame({ mesh: 'mesh-a' })
        };

      })(), requestOperation, receiver);
    }
    }],
    ['mesh-b', {
      submit(operation, _signal, requestOperation, receiver) {
      return deliverFixtureCompletion((async () => {
        assert.deepEqual(operation(), operationId);
        selected.push('completion:mesh-b');
        return {
          terminalResult: RequestResult.Ok,
          failureCode: 0,
          operationKind: 0,
          kindData: null,
          parts: createReplyFrame({ mesh: 'mesh-b' })
        };

      })(), requestOperation, receiver);
    }
    }]
  ]);
  const client = createActorClient({
    nodeProvider: (meshName) => nodes.get(meshName),
    completionTableProvider: (meshName) => completions.get(meshName),
    locationResolver: () => createResolver(({ actorId }) =>
      actorLocation(actorId, 1n, actorId === 'actor-a' ? 'mesh-a' : 'mesh-b'))
  });

  const first = await client
    .requestToActor('actor-a', new ActorAsk('ping'))
    .submit();
  const second = await client
    .requestToActor('actor-b', new ActorAsk('ping'))
    .submit();

  assert.deepEqual(first, { mesh: 'mesh-a' });
  assert.deepEqual(second, { mesh: 'mesh-b' });
  assert.deepEqual(selected, [
    'node:mesh-a',
    'completion:mesh-a',
    'node:mesh-b',
    'completion:mesh-b'
  ]);
  assert.throws(
    () => client.requestToActor('', new ActorAsk('ping')),
    /Actor ID must contain 1\.\.255 UTF-8 bytes/
  );
  assert.throws(
    () => client.requestToActor('가'.repeat(86), new ActorAsk('ping')),
    /Actor ID must contain 1\.\.255 UTF-8 bytes/
  );
});

test('actor client request decodes the handler reply and never auto-creates a missing actor', async () => {
  const node = {
    createActor() {
      throw new Error('actor client must not auto-create actors');
    },
    requestToActor(actor, parts, options) {
      assert.equal(actor.actorId, 'actor-1');
      assert.equal(parts.length, 2);
      assert.ok(options.timeoutMs > 0 && options.timeoutMs <= 100);
      return operationId;
    }
  };
  const completions = completionTable(
    RequestResult.Ok,
    createReplyFrame({ value: 'pong' })
  );
  const resolver = createResolver();
  const client = createActorClient({
    nodeProvider: () => node,
    completionTableProvider: () => completions,
    locationResolver: () => resolver
  });

  const reply = await client.requestToActor('actor-1', new ActorAsk('ping'))
    .timeout(100)
    .submit();

  assert.deepEqual(reply, { value: 'pong' });
});

for (const jumpMs of [10_000, -10_000]) {
  test(`actor request keeps its local timeout across a ${jumpMs}ms wall-clock jump during resolution`, async (t) => {
    const wallNow = Date.now();
    let offsetMs = 0;
    t.mock.method(Date, 'now', () => wallNow + offsetMs);
    const client = createActorClient({
      nodeProvider: () => ({
        requestToActor(_actor, _parts, options) {
          assert.ok(options.timeoutMs > 0 && options.timeoutMs <= 100);
          assert.ok(Number.isSafeInteger(options.timeoutMs));
          return operationId;
        }
      }),
      completionTableProvider: () => completionTable(RequestResult.Ok, createReplyFrame('pong')),
      locationResolver: () => createResolver(() => {
        offsetMs = jumpMs;
        return actorLocation();
      })
    });

    assert.equal(await client.requestToActor('actor-1', new ActorAsk('ping')).timeout(100).submit(), 'pong');
  });
}

test('actor client request decodes a single framed handler reply through stream protocol', async () => {
  const node = {
    requestToActor() {
      return operationId;
    }
  };
  const completions = completionTable(
    RequestResult.Ok,
    createReplyFrame({ value: 'framed-pong' })
  );
  const client = createActorClient({
    nodeProvider: () => node,
    completionTableProvider: () => completions,
    locationResolver: () => createResolver()
  });

  const reply = await client.requestToActor('actor-1', new ActorAsk('ping'))
    .submit();

  assert.deepEqual(reply, { value: 'framed-pong' });
});

test('actor request uses the original packet JSON reply contract', async () => {
  class HandoffRequest {}
  framework.ZLinkPacket('HandoffRequest', {
    payload: { type: 'object', required: [], properties: {} },
    reply: {
      type: 'object',
      required: ['generation'],
      properties: { generation: { type: 'uint64' } }
    }
  })(HandoffRequest);
  const replyParts = createReplyFrame({ generation: '18446744073709551615' });
  const client = createActorClient({
    nodeProvider: () => ({ requestToActor: () => operationId }),
    completionTableProvider: () => completionTable(RequestResult.Ok, replyParts),
    locationResolver: () => createResolver()
  });
  const reply = await client.requestToActor('actor-1', new HandoffRequest()).submit();

  assert.equal(reply.generation, 18446744073709551615n);
});

test('a followed Actor reply is decoded with the reply class of the caller', async () => {
  const { ZLinkEncodedActorReply } = require('../../packages/framework/dist/runtime/messaging/encoded-actor-reply');
  const Reply = require('protobufjs').parse('syntax = "proto3"; message Reply { int32 value = 1; }').root.lookupType('Reply').ctor;
  let reply = new ZLinkEncodedActorReply(framework.ZLinkStreamCodec.Protobuf, Uint8Array.of(0x08, 0x07));
  const client = createActorClient({
    nodeProvider: () => assert.fail('A followed request is not submitted again'),
    locationResolver: () => createResolver(),
    handoffCapture: async () => reply
  });
  const typed = await client.requestToActor('actor-1', new ActorAsk('ping')).submit(Reply);
  assert.ok(typed instanceof Reply);
  assert.equal(typed.value, 7);
  await assert.rejects(client.requestToActor('actor-1', new ActorAsk('ping')).submit(),
    { kind: framework.ZLinkFrameworkErrorKind.TypeMismatch });
  reply = new ZLinkEncodedActorReply(framework.ZLinkStreamCodec.Json, Buffer.from('{"value":8}'));
  assert.deepEqual(await client.requestToActor('actor-1', new ActorAsk('ping')).submit(), { value: 8 });
});

test('actor client invalidates a stale resolved route without retrying the operation', async () => {
  const first = actorRef('actor-1', 1n);
  const sends = [];
  const node = {
    sendToActor(actor) {
      sends.push(actor);
      throw framework.createInternalFrameworkException(
        framework.ZLinkFrameworkInternalErrorKind.ActorLocationStale,
        'stale'
      );
    }
  };
  let invalidations = 0;
  const resolver = createResolver(() => actorLocation('actor-1', 1n));
  resolver.invalidateActorRouteIfMatches = () => { invalidations += 1; return true; };
  const client = createActorClient({
    nodeProvider: () => node,
    locationResolver: () => resolver
  });

  await assert.rejects(
    () => client.sendToActor('actor-1', new ActorNotify('ping')).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );

  assert.deepEqual(sends.map((actor) => actor.generation), [1n]);
  assert.equal(invalidations, 1);
});

for (const phase of ['late send failure', 'known stale authority']) {
  for (const replacement of [false, true]) {
    test(`Actor send stale failure respects its route fence/${phase}/${replacement ? 'newer route' : 'matching route'}`, async () => {
      const route = actorLocation();
      const newerRoute = { ...route, ownerNodeGeneration: 8n, authorityOwnerGeneration: 5n };
      let cachedRoute = route;
      let invalidations = 0;
      let fenceChecks = 0;
      let attempts = 0;
      let rejectSend;
      let markSubmitted;
      const submitted = new Promise(resolve => { markSubmitted = resolve; });
      const resolver = createResolver(() => route);
      resolver.invalidateActorRoute = () => { cachedRoute = undefined; invalidations++; };
      resolver.invalidateActorRouteIfMatches = fence => {
        fenceChecks++;
        assert.deepEqual(fence, {
          actorId: route.actorRef.actorId,
          objectGeneration: route.actorRef.objectGeneration,
          targetNodeRid: route.actorRef.nodeRid,
          targetNodeGeneration: route.ownerNodeGeneration,
          authorityOwnerGeneration: route.authorityOwnerGeneration,
          ownerLeaseGeneration: route.ownerLeaseGeneration
        });
        if (cachedRoute !== route) return false;
        cachedRoute = undefined;
        invalidations++;
        return true;
      };
      const client = createActorClient({
        locationResolver: () => resolver,
        nodeProvider: () => ({
          sendToActor() {
            attempts++;
            const result = new Promise((_resolve, reject) => { rejectSend = reject; });
            markSubmitted();
            return result;
          }
        }),
        staleActorRefPredicate: () => {
          if (phase !== 'known stale authority') return false;
          if (replacement) cachedRoute = newerRoute;
          return true;
        }
      });
      const outcome = assert.rejects(
        client.sendToActor('actor-1', new ActorNotify('ping')).submit(),
        error => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      );
      if (phase === 'late send failure') {
        await submitted;
        if (replacement) cachedRoute = newerRoute;
        rejectSend(framework.createInternalFrameworkException(
          framework.ZLinkFrameworkInternalErrorKind.ActorLocationStale,
          'stale send route'
        ));
      }
      await outcome;
      assert.equal(fenceChecks, 1);
      assert.equal(invalidations, replacement ? 0 : 1);
      assert.equal(cachedRoute, replacement ? newerRoute : undefined);
      assert.equal(attempts, phase === 'late send failure' ? 1 : 0);
    });
  }
}

test('actor client submit maps native terminal outcomes to operation-specific errors', async () => {
  const results = [
    [SubmitResult.NotConnected, framework.ZLinkFrameworkErrorKind.Unavailable],
    [SubmitResult.NotFound, framework.ZLinkFrameworkErrorKind.NotFound],
    [SubmitResult.Terminated, framework.ZLinkFrameworkErrorKind.ShuttingDown],
    [SubmitResult.Backpressured, framework.ZLinkFrameworkErrorKind.Unavailable],
    [SubmitResult.NotAdmitted, framework.ZLinkFrameworkErrorKind.Rejected]
  ];
  const accepted = createActorClient({
    nodeProvider: () => ({ sendToActor: () => 0 }),
    completionTableProvider: () => undefined,
    locationResolver: () => createResolver()
  });
  assert.equal(
    await accepted.sendToActor('actor-1', new ActorNotify('ping')).submit(),
    undefined
  );

  for (const [nativeResult, expectedKind] of results) {
    const client = createActorClient({
      nodeProvider: () => ({
        sendToActor() {
          return nativeResult;
        }
      }),
      completionTableProvider: () => undefined,
      locationResolver: () => createResolver()
    });
    await assert.rejects(
      () => client.sendToActor('actor-1', new ActorNotify('ping')).submit(),
      (error) => error.kind === expectedKind
    );
  }

  const invalid = createActorClient({
    nodeProvider: () => ({
      sendToActor() {
        return 6;
      }
    }),
    completionTableProvider: () => undefined,
    locationResolver: () => createResolver()
  });
  await assert.rejects(
    () => invalid.sendToActor('actor-1', new ActorNotify('ping')).submit(),
    /submit result 6/
  );
});

test('Actor send exposes no cancellation and keeps stale authority validation', async () => {
  const controller = new AbortController();
  controller.abort();
  let attempts = 0;
  const client = createActorClient({
    nodeProvider: () => ({
      sendToActor() {
        attempts += 1;
        return 0;
      }
    }),
    completionTableProvider: () => undefined,
    locationResolver: () => createResolver(),
    staleActorRefPredicate: () => true
  });

  await assert.rejects(
    () => client.sendToActor('actor-1', new ActorNotify('ping')).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(attempts, 0);
});

test('actor client maps stale and disconnected route failures', async () => {
  const noNode = createActorClient({
    nodeProvider: () => undefined,
    completionTableProvider: () => undefined,
    locationResolver: () => createResolver()
  });
  await assert.rejects(
    () => noNode.requestToActor('missing', new ActorAsk('ping')).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );

  const staleNode = {
    requestToActor() {
      return operationId;
    }
  };
  const stale = createActorClient({
    nodeProvider: () => staleNode,
    completionTableProvider: () => completionTable(RequestResult.Conflict),
    locationResolver: () => createResolver(({ actorId }) => actorLocation(actorId, 1n))
  });
  await assert.rejects(
    () => stale.requestToActor('actor-1', new ActorAsk('ping')).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
  );

  const disconnectedNode = {
    requestToActor() {
      return operationId;
    }
  };
  const disconnected = createActorClient({
    nodeProvider: () => disconnectedNode,
    completionTableProvider: () => completionTable(RequestResult.NotConnected),
    locationResolver: () => createResolver()
  });
  await assert.rejects(
    () => disconnected.requestToActor('actor-1', new ActorAsk('ping')).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      && !('isRetriable' in error)
  );
});

test('actor client preserves ActorRouteNotFound for a missing actor route', async () => {
  const missingNode = {
    requestToActor() {
      return operationId;
    }
  };
  const client = createActorClient({
    nodeProvider: () => missingNode,
    completionTableProvider: () => completionTable(RequestResult.NotFound),
    locationResolver: () => createResolver(({ actorId }) => actorLocation(actorId))
  });

  await assert.rejects(
    () => client.requestToActor('missing-actor', new ActorAsk('ping')).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
  );
});

test('public Find reads the current authority and leaves the request route cache untouched', async () => {
  const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
  let authority = actorSnapshot('node-a', 'v1');
  const resolver = createStoreResolver(() => authority, 10000);

  assert.equal(String((await resolver.resolveActorRef('actor-1')).nodeRid), 'node-a');
  assert.deepEqual(resolver[inspectRuntime]().directActorRouteKeys, [], 'Find must not store a route');

  authority = actorSnapshot('node-b', 'v2');
  assert.equal(String((await resolver.resolveDirectActorRoute('actor-1')).route.actorRef.nodeRid), 'node-b',
    'a request after the owner change must resolve the new owner');

  authority = actorSnapshot('node-c', 'v3');
  assert.equal(String((await resolver.resolveActorRef('actor-1')).nodeRid), 'node-c',
    'Find must read the Store, not the cached request route');
});

test('direct actor resolver maps an active authority with an expired owner lease to Unavailable', async () => {
  const resolver = createStoreResolver(actorSnapshot('node-a', 'v1', { authorityGeneration: 7n }), 0);

  const previousDebug = process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;

  const observations = [];
  process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = '1';
  const stopObserving = observeDiagnosticSubmissions(record => observations.push(debugArguments(record)));
  let resolution;
  try {
    resolution = await resolver.resolveDirectActorRoute('actor-1');
  } finally {
    stopObserving();
    if (previousDebug === undefined) {
      delete process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
    } else {
      process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = previousDebug;
    }
  }
  assert.deepEqual(resolution, {
    kind: 'owner_unavailable',
    authorityGeneration: 7n,
    remainingLeaseMs: 0
  });
  assert.deepEqual(observations, [[
    '[zlink.runtime.relocation]',
    'actor_route.owner_lease_observed',
    {
      actorId: 'actor-1',
      authorityGeneration: 7n,
      remainingLeaseMs: 0,
      decision: 'owner_unavailable'
    }
  ]]);

  const client = createActorClient({
    nodeProvider: () => ({ sendToActor() { throw new Error('must not submit'); } }),
    locationResolver: () => resolver
  });
  await assert.rejects(
    () => client.sendToActor('actor-1', new ActorNotify('ping')).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable
      && framework.internalFrameworkErrorKind(error)
        === framework.ZLinkFrameworkInternalErrorKind.ActorRouteUnavailable
  );
});

test('direct actor resolver maps a missing authority snapshot to NotFound', async () => {
  const resolver = createStoreResolver({ kind: 'missing' }, 0);

  assert.deepEqual(await resolver.resolveDirectActorRoute('missing-actor'), {
    kind: 'missing'
  });

  const client = createActorClient({
    nodeProvider: () => ({ sendToActor() { throw new Error('must not submit'); } }),
    locationResolver: () => resolver
  });
  await assert.rejects(
    () => client.sendToActor('missing-actor', new ActorNotify('ping')).submit(),
    (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
      && framework.internalFrameworkErrorKind(error)
        === framework.ZLinkFrameworkInternalErrorKind.ActorRouteNotFound
  );
});

test('actor client deadline ends its pending request while a Message Follow relay remains live', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 0 });
  t.after(() => t.mock.timers.runAll());
  t.mock.method(performance, 'now', () => Date.now());
  const route = actorLocation();
  let completeRelay;
  let entered;
  const admitted = new Promise(resolve => { entered = resolve; });
  const coordinator = new framework.ZLinkActorHandoffCoordinator({
    async relayMessageFollow(_actor, _fence, _parts, wire) {
      assert.equal(wire.kind, 'actorRequest');
      const reply = new Promise(resolve => { completeRelay = resolve; });
      entered();
      return reply;
    },
    requestSource: () => ({
      meshName: route.meshName, objectGeneration: route.actorRef.objectGeneration,
      ownerId: route.ownerId, ownerLeaseGeneration: route.ownerLeaseGeneration,
      nodeRid: route.ownerNodeRid, nodeGeneration: route.ownerNodeGeneration,
      authorityOwnerGeneration: route.authorityOwnerGeneration
    }),
    validateReplySource: () => true
  });
  coordinator.begin('actor-1', route.actorRef.objectGeneration);
  coordinator.snapshot('actor-1');
  const target = {
    routerChannelId: route.meshName, targetNodeRid: 'target-node', spotId: 'target-spot',
    spotKind: route.spotKind, targetNodeGeneration: 1n,
    authorityOwnerGeneration: route.authorityOwnerGeneration + 1n,
    targetOwnerId: 'target-owner', ownerLeaseGeneration: 1n
  };
  const { ownerFence } = require('../../packages/framework/dist/runtime/actors/actor-message-follow-context');
  coordinator.complete('actor-1', target, { ...route.actorRef, nodeRid: target.targetNodeRid }, [],
    ownerFence({ ownerId: target.targetOwnerId, ownerLeaseGeneration: target.ownerLeaseGeneration,
      nodeRid: target.targetNodeRid, nodeGeneration: target.targetNodeGeneration,
      authorityOwnerGeneration: target.authorityOwnerGeneration }));
  let relayTerminal;
  let relayObserved;
  const client = createActorClient({
    locationResolver: () => createResolver(() => route),
    handoffCapture(_mesh, actorId, parts, request, actor, deadline, onAdmitted) {
      const relay = coordinator.capture('remote', actorId, parts, request, undefined, actor,
        deadline, undefined, undefined, onAdmitted);
      relayObserved = relay.then(value => { relayTerminal = { value }; },
        error => { relayTerminal = { error }; });
      return relay;
    }
  });
  const clientTimeoutMs = 20;
  let terminal;
  const pending = client.requestToActor('actor-1', new ActorAsk('ping')).timeout(clientTimeoutMs).submit();
  const observed = pending.then(value => { terminal = { value }; }, error => { terminal = { error }; });
  try {
    await admitted;
    t.mock.timers.tick(clientTimeoutMs - 1);
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(terminal, undefined);
    t.mock.timers.tick(1);
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(terminal?.error?.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(relayTerminal, undefined, 'the client timeout does not expire the relay hop');
    completeRelay('late');
    await relayObserved;
    assert.deepEqual(relayTerminal, { value: 'late' });
    assert.equal(terminal.error.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
  } finally {
    completeRelay?.('late');
    await relayObserved;
    await observed;
  }
});

test('actor request deadline ends the caller wait before a slow route returns', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  t.after(() => t.mock.timers.runAll());
  t.mock.method(performance, 'now', () => Date.now());
  let resolveRoute;
  const route = new Promise(resolve => { resolveRoute = resolve; });
  let submits = 0;
  const client = createActorClient({
    nodeProvider: () => ({ requestToActor() { submits++; return operationId; } }),
    completionTableProvider: () => completionTable(RequestResult.Ok, createReplyFrame('pong')),
    locationResolver: () => createResolver(() => route)
  });
  let terminal;
  const request = client.requestToActor('actor-1', new ActorAsk('ping')).timeout(20).submit();
  const observed = request.then(
    value => { terminal = value; },
    error => { terminal = error; }
  );
  try {
    t.mock.timers.tick(20);
    await new Promise(setImmediate);
    assert.equal(terminal?.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
    assert.equal(submits, 0);
    resolveRoute(actorLocation());
    await observed;
    await new Promise(setImmediate);
    assert.equal(submits, 0, 'late route completion cannot submit a timed-out request');
  } finally {
    resolveRoute(actorLocation());
    await observed;
  }
});

test('expired actor resolution observes a late Store rejection without submission', async t => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  let rejectStore;
  const blocked = new Promise((_resolve, reject) => { rejectStore = reject; });
  const resolver = new framework.ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: { readAuthority() { now = 100; return blocked; } },
      locationStore: {}, peerStore: {}, spotStore: {}, actorStore: {}, routeStore: {}
    }, leaseTracker: {}
  });
  let submits = 0;
  const client = createActorClient({
    nodeProvider: () => ({ requestToActor() { submits++; return operationId; } }),
    completionTableProvider: () => undefined, locationResolver: () => resolver
  });
  await assert.rejects(
    client.requestToActor('actor-1', new ActorAsk('ping')).timeout(20).submit(),
    error => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
  );
  rejectStore(new Error('late Store failure'));
  await new Promise(setImmediate);
  assert.equal(submits, 0);
});

test('Store abort during actor resolution observes its rejected result', async () => {
  const controller = new AbortController();
  const resolver = new framework.ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: { readAuthority() {
        controller.abort();
        return Promise.reject(new Error('Store cancelled'));
      } },
      locationStore: {}, peerStore: {}, spotStore: {}, actorStore: {}, routeStore: {}
    }, leaseTracker: {}
  });
  const client = createActorClient({
    nodeProvider: () => ({ requestToActor() { assert.fail('aborted Store cannot submit'); } }),
    completionTableProvider: () => undefined, locationResolver: () => resolver
  });
  await assert.rejects(
    client.requestToActor('actor-1', new ActorAsk('ping')).timeout(20).submit(controller.signal),
    (error) => error === controller.signal.reason
  );
  await new Promise(setImmediate);
  assert.equal(require('node:events').getEventListeners(controller.signal, 'abort').length, 0);
});

test('actor handoff expiry uses the request DeadlineExceeded terminal kind', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  t.after(() => t.mock.timers.runAll());
  t.mock.method(performance, 'now', () => Date.now());
  let reply;
  const captured = new Promise(resolve => { reply = resolve; });
  const client = createActorClient({
    nodeProvider: () => ({ requestToActor() { assert.fail('captured handoff must not submit'); } }),
    completionTableProvider: () => undefined,
    locationResolver: () => createResolver(),
    handoffCapture: () => captured
  });
  const request = client.requestToActor('actor-1', new ActorAsk('ping')).timeout(20).submit();
  const terminal = assert.rejects(request, error => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
  try {
    await new Promise(setImmediate);
    t.mock.timers.tick(20);
    await terminal;
  } finally {
    reply('late');
  }
});

for (const stage of ['route', 'handoff', 'native']) {
  test(`actor request cancellation ends the ${stage} wait and removes its listener`, async (t) => {
    t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
    t.after(() => t.mock.timers.runAll());
    t.mock.method(performance, 'now', () => Date.now());
    const { getEventListeners } = require('node:events');
    const controller = new AbortController();
    let release;
    const blocked = new Promise(resolve => { release = resolve; });
    let started;
    const entered = new Promise(resolve => { started = resolve; });
    let submits = 0;
    let routeSignal;
    let nativeSignal;
    const nativeTable = new (require('../../packages/framework/dist/runtime/backend').ZLinkMeshCompletionTable)();
    const nativeSubmit = nativeTable.submit.bind(nativeTable);
    nativeTable.submit = (operation, signal, ...forward) => {
      nativeSignal = signal;
      const result = nativeSubmit(operation, signal, ...forward);
      started();
      return result;
    };
    const client = createActorClient({
      nodeProvider: () => ({ requestToActor() { submits++; return operationId; } }),
      completionTableProvider: () => nativeTable,
      locationResolver: () => createResolver((_actor, signal) => {
        routeSignal = signal;
        if (stage === 'route') { started(); return blocked; }
        return actorLocation();
      }),
      handoffCapture: stage === 'handoff' ? () => { started(); return blocked; } : undefined
    });
    const scheduled = t.mock.method(globalThis, 'setTimeout');
    const cleared = t.mock.method(globalThis, 'clearTimeout');
    const {
      OperationRegistry
    } = require('../../packages/framework/dist/runtime/foundation/operation-registry');
    const owners = new Set();
    const register = OperationRegistry.prototype.register;
    t.mock.method(OperationRegistry.prototype, 'register', function (...args) {
      owners.add(this);
      return register.apply(this, args);
    });
    const request = client.requestToActor('actor-1', new ActorAsk('ping')).timeout(20).submit(controller.signal);
    const terminal = assert.rejects(request, (error) => error === controller.signal.reason);
    await entered;
    controller.abort();
    await terminal;
    assert.equal(routeSignal, controller.signal);
    if (stage === 'native') assert.equal(nativeSignal, controller.signal);
    assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
    for (const registry of owners) assert.equal(registry.entries.size, 0);
    // Submit and completion §10.1 (PR #2889) preserves an already reserved empty visit.
    const reservedAtIdle = scheduled.mock.callCount();
    assert.equal(
      cleared.mock.calls.filter((call) => call.arguments[0] === scheduled.mock.calls[0]?.result)
        .length,
      0
    );
    t.mock.timers.tick(256);
    assert.equal(scheduled.mock.callCount(), reservedAtIdle);
    t.mock.timers.tick(2560);
    assert.equal(scheduled.mock.callCount(), reservedAtIdle);
    if (stage === 'route') {
      release(actorLocation());
      await new Promise(setImmediate);
      assert.equal(submits, 0);
    } else if (stage === 'native') {
      nativeTable.complete({ operationId, terminalResult: require('../../packages/framework/dist/runtime/backend/runtime-values').RequestResult.TimedOut, failureCode: 0, parts: [] });
      assert.equal(nativeTable.pendingCount, 0);
    } else release('late');
    t.mock.timers.tick(20);
    await new Promise(setImmediate);
  });
}

test('actor request without a deadline remains cancellable during handoff', async () => {
  const controller = new AbortController();
  let release;
  const blocked = new Promise(resolve => { release = resolve; });
  let started;
  const entered = new Promise(resolve => { started = resolve; });
  const client = createActorClient({
    nodeProvider: () => undefined, completionTableProvider: () => undefined,
    locationResolver: () => createResolver(),
    handoffCapture: () => { started(); return blocked; }
  });
  const terminal = assert.rejects(
    client.requestToActor('actor-1', new ActorAsk('ping')).submit(controller.signal),
    (error) => error === controller.signal.reason
  );
  await entered;
  controller.abort();
  await terminal;
  release('late');
});

test('actor route failure and success release their shared deadline registry entries', async (t) => {
  const {
    OperationRegistry
  } = require('../../packages/framework/dist/runtime/foundation/operation-registry');
  const register = OperationRegistry.prototype.register;
  const owners = new Set();
  t.mock.method(OperationRegistry.prototype, 'register', function (...args) {
    owners.add(this);
    return register.apply(this, args);
  });
  const cause = new Error('route failed');
  const failed = createActorClient({
    nodeProvider: () => undefined, completionTableProvider: () => undefined,
    locationResolver: () => createResolver(() => { throw cause; })
  });
  await assert.rejects(failed.requestToActor('actor-1', new ActorAsk('ping')).timeout(20).submit(), error => error === cause);
  for (const registry of owners) assert.equal(registry.size, 0);
  const ready = createActorClient({
    nodeProvider: () => ({ requestToActor() { return operationId; } }),
    completionTableProvider: () => completionTable(RequestResult.Ok, createReplyFrame('pong')),
    locationResolver: () => createResolver()
  });
  assert.equal(await ready.requestToActor('actor-1', new ActorAsk('ping')).timeout(20).submit(), 'pong');
  assert.ok(owners.size > 0);
  for (const registry of owners) assert.equal(registry.entries.size, 0);
});

test('actor native deadline preserves one terminal and releases the lower completion listener', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  t.after(() => t.mock.timers.runAll());
  t.mock.method(performance, 'now', () => Date.now());
  const { getEventListeners } = require('node:events');
  const backend = require('../../packages/framework/dist/runtime/backend');
  const values = require('../../packages/framework/dist/runtime/backend/runtime-values');
  const controller = new AbortController();
  const table = new backend.ZLinkMeshCompletionTable();
  let entered;
  const started = new Promise(resolve => { entered = resolve; });
  const submit = table.submit.bind(table);
  table.submit = (operation, signal, ...forward) => {
    const result = submit(operation, signal, ...forward);
    entered();
    return result;
  };
  const client = createActorClient({
    nodeProvider: () => ({ requestToActor() { return operationId; } }),
    completionTableProvider: () => table,
    locationResolver: () => createResolver()
  });
  const terminal = assert.rejects(client.requestToActor('actor-1', new ActorAsk('ping')).timeout(20).submit(controller.signal),
    error => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
  await started;
  t.mock.timers.tick(20);
  table.complete({ operationId, terminalResult: values.RequestResult.TimedOut, failureCode: 0, parts: [] });
  await terminal;
  await new Promise(setImmediate);
  assert.equal(table.pendingCount, 0);
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
  table.complete({ operationId, terminalResult: values.RequestResult.Ok, failureCode: 0, parts: [] });
  assert.equal(table.pendingCount, 0);
  table.dispose();
});

for (const [phase, expectedKind] of [
  ['submit', framework.ZLinkFrameworkErrorKind.Unavailable],
  ['completion', framework.ZLinkFrameworkErrorKind.Unavailable]
]) {
  test(`Actor capacity ${phase} preserves its public error kind`, async () => {
    const { SubmitResult } = require('@zlink-systems/zlink');
    const {
      ZLinkBackendResultError
    } = require('../../packages/framework/dist/runtime/backend/runtime-values');
    const client = createActorClient({
      nodeProvider: () => ({
        sendToActor() {
          throw new ZLinkBackendResultError('submit', SubmitResult.Backpressured, undefined, {
            phase
          });
        }
      }),
      completionTableProvider: () => undefined,
      locationResolver: () => createResolver()
    });
    await assert.rejects(
      () => client.sendToActor('actor-1', new ActorNotify('ping')).submit(),
      (error) => error.kind === expectedKind
    );
  });
}

test('Actor route infrastructure admission cannot complete the user request admission', async () => {
  const {
    submitBindingRequest,
    bindingRequestReply
  } = require('../../packages/framework/dist/runtime/backend/node/node-backend-adapter-support');
  let releaseRoute;
  let admitUser;
  let replyUser;
  const routeGate = new Promise(resolve => { releaseRoute = resolve; });
  const userAdmission = new Promise(resolve => { admitUser = resolve; });
  const userReply = new Promise(resolve => { replyUser = resolve; });
  const bindingOperation = submission => ({
    message() { return this; },
    submit() { return submission; }
  });
  let userBinding;
  const unusedStore = {};
  const resolver = new framework.ZLinkStoreLocationResolvers({
    stores: {
      authorityStore: {
        async readAuthority() {
          // The real common binding consumer runs inside the stock route resolver's
          // authority-store lookup. It does not submit the user's Actor packet.
          const { RequestRuntime } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
          const infrastructure = new RequestRuntime();
          const entry = infrastructure.begin(undefined);
          try {
            await infrastructure.run(entry, receiver => bindingRequestReply(
              {
                result: SubmitResult.Ok,
                admitted: Promise.resolve(),
                reply: Promise.resolve([])
              }, receiver, entry
            ), identityRequestReply, identityRequestReply);
          } finally { infrastructure.close(); }
          await routeGate;
          return actorSnapshot();
        }
      },
      locationStore: unusedStore,
      peerStore: unusedStore,
      spotStore: unusedStore,
      actorStore: unusedStore,
      routeStore: unusedStore
    },
    leaseTracker: { async ownerTokenLeaseDeadlineMs() { return performance.now() + 10000; } }
  });
  const client = createActorClient({
    locationResolver: () => resolver,
    nodeProvider: () => ({
      requestToActor(_actor, _parts, options) {
        userBinding = new Promise((resolve, reject) => {
          submitBindingRequest(
            bindingOperation({
              result: SubmitResult.Backpressured,
              admitted: userAdmission,
              reply: userReply
            }),
            [],
            undefined,
            undefined,
            options.onAdmitted,
            options.requestOperation,
            {
              operationCompleted: (_id, parts) => resolve(parts),
              operationFailed: (_id, error) => reject(error)
            }
          );
        });
        return operationId;
      }
    }),
    completionTableProvider: () => ({ submit(start, _signal, requestOperation, receiver) {
      return deliverFixtureCompletion((async () => {
      start();
      return { terminalResult: RequestResult.Ok, failureCode: 0, parts: await userBinding };

      })(), requestOperation, receiver);
    } })
  });
  const pending = client.requestToActor('actor-1', new ActorAsk('ping')).submit();
  let admitted = false;
  let replied = false;
  void pending.admitted.then(() => { admitted = true; });
  void pending.then(() => { replied = true; });
  try {
    await new Promise(setImmediate);
    assert.equal(userBinding, undefined);
    assert.equal(admitted, false, 'infrastructure admission must not complete the user stage');
    releaseRoute();
    await new Promise(setImmediate);
    assert.ok(userBinding);
    assert.equal(admitted, false);
    admitUser();
    await new Promise(setImmediate);
    assert.equal(admitted, true);
    assert.equal(replied, false);
  } finally {
    releaseRoute();
    admitUser();
    replyUser(createReplyFrame('pong'));
    assert.equal(await pending, 'pong');
  }
});


test('Actor direct physical receiver uses real backend and original terminal', async () => {
  const { RequestRuntime } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
  const { ZLinkMeshCompletionTable } = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
  const { ZLinkNodeRawMeshBackend } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
  const { ServiceMailbox } = require('../../packages/framework/dist/runtime/foundation/service-mailbox');
  const runtime = new RequestRuntime();
  const table = new ZLinkMeshCompletionTable();
  const frame = createReplyFrame({ value: 'framed-pong' });
  const bytes = Buffer.from(frame[0].data());
  frame[0].close();
  let submits = 0;
  const raw = { mailbox: new ServiceMailbox(), close() { this.mailbox.close(); } };
  const stateful = {
    requestToActor(
      _actor,
      _payload,
      _timeout,
      _source,
      _session,
      _submitted,
      admitted,
      _fence,
      operation,
      receiver
    ) {
      submits++;
      admitted?.();
      queueMicrotask(() => {
        const reply = { terminalResult: RequestResult.Ok, failureCode: 0,
          payload: { contentType: 'application/octet-stream', payload: bytes } };
        if (receiver) receiver.operationCompleted(operation.id, reply, undefined);
        else operation.reply(reply);
      });
      return operation;
    }
  };
  const backend = new ZLinkNodeRawMeshBackend('play-mesh', 'node-a', {}, undefined, undefined, undefined, undefined, { raw, stateful });
  backend.setCompletionHandler((terminal, materialize) => table.complete(terminal, materialize));
  const client = createActorClient({ requests: runtime, nodeProvider: () => backend,
    completionTableProvider: () => table, locationResolver: () => createResolver() });
  try {
    const reply = await client.requestToActor('actor-1', new ActorAsk('ping')).timeout(1000).submit();
    assert.deepEqual(reply, { value: 'framed-pong' });
    assert.equal(submits, 1);
    assert.equal(runtime.registry.size, 0);
    assert.equal(table.pendingCount, 0);
  } finally { runtime.close(); table.dispose(); raw.close(); }
});

test('Actor direct physical receiver decodes late reply after original cancellation', async () => {
  const { RequestRuntime } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
  const { ZLinkMeshCompletionTable } = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
  const { ZLinkNodeRawMeshBackend } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
  const { ServiceMailbox } = require('../../packages/framework/dist/runtime/foundation/service-mailbox');
  const runtime = new RequestRuntime();
  const table = new ZLinkMeshCompletionTable();
  const frame = [Message.from(Buffer.from(framework.encodeStreamFrame({ kind: framework.ZLinkStreamMessageKind.Response, codec: framework.ZLinkStreamCodec.Json, flags: framework.ZLinkStreamHeaderFlags.None, name: '', metadata: new Map() }, Buffer.from('1'))))];
  const bytes = Buffer.from(frame[0].data());
  frame[0].close();
  let submits = 0; let deserializeCalls = 0; let deliver; const controller = new AbortController();
  const raw = { mailbox: new ServiceMailbox(), close() { this.mailbox.close(); } };
  const stateful = {
    requestToActor(
      _actor,
      _payload,
      _timeout,
      _source,
      _session,
      _submitted,
      admitted,
      _fence,
      operation,
      receiver
    ) {
      submits++;
      admitted?.();
      deliver = () => {
        const reply = { terminalResult: RequestResult.Ok, failureCode: 0,
          payload: { contentType: 'application/octet-stream', payload: bytes } };
        if (receiver) receiver.operationCompleted(operation.id, reply, undefined);
        else operation.reply(reply);
      };
      return operation;
    }
  };
  const backend = new ZLinkNodeRawMeshBackend('play-mesh', 'node-a', {}, undefined, undefined, undefined, undefined, { raw, stateful });
  backend.setCompletionHandler((terminal, materialize) => table.complete(terminal, materialize));
  const client = createActorClient({ requests: runtime, messageSerializers: new Map([['application/json', { serialize(value) { return framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify(value))); }, deserialize() { deserializeCalls++; return { value: 'framed-pong' }; } }]]), nodeProvider: () => backend,
    completionTableProvider: () => table, locationResolver: () => createResolver() });
  try {
    const reply = client.requestToActor('actor-1', new ActorAsk('ping')).timeout(1000).submit(controller.signal);
    await new Promise(setImmediate);
    const reason = new Error('original cancellation');
    controller.abort(reason);
    await assert.rejects(Promise.resolve(reply), error => error === reason);
    deliver();
    await new Promise(setImmediate);
    assert.equal(deserializeCalls, 1, 'late physical Actor codec still runs');
    assert.equal(submits, 1);
    assert.equal(runtime.registry.size, 0);
    assert.equal(table.pendingCount, 0);
  } finally { runtime.close(); table.dispose(); raw.close(); }
});

for (const scenario of ['late matching fence', 'late newer route fence', 'ordinary stale failure']) {
  test(`Actor stale failure invalidates only its request route fence/${scenario}`, async (t) => {
    const { RequestRuntime } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
    const runtime = new RequestRuntime();
    const originalRoute = actorLocation();
    const newerRoute = {
      ...originalRoute,
      actorRef: { ...originalRoute.actorRef, nodeRid: 'node-b' },
      ownerNodeRid: 'node-b',
      ownerNodeGeneration: 8n,
      authorityOwnerGeneration: 5n,
      ownerLeaseGeneration: 4n
    };
    let cachedRoute = originalRoute;
    let invalidations = 0;
    let fenceChecks = 0;
    let complete;
    let payloadCloses = 0;
    const payload = Message.from(Buffer.from('late-stale-payload'));
    const closePayload = payload.close.bind(payload);
    t.mock.method(payload, 'close', () => { payloadCloses++; closePayload(); });
    const resolver = {
      async resolveDirectActorRoute() { return { kind: 'ready', route: originalRoute }; },
      invalidateActorRoute() { cachedRoute = undefined; invalidations++; },
      invalidateActorRouteIfMatches(fence) {
        fenceChecks++;
        const route = cachedRoute;
        if (route === undefined ||
            route.actorRef.actorId !== fence.actorId ||
            route.actorRef.objectGeneration !== fence.objectGeneration ||
            route.actorRef.nodeRid !== fence.targetNodeRid ||
            route.ownerNodeGeneration !== fence.targetNodeGeneration ||
            route.authorityOwnerGeneration !== fence.authorityOwnerGeneration ||
            route.ownerLeaseGeneration !== fence.ownerLeaseGeneration) return false;
        cachedRoute = undefined;
        invalidations++;
        return true;
      }
    };
    const client = createActorClient({
      requests: runtime,
      nodeProvider: () => ({ status: () => ({ routingId: 'node-a' }), requestToActor() { return operationId; } }),
      completionTableProvider: () => ({
        submit(start, _signal, requestOperation, receiver) {
          start();
          complete = () => receiver.operationCompleted(requestOperation.id, {
            terminalResult: RequestResult.Conflict,
            failureCode: 0,
            operationKind: 0,
            kindData: null,
            parts: [payload]
          }, undefined);
        }
      }),
      locationResolver: () => resolver
    });
    const reply = client.requestToActor('actor-1', new ActorAsk('ping')).timeout(1000).submit();
    const timeoutOutcome = scenario === 'ordinary stale failure'
      ? undefined
      : assert.rejects(reply, error => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
    const staleOutcome = scenario === 'ordinary stale failure'
      ? assert.rejects(reply, error => error.kind === framework.ZLinkFrameworkErrorKind.Unavailable)
      : undefined;
    await new Promise(setImmediate);
    if (scenario !== 'ordinary stale failure') {
      runtime.registry.expire(Infinity, Infinity);
      await timeoutOutcome;
    }
    if (scenario === 'late newer route fence') cachedRoute = newerRoute;
    complete();
    await new Promise(setImmediate);
    if (scenario === 'ordinary stale failure') await staleOutcome;
    else await timeoutOutcome;
    assert.equal(fenceChecks, 1);
    assert.equal(invalidations, scenario === 'late newer route fence' ? 0 : 1);
    assert.equal(cachedRoute, scenario === 'late newer route fence' ? newerRoute : undefined);
    assert.equal(payloadCloses, 1);
    runtime.close();
  });
}

function deliverFixtureCompletion(work, operation, receiver) {
  if (receiver === undefined) return work;
  void work.then(
    value => receiver.operationCompleted(operation.id, value, undefined),
    error => receiver.operationFailed(operation.id, error, undefined)
  );
}

for (const terminal of ['cancel', 'deadline', 'shutdown']) {
  for (const codec of ['valid', 'throwing', 'malformed']) {
test(`Actor real direct late physical/${terminal}/${codec}`, async (t) => {
  const { RequestRuntime } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
  const { ZLinkMeshCompletionTable } = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
  const { ZLinkNodeRawMeshBackend } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
  const { ServiceMailbox } = require('../../packages/framework/dist/runtime/foundation/service-mailbox');
  const runtime = new RequestRuntime();
  const table = new ZLinkMeshCompletionTable();
  const frame = [Message.from(Buffer.from(framework.encodeStreamFrame({ kind: framework.ZLinkStreamMessageKind.Response, codec: framework.ZLinkStreamCodec.Json, flags: framework.ZLinkStreamHeaderFlags.None, name: '', metadata: new Map() }, Buffer.from('1'))))];
  const bytes = codec === 'malformed' ? Buffer.from('invalid STREAM') : Buffer.from(frame[0].data());
  frame[0].close();
  let submits = 0; let deserializeCalls = 0; let deliver; const controller = new AbortController();
  const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
  const close = ZLinkBufferMessage.prototype.close;
  let physicalCloses = 0;
  t.mock.method(ZLinkBufferMessage.prototype, 'close', function () {
    if (this.data().equals(bytes)) physicalCloses++;
    return close.call(this);
  });
  const raw = { mailbox: new ServiceMailbox(), close() { this.mailbox.close(); } };
  const stateful = {
    requestToActor(
      _actor,
      _payload,
      _timeout,
      _source,
      _session,
      _submitted,
      admitted,
      _fence,
      operation,
      receiver
    ) {
      submits++;
      admitted?.();
      deliver = () => {
        const reply = { terminalResult: RequestResult.Ok, failureCode: 0,
          payload: { contentType: 'application/octet-stream', payload: bytes } };
        if (receiver) receiver.operationCompleted(operation.id, reply, undefined);
        else operation.reply(reply);
      };
      return operation;
    }
  };
  const backend = new ZLinkNodeRawMeshBackend('play-mesh', 'node-a', {}, undefined, undefined, undefined, undefined, { raw, stateful });
  backend.setCompletionHandler((terminal, materialize) => table.complete(terminal, materialize));
  const client = createActorClient({ requests: runtime, messageSerializers: new Map([['application/json', { serialize(value) { return framework.ZLinkEncodedPayload.from(Buffer.from(JSON.stringify(value))); }, deserialize() { deserializeCalls++; if (codec === 'throwing') throw new Error('late serializer'); return { value: 'framed-pong' }; } }]]), nodeProvider: () => backend,
    completionTableProvider: () => table, locationResolver: () => createResolver() });
  try {
    const reply = client.requestToActor('actor-1', new ActorAsk('ping')).timeout(1000).submit(controller.signal);
    await new Promise(setImmediate);
    const reason = new Error('original cancellation');
    if (terminal === 'cancel') controller.abort(reason);
    else if (terminal === 'shutdown') runtime.close(reason);
    else runtime.registry.expire(Infinity, Infinity);
    let original;
    await assert.rejects(Promise.resolve(reply), error => {
      original = error;
      return terminal === 'deadline' ? error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded : error === reason;
    });
    deliver();
    await new Promise(setImmediate);
    assert.equal(deserializeCalls, codec === 'malformed' ? 0 : 1, 'late physical Actor codec still runs');
    assert.equal(physicalCloses, 1);
    await assert.rejects(Promise.resolve(reply), error => error === original);
    assert.equal(submits, 1);
    assert.equal(runtime.registry.size, 0);
    assert.equal(table.pendingCount, 0);
  } finally { runtime.close(); table.dispose(); raw.close(); }
});

  }
}


test('legacy Actor backend no-entry supplied callback receives its owned stateful terminal', async () => {
  const { RequestRuntime } = require('../../packages/framework/dist/runtime/foundation/request-runtime');
  const { ZLinkNodeRawMeshBackend } = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
  const { ServiceMailbox } = require('../../packages/framework/dist/runtime/foundation/service-mailbox');
  const runtime = new RequestRuntime();
  const raw = { mailbox: new ServiceMailbox(), close() { this.mailbox.close(); } };
  let ownEntry, callbacks = 0, observed;
  const stateful = { requestToActor(_actor, _payload, timeout, _source, _session, _admitted, _fence, existing, receiver) {
    assert.equal(existing, undefined); assert.equal(receiver, undefined);
    ownEntry = runtime.begin(timeout);
    queueMicrotask(() => ownEntry.reply({ terminalResult: RequestResult.Ok, failureCode: 0 }));
    return ownEntry;
  } };
  const backend = new ZLinkNodeRawMeshBackend('play-mesh', 'node-a', {}, undefined, undefined, undefined, undefined, { raw, stateful });
  try {
    const submission = backend.requestToActor({ nodeRid: 'node-a', actorId: 'actor-1', generation: 1n }, [Buffer.from('request')], undefined,
      (terminal, materialize) => { callbacks++; observed = { terminal, completion: materialize() }; });
    assert.equal(submission.requestOperation, ownEntry);
    assert.deepEqual(await ownEntry.promise, { terminalResult: RequestResult.Ok, failureCode: 0 });
    await new Promise(setImmediate);
    assert.equal(callbacks, 1);
    assert.equal(observed.terminal.terminalResult, RequestResult.Ok);
    assert.equal(observed.completion.terminalResult, RequestResult.Ok);
    assert.equal(runtime.registry.size, 0);
  } finally { runtime.close(); raw.close(); }
});


for (const kind of ['send', 'request']) {
  test(`Actor context fence failure closes allocated packet parts/${kind}`, async (t) => {
    const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
    const cause = new Error('context fence read failed after packet allocation');
    const route = actorLocation();
    Object.defineProperty(route, 'ownerLeaseGeneration', { get() { throw cause; } });
    const allocated = [];
    const counts = new Map();
    const fromOwned = ZLinkBufferMessage.fromOwned;
    const close = ZLinkBufferMessage.prototype.close;
    t.mock.method(ZLinkBufferMessage, 'fromOwned', function (bytes) {
      const message = fromOwned.call(this, bytes); allocated.push(message); return message;
    });
    t.mock.method(ZLinkBufferMessage.prototype, 'close', function () {
      counts.set(this, (counts.get(this) ?? 0) + 1); return close.call(this);
    });
    let submissions = 0;
    const client = createActorClient({
      nodeProvider: () => ({ requestToActor() { submissions++; }, sendToActor() { submissions++; } }),
      completionTableProvider: () => ({ submit() { submissions++; } }),
      locationResolver: () => createResolver(() => route),
      handoffCapture() { submissions++; },
      routeTransport: { requestToSpot() { submissions++; }, sendToSpot() { submissions++; } }
    });
    const work = kind === 'send' ? client.sendToActor('actor-1', new ActorNotify('ping')).submit()
      : client.requestToActor('actor-1', new ActorAsk('ping')).submit();
    await assert.rejects(Promise.resolve(work), error => error === cause);
    assert.equal(submissions, 0);
    assert.equal(allocated.length, 2);
    assert.deepEqual(allocated.map(message => counts.get(message) ?? 0), [1, 1]);
  });
}

for (const outcome of ['missing Actor', 'changed owner', 'application NotFound']) {
  for (const newer of [false, true]) {
    test(`Actor direct preserves ${outcome} and invalidates only its used route (${newer ? 'newer' : 'same'} cache)`, async () => {
      const { encodeAuthorityKey } = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
      const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
      const { internalFrameworkWireReply } = require('../../packages/framework/dist/runtime/framework-errors-internal');
      let authority = actorSnapshot();
      let reads = 0;
      const resolver = createStoreResolver(() => authority, 60_000, key => {
        reads++;
        assert.deepEqual(key, encodeAuthorityKey('actor', 'actor-1'));
      });
      let complete, started;
      const submitted = new Promise(resolve => { started = resolve; });
      let attempts = 0;
      const client = createActorClient({
        nodeProvider: () => ({ requestToActor() { attempts++; return operationId; } }),
        completionTableProvider: () => ({
          submit(start, _signal, operation, receiver) {
            start();
            complete = () => {
              const failure = outcome === 'missing Actor'
                ? framework.ZLinkFrameworkInternalErrorKind.RequestTargetNotFound
                : framework.ZLinkFrameworkInternalErrorKind.ActorLocationStale;
              const terminal = outcome === 'application NotFound'
                ? { terminalResult: RequestResult.Ok, failureCode: 0 }
                : internalFrameworkWireReply(failure);
              const parts = outcome === 'application NotFound' ? [Message.from(Buffer.from(framework.encodeStreamFrame({
                kind: framework.ZLinkStreamMessageKind.Error, codec: framework.ZLinkStreamCodec.Json,
                flags: framework.ZLinkStreamHeaderFlags.None, name: '', metadata: new Map()
              }, Buffer.from(JSON.stringify({ code: 'not_found', message: 'application result' })))))] : [];
              receiver.operationCompleted(operation.id, {
                terminalResult: terminal.terminalResult, failureCode: terminal.failureCode, parts
              }, undefined);
            };
            started();
          }
        }),
        locationResolver: () => resolver
      });
      const pending = client.requestToActor('actor-1', new ActorAsk('ping')).submit();
      const terminal = assert.rejects(pending, error => {
        if (outcome === 'application NotFound') {
          assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.NotFound);
          assert.equal(framework.internalFrameworkErrorKind(error), undefined);
          assert.equal(error.message, 'application result');
        } else {
          assert.equal(framework.internalFrameworkErrorKind(error), outcome === 'missing Actor'
            ? framework.ZLinkFrameworkInternalErrorKind.RequestTargetNotFound
            : framework.ZLinkFrameworkInternalErrorKind.ActorLocationStale);
        }
        return true;
      });
      await submitted;
      if (newer) {
        authority = actorSnapshot('node-b', 'v2', {
          nodeGeneration: 9n, ownerId: 'owner-b', leaseGeneration: 5n, authorityGeneration: 6n
        });
        resolver.observeActorAuthorityVersion('actor-1', 'v2');
        assert.equal((await resolver.resolveDirectActorRoute('actor-1')).route.actorRef.nodeRid, 'node-b');
      }
      complete();
      await terminal;
      assert.equal(reads, newer ? 2 : 1, 'a failed operation must not query or resubmit');
      assert.equal(attempts, 1);
      assert.deepEqual(resolver[inspectRuntime]().directActorRouteKeys,
        newer || outcome === 'application NotFound' ? ['actor-1'] : []);
    });
  }
}

test('Actor send target refusal invalidates its route and preserves NotFound without a second submission', async () => {
  const resolver = createResolver();
  const fences = [];
  resolver.invalidateActorRouteIfMatches = fence => { fences.push(fence); return true; };
  let submits = 0;
  const client = createActorClient({
    locationResolver: () => resolver,
    nodeProvider: () => ({ sendToActor() { submits++; return SubmitResult.NotFound; } })
  });
  await assert.rejects(client.sendToActor('actor-1', new ActorNotify('ping')).submit(), error =>
    framework.internalFrameworkErrorKind(error) === framework.ZLinkFrameworkInternalErrorKind.ActorRouteNotFound);
  assert.equal(submits, 1);
  assert.deepEqual(fences, [{ actorId: 'actor-1', objectGeneration: 1n, targetNodeRid: 'node-a',
    targetNodeGeneration: 7n, authorityOwnerGeneration: 4n, ownerLeaseGeneration: 3n }]);
});

test('Actor requests decode protobuf handler replies with submit and yield', async () => {
  const { encodeActorReply } = require('../../packages/framework/dist/runtime/actors/actor-reply');
  const { ZLinkSpotSerialTurnExecutor } = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
  const { root } = require('protobufjs').parse('syntax = "proto3"; message Reply { string value = 1; }');
  const Reply = root.lookupType('Reply').ctor;
  const request = framework.encodeStreamHeader({
    kind: framework.ZLinkStreamMessageKind.Request,
    codec: framework.ZLinkStreamCodec.Json,
    flags: framework.ZLinkStreamHeaderFlags.None,
    requestSeq: 7n,
    name: 'ActorAsk',
    metadata: new Map()
  });
  const serial = new ZLinkSpotSerialTurnExecutor(true);
  const call = () => createActorClient({
    nodeProvider: () => ({ requestToActor: () => operationId }),
    completionTableProvider: () => completionTable(
      RequestResult.Ok,
      encodeActorReply(
        request,
        framework.ZLinkStreamMessageKind.Response,
        Reply.create({ value: 'actor' }),
        framework.createFrameworkRegistration({}).messageSerializers,
        false
      ).map((bytes) => Message.from(bytes))
    ),
    locationResolver: () => createResolver()
  }).requestToActor('actor-1', new ActorAsk('ping'));
  try {
    for (const reply of [
      await call().submit(Reply),
      await serial.execute(() => call().yield(Reply))
    ]) {
      assert.ok(reply instanceof Reply);
      assert.equal(reply.value, 'actor');
    }
  } finally {
    serial.closeAdmission();
  }
});
