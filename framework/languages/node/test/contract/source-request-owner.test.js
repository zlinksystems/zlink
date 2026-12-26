'use strict';

// Cross-language source request owner contract (fixture
// framework/runtime/protocol/fixtures/source-request-owner.json): the first accepting owner reads
// OwnerId and LeaseGeneration from the admitted peer's descriptor, from the polled descriptors
// first and the Store once otherwise, and ends the request Unavailable without a live descriptor.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const { schemaPath } = require('../../scripts/wire-paths');
const { v2Code } = require('./helpers/framework-error-mapping-fixture');
const {
  ZLinkRequestSourceResolver
} = require('../../packages/framework/dist/runtime/locations/request-source-resolver');
const {
  decodeRoutingId,
  encodeRoutingIdStorageHex
} = require('../../packages/framework/dist/runtime/routing-id');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist');
const {
  internalFrameworkWireReply
} = require('../../packages/framework/dist/runtime/framework-errors-internal');

const LEASE_TTL_MS = 1000;
const schema = JSON.parse(fs.readFileSync(schemaPath('service-wire-v1.schema.json'), 'utf8'));
const fixture = JSON.parse(
  fs.readFileSync(
    path.resolve(__dirname, '../../../../runtime/protocol/fixtures/source-request-owner.json'),
    'utf8'
  )
);

for (const scenario of fixture.cases) {
  test(`SourceRequestOwner ${scenario.name}`, async () => {
    const meshName = fixture.meshName;
    const nodeRid = fixture.peer.nodeRid;
    const nodeRidStorageHex = encodeRoutingIdStorageHex(nodeRid);
    const nodeGeneration = BigInt(fixture.peer.nodeGeneration);
    const ownerId = fixture.descriptor.ownerId;
    const leaseGeneration = BigInt(fixture.descriptor.leaseGeneration);
    const descriptor = {
      meshName,
      rid: nodeRid,
      lifecycleGeneration: nodeGeneration,
      ownerId,
      leaseGeneration
    };
    const baseStoreMs = Date.parse('2026-10-19T00:00:00.000Z');
    let confirmedStoreMs = baseStoreMs;
    let storeNowMs = baseStoreMs;
    let descriptorReads = 0;
    const resolver = new ZLinkRequestSourceResolver({
      listMeshNodes: async () => {
        descriptorReads += 1;
        return scenario.stored ? [descriptor] : [];
      },
      readOwnerLease: async (id) =>
        id === ownerId
          ? {
              kind: 'found',
              token: { ownerId, leaseGeneration },
              leaseExpiresAt: new Date(baseStoreMs + LEASE_TTL_MS),
              storeNow: new Date(storeNowMs)
            }
          : { kind: 'missing' },
      hasStoreTimeReached: (storeTime) => confirmedStoreMs >= storeTime.getTime()
    });
    if (scenario.polled) {
      // The auto-connect poll observes the live descriptors.
      await resolver.observeLiveDescriptors(meshName, [descriptor]);
    }
    if (!scenario.leaseLive) {
      const expired = baseStoreMs + LEASE_TTL_MS * 2;
      confirmedStoreMs = expired;
      storeNowMs = expired;
    }

    const recorded = await resolver.accept(meshName, nodeRid, nodeGeneration, nodeRidStorageHex);

    assert.equal(descriptorReads, scenario.storeDescriptorReads);
    if (scenario.result === 'accepted') {
      const expected = { ownerId, leaseGeneration, nodeRid, nodeGeneration };
      assert.deepEqual(recorded, expected);
      // The Store answer joins the polled descriptors; the next request does not read the Store.
      assert.deepEqual(
        resolver.accept(meshName, nodeRid, nodeGeneration, nodeRidStorageHex),
        expected
      );
      assert.equal(descriptorReads, scenario.storeDescriptorReads);
    } else {
      assert.equal(recorded, undefined);
      // The accepting owner ends the request with the fixture's public result and wire code.
      assert.equal(
        ZLinkFrameworkErrorKind[fixture.unavailable.errorKind],
        ZLinkFrameworkErrorKind.Unavailable
      );
      assert.deepEqual(
        internalFrameworkWireReply(
          new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'source')
        ),
        {
          terminalResult: wireValue(fixture.unavailable.terminalResult),
          failureCode: v2Code(wireValue(fixture.unavailable.failureCode))
        }
      );
    }
  });
}

function wireValue(name) {
  const found = [];
  (function walk(node) {
    if (Array.isArray(node)) node.forEach(walk);
    else if (node !== null && typeof node === 'object') {
      if (node.name === name && typeof node.value === 'number') found.push(node.value);
      Object.values(node).forEach(walk);
    }
  })(schema);
  assert.equal(new Set(found).size, 1, `wire name ${name}`);
  return found[0];
}

for (const polled of [false, true]) {
  test(`SourceRequestOwner compares opaque RID bytes polled=${polled}`, async () => {
    const descriptor = {
      rid: decodeRoutingId('same display', 'ff00'),
      lifecycleGeneration: 5n,
      ownerId: 'owner',
      leaseGeneration: 3n
    };
    let reads = 0;
    const resolver = new ZLinkRequestSourceResolver({
      listMeshNodes: async () => {
        reads++;
        return [descriptor];
      },
      readOwnerLease: async (ownerId) => ({
        kind: 'found',
        token: { ownerId, leaseGeneration: 3n },
        leaseExpiresAt: new Date(31_000),
        storeNow: new Date(1_000)
      })
    });
    if (polled) await resolver.observeLiveDescriptors('mesh', [descriptor]);
    const source = await resolver.accept(
      'mesh',
      decodeRoutingId('other display', 'ff00'),
      5n,
      'ff00'
    );
    assert.equal(source?.ownerId, 'owner');
    assert.equal(reads, polled ? 0 : 1);
    assert.strictEqual(resolver.accept('mesh', decodeRoutingId('', 'ff00'), 5n, 'ff00'), source);
    assert.equal(reads, polled ? 0 : 1);
    assert.equal(
      await resolver.accept('mesh', decodeRoutingId('same display', 'ff01'), 5n, 'ff01'),
      undefined
    );
    assert.equal(await resolver.accept('mesh', decodeRoutingId('', 'ff00'), 6n, 'ff00'), undefined);
  });
}

test('SourceRequestOwner cache hit reuses the received RID storage key', async () => {
  const storageKey = encodeRoutingIdStorageHex('sender');
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async (ownerId) => ({
      kind: 'found',
      token: { ownerId, leaseGeneration: 3n },
      leaseExpiresAt: new Date(31_000),
      storeNow: new Date(1_000)
    })
  });
  await resolver.observeLiveDescriptors('mesh', [
    {
      rid: 'sender',
      lifecycleGeneration: 5n,
      ownerId: 'owner',
      leaseGeneration: 3n
    }
  ]);

  const originalToString = Buffer.prototype.toString;
  let hexStrings = 0;
  Buffer.prototype.toString = function (encoding, ...args) {
    if (encoding === 'hex') hexStrings += 1;
    return Reflect.apply(originalToString, this, [encoding, ...args]);
  };
  try {
    const source = resolver.accept('mesh', 'sender', 5n, storageKey);
    assert.equal(source?.ownerId, 'owner');
    assert.equal(hexStrings, 0, 'cache hits reuse the storage key from ingress');
  } finally {
    Buffer.prototype.toString = originalToString;
  }
});

test('SourceRequestOwner uses received RID bytes instead of its display string', async () => {
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      topology: { peer: () => ({ descriptor: { lifecycleGeneration: 5n } }) },
      peerLifecycleGeneration: () => 5n
    },
    'local',
    7n
  );
  runtime.setRequestSourceAcceptance((rid, generation, storageKey) => {
    assert.equal(storageKey, 'ff00');
    assert.equal(
      require('../../packages/framework/dist/runtime/routing-id').encodeRoutingIdStorageHex(rid),
      'ff00'
    );
    return { ownerId: 'owner', leaseGeneration: 3n, nodeRid: rid, nodeGeneration: generation };
  });
  const ingress = {
    sourceRoutingId: 'display',
    sourceNodeGeneration: 5n,
    sourceRoute: Buffer.from('ff00', 'hex')
  };
  assert.equal(
    await runtime.prepareDispatch({ ingress, stateful: {} }, new AbortController().signal),
    true
  );
  assert.equal(ingress.requestSource.ownerId, 'owner');
});

test('SourceRequestOwner propagates programming errors from Store reads', async () => {
  const error = new TypeError('broken descriptor reader');
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      throw error;
    },
    readOwnerLease: async () => ({ kind: 'missing' })
  });
  await assert.rejects(
    resolver.accept('mesh', 'sender', 1n, encodeRoutingIdStorageHex('sender')),
    (actual) => actual === error
  );
});

const { ServiceStatefulRuntime } = require('../../packages/framework/dist/internal');
const {
  ReceiveKind
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  encodeActorHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');

test('Spot and Actor source preparation adds no per-record dispatch closures', () => {
  const records = [];
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      mailbox: {
        tryEnqueue(record) {
          records.push(record);
          return true;
        }
      }
    },
    'local',
    7n
  );
  runtime.setRequestSourceAcceptance(() => undefined);

  for (const receiveKind of [ReceiveKind.SpotSend, ReceiveKind.ActorSend]) {
    runtime.enqueueApplicationFrame(
      {
        sourceRoutingId: 'sender',
        sourceNodeGeneration: 5n,
        wire: {},
        parts: [Buffer.from('header')],
        applicationJobOwner: { takeInitial: () => ({ close() {} }) }
      },
      'owner',
      Buffer.from('payload'),
      { receiveKind }
    );
  }

  assert.equal(records.length, 2);
  assert.equal(records[0].prepareDispatch, undefined);
  assert.equal(records[1].prepareDispatch, undefined);
  assert.strictEqual(records[0].sourcePreparationOwner, runtime);
  assert.strictEqual(records[1].sourcePreparationOwner, runtime);
  assert.strictEqual(
    records[0].sourcePreparationOwner.prepareDispatch,
    records[1].sourcePreparationOwner.prepareDispatch
  );
});

test('SourceRequestOwner reports typed Store failure and retains its cause', async () => {
  const cause = new Error('connection closed');
  const error = new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.Unavailable,
    'Store offline',
    cause
  );
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => {
      throw error;
    },
    readOwnerLease: async () => ({ kind: 'missing' })
  });
  await assert.rejects(
    resolver.accept('mesh', 'sender', 5n, encodeRoutingIdStorageHex('sender')),
    (actual) => actual === error
  );
  const events = [];
  const replies = [];
  let queued;
  let receive;
  const raw = {
    setServiceIngress(handler) {
      receive = handler;
    },
    topology: { peer: () => ({ descriptor: { lifecycleGeneration: 5n } }) },
    peerLifecycleGeneration: () => 5n,
    mailbox: {
      tryEnqueue(record) {
        queued = record;
        return true;
      }
    },
    replyService: (_record, parts) => replies.push(parts)
  };
  const runtime = new ServiceStatefulRuntime(raw, 'local', 7n);
  runtime.createActor('actor');
  runtime.setDispatchErrorReporter(
    { captureEnabled: () => true, report: (event) => events.push(event) },
    'mesh'
  );
  runtime.setRequestSourceAcceptance((rid, generation, storageKey, signal) =>
    resolver.accept('mesh', rid, generation, storageKey, signal)
  );
  const payload = {
    packetName: 'Probe',
    contentType: 'application/json',
    payload: Buffer.from('{}')
  };
  const parts = [
    encodeActorHeader(
      'actorRequest',
      {
        actor: { nodeRid: 'local', actorId: 'actor', generation: 1n },
        targetNodeGeneration: 7n,
        authorityOwnerGeneration: 1n,
        ownerLeaseGeneration: 1n
      },
      1n,
      undefined,
      undefined,
      undefined,
      0,
      payload
    ),
    payload.payload
  ];
  assert.equal(
    await receive({
      ...decodeRouteMeshIngress(parts, true),
      sourceRoutingId: 'sender',
      sourceNodeGeneration: 5n,
      requestSequence: 1n,
      applicationJobOwner: { takeInitial: () => ({ close() {} }) },
      parts
    }),
    'application'
  );
  assert.equal(events.length, 0, 'source lookup belongs to the claimed record');
  assert.equal(
    await queued.sourcePreparationOwner.prepareDispatch(queued, new AbortController().signal),
    false
  );
  assert.equal(replies.length, 1);
  assert.equal(events.length, 1);
  assert.strictEqual(events[0].error, error);
  assert.strictEqual(events[0].error.cause, cause);
});

for (const asynchronous of [false, true]) {
  for (const local of [false, true]) {
    test(`SourceRequestOwner records ingress once async=${asynchronous} local=${local}`, async () => {
      const raw = {
        setServiceIngress() {},
        topology: { peer: () => ({ descriptor: { lifecycleGeneration: 5n } }) },
        peerLifecycleGeneration: () => 5n
      };
      const runtime = new ServiceStatefulRuntime(raw, 'local', 7n);
      const source = {
        ownerId: 'owner',
        leaseGeneration: 3n,
        nodeRid: local ? 'local' : 'sender',
        nodeGeneration: local ? 7n : 5n
      };
      let reads = 0;
      runtime.setRequestSourceAcceptance((rid, generation) => {
        reads++;
        assert.equal(rid, source.nodeRid);
        assert.equal(generation, source.nodeGeneration);
        return asynchronous ? Promise.resolve(source) : source;
      });
      const ingress = {
        sourceRoutingId: source.nodeRid,
        ...(local ? {} : { sourceNodeGeneration: source.nodeGeneration })
      };
      assert.equal(
        await runtime.prepareDispatch({ ingress, stateful: {} }, new AbortController().signal),
        true
      );
      assert.strictEqual(ingress.requestSource, source);
      assert.equal(
        await runtime.prepareDispatch({ ingress, stateful: {} }, new AbortController().signal),
        true
      );
      assert.equal(reads, 1);
    });
  }
}

test('Spot dispatch reports one dropped send and replies once to a rejected request', async () => {
  const runtime = new ServiceStatefulRuntime({ setServiceIngress() {} }, 'local', 7n);
  const resolver = new ZLinkRequestSourceResolver({
    listMeshNodes: async () => [],
    readOwnerLease: async () => ({ kind: 'missing' })
  });
  runtime.setRequestSourceAcceptance((rid, generation, storageKey, signal) =>
    resolver.accept('mesh', rid, generation, storageKey, signal)
  );
  const events = [];
  const replies = [];
  runtime.setDispatchErrorReporter(
    { captureEnabled: () => true, report: (event) => events.push(event) },
    'mesh'
  );
  const prepare = (stateful) =>
    runtime.prepareDispatch(
      { ingress: { sourceRoutingId: 'sender', sourceNodeGeneration: 5n }, stateful },
      new AbortController().signal
    );

  assert.equal(
    await prepare({
      receiveKind: ReceiveKind.SpotRequest,
      reply: (...reply) => replies.push(reply)
    }),
    false
  );
  assert.equal(replies.length, 1);
  assert.equal(events.length, 0, 'request diagnostics stay at baseline');

  assert.equal(await prepare({ receiveKind: ReceiveKind.SpotSend }), false);
  assert.equal(replies.length, 1, 'a send has no reply');
  assert.equal(events.length, 1, 'a dropped send has one dispatch error');
  assert.equal(events[0].sourceRid, 'sender');
  assert.match(events[0].error.message, /no live MeshNode descriptor/);
});

const {
  ZLinkExecutionRight
} = require('../../packages/framework/dist/runtime/locations/execution-right');

const STORE_ID = '01'.repeat(16);
const STORE_NOW_MS = Date.parse('2026-10-19T00:00:00.000Z');

for (const scenario of fixture.rememberedOwnerCases) {
  test(`RememberedOwner ${scenario.name}`, async () => {
    const meshName = fixture.meshName;
    const nodeRid = fixture.peer.nodeRid;
    const nodeRidStorageHex = encodeRoutingIdStorageHex(nodeRid);
    const nodeGeneration = BigInt(fixture.peer.nodeGeneration);
    const ownerId = fixture.descriptor.ownerId;
    const leaseGeneration = BigInt(fixture.descriptor.leaseGeneration);
    const descriptor = {
      meshName,
      rid: nodeRid,
      lifecycleGeneration: nodeGeneration,
      ownerId,
      leaseGeneration
    };

    let localMs = 0;
    const right = new ZLinkExecutionRight({
      clock: { monotonicMs: () => localMs, wallMs: () => localMs },
      renewIntervalMs: 5_000,
      renewTimeoutMs: 3_000,
      isolationTimeoutMs: 60_000,
      hostsObjects: true,
      onChanged: () => {}
    });
    right.storeIdentified(STORE_ID);
    right.storeAnswered({ storeId: STORE_ID, storeNow: new Date(STORE_NOW_MS) });

    let storeNowMs = STORE_NOW_MS;
    let leaseLive = true;
    let failStore = false;
    let descriptorReads = 0;
    const storeError = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.Unavailable,
      'store down'
    );
    const resolver = new ZLinkRequestSourceResolver({
      listMeshNodes: async () => {
        descriptorReads += 1;
        if (failStore) throw storeError;
        return [descriptor];
      },
      readOwnerLease: async (id) => {
        if (failStore) throw storeError;
        if (!leaseLive || id !== ownerId) return { kind: 'missing' };
        return {
          kind: 'found',
          token: { ownerId, leaseGeneration },
          leaseExpiresAt: new Date(STORE_NOW_MS + LEASE_TTL_MS),
          storeNow: new Date(storeNowMs)
        };
      },
      hasStoreTimeReached: (storeTime) => right.hasStoreTimeReached(storeTime),
      monotonicNowMs: () => localMs
    });

    const expected = { ownerId, leaseGeneration, nodeRid, nodeGeneration };
    assert.deepEqual(
      await resolver.accept(meshName, nodeRid, nodeGeneration, nodeRidStorageHex),
      expected
    );
    descriptorReads = 0;

    if (scenario.localClockAdvanced) {
      // Local time alone never confirms a Store time (§5.1).
      localMs += LEASE_TTL_MS * 2;
    }
    if (scenario.storeTimeReachedExpiry) {
      const expired = new Date(STORE_NOW_MS + LEASE_TTL_MS);
      right.storeAnswered({ storeId: STORE_ID, storeNow: expired });
      storeNowMs = expired.getTime();
    }
    if (scenario.descriptorTokenChanged) {
      const next = { ...descriptor, leaseGeneration: leaseGeneration + 1n };
      failStore = true;
      const order = resolver.beginRead();
      resolver.observeDescriptors(meshName, order, [next]);
    }
    if (scenario.storeCommunicationFailure) {
      failStore = true;
    }
    if (scenario.leaseMissing) {
      leaseLive = false;
      const order = resolver.beginRead();
      resolver.observeDescriptors(meshName, order, [descriptor]);
      resolver.onOwnerLeaseRead(ownerId, order, { kind: 'missing' });
    }

    if (scenario.retained) {
      assert.deepEqual(
        await resolver.accept(meshName, nodeRid, nodeGeneration, nodeRidStorageHex),
        expected
      );
      assert.equal(descriptorReads, 0);
    } else if (scenario.descriptorTokenChanged) {
      await assert.rejects(
        () => resolver.accept(meshName, nodeRid, nodeGeneration, nodeRidStorageHex),
        (error) => error === storeError
      );
    } else {
      assert.equal(
        await resolver.accept(meshName, nodeRid, nodeGeneration, nodeRidStorageHex),
        undefined
      );
    }
  });
}
