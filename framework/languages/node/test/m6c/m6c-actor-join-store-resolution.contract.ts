import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { RoutingId } from '../../packages/framework/src/contracts';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} from '../../packages/framework/src/contracts/Errors/ZLinkFrameworkException';
import { ZLinkRemoteActorJoinReceiver } from '../../packages/framework/src/runtime/host/remote-actor-join-receiver';
import { decodeRouteMeshIngress } from '../../packages/framework/src/runtime/foundation/route-mesh-service-wire';
import {
  decodeStatefulHeader,
  encodeActorJoin
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import { encodeServiceRecord } from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';

const actorId = 'store-resolved-actor';
const actorGeneration = 17n;
const nodeGeneration = 19n;
const authorityOwnerGeneration = 23n;
const ownerLeaseGeneration = 29n;

test('remote Actor Join resolves its stable type from a matching active Authority row', async () => {
  let resolvedType: string | undefined;
  const receiver = receiverFor({
    readAuthority: async () => authoritySnapshot(),
    getOrCreateActor: async (_actorId, stableType) => {
      resolvedType = stableType;
      return {};
    }
  });

  const result = await receiver.receive(joinPayload());

  assert.equal(result.accepted, false);
  assert.equal(resolvedType, 'StoreActor');
});

test('canonical actorJoin(28) prepares the Store-resolved factory without materializing an Actor', async () => {
  const prepared: string[] = [];
  let activated = false;
  const receiver = receiverFor({
    readAuthority: async () => authoritySnapshot(),
    requireRelocationActorFactory: (stableType) => {
      prepared.push(stableType);
    },
    getOrCreateActor: async () => {
      activated = true;
      return {};
    }
  });
  const actor = {
    actor: { actorId, generation: actorGeneration, nodeRid: 'node-a' },
    targetNodeGeneration: nodeGeneration,
    authorityOwnerGeneration,
    ownerLeaseGeneration
  };
  const target = {
    spot: { spotId: 'spot-a', generation: actorGeneration },
    targetNodeRid: 'node-a',
    targetNodeGeneration: nodeGeneration,
    authorityOwnerGeneration,
    ownerLeaseGeneration
  };
  for (const frames of [
    encodeActorJoin(41n, actor, false, target, {
      packetName: 'JoinRequest',
      contentType: 'application/json',
      payload: Buffer.from('{"join":true}')
    }),
    encodeActorJoin(42n, actor, true, target)
  ]) {
    const join = decodeStatefulHeader(decodeRouteMeshIngress(frames, true).wire);
    assert.equal(join.kind, 'actorJoin');
    await receiver.prepareCanonicalActorJoin({
      actorId: join.actor.actor.actorId,
      actorNodeRid: join.actor.actor.nodeRid,
      actorGeneration: join.actor.actor.generation,
      actorNodeGeneration: join.actor.targetNodeGeneration,
      expectedAuthorityOwnerGeneration: join.actor.authorityOwnerGeneration,
      expectedOwnerLeaseGeneration: join.actor.ownerLeaseGeneration
    });
  }
  assert.deepEqual(prepared, ['StoreActor', 'StoreActor']);
  assert.equal(activated, false);
});

test('canonical actorJoin(28) malformed body is rejected by the generated decoder', () => {
  const malformed = encodeServiceRecord('actorJoin', { correlation: 41n });
  assert.throws(() => decodeRouteMeshIngress([malformed], true), {
    name: 'ServiceWireValidationError',
    rule: 'required'
  });
  assert.throws(() => decodeRouteMeshIngress([malformed.subarray(0, -1)], true), {
    name: 'ServiceWireParseError'
  });
});

test('remote Actor Join rejects an Authority fence mismatch as ProtocolError before activation', async () => {
  let activated = false;
  const receiver = receiverFor({
    readAuthority: async () => authoritySnapshot({ ownerLeaseGeneration: 31n }),
    getOrCreateActor: async () => {
      activated = true;
      return {};
    }
  });

  await assert.rejects(
    receiver.receive(joinPayload()),
    errorKind(ZLinkFrameworkErrorKind.ProtocolError)
  );
  assert.equal(activated, false);
});

test('remote Actor Join does not activate a forged wire stable type', async () => {
  let activated = false;
  const receiver = receiverFor({
    readAuthority: async () => authoritySnapshot(),
    getOrCreateActor: async () => {
      activated = true;
      return {};
    }
  });

  await assert.rejects(
    receiver.receive({ ...joinPayload(), actorType: 'ForgedActor' }),
    errorKind(ZLinkFrameworkErrorKind.TypeMismatch)
  );
  assert.equal(activated, false);
});

test('remote Actor Join reports an incomplete legacy wire fence as ProtocolError', async () => {
  const receiver = receiverFor({
    readAuthority: async () => authoritySnapshot(),
    getOrCreateActor: async () => ({})
  });
  const { expectedOwnerLeaseGeneration: _omitted, ...incomplete } = joinPayload();

  await assert.rejects(
    receiver.receive(incomplete),
    errorKind(ZLinkFrameworkErrorKind.ProtocolError)
  );
});

test('remote Actor Join without legacy wire fence fields keeps the legacy type path', async () => {
  let resolvedType: string | undefined;
  const receiver = receiverFor({
    readAuthority: async () => {
      throw new Error('legacy Join must not read Authority');
    },
    getOrCreateActor: async (_actorId, stableType) => {
      resolvedType = stableType;
      return {};
    }
  });
  const {
    actorNodeGeneration: _nodeGeneration,
    expectedAuthorityOwnerGeneration: _authorityGeneration,
    expectedOwnerLeaseGeneration: _leaseGeneration,
    ...legacy
  } = joinPayload();

  const result = await receiver.receive({ ...legacy, actorType: 'LegacyActor' });

  assert.equal(result.accepted, false);
  assert.equal(resolvedType, 'LegacyActor');
});

test('remote Actor Join reports a missing Authority row as NotFound', async () => {
  const receiver = receiverFor({
    readAuthority: async () => ({ kind: 'missing', storeNow: new Date() }),
    getOrCreateActor: async () => ({})
  });

  await assert.rejects(
    receiver.receive(joinPayload()),
    errorKind(ZLinkFrameworkErrorKind.NotFound)
  );
});

test('remote Actor Join reports an unreadable Authority row as Unavailable', async () => {
  const receiver = receiverFor({
    readAuthority: async () => {
      throw new Error('Location Store is down');
    },
    getOrCreateActor: async () => ({})
  });

  await assert.rejects(
    receiver.receive(joinPayload()),
    errorKind(ZLinkFrameworkErrorKind.Unavailable)
  );
});

test('remote Actor Join reports an Authority stable type without a local factory as NotFound', async () => {
  const receiver = receiverFor({
    readAuthority: async () => authoritySnapshot(),
    getOrCreateActor: async () => {
      throw new ZLinkFrameworkException(
        ZLinkFrameworkErrorKind.NotFound,
        "Actor factory 'StoreActor' is not registered."
      );
    }
  });

  await assert.rejects(
    receiver.receive(joinPayload()),
    errorKind(ZLinkFrameworkErrorKind.NotFound)
  );
});

function receiverFor(options: {
  readonly readAuthority: () => Promise<unknown>;
  readonly getOrCreateActor: (actorId: string, stableType: string) => Promise<unknown>;
  readonly requireRelocationActorFactory?: (stableType: string) => void;
}): ZLinkRemoteActorJoinReceiver {
  const state = {
    setNativeActorRef: () => undefined,
    setJoinedSpot: () => undefined,
    clearJoinedSpot: () => undefined
  };
  return new ZLinkRemoteActorJoinReceiver({
    authorityStore: () => ({ readAuthority: options.readAuthority }) as never,
    actorManager: () =>
      ({
        getOrCreateActor: options.getOrCreateActor,
        requireRelocationActorFactory: options.requireRelocationActorFactory ?? (() => undefined),
        getState: () => state
      }) as never,
    spotManager: () =>
      ({
        admitActorJoin: async () => ({ accepted: false })
      }) as never
  });
}

function authoritySnapshot(overrides: Record<string, unknown> = {}) {
  return {
    kind: 'snapshot',
    storeVersion: { value: 'store-version' },
    payload: Buffer.alloc(0),
    objectGeneration: actorGeneration,
    authorityOwnerGeneration,
    ownerId: 'owner-a',
    ownerLeaseGeneration,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'StoreActor',
      descriptor: { meshName: 'mesh-a', rid: 'node-a' as RoutingId },
      descriptorLifecycleGeneration: nodeGeneration,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date(),
    ...overrides
  };
}

function joinPayload() {
  return {
    packetName: '__zlink.actor.join_spot.request',
    spotId: 'spot-a',
    actorId,
    actorType: 'StoreActor',
    actorNodeRid: 'node-a',
    actorGeneration: actorGeneration.toString(),
    actorNodeGeneration: nodeGeneration.toString(),
    expectedAuthorityOwnerGeneration: authorityOwnerGeneration.toString(),
    expectedOwnerLeaseGeneration: ownerLeaseGeneration.toString(),
    request: Buffer.alloc(0).toString('base64')
  };
}

function errorKind(kind: ZLinkFrameworkErrorKind): (error: unknown) => boolean {
  return (error): boolean => error instanceof ZLinkFrameworkException && error.kind === kind;
}
