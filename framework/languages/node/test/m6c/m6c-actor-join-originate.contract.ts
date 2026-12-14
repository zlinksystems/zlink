import { admittedRouteMesh } from '../helpers/admitted-route-mesh';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ServiceWireCommand } from '../../../../runtime/wire/generated/node/service_wire_constants';
import { RequestResult } from '@zlink-systems/zlink';
import type {
  RawServiceIngressRecord,
  RawServiceMeshRuntime
} from '../../packages/framework/src/runtime/foundation/raw-service-mesh-runtime';
import {
  ServiceStatefulRuntime,
  type ServiceStatefulMailboxData
} from '../../packages/framework/src/runtime/foundation/service-stateful-runtime';
import {
  decodeRouteMeshIngress,
  RouteMeshCategoryError
} from '../../packages/framework/src/runtime/foundation/route-mesh-service-wire';
import {
  serviceApplicationPayload,
  ServiceWireParseError,
  type ServiceWireValue
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
import { ZLinkBufferMessage } from '../../packages/framework/src/runtime/backend/runtime-message';
import { ZLinkRemoteActorJoinReceiver } from '../../packages/framework/src/runtime/host/remote-actor-join-receiver';
import { encodeAuthorityKey } from '../../packages/framework/src/runtime/locations/authority-key-codec';
import {
  decodeStatefulHeader,
  encodeActorJoin,
  encodeStatefulReply
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';

const ZLINK_FRAMEWORK_ACTOR_JOIN_PACKET_NAME = 'ZLinkFrameworkActorJoinRequest';

function applicationJobOwner() {
  const permit = {
    origin: 'remote',
    markApplicationQueued() {},
    detachForHandlerTurn() {},
    releaseBeforeHandler() {},
    releaseAfterInternalProcessing() {}
  };
  return {
    takeInitial: () => permit,
    close() {}
  };
}

function joinMultipartWithTransferId(
  transferId: string,
  phase: 'admission' | 'commit' | 'abort' = 'admission'
): Buffer {
  const json = Buffer.from(JSON.stringify({ phase, transferId }));
  const payload = Buffer.alloc(8 + json.byteLength);
  payload.writeUInt32BE(1, 0);
  payload.writeUInt32BE(json.byteLength, 4);
  json.copy(payload, 8);
  return payload;
}

test('canonical Actor Join uses the current authority fence when a previous-owner private route is stale', async () => {
  const canonicalPayload = joinMultipartWithTransferId('application-transfer-id');
  let targetIngress: ((record: RawServiceIngressRecord) => unknown) | undefined;
  let received: { readonly stateful?: ServiceStatefulMailboxData } | undefined;
  let completeReply: ((parts: readonly Buffer[]) => void) | undefined;
  const targetRaw = {
    topology: {
      peer: (rid: string) =>
        rid === 'node-a'
          ? {
              descriptor: {
                lifecycleGeneration: 7n,
                protocolCapabilities: ['framework-service-v15']
              }
            }
          : undefined
    },
    mailbox: {
      tryEnqueue(record: unknown) {
        received = record as { readonly stateful?: ServiceStatefulMailboxData };
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof targetIngress) {
      targetIngress = handler;
    },
    replyService(_ingress: unknown, parts: readonly Buffer[]) {
      completeReply?.(parts.map((part) => Buffer.from(part)));
    }
  } as unknown as RawServiceMeshRuntime;
  const target = new ServiceStatefulRuntime(targetRaw, 'node-b', 11n);
  const targetSpot = target.createSpot('room-b', 'user');

  let activated = false;
  let preparedType: string | undefined;
  const receiver = new ZLinkRemoteActorJoinReceiver({
    authorityStore: () =>
      ({
        async readAuthority(key: { readonly value: string }) {
          assert.equal(key.value, encodeAuthorityKey('actor', 'actor-a').value);
          return {
            kind: 'active',
            storeNow: new Date(),
            allocation: {
              state: 'active',
              objectKind: 'actor',
              stableType: 'Player',
              descriptor: { rid: 'node-a' },
              descriptorLifecycleGeneration: 7n
            },
            objectGeneration: 1n,
            authorityOwnerGeneration: 2n,
            ownerLeaseGeneration: 13n
          };
        }
      }) as never,
    actorManager: () =>
      ({
        requireRelocationActorFactory(actorType: string) {
          preparedType = actorType;
        },
        async getOrCreateActor() {
          activated = true;
          return {};
        },
        getState: () => ({ setNativeActorRef() {} })
      }) as never,
    spotManager: () => undefined
  });

  const sourceRaw = {
    topology: {
      peer: (rid: string) =>
        rid === 'node-b'
          ? {
              descriptor: {
                lifecycleGeneration: 11n,
                protocolCapabilities: ['framework-service-v15']
              }
            }
          : undefined
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress() {},
    async requestService(_rid: string, parts: readonly Buffer[]) {
      assert.equal(
        Buffer.concat(parts).includes(Buffer.from('local-only-transfer')),
        false,
        'transfer bookkeeping must remain local to the sender'
      );
      const ingress = decodeRouteMeshIngress(parts, true);
      const decoded = decodeStatefulHeader(ingress.wire);
      assert.equal(decoded.kind, 'actorJoin');
      assert.equal(decoded.actor.actor.actorId, 'actor-a');
      assert.equal(decoded.actor.targetNodeGeneration, 7n);
      assert.equal(decoded.actor.ownerLeaseGeneration, 13n);
      assert.equal(decoded.target.spot.spotId, 'room-b');
      assert.equal(decoded.target.targetNodeRid, 'node-b');
      const application = serviceApplicationPayload(
        ingress.wire.actorJoin as ServiceWireValue,
        ingress.payload!
      );
      assert.equal(application.packetName, ZLINK_FRAMEWORK_ACTOR_JOIN_PACKET_NAME);
      assert.deepEqual(application.payload, canonicalPayload);
      const reply = new Promise<readonly Buffer[]>((resolve) => {
        completeReply = resolve;
      });
      await targetIngress!({
        ...ingress,
        sourceRoutingId: 'node-a',
        requestSequence: 1n,
        parts,
        applicationJobOwner: applicationJobOwner() as never
      });
      const canonical = received?.stateful?.kindData;
      assert.equal(canonical?.kind, 'actorControl');
      if (canonical?.kind !== 'actorControl' || canonical.canonicalActorJoin === undefined) {
        assert.fail('target did not take the S4b canonical actorJoin path');
      }
      assert.equal(
        received?.stateful?.canonicalApplicationPayload?.contentType,
        'application/vnd.zlink.framework-multipart'
      );
      assert.deepEqual(
        received?.stateful?.canonicalApplicationPayload?.payload,
        canonicalPayload,
        'canonical ingress must not classify opaque application transferId content as legacy'
      );
      await receiver.prepareCanonicalActorJoin({
        actorId: 'actor-a',
        actorNodeRid: canonical.canonicalActorJoin.actorNodeRid,
        actorGeneration: canonical.canonicalActorJoin.actorGeneration,
        actorNodeGeneration: canonical.canonicalActorJoin.actorNodeGeneration,
        expectedAuthorityOwnerGeneration: canonical.canonicalActorJoin.authorityOwnerGeneration,
        expectedOwnerLeaseGeneration: canonical.canonicalActorJoin.ownerLeaseGeneration
      });
      assert.equal(
        preparedType,
        'Player',
        'S4b Store admission must prepare the Store-resolved factory'
      );
      assert.equal(activated, false, 'canonical command 28 must not materialize the target Actor');
      assert.equal(
        received?.stateful?.reply?.(RequestResult.Ok, 0, undefined, {
          kind: 'actorJoin',
          joinResult: 0,
          spot: targetSpot.ref,
          membershipEpoch: 1n,
          receiveChunkLimitBytes: 32 * 1024
        }),
        true
      );
      return await reply;
    }
  } as unknown as RawServiceMeshRuntime;
  const source = new ServiceStatefulRuntime(sourceRaw, 'node-a', 7n);
  const actor = source.createActor('actor-a');
  assert.equal(
    actor.authorityOwnerGeneration,
    1n,
    'the private source registry intentionally retains the previous owner visit'
  );
  source.rememberSpotRoute({
    spot: targetSpot.ref,
    targetNodeRid: 'node-b',
    targetNodeGeneration: 11n,
    authorityOwnerGeneration: targetSpot.authorityOwnerGeneration,
    ownerLeaseGeneration: targetSpot.authorityOwnerGeneration,
    storeVersion: 'observed-room-b'
  });
  const request = ZLinkBufferMessage.from(canonicalPayload);
  try {
    const pending = source.joinActorCanonical(
      actor.ref,
      'node-b',
      targetSpot.ref,
      targetSpot.ref.generation,
      {
        packetName: ZLINK_FRAMEWORK_ACTOR_JOIN_PACKET_NAME,
        contentType: 'application/vnd.zlink.framework-multipart',
        payload: Buffer.from(request.data())
      },
      {
        targetNodeGeneration: 7n,
        authorityOwnerGeneration: 2n,
        ownerLeaseGeneration: 13n
      },
      { phase: 'admission', transferId: 'local-only-transfer' },
      5_000
    );
    const result = await pending.promise;
    assert.equal(result.terminalResult, RequestResult.Ok);
    assert.equal(result.kindData?.kind, 'actorJoinCompletion');
    assert.equal(
      target.registry.actor('actor-a'),
      undefined,
      'canonical command 28 is admission-only; relocation owns target commit'
    );
  } finally {
    request.close();
    source.close();
    target.close();
  }
});

test('canonical actorJoin never falls back when the admitted peer capability list is stale', async () => {
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 11n, protocolCapabilities: [] } })
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress() {},
    async requestService(_rid: string, parts: readonly Buffer[]) {
      assert.equal(Buffer.concat(parts).includes(Buffer.from('local-only-transfer')), false);
      const ingress = decodeRouteMeshIngress(parts, true);
      const decoded = decodeStatefulHeader(ingress.wire);
      assert.equal(decoded.kind, 'actorJoin');
      assert.equal(ingress.payload?.toString(), 'canonical-request');
      return [
        encodeStatefulReply(decoded.correlation, RequestResult.Ok, 0, {
          kind: 'actorJoin',
          joinResult: 1,
          spot: { spotId: 'room-b', generation: 1n }
        })
      ];
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 7n);
  const actor = runtime.createActor('actor-a');
  runtime.rememberSpotRoute({
    spot: { spotId: 'room-b', generation: 1n },
    targetNodeRid: 'node-b',
    targetNodeGeneration: 11n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n,
    storeVersion: 'observed-room-b'
  });
  const pending = runtime.joinActorCanonical(
    actor.ref,
    'node-b',
    { spotId: 'room-b', generation: 1n },
    1n,
    {
      packetName: ZLINK_FRAMEWORK_ACTOR_JOIN_PACKET_NAME,
      contentType: 'application/json',
      payload: Buffer.from('canonical-request')
    },
    {
      targetNodeGeneration: 7n,
      authorityOwnerGeneration: actor.authorityOwnerGeneration,
      ownerLeaseGeneration: 13n
    },
    { phase: 'admission', transferId: 'local-only-transfer' },
    5_000
  );
  try {
    const result = await pending.promise;
    assert.equal(result.terminalResult, RequestResult.Ok);
  } finally {
    runtime.close();
  }
});

test('command 28 accepts the v2 request and rejects v1, truncated and one-way records', async () => {
  let ingress: Parameters<RawServiceMeshRuntime['setServiceIngress']>[0] | undefined;
  let enqueued = 0;
  const runtime = new ServiceStatefulRuntime(
    {
      topology: { peer: () => undefined },
      mailbox: {
        tryEnqueue() {
          enqueued += 1;
          return true;
        }
      },
      observePeerRoute: () => ({ generation: 1n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved() {
        return () => {};
      },
      setServiceIngress(handler: typeof ingress) {
        ingress = handler;
      }
    } as unknown as RawServiceMeshRuntime,
    'node-b',
    11n
  );
  const targetSpot = runtime.createSpot('room-b', 'user');
  const canonical = encodeActorJoin(
    1n,
    {
      actor: { actorId: 'actor-a', generation: 5n, nodeRid: 'node-a' },
      targetNodeGeneration: 7n,
      authorityOwnerGeneration: 11n,
      ownerLeaseGeneration: 13n
    },
    false,
    {
      spot: targetSpot.ref,
      targetNodeRid: 'node-b',
      targetNodeGeneration: 11n,
      authorityOwnerGeneration: targetSpot.authorityOwnerGeneration,
      ownerLeaseGeneration: targetSpot.authorityOwnerGeneration
    }
  );
  const errors: Array<{ request: boolean; replied: boolean; command?: number }> = [];
  const production = admittedRouteMesh('node-a', 7n, (error) => errors.push(error));
  production.runtime.setServiceIngress(ingress!);
  const legacy = [Buffer.from([0x5a, 0x4d, 1, 28, 0x01])];
  const truncated = [canonical[0]!.subarray(0, -1)];
  try {
    assert.equal(await production.receive(canonical, 1n), 'infrastructure');
    assert.throws(() => decodeRouteMeshIngress(legacy, true), ServiceWireParseError);
    assert.throws(() => decodeRouteMeshIngress(truncated, true), ServiceWireParseError);
    assert.throws(() => decodeRouteMeshIngress(canonical, false), RouteMeshCategoryError);
    assert.equal(await production.receive(legacy, 2n), 'protocolError');
    assert.equal(await production.receive(truncated, 3n), 'protocolError');
    assert.equal(await production.receive(canonical), 'protocolError');
    assert.deepEqual(
      errors.map(({ request, replied, command }) => [request, replied, command]),
      [
        [true, false, undefined],
        [true, false, undefined],
        [false, false, ServiceWireCommand.actorJoin]
      ]
    );
    assert.equal(enqueued, 1);
  } finally {
    production.runtime.close();
    runtime.close();
  }
});
