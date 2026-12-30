import assert from 'node:assert/strict';
import { test } from 'node:test';

import type { ActorRef, RoutingId, ZLinkActor } from '../../packages/framework/src/contracts';
import { ZLinkConfigurationException } from '../../packages/framework/src/runtime/configuration';
import { ZLinkRemoteActorPacketTargetStore } from '../../packages/framework/src/runtime/host/remote-actor-packet-target-store';
import { ZLinkActorTransferRuntime } from '../../packages/framework/src/runtime/host/actor-transfer-runtime';
import type { ZLinkBackendMeshNode } from '../../packages/framework/src/runtime/backend';
import type { MeshRouterResolver } from '../../packages/framework/src/runtime/host/mesh-router-resolver';

function makeActorRef(meshName: string, nodeRid: RoutingId): ActorRef {
  return {
    actorId: 'actor-1',
    objectGeneration: 1n,
    meshName,
    nodeRid
  };
}

test('RemoteActorPacketTargetStore checks locality using the actor MeshName without falling back to primary', () => {
  const meshNodes = new Map<string, RoutingId>([
    ['mesh-alpha', 'rid-alpha'],
    ['mesh-beta', 'rid-beta']
  ]);

  const store = new ZLinkRemoteActorPacketTargetStore({
    actorManager: () => undefined,
    meshRouters: {} as MeshRouterResolver,
    nodeRidForMesh: (meshName) => {
      const trimmed = meshName.trim();
      return trimmed.length > 0 ? meshNodes.get(trimmed) : undefined;
    },
    spotRouterChannelIdForMesh: (meshName) => meshName
  });

  // Same host's second mesh is local when (meshName, rid) matches.
  assert.equal(store.isLocalActorRef(makeActorRef('mesh-beta', 'rid-beta')), true);
  // Different mesh with primary's RID must NOT be treated as local via primaryNodeRid fallback.
  assert.equal(store.isLocalActorRef(makeActorRef('mesh-beta', 'rid-alpha')), false);
  // Unknown mesh must NOT fall back to primaryNodeRid even if RID matches primary.
  assert.equal(store.isLocalActorRef(makeActorRef('mesh-missing', 'rid-alpha')), false);
  // Empty meshName on a multi-MeshNode host must NOT fall back to primary.
  assert.equal(store.isLocalActorRef(makeActorRef('', 'rid-alpha')), false);
  // Explicit primary mesh with matching RID is local.
  assert.equal(store.isLocalActorRef(makeActorRef('mesh-alpha', 'rid-alpha')), true);
});

test('ActorTransferRuntime rejects an unregistered or omitted MeshName on a multi-mesh host', () => {
  const alphaNode = {
    status: () => ({ routingId: 'rid-alpha', lifecycleGeneration: 1n }),
    actorLookup: (actorId: string) => ({
      actor: { actorId, nodeRid: 'rid-alpha', generation: 1n }
    })
  } as unknown as ZLinkBackendMeshNode;
  const betaNode = {
    status: () => ({ routingId: 'rid-beta', lifecycleGeneration: 1n }),
    actorLookup: (actorId: string) => ({
      actor: { actorId, nodeRid: 'rid-beta', generation: 1n }
    })
  } as unknown as ZLinkBackendMeshNode;
  const nodes = new Map<string, ZLinkBackendMeshNode>([
    ['mesh-alpha', alphaNode],
    ['mesh-beta', betaNode]
  ]);
  const installed: Array<{ nodeRid: RoutingId }> = [];

  const runtime = new ZLinkActorTransferRuntime({
    routeTransport: {} as never,
    spotManager: () => undefined,
    actorManager: () =>
      ({
        getState: () => ({
          setNativeActorRef: (ref: { nodeRid: RoutingId }) => {
            installed.push(ref);
          }
        })
      }) as never,
    requireMeshNode: (meshName) => {
      const trimmed = meshName?.trim();
      const node = trimmed !== undefined && trimmed.length > 0 ? nodes.get(trimmed) : undefined;
      if (node === undefined) {
        throw new ZLinkConfigurationException(`MeshNode '${meshName ?? ''}' is not registered.`);
      }
      return node;
    },
    notifyEntrySpotActorLeft: async (_actor: ZLinkActor) => {},
    locationLifecycle: () => undefined,
    actorHandoff: {} as never,
    authorityStore: () => undefined,
    currentOwner: () => undefined,
    clearRemoteActorPacketTarget: () => {}
  });

  const actor = (meshName: string): ZLinkActor =>
    ({ context: { actorId: 'actor-1', meshName } }) as unknown as ZLinkActor;

  runtime.bindRoutedActorRef(actor('mesh-alpha'), makeActorRef('mesh-alpha', 'rid-alpha'));
  runtime.bindRoutedActorRef(actor('mesh-beta'), makeActorRef('mesh-beta', 'rid-beta'));
  assert.deepEqual(
    installed.map((entry) => entry.nodeRid),
    ['rid-alpha', 'rid-beta']
  );
  assert.throws(
    () =>
      runtime.bindRoutedActorRef(actor('mesh-missing'), makeActorRef('mesh-missing', 'rid-alpha')),
    ZLinkConfigurationException
  );
  assert.throws(
    () => runtime.bindRoutedActorRef(actor(''), makeActorRef('', 'rid-alpha')),
    ZLinkConfigurationException
  );
});
