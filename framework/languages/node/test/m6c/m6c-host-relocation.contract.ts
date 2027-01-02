import { createEmptyInMemoryLocationStoreForTesting } from '../contract/fixtures/m6c-location-store';
import { ServiceWireFrameworkErrorCode as code } from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import {
  decodeServiceWireFields,
  type ServiceWireValue
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
import { goldenPath } from '../../scripts/wire-paths';
import { zlinkRuntimeDefaultLocationOptions } from '../../packages/framework/src/contracts/Locations/Options';
import { storeKey } from '../../packages/framework/src/runtime/locations/provider-store-helpers';
import { RelocationReplyStore } from '../../packages/framework/src/runtime/locations/relocation-reply-store';
import {
  ZLinkMessageFlowDelivery,
  type ZLinkDiagnosticRecord
} from '../../packages/framework/src/runtime/diagnostics/message-flow-delivery';
import diagnosticLog = require('../../packages/framework/src/runtime/diagnostics/diagnostic-log');
import {
  commitAuthorityRelocation,
  encodeAuthorityAggregate,
  standaloneActorOwnerChange
} from '../../packages/framework/src/runtime/locations/authority-relocation-record';
import { decodeRoutingId } from '../../packages/framework/src/runtime/routing-id';
import { CanonicalRelocationAuthorityFixture } from './canonical-relocation-authority-fixture';
import { MessageChannel } from 'node:worker_threads';
import path from 'node:path';
import { ZLinkSpotActivation } from '../../packages/framework/src/runtime/spots/spot-activation-state';
import { ZLinkSpotTimerRegistry } from '../../packages/framework/src/runtime/spots/spot-timer';
import { ServiceRelocationObjectCaptureOwner } from '../../packages/framework/src/runtime/foundation/service-relocation-object-owner';
import { ZLinkSpotActorMembership } from '../../packages/framework/src/runtime/spots/spot-actor-membership';
import { resolveActorIngress } from '../../packages/framework/src/runtime/spots/spot-actor-ingress-admission';
import { ZLinkActorRuntimeState } from '../../packages/framework/src/runtime/actors/actor-runtime-state';
import { ZLinkSpotSerialExecutor } from '../../packages/framework/src/runtime/spots/spot-serial-executor';
import { ZLinkSpotSerialTurnExecutor } from '../../packages/framework/src/runtime/spots/spot-serial-turn-executor';
import {
  ZLinkFrameworkRuntimeState,
  ZLinkObjectRole,
  ZLinkUserSpotExecutionMode
} from '../../packages/framework/src/contracts';
import { inspectRuntime } from '../../packages/framework/src/runtime/internal-observation';
import { ZLinkSpotActorPacketDispatch } from '../../packages/framework/src/runtime/spots/spot-actor-packet-dispatch';
import {
  encodeStreamHeader,
  ZLinkStreamMessageKind,
  ZLinkStreamHeaderFlags,
  ZLinkStreamCodec
} from '../../packages/framework/src/runtime/streams/protocol';
import type { RawServiceMeshRuntime } from '../../packages/framework/src/runtime/foundation/raw-service-mesh-runtime';
import { setImmediate as turn } from 'node:timers/promises';
import { requestDurableService } from '../../packages/framework/src/runtime/foundation/durable-service-request';
import { ZLinkBackendResultError } from '../../packages/framework/src/runtime/backend/runtime-values';
import assert from 'node:assert/strict';
import { test, afterEach, type TestContext } from 'node:test';
import { RequestRuntime } from '../../packages/framework/src/runtime/foundation/request-runtime';
import type { PendingOperation } from '../../packages/framework/src/runtime/foundation/operation-registry';
import { frameworkErrorMappingFixture } from './framework-error-mapping-fixture';
import { Message, RequestResult, SubmitResult } from '@zlink-systems/zlink';
import { ZLinkSpotKind } from '../../packages/framework/src/contracts';
import type {
  ZLinkAggregateFence,
  ZLinkAuthorityKey,
  ZLinkAuthoritySnapshot,
  ZLinkLocationOwnerToken
} from '../../packages/framework/src/runtime/locations/internal-location-contracts';
import { ZLinkInMemoryLocationRepository } from '../../packages/framework/src/runtime/locations/in-memory-location-store';
import {
  standaloneActorInventoryDigest,
  ZLinkAggregateInventoryStore
} from '../../packages/framework/src/runtime/locations/aggregate-inventory-store';
import {
  createServiceRelocationId,
  decodeQueuedHandoffPacket,
  encodeHandoffQueuedMessages,
  relocationFailedFailureCode,
  ServiceRelocationDataLostError
} from '../../packages/framework/src/runtime/host/service-relocation-host-runtime';
import { ZLinkHostServiceRelocationRuntime } from '../../packages/framework/src/internal';
import {
  decodeServiceRelocationControlResponse,
  encodeServiceRelocationControlRequest,
  encodeServiceRelocationControlResponse
} from '../../packages/framework/src/runtime/host/service-relocation-control';
import {
  projectSessionRelocationRoute,
  decodeMaintenanceRelocationControl,
  encodeMaintenanceRelocationFrames,
  projectMaintenanceRelocationControl,
  projectSessionRelocationSealed,
  encodeSessionRelocationRoute,
  encodeSessionRelocationSeal,
  type ServiceMaintenanceRelocationControl,
  type ServiceMaintenanceRelocationCutover,
  type ServiceMaintenanceRelocationData,
  type ServiceMaintenanceRelocationFailed,
  type ServiceMaintenanceRelocationPrepare,
  type ServiceSessionRelocationRoute,
  type ServiceSessionRelocationSeal,
  type ServiceSessionRelocationSealed
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import { computeBoundaryChecksum } from '../../packages/framework/src/runtime/foundation/service-relocation-runtime';
import { Reader, Writer } from 'protobufjs/minimal';
import { encodeAuthorityKey } from '../../packages/framework/src/runtime/locations/authority-key-codec';
import { ZLinkActorTransferRuntime } from '../../packages/framework/src/runtime/host/actor-transfer-runtime';
import { ZLinkActorSerialExecutor } from '../../packages/framework/src/runtime/actors/actor-mailbox';
import { ZLinkActorSessionBindingRegistry } from '../../packages/framework/src/runtime/streams/actor-session-binding-registry';
import { ZLinkBoundSessionService } from '../../packages/framework/src/runtime/streams/bound-session-service';
import { encodeActorAuthorityIdentity } from '../../packages/framework/src/runtime/actors/actor-authority-publication';
import { ZLinkActorHandoffCoordinator } from '../../packages/framework/src/runtime/actors/actor-handoff';
import {
  attachActorMessageFollowContext,
  createInitialActorMessageFollowContext
} from '../../packages/framework/src/runtime/actors/actor-message-follow-context';
import {
  MeshPeerRuntimeState,
  ReadyDomain,
  ReceiveKind
} from '../../packages/framework/src/runtime/foundation/service-runtime-contracts';
import {
  ServiceStatefulRuntime,
  type ServiceStatefulMailboxData
} from '../../packages/framework/src/runtime/foundation/service-stateful-runtime';
import {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireFrameworkErrorCode
} from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import type { CanonicalActorJoinRecovery } from '../../packages/framework/src/runtime/foundation/actor-join-recovery-codec';
import { DefaultZLinkSpotManager } from '../../packages/framework/src/internal';
import { serviceRecordCommand } from '../../packages/framework/src/runtime/foundation/route-mesh-service-wire';
import { ZLinkActivationAdmission } from '../../packages/framework/src/runtime/activation-admission';
import {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} from '../../packages/framework/src/runtime/execution';
import { ZLinkRuntimeMetrics } from '../../packages/framework/src/runtime/diagnostics/runtime-metrics';
import { ZLinkFormalRemoteActorAdmissionRegistry } from '../../packages/framework/src/runtime/spots/formal-remote-actor-admission-registry';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} from '../../packages/framework/src/contracts/Errors/ZLinkFrameworkException';
import { ZLINK_INTERNAL_RELOCATION_INTEGRITY_FAULT_GATE } from '../../packages/framework/src/runtime/host/relocation-integrity-fault-gate';

const readSessionSealed = (bytes: Uint8Array) =>
  projectSessionRelocationSealed(decodeServiceWireFields([bytes]).value);
const readSessionRoute = (bytes: Uint8Array) =>
  projectSessionRelocationRoute(decodeServiceWireFields([bytes]).value);
function readRelocationControl(frame: Uint8Array | readonly Uint8Array[]) {
  const frames = frame instanceof Uint8Array ? [frame] : frame;
  const { value, payload } = decodeServiceWireFields(frames);
  return projectMaintenanceRelocationControl(value, payload);
}

const fixtureRequests = new Set<RequestRuntime>();
function fixtureRequestRuntime(): RequestRuntime {
  const requests = new RequestRuntime();
  fixtureRequests.add(requests);
  return requests;
}
afterEach(() => {
  for (const requests of fixtureRequests) requests.close();
  fixtureRequests.clear();
});

const coordinator = {
  ownerId: 'source-owner',
  leaseGeneration: 3n,
  nodeRid: 'source',
  nodeGeneration: 2n,
  expectedAuthorityStoreVersion: 'store-v17'
} as const;

const target = {
  nodeRid: 'target',
  nodeGeneration: 6n,
  ownerId: 'target-owner',
  ownerLeaseGeneration: 14n
} as const;

const object = {
  kind: 'actor',
  actorId: 'actor-1',
  objectGeneration: 5n,
  expectedAuthorityOwnerGeneration: 11n
} as const;

function createRuntimeMetricCollector() {
  const records: Array<{
    readonly name: string;
    readonly value: number;
    readonly attributes?: Readonly<Record<string, string>>;
  }> = [];
  const instrument = (name: string) => ({
    add(value: number, attributes?: Readonly<Record<string, string>>) {
      records.push({ name, value, attributes });
    },
    record(value: number, attributes?: Readonly<Record<string, string>>) {
      records.push({ name, value, attributes });
    }
  });
  const provider = {
    getMeter() {
      return {
        createCounter: (name: string) => instrument(name),
        createUpDownCounter: (name: string) => instrument(name),
        createHistogram: (name: string) => instrument(name),
        createObservableCounter: () => ({ addCallback() {} }),
        createObservableGauge: () => ({ addCallback() {} })
      };
    }
  };
  return { provider, records };
}

function actorJoinApplicationJobOwner() {
  const permit = {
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

test('relocation identity retries zero and local collisions with all 128 entropy bits', () => {
  const zero = Buffer.alloc(16);
  const collision = Buffer.from('00112233445566778899aabbccddeeff', 'hex');
  const accepted = Buffer.from('ffeeddccbbaa99887766554433221100', 'hex');
  const entropy = [zero, collision, accepted];
  const observed: string[] = [];
  const collisionId = '00112233-4455-6677-8899-aabbccddeeff';
  const acceptedId = 'ffeeddcc-bbaa-9988-7766-554433221100';

  const id = createServiceRelocationId(
    (candidate) => {
      observed.push(candidate);
      return candidate === collisionId;
    },
    (size) => {
      assert.equal(size, 16);
      return entropy.shift()!;
    }
  );

  assert.equal(id, acceptedId);
  assert.deepEqual(observed, [collisionId, acceptedId]);
  assert.equal(entropy.length, 0);
});

test('Actor relocation queue preserves Message Follow bigint origin fields', () => {
  const packet = {
    ...actorJoinHandoffPacket(0, 'message-follow-origin'),
    messageFollowOrigin: {
      sourceNodeRid: 'source-node',
      originalOperation: {
        high: 0xffff_ffff_ffff_ffffn,
        low: 7n
      },
      originalReplyRouteId: 0xffff_ffff_ffff_fffen
    }
  };
  const queued = encodeHandoffQueuedMessages([packet]);
  assert.equal(queued.length, 1);
  assert.deepEqual(
    decodeQueuedHandoffPacket(queued[0]!).messageFollowOrigin,
    packet.messageFollowOrigin
  );
});

test('Session owner applies an exact relocation without an Actor authority or lease mirror', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const context = {
    routingId: 'session-1',
    bindLocal() {},
    unbindLocal() {}
  };
  const actor = {
    actorId: 'actor-session-exact',
    ref: {
      actorId: 'actor-session-exact',
      objectGeneration: 7n,
      bindingGeneration: 3n,
      nodeRid: 'source-node',
      ownerNodeGeneration: 2n
    }
  };
  await registry.bind(context, actor, 'binding-token');
  await registry.sealRelocation(
    {
      actorId: actor.actorId,
      actorGeneration: 7n,
      bindingGeneration: 3n,
      sessionIdentity: 'session-1',
      actorNodeRid: 'source-node',
      actorNodeGeneration: 2n,
      sealId: 'relocation-1'
    },
    {
      objectGeneration: 7n,
      bindingGeneration: 3n
    }
  );

  const snapshot = (await registry.relocationSnapshot(actor.actorId, 'relocation-1'))!;
  assert.equal('actorOwnershipGeneration' in snapshot, false);
  assert.equal('ownerLeaseGeneration' in snapshot, false);
  await registry.applyRelocation(actor.actorId, 'relocation-1', 'route-fingerprint', async () => {
    assert.equal(await registry.abortSeal(actor.actorId, 'relocation-1'), true);
  });
  await registry.observeRelocationTerminal(actor.actorId, 'relocation-1', 'route-fingerprint');
});

test('pre-cutover rollback restores the source queue and state before one-way Session abort', async () => {
  const events: string[] = [];
  const actor = { context: { actorId: 'actor-rollback-order', meshName: 'mesh-a' } };
  let remoteTarget = {
    routerChannelId: 'mesh-a',
    targetNodeRid: 'session-owner',
    sessionNodeRid: 'session-owner',
    sessionRid: 'session-1',
    sessionOwnerNodeGeneration: 4n,
    sessionOwnerId: 'session-owner-id',
    sessionOwnerLeaseGeneration: 8n,
    spotId: 'session-entry',
    bindingGeneration: 6n
  };
  const state = {
    actorType: 'Player',
    meshName: 'mesh-a',
    spotId: 'source-spot',
    nativeActorRef: {
      actorId: actor.context.actorId,
      generation: 5n,
      nodeRid: 'source-node'
    },
    locationGeneration: 11n,
    get boundSession() {
      return remoteTarget;
    },
    beginMove() {
      events.push('move-begun');
    },
    endMove() {
      events.push('state-restored');
    }
  };
  const authority: ZLinkAuthoritySnapshot = {
    kind: 'snapshot',
    storeVersion: { value: 'actor-v11' } as never,
    payload: Buffer.alloc(0),
    objectGeneration: 5n,
    authorityOwnerGeneration: 11n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 3n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: { meshName: 'mesh-a', rid: 'source-node' },
      descriptorLifecycleGeneration: 2n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date()
  };
  const runtime = new ZLinkActorTransferRuntime({
    currentOwner: () => ({ ownerId: 'source-owner', leaseGeneration: 3n }),
    spotManager: () => ({
      async dispatchRoutedActorPacket(_origin: 'local' | 'remote') {
        return { handled: true };
      }
    }),
    actorManager: () => undefined,
    requireMeshNode: () => ({
      status: () => ({ routingId: 'source-node', lifecycleGeneration: 2n })
    }),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => undefined,
    actorHandoff: {
      begin() {},
      sealConnectionBoundIngress() {},
      snapshot() {
        return [];
      },
      takeRelocationRelay() {
        return [];
      },
      admitCanceledPrefix(
        _actorId: string,
        _queue: unknown,
        _preparation: unknown,
        start: Promise<void>
      ) {
        events.push('queue-restored');
        return { terminal: start.then(() => undefined) };
      }
    },
    authorityStore: () => ({ readAuthority: async () => authority }),
    sessionRelocationWire: () => ({
      async requestSessionRelocationSeal(
        _meshName: string,
        _targetNodeRid: unknown,
        seal: ServiceSessionRelocationSeal
      ) {
        events.push('session-sealed');
        return {
          relocation: seal.relocation,
          coordinator: seal.coordinator,
          actor: seal.actor,
          session: seal.session,
          sealResult: 'sealed'
        } satisfies ServiceSessionRelocationSealed;
      },
      async sendSessionRelocationRoute(
        _meshName: string,
        _targetNodeRid: unknown,
        route: ServiceSessionRelocationRoute
      ) {
        assert.equal(route.route.action, 'abort');
        events.push('session-abort');
      }
    }),
    clearRemoteActorPacketTarget() {}
  } as never);

  const prepared = await runtime.prepareMaintenanceSession(
    actor as never,
    state as never,
    undefined,
    false,
    { high: 7n, low: 9n },
    { rid: 'target', lifecycleGeneration: 4n }
  );
  await prepared.rollback();
  await Promise.resolve();

  // Relocation 04 §4.1: the Session seal precedes the source dispatch stop.
  assert.deepEqual(events, [
    'session-sealed',
    'move-begun',
    'queue-restored',
    'state-restored',
    'session-abort'
  ]);
});

test('Session relocation is exact 42-to-43 and command 44 is one-way', async () => {
  const seal: ServiceSessionRelocationSeal = {
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    relocation: { high: 7n, low: 9n },
    coordinator,
    senderRole: 'source',
    actor: {
      actor: { nodeRid: 'source', actorId: 'actor-1', generation: 5n },
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 11n,
      ownerLeaseGeneration: 3n
    },
    session: {
      sessionOwnerNodeRid: 'session-owner',
      sessionOwnerNodeGeneration: 4n,
      sessionOwnerId: 'session-owner-id',
      sessionOwnerLeaseGeneration: 8n,
      sessionRid: 'session-1',
      bindingGeneration: 6n
    }
  };
  const sealed: ServiceSessionRelocationSealed = {
    sealResult: 'sealed',
    relocation: seal.relocation,
    coordinator: seal.coordinator,
    actor: seal.actor,
    session: seal.session
  };
  const route: ServiceSessionRelocationRoute = {
    relocation: seal.relocation,
    coordinator,
    senderRole: 'target',
    actor: { nodeRid: 'target', actorId: 'actor-1', generation: 5n },
    session: seal.session,
    route: {
      action: 'commit',
      previousAuthorityOwnerGeneration: 11n,
      targetAuthorityOwnerGeneration: 12n,
      targetNodeRid: 'target',
      targetNodeGeneration: 6n,
      targetOwnerLeaseGeneration: 7n
    }
  };
  //  A relocation whose Actor owner IS the session owner: the 42/44
  //  controls target the local node and dispatch through the inbound
  //  handler (RouteMesh has no self connection), so their fences carry the
  //  local node identity.
  const selfSeal: ServiceSessionRelocationSeal = {
    ...seal,
    coordinator: { ...coordinator, nodeRid: 'session-owner', nodeGeneration: 4n },
    actor: {
      ...seal.actor,
      actor: { ...seal.actor.actor, nodeRid: 'session-owner' },
      targetNodeGeneration: 4n
    }
  };
  const selfSealed: ServiceSessionRelocationSealed = {
    sealResult: 'sealed',
    relocation: selfSeal.relocation,
    coordinator: selfSeal.coordinator,
    actor: selfSeal.actor,
    session: selfSeal.session
  };
  const selfRoute: ServiceSessionRelocationRoute = {
    ...route,
    route: {
      ...route.route,
      targetNodeRid: 'session-owner',
      targetNodeGeneration: 4n
    }
  };
  const sent: Array<{ readonly target: string; readonly bytes: Buffer }> = [];
  const received: string[] = [];
  let rejectRouteSubmit = false;
  let ownerAvailable = true;
  const rejectedControls: Array<{ outcome: string; errorReason: string }> = [];
  const runtime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    requests: fixtureRequestRuntime(),
    currentOwner: () =>
      ownerAvailable ? { ownerId: 'session-owner-id', leaseGeneration: 8n } : undefined,
    messageFlow: () => ({
      accepts: () => true,
      trace: (event: { outcome: string; errorReason: string }) => rejectedControls.push(event)
    }),
    meshNode: () => ({
      status: () => ({ routingId: 'session-owner', lifecycleGeneration: 4n }),
      peers: () => [
        { routingId: 'source', lifecycleGeneration: 2n, state: 3 },
        { routingId: 'target', lifecycleGeneration: 6n, state: 3 }
      ],
      sendInfrastructureControl: (targetRid: string, bytes: Uint8Array) => {
        sent.push({ target: targetRid, bytes: Buffer.from(bytes) });
        return rejectRouteSubmit && targetRid === 'target'
          ? SubmitResult.NotConnected
          : SubmitResult.Ok;
      }
    }),
    boundSessionRelocation: {
      receiveSeal: async (
        value: ServiceSessionRelocationSeal,
        _signal?: AbortSignal,
        onInstalled?: () => void
      ) => {
        onInstalled?.();
        received.push('seal');
        if (received.filter((entry) => entry === 'seal').length === 1) {
          assert.deepEqual(value, seal);
          return sealed;
        }
        assert.deepEqual(value, selfSeal);
        return selfSealed;
      },
      receiveRoute: async (value: ServiceSessionRelocationRoute) => {
        received.push('route');
        //  The wire decode clears the sender actor nodeRid; a locally
        //  dispatched self-target control arrives unchanged.
        if (received.filter((entry) => entry === 'route').length === 1) {
          assert.deepEqual(value, { ...route, actor: { ...route.actor, nodeRid: '' } });
        } else {
          assert.deepEqual(value, selfRoute);
        }
      }
    }
  } as never);
  const dispatch = async (sourceNodeRid: string, bytes: Uint8Array) => {
    const part = Message.from(bytes);
    try {
      return await deliverControl(runtime, 'mesh-a', {
        sourceNodeRid,
        parts: [part]
      } as never);
    } finally {
      part.close();
    }
  };

  try {
    assert.equal(await dispatch('source', encodeSessionRelocationSeal(seal)), true);
    assert.deepEqual(received, ['seal']);
    assert.equal(sent.length, 1);
    assert.equal(sent[0]!.target, 'source');
    assert.deepEqual(readSessionSealed(sent[0]!.bytes), sealed);

    assert.equal(await dispatch('target', encodeSessionRelocationRoute(route)), true);
    assert.deepEqual(received, ['seal', 'route']);
    assert.equal(sent.length, 1, 'command 44 must not produce a routed ACK');

    //  This runtime is the session owner itself: a self-target 42/44 has
    //  no RouteMesh self connection and dispatches through the inbound
    //  handler locally without producing a wire submit.
    const pending = runtime.requestSessionRelocationSeal('mesh-a', 'session-owner', selfSeal);
    assert.equal(
      pending,
      runtime.requestSessionRelocationSeal('mesh-a', 'session-owner', selfSeal),
      'identical command 42 requests must share one waiter'
    );
    assert.deepEqual(await pending, selfSealed);
    assert.equal(sent.length, 1, 'self-target command 42 dispatches locally');
    assert.deepEqual(received, ['seal', 'route', 'seal']);

    await runtime.sendSessionRelocationRoute('mesh-a', 'session-owner', selfRoute);
    assert.equal(sent.length, 1, 'self-target command 44 dispatches locally');
    assert.deepEqual(received, ['seal', 'route', 'seal', 'route']);

    // A remote command 44 rejection is terminal for this one-way attempt:
    // it neither retries the identical control nor changes the committed
    // relocation terminal. The sealed Session performs its own timeout
    // cleanup; later recovery requires reconnect and explicit bind.
    rejectRouteSubmit = true;
    await runtime.sendSessionRelocationRoute('mesh-a', 'target', route);
    assert.equal(sent.length, 2, 'rejected command 44 has exactly one submit');
    assert.equal(sent[1]!.target, 'target');
    assert.deepEqual(readSessionRoute(sent[1]!.bytes), {
      ...route,
      actor: { ...route.actor, nodeRid: '' }
    });
    ownerAvailable = false;
    await assert.rejects(
      dispatch('source', encodeSessionRelocationSeal(seal)),
      (error: unknown) =>
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.Unavailable
    );
    assert.equal(sent.length, 2, 'a rejected command 42 must not send command 43');
    assert.equal(rejectedControls.length, 1);
    assert.equal(rejectedControls[0]!.outcome, 'dropped');
    assert.equal(rejectedControls[0]!.errorReason, 'location_unavailable');
  } finally {
    await runtime.dispose();
  }
});

test('exact duplicate Prepare shares restore while Data and Cutover stay one-way', async (t) => {
  const harness = createActorJoinHostHarness({ dropCutover: true });
  harness.location.liveLeases.set('source-owner', 3n);
  let preparations = 0;
  const compareExchange = harness.location.compareExchangeAuthority.bind(harness.location);
  harness.location.compareExchangeAuthority = async (key, expected, mutation) => {
    if (mutation.relocation?.phase === 'prepared') preparations++;
    return compareExchange(key, expected, mutation);
  };
  let release!: () => void, restoreEntered!: () => void;
  const heldRestore = new Promise<void>((resolve) => {
    release = resolve;
  });
  const restoring = new Promise<void>((resolve) => {
    restoreEntered = resolve;
  });
  let materializations = 0;
  const restore = harness.targetActorManager.prepareRelocationActor.bind(
    harness.targetActorManager
  );
  harness.targetActorManager.prepareRelocationActor = async (...args) => {
    materializations++;
    restoreEntered();
    await heldRestore;
    return restore(...args);
  };
  const relocation = harness.relocate();
  void relocation.catch(() => undefined);
  try {
    await restoring;
    const replies = await harness.deliverPrepareAgain(undefined, false);
    const foreignReplies = await harness.deliverPrepareAgain(4n, false);
    const conflicts = await harness.deliverPrepareAgain(undefined, true, 'length');
    const conflict = decodeServiceRelocationControlResponse(conflicts[0]!);
    assert.equal(conflict.kind, 'failed');
    if (conflict.kind === 'failed') assert.equal(conflict.failureCode, code.relocationDataLost);
    await turn();
    assert.equal(materializations, 1);
    assert.equal(replies.length, 0, 'duplicate awaits the same in-flight restore');
    assert.equal(
      foreignReplies.length,
      0,
      'different exact identity is discarded (relocation §4.2)'
    );
    assert.equal(harness.readyReplies.length, 0);
    release();
    await waitUntil(() => replies.length === 1 && harness.controlKinds.includes('cutover'));
    assert.equal(materializations, 1);
    assert.equal(harness.readyReplies.length, 1);
    assert.deepEqual(
      replies[0],
      harness.readyReplies[0],
      'both exact receipts share the same validated READY'
    );
    assert.equal(foreignReplies.length, 0);
    assert.equal(harness.targetStageCount(), 1);
    assert.equal(replies.length, 1);
    assert.equal(decodeServiceRelocationControlResponse(replies[0]!).kind, 'ready');
    assert.equal(harness.events.filter((value) => value === 'restore:hidden').length, 1);
    assert.equal(preparations, 1, 'duplicate receipt cannot prepare another reservation');
    assert.equal(harness.targetStageCount(), 1);
    assert.equal(harness.controlKinds.filter((kind) => kind === 'data').length, 1);
    assert.equal(harness.controlKinds.filter((kind) => kind === 'cutover').length, 1);
    assert.equal(
      harness.events.filter((value) => value === 'ready:submit').length,
      1,
      'one-way DATA/CUTOVER have no reply callback'
    );
    assert.equal(harness.prepareFingerprints.length, 1);
    harness.reachRestoreDeadline(t);
    await assert.rejects(relocation, /Preserve fence/);
    assert.equal(harness.location.preserves, 1);
  } finally {
    release();
    await harness.dispose();
  }
});

for (const restoreOutcome of ['ready', 'failed'] as const) {
  test(`Prepare manifest conflict preserves the original ${restoreOutcome} replay`, async (t) => {
    const harness = createActorJoinHostHarness({ readyResult: SubmitResult.NotConnected });
    harness.location.liveLeases.set('source-owner', 3n);
    let prepareCalls = 0;
    let release!: () => void;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const restore = harness.targetActorManager.prepareRelocationActor.bind(
      harness.targetActorManager
    );
    harness.targetActorManager.prepareRelocationActor = async (...args) => {
      prepareCalls++;
      await held;
      if (restoreOutcome === 'failed') {
        throw new ServiceRelocationDataLostError('restore manifest failed');
      }
      return restore(...args);
    };
    const relocation = harness.relocate();
    void relocation.catch(() => undefined);
    try {
      await waitUntil(() => prepareCalls === 1);
      const conflicts = await harness.deliverPrepareAgain(undefined, true, 'checksum');
      const conflict = decodeServiceRelocationControlResponse(conflicts[0]!);
      assert.equal(conflict.kind, 'failed');
      if (conflict.kind === 'failed') assert.equal(conflict.failureCode, code.relocationDataLost);
      assert.equal(prepareCalls, 1, 'conflict must not restart the existing restore');
      release();
      await harness.waitForReadyAttempt(1);
      const originalTerminal = harness.attemptedReplies[0]!;
      assert.equal(decodeServiceRelocationControlResponse(originalTerminal).kind, restoreOutcome);
      assert.deepEqual(await harness.deliverPrepareAgain(4n, false), []);
      const replay = await harness.deliverPrepareAgain();
      assert.deepEqual(
        replay,
        [originalTerminal],
        'the accepted restore outcome must still replay'
      );
      assert.equal(prepareCalls, 1);
      harness.reachRestoreDeadline(t);
      await assert.rejects(relocation, ZLinkBackendResultError);
      assert.equal(harness.location.preserves, 1);
    } finally {
      release();
      await harness.dispose();
    }
  });
}

test('the integrity fault gate fails the original Prepare with replayable DataLost', async () => {
  const prepare: ServiceMaintenanceRelocationPrepare = {
    kind: 'prepare',
    deadlineUnixMs: 1700000000000n,
    relocation: { high: 127n, low: 131n },
    targetAttemptGeneration: 1n,
    coordinator,
    target,
    initiatorRole: 'source',
    object,
    sourceNodeRid: 'source',
    sourceNodeGeneration: 2n,
    payloadTotalLength: 24n,
    payloadChunkCount: 1,
    payloadChecksumCrc32c: 123,
    applicationVersion: 4n
  };
  const gate = {
    consumeChecksumMismatch: () => false,
    consumeIdentityConflict: () => true
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    requests: fixtureRequestRuntime(),
    meshNode: () => ({}),
    providerResolver: {
      get: (token: unknown) =>
        token === ZLINK_INTERNAL_RELOCATION_INTEGRITY_FAULT_GATE ? gate : undefined
    }
  } as never);
  const sent: Buffer[] = [];
  const dispatch = async () => {
    const part = Message.from(encodeServiceRelocationControlRequest(prepare));
    try {
      await deliverControl(runtime, 'mesh-a', {
        kind: ReceiveKind.NodeRequest,
        sourceNodeRid: 'source',
        parts: [part],
        reply: (reply: Uint8Array | readonly Uint8Array[]) => {
          sent.push(Buffer.from(Array.isArray(reply) ? reply[0]! : reply));
          return SubmitResult.Ok;
        }
      } as never);
    } finally {
      part.close();
    }
  };
  try {
    await dispatch();
    await waitUntil(() => sent.length === 1);
    const terminal = decodeServiceRelocationControlResponse(sent[0]!);
    assert.equal(terminal.kind, 'failed');
    assert.equal(
      (terminal as ServiceMaintenanceRelocationFailed).failureCode,
      code.relocationDataLost
    );
    await dispatch();
    assert.equal(sent.length, 2);
    assert.deepEqual(sent[1], sent[0], 'fault terminal must replay without attempting Restore');
  } finally {
    await runtime.dispose();
  }
});

test('an explicit Failed(53) on the Prepare reply leg rejects promptly with its classified failure', async () => {
  for (const [failureCode, expectedKind] of [
    [code.relocationDataLost, ZLinkFrameworkErrorKind.DataLost],
    [code.requestFailed, ZLinkFrameworkErrorKind.InternalFailure]
  ] as const) {
    const harness = createActorJoinHostHarness({ explicitFailureCode: failureCode });
    try {
      const started = performance.now();
      await assert.rejects(harness.relocate(), (error: unknown) => {
        assert(error instanceof ZLinkFrameworkException);
        assert.equal(error.kind, expectedKind, `failureCode ${failureCode}`);
        return true;
      });
      assert(performance.now() - started < 1_000);
      assert(harness.events.includes('source:rolled-back'));
      assert.equal(harness.prepareFingerprints.length, 1);
      assert.equal(harness.location.preserves, 0);
      assert.equal(harness.location.commits, 0);
    } finally {
      await harness.dispose();
    }
  }
});

test('relocation failure codes use the shared error model fixture', () => {
  for (const row of frameworkErrorMappingFixture.send)
    assert.equal(
      relocationFailedFailureCode(
        new ZLinkFrameworkException(ZLinkFrameworkErrorKind[row.kind], 'fixture')
      ),
      row.codeOnlyFailureCode ?? row.failureCode,
      row.kind
    );
  assert.equal(
    relocationFailedFailureCode(new ServiceRelocationDataLostError('checksum')),
    code.relocationDataLost
  );
  assert.equal(
    relocationFailedFailureCode(new Error('untyped restore failure')),
    code.requestFailed
  );
});

test('cutover boundary reconciliation replaces a stale pre-reconnect span with the retransmitted whole batch', async () => {
  // Spec 28 §4.4: a retransmission after reconnect always resends the entire
  // boundary batch. If the target already buffered a partially received span
  // from before the disconnect, the retransmitted batch (declared by the
  // cutover's boundaryRecordCount/boundaryChecksumCrc32c) must replace it as
  // a whole rather than being appended after it.
  const runtime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    requests: fixtureRequestRuntime()
  } as never);
  const internals = runtime as unknown as {
    reconcileBoundaryRelay: (
      stage: { boundaryRelay: ServiceMaintenanceRelocationData[] },
      request: ServiceMaintenanceRelocationCutover,
      stagingId: string
    ) => void;
  };
  const record = (label: string): ServiceMaintenanceRelocationData =>
    ({
      kind: 'data',
      relocation: { high: 0n, low: 1n },
      targetAttemptGeneration: 1n,
      coordinator,
      senderRole: 'source',
      object,
      frozenRecord: { recordBytes: Buffer.from(label) }
    }) as unknown as ServiceMaintenanceRelocationData;

  try {
    const stale = [record('stale-0'), record('stale-1')];
    const fixture = require(goldenPath('relocation-control-v2.json')) as {
      canonical: { name: string; framesHex: string[] }[];
    };
    const retransmitted = fixture.canonical
      .filter(
        ({ name }) =>
          name === 'relocationDataPostCaptureIngress' ||
          name === 'relocationDataSecondBoundaryRecord'
      )
      .map(({ framesHex }) => {
        const control = decodeMaintenanceRelocationControl(
          framesHex.map((hex) => Buffer.from(hex, 'hex'))
        );
        if (control.kind !== 'data') return assert.fail('Expected Data.');
        return control;
      });
    const stage = { boundaryRelay: [...stale, ...retransmitted] };
    const boundary = require(goldenPath('canonical-wire-regressions-v2.json')).canonical.find(
      ({ name }: { name: string }) => name === 'H.boundaryChecksum'
    );
    const boundaryChecksumCrc32c = boundary.crc32c;
    assert.equal(
      computeBoundaryChecksum(retransmitted.map(({ frozenRecord }) => frozenRecord.recordBytes!)),
      boundaryChecksumCrc32c
    );
    assert.notEqual(
      computeBoundaryChecksum(
        [...retransmitted].reverse().map(({ frozenRecord }) => frozenRecord.recordBytes!)
      ),
      boundaryChecksumCrc32c
    );
    const cutover: ServiceMaintenanceRelocationCutover = {
      kind: 'cutover',
      relocation: { high: 0n, low: 1n },
      targetAttemptGeneration: 1n,
      coordinator,
      senderRole: 'source',
      object,
      boundaryRecordCount: BigInt(retransmitted.length),
      boundaryChecksumCrc32c
    };

    internals.reconcileBoundaryRelay(stage, cutover, 'stage-retransmit');

    assert.deepEqual(stage.boundaryRelay, retransmitted);

    const entry = fixture.canonical.find(
      ({ name }) => name === 'relocationDataPostCaptureIngress'
    )!;
    const [head, payload] = entry.framesHex.map((hex) => Buffer.from(hex, 'hex'));
    const headReader = Reader.create(head!);
    const commandTag = headReader.uint32();
    const data = headReader.bytes();
    const original = Buffer.from(boundary.frozenRecordHex[0], 'hex');
    const originalField = Writer.create()
      .uint32((6 << 3) | 2)
      .bytes(original)
      .finish();
    assert.deepEqual(
      Buffer.from(data.subarray(data.length - originalField.length)),
      Buffer.from(originalField)
    );
    const extended = Buffer.concat([
      original,
      Writer.create()
        .uint32(127 << 3)
        .uint32(1)
        .finish()
    ]);
    const extendedData = Buffer.concat([
      data.subarray(0, data.length - originalField.length),
      Writer.create()
        .uint32((6 << 3) | 2)
        .bytes(extended)
        .finish()
    ]);
    const extendedHead = Writer.create().uint32(commandTag).bytes(extendedData).finish();
    const received = decodeMaintenanceRelocationControl([extendedHead, payload!]);
    if (received.kind !== 'data') return assert.fail('Expected Data.');
    assert.deepEqual(received.frozenRecord.wire, retransmitted[0]!.frozenRecord.wire);
    assert.deepEqual(Buffer.from(received.frozenRecord.recordBytes!), extended);
    const extendedStage = { boundaryRelay: [received, retransmitted[1]!] };
    assert.throws(
      () => internals.reconcileBoundaryRelay(extendedStage, cutover, 'stage-extended'),
      /boundary confirmation mismatch/
    );
    internals.reconcileBoundaryRelay(
      extendedStage,
      {
        ...cutover,
        boundaryChecksumCrc32c: computeBoundaryChecksum([
          extended,
          retransmitted[1]!.frozenRecord.recordBytes!
        ])
      },
      'stage-extended'
    );
  } finally {
    await runtime.dispose();
  }
});

test('cutover boundary reconciliation throws on an unordered-connection defect that no retransmission can explain', async () => {
  const runtime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    requests: fixtureRequestRuntime()
  } as never);
  const internals = runtime as unknown as {
    reconcileBoundaryRelay: (
      stage: { boundaryRelay: ServiceMaintenanceRelocationData[] },
      request: ServiceMaintenanceRelocationCutover,
      stagingId: string
    ) => void;
  };
  const record = (label: string): ServiceMaintenanceRelocationData =>
    ({
      kind: 'data',
      relocation: { high: 0n, low: 1n },
      targetAttemptGeneration: 1n,
      coordinator,
      senderRole: 'source',
      object,
      frozenRecord: { recordBytes: Buffer.from(label) }
    }) as unknown as ServiceMaintenanceRelocationData;

  try {
    const stage = { boundaryRelay: [record('only-0')] };
    const cutover: ServiceMaintenanceRelocationCutover = {
      kind: 'cutover',
      relocation: { high: 0n, low: 1n },
      targetAttemptGeneration: 1n,
      coordinator,
      senderRole: 'source',
      object,
      boundaryRecordCount: 2n,
      boundaryChecksumCrc32c: 0
    };

    assert.throws(
      () => internals.reconcileBoundaryRelay(stage, cutover, 'stage-mismatch'),
      /boundary confirmation mismatch/
    );
  } finally {
    await runtime.dispose();
  }
});

function targetCasFixture() {
  const actorKey = encodeAuthorityKey('actor', object.actorId);
  const sourceIdentity = {
    actorType: 'Player',
    actor: {
      actorId: object.actorId,
      objectGeneration: object.objectGeneration,
      meshName: 'mesh-a',
      nodeRid: coordinator.nodeRid
    },
    meshName: 'mesh-a',
    owner: { ownerId: coordinator.ownerId, leaseGeneration: coordinator.leaseGeneration },
    ownerNodeGeneration: coordinator.nodeGeneration,
    spotId: 'source-entry',
    spotGeneration: coordinator.nodeGeneration,
    spotKind: ZLinkSpotKind.Entry
  } as const;
  const envelope = {
    aggregateId: '00000000-0000-0000-0000-000000000011',
    aggregateGeneration: 1n,
    participants: [
      {
        key: actorKey.value,
        objectKind: 'actor',
        stableType: 'Player',
        objectGeneration: object.objectGeneration,
        authorityOwnerGeneration: object.expectedAuthorityOwnerGeneration,
        applicationState: Buffer.alloc(0),
        boundSessionState: Buffer.alloc(0),
        queuedMessages: [],
        timers: []
      }
    ],
    memberships: [
      {
        actorKey: actorKey.value,
        spotKey: encodeAuthorityKey('user_spot', 'entry-target').value,
        spotObjectGeneration: 6n,
        membershipEpoch: 1n
      }
    ]
  } as const;
  const expected: ZLinkAuthoritySnapshot = {
    kind: 'snapshot',
    storeVersion: { value: 'source-v1' } as never,
    payload: encodeActorAuthorityIdentity(sourceIdentity),
    objectGeneration: object.objectGeneration,
    authorityOwnerGeneration: object.expectedAuthorityOwnerGeneration,
    ownerId: coordinator.ownerId,
    ownerLeaseGeneration: coordinator.leaseGeneration,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: { meshName: 'mesh-a', rid: 'source' },
      descriptorLifecycleGeneration: coordinator.nodeGeneration,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date()
  };
  const prepare: ServiceMaintenanceRelocationPrepare = {
    kind: 'prepare',
    deadlineUnixMs: 1700000000000n,
    relocation: { high: 0n, low: 17n },
    targetAttemptGeneration: 1n,
    coordinator,
    target,
    initiatorRole: 'source',
    object,
    sourceNodeRid: coordinator.nodeRid,
    sourceNodeGeneration: coordinator.nodeGeneration,
    payloadTotalLength: 24n,
    payloadChunkCount: 1,
    payloadChecksumCrc32c: 1,
    applicationVersion: 4n
  };
  const committedAuthority: ZLinkAuthoritySnapshot = {
    ...expected,
    storeVersion: { value: 'target-v2' } as never,
    payload: encodeActorAuthorityIdentity({
      ...sourceIdentity,
      actor: { ...sourceIdentity.actor, nodeRid: target.nodeRid },
      owner: { ownerId: target.ownerId, leaseGeneration: target.ownerLeaseGeneration },
      ownerNodeGeneration: target.nodeGeneration
    }),
    authorityOwnerGeneration: expected.authorityOwnerGeneration + 1n,
    ownerId: target.ownerId,
    ownerLeaseGeneration: target.ownerLeaseGeneration,
    allocation: {
      ...expected.allocation,
      descriptor: { meshName: 'mesh-a', rid: target.nodeRid },
      descriptorLifecycleGeneration: target.nodeGeneration
    }
  };
  const commit = (
    runtime: ZLinkHostServiceRelocationRuntime
  ): Promise<ZLinkAuthoritySnapshot | undefined> => {
    const stage = {
      offer: {
        prepare,
        prepareFingerprint: 'prepare',
        authenticatedSourceNodeRid: coordinator.nodeRid,
        envelope
      },
      // Only a verified cutover lets the target submit its CAS (spec 28 §4.4).
      cutoverReceived: true,
      boundaryRelay: [],
      staging: { primaryAuthorityKey: actorKey, envelope, hidden: new Map() }
    };
    (
      runtime as unknown as {
        targetStages: Map<string, unknown>;
      }
    ).targetStages.set(
      `${prepare.relocation.high}:${prepare.relocation.low}:${prepare.targetAttemptGeneration}`,
      stage
    );
    return (
      runtime as unknown as {
        commitTargetReservation(
          stage: unknown,
          reservation: unknown
        ): Promise<ZLinkAuthoritySnapshot | undefined>;
      }
    ).commitTargetReservation(stage, {
      prepared: {
        fence: {
          aggregateId: { value: envelope.aggregateId },
          aggregateGeneration: envelope.aggregateGeneration
        },
        plan: {
          envelope,
          participants: [
            {
              key: actorKey,
              expected,
              ownerTransition: 'newOwner',
              authorityPayload: expected.payload,
              membershipMutation: Buffer.from('membership')
            }
          ],
          targetDescriptor: { meshName: 'mesh-a', rid: target.nodeRid },
          targetDescriptorLifecycleGeneration: target.nodeGeneration,
          capacity: expected.allocation.capacity,
          targetOwner: {
            ownerId: target.ownerId,
            leaseGeneration: target.ownerLeaseGeneration
          }
        }
      }
    });
  };
  return {
    envelope,
    expected,
    committedAuthority,
    // The settlement retry timer is unref'd like every runtime timer; the
    // test keeps its own event loop alive while the settlement runs.
    commit: async (runtime: ZLinkHostServiceRelocationRuntime) => {
      const keepAlive = setInterval(() => undefined, 1_000);
      try {
        return await commit(runtime);
      } finally {
        clearInterval(keepAlive);
      }
    }
  };
}

for (const operation of ['read', 'lease', 'preserve'] as const) {
  for (const error of [
    new TypeError('invalid source key'),
    new RangeError('invalid source bound')
  ]) {
    test(`source settlement propagates ${error.name} from Store ${operation}`, async () => {
      const fixture = targetCasFixture();
      let calls = 0;
      const runtime = new ZLinkHostServiceRelocationRuntime({
        requests: fixtureRequestRuntime(),
        locationStore: () => ({
          readAuthority: async () => {
            if (operation === 'read' && ++calls === 1) throw error;
            return calls > 0 && operation !== 'lease'
              ? fixture.committedAuthority
              : fixture.expected;
          },
          readOwnerLease: async () => {
            if (operation === 'lease' && ++calls === 1) throw error;
            return {
              kind: 'found',
              token: {
                ownerId: fixture.expected.ownerId,
                leaseGeneration: fixture.expected.ownerLeaseGeneration
              },
              leaseExpiresAt: new Date(Date.now() + 60_000),
              storeNow: new Date()
            };
          },
          compareExchangeAuthority: async () => {
            if (operation === 'preserve' && ++calls === 1) throw error;
            return { kind: 'stored' };
          }
        })
      } as never);
      const source = runtime as unknown as {
        settleSourceAuthority(...args: unknown[]): Promise<unknown>;
      };
      await assert.rejects(
        source.settleSourceAuthority(
          fixture.envelope,
          fixture.expected,
          target,
          () => -Infinity,
          {}
        ),
        (observed) => observed === error
      );
      assert.equal(calls, 1);
    });
  }
}

test('source settlement retains its fence after a provider read failure', async () => {
  const fixture = targetCasFixture();
  let reads = 0;
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    locationStore: () => ({
      readAuthority: async () => {
        if (++reads === 1) throw new Error('Store response lost');
        return fixture.committedAuthority;
      }
    })
  } as never);
  const source = runtime as unknown as {
    settleSourceAuthority(...args: unknown[]): Promise<unknown>;
  };
  assert.deepEqual(
    await source.settleSourceAuthority(
      fixture.envelope,
      fixture.expected,
      target,
      () => Infinity,
      {}
    ),
    {
      kind: 'target',
      followAuthorities: new Map([
        [fixture.envelope.participants[0].key, fixture.committedAuthority]
      ])
    }
  );
  assert.equal(reads, 2);
});

test('target-only CAS reconciles an unknown response to the exact committed owner', async () => {
  const fixture = targetCasFixture();
  let current = fixture.expected;
  let writes = 0;
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    locationStore: () => ({
      commitAggregate: async () => {
        writes += 1;
        current = fixture.committedAuthority;
        throw new Error('commit response lost');
      },
      readAuthority: async () => current
    })
  } as never);
  const committed = await fixture.commit(runtime);

  assert.equal(writes, 1);
  assert.equal(committed?.ownerId, target.ownerId);
  assert.equal(committed?.authorityOwnerGeneration, 12n);
});

test('target-only CAS rejects sealed source bytes on a row with the target owner fence', async () => {
  const fixture = targetCasFixture();
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    locationStore: () => ({
      commitAggregate: async () => ({ kind: 'committed' }),
      readAuthority: async () => ({
        ...fixture.committedAuthority,
        payload: fixture.expected.payload
      })
    })
  } as never);

  assert.equal(await fixture.commit(runtime), undefined);
});

test('target CAS propagates public Store invalid key during reconciliation', async () => {
  const store = new ZLinkInMemoryLocationRepository();
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    locationStore: () => store
  } as never);
  const read = runtime as unknown as {
    readAggregateForCommitRetry(prepared: unknown): Promise<unknown>;
  };
  await assert.rejects(
    read.readAggregateForCommitRetry({
      plan: {
        targetDescriptor: { rid: 'target' },
        targetDescriptorLifecycleGeneration: 1n,
        targetOwner: { ownerId: 'target-owner', leaseGeneration: 1n },
        participants: [{ key: { value: '' } }]
      }
    }),
    { name: 'TypeError', message: /authority key/ }
  );
});

for (const validationError of [
  new TypeError('invalid aggregate'),
  new RangeError('invalid bound')
]) {
  for (const operation of ['commit', 'read', 'lease'] as const) {
    test(`target CAS propagates ${validationError.name} from Store ${operation}`, async () => {
      const fixture = targetCasFixture();
      let calls = 0;
      const runtime = new ZLinkHostServiceRelocationRuntime({
        requests: fixtureRequestRuntime(),
        locationStore: () => ({
          commitAggregate: async () => {
            if (operation === 'commit' && ++calls === 1) throw validationError;
            if (operation === 'lease') throw new Error('commit response lost');
            return { kind: 'stale' };
          },
          readAuthority: async () => {
            if (operation === 'read' && ++calls === 1) throw validationError;
            return fixture.expected;
          },
          readOwnerLease: async () => {
            if (operation === 'lease' && ++calls === 1) throw validationError;
            return { kind: 'missing', storeNow: new Date() };
          }
        })
      } as never);
      await assert.rejects(fixture.commit(runtime), (error) => error === validationError);
      assert.equal(calls, 1, 'caller validation cannot be retried as an unknown Store result');
    });
  }
}

test('target CAS resubmits indeterminate results with no deadline while the target lease is valid', async () => {
  const fixture = targetCasFixture();
  let current = fixture.expected;
  let writes = 0;
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    locationStore: () => ({
      commitAggregate: async () => {
        writes += 1;
        if (writes < 3) throw new Error('commit response lost before the write');
        current = fixture.committedAuthority;
        return { kind: 'committed' };
      },
      readAuthority: async () => current,
      readOwnerLease: async (ownerId: string) => ({
        kind: 'found',
        token: { ownerId, leaseGeneration: target.ownerLeaseGeneration },
        leaseExpiresAt: new Date(Date.now() + 60_000),
        storeNow: new Date()
      })
    })
  } as never);
  const committed = await fixture.commit(runtime);
  assert.equal(writes, 3, 'the same NewOwner CAS is resubmitted, never abandoned');
  assert.equal(committed?.ownerId, target.ownerId);
});

test(
  'target CAS discards staging when the target lease ends before commit confirmation',
  { timeout: 5_000 },
  async () => {
    const fixture = targetCasFixture();
    let writes = 0;
    const runtime = new ZLinkHostServiceRelocationRuntime({
      requests: fixtureRequestRuntime(),
      locationStore: () => ({
        commitAggregate: async () => {
          writes += 1;
          throw new Error('commit result unknown');
        },
        readAuthority: async () => fixture.expected,
        readOwnerLease: async () => ({ kind: 'missing', storeNow: new Date() })
      })
    } as never);
    assert.equal(await fixture.commit(runtime), undefined);
    assert.equal(writes, 1);
  }
);

test(
  'target CAS discards staging on a definitive conflict that excludes its commit',
  { timeout: 5_000 },
  async () => {
    const fixture = targetCasFixture();
    let writes = 0;
    const runtime = new ZLinkHostServiceRelocationRuntime({
      requests: fixtureRequestRuntime(),
      locationStore: () => ({
        commitAggregate: async () => {
          writes += 1;
          return { kind: 'stale' };
        },
        readAuthority: async () => fixture.expected,
        readOwnerLease: async (ownerId: string) => ({
          kind: 'found',
          token: { ownerId, leaseGeneration: target.ownerLeaseGeneration },
          leaseExpiresAt: new Date(Date.now() + 60_000),
          storeNow: new Date()
        })
      })
    } as never);
    assert.equal(await fixture.commit(runtime), undefined);
    assert.equal(writes, 1);
  }
);

test('host relocation reports units settled on both sides as an authority error, all-source as a plain block', async () => {
  const run = async (committed: ReadonlySet<string>) => {
    const actorStates = ['actor-a', 'actor-b'].map((actorId) => ({
      actorId,
      actor: {},
      meshName: 'mesh-a'
    }));
    const runtime = new ZLinkHostServiceRelocationRuntime({
      requests: fixtureRequestRuntime(),
      currentOwner: () => coordinator,
      spotManager: () => ({ relocationActivations: () => [] }),
      actorManager: () => ({
        snapshotStates: () => actorStates,
        getState: (actorId: string) => actorStates.find((state) => state.actorId === actorId)
      })
    } as never);
    (runtime as any).relocateStandaloneActor = async (
      _mesh: string,
      state: { actorId: string }
    ) => {
      if (!committed.has(state.actorId)) {
        throw new Error(`Relocation of '${state.actorId}' ended by the source Preserve fence.`);
      }
    };
    return await runtime.relocateMesh('mesh-a');
  };
  await assert.rejects(
    run(new Set(['actor-a'])),
    (error: unknown) => error instanceof Error && error.name === 'ServiceRelocationAuthorityError'
  );
  await assert.rejects(
    run(new Set()),
    (error: unknown) =>
      error instanceof Error &&
      error.name !== 'ServiceRelocationAuthorityError' &&
      /Preserve fence/.test(error.message)
  );
  await run(new Set(['actor-a', 'actor-b']));
});

function createHostRelocationBatchHarness() {
  class Room {}
  const spotId = 'spot-wide';
  const events: string[] = [];
  const prepares: ServiceMaintenanceRelocationPrepare[] = [];
  const actorBarriers = new Map(
    ['entry-a', 'entry-b'].map((actorId) => {
      let resolve!: () => void;
      let reject!: (error: Error) => void;
      const promise = new Promise<void>((complete, fail) => {
        resolve = complete;
        reject = fail;
      });
      return [actorId, { promise, resolve, reject }];
    })
  );
  const actorStates = Array.from(actorBarriers.keys(), (actorId) => ({
    actorId,
    actor: {},
    meshName: 'mesh-a',
    spotId: 'source-entry'
  }));
  const activation = {
    spotId,
    spot: new Room(),
    spotType: Room,
    domain: { kind: 'user' },
    executionMode: ZLinkUserSpotExecutionMode.SpotWide,
    serial: { executeControlLifecycleOperation: (run: () => Promise<void>) => run() },
    captureRelocation: async () => ({ timers: [] }),
    abortRelocation: () => true
  };
  const location = actorJoinLocationStore(
    {
      kind: 'snapshot',
      storeVersion: { value: 'source-v1' } as never,
      payload: Buffer.alloc(0),
      objectGeneration: 5n,
      authorityOwnerGeneration: 11n,
      ownerId: coordinator.ownerId,
      ownerLeaseGeneration: coordinator.leaseGeneration,
      allocation: {
        state: 'active',
        objectKind: 'user_spot',
        stableType: 'Room',
        descriptor: { meshName: 'mesh-a', rid: coordinator.nodeRid },
        descriptorLifecycleGeneration: coordinator.nodeGeneration,
        capacity: { actors: 0, spots: 1 }
      },
      storeNow: new Date()
    },
    events
  );
  const capacity = { limit: 0, active: 0, reserved: 0 };
  const roomType = { objectKind: 'user_spot', stableType: 'Room' };
  const admissions = new ZLinkFormalRemoteActorAdmissionRegistry();
  const targetDescriptor = {
    rid: target.nodeRid,
    lifecycleGeneration: target.nodeGeneration,
    ownerId: target.ownerId,
    leaseGeneration: target.ownerLeaseGeneration,
    applicationVersion: 4n,
    state: ZLinkFrameworkRuntimeState.Serving,
    objectRole: ZLinkObjectRole.Server,
    placementWeight: 1,
    activationConcurrency: capacity,
    populationCapacity: {
      actors: capacity,
      spots: capacity,
      spotTypes: [{ ...roomType, ...capacity }]
    },
    objectCapabilities: [{ ...roomType, policy: 'recreate' }]
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    currentOwner: () => coordinator,
    registration: {
      spotNodes: new Map([
        [
          'mesh-a',
          {
            spotFactoryRegistrations: {
              Room: { implementation: Room, relocation: { kind: 'recreate' } }
            }
          }
        ]
      ])
    },
    spotManager: () => ({
      formalRemoteActorAdmissions: admissions,
      relocationActivations: () => [activation],
      isSpotClosing: () => false,
      pendingSpotCloseDecision: () => undefined
    }),
    actorManager: () => ({
      snapshotStates: () => actorStates,
      getState: (actorId: string) => actorStates.find((state) => state.actorId === actorId)
    }),
    locationStore: () => location,
    liveDescriptors: async () => [targetDescriptor],
    meshNode: () => ({
      status: () => ({
        routingId: coordinator.nodeRid,
        lifecycleGeneration: coordinator.nodeGeneration
      }),
      peers: () => [
        {
          routingId: target.nodeRid,
          lifecycleGeneration: target.nodeGeneration,
          state: MeshPeerRuntimeState.Serving
        }
      ],
      async requestInfrastructureControlFrames(_rid: string, frames: readonly Uint8Array[]) {
        const prepare = readRelocationControl(Buffer.from(frames[0]!));
        assert.equal(prepare?.kind, 'prepare');
        assert.equal(prepare.object.kind, 'userSpot');
        assert.equal(prepare.object.spotId, spotId);
        prepares.push(prepare);
        events.push('spot-wide:prepare');
        // An explicit target rejection finishes the Spot unit without a second runtime.
        return [
          encodeServiceRelocationControlResponse({
            ...prepare,
            kind: 'failed',
            senderRole: 'target',
            failureCode: code.requestFailed
          })
        ];
      }
    })
  } as never);
  runtime.relocateStandaloneActor = async (_mesh, { actorId }) => {
    events.push(`${actorId}:started`);
    try {
      await actorBarriers.get(actorId)!.promise;
    } finally {
      events.push(`${actorId}:terminal`);
    }
  };
  return { runtime, actorBarriers, events, prepares, activation, targetDescriptor };
}

test('PerActor Spot shell excludes Spot timers from relocation payload', async (t) => {
  const { runtime, activation: fixture, targetDescriptor } = createHostRelocationBatchHarness();
  const serial = new ZLinkSpotSerialTurnExecutor(true, fixture.spotId as never);
  const timers = new ZLinkSpotTimerRegistry();
  const activation = new ZLinkSpotActivation({
    meshName: 'mesh-a',
    spotId: fixture.spotId,
    domain: {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.PerActor,
      relocationCoordinationMode: 'framework_managed'
    },
    spotType: fixture.spotType,
    spot: fixture.spot,
    serial,
    timers,
    actorHandlers: {},
    handlers: {}
  } as never);
  class TimerHandler {
    async handle(): Promise<void> {}
  }
  await timers.add(
    'spot-timer',
    60_000,
    undefined,
    TimerHandler as never,
    serial,
    fixture.spot as never
  );
  let captured:
    | Awaited<ReturnType<ServiceRelocationObjectCaptureOwner['captureUserSpotAggregate']>>
    | undefined;
  const originalCapture = ServiceRelocationObjectCaptureOwner.prototype.captureUserSpotAggregate;
  const stopped = new Error('Capture observed.');
  t.mock.method(
    ServiceRelocationObjectCaptureOwner.prototype,
    'captureUserSpotAggregate',
    async (
      ...args: Parameters<ServiceRelocationObjectCaptureOwner['captureUserSpotAggregate']>
    ) => {
      captured = await originalCapture.call(new ServiceRelocationObjectCaptureOwner(), ...args);
      await captured.abortSource();
      throw stopped;
    }
  );
  try {
    await assert.rejects(
      runtime.relocatePerActorSpotShell('mesh-a', activation, targetDescriptor as never, undefined),
      stopped
    );
    assert.notEqual(captured, undefined);
    assert.deepEqual(captured!.envelope.participants[0]!.timers, []);
  } finally {
    await timers.dispose();
  }
});

for (const scenario of ['held', 'rejected', 'successful'] as const) {
  test(`host relocation batch 2 ${scenario} before SpotWide PREPARE`, async () => {
    const { runtime, actorBarriers, events, prepares } = createHostRelocationBatchHarness();
    let hostTerminal = false;
    const operation = runtime.relocateMesh('mesh-a').finally(() => {
      hostTerminal = true;
    });
    const outcome = operation.catch((error: unknown) => error);
    const actorA = actorBarriers.get('entry-a')!;
    const actorB = actorBarriers.get('entry-b')!;
    try {
      await waitUntil(
        () => events.includes('entry-a:started') && events.includes('entry-b:started')
      );
      if (scenario === 'held') {
        await turn();
        assert.equal(prepares.length, 0, 'both independent Actors are still in flight');
        return;
      }
      if (scenario === 'rejected') {
        const rejection = new Error('Entry Actor relocation rejected.');
        actorA.reject(rejection);
        await turn();
        assert.ok(events.includes('entry-a:terminal'));
        assert.equal(hostTerminal, false, 'the already-started Actor must settle');
        assert.equal(prepares.length, 0, 'a rejected Actor prevents SpotWide PREPARE');
        actorB.resolve();
        const failure = await outcome;
        assert(failure instanceof Error);
        assert.equal(failure.name, 'ServiceRelocationAuthorityError');
        assert.equal(failure.cause, rejection);
        assert.ok(events.includes('entry-b:terminal'));
        assert.equal(prepares.length, 0, 'the failed batch cannot start SpotWide PREPARE');
        return;
      }

      actorA.resolve();
      await turn();
      assert.ok(events.includes('entry-a:terminal'));
      actorB.resolve();
      const failure = await outcome;
      assert(failure instanceof Error);
      assert.equal(failure.name, 'ServiceRelocationAuthorityError');
      assert.equal(prepares.length, 1, String(failure.cause));
      assert.deepEqual(
        events.filter((event) => event.endsWith(':terminal') || event === 'spot-wide:prepare'),
        ['entry-a:terminal', 'entry-b:terminal', 'spot-wide:prepare']
      );
    } finally {
      actorA.resolve();
      actorB.resolve();
      await outcome;
      await runtime.dispose();
    }
  });
}

test('target-ready application authority contains no relocation publication', () => {
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime()
  } as never);
  const sourceAuthority = encodeActorAuthorityIdentity({
    actorType: 'Player',
    actor: {
      nodeRid: coordinator.nodeRid,
      actorId: object.actorId,
      objectGeneration: object.objectGeneration,
      meshName: 'mesh-a'
    },
    meshName: 'mesh-a',
    ownerNodeGeneration: coordinator.nodeGeneration,
    owner: {
      ownerId: coordinator.ownerId,
      leaseGeneration: coordinator.leaseGeneration
    },
    spotId: 'source-entry',
    spotGeneration: coordinator.nodeGeneration,
    spotKind: ZLinkSpotKind.Entry
  });
  const projected = (
    runtime as unknown as {
      authorityPayloadForTarget(payload: Uint8Array, target: unknown): Uint8Array;
    }
  ).authorityPayloadForTarget(
    sourceAuthority,

    {
      owner: {
        ownerId: target.ownerId,
        leaseGeneration: target.ownerLeaseGeneration
      },
      meshName: 'mesh-a',
      nodeRid: target.nodeRid,
      nodeGeneration: target.nodeGeneration,
      objectGeneration: object.objectGeneration,
      actorSpotId: 'target-entry',
      actorSpotGeneration: target.nodeGeneration,
      actorSpotKind: ZLinkSpotKind.Entry
    }
  );
  assert.equal(new CanonicalRelocationAuthorityFixture().read(projected), undefined);
  assert.equal(Buffer.from(projected).subarray(0, 4).toString(), 'ZLAU');
});

test('ActorJoin without captured requests normalizes before completion and preserves Session route order', async () => {
  const events: string[] = [];
  const actor = { context: { actorId: 'actor-join', meshName: 'mesh-a' } };
  const key = encodeAuthorityKey('actor', actor.context.actorId);
  const nativeRef = { actorId: 'actor-join', generation: 5n, nodeRid: 'target' };
  const authority = {
    kind: 'snapshot',
    storeVersion: { value: 'target-v2' } as never,
    payload: Buffer.alloc(0),
    objectGeneration: 5n,
    authorityOwnerGeneration: 12n,
    ownerId: 'target-owner',
    ownerLeaseGeneration: 14n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: { meshName: 'mesh-a', rid: 'target' },
      descriptorLifecycleGeneration: 6n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date()
  } as ZLinkAuthoritySnapshot;
  const admissions = new ZLinkFormalRemoteActorAdmissionRegistry();
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    actorManager: () => ({ getState: () => ({ nativeActorRef: nativeRef }) }),
    spotManager: () => ({
      formalRemoteActorAdmissions: admissions,
      async finalizeActorJoinRelocation(
        _meshName: string,
        _relocationId: string,
        _actor: unknown,
        _actorRef: unknown,
        submitSourceLeave: (sourceNodeRid: string) => Promise<void>,
        _signal?: AbortSignal,
        beforeJoinCompletion?: () => Promise<void>
      ) {
        events.push('onJoined');
        await submitSourceLeave('source');
        await beforeJoinCompletion?.();
        events.push('accepted');
        return true;
      }
    }),
    meshNode: () => ({
      async sendInfrastructureControl() {
        events.push('sourceLeave:submit');
        return SubmitResult.NotConnected;
      }
    }),
    actorTransfer: {
      async publishRoutedActorOwnership() {
        events.push('command44');
      }
    },
    invalidateActorRoute: (actorId: string) => {
      assert.equal(actorId, 'actor-join');
      events.push('actorRoute:invalidated');
    }
  } as never);
  runtime.commitTargetReservation = async () => {
    events.push('cas');
    return authority;
  };
  runtime.targetReplyRelayCoordinator = () => ({}) as never;
  runtime.clearTargetRelocationPublication = async () => {
    events.push('publication:clear');
    return authority;
  };
  const envelope = {
    aggregateId: '00000000-0000-0000-0000-000000000021',
    aggregateGeneration: 1n,
    participants: [],
    memberships: []
  };
  const hidden = {
    actor,
    replayPackets: []
  };
  const stage = {
    offer: {
      prepareFingerprint: 'actor-join',
      reservation: {
        prepared: {
          actor: {
            expected: {
              ...authority,
              payload: encodeActorAuthorityIdentity({
                actorType: 'Player',
                actor: {
                  actorId: actor.context.actorId,
                  meshName: 'mesh-a',
                  nodeRid: 'source',
                  objectGeneration: 5n
                },
                meshName: 'mesh-a',
                ownerNodeGeneration: 2n,
                owner: { ownerId: 'source-owner', leaseGeneration: 3n },
                spotId: 'source-room',
                spotGeneration: 4n,
                spotKind: ZLinkSpotKind.User
              })
            }
          }
        }
      }
    },
    owner: {
      async publish() {
        events.push('route:closed');
      },
      async normalize() {
        events.push('queue:merged');
      },
      async openAdmission() {
        events.push('dispatch:open');
      }
    },
    staging: {
      primaryAuthorityKey: key,
      envelope,
      hidden: new Map([[key.value, hidden]])
    },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission: () => undefined,
    releaseActivation: () => undefined
  };
  const stopObserving = observeRelocationWarnings(() => events.push('sourceLeave:warning'));
  try {
    await runtime.finalizeTargetStage('mesh-a', 'actor-join-stage', stage as never);
  } finally {
    stopObserving();
    await runtime.dispose();
  }

  assert.deepEqual(events, [
    'cas',
    'route:closed',
    'queue:merged',
    'command44',
    'onJoined',
    'sourceLeave:submit',
    'sourceLeave:warning',
    'publication:clear',
    'accepted',
    'dispatch:open'
  ]);
});

test('target admission opens after one publication-clear conflict and a later cleanup clears it', async () => {
  const events: string[] = [];
  const key = encodeAuthorityKey('actor', 'actor-clear-retry');
  const codec = new CanonicalRelocationAuthorityFixture();
  const publication = {
    reference: 'relocation-root',
    checksumCrc32c: 7,
    aggregateId: '00000000-0000-0000-0000-000000000022',
    aggregateGeneration: 1n,
    targetOwnerId: target.ownerId,
    targetOwnerLeaseGeneration: target.ownerLeaseGeneration
  } as const;
  let current = {
    kind: 'snapshot',
    storeVersion: { value: 'target-v2' } as never,
    payload: codec.publish(
      encodeActorAuthorityIdentity({
        actorType: 'Player',
        actor: {
          actorId: 'actor-clear-retry',
          meshName: 'mesh-a',
          nodeRid: target.nodeRid,
          objectGeneration: 5n
        },
        meshName: 'mesh-a',
        ownerNodeGeneration: target.nodeGeneration,
        owner: { ownerId: target.ownerId, leaseGeneration: target.ownerLeaseGeneration },
        spotId: 'target-entry',
        spotGeneration: target.nodeGeneration,
        spotKind: ZLinkSpotKind.Entry
      }),
      publication
    ),
    objectGeneration: 5n,
    authorityOwnerGeneration: 12n,
    ownerId: target.ownerId,
    ownerLeaseGeneration: target.ownerLeaseGeneration,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: { meshName: 'mesh-a', rid: 'target' },
      descriptorLifecycleGeneration: 6n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date()
  } as ZLinkAuthoritySnapshot;
  let conflictsRemaining = 1;
  let clearAttempts = 0;
  let actorAvailable = false;
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    spotManager: () => undefined,
    locationStore: () => ({
      async normalizeCommittedParticipant() {
        throw new Error('participant cleanup failed');
      },
      async readAuthority() {
        return current;
      },
      async compareExchangeAuthority(
        _key: unknown,
        _version: unknown,
        mutation: { payload: Uint8Array; relocation?: ZLinkAuthoritySnapshot['relocation'] | null }
      ) {
        clearAttempts += 1;
        if (conflictsRemaining > 0) {
          conflictsRemaining -= 1;
          return { kind: 'conflict' };
        }
        current = {
          ...current,
          storeVersion: { value: `target-v${clearAttempts + 2}` } as never,
          payload: Buffer.from(mutation.payload),
          relocation:
            mutation.relocation === undefined
              ? current.relocation
              : (mutation.relocation ?? undefined)
        };
        return { kind: 'stored' };
      }
    }),
    metrics: {
      count(name: string) {
        events.push(`metric:${name}`);
      },
      duration() {}
    }
  } as never);
  runtime.commitTargetReservation = async () => current;
  runtime.targetReplyRelayCoordinator = () => ({}) as never;
  const envelope = {
    aggregateId: publication.aggregateId,
    aggregateGeneration: publication.aggregateGeneration,
    participants: [],
    memberships: []
  };
  const stage = {
    offer: { prepareFingerprint: 'clear-retry' },
    owner: {
      async normalize() {},
      async publish() {},
      async openAdmission() {
        actorAvailable = true;
      }
    },
    staging: {
      primaryAuthorityKey: key,
      envelope,
      hidden: new Map()
    },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission: () => undefined,
    releaseActivation: () => undefined
  };
  const stopObserving = observeRelocationWarnings((marker) => events.push(marker));
  try {
    await runtime.finalizeTargetStage('mesh-a', 'clear-retry-stage', stage as never);
    assert.equal(
      actorAvailable,
      true,
      'the committed Actor must be dispatchable after clear conflicts'
    );
    assert.equal(stage.phase, 'open');
    // One CAS against the committed snapshot decides; a conflict is recorded,
    // not retried (the target owner is the only writer of that row).
    assert.equal(clearAttempts, 1);
    assert.deepEqual(events, [
      '[zlink.runtime.relocation.publication_clear_failed]',
      'metric:zlink.relocation.publication_clear_failed'
    ]);

    await runtime.clearTargetRelocationPublication(stage as never, current);
    assert.equal(
      clearAttempts,
      2,
      'the retained publication must be clearable by follow-up cleanup'
    );
    assert.equal(codec.read(current.payload), undefined);

    events.length = 0;
    const dispatchFailure = new Error('dispatch failed');
    const failedStage = {
      ...stage,
      phase: 'ready',
      committedRows: new Map([[key.value, current]]),
      owner: {
        ...stage.owner,
        async openAdmission() {
          assert.equal(events.length, 2);
          throw dispatchFailure;
        }
      }
    };
    await assert.rejects(
      runtime.finalizeTargetStage('mesh-a', 'failed-dispatch', failedStage as never),
      { name: 'ServiceRelocationPostCommitError', cause: dispatchFailure }
    );
    await turn();
    assert.deepEqual(events, [
      '[zlink.runtime.relocation.publication_clear_failed]',
      'metric:zlink.relocation.publication_clear_failed'
    ]);
  } finally {
    stopObserving();
    await runtime.dispose();
  }
});

test('cleanup failure increments the publication-clear metric once', async () => {
  const key = encodeAuthorityKey('actor', 'actor-clear-metric');
  const keys = [key, encodeAuthorityKey('actor', 'actor-clear-metric-peer')];
  let failures = 0;
  let normalizeAttempts = 0;
  let abortOnly = false;
  let abortedAtFailure: boolean | undefined;
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    spotManager: () => undefined,
    locationStore: () => ({
      async normalizeCommittedParticipant(
        _fence: unknown,
        _key: unknown,
        _expected: unknown,
        signal: AbortSignal
      ) {
        normalizeAttempts += 1;
        if (abortOnly) {
          abortedAtFailure = signal.aborted;
          throw new DOMException('Cancelled', 'AbortError');
        }
        if (normalizeAttempts <= 2) throw new Error('injected cleanup failure');
        return false;
      }
    }),
    metrics: {
      count(name: string, value: number) {
        if (name === 'zlink.relocation.publication_clear_failed') failures += value;
      },
      duration() {}
    }
  } as never);
  const envelope = {
    aggregateId: '00000000-0000-0000-0000-000000000023',
    aggregateGeneration: 1n,
    participants: keys.map(({ value }) => ({ key: value, objectKind: 'actor' })),
    memberships: []
  };
  const stage = {
    committedRows: new Map(keys.map(({ value }) => [value, {} as never])),
    offer: {},
    staging: { primaryAuthorityKey: key, envelope, hidden: new Map() },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission: () => undefined,
    releaseActivation: () => undefined
  };
  let firstAttemptFinished!: () => void;
  const firstAttempt = new Promise<void>((resolve) => {
    firstAttemptFinished = resolve;
  });
  try {
    const cleanup = runtime.clearTargetRelocationPublication(
      stage as never,
      {} as never,
      undefined,
      {
        firstCleanupAttempted: firstAttemptFinished,
        dispatchOpened: Promise.resolve(),
        beforeJoinCompletion: true
      }
    );
    await firstAttempt;
    assert.equal(failures, 1);
    await turn();
    runtime.retryCommittedCleanup();
    await cleanup;
    assert.equal(normalizeAttempts, 4);
    assert.equal(failures, 1);

    abortOnly = true;
    envelope.participants = envelope.participants.slice(0, 1);
    const cancellation = new AbortController();
    stage.committedRows.set(key.value, {} as never);
    const cancelled = runtime.clearTargetRelocationPublication(
      stage as never,
      {} as never,
      cancellation.signal
    );
    await turn();
    assert.equal(abortedAtFailure, false);
    assert.equal(cancellation.signal.aborted, false);
    assert.equal(failures, 1);
    cancellation.abort();
    await cancelled;
    assert.equal(normalizeAttempts, 5);
    assert.equal(failures, 1);
  } finally {
    await runtime.dispose();
  }
});

test('first cleanup deadline increments the publication-clear metric once', async () => {
  const key = encodeAuthorityKey('actor', 'actor-clear-deadline');
  const events: string[] = [];
  let failures = 0;
  let normalizeAttempts = 0;
  let unblock!: () => void;
  const blocked = new Promise<void>((resolve) => {
    unblock = resolve;
  });
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    spotManager: () => undefined,
    ownerLeaseRenewTimeoutMs: 1,
    locationStore: () => ({
      async normalizeCommittedParticipant() {
        normalizeAttempts += 1;
        if (normalizeAttempts === 1) {
          await blocked;
          throw new DOMException('Deadline elapsed', 'AbortError');
        }
        return false;
      }
    }),
    metrics: {
      count(name: string, value: number) {
        if (name === 'zlink.relocation.publication_clear_failed') {
          failures += value;
          events.push(`metric:${name}`);
        }
      },
      duration() {}
    }
  } as never);
  const envelope = {
    aggregateId: '00000000-0000-0000-0000-000000000024',
    aggregateGeneration: 1n,
    participants: [{ key: key.value, objectKind: 'actor' }],
    memberships: []
  };
  const stage = {
    committedRows: new Map([[key.value, {} as never]]),
    offer: {},
    staging: { primaryAuthorityKey: key, envelope, hidden: new Map() },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission: () => undefined,
    releaseActivation: () => undefined
  };
  let firstAttemptFinished!: () => void;
  const firstAttempt = new Promise<void>((resolve) => {
    firstAttemptFinished = resolve;
  });
  const stopObserving = observeRelocationWarnings((marker) => events.push(marker));
  try {
    const cleanup = runtime.clearTargetRelocationPublication(
      stage as never,
      {} as never,
      undefined,
      {
        firstCleanupAttempted: firstAttemptFinished,
        dispatchOpened: Promise.resolve(),
        beforeJoinCompletion: true
      }
    );
    await firstAttempt;
    assert.equal(failures, 0);
    unblock();
    await turn();
    runtime.retryCommittedCleanup();
    await cleanup;
    assert.equal(failures, 1);
    assert.deepEqual(events, [
      '[zlink.runtime.relocation.publication_clear_failed]',
      'metric:zlink.relocation.publication_clear_failed'
    ]);
  } finally {
    stopObserving();
    unblock();
    await runtime.dispose();
  }
});

test('lease loss before the first cleanup deadline does not report a cleanup failure', async () => {
  const key = encodeAuthorityKey('actor', 'actor-clear-lease-loss');
  let leaseUsable = true;
  const events: string[] = [];
  let failures = 0;
  let unblock!: () => void;
  let storeStarted!: () => void;
  let finishFirstAttempt!: () => void;
  const blocked = new Promise<void>((resolve) => {
    unblock = resolve;
  });
  const started = new Promise<void>((resolve) => {
    storeStarted = resolve;
  });
  const firstAttemptFinished = new Promise<void>((resolve) => {
    finishFirstAttempt = resolve;
  });
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    spotManager: () => undefined,
    cleanupLeaseUsable: () => leaseUsable,
    ownerLeaseRenewTimeoutMs: 1,
    locationStore: () => ({
      async normalizeCommittedParticipant() {
        storeStarted();
        await blocked;
        throw new DOMException('Lease lost', 'AbortError');
      }
    }),
    metrics: {
      count(name: string, value: number) {
        if (name === 'zlink.relocation.publication_clear_failed') failures += value;
      },
      duration() {}
    }
  } as never);
  const envelope = {
    aggregateId: '00000000-0000-0000-0000-000000000026',
    aggregateGeneration: 1n,
    participants: [{ key: key.value, objectKind: 'actor' }],
    memberships: []
  };
  const stage = {
    committedRows: new Map([[key.value, {} as never]]),
    offer: {},
    staging: { primaryAuthorityKey: key, envelope, hidden: new Map() },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission: () => undefined,
    releaseActivation: () => undefined
  };
  const stopObserving = observeRelocationWarnings((marker) => events.push(marker));
  try {
    const cleanup = runtime.clearTargetRelocationPublication(
      stage as never,
      {} as never,
      undefined,
      {
        firstCleanupAttempted: finishFirstAttempt,
        dispatchOpened: Promise.resolve(),
        beforeJoinCompletion: true
      }
    );
    await started;
    leaseUsable = false;
    await firstAttemptFinished;
    assert.equal(events.length, 0);
    assert.equal(failures, 0);
    unblock();
    await cleanup;
    await turn();
    assert.deepEqual(events, []);
    assert.equal(failures, 0);
  } finally {
    stopObserving();
    unblock();
    await runtime.dispose();
  }
});

test('shutdown during first cleanup still opens dispatch without a failure metric', async () => {
  const key = encodeAuthorityKey('actor', 'actor-clear-shutdown');
  const shutdownRequested = new AbortController();
  let failures = 0;
  let normalizeAttempts = 0;
  let unblock!: () => void;
  let storeEntered!: () => void;
  const blocked = new Promise<void>((resolve) => {
    unblock = resolve;
  });
  const enteredFirstStore = new Promise<void>((resolve) => {
    storeEntered = resolve;
  });
  const authority = {
    storeVersion: { value: 'target-v1' },
    relocation: { relocationId: '00000000-0000-0000-0000-000000000025' }
  } as never;
  const runtime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    spotManager: () => undefined,
    shutdownRequested: () => shutdownRequested.signal,
    locationStore: () => ({
      async normalizeCommittedParticipant() {
        normalizeAttempts += 1;
        if (normalizeAttempts === 1) {
          storeEntered();
          await blocked;
          throw new DOMException('Shutdown requested', 'AbortError');
        }
        return false;
      }
    }),
    metrics: {
      count(name: string, value: number) {
        if (name === 'zlink.relocation.publication_clear_failed') failures += value;
      },
      duration() {}
    }
  } as never);
  runtime.commitTargetReservation = async () => authority;
  runtime.targetProgress = async () => authority;
  runtime.targetReplyRelayCoordinator = () => ({}) as never;
  const envelope = {
    aggregateId: '00000000-0000-0000-0000-000000000025',
    aggregateGeneration: 1n,
    participants: [{ key: key.value, objectKind: 'actor' }],
    memberships: []
  };
  let openAdmissionCount = 0;
  const stage = {
    committedRows: new Map([[key.value, {} as never]]),
    offer: {},
    owner: {
      async publish() {},
      async normalize() {},
      async openAdmission() {
        openAdmissionCount += 1;
      }
    },
    staging: { primaryAuthorityKey: key, envelope, hidden: new Map() },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission: () => undefined,
    releaseActivation: () => undefined
  };
  try {
    const finalization = runtime.finalizeTargetStage('mesh-a', 'shutdown-cleanup-stage', {
      ...stage,
      offer: { prepareFingerprint: 'shutdown-cleanup', reservation: {} },
      owner: stage.owner,
      staging: {
        ...stage.staging,
        hidden: new Map([[key.value, { replayPackets: [] }]])
      }
    } as never);
    await enteredFirstStore;
    shutdownRequested.abort(new Error('Shutdown requested.'));
    await waitUntil(() => openAdmissionCount === 1);
    assert.equal(openAdmissionCount, 1);
    unblock();
    await finalization;
    runtime.retryCommittedCleanup();
    await turn();
    assert.equal(normalizeAttempts, 1);
    assert.equal(openAdmissionCount, 1);
    assert.equal(failures, 0);
  } finally {
    unblock();
    await runtime.dispose();
  }
});

test('committed cleanup caps first and retry attempts at 64', async () => {
  await checkCleanupConcurrency('retry');
});

test('committed cleanup caps Store calls after dispatch opens at 64', async () => {
  await checkCleanupConcurrency('dispatch');
});

test('one timed-out Store call leaves 63 slots for dispatch and renewal', async () => {
  await checkCleanupConcurrency('timeout');
});

async function checkCleanupConcurrency(mode: 'retry' | 'dispatch' | 'timeout'): Promise<void> {
  let unblock!: () => void;
  const blocked = new Promise<void>((resolve) => {
    unblock = resolve;
  });
  const keys = Array.from({ length: 100 }, (_, index) =>
    encodeAuthorityKey('actor', `actor-cleanup-${index}`)
  );
  const participants = keys.map(({ value }) => ({ key: value, objectKind: 'actor' }));
  const primaryKey = keys[0]!;
  const envelope = {
    aggregateId: '00000000-0000-0000-0000-000000000024',
    aggregateGeneration: 1n,
    participants,
    memberships: []
  };
  const rows = new Map<string, ZLinkAuthoritySnapshot>();
  for (const { value } of keys) {
    const row = {
      kind: 'snapshot',
      ownerId: 'target',
      ownerLeaseGeneration: 1n,
      objectGeneration: 2n,
      authorityOwnerGeneration: 3n,
      storeVersion: { value } as never,
      storeNow: new Date(),
      allocation: { objectKind: 'actor' },
      payload: Buffer.alloc(0),
      relocation: { relocationId: envelope.aggregateId, phase: 'cleaning' }
    } as unknown as ZLinkAuthoritySnapshot;
    rows.set(value, row);
  }
  let renewed = false;
  const completed = new Set<string>();
  const released = new Set<string>();
  const calls = new Map<string, number>();
  let inFlight = 0;
  let maximumInFlight = 0;
  const runtime = new ZLinkHostServiceRelocationRuntime({
    ownerLeaseRenewTimeoutMs: mode === 'timeout' ? 10 : undefined,
    requests: fixtureRequestRuntime(),
    spotManager: () => undefined,
    locationStore: () => ({
      async normalizeCommittedParticipant(_fence: unknown, key: { value: string }) {
        inFlight += 1;
        maximumInFlight = Math.max(maximumInFlight, inFlight);
        const attempt = (calls.get(key.value) ?? 0) + 1;
        calls.set(key.value, attempt);
        try {
          if (mode !== 'timeout') await turn();
          if (mode === 'timeout' && key.value === primaryKey.value && attempt === 1) {
            await blocked;
          }
          if (attempt === 1 && mode === 'retry') throw new Error('first failure');
          return true;
        } finally {
          inFlight -= 1;
        }
      },
      async readAuthority(key: { value: string }) {
        inFlight += 1;
        maximumInFlight = Math.max(maximumInFlight, inFlight);
        try {
          await turn();
          if (mode === 'timeout' && key.value === keys[1]!.value && !renewed) {
            throw new Error('retry on renew');
          }
          return rows.get(key.value);
        } finally {
          inFlight -= 1;
        }
      },
      async compareExchangeAuthority(
        key: { value: string },
        _version: unknown,
        mutation: { relocation: ZLinkAuthoritySnapshot['relocation'] | null }
      ) {
        inFlight += 1;
        maximumInFlight = Math.max(maximumInFlight, inFlight);
        try {
          await turn();
          const row = { ...rows.get(key.value)!, relocation: mutation.relocation ?? undefined };
          rows.set(key.value, row);
          if (mutation.relocation === null) released.add(key.value);
          if (mutation.relocation?.phase === 'completed') completed.add(key.value);
          return { ...row, kind: 'stored' };
        } finally {
          inFlight -= 1;
        }
      }
    })
  } as never);
  const stage = {
    committedRows: new Map(rows),
    offer: {},
    staging: { primaryAuthorityKey: primaryKey, envelope, hidden: new Map() },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission: () => undefined,
    releaseActivation: () => undefined
  };
  let firstAttemptFinished!: () => void;
  const firstAttempt = new Promise<void>((resolve) => {
    firstAttemptFinished = resolve;
  });
  let openDispatch!: () => void;
  const dispatchOpened = new Promise<void>((resolve) => {
    openDispatch = resolve;
  });
  try {
    const cleanup = runtime.clearTargetRelocationPublication(
      stage as never,
      {} as never,
      undefined,
      {
        firstCleanupAttempted: firstAttemptFinished,
        dispatchOpened,
        beforeJoinCompletion: mode === 'retry'
      }
    );
    await firstAttempt;
    assert.equal(calls.size, 100);
    assert.equal(Math.max(...calls.values()), 1);
    assert.equal(completed.size, 0);
    assert.equal(released.size, 0);
    openDispatch();
    if (mode === 'timeout') {
      await waitUntil(() => stage.committedRows.size === 2);
      assert.equal(released.size, 98);
      assert.equal(calls.get(keys[1]!.value), 1);
      assert.equal(inFlight, 1);
    } else {
      await turn();
    }
    renewed = true;
    runtime.retryCommittedCleanup();
    if (mode === 'timeout') {
      await waitUntil(() => stage.committedRows.size === 1);
      assert.equal(released.size, 99);
      assert.equal(completed.size, 99);
      assert.equal(calls.get(primaryKey.value), 1);
      assert.equal(inFlight, 1);
    }
    unblock();
    await cleanup;
    assert.equal(calls.size, 100);
    if (mode === 'retry') assert.ok([...calls.values()].every((count) => count === 2));
    if (mode === 'timeout') assert.equal(calls.get(primaryKey.value), 2);
    assert.equal(completed.size, 100);
    assert.equal(released.size, 100);
    assert.equal(stage.committedRows.size, 0);
    assert.equal(maximumInFlight, 64);
    assert.equal(inFlight, 0);
  } finally {
    unblock();
    await runtime.dispose();
  }
}

test('public ActorJoin profile crosses the Host Prepare READY DATA CUTOVER owner before target completion', async () => {
  const harness = createActorJoinHostHarness({ holdAccepted: true, holdSourceLeave: true });
  try {
    const relocation = harness.relocate();
    const relocated = await relocation;
    assert.equal(String(relocated.actorRef.nodeRid), 'target');
    assert.equal(
      harness.events.includes('accepted:completed'),
      false,
      'the source relocation goal must not wait for target Accepted completion'
    );
    assert.equal(
      harness.events.includes('source:onLeave:completed'),
      false,
      'the source relocation goal must not wait for the one-way OnLeave callback'
    );
    assert.deepEqual(harness.controlKinds, ['prepare', 'state', 'data', 'cutover']);
    assert.equal(harness.location.commits, 1, 'only the target owner may commit Location CAS');
    assert.equal(harness.targetActorManager.published, 0, 'dispatch stays closed before Accepted');

    await harness.joinTargetControl();
    assert.equal(
      harness.targetActorManager.published,
      0,
      'one-way control must finish while target lifecycle is still held'
    );
    harness.releaseAccepted();
    await harness.targetIdle();
    assert.deepEqual(
      harness.location.progress.map((record) => record?.phase),
      [
        'preparing',
        'captured',
        'prepared',
        'committed',
        'activating',
        'activated',
        'cleaning',
        'completed',
        undefined
      ]
    );
    for (const record of harness.location.progress.filter((value) => value !== undefined)) {
      const coordinatorRecord = record!.coordinator as { expectedStoreVersion: string };
      assert.equal(coordinatorRecord.expectedStoreVersion, 'source-v1');
      assert.equal(typeof record!.applicationVersion, 'string');
      assert.equal(
        record!.target === null,
        record!.phase === 'preparing' || record!.phase === 'captured'
      );
    }

    assert.deepEqual(
      harness.events.filter(
        (value) =>
          value === 'cas' ||
          value.startsWith('raw-authority:') ||
          value === 'route:closed' ||
          value.startsWith('queue:merged:') ||
          value === 'onJoined' ||
          value === 'sourceLeave:submit' ||
          value === 'accepted:completed' ||
          value === 'dispatch:open' ||
          value.startsWith('replay:') ||
          value === 'command44'
      ),
      [
        'cas',
        'raw-authority:12',
        'queue:merged:B1,B2,D1',
        'route:closed',
        'command44',
        'onJoined',
        'sourceLeave:submit',
        'accepted:completed',
        'dispatch:open',
        'replay:B1',
        'replay:B2',
        'replay:D1'
      ]
    );
    assert.equal(
      harness.targetAuthorityGeneration(),
      12n,
      'command 44 must observe the committed target authority in the native registry'
    );
    assert.equal(
      harness.events.includes('source:onLeave:completed'),
      false,
      'target Accepted, dispatch open, and command 44 must not wait for source callback completion'
    );

    const mutationCount = harness.location.commits;
    await harness.deliverCutoverAgain();
    assert.equal(harness.location.commits, mutationCount, 'late CUTOVER must have zero mutation');

    harness.releaseSourceLeave();
    await harness.sourceLeaveIdle();
    assert.equal(harness.events.at(-1), 'source:removed');
    assert.deepEqual(
      harness.sourceCleanupRefs,
      [
        {
          actorId: 'actor-host-profile',
          generation: 5n,
          nodeRid: 'source'
        }
      ],
      'source cleanup must use the exact pre-relocation native authority ref'
    );
    assert.deepEqual(
      harness.sourceLeaveSpotIds,
      ['source-room'],
      'source leave must use the exact pre-relocation Spot identity'
    );
    const removals = harness.events.filter((value) => value === 'source:removed').length;
    assert.equal(await harness.deliverSourceLeaveAgain(), true);
    await Promise.resolve();
    assert.equal(
      harness.events.filter((value) => value === 'source:removed').length,
      removals,
      'duplicate source-leave terminal must be handled with zero mutation'
    );
  } finally {
    await harness.dispose();
  }
});

test('public ActorJoin relocation records one object metric from start through terminal result', async () => {
  const collector = createRuntimeMetricCollector();
  const metrics = new ZLinkRuntimeMetrics(collector.provider as never);
  const harness = createActorJoinHostHarness({ metrics });
  try {
    await harness.relocate();
    await harness.targetIdle();

    const started = collector.records.filter(
      (record) => record.name === 'zlink.relocation.started'
    );
    const completed = collector.records.filter(
      (record) => record.name === 'zlink.relocation.completed'
    );
    const duration = collector.records.filter(
      (record) => record.name === 'zlink.relocation.duration'
    );
    const bytes = collector.records.filter((record) => record.name === 'zlink.relocation.bytes');
    assert.equal(started.length, 1);
    assert.equal(completed.length, 1);
    assert.deepEqual(started[0]?.attributes, {
      mesh_name: 'mesh-a',
      object_kind: 'actor',
      policy: 'recreate'
    });
    assert.deepEqual(completed[0]?.attributes, {
      mesh_name: 'mesh-a',
      object_kind: 'actor',
      policy: 'recreate',
      outcome: 'completed'
    });
    assert.equal(duration.length, 1);
    assert.equal(bytes.length, 1);
    assert.ok(bytes[0]!.value > 0);
  } finally {
    await harness.dispose();
  }
});

test('canonical ActorJoin admission recovery crosses command 28 into command 40 without preloaded admission state', async () => {
  const harness = createActorJoinHostHarness({ canonicalRecovery: true });
  const prepare = harness.targetActorManager.prepareRelocationActor;
  harness.targetActorManager.prepareRelocationActor = async (...args) => {
    assert.equal(harness.canonicalAdmissionState(), 'restoring', 'PREPARE claims before factory');
    return await prepare(...args);
  };
  try {
    const relocated = await harness.relocate();
    await harness.targetIdle();

    assert.equal(String(relocated.actorRef.nodeRid), 'target');
    const recovery = harness.canonicalRecoveryIdentity();
    assert.notEqual(recovery, undefined);
    assert.equal(recovery!.request.sourceSpotId, 'source-room');
    assert.equal(
      harness.canonicalAdmissionActorNodeRid(),
      'source',
      'command 28 admission must retain the source ActorRef until target CAS'
    );
    assert.equal(
      recovery!.request.relocationAggregateId.replaceAll('-', ''),
      recovery!.request.handoffId,
      'canonical HandoffId must own the relocation aggregate'
    );
    assert.equal(recovery!.request.reservationToken, recovery!.request.handoffId);
    assert.equal(
      recovery!.request.reservedPayloadBytes,
      BigInt(64 * 1024 + 16 * 1024 * 1024 + Buffer.byteLength('canonical-request'))
    );
    assert.deepEqual(harness.controlKinds, ['prepare', 'state', 'data', 'cutover']);
    assert.deepEqual(
      harness.events.filter(
        (value) =>
          value === 'recovery:prepared' ||
          value === 'onJoined' ||
          value === 'accepted:completed' ||
          value.startsWith('queue:merged:') ||
          value.startsWith('replay:')
      ),
      [
        'recovery:prepared',
        'queue:merged:B1,B2,D1',
        'onJoined',
        'accepted:completed',
        'replay:B1',
        'replay:B2',
        'replay:D1'
      ]
    );
  } finally {
    await harness.dispose();
  }
});

test('canonical ActorJoin recovery retains admission and typed reply until attempt terminal', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const actorRef = {
    actorId: 'actor-canonical-reply-type',
    objectGeneration: 5n,
    meshName: 'mesh-a',
    nodeRid: 'source'
  };
  const handoffId = '00112233445566778899aabbccddeeff';
  const request = Buffer.from('canonical-request');
  const reply = Buffer.from('{"accepted":true}');
  const admissions = new ZLinkFormalRemoteActorAdmissionRegistry();
  admissions.begin({
    actorId: actorRef.actorId,
    actorType: 'Player',
    actorRef,
    spotId: 'room-target',
    targetSpotGeneration: 6n,
    expectedMembershipEpoch: 1n,
    requestFingerprint: request.toString('base64'),
    transferId: handoffId,
    sourceActorNodeRid: 'source'
  });
  admissions.complete(handoffId, {
    accepted: true,
    actorRef,
    reply,
    replyContentType: 'application/json'
  });
  let preparedContentType: string | undefined;
  const manager = {
    formalRemoteActorAdmissions: admissions,
    activations: { resolve: () => ({}) },
    isSpotClosing: () => false,
    requireActorJoinTarget: DefaultZLinkSpotManager.prototype.requireActorJoinTarget,
    options: {
      actorTransferRuntime: {
        prepareDeferredJoinAccepted(
          _actorId: string,
          _operationId: unknown,
          _actor: unknown,
          _reply: Uint8Array,
          replyContentType?: string
        ) {
          preparedContentType = replyContentType;
          return { actor: actorRef };
        }
      }
    }
  };
  const recovery: CanonicalActorJoinRecovery = {
    source: {
      nodeRid: 'source',
      nodeGeneration: 2n,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 3n
    },
    request: {
      actorId: actorRef.actorId,
      actorType: 'Player',
      handoffId,
      sourceSpotId: 'source-room',
      sourceNodeRid: Buffer.from('source'),
      actorGeneration: actorRef.objectGeneration,
      actorAuthorityOwnerGeneration: 11n,
      relocationAggregateId: '00112233-4455-6677-8899-aabbccddeeff',
      requestContentType: 'application/json',
      request,
      reservationToken: handoffId,
      reservedPayloadBytes: 1n
    },
    targetSpotId: 'room-target',
    targetNodeRid: Buffer.from('target'),
    targetNodeGeneration: 6n,
    targetSpotGeneration: 6n,
    targetAuthorityOwnerGeneration: 12n,
    operationId: { high: 7n, low: 8n },
    completionRequested: true,
    replyContentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
    reply
  };
  const release = DefaultZLinkSpotManager.prototype.beginActorJoinRelocation.call(
    manager as never,
    actorRef.meshName,
    recovery.targetSpotId,
    handoffId
  );
  try {
    const withoutCompletion = { ...recovery, completionRequested: false };
    await DefaultZLinkSpotManager.prototype.restoreCanonicalActorJoinRecovery.call(
      manager as never,
      withoutCompletion
    );
    assert.equal(
      preparedContentType,
      undefined,
      'operation identity alone does not request a callback'
    );
    await DefaultZLinkSpotManager.prototype.restoreCanonicalActorJoinRecovery.call(
      manager as never,
      recovery
    );
    assert.equal(preparedContentType, 'application/json');
    t.mock.timers.tick(30_001);
    assert.notEqual(
      admissions.get(handoffId),
      undefined,
      'started restore owns admission lifetime'
    );
  } finally {
    release();
    assert.equal(admissions.get(handoffId), undefined, 'unsuccessful terminal releases admission');
  }
});

test('canonical ActorJoin admission expires while only prepared', (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const admissions = new ZLinkFormalRemoteActorAdmissionRegistry();
  const actorRef = {
    actorId: 'prepared-only',
    objectGeneration: 5n,
    nodeRid: 'source',
    meshName: 'mesh-a'
  };
  admissions.begin({
    actorId: actorRef.actorId,
    actorType: 'Player',
    actorRef,
    spotId: 'room-target',
    targetSpotGeneration: 6n,
    expectedMembershipEpoch: 1n,
    requestFingerprint: '',
    transferId: 'prepared-only'
  });
  admissions.complete('prepared-only', { accepted: true, actorRef });
  t.mock.timers.tick(30_001);
  assert.equal(admissions.get('prepared-only'), undefined);
});

test('canonical ActorJoin fails Unavailable if target preparation expires before PREPARE', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const targetRequestTimeoutMs = 25;
  const harness = createActorJoinHostHarness({
    canonicalRecovery: true,
    targetRequestTimeoutMs,
    beforeControlSubmit(kind) {
      if (kind !== 'prepare') return;
      assert.equal(harness.canonicalAdmissionState(), 'admitted');
      t.mock.timers.tick(targetRequestTimeoutMs - 1);
      assert.equal(harness.canonicalAdmissionState(), 'admitted');
      t.mock.timers.tick(1);
      assert.equal(harness.canonicalAdmissionState(), undefined);
    }
  });
  try {
    await assert.rejects(harness.relocate(), (error: unknown) => {
      assert.ok(error instanceof ZLinkFrameworkException);
      assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
      return true;
    });
    assert.deepEqual(harness.controlKinds.slice(0, 1), ['prepare']);
    assert.equal(harness.location.commits, 0);
    assert.ok(!harness.events.includes('restore:hidden'));
  } finally {
    await harness.dispose();
  }
});

test('canonical ActorJoin PREPARE takes over before the first state chunk', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const targetRequestTimeoutMs = 25;
  let now = performance.now();
  t.mock.method(performance, 'now', () => now);
  let firstChunkWaiting!: () => void;
  let deliverFirstChunk!: () => void;
  const atFirstChunk = new Promise<void>((resolve) => {
    firstChunkWaiting = resolve;
  });
  const firstChunkGate = new Promise<void>((resolve) => {
    deliverFirstChunk = resolve;
  });
  const harness = createActorJoinHostHarness({
    canonicalRecovery: true,
    targetRequestTimeoutMs,
    beforeFirstStateDelivery() {
      firstChunkWaiting();
      return firstChunkGate;
    }
  });
  const relocation = harness.relocate();
  try {
    await Promise.race([
      atFirstChunk,
      relocation.then(() => assert.fail('first state chunk was not gated'))
    ]);
    assert.equal(harness.targetAssemblyCount(), 1);
    assert.equal(harness.location.commits, 0);
    assert.ok(!harness.events.includes('restore:hidden'));

    now += targetRequestTimeoutMs + 1;
    t.mock.timers.tick(targetRequestTimeoutMs + 1);
    const admissionWhileWaiting = harness.canonicalAdmissionState();
    t.mock.timers.reset();
    deliverFirstChunk();

    const relocated = await relocation;
    await harness.targetIdle();
    assert.equal(String(relocated.actorRef.nodeRid), 'target');
    assert.equal(admissionWhileWaiting, 'restoring');
    assert.equal(harness.events.filter((event) => event === 'restore:hidden').length, 1);
    assert.equal(harness.location.commits, 1);
  } finally {
    deliverFirstChunk();
    await harness.dispose();
  }
});

test('canonical ActorJoin rejects PREPARE at the preparation deadline before cleanup runs', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const targetRequestTimeoutMs = 25;
  let now = performance.now();
  t.mock.method(performance, 'now', () => now);
  const harness = createActorJoinHostHarness({
    canonicalRecovery: true,
    targetRequestTimeoutMs,
    beforeControlSubmit(kind) {
      if (kind !== 'prepare') return;
      now += targetRequestTimeoutMs;
      assert.equal(harness.canonicalAdmissionState(), 'admitted');
    },
    beforeFirstStateDelivery() {
      t.mock.timers.reset();
      return Promise.resolve();
    }
  });
  try {
    await assert.rejects(harness.relocate(), (error: unknown) => {
      assert.ok(error instanceof ZLinkFrameworkException);
      assert.equal(error.kind, ZLinkFrameworkErrorKind.Unavailable);
      return true;
    });
    assert.equal(harness.location.commits, 0);
    assert.ok(!harness.events.includes('restore:hidden'));
  } finally {
    await harness.dispose();
  }
});

test('canonical ActorJoin uses PREPARE receipt time when the receiving turn runs past expiry', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const targetRequestTimeoutMs = 25;
  let admissionAfterExpiry: string | undefined;
  const harness = createActorJoinHostHarness({
    canonicalRecovery: true,
    targetRequestTimeoutMs,
    beforeControlSubmit(kind) {
      if (kind !== 'prepare') return;
      assert.equal(harness.canonicalAdmissionState(), 'admitted');
      now = targetRequestTimeoutMs - 1;
      t.mock.timers.tick(now);
    },
    beforeFirstStateDelivery() {
      // Run the now-due timers once the receiving turn has returned.
      t.mock.timers.tick(2);
      admissionAfterExpiry = harness.canonicalAdmissionState();
      t.mock.timers.reset();
      return Promise.resolve();
    }
  });
  const handlePrepare = harness.targetRuntime.handlePrepareControl.bind(harness.targetRuntime);
  t.mock.method(
    harness.targetRuntime,
    'handlePrepareControl',
    (...args: Parameters<typeof handlePrepare>) => {
      // PREPARE has arrived. Timer callbacks are still gated by this turn.
      now += 2;
      assert.equal(harness.canonicalAdmissionState(), 'admitted');
      return handlePrepare(...args);
    }
  );
  try {
    const relocated = await harness.relocate();
    await harness.targetIdle();
    assert.equal(String(relocated.actorRef.nodeRid), 'target');
    assert.equal(admissionAfterExpiry, 'restoring');
    assert.equal(harness.events.filter((event) => event === 'restore:hidden').length, 1);
    assert.equal(harness.location.commits, 1);
  } finally {
    await harness.dispose();
  }
});

test('canonical ActorJoin payload assembly fails DeadlineExceeded at the source deadline', async (t) => {
  const start = 1_700_000_000_000;
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: start });
  t.mock.method(performance, 'now', () => Date.now() - start);
  const diagnostics = t.mock.method(diagnosticLog, 'logDiagnostic');
  let firstChunkWaiting!: () => void;
  let deliverFirstChunk!: () => void;
  const atFirstChunk = new Promise<void>((resolve) => {
    firstChunkWaiting = resolve;
  });
  const firstChunkGate = new Promise<void>((resolve) => {
    deliverFirstChunk = resolve;
  });
  const harness = createActorJoinHostHarness({
    canonicalRecovery: true,
    targetRequestTimeoutMs: 25,
    beforeFirstStateDelivery() {
      firstChunkWaiting();
      return firstChunkGate;
    }
  });
  const relocation = harness.relocate();
  const settled = Promise.allSettled([relocation]);
  try {
    await Promise.race([
      atFirstChunk,
      relocation.then(() => assert.fail('first state chunk was not gated'))
    ]);
    const prepare = readRelocationControl(Buffer.from(harness.prepareFingerprints[0]!, 'base64'));
    assert.equal(prepare?.kind, 'prepare');
    assert.equal(harness.targetAssemblyCount(), 1);
    const admissionBeforeDeadline = harness.canonicalAdmissionState();
    assert.deepEqual(harness.readyReplies, []);

    const remainingMs = Number(prepare.deadlineUnixMs - BigInt(Date.now()));
    assert.ok(remainingMs > 1);
    t.mock.timers.tick(remainingMs - 1);
    await turn();
    assert.equal(harness.targetAssemblyCount(), 1);
    assert.deepEqual(harness.readyReplies, []);

    t.mock.timers.tick(1);
    await turn();
    // Observe the target's reply independently of the source request's own timeout.
    assert.equal(harness.readyReplies.length, 1, 'the target must fail while the chunk is held');
    const reply = decodeServiceRelocationControlResponse(harness.readyReplies[0]!);
    assert.equal(reply.kind, 'failed');
    assert.equal(reply.failureCode, ServiceWireFrameworkErrorCode.workerTimedOut);
    const failure = diagnostics.mock.calls.find(
      ({ arguments: [, , , marker] }) => marker === '[zlink.runtime.relocation.restore_failed]'
    )?.arguments[4]?.error;
    assert.ok(failure instanceof ZLinkFrameworkException);
    assert.equal(failure.kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
    assert.equal(admissionBeforeDeadline, 'restoring');
    assert.equal(harness.targetAssemblyCount(), 0);
    assert.equal(harness.canonicalAdmissionState(), undefined);
    assert.ok(!harness.events.includes('restore:hidden'));
    assert.equal(harness.location.commits, 0);
  } finally {
    deliverFirstChunk();
    await harness.dispose();
    await settled;
  }
});

test('canonical ActorJoin factory failure releases the claimed admission', async () => {
  const harness = createActorJoinHostHarness({ canonicalRecovery: true });
  harness.targetActorManager.prepareRelocationActor = async () => {
    assert.equal(harness.canonicalAdmissionState(), 'restoring');
    throw new Error('Canonical target factory failed.');
  };
  try {
    await assert.rejects(harness.relocate(), (error: unknown) => {
      assert.ok(error instanceof ZLinkFrameworkException);
      assert.equal(error.kind, ZLinkFrameworkErrorKind.InternalFailure);
      return true;
    });
    assert.equal(harness.canonicalAdmissionState(), undefined);
  } finally {
    await harness.dispose();
  }
});

test('ActorJoin threads the admission-advertised chunk cap into the state chunk plan', async () => {
  // Spec 15 §4.2: the source uses min(configured, advertised, conservative
  // floor) for that join's relocation state chunks. A small advertised cap
  // (well below both the configured limit and the payload size) must split
  // the payload into more than the usual single chunk, proving the value
  // reached runCoordinator's chunk plan rather than being ignored.
  const harness = createActorJoinHostHarness();
  try {
    const relocated = await harness.relocate(16);
    await harness.targetIdle();
    assert.equal(String(relocated.actorRef.nodeRid), 'target');
    const stateChunkCount = harness.controlKinds.filter((kind) => kind === 'state').length;
    assert.ok(
      stateChunkCount > 1,
      `a 16-byte advertised cap must split the payload into multiple chunks, got ${stateChunkCount}`
    );
    assert.equal(harness.location.commits, 1);
  } finally {
    await harness.dispose();
  }
});

test('standalone Actor inventory matches the .NET canonical UTF-8 golden', () => {
  // .NET AuthorityAggregateRelocationTests.Single_actor_inventory_hashes_the_canonical_utf8_of_opaque_store_versions.
  const golden = require(
    path.resolve(process.cwd(), goldenPath('aggregate-storage-v1.json'))
  ).standaloneActorOpaqueStoreVersion;
  const digest = standaloneActorInventoryDigest(
    {
      value: `zla1:a:${Buffer.byteLength(golden.input.actorId)}:${golden.input.actorId}`
    } as ZLinkAuthorityKey,
    { value: golden.input.expectedStoreVersion } as ZLinkAuthoritySnapshot['storeVersion'],
    Buffer.from(golden.input.payloadHex, 'hex')
  );
  assert.equal(digest, golden.expected.digestSha256);
});

test('singleton Spot inventory matches the shared canonical root', () => {
  const golden = require(goldenPath('canonical-wire-regressions-v1.json')).E;
  const inventory = new ZLinkAggregateInventoryStore(createEmptyInMemoryLocationStoreForTesting());
  const digest = inventory.plan({
    aggregateId: { value: '01234567-89ab-cdef-0123-456789abcdef' } as never,
    aggregateGeneration: 1n,
    participants: [
      {
        authorityKey: { value: golden.input.authorityKey } as never,
        expectedStoreVersion: { value: golden.input.expectedStoreVersion } as never,
        ownerTransition: golden.input.ownerTransition,
        authorityPayload: Buffer.from(golden.input.authorityPayloadHex, 'hex'),
        membershipMutation: Buffer.from(golden.input.membershipMutationHex, 'hex')
      }
    ]
  }).digest;
  assert.equal(digest, golden.expected.digestSha256);
  assert.equal(digest, golden.expected.sourceInventorySha256);
});

test('singleton Spot inventory store writes the shared canonical root record', async () => {
  // Golden E through the production inventory writer: a single-participant
  // Spot still stores its root record, and that record is the golden root.
  const golden = require(goldenPath('canonical-wire-regressions-v1.json')).E;
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const aggregateId = '01234567-89ab-cdef-0123-456789abcdef';
  const digest = await new ZLinkAggregateInventoryStore(provider).store({
    aggregateId: { value: aggregateId } as never,
    aggregateGeneration: 1n,
    participants: [
      {
        authorityKey: { value: golden.input.authorityKey } as never,
        expectedStoreVersion: { value: golden.input.expectedStoreVersion } as never,
        ownerTransition: golden.input.ownerTransition,
        authorityPayload: Buffer.from(golden.input.authorityPayloadHex, 'hex'),
        membershipMutation: Buffer.from(golden.input.membershipMutationHex, 'hex')
      }
    ]
  });
  assert.equal(digest, golden.expected.digestSha256);
  const prefix = `zlink:v11:aggregate-inventory:${aggregateId}:1:`;
  const scanned = await provider.scan({ prefix, limit: 256 });
  assert.equal(scanned.kind, 'page');
  const records = scanned.kind === 'page' ? scanned.value.items : [];
  const root = records.find((item) => item.key.value === `${prefix}root`);
  assert.ok(
    root !== undefined,
    `inventory root record is missing; stored records: ${records.map((item) => item.key.value).join(', ')}`
  );
  assert.deepEqual(Buffer.from(root.value.bytes), Buffer.from(golden.expected.rootJcsHex, 'hex'));
});

test('standalone Actor Join seals and restores without inventory records', async () => {
  const harness = createActorJoinHostHarness({ missingInventory: true });
  try {
    const relocated = await harness.relocate();
    await harness.targetIdle();
    assert.equal(String(relocated.actorRef.nodeRid), 'target');
    assert.equal(harness.location.commits, 1);
    // Location runtime §8.3 omits inventory records for a standalone Actor.
    assert.equal(harness.location.inventoryWrites, 0);
    assert.equal(harness.location.inventoryReads, 0);
    assert.equal(harness.location.aggregatePrepares, 0);
  } finally {
    await harness.dispose();
  }
});

test('standalone Actor Join rejects a changed source inventory digest as DataLost', async () => {
  const harness = createActorJoinHostHarness({
    missingInventory: true,
    corruptInventoryDigest: true
  });
  try {
    await assert.rejects(harness.relocate(), { kind: ZLinkFrameworkErrorKind.DataLost });
    // A missing Store root must not be the reason for the rejection.
    assert.equal(harness.location.inventoryReads, 0);
    assert.equal(harness.location.commits, 0);
  } finally {
    await harness.dispose();
  }
});

test('the 1000ms cutover wait records a Warning only; the source Preserve fence settles an unverified target', async (t) => {
  const originalSetTimeout = globalThis.setTimeout;
  const observedFallbacks: number[] = [];
  globalThis.setTimeout = ((callback: (...args: any[]) => void, delay?: number, ...args: any[]) => {
    if (delay === 1_000) {
      observedFallbacks.push(delay);
      return originalSetTimeout(callback, 0, ...args);
    }
    return originalSetTimeout(callback, delay, ...args);
  }) as typeof setTimeout;
  const harness = createActorJoinHostHarness({ dropCutover: true });
  harness.location.liveLeases.set('source-owner', 3n);
  harness.location.liveLeases.set('target-owner', 14n);
  let reportFallback!: () => void;
  const fallbackObserved = new Promise<void>((resolve) => {
    reportFallback = resolve;
  });
  const stopObserving = observeRelocationWarnings((marker) => {
    if (marker === '[zlink.runtime.relocation.cutover_timeout]') {
      harness.events.push('fallback:1000');
      reportFallback();
    }
  });
  try {
    const relocation = harness.relocate();
    relocation.catch(() => undefined);
    await fallbackObserved;
    assert.deepEqual(harness.controlKinds, ['prepare', 'state', 'data', 'cutover']);
    assert.equal(observedFallbacks.includes(1_000), true);
    assert.equal(harness.location.commits, 0, 'the cutover wait must never start the target CAS');
    assert.equal(harness.targetStageCount(), 1, 'the target keeps staging with dispatch closed');
    assert.equal(harness.targetActorManager.published, 0);

    // Restore deadline: the source settles with its Preserve fence and keeps
    // the authority; the target observes the fence and discards its staging.
    harness.reachRestoreDeadline(t);
    await assert.rejects(relocation, /Preserve fence/);
    assert.equal(
      harness.events.includes('source:rolled-back'),
      true,
      'the source resumes its work'
    );
    assert.equal(harness.location.preserves, 1, 'one Preserve CAS fences the target StoreVersion');
    assert.equal(harness.location.aborts, 0, 'the source does not abort target staging');
    await waitUntil(() => harness.targetStageCount() === 0);
    assert.equal(harness.location.commits, 0);
    assert.equal(harness.targetActorManager.published, 0);
  } finally {
    stopObserving();
    globalThis.setTimeout = originalSetTimeout;
    await harness.dispose();
  }
});

for (const observed of [
  'normalized-target',
  'second-commit',
  'steady',
  'restarted-target',
  'restarted-source',
  'different-object',
  'same-generation',
  'older-generation'
] as const) {
  test(`source settlement after a second committed move: ${observed}`, async () => {
    let entered!: () => void;
    const readEntered = new Promise<void>((resolve) => {
      entered = resolve;
    });
    let release!: () => void;
    const readGate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const harness = createActorJoinHostHarness({
      beforeSourceSettlementRead: async () => {
        entered();
        await readGate;
      }
    });
    harness.location.liveLeases.set('source-owner', 3n);
    harness.location.liveLeases.set('target-owner', 14n);
    const relocation = harness.relocate();
    const result = relocation.then(
      (value) => ({ value, error: undefined }),
      (error) => ({ value: undefined, error })
    );
    try {
      await readEntered;
      await harness.targetIdle();
      const first = await harness.location.readAuthority();
      assert.equal(first.kind, 'snapshot');
      assert.equal(first.ownerId, 'target-owner');
      assert.equal(harness.targetActorManager.published, 1, 'B ran after A→B commit');
      assert.equal(harness.events.includes('source:rolled-back'), false);
      const [window] = harness.sourceCutoverWindows();
      assert.ok(Object.isFrozen(window));
      assert.equal(Reflect.set(window!, 'frameCount', 0), false);
      assert.ok(
        window !== undefined && window.frameCount !== undefined && window.frameCount > 0,
        'the source retains the boundary batch while its read is blocked'
      );
      const codec = new CanonicalRelocationAuthorityFixture();
      assert.equal(codec.read(first.payload), undefined, 'B is normalized before the source read');
      // A restarted node keeps its OwnerId and takes a new OwnerLeaseGeneration;
      // only the (OwnerId, OwnerLeaseGeneration) pair names the same owner.
      const second =
        observed === 'restarted-target'
          ? { ownerId: 'target-owner', leaseGeneration: 15n, rid: 'target', generation: 23n }
          : observed === 'restarted-source'
            ? { ownerId: 'source-owner', leaseGeneration: 4n, rid: 'source', generation: 24n }
            : { ownerId: 'third-owner', leaseGeneration: 21n, rid: 'third', generation: 22n };
      const secondPublication = codec.publish(first.payload, {
        reference: 'second-relocation-root',
        checksumCrc32c: 0,
        aggregateId: '00000000-0000-0000-0000-000000000092',
        aggregateGeneration: 1n,
        targetOwnerId: second.ownerId,
        targetOwnerLeaseGeneration: second.leaseGeneration
      });
      if (observed !== 'normalized-target')
        await harness.location.prepareAggregate({
          participants: [
            { expectedStoreVersion: first.storeVersion, authorityPayload: secondPublication }
          ],
          targetOwner: { ownerId: second.ownerId, leaseGeneration: second.leaseGeneration },
          targetDescriptor: { meshName: 'mesh-a', rid: second.rid },
          targetDescriptorLifecycleGeneration: second.generation
        });
      if (observed !== 'normalized-target')
        assert.deepEqual(
          await harness.location.commitAggregate({
            aggregateId: { value: '00000000-0000-0000-0000-000000000092' } as never,
            aggregateGeneration: 1n
          }),
          { kind: 'committed' }
        );
      if (observed === 'steady') {
        const current = await harness.location.readAuthority();
        assert.equal(current.kind, 'snapshot');
        const codec = new CanonicalRelocationAuthorityFixture();
        const publication = codec.read(current.payload);
        await harness.location.compareExchangeAuthority(undefined, current.storeVersion, {
          kind: 'put',
          generationTransition: 'preserve',
          payload:
            publication === undefined
              ? current.payload
              : codec.clear(current.payload, publication.reference)
        });
      }
      const third = await harness.location.readAuthority();
      assert.equal(third.kind, 'snapshot');
      assert.equal(
        third.ownerId,
        observed === 'normalized-target' ? 'target-owner' : second.ownerId
      );
      if (observed !== 'normalized-target')
        assert.equal(third.ownerLeaseGeneration, second.leaseGeneration);
      assert.equal(
        harness.location.commits,
        observed === 'normalized-target' ? 1 : 2,
        'commits precede the source read release'
      );
      const read = harness.location.readAuthority.bind(harness.location);
      harness.location.readAuthority = async () => {
        const current = await read();
        return observed === 'different-object'
          ? { ...current, objectGeneration: 6n }
          : observed === 'same-generation'
            ? { ...current, authorityOwnerGeneration: 11n }
            : observed === 'older-generation'
              ? { ...current, authorityOwnerGeneration: 10n }
              : current;
      };
      const preserves = harness.location.preserves;
      release();
      const outcome = await result;
      assert.equal(
        harness.events.includes('source:rolled-back'),
        false,
        'A must never resume beside a committed owner'
      );
      assert.equal(harness.location.preserves, preserves, 'A must not Preserve after B→C commit');
      assert.equal(
        window?.frameCount,
        undefined,
        'settlement releases the retained boundary batch'
      );
      if (
        observed === 'normalized-target' ||
        observed === 'second-commit' ||
        observed === 'steady' ||
        observed === 'restarted-target' ||
        observed === 'restarted-source'
      ) {
        assert.equal(outcome.error, undefined, 'A→B must settle as committed after B→C');
        assert.equal(harness.sourceCommits.length, 1);
        await harness.sourceLeaveIdle();
        const [route, ref, fence] = harness.sourceCommits[0] as any[];
        assert.equal(route.targetNodeRid, 'target');
        assert.equal(ref.nodeRid, 'target');
        if (observed === 'normalized-target') {
          assert.equal(fence.ownerId, first.ownerId);
          assert.equal(fence.authorityOwnerGeneration, first.authorityOwnerGeneration.toString());
          assert.equal(harness.sourceHandoff.messageFollowCount(), 1);
          await harness.lateMessage();
          assert.deepEqual(harness.followed, ['target']);
        } else {
          assert.equal(fence, null);
          assert.equal(harness.sourceHandoff.messageFollowCount(), 0);
          await assert.rejects(
            harness.lateSourceRequest(),
            (error: unknown) =>
              error instanceof ZLinkFrameworkException &&
              error.kind === ZLinkFrameworkErrorKind.Unavailable
          );
          await assert.rejects(
            harness.lateSourceRequest(false),
            (error: unknown) =>
              error instanceof ZLinkFrameworkException &&
              error.kind === ZLinkFrameworkErrorKind.NotFound
          );
          assert.deepEqual(harness.followed, []);
        }
        await harness.deliverSourceLeaveAgain();
        assert.equal(harness.events.filter((event) => event === 'source:removed').length, 1);
        assert.equal(harness.events.includes('source:discarded'), false);
      } else {
        assert.equal(outcome.error?.name, 'ServiceRelocationAuthorityError');
        assert.equal(harness.sourceCommits.length, 0);
        assert.equal(harness.events.filter((event) => event === 'source:discarded').length, 1);
      }
    } finally {
      release();
      await result;
      await harness.dispose();
    }
  });
}

test('the target leave notice ends source as committed when its authority reads Missing', async () => {
  const harness = createActorJoinHostHarness({ missingAfterTargetCommit: true });
  harness.location.liveLeases.set('source-owner', 3n);
  harness.location.liveLeases.set('target-owner', 14n);
  harness.releaseAccepted();
  try {
    const handoff = await harness.relocate(undefined, false);
    await handoff.sourceCleanup!();
    await harness.sourceLeaveIdle();
    assert.equal(harness.location.commits, 1);
    assert.equal((await harness.location.readAuthority()).kind, 'missing');
    assert.ok(harness.events.indexOf('target:closed') > harness.events.indexOf('dispatch:open'));
    assert.ok(harness.events.indexOf('source:committed') > harness.events.indexOf('target:closed'));
    assert.equal(harness.events.filter((event) => event === 'source:committed').length, 1);
    assert.equal(harness.events.filter((event) => event === 'source:onLeave:completed').length, 1);
    assert.equal(harness.sourceHandoff.messageFollowCount(), 0);
    await assert.rejects(
      harness.lateSourceRequest(),
      (error: unknown) =>
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.Unavailable
    );
    assert.equal(harness.events.includes('source:discarded'), false);
    assert.equal(harness.events.includes('source:rolled-back'), false);
  } finally {
    await harness.dispose();
  }
});

test('ActorJoin source cleanup finishes when its deadline expires after target commit', async (t) => {
  const harness = createActorJoinHostHarness({ holdSourceLeave: true });
  harness.location.liveLeases.set('source-owner', 3n);
  try {
    const handoff = await harness.relocate(undefined, false);
    await waitUntil(() => harness.events.includes('source:committed'));
    harness.reachRestoreDeadline(t);
    harness.releaseSourceLeave();
    await handoff.sourceCleanup!();
    await harness.sourceLeaveIdle();
    assert.equal(harness.location.commits, 1);
    assert.equal(harness.events.includes('source:onLeave:completed'), true);
    assert.equal(harness.events.includes('source:removed'), true);
  } finally {
    harness.releaseSourceLeave();
    await harness.dispose();
  }
});

test('an expired source owner lease at the Restore deadline ends the unit as an authority error', async (t) => {
  const harness = createActorJoinHostHarness({ dropCutover: true });
  harness.location.liveLeases.set('target-owner', 14n);
  try {
    const relocation = harness.relocate();
    relocation.catch(() => undefined);
    await waitUntil(() => harness.controlKinds.includes('cutover'));
    harness.reachRestoreDeadline(t);
    await assert.rejects(
      relocation,
      (error: unknown) => error instanceof Error && error.name === 'ServiceRelocationAuthorityError'
    );
    assert.equal(harness.location.aborts, 0, 'an expired owner runs no Preserve fence');
    assert.equal(harness.events.includes('source:discarded'), true);
    assert.equal(harness.events.includes('source:rolled-back'), false);
    assert.equal(harness.location.commits, 0);
  } finally {
    await harness.dispose();
  }
});

test('ActorJoin READY submit failure retains staging without automatic PREPARE resend', async () => {
  const harness = createActorJoinHostHarness({ readyResults: [SubmitResult.NotConnected] });
  harness.location.liveLeases.set('source-owner', 3n);
  let release!: () => void;
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  const compare = harness.location.compareExchangeAuthority.bind(harness.location);
  harness.location.compareExchangeAuthority = async (key, expected, mutation) => {
    if (harness.location.settlingSource) await held;
    return compare(key, expected, mutation);
  };
  const relocation = harness.relocate();
  void relocation.catch(() => undefined);
  try {
    await harness.waitForReadyAttempt(1);
    harness.restoreSourceRoute();
    assert.equal(harness.prepareFingerprints.length, 1);
    assert.equal(harness.events.filter((value) => value === 'ready:submit').length, 1);
    assert.equal(harness.location.commits, 0);
    assert.equal(harness.targetStageCount(), 1);
    assert.equal(harness.location.aborts, 0);
    assert.equal(harness.targetActorManager.aborted, 0);
    assert(!harness.events.includes('source:rolled-back'));
    release();
    await assert.rejects(
      relocation,
      (error) =>
        error instanceof ZLinkBackendResultError && error.result === RequestResult.NotConnected
    );
    assert.equal(harness.location.preserves, 1);
    assert(harness.events.includes('source:rolled-back'));
  } finally {
    release();
    await harness.dispose();
  }
});

test('exact ActorJoin Prepare via public ingress reuses staging after an undelivered READY', async (t) => {
  const harness = createActorJoinHostHarness({ readyResults: [SubmitResult.NotConnected] });
  harness.location.liveLeases.set('source-owner', 3n);
  const relocation = harness.relocate();
  void relocation.catch(() => undefined);
  try {
    await harness.waitForReadyAttempt(1);
    assert.equal(harness.targetStageCount(), 1);
    const restored = harness.events.filter((value) => value === 'restore:hidden').length;
    const duplicateReplies = await harness.deliverPrepareAgain();
    assert.equal(duplicateReplies.length, 1);
    assert.equal(decodeServiceRelocationControlResponse(duplicateReplies[0]!).kind, 'ready');
    assert.equal(harness.events.filter((value) => value === 'restore:hidden').length, restored);
    assert.equal(harness.prepareFingerprints.length, 1, 'sender never resubmits PREPARE');
    assert.equal(harness.targetStageCount(), 1);
    assert.equal(harness.targetActorManager.aborted, 0);
    assert.equal(harness.location.commits, 0);
    harness.reachRestoreDeadline(t);
    await assert.rejects(
      relocation,
      (error) =>
        error instanceof ZLinkBackendResultError && error.result === RequestResult.NotConnected
    );
    assert.equal(harness.location.preserves, 1);
  } finally {
    await harness.dispose();
  }
});

test('ActorJoin target stage follows the source authority decision', async (t) => {
  const harness = createActorJoinHostHarness({
    readyResult: SubmitResult.NotConnected,
    dropPrepareFailure: true
  });
  harness.location.liveLeases.set('source-owner', 3n);
  harness.location.liveLeases.set('target-owner', 14n);
  let reportWarning!: () => void;
  const warning = new Promise<void>((resolve) => {
    reportWarning = resolve;
  });
  const stopObserving = observeRelocationWarnings((marker) => {
    if (marker === '[zlink.runtime.relocation.cutover_timeout]') reportWarning();
  });
  const relocation = harness.relocate();
  void relocation.catch(() => undefined);
  try {
    await harness.waitForReadyAttempt(1);
    await warning;
    assert.equal(harness.targetStageCount(), 1);
    assert.equal(harness.location.commits, 0);
    assert.equal(harness.targetActorManager.published, 0);
    harness.reachRestoreDeadline(t);
    await assert.rejects(relocation, /Restore deadline reached./);
    assert.equal(harness.location.preserves, 1);
    await harness.targetIdle();
    assert.equal(harness.targetActorManager.aborted, 1);
    assert.equal(harness.location.commits, 0);
    assert.equal(harness.targetActorManager.published, 0);
    const late = await harness.deliverPrepareAgain();
    assert.equal(decodeServiceRelocationControlResponse(late[0]!).kind, 'failed');
  } finally {
    stopObserving();
    await harness.dispose();
  }
});

test(
  'a target-side restore failure delivers Failed(53) end to end and restores source memory ' +
    'before any deadline',
  async () => {
    // Spec 28 §9: an explicit Failed must be consumed promptly by the source's
    // pending Prepare ACK (not discovered only via timeout), and because Ready
    // never arrived, runCoordinator's finally must restore (abort) the source
    // authority from the retained in-memory payload.
    const harness = createActorJoinHostHarness({});
    harness.targetActorManager.prepareRelocationActor = async () => {
      throw new Error('Target factory failed for this test.');
    };
    const originalWarn = console.warn;
    const originalError = console.error;
    console.warn = () => {};
    console.error = () => {};
    try {
      const started = performance.now();
      await assert.rejects(harness.relocate(), (error: unknown) => {
        assert.ok(
          error instanceof ZLinkFrameworkException,
          'must reject with a typed framework exception'
        );
        assert.equal(
          error.kind,
          ZLinkFrameworkErrorKind.InternalFailure,
          'a factory failure classifies as requestFailed(17) -> InternalFailure'
        );
        return true;
      });
      assert.ok(
        performance.now() - started < 5_000,
        'the explicit Failed must resolve the relocation well before the control deadline'
      );
      assert.equal(
        harness.location.aborts,
        0,
        'a restore failure before reservation must not create an aggregate marker to abort'
      );
      assert.equal(
        harness.events.includes('source:rolled-back'),
        true,
        'the source in-memory seal must still roll back before the failure returns'
      );
    } finally {
      console.warn = originalWarn;
      console.error = originalError;
      await harness.dispose();
    }
  }
);

test('a relocation target Restore holds one activation admission from Prepare until target commit', async () => {
  // MeshNode §5.1 Pending activation: the target MeshNode counts the Restore from the moment it
  // receives the Prepare until the target commit, in the same record placement reads.
  let events: string[] = [];
  const activationAdmission = new ZLinkActivationAdmission(() => 1);
  const observeAdmission = (meshName: string) => {
    const current = activationAdmission.current(meshName);
    assert.equal(activationAdmission.hasHeadroom(meshName), current.active === 0);
    events.push(`activation:${meshName}:${current.active}/${current.limit}`);
  };
  const acquire = activationAdmission.acquire.bind(activationAdmission);
  activationAdmission.acquire = async (meshName, signal) => {
    const release = await acquire(meshName, signal);
    observeAdmission(meshName);
    return () => {
      release();
      observeAdmission(meshName);
    };
  };
  const harness = createActorJoinHostHarness({ holdAccepted: true, activationAdmission });
  events = harness.events;
  try {
    await harness.relocate();
    harness.releaseAccepted();
    await harness.targetIdle();
    assert.deepEqual(
      harness.events.filter(
        (value) => value.startsWith('activation:') || value === 'cas' || value === 'dispatch:open'
      ),
      ['activation:mesh-a:1/1', 'cas', 'activation:mesh-a:0/1', 'dispatch:open']
    );
    assert.deepEqual(activationAdmission.current('mesh-a'), { active: 0, limit: 1 });
  } finally {
    await harness.dispose();
  }
});

test('a relocation target Restore that fails releases its activation admission', async () => {
  const activationAdmission = new ZLinkActivationAdmission(() => 1);
  const harness = createActorJoinHostHarness({ activationAdmission });
  let heldDuringRestore: unknown;
  harness.targetActorManager.prepareRelocationActor = async () => {
    heldDuringRestore = activationAdmission.current('mesh-a');
    throw new Error('Target factory failed for this test.');
  };
  const originalWarn = console.warn;
  const originalError = console.error;
  console.warn = () => {};
  console.error = () => {};
  try {
    await assert.rejects(harness.relocate());
    assert.deepEqual(heldDuringRestore, { active: 1, limit: 1 });
    assert.deepEqual(activationAdmission.current('mesh-a'), { active: 0, limit: 1 });
  } finally {
    console.warn = originalWarn;
    console.error = originalError;
    await harness.dispose();
  }
});

test('ActorJoin source profile reaches the existing Message Follow terminal after leave submit failure', async () => {
  const harness = createActorJoinHostHarness({
    sourceLeaveResult: SubmitResult.NotConnected
  });
  const originalWarn = console.warn;
  console.warn = () => {};
  try {
    await harness.relocate();
    await harness.targetIdle();
    assert.equal(harness.sourceProfileCount(), 1);

    harness.completeSourceCleanup();
    await harness.sourceLeaveIdle();
    assert.equal(harness.sourceProfileCount(), 0);
    assert.deepEqual(
      harness.events.filter(
        (value) => value.startsWith('source:onLeave') || value === 'source:removed'
      ),
      ['source:onLeave:started', 'source:onLeave:completed', 'source:removed']
    );
  } finally {
    console.warn = originalWarn;
    await harness.dispose();
  }
});

test('post-commit local cleanup failure preserves Accepted and is diagnosed once', async (t) => {
  const failure = new Error('local cleanup failed after target commit');
  const diagnostics = observeRelocationErrors(t);
  let attempts = 0;
  const harness = createActorJoinHostHarness({
    commitSource: async () => {
      attempts++;
      throw failure;
    }
  });
  try {
    const result = await harness.relocate();
    assert.equal(String(result.actorRef.nodeRid), 'target');
    await harness.sourceLeaveIdle();
    await diagnostics.idle();
    diagnostics.assertCleanupFailure([failure]);
    assert.equal(harness.events.filter((event) => event === 'source:removed').length, 1);
    assert.equal(attempts, 1);
    const authority = await harness.location.readAuthority();
    assert.equal(authority.kind, 'snapshot');
    if (authority.kind === 'snapshot') assert.equal(authority.ownerId, 'target-owner');
  } finally {
    await harness.dispose();
  }
});

test('source retirement completes registry removal and reports all failed stages once', async (t) => {
  const leaveFailure = new Error('source leave failed');
  const retireFailure = new Error('source registry cleanup failed');
  const diagnostics = observeRelocationErrors(t);
  const harness = createActorJoinHostHarness({
    sourceLeaveFailure: leaveFailure,
    sourceRetirementFailure: retireFailure
  });
  try {
    await harness.relocate();
    await harness.sourceLeaveIdle();
    await diagnostics.idle();
    assert.equal(harness.events.filter((event) => event === 'source:removed').length, 1);
    diagnostics.assertCleanupFailure([leaveFailure, retireFailure]);
    assert.equal(await harness.deliverSourceLeaveAgain(), true);
    harness.completeSourceCleanup();
    await harness.sourceLeaveIdle();
    await diagnostics.idle();
    assert.equal(harness.events.filter((event) => event === 'source:removed').length, 1);
    assert.equal(diagnostics.records.length, 1);
  } finally {
    await harness.dispose();
  }
});

test('post-commit source cleanup failure preserves Accepted and reports all failures once', async (t) => {
  const failure = new Error('source cleanup failed after target commit');
  const leaveFailure = new Error('source leave failed after target commit');
  const retirementFailure = new Error('source disposal failed after target commit');
  const diagnostics = observeRelocationErrors(t);
  let attempts = 0;
  const harness = createActorJoinHostHarness({
    sourceLeaveFailure: leaveFailure,
    sourceRetirementFailure: retirementFailure,
    commitSource: async () => {
      attempts++;
      throw failure;
    }
  });
  try {
    const result = await harness.relocate();
    assert.equal(String(result.actorRef.nodeRid), 'target');
    assert.equal(attempts, 1);
    await harness.sourceLeaveIdle();
    await diagnostics.idle();
    assert.equal(harness.events.filter((event) => event === 'source:removed').length, 1);
    diagnostics.assertCleanupFailure([failure, leaveFailure, retirementFailure]);
  } finally {
    await harness.dispose();
  }
});

interface NativeRouteChangePeers {
  source: { raw: RawServiceMeshRuntime };
  target: { raw: RawServiceMeshRuntime };
  until(predicate: () => boolean, label: string): Promise<void>;
  hold(): void;
  held(): boolean;
  release(): void;
  switchRoute(forceReplacement?: boolean): Promise<void>;
  close(): Promise<void>;
}

interface ActorJoinHarnessOptions {
  readonly missingInventory?: boolean;
  readonly corruptInventoryDigest?: boolean;
  readonly realSourceCapture?: boolean;
  readonly sourceQuiescenceChanged?: (safe: boolean) => void;
  readonly explicitFailureCode?: number;
  readonly submitFailure?: unknown;
  readonly rollbackFailure?: unknown;
  readonly sessionOwnerRouteReady?: () => boolean;
  readonly waitSessionOwnerRoute?: (signal?: AbortSignal) => Promise<void>;
  readonly requestPeerReconcile?: () => Promise<void>;
  readonly transport?: NativeRouteChangePeers;
  readonly beforeControlSubmit?: (kind: string) => void;
  readonly beforeFirstStateDelivery?: () => Promise<void>;
  readonly missingAfterTargetCommit?: boolean;
  readonly beforeSourceSettlementRead?: () => Promise<void>;
  readonly sourceLeaveFailure?: Error;
  readonly sourceRetirementFailure?: Error;
  readonly commitSource?: () => Promise<void>;
  readonly holdAccepted?: boolean;
  readonly holdSourceLeave?: boolean;
  readonly beforePrepareFailure?: () => void;
  readonly dropPrepareFailure?: boolean;
  readonly readyResult?: number;
  readonly readyResults?: number[];
  readonly sourceLeaveResult?: number;
  readonly dropCutover?: boolean;
  readonly canonicalRecovery?: boolean;
  readonly targetRequestTimeoutMs?: number;
  readonly activationAdmission?: ZLinkActivationAdmission;
  readonly metrics?: ZLinkRuntimeMetrics;
}

const { fixedRidHostClock } = require(process.cwd() + '/test/helpers/fixed-rid-host-clock') as {
  fixedRidHostClock(t: TestContext): { advance(milliseconds: number): void };
};

function createActorJoinHostHarness(options: ActorJoinHarnessOptions = {}) {
  let sourceRouteGeneration = 1n;
  let sourceRouteReady = true;
  const sourceRouteObservers = new Set<(rid: string) => void>();
  const events: string[] = [];
  const controlKinds: string[] = [];
  const prepareFingerprints: string[] = [];
  const readyReplies: Buffer[] = [];
  const attemptedReplies: Buffer[] = [];
  const relocationId = '00000000-0000-0000-0000-000000000091';
  let canonicalHandoffId: string | undefined;
  const actorId = 'actor-host-profile';
  const completionOperationId = { high: 61n, low: 67n };
  const sourceActor = {
    context: { actorId, meshName: 'mesh-a' },
    onJoinCompleted(result: { status: string; kind?: ZLinkFrameworkErrorKind }) {
      events.push(`source:join:${result.status}:${result.kind}`);
    }
  };
  const sourceActorRef = {
    actorId,
    objectGeneration: 5n,
    meshName: 'mesh-a',
    nodeRid: 'source'
  };
  const targetDescriptor = {
    rid: 'target',
    lifecycleGeneration: 6n,
    ownerId: 'target-owner',
    leaseGeneration: 14n,
    applicationVersion: 4n,
    entrySpotId: 'entry-target'
  };
  const sourceAuthority: ZLinkAuthoritySnapshot = {
    kind: 'snapshot',
    storeVersion: { value: 'source-v1' } as never,
    payload: encodeActorAuthorityIdentity({
      actorType: 'Player',
      actor: sourceActorRef as never,
      meshName: 'mesh-a',
      ownerNodeGeneration: 2n,
      owner: { ownerId: 'source-owner', leaseGeneration: 3n },
      spotId: 'source-room',
      spotGeneration: 4n,
      spotKind: ZLinkSpotKind.User
    }),
    objectGeneration: 5n,
    authorityOwnerGeneration: 11n,
    ownerId: 'source-owner',
    ownerLeaseGeneration: 3n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: { meshName: 'mesh-a', rid: 'source' },
      descriptorLifecycleGeneration: 2n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date()
  };
  const location = actorJoinLocationStore(sourceAuthority, events, options);
  const registration = {
    spotNodes: new Map([
      [
        'mesh-a',
        {
          actorFactoryRegistrations: {
            Player: { implementation: class Player {}, relocation: { kind: 'recreate' } }
          }
        }
      ]
    ])
  };
  const sourceState: any = options.realSourceCapture
    ? new ZLinkActorRuntimeState(actorId)
    : {
        actorId,
        actorType: 'Player',
        actor: sourceActor,
        // The simulated handoff rewrites the route and spot directly. Its source keeps
        // execution authority at the Preserve fence only for this same actor instance.
        canDeliverJoinCompletion: (actor: unknown) => actor === sourceActor,
        meshName: 'mesh-a',
        spotId: options.canonicalRecovery === true ? 'entry-spot-estimate' : 'source-room',
        spotMembershipEpoch: 8n,
        nativeActorRef: { actorId, generation: 5n, nodeRid: 'source' },
        locationGeneration: 11n
      };
  if (options.realSourceCapture) {
    sourceState.rememberMeshName('mesh-a');
    sourceState.getOrStartCreation('Player', false, async () => ({
      status: 'created',
      actor: sourceActor
    }));
    sourceState.bindActor(sourceActor, sourceActor.context);
    sourceState.setNativeActorRef({ actorId, generation: 5n, nodeRid: 'source' });
    sourceState.setJoinedSpot('source-room', undefined, 8n, 4n);
    sourceState.setLocationGeneration(11n);
  }
  const packets = ['B1', 'B2', 'D1'].map((label, index) => actorJoinHandoffPacket(index, label));
  let releaseAccepted = () => {};
  const acceptedGate =
    options.holdAccepted === true
      ? new Promise<void>((resolve) => {
          releaseAccepted = resolve;
        })
      : Promise.resolve();
  let releaseSourceLeave = () => {};
  const sourceLeaveGate =
    options.holdSourceLeave === true
      ? new Promise<void>((resolve) => {
          releaseSourceLeave = resolve;
        })
      : Promise.resolve();
  let sourceLeaveDone!: () => void;
  const sourceLeaveIdle = new Promise<void>((resolve) => {
    sourceLeaveDone = resolve;
  });
  const sourceCleanupRefs: unknown[] = [];
  let submittedSourceLeave: Buffer | undefined;
  const sourceLeaveSpotIds: unknown[] = [];
  const sourceActorManager = {
    detachRelocationSource(state: typeof sourceState) {
      sourceCleanupRefs.push(state.nativeActorRef);
    },
    async completeCoreRelocationSource(_actorId: string, state: typeof sourceState) {
      assert.equal(state, sourceState);
      events.push('source:removed');
      sourceLeaveDone();
      if (options.sourceRetirementFailure !== undefined) throw options.sourceRetirementFailure;
    }
  };
  const followed: string[] = [];
  const sourceHandoff = new ZLinkActorHandoffCoordinator({
    requestTimeoutMs: 30_000,
    async relayMessageFollow(_actor, route, _parts, wire) {
      assert.equal(wire.kind, 'actorSend');
      followed.push(route.actor.nodeRid);
    },
    requestSource: () => ({
      meshName: 'mesh-a',
      objectGeneration: 5n,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 3n,
      nodeRid: 'source',
      nodeGeneration: 2n,
      authorityOwnerGeneration: 11n
    }),
    validateReplySource: () => true,
    isCurrentActorRef: () => false
  });
  const sourceCommits: unknown[][] = [];
  const sourceSerial = new ZLinkSpotSerialExecutor(
    new ZLinkSpotSerialTurnExecutor(true, 'source-room' as never),
    ZLinkUserSpotExecutionMode.PerActor,
    'source-room'
  );
  const pendingCaptures: Promise<unknown>[] = [];
  const fifoAdmissions: Promise<void>[] = [];
  const resumeObservations: Array<{ label: string; preserves: number; moving: boolean }> = [];
  const originalRequests: Array<{ id?: bigint; deadlineMs?: number; timeoutMs: number }> = [];
  const capture = (label: string, index: number) => {
    const packet = actorJoinHandoffPacket(index, label);
    const parts = [Message.from('header:' + label), Message.from(label)];
    try {
      const captured = sourceHandoff.capture(
        'remote',
        actorId,
        parts,
        false,
        undefined,
        attachActorMessageFollowContext(sourceActorRef as never, packet.messageFollowContext)
      );
      assert.notEqual(captured, undefined);
      pendingCaptures.push(Promise.resolve(captured));
      events.push('source:capture:' + label);
    } finally {
      parts.forEach((p) => p.close());
    }
  };
  const membershipTurn = options.realSourceCapture
    ? new ZLinkSpotSerialTurnExecutor(true, 'source-room' as never)
    : undefined;
  const sourceActivation =
    membershipTurn === undefined
      ? undefined
      : new ZLinkSpotActivation({
          meshName: 'mesh-a',
          spotId: 'source-room',
          domain: {
            kind: 'user',
            executionMode: ZLinkUserSpotExecutionMode.PerActor,
            relocationCoordinationMode: 'framework_managed'
          },
          spotType: class Room {},
          spot: {},
          serial: membershipTurn,
          timers: {},
          actorHandlers: {},
          handlers: {}
        } as never);
  sourceActivation?.commitActorJoin(sourceActor as never);
  const actualMembership =
    sourceActivation === undefined
      ? undefined
      : new ZLinkSpotActorMembership({
          resolveActivation: () => sourceActivation
        });
  const membershipFailures: unknown[] = [];
  const prepareFailures: unknown[] = [];
  const freshIngress = () => {
    const activation = sourceActivation;
    assert.notEqual(activation, undefined);
    return resolveActorIngress({ actorId, parts: [] } as never, false, {
      resolveActor: () => sourceActor as never,
      membership: {
        resolveOwner: () =>
          activation!.hasDepartedActor(actorId)
            ? {}
            : { nativeActorRef: sourceState.nativeActorRef, meshName: activation!.meshName }
      }
    }).kind;
  };
  const membership = {
    async beginActorTransfer() {
      events.push('source:membership-begin');
      if (options.realSourceCapture)
        await actualMembership!.beginActorTransfer('source-room', actorId);
      assert.equal(sourceState.isMoving, true);
      capture('B1', 0);
      capture('B2', 1);
    },
    async cancelActorTransfer() {
      events.push('source:membership-cancel');
      if (options.realSourceCapture) {
        if (options.rollbackFailure !== undefined)
          membershipTurn!.setLifecycleAdmissionClosed(true);
        try {
          await actualMembership!.cancelActorTransfer('source-room', actorId);
        } catch (error) {
          membershipFailures.push(error);
          throw error;
        }
        events.push('source:membership-restored');
      } else if (options.rollbackFailure !== undefined) throw options.rollbackFailure;
    },
    async commitActorLeaveAfterTransfer() {
      events.push('source:committed');
    },
    async prepareActorLeaveForTransfer() {
      events.push('source:onLeave:completed');
    },
    admitSourceActorPacketPrefix(id: string, records: readonly any[]) {
      events.push('source:fifo-admit');
      const admission = sourceSerial.admitActorPacketPrefix(id, records, async (_serial, parts) => {
        const label = Buffer.from(parts[1]!.data()).toString();
        const observation = { label, preserves: location.preserves, moving: sourceState.isMoving };
        resumeObservations.push(observation);
        events.push('source:handler:' + label);
        return undefined;
      });
      fifoAdmissions.push(admission.terminal);
      return admission;
    }
  };
  const realSourceActorTransfer = new ZLinkActorTransferRuntime({
    actorHandoff: sourceHandoff,
    spotManager: () => membership,
    actorManager: () => sourceActorManager,
    authorityStore: () => location,
    currentOwner: () => ({ ownerId: 'source-owner', leaseGeneration: 3n }),
    requireMeshNode: () => sourceNode,
    routeTransport: {},
    notifyEntrySpotActorLeft: async () => {},
    locationLifecycle: () => undefined,
    clearRemoteActorPacketTarget() {},
    reportPostCommitError: (error: unknown) => deliveryErrors.push(error)
  } as never);
  const sourceActorTransfer = options.realSourceCapture
    ? realSourceActorTransfer
    : {
        async prepareMaintenanceSession(
          _actor: unknown,
          _state: unknown,
          _signal: unknown,
          _retainSource: unknown,
          relocation: { high: bigint; low: bigint }
        ) {
          sourceHandoff.begin(actorId, 5n);
          return {
            target: {
              routerChannelId: 'session.route',
              targetNodeRid: 'session-owner',
              spotId: 'session-entry',
              sessionNodeRid: 'session-owner',
              sessionRid: 'session-1',
              bindingGeneration: 5n,
              serviceWireRelocation: {
                relocation,
                coordinator: {
                  ownerId: sourceAuthority.ownerId,
                  leaseGeneration: sourceAuthority.ownerLeaseGeneration,
                  nodeRid: 'source',
                  nodeGeneration: 2n,
                  expectedAuthorityStoreVersion: sourceAuthority.storeVersion.value
                },
                session: {
                  sessionOwnerNodeRid: 'session-owner',
                  sessionOwnerNodeGeneration: 7n,
                  sessionOwnerId: 'session-owner-id',
                  sessionOwnerLeaseGeneration: 8n,
                  sessionRid: 'session-1',
                  bindingGeneration: 5n
                }
              }
            },
            handoffBacklog: packets.slice(0, 2),
            takeRelocationRelay: () => packets.slice(2),
            setReplayResults() {},
            async commit(...args: unknown[]) {
              sourceCommits.push(args);
              sourceHandoff.complete(
                actorId,
                args[0] as never,
                args[1] as never,
                [],
                args[2] as never
              );
              events.push('source:committed');
              await options.commitSource?.();
            },
            async rollback() {
              sourceHandoff.cancel(actorId);
              events.push('source:rolled-back');
              if (options.rollbackFailure !== undefined) throw options.rollbackFailure;
            },
            discard() {
              events.push('source:discarded');
            }
          };
        },
        async completeRelocationSourceLeave(_actor: unknown, sourceSpotId: unknown) {
          sourceLeaveSpotIds.push(sourceSpotId);
          events.push('source:onLeave:started');
          await sourceLeaveGate;
          if (options.sourceLeaveFailure !== undefined) throw options.sourceLeaveFailure;
          events.push('source:onLeave:completed');
        }
      };

  let targetState: ZLinkActorRuntimeState | undefined;
  let releaseTargetPublication!: () => void;
  const targetPublication = new Promise<void>((resolve) => {
    releaseTargetPublication = resolve;
  });
  const targetActor = { context: { actorId, meshName: 'mesh-a' } };
  const targetActorManager = {
    published: 0,
    aborted: 0,
    async prepareRelocationActor(
      restoredActorId: string,
      actorType: string,
      objectGeneration: bigint,
      authorityOwnerGeneration: bigint,
      spotId: string | undefined,
      spotGeneration: bigint,
      membershipEpoch: bigint
    ) {
      assert.equal(
        spotId,
        undefined,
        'Entry relocation preserves logical membership at the native boundary'
      );
      events.push('restore:hidden');
      const native = targetCanonicalRuntime.restoreActorAuthority(
        restoredActorId,
        actorType,
        objectGeneration,
        authorityOwnerGeneration,
        spotId ?? String(targetDescriptor.rid),
        spotId === undefined ? targetDescriptor.lifecycleGeneration : spotGeneration,
        membershipEpoch
      );
      targetState = new ZLinkActorRuntimeState(restoredActorId);
      targetState.setNativeActorRef(native.ref);
      return targetActor;
    },
    getState() {
      return targetState;
    },
    adoptCreatedAuthority() {
      const stage = [...((targetRuntime as any).targetStages as Map<string, any>).values()][0];
      const hidden = [...stage.staging.hidden.values()][0];
      const labels = hidden.replayPackets.map((packet: any) =>
        Buffer.from(packet.payload, 'base64').toString()
      );
      events.push(`queue:merged:${labels.join(',')}`);
      events.push('route:closed');
    },
    publishRelocationActor() {
      this.published += 1;
      events.push('dispatch:open');
      releaseTargetPublication();
    },
    async abortRelocationActor() {
      this.aborted += 1;
      events.push('restore:aborted');
    }
  };
  const admissions = new ZLinkFormalRemoteActorAdmissionRegistry(options.targetRequestTimeoutMs);
  let restoredCanonicalRecovery: CanonicalActorJoinRecovery | undefined;
  if (options.canonicalRecovery !== true) {
    admissions.begin({
      actorId,
      actorType: 'Player',
      actorRef: sourceActorRef as never,
      spotId: 'entry-target' as never,
      targetSpotGeneration: 6n,
      expectedMembershipEpoch: 8n,
      requestFingerprint: 'public-admission',
      transferId: relocationId,
      completionOperationId
    });
    admissions.complete(relocationId, {
      accepted: true,
      actorRef: sourceActorRef as never,
      deferredJoinCompletion: { reference: 'accepted-root' } as never
    });
  }
  assert.notEqual(
    `${completionOperationId.high.toString(16)}:${completionOperationId.low.toString(16)}`,
    relocationId
  );

  let sourceRuntime!: ZLinkHostServiceRelocationRuntime;
  let targetRuntime!: ZLinkHostServiceRelocationRuntime;
  let sourceSignal = new AbortController();
  let sourceDeadlineAtMs: number | undefined;
  const targetDeliveries: Promise<void>[] = [];
  const sourceDeliveries: Promise<void>[] = [];
  const deliveryErrors: unknown[] = [];
  const taskShutdown = new AbortController();
  const taskErrorSink = new ZLinkRuntimeTaskErrorSink();
  taskErrorSink.onRuntimeTaskException(({ error }) => deliveryErrors.push(error));
  const detachedTaskRunner = new ZLinkRuntimeTaskRunner(taskErrorSink, taskShutdown.signal);
  const deliver = (
    runtime: ZLinkHostServiceRelocationRuntime,
    sourceNodeRid: string,
    frames: readonly Uint8Array[],
    deliveries: Promise<void>[]
  ) => {
    const parts = frames.map((frame) => Message.from(frame));
    const delivery = Promise.resolve(
      deliverControl(runtime, 'mesh-a', {
        kind: ReceiveKind.NodeSend,
        domain: ReadyDomain.Infrastructure,
        sourceNodeRid,
        sourceNodeGeneration:
          sourceNodeRid === 'source'
            ? sourceNode.status().lifecycleGeneration
            : targetDescriptor.lifecycleGeneration,
        parts
      } as never)
    )
      .then(() => undefined)
      .catch((error) => {
        deliveryErrors.push(error);
        if (runtime === targetRuntime && options.readyResults === undefined) {
          sourceSignal.abort(error);
        }
      })
      .finally(() => parts.forEach((part) => part.close()));
    deliveries.push(delivery);
  };
  const sourceNode = {
    status: () => ({ routingId: 'source', lifecycleGeneration: 2n }),
    peers: () => [{ routingId: 'target', lifecycleGeneration: 6n, state: 3 }],
    sendInfrastructureControl(targetRid: string, bytes: Uint8Array) {
      return sourceNode.sendInfrastructureControlFrames(targetRid, [bytes]);
    },
    sendInfrastructureControlFrames(_targetRid: string, frames: readonly Uint8Array[]) {
      const bytes = frames[0]!;
      const control = readRelocationControl(frames);
      if (control !== undefined) {
        controlKinds.push(control.kind);
        if (control.kind === 'prepare') {
          prepareFingerprints.push(Buffer.from(bytes).toString('base64'));
        }
        if (control.kind === 'cutover' && options.dropCutover === true) {
          return SubmitResult.Ok;
        }
      }
      if (control !== undefined) options.beforeControlSubmit?.(control.kind);
      if (options.transport !== undefined) {
        return options.transport.source.raw
          .sendService(_targetRid, frames)
          .then((sent) => (sent ? SubmitResult.Ok : SubmitResult.NotConnected));
      }
      const gate =
        control?.kind === 'state' && control.chunkOrdinal === 0
          ? options.beforeFirstStateDelivery?.()
          : undefined;
      if (gate !== undefined) {
        return gate.then(() => {
          deliver(targetRuntime, 'source', frames, targetDeliveries);
          return SubmitResult.Ok;
        });
      }
      queueMicrotask(() => deliver(targetRuntime, 'source', frames, targetDeliveries));
      return SubmitResult.Ok;
    },
    observePeerRoute: () =>
      options.transport?.source.raw.observePeerRoute('target') ?? {
        generation: sourceRouteGeneration,
        ready: sourceRouteReady
      },
    observePeerRouteChanged: (listener: (rid: string) => void) => {
      if (options.transport !== undefined)
        return options.transport.source.raw.observePeerRouteChanged(listener);
      sourceRouteObservers.add(listener);
      return () => {
        sourceRouteObservers.delete(listener);
      };
    },
    observePeerConnectionIntentRemoved: () => () => {},
    requestInfrastructureControlFrames(
      targetRid: string,
      frames: readonly Uint8Array[],
      requestOptions?: {
        readonly timeoutMs?: number;
        readonly signal?: AbortSignal;
        readonly onSubmitted?: (signal: AbortSignal) => Promise<void>;
        readonly requestOperation?: PendingOperation<unknown>;
      }
    ): Promise<readonly Uint8Array[]> {
      return requestDurableService(
        sourceNode,
        targetRid,
        frames,
        requestOptions!.requestOperation!,
        'Prepare',
        requestOptions?.signal,
        requestOptions?.onSubmitted
      );
    },
    requestService(
      _targetRid: string,
      frames: readonly Uint8Array[],
      timeoutMs: number,
      onAdmitted?: () => void,
      pending?: Pick<PendingOperation<unknown>, 'id' | 'deadlineMs'>,
      receiver?: undefined,
      onSubmitted?: () => void
    ): Promise<readonly Buffer[]> {
      if (options.submitFailure !== undefined) throw options.submitFailure;
      originalRequests.push({ id: pending?.id, deadlineMs: pending?.deadlineMs, timeoutMs });
      if (options.realSourceCapture) {
        capture('D1', 2);
      }
      const bytes = frames[0]!;
      const control = readRelocationControl(bytes);
      if (control !== undefined) {
        controlKinds.push(control.kind);
        if (control.kind === 'prepare') {
          prepareFingerprints.push(Buffer.from(bytes).toString('base64'));
        }
      }
      if (options.transport === undefined && control !== undefined)
        options.beforeControlSubmit?.(control.kind);
      if (options.transport !== undefined)
        return options.transport.source.raw.requestService(
          _targetRid,
          frames,
          timeoutMs,
          onAdmitted,
          pending,
          receiver,
          onSubmitted
        );
      const reply = new Promise<readonly Buffer[]>((resolve, reject) => {
        const parts = frames.map((frame) => Message.from(frame));
        let settled = false;
        const finish = (action: () => void) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          action();
        };
        const timer = setTimeout(
          () => finish(() => reject(new Error('in-memory infrastructure request timed out'))),
          timeoutMs
        );
        const delivery = Promise.resolve(
          deliverControl(targetRuntime, 'mesh-a', {
            kind: ReceiveKind.NodeRequest,
            sourceNodeRid: 'source',
            parts,
            reply: (reply: Uint8Array | readonly Uint8Array[]) => {
              events.push('ready:submit');
              const queuedResult = options.readyResults?.shift();
              const result = queuedResult ?? options.readyResult ?? SubmitResult.Ok;
              const replyParts = Array.isArray(reply) ? reply : [reply];
              attemptedReplies.push(Buffer.from(replyParts[0]!));
              if (result === SubmitResult.Ok) {
                readyReplies.push(Buffer.from(replyParts[0]!));
                finish(() =>
                  resolve(
                    options.explicitFailureCode === undefined
                      ? replyParts.map((part) => Buffer.from(part))
                      : [
                          encodeServiceRelocationControlResponse({
                            ...decodeServiceRelocationControlResponse(Buffer.from(replyParts[0]!)),
                            kind: 'failed',
                            failureCode: options.explicitFailureCode
                          } as ServiceMaintenanceRelocationFailed)
                        ]
                  )
                );
              }
              if (result !== SubmitResult.Ok) {
                options.beforePrepareFailure?.();
                if (options.dropPrepareFailure) return result;
                sourceRouteReady = false;
                const failure = new ZLinkBackendResultError('request', RequestResult.NotConnected);
                prepareFailures.push(failure);
                finish(() => reject(failure));
              }
              return result;
            }
          } as never)
        )
          .then(() => undefined)
          .catch((error) => {
            if (options.dropPrepareFailure) return;
            deliveryErrors.push(error);
            if (options.readyResults === undefined) sourceSignal.abort(error);
            finish(() => reject(error));
          })
          .finally(() => parts.forEach((part) => part.close()));
        targetDeliveries.push(delivery);
      });
      onSubmitted?.();
      return reply;
    }
  };
  const targetNode = {
    isPeerRouteReady(peerRid: string, generation: bigint) {
      return (
        peerRid === 'session-owner' &&
        generation === 7n &&
        (options.sessionOwnerRouteReady?.() ?? true)
      );
    },
    waitForPeerRoute(
      _peerRid: string,
      _generation: bigint,
      _deadline: bigint,
      signal?: AbortSignal
    ) {
      assert.notEqual(options.waitSessionOwnerRoute, undefined);
      return options.waitSessionOwnerRoute!(signal);
    },
    status: () => ({ routingId: 'target', lifecycleGeneration: 6n }),
    peers: () => [{ routingId: 'source', lifecycleGeneration: 2n, state: 3 }],
    actorLookup(lookupActorId: string) {
      assert.equal(lookupActorId, actorId);
      const native = targetCanonicalRuntime.actor(lookupActorId);
      assert.ok(native);
      return {
        actor: native.ref,
        spotId: native.spot.spotId,
        spotGeneration: native.spot.generation,
        membershipEpoch: native.membershipEpoch
      };
    },
    restoreActorAuthority(
      restoredActorId: string,
      stableType: string,
      objectGeneration: bigint,
      authorityOwnerGeneration: bigint,
      spotId: string,
      spotGeneration: bigint,
      membershipEpoch: bigint
    ) {
      assert.equal(stableType, 'Player');
      const native = targetCanonicalRuntime.restoreActorAuthority(
        restoredActorId,
        stableType,
        objectGeneration,
        authorityOwnerGeneration,
        spotId,
        spotGeneration,
        membershipEpoch
      );
      events.push(`raw-authority:${authorityOwnerGeneration}`);
      return native.ref;
    },
    restoreActorSessionBinding(
      ...args: Parameters<ServiceStatefulRuntime['restoreActorSessionBinding']>
    ) {
      targetCanonicalRuntime.restoreActorSessionBinding(...args);
    },
    sendInfrastructureControl(_sourceRid: string, bytes: Uint8Array) {
      submittedSourceLeave = Buffer.from(bytes);
      events.push('sourceLeave:submit');
      if (options.sourceLeaveResult !== undefined) return options.sourceLeaveResult;
      if (options.transport !== undefined)
        return options.transport.target.raw
          .sendService(_sourceRid, [bytes])
          .then((sent) => (sent ? SubmitResult.Ok : SubmitResult.NotConnected));
      queueMicrotask(() => deliver(sourceRuntime, 'target', [bytes], sourceDeliveries));
      return SubmitResult.Ok;
    }
  };
  const targetSpotManager = {
    admitSourceActorPacketPrefix(_actorId: string, records: readonly any[]) {
      const terminals = targetMailbox.admitDurablePrefix(
        records.map((record) => ({
          operation: (executeChild: any) =>
            record.drain((parts: readonly Message[]) =>
              executeChild(() => {
                events.push(`replay:${Buffer.from(parts[1]!.data()).toString()}`);
              })
            ),
          preparation: record.preparation,
          workOptions: { onWithdrawable: record.onWithdrawable }
        }))
      );
      return { terminal: Promise.all(terminals).then(() => undefined) };
    },
    beginActorJoinRelocation: DefaultZLinkSpotManager.prototype.beginActorJoinRelocation,
    requireActorJoinTarget: DefaultZLinkSpotManager.prototype.requireActorJoinTarget,
    formalRemoteActorAdmissions: admissions,
    formalRemoteTransfers: { delete() {} },
    activations: { resolve: () => undefined },
    resolveRelocationActivation: () => undefined,
    options: {
      entryNodeRid: 'entry-target',
      detachedTaskRunner,
      canonicalActorJoinResolver: async () => ({ actorType: 'Player' }),
      actorResolver: () => undefined,
      async dispatchEntryActorJoin() {
        events.push('onJoined');
      },
      actorTransferRuntime: {
        prepareDeferredJoinAccepted() {
          events.push('recovery:prepared');
          return { reference: 'recovered-root' };
        },
        async deliverDeferredJoinCompletion() {
          events.push('accepted:started');
          await acceptedGate;
          events.push('accepted:completed');
        }
      }
    },
    dispatchMeshActorJoin: DefaultZLinkSpotManager.prototype.dispatchMeshActorJoin,
    // The User Spot lifecycle-lane wrapper delegates to this body.
    dispatchMeshActorJoinCore: (
      DefaultZLinkSpotManager.prototype as unknown as { dispatchMeshActorJoinCore: unknown }
    ).dispatchMeshActorJoinCore,
    async restoreCanonicalActorJoinRecovery(
      recovery: CanonicalActorJoinRecovery,
      signal?: AbortSignal
    ) {
      restoredCanonicalRecovery = recovery;
      await DefaultZLinkSpotManager.prototype.restoreCanonicalActorJoinRecovery.call(
        this as never,
        recovery,
        signal
      );
    },
    finalizeActorJoinRelocation: DefaultZLinkSpotManager.prototype.finalizeActorJoinRelocation,
    openActorJoinRelocation: DefaultZLinkSpotManager.prototype.openActorJoinRelocation
  };
  let canonicalIngress:
    | ((record: {
        readonly command: number;
        readonly wire: ServiceWireValue;
        readonly sourceNodeGeneration: bigint;
        readonly sourceRoutingId: string;
        readonly requestSequence: bigint;
        readonly parts: readonly Buffer[];
        readonly applicationJobOwner: ReturnType<typeof actorJoinApplicationJobOwner>;
      }) => Promise<unknown>)
    | undefined;
  let canonicalReply: ((parts: readonly Buffer[]) => void) | undefined;
  let canonicalMailboxTask = Promise.resolve();
  const targetCanonicalRuntime = new ServiceStatefulRuntime(
    {
      topology: {
        peer: (rid: string) =>
          rid === 'source'
            ? {
                descriptor: {
                  lifecycleGeneration: 2n,
                  protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY]
                }
              }
            : undefined
      },
      mailbox: {
        tryEnqueue(record: { readonly stateful?: ServiceStatefulMailboxData }) {
          const stateful = record.stateful!;
          canonicalMailboxTask = (async () => {
            const requestPayload = stateful.canonicalApplicationPayload!;
            const request = Message.from(requestPayload.payload);
            try {
              await DefaultZLinkSpotManager.prototype.dispatchMeshActorJoin.call(
                targetSpotManager as never,
                'mesh-a',
                { spotId: 'entry-target' } as never,
                {
                  kindData: stateful.kindData,
                  parts: [request],
                  contentType: requestPayload.contentType,
                  isPending: () => true,
                  replyActorJoin: (joinResult: 0 | 1) =>
                    stateful.reply?.(RequestResult.Ok, 0, undefined, {
                      kind: 'actorJoin',
                      joinResult,
                      spot: { spotId: 'entry-target', generation: 6n },
                      membershipEpoch: 8n,
                      receiveChunkLimitBytes: 32 * 1024
                    }) === true
                      ? SubmitResult.Ok
                      : SubmitResult.NotConnected
                } as never
              );
            } finally {
              request.close();
            }
          })();
          return true;
        }
      },
      observePeerRoute: () => ({ generation: 1n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved() {
        return () => {};
      },
      setServiceIngress(handler: typeof canonicalIngress) {
        canonicalIngress = handler;
      },
      replyService(_record: unknown, parts: readonly Buffer[]) {
        canonicalReply?.(parts.map((part) => Buffer.from(part)));
      }
    } as never,
    'target',
    6n
  );
  const canonicalTargetSpot = targetCanonicalRuntime.restoreUserSpotAuthority(
    'entry-target',
    'Entry',
    6n,
    1n
  );
  const sourceCanonicalRuntime = new ServiceStatefulRuntime(
    {
      topology: {
        peer: (rid: string) =>
          rid === 'target'
            ? {
                descriptor: {
                  lifecycleGeneration: 6n,
                  protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY]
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
        const reply = new Promise<readonly Buffer[]>((resolve) => {
          canonicalReply = resolve;
        });
        const applicationJobOwner = actorJoinApplicationJobOwner();
        try {
          await canonicalIngress!({
            command: 28,
            wire: decodeServiceWireFields(parts).value,
            sourceRoutingId: 'source',
            sourceNodeGeneration: 2n,
            requestSequence: 1n,
            parts,
            applicationJobOwner
          });
          await canonicalMailboxTask;
          return await reply;
        } finally {
          applicationJobOwner.close();
        }
      }
    } as never,
    'source',
    2n
  );
  sourceCanonicalRuntime.restoreUserSpotAuthority('source-room', 'Room', 4n, 1n);
  const canonicalSourceActor = sourceCanonicalRuntime.restoreActorAuthority(
    actorId,
    'Player',
    5n,
    11n,
    'source-room',
    4n,
    7n
  );
  sourceCanonicalRuntime.rememberSpotRoute({
    spot: canonicalTargetSpot.ref,
    targetNodeRid: 'target',
    targetNodeGeneration: 6n,
    authorityOwnerGeneration: canonicalTargetSpot.authorityOwnerGeneration,
    ownerLeaseGeneration: 14n,
    storeVersion: 'target-entry-v1'
  });
  const common = {
    registration,
    locationStore: () => location,
    liveDescriptors: async () => [targetDescriptor],
    completions: () => undefined,
    spotNodeRuntime: () => undefined,
    metrics: options.metrics,
    boundSessionRelocation: undefined
  };
  sourceRuntime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    ...common,
    locationStore: () =>
      options.missingAfterTargetCommit
        ? {
            ...location,
            async compareExchangeAuthority(key: unknown, expected: any, mutation: any) {
              if (location.settlingSource) assert.fail('Missing must not attempt source Preserve');
              return location.compareExchangeAuthority(key, expected, mutation);
            },
            async readAuthority() {
              const current = await location.readAuthority();
              if (current.kind === 'snapshot' && current.ownerId === 'target-owner') {
                await targetPublication;
                await targetRuntime.dispose();
                events.push('target:closed');
                const closedAuthority = await location.readAuthority();
                assert.ok(closedAuthority.kind === 'snapshot');
                assert.equal(closedAuthority.ownerId, 'target-owner');
                const deleted = await location.compareExchangeAuthority(
                  encodeAuthorityKey('actor', actorId),
                  closedAuthority.storeVersion,
                  { kind: 'delete' }
                );
                assert.equal(deleted.kind, 'deleted');
                return location.readAuthority();
              }
              return current;
            }
          }
        : {
            ...location,
            async readAuthority() {
              if (controlKinds.includes('cutover')) await options.beforeSourceSettlementRead?.();
              return location.readAuthority();
            }
          },
    currentOwner: () => ({ ownerId: 'source-owner', leaseGeneration: 3n }),
    localDescriptor: () => ({ rid: 'source', lifecycleGeneration: 2n }),
    meshNode: () => sourceNode,
    spotManager: () => undefined,
    actorManager: () => sourceActorManager,
    actorTransfer: sourceActorTransfer,
    sourceQuiescenceChanged: () =>
      options.sourceQuiescenceChanged?.(sourceRuntime.isSafeToShutdown())
  } as never);
  const settleSourceAuthority = sourceRuntime.settleSourceAuthority.bind(sourceRuntime);
  sourceRuntime.settleSourceAuthority = (...args) =>
    location.observeSourceSettlement(() => settleSourceAuthority(...args));
  const targetMailbox = new ZLinkActorSerialExecutor(actorId, 'entry-target');
  const targetTransfer = new ZLinkActorTransferRuntime({
    actorHandoff: new ZLinkActorHandoffCoordinator({
      requestTimeoutMs: 30_000,
      relayMessageFollow: async () => {
        throw new Error('Unexpected Message Follow relay.');
      },
      requestSource: () => ({
        meshName: 'mesh-a',
        objectGeneration: 5n,
        ownerId: 'target-owner',
        ownerLeaseGeneration: 14n,
        nodeRid: 'target',
        nodeGeneration: 6n,
        authorityOwnerGeneration: 12n
      }),
      validateReplySource: () => true
    }),
    spotManager: () => targetSpotManager,
    reportPostCommitError: (error: unknown) => deliveryErrors.push(error)
  } as never);
  targetRuntime = new ZLinkHostServiceRelocationRuntime({
    requests: fixtureRequestRuntime(),
    ...common,
    locationStore: () => ({
      ...location,
      compareExchangeAuthority: (
        key: unknown,
        expected: any,
        mutation: any,
        signal?: AbortSignal
      ) => location.compareExchangeAuthority(key, expected, mutation, signal, 'target')
    }),
    requestPeerReconcile: options.requestPeerReconcile,
    activationAdmission: options.activationAdmission,
    currentOwner: () => ({ ownerId: 'target-owner', leaseGeneration: 14n }),
    localDescriptor: () => targetDescriptor,
    meshNode: () => targetNode,
    spotManager: () => targetSpotManager,
    actorManager: () => targetActorManager,
    actorTransfer: {
      admitRelocationPrefix: targetTransfer.admitRelocationPrefix.bind(targetTransfer),
      async publishRoutedActorOwnership() {
        const actor = targetCanonicalRuntime.actor(actorId);
        assert.ok(actor);
        const binding = targetCanonicalRuntime.actorSessionBinding(actor.ref);
        if (options.realSourceCapture) {
          assert.equal(binding, undefined);
        } else {
          assert.ok(binding);
          assert.equal(binding.sessionOwnerNodeRid, 'session-owner');
          assert.equal(binding.sessionRid, 'session-1');
          assert.equal(binding.bindingGeneration, 5n);
        }
        events.push('command44');
      }
    }
  } as never);

  if (options.transport !== undefined) {
    for (const [peer, runtime] of [
      [options.transport.source, sourceRuntime],
      [options.transport.target, targetRuntime]
    ] as const) {
      peer.raw.setServiceIngress(async (record) => {
        const parts = record.parts.map((part) => Message.from(part));
        try {
          const handled = await deliverControl(runtime, 'mesh-a', {
            kind:
              record.requestSequence === undefined ? ReceiveKind.NodeSend : ReceiveKind.NodeRequest,
            domain: ReadyDomain.Infrastructure,
            sourceNodeRid: record.sourceRoutingId,
            sourceNodeGeneration: record.sourceNodeGeneration,
            parts,
            reply: (reply: Uint8Array | readonly Uint8Array[]) => {
              if (record.reply === undefined)
                throw new Error('Native request has no reply capability.');
              record.reply(Array.isArray(reply) ? reply : [reply as Uint8Array]);
              return SubmitResult.Ok;
            }
          } as never);
          return handled ? 'infrastructure' : undefined;
        } finally {
          for (const part of parts) part.close();
        }
      });
    }
  }
  const relocate = async (advertisedReceiveChunkLimitBytes?: number, settleSource = true) => {
    sourceSignal = new AbortController();
    if (options.canonicalRecovery === true && canonicalHandoffId === undefined) {
      const admission = sourceCanonicalRuntime.joinActorCanonical(
        canonicalSourceActor.ref,
        'target',
        canonicalTargetSpot.ref,
        canonicalTargetSpot.ref.generation,
        {
          packetName: '__zlink.actor.join_spot.request',
          contentType: 'application/json',
          payload: Buffer.from('canonical-request')
        },
        {
          targetNodeGeneration: 2n,
          authorityOwnerGeneration: 11n,
          ownerLeaseGeneration: 3n
        },
        { phase: 'admission', transferId: 'private-local-transfer' },
        5_000
      );
      const admissionResult = await admission.promise;
      assert.equal(admissionResult.terminalResult, RequestResult.Ok);
      assert.equal(admissionResult.kindData?.kind, 'actorJoinCompletion');
      canonicalHandoffId =
        admissionResult.kindData?.kind === 'actorJoinCompletion'
          ? admissionResult.kindData.canonicalHandoffId
          : undefined;
      assert.notEqual(canonicalHandoffId, undefined);
    }
    const activeRelocationId =
      options.canonicalRecovery === true
        ? `${canonicalHandoffId!.slice(0, 8)}-${canonicalHandoffId!.slice(8, 12)}` +
          `-${canonicalHandoffId!.slice(12, 16)}-${canonicalHandoffId!.slice(16, 20)}` +
          `-${canonicalHandoffId!.slice(20)}`
        : relocationId;
    // Leave time for the explicit Failed test's five-second pre-deadline assertion.
    sourceDeadlineAtMs = performance.now() + 8_000;
    const result = await sourceRuntime.relocateActorJoin({
      meshName: 'mesh-a',
      actor: sourceActor as never,
      state: sourceState as never,
      target: {
        routerChannelId: 'mesh-a',
        targetNodeRid: 'target' as never,
        spotId: 'entry-target' as never,
        spotKind: ZLinkSpotKind.Entry,
        targetSpotGeneration: 6n,
        targetNodeGeneration: 6n
      },
      relocationId: activeRelocationId,
      operationId: completionOperationId,
      completionRequested: true,
      ...(options.canonicalRecovery !== true
        ? {}
        : {
            canonicalRecovery: {
              handoffId: canonicalHandoffId!,
              requestContentType: 'application/json',
              request: Buffer.from('canonical-request'),
              reply: Buffer.alloc(0),
              actorNodeGeneration: 2n,
              expectedOwnerLeaseGeneration: 3n,
              targetNodeGeneration: 6n,
              targetSpotGeneration: 6n,
              targetAuthorityOwnerGeneration: 12n,
              targetSpotAuthorityOwnerGeneration: 1n
            }
          }),
      advertisedReceiveChunkLimitBytes,
      signal: sourceSignal.signal,
      deadlineAtMs: sourceDeadlineAtMs
    });
    if (settleSource) await result.sourceCleanup?.();
    // The public Join owner installs the target ref before the one-way source
    // cleanup terminal arrives. Source cleanup must retain its original ref.
    if (options.realSourceCapture) {
      sourceState.setNativeActorRef(result.actorRef);
      sourceState.setJoinedSpot('entry-target');
    } else {
      sourceState.nativeActorRef = result.actorRef;
      sourceState.spotId = 'entry-target';
    }
    return result;
  };
  // Work before this call runs under the real deadline; only the remaining wait is skipped.
  const passRestoreDeadline = (t: TestContext) => {
    assert.notEqual(sourceDeadlineAtMs, undefined);
    fixedRidHostClock(t).advance(Math.max(0, Math.ceil(sourceDeadlineAtMs! - performance.now())));
  };
  return {
    async waitForReadyAttempt(count: number) {
      const deadline = performance.now() + 1000;
      while (
        events.filter((value) => value === 'ready:submit').length < count &&
        performance.now() < deadline
      )
        await turn();
      assert(events.filter((value) => value === 'ready:submit').length >= count);
    },
    restoreSourceRoute() {
      sourceRouteGeneration++;
      sourceRouteReady = true;
      for (const observer of sourceRouteObservers) observer('target');
    },
    stopSource: () => sourceRuntime.dispose(),
    sourceState,
    sourceActivation,
    freshIngress,
    membershipFailures,
    prepareFailures,
    resumeObservations,
    originalRequests,
    sourceFifoIdle: async () => {
      await Promise.all(pendingCaptures);
      await Promise.all(fifoAdmissions);
    },
    events,
    controlKinds,
    prepareFingerprints,
    readyReplies,
    attemptedReplies,
    location,
    targetActorManager,
    targetRuntime,
    targetAuthorityGeneration: () =>
      targetCanonicalRuntime.actor(actorId)?.authorityOwnerGeneration,
    canonicalRecoveryIdentity: () => restoredCanonicalRecovery,
    targetAssemblyCount: () => targetRuntime[inspectRuntime]().targetAssemblies,
    canonicalAdmissionState: () =>
      canonicalHandoffId === undefined ? undefined : admissions.get(canonicalHandoffId)?.state,
    canonicalAdmissionActorNodeRid: () => {
      if (canonicalHandoffId === undefined) return undefined;
      return String(admissions.get(canonicalHandoffId)?.admission.actorRef.nodeRid);
    },
    relocate,
    releaseAccepted,
    releaseSourceLeave,
    sourceLeaveIdle: async () => {
      await sourceLeaveIdle;
      await sourceRuntime.drainActorJoinSources();
    },
    sourceCleanupRefs,
    sourceCommits,
    sourceHandoff,
    followed,
    async lateSourceRequest(withFollowContext = true) {
      const parts = [
        Message.from(
          encodeStreamHeader({
            kind: ZLinkStreamMessageKind.Request,
            flags: ZLinkStreamHeaderFlags.HasRequestSeq,
            codec: ZLinkStreamCodec.Json,
            requestSeq: 1n,
            name: 'late',
            metadata: new Map()
          })
        ),
        Message.from('{}')
      ];
      const context = createInitialActorMessageFollowContext(
        {
          actorRef: sourceActorRef as never,
          meshName: 'mesh-a',
          ownerId: sourceAuthority.ownerId,
          ownerLeaseGeneration: sourceAuthority.ownerLeaseGeneration,
          ownerNodeGeneration: 2n,
          authorityOwnerGeneration: sourceAuthority.authorityOwnerGeneration
        } as never,
        parts,
        true
      );
      const dispatch = new ZLinkSpotActorPacketDispatch({
        spot: {} as never,
        spotId: () => 'source-room',
        registry: {} as never,
        resolveActor: () => {
          assert.ok(events.includes('source:removed'));
          return undefined;
        },
        async onDisconnectActor() {}
      });
      try {
        const result = await dispatch.admitDelivery(
          undefined,
          {
            origin: 'remote',
            actorId,
            parts,
            returnResponse: true,
            fallbackActorRef: withFollowContext
              ? attachActorMessageFollowContext(sourceActorRef as never, context)
              : (sourceActorRef as never)
          },
          sourceHandoff
        );
        return 'terminal' in result ? await result.terminal : result.response;
      } finally {
        parts.forEach((part) => part.close());
      }
    },
    async lateMessage() {
      const packet = actorJoinHandoffPacket(3, 'late');
      const parts = [Message.from('header:late'), Message.from('late')];
      try {
        return await sourceHandoff.capture(
          'remote',
          actorId,
          parts,
          false,
          undefined,
          attachActorMessageFollowContext(sourceActorRef as never, packet.messageFollowContext)
        );
      } finally {
        parts.forEach((part) => part.close());
      }
    },
    joinTargetControl: () => Promise.all(targetDeliveries),
    sourceCutoverWindows: () => [sourceRuntime[inspectRuntime]().sourceCutoverWindow],
    sourceLeaveSpotIds,
    sourceProfileCount: () => sourceRuntime[inspectRuntime]().sourceActorJoinProfiles,
    completeSourceCleanup: () => sourceRuntime.completeActorJoinSourceCleanup(actorId),
    async targetIdle() {
      await waitUntil(() => targetRuntime[inspectRuntime]().targetStages === 0);
      await Promise.all(targetDeliveries);
      await targetMailbox.execute(() => undefined);
      assert.deepEqual(deliveryErrors, []);
    },
    async deliverPrepareAgain(
      leaseGeneration?: bigint,
      waitForReply = true,
      manifestConflict?: 'length' | 'checksum'
    ) {
      const original = Buffer.from(prepareFingerprints[0]!, 'base64');
      const prepare = readRelocationControl(original) as ServiceMaintenanceRelocationPrepare;
      const part = Message.from(
        manifestConflict
          ? encodeServiceRelocationControlRequest({
              ...prepare,
              ...(manifestConflict === 'length'
                ? { payloadTotalLength: prepare.payloadTotalLength + 1n }
                : { payloadChecksumCrc32c: (prepare.payloadChecksumCrc32c ^ 1) >>> 0 })
            })
          : leaseGeneration === undefined
            ? original
            : encodeServiceRelocationControlRequest({
                ...prepare,
                coordinator: { ...prepare.coordinator, leaseGeneration }
              })
      );
      const replies: Buffer[] = [];
      try {
        await deliverControl(targetRuntime, 'mesh-a', {
          kind: ReceiveKind.NodeRequest,
          sourceNodeRid: 'source',
          parts: [part],
          reply: (reply: Uint8Array | readonly Uint8Array[]) => {
            const frames = Array.isArray(reply) ? reply : [reply];
            replies.push(Buffer.from(frames[0]!));
            return SubmitResult.Ok;
          }
        } as never);
        if (waitForReply) await waitUntil(() => replies.length === 1);
        return replies;
      } finally {
        part.close();
      }
    },
    async deliverCutoverAgain() {
      const prepare = controlKinds;
      assert.equal(prepare[0], 'prepare');
      assert.ok(targetRuntime[inspectRuntime]().terminalTargets > 0);
      const wire = {
        kind: 'cutover',
        relocation: { high: 0n, low: 145n },
        targetAttemptGeneration: 1n,
        coordinator,
        senderRole: 'source',
        object: {
          kind: 'actor',
          actorId,
          objectGeneration: 5n,
          expectedAuthorityOwnerGeneration: 11n
        },
        boundaryRecordCount: 0n,
        boundaryChecksumCrc32c: 0
      } as const;
      await dispatchRelocationControl(targetRuntime, 'source', wire as never);
    },
    async deliverSourceLeaveAgain() {
      assert.ok(submittedSourceLeave, 'target must submit the original ActorLeft command');
      const part = Message.from(submittedSourceLeave);
      try {
        return await deliverControl(sourceRuntime, 'mesh-a', {
          kind: ReceiveKind.NodeSend,
          domain: ReadyDomain.Infrastructure,
          sourceNodeRid: 'target',
          sourceNodeGeneration: targetDescriptor.lifecycleGeneration,
          parts: [part]
        } as never);
      } finally {
        part.close();
      }
    },
    targetStageCount: () => targetRuntime[inspectRuntime]().targetStages,
    passRestoreDeadline,
    reachRestoreDeadline: (t: TestContext) => {
      passRestoreDeadline(t);
      sourceSignal.abort(new Error('Restore deadline reached.'));
    },
    clearDeliveryErrors: () => {
      deliveryErrors.length = 0;
    },
    async dispose() {
      try {
        releaseTargetPublication();
        sourceSignal.abort(new Error('ActorJoin harness disposed.'));
        taskShutdown.abort();
        releaseAccepted();
        releaseSourceLeave();
        admissions.delete(relocationId);
        if (canonicalHandoffId !== undefined) admissions.delete(canonicalHandoffId);
        await Promise.all([...targetDeliveries, ...sourceDeliveries]);
        await targetMailbox.close();
        await sourceSerial.close();
        sourceCanonicalRuntime.close();
        targetCanonicalRuntime.close();
        await sourceRuntime.dispose();
        await targetRuntime.dispose();
      } finally {
        membershipTurn?.closeAdmission();
        await sourceActivation?.serialExecutor.close();
        await membershipTurn?.whenIdle();
      }
    }
  };
}

function actorJoinLocationStore(
  initial: ZLinkAuthoritySnapshot,
  events: string[],
  options: Pick<ActorJoinHarnessOptions, 'missingInventory' | 'corruptInventoryDigest'> = {}
) {
  const inventory = new ZLinkAggregateInventoryStore(createEmptyInMemoryLocationStoreForTesting());
  let inventoryWrites = 0;
  let inventoryReads = 0;
  let aggregatePrepares = 0;
  let current = initial;
  let removed = false;
  let prepared: any;
  let commits = 0;
  let aborts = 0;
  let preserves = 0;
  let settlingSource = false;
  let phaseWrites = 0;
  const progress: (Record<string, unknown> | undefined)[] = [];
  function publishOwnerChange(
    payload: Uint8Array,
    relocation: ZLinkAuthoritySnapshot['relocation'],
    owner: { ownerId: string; leaseGeneration: bigint },
    descriptor: ZLinkAuthoritySnapshot['allocation']['descriptor'],
    descriptorLifecycleGeneration: bigint
  ) {
    commits += 1;
    events.push('cas');
    current = {
      ...current,
      storeVersion: { value: `target-v${commits + 1}` } as never,
      payload: Buffer.from(payload),
      relocation,
      authorityOwnerGeneration: current.authorityOwnerGeneration + 1n,
      ownerId: owner.ownerId,
      ownerLeaseGeneration: owner.leaseGeneration,
      allocation: { ...current.allocation, descriptor, descriptorLifecycleGeneration }
    };
    if (relocation !== undefined) recordProgress(relocation);
  }
  function recordProgress(relocation?: ZLinkAuthoritySnapshot['relocation']) {
    progress.push(
      encodeAuthorityAggregate(undefined, relocation)?.relocation as
        Record<string, unknown> | undefined
    );
  }
  const replyProvider = createEmptyInMemoryLocationStoreForTesting();
  const writerCondition = (writer: ZLinkLocationOwnerToken) => ({
    kind: 'value' as const,
    key: storeKey(`fixture-writer:${writer.ownerId}`),
    expected: Buffer.from(writer.leaseGeneration.toString())
  });
  const relocationReplies = new RelocationReplyStore(replyProvider, writerCondition);
  return {
    relocationReplies,
    get progress() {
      return [...progress];
    },
    get commits() {
      return commits;
    },
    get aborts() {
      return aborts;
    },
    get settlingSource() {
      return settlingSource;
    },
    async observeSourceSettlement<T>(operation: () => Promise<T>): Promise<T> {
      settlingSource = true;
      try {
        return await operation();
      } finally {
        settlingSource = false;
      }
    },
    get preserves() {
      return preserves;
    },
    get inventoryWrites() {
      return inventoryWrites;
    },
    get inventoryReads() {
      return inventoryReads;
    },
    get aggregatePrepares() {
      return aggregatePrepares;
    },
    async storeAggregateInventory(...args: Parameters<typeof inventory.store>) {
      inventoryWrites++;
      return options.missingInventory ? inventory.plan(args[0]).digest : inventory.store(...args);
    },
    readAggregateInventory(
      fence: Parameters<typeof inventory.read>[0],
      digest: string,
      signal?: AbortSignal
    ) {
      inventoryReads++;
      return inventory.read(fence, Buffer.from(digest, 'hex'), signal);
    },
    async readAuthority() {
      return removed ? { kind: 'missing' as const, storeNow: new Date() } : current;
    },
    async prepareAggregate(request: any) {
      aggregatePrepares++;
      prepared = request;
      if (request.participants[0]?.relocation !== undefined) {
        current = { ...current, relocation: request.participants[0].relocation };
        recordProgress(current.relocation);
      }
      return {
        kind: 'prepared',
        fence: {
          aggregateId: request.aggregateId,
          aggregateGeneration: request.aggregateGeneration
        }
      };
    },
    async commitAggregate(fence: ZLinkAggregateFence) {
      commits += 1;
      events.push('cas');
      const participant = prepared.participants[0];
      if (participant.expectedStoreVersion.value !== current.storeVersion.value) {
        return { kind: 'stale' };
      }
      const replies = (fence.capturedRequests ?? []).map((request) =>
        RelocationReplyStore.accepted(request, prepared.targetOwner)
      );
      if (replies.length > 0) {
        const writer = writerCondition(prepared.targetOwner);
        const saved = await replyProvider.write({
          conditions: replies.map(({ key }) => ({ kind: 'missing', key })),
          mutations: [{ kind: 'put', key: writer.key, bytes: writer.expected }, ...replies]
        });
        assert.equal(saved.kind, 'applied');
      }
      current = {
        ...current,
        storeVersion: { value: `target-v${commits + 1}` } as never,
        payload: Buffer.from(participant.authorityPayload),
        relocation:
          participant.relocation === undefined
            ? undefined
            : commitAuthorityRelocation(participant.relocation, fence.aggregateId.value),
        authorityOwnerGeneration: current.authorityOwnerGeneration + 1n,
        ownerId: prepared.targetOwner.ownerId,
        ownerLeaseGeneration: prepared.targetOwner.leaseGeneration,
        allocation: {
          ...current.allocation,
          descriptor: prepared.targetDescriptor,
          descriptorLifecycleGeneration: prepared.targetDescriptorLifecycleGeneration
        }
      };
      if (current.relocation !== undefined) {
        recordProgress(current.relocation);
      }
      return { kind: 'committed' };
    },
    async abortAggregate() {
      aborts += 1;
      return { kind: 'aborted' };
    },
    async compareExchangeAuthority(
      _key: unknown,
      expected: any,
      mutation: any,
      _signal?: AbortSignal,
      writer: 'source' | 'target' = 'source'
    ) {
      if (removed || expected.value !== current.storeVersion.value)
        return { kind: 'conflict', current: await this.readAuthority() };
      if (mutation.kind === 'newOwner') {
        const relocation = current.relocation;
        assert.ok(relocation);
        assert.equal(relocation.relocationId, mutation.relocationId);
        const target = relocation.target;
        assert.ok(target);
        assert.equal(target.attemptGeneration, mutation.targetAttemptGeneration);
        const owner = {
          ownerId: target.ownerId,
          leaseGeneration: target.ownerLeaseGeneration
        };
        const replies = mutation.acceptedReplies.map((request: any) =>
          RelocationReplyStore.accepted(request, owner)
        );
        if (replies.length > 0) {
          const writer = writerCondition(owner);
          const saved = await replyProvider.write({
            conditions: replies.map((reply: any) => ({ kind: 'missing' as const, key: reply.key })),
            mutations: [{ kind: 'put', key: writer.key, bytes: writer.expected }, ...replies]
          });
          assert.equal(saved.kind, 'applied');
        }
        publishOwnerChange(
          mutation.payload,
          commitAuthorityRelocation(relocation, mutation.relocationId),
          owner,
          {
            meshName: current.allocation.descriptor.meshName,
            rid: decodeRoutingId('', target.nodeRid)
          },
          target.nodeGeneration
        );
        return { ...current, kind: 'stored' };
      }
      if (mutation.kind === 'delete') {
        removed = true;
        return { kind: 'deleted', storeNow: new Date() };
      }
      if (options.corruptInventoryDigest && mutation.relocation?.phase === 'captured') {
        mutation = {
          ...mutation,
          relocation: { ...mutation.relocation, sourceInventorySha256: '00'.repeat(32) }
        };
      }
      if (mutation.kind === 'newOwner') {
        commits += 1;
        events.push('cas');
        const change = standaloneActorOwnerChange(
          _key as Parameters<typeof standaloneActorOwnerChange>[0],
          current,
          mutation
        );
        if (change === undefined) return { kind: 'conflict', current };
        current = {
          ...current,
          storeVersion: { value: 'target-v' + (commits + 1) } as never,
          payload: Buffer.from(mutation.payload),
          relocation: change.relocation,
          allocation: change.allocation,
          ownerId: change.owner.ownerId,
          ownerLeaseGeneration: change.owner.leaseGeneration,
          authorityOwnerGeneration: current.authorityOwnerGeneration + 1n
        };
        recordProgress(current.relocation);
        return { ...current, kind: 'stored' };
      }
      if (mutation.relocation !== undefined) recordProgress(mutation.relocation ?? undefined);
      const settlesOwner =
        mutation.relocation === undefined ||
        (writer === 'source' && settlingSource && mutation.relocation?.phase === 'aborted') ||
        (mutation.relocation === null &&
          (current.ownerId !== initial.ownerId ||
            current.ownerLeaseGeneration !== initial.ownerLeaseGeneration));
      if (mutation.generationTransition === 'preserve' && settlesOwner) preserves += 1;
      else if (mutation.relocation !== undefined) phaseWrites += 1;
      current = {
        ...current,
        storeVersion: { value: `normalized-v${commits + preserves + phaseWrites + 1}` } as never,
        payload: Buffer.from(mutation.payload),
        relocation:
          mutation.relocation === undefined
            ? current.relocation
            : (mutation.relocation ?? undefined)
      };
      return { ...current, kind: 'stored' };
    },
    /** Owners whose lease reads as live; every other owner reads as missing. */
    liveLeases: new Map<string, bigint>(),
    async readOwnerLease(ownerId: string) {
      const storeNow = new Date();
      const leaseGeneration = this.liveLeases.get(ownerId);
      return leaseGeneration === undefined
        ? { kind: 'missing', storeNow }
        : {
            kind: 'found',
            token: { ownerId, leaseGeneration },
            leaseExpiresAt: new Date(storeNow.getTime() + 60_000),
            storeNow
          };
    }
  };
}

function actorJoinHandoffPacket(index: number, label: string) {
  const parts = [Message.from(`header:${label}`), Message.from(label)];
  try {
    const messageFollowContext = createInitialActorMessageFollowContext(
      {
        actorRef: {
          actorId: 'actor-host-profile',
          objectGeneration: 5n,
          meshName: 'mesh-a',
          nodeRid: 'source'
        },
        ownerId: 'source-owner',
        ownerLeaseGeneration: 3n,
        ownerNodeGeneration: 2n,
        authorityOwnerGeneration: 11n
      } as never,
      parts,
      false
    );
    return {
      index,
      header: Buffer.from(parts[0]!.data()).toString('base64'),
      payload: Buffer.from(parts[1]!.data()).toString('base64'),
      returnResponse: false,
      messageFollowContext
    };
  } finally {
    parts.forEach((part) => part.close());
  }
}

async function dispatchRelocationControl(
  runtime: ZLinkHostServiceRelocationRuntime,
  sourceNodeRid: string,
  control: ServiceMaintenanceRelocationControl
): Promise<void> {
  const parts = encodeMaintenanceRelocationFrames(control).map((frame) => Message.from(frame));
  try {
    assert.equal(
      await deliverControl(runtime, 'mesh-a', {
        kind: ReceiveKind.NodeSend,
        sourceNodeRid,
        parts
      } as never),
      true
    );
  } finally {
    parts.forEach((part) => part.close());
  }
}

async function waitUntil(predicate: () => boolean): Promise<void> {
  for (let attempt = 0; attempt < 200; attempt += 1) {
    if (predicate()) return;
    await new Promise<void>((resolve) => setTimeout(resolve, 5));
  }
  assert.fail('condition did not become true');
}

test('a retired Session relocation cannot disconnect a successor Session route', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  const events: string[] = [];
  const context = (routingId: string) => ({
    routingId,
    actorSlotControls: {
      enqueueBound: async (slot: number) => {
        events.push(`bound:${routingId}:${slot}`);
      },
      enqueueUnbound: async (slot: number) => {
        events.push(`unbound:${routingId}:${slot}`);
      }
    },
    bindLocal() {},
    unbindLocal() {}
  });
  const firstContext = context('session-old');
  const successorContext = context('session-new');
  const actor = (bindingGeneration: bigint) => ({
    actorId: 'actor-successor',
    ref: { actorId: 'actor-successor', objectGeneration: 1n, bindingGeneration }
  });
  await registry.bind(firstContext, actor(1n), 'old-token', undefined, 'session-old');
  await registry.bind(successorContext, actor(2n), 'new-token', undefined, 'session-new');
  const transport = {
    send: async () => {
      throw new Error('unused');
    },
    disconnect: async (_actorId: string, options: { readonly bindingToken: string }) => {
      events.push(`disconnect:${options.bindingToken}`);
    }
  };
  const service = new ZLinkBoundSessionService(registry as never, undefined as never, {
    transport
  });

  await service.closeSessionBinding('actor-successor', {
    sessionRid: 'session-old',
    bindingGeneration: 1n
  });

  assert.equal((await registry.route('actor-successor'))?.bindingToken, 'new-token');
  assert.equal((await registry.route('actor-successor'))?.actorSlot, 1);
  assert.equal(events.includes('disconnect:new-token'), false);
  assert.equal(events.includes('unbound:session-new:1'), false);
});

test('an exact failed Session relocation closes its physical Session context', async () => {
  const registry = new ZLinkActorSessionBindingRegistry();
  let closed = 0;
  const context = {
    routingId: 'session-current',
    actorSlotControls: {
      enqueueBound: async () => {},
      enqueueUnbound: async () => {}
    },
    bindLocal() {},
    unbindLocal() {},
    close: async () => {
      closed += 1;
      await registry.cleanup(context);
    }
  };
  const actor = {
    actorId: 'actor-current',
    ref: { actorId: 'actor-current', objectGeneration: 1n, bindingGeneration: 2n }
  };
  await registry.bind(context, actor, 'current-token', undefined, 'session-current');
  const transport = {
    send: async () => {
      throw new Error('unused');
    },
    disconnect: async () => {}
  };
  const service = new ZLinkBoundSessionService(registry as never, undefined as never, {
    transport
  });

  await service.closeSessionBinding('actor-current', {
    sessionRid: 'session-current',
    bindingGeneration: 2n
  });

  assert.equal(closed, 1);
  assert.equal(await registry.route('actor-current'), undefined);
});

for (const phase of ['Prepare', 'cutover'] as const) {
  test(`native relocation retains its original terminal after ${phase} route replacement`, async (t) => {
    const { routeChangePeers } = require(
      process.cwd() + '/test/contract/helpers/route-change-peer'
    ) as {
      routeChangePeers(options: {
        sourceRid: string;
        targetRid: string;
        sourceGeneration: bigint;
        targetGeneration: bigint;
        runtimeRoot: string;
      }): Promise<NativeRouteChangePeers>;
    };
    const peers = await routeChangePeers({
      sourceRid: 'source',
      targetRid: 'target',
      sourceGeneration: 2n,
      targetGeneration: 6n,
      runtimeRoot: require('node:path').resolve(__dirname, '../../packages/framework/src/runtime')
    });
    let heldCutover = false;
    const harness = createActorJoinHostHarness({
      transport: peers,
      beforeControlSubmit: (kind) => {
        if (phase === 'cutover' && kind === 'cutover' && !heldCutover) {
          heldCutover = true;
          peers.hold();
        }
      }
    });
    harness.location.liveLeases.set('source-owner', 3n);
    try {
      await peers.until(
        () =>
          peers.source.raw.isPeerRouteReady('target') &&
          peers.target.raw.isPeerRouteReady('source'),
        'initial admission'
      );
      if (phase === 'Prepare') peers.hold();
      let outcome: Awaited<ReturnType<typeof harness.relocate>> | undefined;
      let failure: unknown;
      const relocation = harness.relocate().then(
        (value) => {
          outcome = value;
        },
        (error) => {
          failure = error;
        }
      );
      await peers.until(
        () => peers.held() && harness.prepareFingerprints.length > 0,
        `${phase} bytes retained on old pipe`
      );
      await peers.switchRoute(true);
      peers.release();
      if (phase === 'Prepare') {
        const ended = () => outcome !== undefined || failure !== undefined;
        await peers.until(
          () => ended() || harness.location.settlingSource,
          'original relocation settles or ends'
        );
        // Without a CUTOVER the source can only settle at its Restore deadline.
        if (!ended() && !harness.controlKinds.includes('cutover')) harness.passRestoreDeadline(t);
        await relocation;
      } else
        await peers.until(
          () => outcome !== undefined || failure !== undefined,
          'original relocation terminal'
        );
      assert.equal(harness.originalRequests.length, 1);
      assert.equal(harness.prepareFingerprints.length, 1);
      if (phase === 'cutover')
        assert.equal(failure, undefined, 'CUTOVER whole-batch route replacement must commit');
      if (failure === undefined) {
        assert.equal(String(outcome!.actorRef.nodeRid), 'target');
        assert.equal(harness.location.commits, 1);
        assert.equal(harness.targetActorManager.published, 1);
        assert.equal(harness.targetActorManager.aborted, 0);
      } else {
        assert.equal(phase, 'Prepare');
        assert(failure instanceof ZLinkBackendResultError);
        assert.equal(failure.operation, 'request');
        assert.equal(failure.result, RequestResult.NotConnected);
        assert.equal(harness.location.commits, 0);
        assert.equal(harness.targetActorManager.published, 0);
        assert.equal(harness.location.preserves, 1);
        assert(harness.events.includes('source:rolled-back'));
      }
      assert.equal(new Set(harness.prepareFingerprints).size, 1);
      const dataCount = harness.controlKinds.filter((kind) => kind === 'data').length;
      const cutoverCount = harness.controlKinds.filter((kind) => kind === 'cutover').length;
      if (phase === 'cutover') {
        assert(
          cutoverCount >= 2,
          'a changed ready route replays the legitimate CUTOVER whole batch'
        );
        assert.equal(dataCount, cutoverCount);
      }
      console.log(
        'NATIVE_PHASE_EVIDENCE',
        JSON.stringify({
          phase,
          terminal: failure === undefined ? 'target' : 'failure',
          failureName: failure instanceof Error ? failure.name : undefined,
          failureMessage: failure instanceof Error ? failure.message : undefined,
          prepareCount: harness.prepareFingerprints.length,
          dataCount,
          cutoverCount,
          pendingId: String(harness.originalRequests[0]!.id),
          deadlineMs: harness.originalRequests[0]!.deadlineMs
        })
      );
      await relocation;
    } finally {
      await harness.dispose();
      await peers.close();
    }
  });
}

test('cross-node deferred Join waits for the Session owner route before committing', async () => {
  let routeReady = false;
  let release!: () => void;
  let requested!: () => void;
  const route = new Promise<void>((resolve) => {
    release = resolve;
  });
  const reconcile = new Promise<void>((resolve) => {
    requested = resolve;
  });
  const harness = createActorJoinHostHarness({
    canonicalRecovery: true,
    sessionOwnerRouteReady: () => routeReady,
    waitSessionOwnerRoute: () => route,
    requestPeerReconcile: async () => {
      requested();
    }
  });
  try {
    const relocation = harness.relocate();
    await reconcile;
    assert.equal(harness.location.commits, 0);
    assert.equal(harness.events.includes('ready:submit'), false);
    routeReady = true;
    release();
    assert.equal(String((await relocation).actorRef.nodeRid), 'target');
    await harness.targetIdle();
    assert.equal(harness.location.commits, 1);
    assert.equal(harness.events.includes('command44'), true);
  } finally {
    release();
    await harness.dispose();
  }
});

test('Session owner route deadline failure replies explicitly and restores the source', async () => {
  const { OperationTimeoutError } =
    await import('../../packages/framework/src/runtime/foundation/operation-registry');
  const harness = createActorJoinHostHarness({
    canonicalRecovery: true,
    sessionOwnerRouteReady: () => false,
    waitSessionOwnerRoute: async () => {
      throw new OperationTimeoutError(1n);
    },
    requestPeerReconcile: async () => {}
  });
  try {
    await assert.rejects(
      harness.relocate(),
      (error: unknown) =>
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
    );
    await harness.targetIdle();
    assert.equal(harness.location.commits, 0);
    assert.equal(harness.events.includes('source:rolled-back'), true);
    assert.equal(harness.controlKinds.includes('cutover'), false);
  } finally {
    await harness.dispose();
  }
});

test('processed PREPARE holds real source FIFO until Store Preserve response confirms storage', async (t) => {
  const harness = createActorJoinHostHarness({
    realSourceCapture: true,
    readyResults: [SubmitResult.NotConnected]
  });
  harness.location.liveLeases.set('source-owner', 3n);
  let entered!: () => void, release!: () => void;
  const preserving = new Promise<void>((resolve) => {
    entered = resolve;
  });
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  const compare = harness.location.compareExchangeAuthority.bind(harness.location);
  harness.location.compareExchangeAuthority = async (key, expected, mutation) => {
    if (!harness.location.settlingSource) return compare(key, expected, mutation);
    assert.equal(mutation.generationTransition, 'preserve');
    entered();
    await held;
    const stored = await compare(key, expected, mutation);
    harness.events.push('store:preserve-stored');
    return stored;
  };
  const relocation = harness.relocate();
  void relocation.catch(() => undefined);
  try {
    await waitUntil(() => harness.location.settlingSource);
    harness.passRestoreDeadline(t); // Only the original operation's absolute deadline ends the hold.
    await preserving;
    assert.equal(harness.location.preserves, 0);
    assert.equal(harness.sourceState.isMoving, true);
    assert.equal(harness.resumeObservations.length, 0);
    assert.equal(harness.originalRequests.length, 1);
    assert.equal(harness.prepareFingerprints.length, 1);
    assert.equal(harness.events.filter((value) => value === 'restore:hidden').length, 1);
    assert.equal(harness.location.commits, 0);
    assert.equal(harness.targetActorManager.published, 0);
    assert.equal(
      harness.events.some((event) => event.startsWith('source:join:')),
      false
    );
    assert.equal(harness.targetStageCount(), 1);
    const replay = await harness.deliverPrepareAgain();
    assert.equal(decodeServiceRelocationControlResponse(replay[0]!).kind, 'ready');
    assert.deepEqual(await harness.deliverPrepareAgain(), replay);
    assert.equal(harness.events.filter((event) => event === 'restore:hidden').length, 1);
    release();
    await assert.rejects(
      relocation,
      (error) =>
        error instanceof ZLinkBackendResultError && error.result === RequestResult.NotConnected
    );
    // Relocation flow §9: pre-ready NotConnected happened before deadline expiry during Preserve.
    const completion = `source:join:failed:${ZLinkFrameworkErrorKind.Unavailable}`;
    assert.deepEqual(
      harness.events.filter((event) => event.startsWith('source:join:')),
      [completion]
    );
    assert(harness.events.indexOf('store:preserve-stored') < harness.events.indexOf(completion));
    assert(harness.events.indexOf(completion) < harness.events.indexOf('source:fifo-admit'));
    await harness.sourceFifoIdle();
    assert.equal(harness.location.preserves, 1);
    assert.equal(harness.sourceState.isMoving, false);
    assert.deepEqual(
      harness.resumeObservations.map((value) => value.label),
      ['B1', 'B2', 'D1']
    );
    assert(harness.resumeObservations.every((value) => value.preserves === 1 && !value.moving));
    assert(
      harness.events.indexOf('store:preserve-stored') < harness.events.indexOf('source:fifo-admit')
    );
  } finally {
    release();
    await harness.dispose();
  }
});

test('uncertain Preserve response retains real source FIFO until Store readback and a confirmed fence', async (t) => {
  const harness = createActorJoinHostHarness({
    realSourceCapture: true,
    readyResults: [SubmitResult.NotConnected]
  });
  harness.location.liveLeases.set('source-owner', 3n);
  const compare = harness.location.compareExchangeAuthority.bind(harness.location);
  const read = harness.location.readAuthority.bind(harness.location);
  let uncertain = true,
    readbacks = 0;
  harness.location.readAuthority = async () => {
    if (!uncertain) readbacks++;
    return read();
  };
  harness.location.compareExchangeAuthority = async (key, expected, mutation) => {
    if (!harness.location.settlingSource) return compare(key, expected, mutation);
    const result = await compare(key, expected, mutation);
    if (uncertain) {
      uncertain = false;
      assert.equal(harness.resumeObservations.length, 0);
      assert.equal(harness.sourceState.isMoving, true);
      throw new Error('Store applied Preserve but its response was lost');
    }
    assert(readbacks > 0);
    return result;
  };
  const relocation = harness.relocate();
  void relocation.catch(() => undefined);
  try {
    await harness.waitForReadyAttempt(1);
    harness.reachRestoreDeadline(t);
    await assert.rejects(
      relocation,
      (error) =>
        error instanceof ZLinkBackendResultError && error.result === RequestResult.NotConnected
    );
    await harness.sourceFifoIdle();
    assert(readbacks > 0);
    assert.equal(harness.location.preserves, 2);
    assert.deepEqual(
      harness.resumeObservations.map((value) => value.label),
      ['B1', 'B2', 'D1']
    );
    assert(harness.resumeObservations.every((value) => value.preserves === 2 && !value.moving));
    assert.equal(harness.prepareFingerprints.length, 1);
  } finally {
    await harness.dispose();
  }
});

for (const proof of [
  'authority-missing',
  'lease-missing',
  'lease-expired',
  'replaced-lease',
  'foreign'
] as const) {
  test(`started PREPARE failure with ${proof} source proof discards and never resumes`, async () => {
    const harness = createActorJoinHostHarness({
      readyResults: [SubmitResult.NotConnected],
      beforePrepareFailure: () => injectFailure()
    });
    harness.location.liveLeases.set('source-owner', 3n);
    const originalRead = harness.location.readAuthority.bind(harness.location);
    if (proof === 'replaced-lease') harness.location.liveLeases.set('source-owner', 4n);
    if (proof === 'lease-missing') harness.location.liveLeases.delete('source-owner');
    if (proof === 'lease-expired')
      harness.location.readOwnerLease = async () => ({
        kind: 'found',
        token: { ownerId: 'source-owner', leaseGeneration: 3n },
        leaseExpiresAt: new Date(42),
        storeNow: new Date(42)
      });
    function injectFailure() {
      if (proof === 'authority-missing')
        harness.location.readAuthority = async () =>
          ({ kind: 'missing', storeNow: new Date() }) as never;
      if (proof === 'foreign')
        harness.location.readAuthority = async () =>
          ({
            ...(await originalRead()),
            ownerId: 'foreign-owner',
            ownerLeaseGeneration: 9n
          }) as never;
    }
    const relocation = harness.relocate();
    void relocation.catch(() => undefined);
    try {
      await harness.waitForReadyAttempt(1);
      await assert.rejects(
        relocation,
        (error) => error instanceof Error && error.name === 'ServiceRelocationAuthorityError'
      );
      assert(harness.events.includes('source:discarded'));
      assert(!harness.events.includes('source:rolled-back'));
      assert.equal(harness.location.preserves, 0);
      assert.equal(harness.prepareFingerprints.length, 1);
    } finally {
      await harness.dispose();
    }
  });
}

for (const mode of ['explicit-failed', 'never-started', 'preserve', 'target'] as const) {
  for (const cleanupFails of [false, true]) {
    test(`source relocation metrics and original error/${mode}/cleanup=${cleanupFails}`, async (t) => {
      const collector = createRuntimeMetricCollector();
      const diagnostics = mode === 'target' ? observeRelocationErrors(t) : undefined;
      const original = new Error('synchronous creation refusal');
      const cleanup = new Error('source cleanup failed');
      const windowCleanup: unknown[] = [];
      let endFollow!: () => void;
      const followEnded = new Promise<void>((resolve) => {
        endFollow = resolve;
      });
      let followArmed!: () => void;
      const followWindow = new Promise<void>((resolve) => {
        followArmed = resolve;
      });
      const harness = createActorJoinHostHarness({
        metrics: new ZLinkRuntimeMetrics(collector.provider as never),
        ...(mode === 'explicit-failed' ? { explicitFailureCode: code.relocationDataLost } : {}),
        ...(mode === 'never-started' ? { submitFailure: original } : {}),
        ...(mode === 'preserve'
          ? {
              realSourceCapture: true,
              ...(cleanupFails
                ? { dropCutover: true }
                : { readyResults: [SubmitResult.NotConnected] })
            }
          : {}),
        ...(cleanupFails
          ? mode === 'target'
            ? {
                commitSource: async () => {
                  throw cleanup;
                }
              }
            : mode === 'preserve'
              ? {
                  beforeSourceSettlementRead: async () => {
                    followArmed();
                    await followEnded;
                  },
                  sourceQuiescenceChanged: (safe: boolean) => {
                    if (!safe) return;
                    harness.events.push('source:window-cleanup');
                    windowCleanup.push({
                      preserves: harness.location.preserves,
                      departed: harness.sourceActivation!.hasDepartedActor('actor-host-profile'),
                      ingress: harness.freshIngress(),
                      moving: harness.sourceState.isMoving,
                      fifoAdmitted: harness.events.includes('source:fifo-admit'),
                      outcome: collector.records.find(
                        (record) => record.name === 'zlink.relocation.completed'
                      )?.attributes?.outcome
                    });
                    throw cleanup;
                  }
                }
              : { rollbackFailure: cleanup }
          : {})
      });
      harness.location.liveLeases.set('source-owner', 3n);
      const resumeAtMetric: Array<{
        preserves: number;
        moving: boolean;
        fifoAdmitted: boolean;
      }> = [];
      const recordMetric = collector.records.push.bind(collector.records);
      assert.equal(Object.getOwnPropertyDescriptor(collector.records, 'push'), undefined);
      t.after(() => {
        Reflect.deleteProperty(collector.records, 'push');
      });
      collector.records.push = (...records: Parameters<typeof recordMetric>) => {
        for (const record of records) {
          if (record.name === 'zlink.relocation.route_convergence') endFollow();
          if (mode === 'preserve' && record.name === 'zlink.relocation.completed') {
            resumeAtMetric.push({
              preserves: harness.location.preserves,
              moving: harness.sourceState.isMoving,
              fifoAdmitted: harness.events.includes('source:fifo-admit')
            });
            harness.events.push('metric:source-terminal');
          }
        }
        return recordMetric(...records);
      };
      const waitsForFollow = mode === 'preserve' && cleanupFails;
      if (waitsForFollow) t.mock.timers.enable({ apis: ['setTimeout'] });
      try {
        const relocation = harness.relocate();
        void relocation.catch(() => undefined);
        if (mode === 'preserve') {
          await harness.waitForReadyAttempt(1);
          if (waitsForFollow) await followWindow;
          harness.reachRestoreDeadline(t);
          if (waitsForFollow) {
            t.mock.timers.tick(zlinkRuntimeDefaultLocationOptions.messageFollowDurationMs);
            // After the follow window closes, let a competing Preserve retry on the real clock.
            t.mock.timers.reset();
          }
        }
        if (diagnostics !== undefined) {
          const result = await relocation;
          assert.equal(String(result.actorRef.nodeRid), 'target');
          await harness.sourceLeaveIdle();
          await diagnostics.idle();
          if (cleanupFails) diagnostics.assertCleanupFailure([cleanup]);
          else assert.equal(diagnostics.records.length, 0);
        } else
          await assert.rejects(relocation, (error) => {
            if (mode === 'never-started') assert.equal(error, original);
            if (mode === 'explicit-failed') {
              assert(error instanceof ZLinkFrameworkException);
              assert.equal(error.kind, ZLinkFrameworkErrorKind.DataLost);
            }
            if (mode === 'preserve')
              assert.equal(error, cleanupFails ? cleanup : harness.prepareFailures[0]);
            return true;
          });
        if (mode === 'preserve') {
          await harness.sourceFifoIdle();
          assert.equal(harness.sourceActivation!.hasDepartedActor('actor-host-profile'), false);
          assert.equal(harness.freshIngress(), 'local');
          assert.equal(harness.prepareFailures.length, cleanupFails ? 0 : 1);
          assert(
            harness.events.indexOf('source:membership-restored') <
              harness.events.indexOf('source:fifo-admit')
          );
          if (cleanupFails) {
            assert(
              harness.events.indexOf('metric:source-terminal') <
                harness.events.indexOf('source:window-cleanup')
            );
            assert.equal(
              collector.records.filter(
                (record) => record.name === 'zlink.relocation.route_convergence'
              ).length,
              1
            );
          }
          assert.deepEqual(
            windowCleanup,
            cleanupFails
              ? [
                  {
                    preserves: 1,
                    departed: false,
                    ingress: 'local',
                    moving: false,
                    fifoAdmitted: true,
                    outcome: 'aborted'
                  }
                ]
              : []
          );
          assert.deepEqual(resumeAtMetric, [{ preserves: 1, moving: false, fifoAdmitted: true }]);
          assert.deepEqual(
            harness.resumeObservations.map((value) => value.label),
            ['B1', 'B2', 'D1']
          );
          assert(
            harness.resumeObservations.every((value) => value.preserves === 1 && !value.moving)
          );
          assert(
            harness.events.indexOf('source:fifo-admit') <
              harness.events.indexOf('metric:source-terminal')
          );
          for (const name of [
            'zlink.relocation.started',
            'zlink.relocation.bytes',
            'zlink.relocation.duration'
          ])
            assert.equal(collector.records.filter((record) => record.name === name).length, 1);
        }
        const completed = collector.records.filter(
          (record) => record.name === 'zlink.relocation.completed'
        );
        assert.equal(completed.length, 1);
        assert.equal(
          completed[0]!.attributes!.outcome,
          mode === 'target' ? 'completed' : mode === 'preserve' ? 'aborted' : 'failed'
        );
        assert.equal(harness.location.preserves, mode === 'preserve' || mode === 'target' ? 1 : 0);
      } finally {
        await harness.dispose();
      }
    });
  }
}

test('source Preserve keeps membership rejection failed and preserves original request error', async (t) => {
  const collector = createRuntimeMetricCollector();
  t.mock.method(console, 'error', () => {});
  const harness = createActorJoinHostHarness({
    realSourceCapture: true,
    readyResults: [SubmitResult.NotConnected],
    rollbackFailure: new Error('close lifecycle admission'),
    metrics: new ZLinkRuntimeMetrics(collector.provider as never)
  });
  harness.location.liveLeases.set('source-owner', 3n);
  const relocation = harness.relocate();
  void relocation.catch(() => undefined);
  try {
    await harness.waitForReadyAttempt(1);
    harness.reachRestoreDeadline(t);
    await assert.rejects(relocation, (error) => error === harness.prepareFailures[0]);
    await harness.sourceFifoIdle();
    assert.equal(harness.location.preserves, 1);
    assert.equal(harness.membershipFailures.length, 1);
    const [membershipFailure] = harness.membershipFailures;
    assert.ok(membershipFailure instanceof ZLinkFrameworkException);
    assert.equal(membershipFailure.kind, ZLinkFrameworkErrorKind.NotFound);
    assert.equal(membershipFailure.message, 'SPOT is closing.');
    assert.equal(harness.sourceActivation!.hasDepartedActor('actor-host-profile'), true);
    assert.equal(harness.freshIngress(), 'stale');
    assert.equal(harness.sourceState.isMoving, false);
    assert.deepEqual(
      harness.resumeObservations.map((value) => value.label),
      ['B1', 'B2', 'D1']
    );
    const completed = collector.records.filter(
      (record) => record.name === 'zlink.relocation.completed'
    );
    assert.equal(completed.length, 1);
    assert.equal(completed[0]!.attributes!.outcome, 'failed');
    for (const name of [
      'zlink.relocation.started',
      'zlink.relocation.bytes',
      'zlink.relocation.duration'
    ])
      assert.equal(collector.records.filter((record) => record.name === name).length, 1);
  } finally {
    await harness.dispose();
  }
});

for (const terminal of ['Store validation error', 'source disposal'] as const) {
  test(`uncertain PREPARE settlement ${terminal} never reopens real source FIFO`, async () => {
    const harness = createActorJoinHostHarness({
      realSourceCapture: true,
      readyResults: [SubmitResult.NotConnected],
      beforePrepareFailure: () => {
        if (terminal === 'Store validation error')
          harness.location.readAuthority = async () => {
            throw failure;
          };
        else void harness.stopSource();
      }
    });
    harness.location.liveLeases.set('source-owner', 3n);
    const failure = new TypeError('invalid Store authority read');
    const relocation = harness.relocate();
    void relocation.catch(() => undefined);
    try {
      await harness.waitForReadyAttempt(1);
      await assert.rejects(relocation, (error) =>
        terminal === 'Store validation error'
          ? error === failure
          : error instanceof Error &&
            error.name === 'AbortError' &&
            error.message === 'Relocation runtime stopped.'
      );
      assert.equal(harness.sourceState.isMoving, true);
      assert.equal(harness.resumeObservations.length, 0);
      assert(!harness.events.includes('source:fifo-admit'));
      assert.equal(harness.location.preserves, 0);
      assert.equal(harness.prepareFingerprints.length, 1);
    } finally {
      await harness.dispose();
    }
  });
}

function observeRelocationWarnings(observe: (marker: string) => void): () => void {
  const prototype = ZLinkMessageFlowDelivery.prototype;
  const submit = prototype.submit;
  prototype.submit = function (lease, record) {
    if ('marker' in record && record.level === 'warn' && record.category === 'relocation') {
      observe(record.marker);
      return;
    }
    submit.call(this, lease, record);
  };
  return () => {
    prototype.submit = submit;
  };
}

function observeRelocationErrors(t: TestContext) {
  const marker = '[zlink.runtime.relocation.source_cleanup_failed]';
  const producer = t.mock.method(diagnosticLog, 'logDiagnostic');
  const records: ZLinkDiagnosticRecord[] = [];
  const { port1: send, port2: receive } = new MessageChannel();
  let acknowledge: (() => void) | undefined;
  receive.on('message', (record: ZLinkDiagnosticRecord | null) => {
    if (record !== null) {
      records.push(record);
      return;
    }
    const completed = acknowledge;
    acknowledge = undefined;
    completed?.();
  });
  t.after(() => {
    send.close();
    receive.close();
  });
  const prototype = ZLinkMessageFlowDelivery.prototype;
  const submit = prototype.submit;
  const observe: typeof submit = function (this: ZLinkMessageFlowDelivery, lease, record) {
    if (
      'marker' in record &&
      record.level === 'error' &&
      record.category === 'relocation' &&
      record.marker !== '[zlink.runtime.relocation]'
    ) {
      send.postMessage(record);
      return;
    }
    submit.call(this, lease, record);
  };
  t.mock.method(prototype, 'submit', observe);

  return {
    idle() {
      // The fence follows all records already posted to the test sink.
      return new Promise<void>((resolve) => {
        acknowledge = resolve;
        send.postMessage(null);
      });
    },
    records,
    assertCleanupFailure(failures: readonly Error[]) {
      assert.equal(records.length, 1);
      const record = records[0]!;
      assert.equal(record.marker, marker);
      const calls = producer.mock.calls.filter(
        ({ arguments: [, , , submittedMarker] }) => submittedMarker === marker
      );
      assert.equal(calls.length, 1);
      const error = calls[0]!.arguments[4]?.error;
      const firstFailure = failures[0]!;
      if (failures.length === 1) {
        assert.strictEqual(error, firstFailure);
        assert.deepEqual(record.error, {
          errorType: firstFailure.name,
          errorMessage: firstFailure.message
        });
      } else {
        assert.ok(error instanceof AggregateError);
        assert.equal(error.errors.length, failures.length);
        failures.forEach((failure, index) => assert.strictEqual(error.errors[index], failure));
        assert.deepEqual(record.error, {
          errorType: 'AggregateError',
          errorMessage: 'Actor source retirement failed.',
          errorCauseType: firstFailure.name,
          errorCauseMessage: firstFailure.message
        });
        assert.equal(record.detail?.failureCount, failures.length);
      }
    }
  };
}

function deliverControl(
  runtime: ZLinkHostServiceRelocationRuntime,
  meshName: string,
  record: Parameters<ZLinkHostServiceRelocationRuntime['tryHandleControl']>[1]
) {
  const parts = record.parts.map((part) => part.data());
  const { value: wire } = decodeServiceWireFields(parts);
  const command = serviceRecordCommand(wire);
  assert.ok(command !== undefined);
  return runtime.tryHandleControl(meshName, {
    ...record,
    serviceIngress: {
      command,
      sourceRoutingId: record.sourceNodeRid ?? '',
      sourceNodeGeneration: record.sourceNodeGeneration,
      wire,
      parts
    }
  });
}
