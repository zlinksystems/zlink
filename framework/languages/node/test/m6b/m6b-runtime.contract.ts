import { ServiceWireFrameworkErrorCode as code } from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import { admittedRouteMesh } from '../helpers/admitted-route-mesh';
import { ZLinkStreamBindingRuntime } from '../../packages/framework/src/runtime/streams';
import { goldenPath } from '../../scripts/wire-paths';
import { ZLinkHostServiceRelocationRuntime } from '../../packages/framework/src/runtime/host/service-relocation-host-runtime';
import { inspectRuntime } from '../../packages/framework/src/runtime/internal-observation';
import {
  prepareZLinkRequestReply,
  mapZLinkRequestReply,
  identityRequestReply,
  type ZLinkRequestResult
} from '../../packages/framework/src/runtime/messaging/request-result';
import {
  decodeRouteMeshIngress,
  serviceRecordCommand
} from '../../packages/framework/src/runtime/foundation/route-mesh-service-wire';
import {
  decodeServiceWireEnvelope,
  decodeServiceWireFields,
  encodeServiceRecord,
  parseServiceWireMessage,
  ServiceWireParseError,
  ServiceWireValidationError,
  type ServiceWireValue
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import './m6b-execution-policy.contract';
import './m6b-serial-execution-conformance.contract';
import './m6b-user-spot-terminal-replay.contract';
import './m6b-session-owner-identity.contract';
import './m6b-duplicate-bind.contract';

import {
  Message,
  RequestResult,
  SubmitError,
  SubmitResult,
  type StreamSocket
} from '@zlink-systems/zlink';
import { DefaultZLinkActorContext } from '../../packages/framework/src/runtime/actors/actor-context';
import { ServiceWireCommand } from '../../../../runtime/wire/generated/node/service_wire_constants';
import {
  OperationCancelledError,
  OperationRegistry,
  OperationTimeoutError,
  type OperationClock,
  type OperationHandle,
  type OperationObserver
} from '../../packages/framework/src/runtime/foundation/operation-registry';
import {
  ReadyDomain,
  ReceiveKind,
  type ReceiveRecord
} from '../../packages/framework/src/runtime/foundation/service-runtime-contracts';
import { ZLinkNodeRawMeshBackend } from '../../packages/framework/src/runtime/backend/node/node-raw-mesh-backend';
import { registerServiceSessionBindingIngressPort } from '../../packages/framework/src/runtime/foundation/service-session-binding-ingress-port';
import {
  decodeStreamWireFrame,
  decodeStreamWireHeader,
  encodeStreamWireFrame,
  encodeStreamWireHeader
} from '@zlink-systems/stream-wire';
import { ZLinkNodeRawBindingPort } from '../../packages/framework/src/runtime/backend/node/node-raw-binding-port';
import type {
  RawServiceMeshRuntime,
  RawServiceIngressHandler,
  RawServiceIngressRecord
} from '../../packages/framework/src/runtime/foundation/raw-service-mesh-runtime';
import { ApplicationIngressRecordOwner } from '../../packages/framework/src/runtime/application-jobs/application-ingress-record-owner';
import type {
  ApplicationJobPermitPort,
  ApplicationJobQueuePort
} from '../../packages/framework/src/runtime/application-jobs/contracts';
import {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} from '../../packages/framework/src/runtime/host/application-job-queue';
import {
  ServiceStatefulRuntime,
  type ServiceAsyncInstanceActivationAuthority,
  type ServiceInstanceActivationAuthority,
  type ServiceSessionOwnerToken
} from '../../packages/framework/src/internal';
import {
  ServiceStaleGenerationError,
  ServiceStatefulRegistry,
  ServiceTerminalOperationRegistry,
  type ServiceActorRef
} from '../../packages/framework/src/runtime/foundation/service-stateful-registry';
import {
  M6bServiceWireCommand,
  decodeStatefulHeader as projectStatefulHeader,
  decodeStatefulReply as decodeWireReply,
  encodeActorCreateHeader,
  encodeActorHeader,
  encodeBoundSessionBindHeader,
  encodeBoundSessionReplacedHeader,
  encodeInstanceSpotActivationHeader,
  encodeInstanceSpotHeader,
  encodeMessageFollowHeader,
  encodeSpotHeader,
  encodeStatefulReply,
  encodeUserSpotCloseHeader,
  encodeUserSpotCreateHeader,
  type ServiceInstanceRouteFence
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  encodeApplicationPayload as encodeInternalApplicationPayload,
  type ServiceApplicationPayload
} from '../../packages/framework/src/runtime/foundation/service-wire-m6a-codec';
import { ServiceWireFrameworkErrorCode } from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import type { ZLinkDispatchErrorReporter } from '../../packages/framework/src/runtime/channels/dispatch-error-reporter';
import { crc32c } from '../../packages/framework/src/runtime/foundation/service-relocation-runtime';
import {
  decodeServiceReadySpotAuthority,
  encodeServiceInstanceAuthorityPayload
} from '../../packages/framework/src/runtime/foundation/service-authority-payload-codec';
import {
  decodeInstanceActivationRecoveryEnvelope,
  encodeInstanceActivationRecoveryEnvelope
} from '../../packages/framework/src/runtime/foundation/service-instance-activation-recovery-codec';
import {
  createServiceMetadata,
  type ServiceMetadataWire
} from '../../packages/framework/src/runtime/foundation/service-metadata-codec';
import { ZLinkStatefulAuthorityRouteRuntime } from '../../packages/framework/src/runtime/host/stateful-authority-route-runtime';
import { ZLinkInstanceActivationAuthority } from '../../packages/framework/src/runtime/host/instance-activation-authority';
import { ZLinkInMemoryAuthorityStore } from '../../packages/framework/src/runtime/locations/in-memory-authority-store';
import { encodeAuthorityKey } from '../../packages/framework/src/runtime/locations/authority-key-codec';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthoritySnapshot
} from '../../packages/framework/src/contracts/Locations/Authority';
import type { ZLinkAuthorityStore } from '../../packages/framework/src/runtime/locations/internal-store-contracts';
import { ZLinkAuthorityScanCursor } from '../../packages/framework/src/contracts/Locations/Authority';
import type { ZLinkBackendMeshNode } from '../../packages/framework/src/runtime/backend/contracts';
import type { ZLinkBackendMessageLike } from '../../packages/framework/src/runtime/backend/runtime-values';
import type {
  ZLinkBlobReference,
  ZLinkRelocationStore
} from '../../packages/framework/src/contracts/Locations/RelocationStore';

import {
  DefaultZLinkSpotManager,
  DefaultZLinkSpotOutbound,
  ZLinkSpotSerialTurnExecutor
} from '../../packages/framework/src/runtime/spots';
import {
  hasObjectClientCapability,
  ZLinkHostSpotAddressTransport
} from '../../packages/framework/src/runtime/host/spot-address-transport';
import {
  decodeChannelEnvelope,
  encodeChannelEnvelopeParts,
  encodeChannelReplyParts,
  ZLinkChannelMessageKind
} from '../../packages/framework/src/runtime/channels/channel-envelope';
import { ZLinkRuntimeRouteTransport } from '../../packages/framework/src/runtime/channels/channel-transports';
import type {
  ZLinkInstanceSpot,
  ZLinkInstanceSpotContext,
  ZLinkSpotContext,
  ZLinkSpotPacketHandler
} from '../../packages/framework/src/contracts';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkMessageMetadataEmpty,
  ZLinkSpotKind
} from '../../packages/framework/src/contracts';
import {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind,
  internalFrameworkErrorKind,
  wireReplyFailureException
} from '../../packages/framework/src/runtime/framework-errors-internal';
import { ZLinkSubmitStatus } from '../../packages/framework/src/runtime/messaging/submission-result';
import {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} from '../../packages/framework/src/runtime/execution';
import { meshActorSessionNodeAdapter } from '../../packages/framework/src/runtime/backend/mesh-actor-session-node-adapter';
import { ZLinkNativeFallbackBoundSession } from '../../packages/framework/src/runtime/streams/native-fallback-bound-session';

type TestIngressRecord = Omit<RawServiceIngressRecord, 'wire'>;
const fixturePayloads = new WeakMap<Uint8Array, ServiceApplicationPayload>();
const emptyFixturePayload = {
  packetName: 'fixture',
  contentType: 'application/json',
  payload: Buffer.from('{}')
};

function encodeApplicationPayload(value: ServiceApplicationPayload): Buffer {
  const frame = encodeInternalApplicationPayload(value);
  fixturePayloads.set(frame, value);
  return frame;
}

function statefulFixtureParts(parts: readonly Buffer[], headOnly = false): readonly Buffer[] {
  const head = parts[0]!;
  const value = parseServiceWireMessage('ServiceRecord', head);
  const command = value.command as keyof typeof ServiceWireCommand;
  const body = value[command] as ServiceWireValue;
  if (
    command !== 'spotSend' &&
    command !== 'spotRequest' &&
    command !== 'actorSend' &&
    command !== 'actorRequest' &&
    command !== 'instanceSpot' &&
    command !== 'logicalMulticast' &&
    command !== 'boundSessionSend'
  )
    return parts;
  if (body.payloadDescriptor !== undefined) return headOnly ? [head, Buffer.alloc(0)] : parts;
  const fixture = parts.at(-1);
  const payload = fixture === undefined ? undefined : fixturePayloads.get(fixture);
  const { packetName, contentType, payload: bytes } = payload ?? emptyFixturePayload;
  const frame = encodeServiceRecord(command, {
    ...body,
    payloadDescriptor: { packetName, contentType }
  });
  if (payload === undefined && !headOnly) return [frame, ...parts.slice(1)];
  return [frame, Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)];
}

function invokeStatefulIngress<R extends TestIngressRecord, T>(
  handler: (record: R & Pick<RawServiceIngressRecord, 'wire'>) => T,
  record: R
): T {
  const parts = statefulFixtureParts(record.parts);
  const decoded = decodeRouteMeshIngress(parts, record.requestSequence !== undefined);
  assert.equal(decoded.command, record.command);
  return handler({ ...record, ...decoded, parts });
}

function decodeStatefulHeader(header: Buffer): ReturnType<typeof projectStatefulHeader> {
  return projectStatefulHeader(decodeServiceWireFields(statefulFixtureParts([header], true)).value);
}

function decodeStatefulReply(
  head: Uint8Array,
  correlation: bigint,
  operation: Parameters<typeof decodeWireReply>[2],
  hasPayload = false
): ReturnType<typeof decodeWireReply> {
  return decodeWireReply(
    hasPayload ? [head, Buffer.alloc(0)] : [head],
    correlation,
    operation,
    operation === 'actorCreate' ? 'target' : undefined
  );
}

function encodeBoundSessionCloseFixture(value: {
  correlation: bigint;
  actor: { actorId: string; objectGeneration: bigint };
  session: {
    sessionOwnerNodeRid: Uint8Array;
    sessionOwnerNodeGeneration: bigint;
    sessionOwnerId: string;
    sessionOwnerLeaseGeneration: bigint;
    sessionRid: Uint8Array;
    retiredBindingGeneration: bigint;
  };
}): Buffer {
  return encodeServiceRecord('boundSessionClose', {
    correlation: value.correlation,
    actorId: value.actor.actorId,
    actorObjectGeneration: value.actor.objectGeneration,
    session: value.session
  });
}

const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);

// Production raw ingress records carry the host Application Job Queue owner
// that the raw MeshNode pump reserves per received frame (see
// raw-service-mesh-runtime attaching `applicationJobOwner`). These unit tests
// drive the stateful ingress handler directly, so they mint an equivalent
// owner over inert queue/permit ports and attach it at the capture point.
function testIngressJobOwner(): ApplicationIngressRecordOwner {
  let detached = false;
  let released = false;
  const permit: ApplicationJobPermitPort = {
    origin: 'remote',
    get isReleased() {
      return released;
    },
    markApplicationQueued() {},
    get detachedForHandlerTurn() {
      return detached;
    },
    detachForHandlerTurn() {
      detached = true;
    },
    releaseBeforeHandler() {
      released = true;
    },
    releaseAfterInternalProcessing() {
      released = true;
    }
  };
  const queue: ApplicationJobQueuePort = {
    createReceiveRotation: () => {
      throw new Error('This ingress-only fixture has no receive rotation.');
    },
    acquire: async () => permit,
    acquireOrResume: () => permit
  };
  return ApplicationIngressRecordOwner.create(queue, permit, { close() {} });
}

/**
 * Session-Actor binding §4: a test host whose MeshNode descriptor publishes an
 * owner token that differs from its RID and lifecycle generation.
 */
function testSessionOwnerToken(nodeRid: string, nodeGeneration: bigint): ServiceSessionOwnerToken {
  return { ownerId: `owner-of-${nodeRid}`, leaseGeneration: nodeGeneration + 100n };
}

function testSessionOwnerDescriptors(nodeRid: string, nodeGeneration: bigint) {
  return {
    local: () => testSessionOwnerToken(nodeRid, nodeGeneration),
    peer: async (peerRid: string, peerGeneration: bigint) =>
      testSessionOwnerToken(peerRid, peerGeneration)
  };
}

/** The Actor owner admits command 38 after its asynchronous descriptor lookup. */
async function settleUntil(condition: () => boolean): Promise<void> {
  for (let turn = 0; turn < 100 && !condition(); turn += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function withTestSessionOwners(runtime: ServiceStatefulRuntime): ServiceStatefulRuntime {
  runtime.setSessionOwnerDescriptors(
    testSessionOwnerDescriptors(runtime.nodeRid, runtime.nodeGeneration)
  );
  return runtime;
}

function withIngressOwner<T>(record: T, sourceNodeGeneration?: bigint): T {
  return { sourceNodeGeneration, ...record, applicationJobOwner: testIngressJobOwner() } as T;
}

function hostApplicationJobQueue(): ApplicationJobQueue {
  return new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 2_048n }, () => 1n)
  );
}

test('Spot context Close returns completion results in both context contracts', async () => {
  const userClose: ZLinkSpotContext['close'] = async () => true;
  const instanceClose: ZLinkInstanceSpotContext['close'] = async () => false;
  assert.equal(await userClose(), true);
  assert.equal(await instanceClose(), false);
});

test('M6B command constants match the generated service wire schema', async () => {
  for (const name of Object.keys(M6bServiceWireCommand) as Array<
    keyof typeof M6bServiceWireCommand
  >) {
    assert.equal(M6bServiceWireCommand[name], ServiceWireCommand[name]);
  }
});

test('stale native bound-session binding falls through to the routed session target', async () => {
  const adapter = meshActorSessionNodeAdapter({
    sendActorBoundSession: async () => SubmitResult.NotFound
  } as unknown as ZLinkBackendMeshNode);

  assert.deepEqual(
    await adapter.sendActorBoundSession(
      { actorId: 'actor-a', nodeRid: 'node-a', generation: 7n },
      3n,
      [],
      0
    ),
    { status: ZLinkSubmitStatus.TargetNotFound }
  );
});

test('remote Spot fallback rejects unavailable unreliable bound-session delivery', async () => {
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: {
      createJsonFrameMessage: () => assert.fail('Unreliable send entered reliable frame creation')
    } as never,
    routedTransport: {} as never,
    targetProvider: () => ({
      actorRef: undefined,
      remoteTarget: { routerChannelId: 'mesh', targetNodeRid: 'node-b', spotId: 'entry' }
    }),
    nativeActorNodeProvider: () => undefined,
    remoteActorPacketTargetProvider: () => undefined,
    actorId: 'actor-remote',
    reportError: () => undefined
  });
  class SessionNotice {}
  await assert.rejects(
    () => session.send(new SessionNotice()).unreliable(3).submit(),
    (error) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InvalidOperation
  );
});

test('unbound native fallback does not attempt a native bound-session send', async () => {
  let nativeSubmits = 0;
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: {
      async submitLocalBoundSession() {
        return { status: ZLinkSubmitStatus.TargetNotFound };
      },
      async sendNativeBoundSession() {
        nativeSubmits += 1;
        return { status: ZLinkSubmitStatus.Submitted };
      },
      async sendBoundSession() {
        return { status: ZLinkSubmitStatus.TargetNotFound };
      }
    } as never,
    routedTransport: {} as never,
    targetProvider: () => ({
      actorRef: {
        actorId: 'actor-unbound',
        objectGeneration: 2n,
        meshName: 'mesh',
        nodeRid: 'node-a',
        bindingGeneration: 0n
      },
      remoteTarget: undefined
    }),
    nativeActorNodeProvider: () => ({}) as never,
    localActorProvider: () => true,
    remoteActorPacketTargetProvider: () => undefined,
    actorId: 'actor-unbound',
    reportError: () => undefined
  });

  class SessionNotice {}
  await assert.rejects(
    () => session.send(new SessionNotice()).submit(),
    (error) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.equal(nativeSubmits, 0);
});

test('unbound native fallback disconnect reports session-not-bound without native close', async () => {
  let nativeDisconnects = 0;
  let routedDisconnects = 0;
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: {
      async disconnectNativeBoundSession() {
        nativeDisconnects += 1;
      },
      async disconnectBoundSession() {
        routedDisconnects += 1;
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.ActorSessionNotBound,
          "No current session binding exists for actor 'actor-unbound'.",
          true
        );
      },
      async submitLocalBoundSession() {
        return { status: ZLinkSubmitStatus.TargetNotFound };
      },
      async sendBoundSession() {
        return { status: ZLinkSubmitStatus.TargetNotFound };
      }
    } as never,
    routedTransport: {} as never,
    targetProvider: () => ({
      actorRef: {
        actorId: 'actor-unbound',
        objectGeneration: 2n,
        meshName: 'mesh',
        nodeRid: 'node-a',
        bindingGeneration: 0n
      },
      remoteTarget: undefined
    }),
    nativeActorNodeProvider: () => ({}) as never,
    localActorProvider: () => true,
    remoteActorPacketTargetProvider: () => undefined,
    actorId: 'actor-unbound',
    reportError: () => undefined
  });

  await assert.rejects(
    () => session.disconnect(),
    (error) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.equal(nativeDisconnects, 0);
  assert.equal(routedDisconnects, 1);
});

test('routed bound-session sends use infrastructure node routing after native binding becomes stale', async () => {
  let directSubmits = 0;
  let infrastructureSubmits = 0;
  let spotRoute: unknown;
  const session = new ZLinkNativeFallbackBoundSession({
    runtime: new ZLinkStreamBindingRuntime(),
    routedTransport: {
      async submit() {
        directSubmits += 1;
        return { status: ZLinkSubmitStatus.TargetNotFound };
      },
      async submitInfrastructure() {
        infrastructureSubmits += 1;
        return { status: ZLinkSubmitStatus.Submitted };
      },
      async sendToSpot(route: unknown) {
        spotRoute = route;
        return { status: ZLinkSubmitStatus.Submitted };
      }
    } as never,
    targetProvider: () => ({
      actorRef: {
        actorId: 'actor-a',
        objectGeneration: 7n,
        meshName: 'mesh',
        nodeRid: 'node-a',
        bindingGeneration: 3n
      },
      remoteTarget: {
        routerChannelId: 'mesh',
        targetNodeRid: 'gateway',
        spotId: 'gateway'
      }
    }),
    nativeActorNodeProvider: () => ({}) as never,
    localActorProvider: () => true,
    remoteActorPacketTargetProvider: () => undefined,
    actorId: 'actor-a',
    reportError: () => undefined
  });

  class SessionNotice {}
  await session.send(new SessionNotice()).submit();
  assert.equal(directSubmits, 0);
  assert.equal(infrastructureSubmits, 1);
  assert.equal(spotRoute, undefined);
});

test('Message Follow command preserves route fences and rejects mismatched objects', async () => {
  const source = {
    kind: 'actor' as const,
    actor: { actorId: 'actor-follow', nodeRid: '', generation: 7n },
    targetNodeRid: 'node-old',
    targetNodeGeneration: 11n,
    authorityOwnerGeneration: 13n,
    ownerLeaseGeneration: 17n
  };
  const target = {
    ...source,
    actor: { ...source.actor, nodeRid: '' },
    targetNodeRid: 'node-new',
    targetNodeGeneration: 19n,
    authorityOwnerGeneration: 23n,
    ownerLeaseGeneration: 29n
  };
  const encoded = encodeMessageFollowHeader({
    source,
    target,
    hopCount: 2,
    queuedMessages: 3,
    queuedBytes: 4096,
    originalOperation: { high: 31n, low: 37n },
    originalReplyRouteId: 41n
  });
  assert.deepEqual(decodeStatefulHeader(encoded), {
    kind: 'messageFollow',
    source,
    target,
    hopCount: 2,
    queuedMessages: 3,
    queuedBytes: 4096,
    originalOperation: { high: 31n, low: 37n },
    originalReplyRouteId: 41n
  });
  assert.throws(
    () =>
      decodeStatefulHeader(
        encodeMessageFollowHeader({
          source,
          target: { ...target, actor: { ...target.actor, actorId: 'other' } },
          hopCount: 2,
          queuedMessages: 3,
          queuedBytes: 4096,
          originalOperation: { high: 31n, low: 37n },
          originalReplyRouteId: 41n
        })
      ),
    /identities differ/
  );
});

test('Message Follow invalidates a Spot route only when every source fence still matches', async () => {
  let ingress: ((record: TestIngressRecord) => unknown) | undefined;
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'node-old'
          ? { descriptor: { lifecycleGeneration: 11n } }
          : nodeRid === 'node-new'
            ? { descriptor: { lifecycleGeneration: 19n } }
            : undefined
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    },
    sendService: () => true
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'caller', 5n);
  const source = {
    kind: 'spot' as const,
    spot: { spotId: 'room', generation: 7n },
    targetNodeRid: 'node-old',
    targetNodeGeneration: 11n,
    authorityOwnerGeneration: 13n,
    ownerLeaseGeneration: 17n
  };
  const target = {
    ...source,
    targetNodeRid: 'node-new',
    targetNodeGeneration: 19n,
    authorityOwnerGeneration: 23n,
    ownerLeaseGeneration: 29n
  };
  runtime.rememberSpotRoute({ ...source, storeVersion: 'source-v1' });
  const stale = encodeMessageFollowHeader({
    source: { ...source, authorityOwnerGeneration: 12n },
    target,
    hopCount: 1,
    queuedMessages: 1,
    queuedBytes: 128,
    originalOperation: { high: 1n, low: 2n },
    originalReplyRouteId: 0n
  });
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.messageFollow,

      sourceRoutingId: 'node-old',
      parts: [stale]
    }),
    'infrastructure'
  );
  assert.equal(runtime[inspectRuntime]().spotRoutes, 1);

  const exact = encodeMessageFollowHeader({
    source,
    target,
    hopCount: 1,
    queuedMessages: 1,
    queuedBytes: 128,
    originalOperation: { high: 1n, low: 2n },
    originalReplyRouteId: 0n
  });
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.messageFollow,

      sourceRoutingId: 'node-old',
      parts: [exact]
    }),
    'infrastructure'
  );
  assert.equal(runtime[inspectRuntime]().spotRoutes, 0);
  runtime.close();
});

test('Actor Message Follow reaches the owner cache invalidator only from the admitted source', async () => {
  let ingress: ((record: TestIngressRecord) => unknown) | undefined;
  const received: unknown[] = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'node-old'
          ? { descriptor: { lifecycleGeneration: 11n } }
          : nodeRid === 'node-new'
            ? { descriptor: { lifecycleGeneration: 23n } }
            : undefined
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    },
    sendService: () => true
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'caller', 5n);
  runtime.setMessageFollowHandler((record) => received.push(record));
  const source = {
    kind: 'actor' as const,
    actor: { actorId: 'actor-follow', nodeRid: 'node-old', generation: 7n },
    targetNodeRid: 'node-old',
    targetNodeGeneration: 11n,
    authorityOwnerGeneration: 13n,
    ownerLeaseGeneration: 17n
  };
  const target = {
    kind: 'actor' as const,
    actor: { actorId: 'actor-follow', nodeRid: 'node-new', generation: 7n },
    targetNodeRid: 'node-new',
    targetNodeGeneration: 23n,
    authorityOwnerGeneration: 29n,
    ownerLeaseGeneration: 31n
  };
  const encoded = encodeMessageFollowHeader({
    source,
    target,
    hopCount: 1,
    queuedMessages: 1,
    queuedBytes: 128,
    originalOperation: { high: 37n, low: 41n },
    originalReplyRouteId: 43n
  });

  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.messageFollow,

      sourceRoutingId: 'different-node',
      parts: [encoded]
    }),
    'protocolError'
  );
  assert.equal(received.length, 0);
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.messageFollow,

      sourceRoutingId: 'node-old',
      parts: [encoded]
    }),
    'infrastructure'
  );
  assert.deepEqual(received, [
    {
      kind: 'messageFollow',
      source: { ...source, actor: { ...source.actor, nodeRid: '' } },
      target: { ...target, actor: { ...target.actor, nodeRid: '' } },
      hopCount: 1,
      queuedMessages: 1,
      queuedBytes: 128,
      originalOperation: { high: 37n, low: 41n },
      originalReplyRouteId: 43n
    }
  ]);
  const nonIncreasing = encodeMessageFollowHeader({
    source,
    target: { ...target, authorityOwnerGeneration: source.authorityOwnerGeneration },
    hopCount: 1,
    queuedMessages: 1,
    queuedBytes: 128,
    originalOperation: { high: 37n, low: 42n },
    originalReplyRouteId: 43n
  });
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.messageFollow,

      sourceRoutingId: 'node-old',
      parts: [nonIncreasing]
    }),
    'protocolError'
  );
  assert.equal(received.length, 1);
  const staleTarget = encodeMessageFollowHeader({
    source,
    target: { ...target, targetNodeGeneration: 24n },
    hopCount: 1,
    queuedMessages: 1,
    queuedBytes: 128,
    originalOperation: { high: 37n, low: 42n },
    originalReplyRouteId: 43n
  });
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.messageFollow,

      sourceRoutingId: 'node-old',
      parts: [staleTarget]
    }),
    'protocolError'
  );
  assert.equal(received.length, 1);
  runtime.close();
});

test('remote User Spot create and close records preserve every generation fence exactly', async () => {
  const create = encodeUserSpotCreateHeader({
    correlation: 71n,
    operation: { high: 5n, low: 9n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 11n,
    spotId: 'spot-1',
    stableType: 'Room',
    reservation: {
      reservationId: 'reservation-1',
      expectedStoreVersion: 'version-1',
      objectGeneration: 13n,
      authorityOwnerGeneration: 17n,
      targetNodeRid: 'target',
      targetNodeGeneration: 19n,
      targetOwnerId: 'owner-1',
      targetOwnerLeaseGeneration: 23n,
      pendingCapacityDelta: 1
    },
    deadlineUnixMs: 29n
  });
  assert.deepEqual(decodeStatefulHeader(create), {
    kind: 'userSpotCreate',
    correlation: 71n,
    operation: { high: 5n, low: 9n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 11n,
    spotId: 'spot-1',
    stableType: 'Room',
    reservation: {
      reservationId: 'reservation-1',
      expectedStoreVersion: 'version-1',
      objectGeneration: 13n,
      authorityOwnerGeneration: 17n,
      targetNodeRid: 'target',
      targetNodeGeneration: 19n,
      targetOwnerId: 'owner-1',
      targetOwnerLeaseGeneration: 23n,
      pendingCapacityDelta: 1
    },
    deadlineUnixMs: 29n
  });

  const close = encodeUserSpotCloseHeader({
    correlation: 73n,
    operation: { high: 31n, low: 37n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 41n,
    target: {
      spotId: 'spot-1',
      objectGeneration: 43n,
      targetNodeRid: 'target',
      targetNodeGeneration: 47n,
      authorityOwnerGeneration: 53n,
      expectedStoreVersion: 'version-2'
    },
    deadlineUnixMs: 59n
  });
  assert.deepEqual(decodeStatefulHeader(close), {
    kind: 'userSpotClose',
    correlation: 73n,
    operation: { high: 31n, low: 37n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 41n,
    target: {
      spotId: 'spot-1',
      objectGeneration: 43n,
      targetNodeRid: 'target',
      targetNodeGeneration: 47n,
      authorityOwnerGeneration: 53n,
      expectedStoreVersion: 'version-2'
    },
    deadlineUnixMs: 59n
  });
  assert.throws(() => decodeStatefulHeader(Buffer.concat([create, Buffer.of(0)])));
  assert.throws(() => decodeStatefulHeader(close.subarray(0, -1)));
});

test('remote User Spot command 20 success tails use operation discriminators 13 and 14', async () => {
  assert.deepEqual(
    decodeStatefulReply(
      encodeStatefulReply(79n, RequestResult.Ok, 0, {
        kind: 'userSpotCreate',
        createResult: 'created',
        spotId: 'spot-2',
        objectGeneration: 83n
      }),
      79n,
      'userSpotCreate'
    ).tail,
    {
      kind: 'userSpotCreate',
      createResult: 'created',
      spotId: 'spot-2',
      objectGeneration: 83n
    }
  );
  assert.deepEqual(
    decodeStatefulReply(
      encodeStatefulReply(89n, RequestResult.Ok, 0, {
        kind: 'userSpotClose',
        closed: true
      }),
      89n,
      'userSpotClose'
    ).tail,
    { kind: 'userSpotClose', closed: true }
  );
});

test('remote Actor command 49 preserves reservation fences and replays one terminal', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly requestSequence: bigint;
    readonly parts: readonly Buffer[];
  }) => unknown;
  const replies: Array<readonly Buffer[]> = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'source' ? { descriptor: { lifecycleGeneration: 5n } } : undefined
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    },
    replyService: (_record: unknown, parts: readonly Buffer[]) => {
      replies.push(parts);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 7n);
  let executions = 0;
  runtime.registerUserSpotOperationHandler({
    create: async () => {
      throw new Error('not used');
    },
    close: async () => {
      throw new Error('not used');
    },
    createActor: async (record) => {
      executions++;
      return {
        terminalResult: RequestResult.Ok,
        failureCode: 0,
        tail: {
          kind: 'actorCreate',
          createResult: 'created',
          actor: {
            nodeRid: 'target',
            actorId: record.actorId,
            generation: record.reservation.objectGeneration
          }
        }
      };
    }
  });
  const request = {
    operation: { high: 11n, low: 13n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 5n,
    actorId: 'actor-command-49',
    stableType: 'Player',
    reservation: {
      reservationId: 'actor-reservation',
      expectedStoreVersion: 'actor-version',
      objectGeneration: 17n,
      authorityOwnerGeneration: 19n,
      targetNodeRid: 'target',
      targetNodeGeneration: 7n,
      targetOwnerId: 'owner',
      targetOwnerLeaseGeneration: 23n,
      pendingCapacityDelta: 1
    },
    deadlineUnixMs: BigInt(Date.now() + 5_000)
  };
  for (const [index, correlation] of [29n, 31n].entries()) {
    const header = encodeActorCreateHeader({ ...request, correlation });
    const decoded = decodeStatefulHeader(header);
    assert.equal(decoded.kind, 'actorCreate');
    assert.deepEqual(
      decoded.kind === 'actorCreate' ? decoded.reservation : undefined,
      request.reservation
    );
    assert.equal(
      await ingress({
        command: M6bServiceWireCommand.actorCreate,

        sourceRoutingId: 'source',
        requestSequence: BigInt(index + 1),
        parts: [header]
      }),
      'infrastructure'
    );
    await new Promise((resolve) => setImmediate(resolve));
  }
  const invalidReservation = encodeActorCreateHeader({
    ...request,
    correlation: 37n,
    reservation: { ...request.reservation, pendingCapacityDelta: 9 }
  });
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.actorCreate,

      sourceRoutingId: 'source',
      requestSequence: 3n,
      parts: [invalidReservation]
    }),
    'protocolError'
  );
  assert.equal(executions, 1);
  assert.equal(replies.length, 2);
  for (const [index, correlation] of [29n, 31n].entries()) {
    assert.deepEqual(decodeStatefulReply(replies[index]![0]!, correlation, 'actorCreate').tail, {
      kind: 'actorCreate',
      createResult: 'created',
      actor: {
        nodeRid: 'target',
        actorId: 'actor-command-49',
        generation: 17n
      }
    });
  }
  runtime.close();
});

test('remote User Spot target executes once and rewrites correlation on terminal replay', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly requestSequence: bigint;
    readonly parts: readonly Buffer[];
  }) => unknown;
  const replies: Array<readonly Buffer[]> = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'source' ? { descriptor: { lifecycleGeneration: 5n } } : undefined
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    },
    replyService: (_record: unknown, parts: readonly Buffer[]) => {
      replies.push(parts);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 7n);
  let executions = 0;
  runtime.registerUserSpotOperationHandler({
    create: async (record) => {
      executions++;
      return {
        terminalResult: RequestResult.Ok,
        failureCode: 0,
        tail: {
          kind: 'userSpotCreate',
          createResult: 'created',
          spotId: record.spotId,
          objectGeneration: record.reservation.objectGeneration
        }
      };
    },
    close: async () => {
      throw new Error('not used');
    }
  });
  const request = {
    operation: { high: 11n, low: 13n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 5n,
    spotId: 'spot-replay',
    stableType: 'Room',
    reservation: {
      reservationId: 'reservation',
      expectedStoreVersion: 'version',
      objectGeneration: 17n,
      authorityOwnerGeneration: 19n,
      targetNodeRid: 'target',
      targetNodeGeneration: 7n,
      targetOwnerId: 'owner',
      targetOwnerLeaseGeneration: 23n,
      pendingCapacityDelta: 1
    },
    deadlineUnixMs: BigInt(Date.now() + 250)
  };
  for (const [index, correlation] of [29n, 31n].entries()) {
    const header = encodeUserSpotCreateHeader({ ...request, correlation });
    assert.equal(
      await ingress({
        command: M6bServiceWireCommand.userSpotCreate,

        sourceRoutingId: 'source',
        requestSequence: BigInt(index + 1),
        parts: [header]
      }),
      'infrastructure'
    );
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.equal(executions, 1);
  assert.equal(replies.length, 2);
  assert.equal(
    decodeStatefulReply(replies[0]![0]!, 29n, 'userSpotCreate').tail?.kind,
    'userSpotCreate'
  );
  assert.equal(
    decodeStatefulReply(replies[1]![0]!, 31n, 'userSpotCreate').tail?.kind,
    'userSpotCreate'
  );
  await new Promise((resolve) => setTimeout(resolve, 300));
  const expiredReplay = encodeUserSpotCreateHeader({
    ...request,
    correlation: 33n
  });
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.userSpotCreate,

      sourceRoutingId: 'source',
      requestSequence: 3n,
      parts: [expiredReplay]
    }),
    'infrastructure'
  );
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(executions, 1);
  assert.equal(
    decodeStatefulReply(replies[2]![0]!, 33n, 'userSpotCreate').tail?.kind,
    'userSpotCreate'
  );
  const expiredNew = encodeUserSpotCreateHeader({
    ...request,
    correlation: 35n,
    operation: { high: 11n, low: 39n },
    deadlineUnixMs: BigInt(Date.now() - 1)
  });
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.userSpotCreate,

      sourceRoutingId: 'source',
      requestSequence: 4n,
      parts: [expiredNew]
    }),
    'infrastructure'
  );
  assert.equal(executions, 1);
  assert.equal(
    decodeStatefulReply(replies[3]![0]!, 35n, 'userSpotCreate').terminalResult,
    RequestResult.TimedOut
  );
  const wrongTargetLifecycle = encodeUserSpotCreateHeader({
    ...request,
    correlation: 36n,
    operation: { high: 11n, low: 40n },
    reservation: {
      ...request.reservation,
      targetNodeGeneration: 8n
    },
    deadlineUnixMs: BigInt(Date.now() + 10_000)
  });
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.userSpotCreate,

      sourceRoutingId: 'source',
      requestSequence: 5n,
      parts: [wrongTargetLifecycle]
    }),
    'infrastructure'
  );
  assert.equal(executions, 1);
  assert.equal(
    decodeStatefulReply(replies[4]![0]!, 36n, 'userSpotCreate').failureCode,
    code.spotMoving
  );
  const terminalTable = (
    runtime as unknown as {
      admittedUserSpotOperations: Map<
        string,
        {
          readonly request: string;
          readonly replayExpiresAtMs: number;
          readonly result: Promise<unknown>;
          settled: boolean;
        }
      >;
    }
  ).admittedUserSpotOperations;
  for (let index = terminalTable.size; index < 65_536; index++) {
    terminalTable.set(`occupied-${index}`, {
      request: 'occupied',
      replayExpiresAtMs: performance.now() + 10_000,
      result: new Promise(() => undefined),
      settled: false
    });
  }
  const overflow = encodeUserSpotCreateHeader({
    ...request,
    correlation: 37n,
    operation: { high: 11n, low: 41n },
    deadlineUnixMs: BigInt(Date.now() + 10_000)
  });
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.userSpotCreate,

      sourceRoutingId: 'source',
      requestSequence: 6n,
      parts: [overflow]
    }),
    'infrastructure'
  );
  assert.equal(executions, 1);
  assert.equal(
    decodeStatefulReply(replies[5]![0]!, 37n, 'userSpotCreate').terminalResult,
    RequestResult.Busy
  );
  const originalDateNow = Date.now;
  try {
    for (const wallJumpMs of [5 * 60_000 + 1_000, -5 * 60_000 - 1_000]) {
      Date.now = () => originalDateNow() + wallJumpMs;
      assert.equal(
        await ingress({
          command: M6bServiceWireCommand.userSpotCreate,

          sourceRoutingId: 'source',
          requestSequence: 7n,
          parts: [encodeUserSpotCreateHeader({ ...request, correlation: 42n })]
        }),
        'infrastructure'
      );
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(executions, 1);
      assert.equal(
        decodeStatefulReply(replies.pop()![0]!, 42n, 'userSpotCreate').terminalResult,
        RequestResult.Ok
      );
    }
  } finally {
    Date.now = originalDateNow;
  }
  const originalPerformanceNow = performance.now.bind(performance);
  Object.defineProperty(performance, 'now', {
    configurable: true,
    value: () => originalPerformanceNow() + 5 * 60_000 + 1_000
  });
  try {
    const retiredReplay = encodeUserSpotCreateHeader({
      ...request,
      correlation: 43n
    });
    assert.equal(
      await ingress({
        command: M6bServiceWireCommand.userSpotCreate,

        sourceRoutingId: 'source',
        requestSequence: 7n,
        parts: [retiredReplay]
      }),
      'infrastructure'
    );
    assert.equal(executions, 1);
    assert.equal(
      decodeStatefulReply(replies[6]![0]!, 43n, 'userSpotCreate').terminalResult,
      RequestResult.TimedOut
    );
  } finally {
    Reflect.deleteProperty(performance, 'now');
  }
  runtime.close();
});

test('remote User Spot command 48 close replays one terminal without closing twice', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly requestSequence: bigint;
    readonly parts: readonly Buffer[];
  }) => unknown;
  const replies: Array<readonly Buffer[]> = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'source' ? { descriptor: { lifecycleGeneration: 5n } } : undefined
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    },
    replyService: (_record: unknown, parts: readonly Buffer[]) => {
      replies.push(parts);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 7n);
  let executions = 0;
  runtime.registerUserSpotOperationHandler({
    create: async () => {
      throw new Error('not used');
    },
    close: async () => {
      executions++;
      return {
        terminalResult: RequestResult.Ok,
        failureCode: 0,
        tail: { kind: 'userSpotClose', closed: true }
      };
    }
  });
  const request = {
    operation: { high: 41n, low: 43n },
    sourceNodeRid: 'source',
    sourceNodeGeneration: 5n,
    target: {
      spotId: 'spot-close-replay',
      objectGeneration: 17n,
      targetNodeRid: 'target',
      targetNodeGeneration: 7n,
      authorityOwnerGeneration: 19n,
      expectedStoreVersion: 'version-close'
    },
    deadlineUnixMs: BigInt(Date.now() + 5_000)
  };

  for (const [index, correlation] of [47n, 53n].entries()) {
    assert.equal(
      await ingress({
        command: M6bServiceWireCommand.userSpotClose,

        sourceRoutingId: 'source',
        requestSequence: BigInt(index + 1),
        parts: [encodeUserSpotCloseHeader({ ...request, correlation })]
      }),
      'infrastructure'
    );
    await new Promise((resolve) => setImmediate(resolve));
  }

  assert.equal(executions, 1);
  assert.equal(replies.length, 2);
  assert.deepEqual(decodeStatefulReply(replies[0]![0]!, 47n, 'userSpotClose').tail, {
    kind: 'userSpotClose',
    closed: true
  });
  assert.deepEqual(decodeStatefulReply(replies[1]![0]!, 53n, 'userSpotClose').tail, {
    kind: 'userSpotClose',
    closed: true
  });
  runtime.close();
});

test('authority keys share the Spot discriminator and preserve colon identities canonically', async () => {
  assert.equal(encodeAuthorityKey('instance_spot', 'tenant:42').value, 'zla1:s:9:tenant%3A42');
  assert.equal(encodeAuthorityKey('user_spot', 'tenant:42').value, 'zla1:s:9:tenant%3A42');
});

test('authority payload bytes match the schema fixture shape and reject malformed UTF-8', async () => {
  const base = {
    stableType: 'TenantWorker',
    spotId: 'tenant:42',
    ownerId: 'owner-a',
    ownerLeaseGeneration: 5n,
    ownerMeshName: 'mesh-a',
    ownerNodeRid: 'node-a',
    ownerNodeGeneration: 1n
  };
  const cold = encodeServiceInstanceAuthorityPayload({
    ...base,
    state: 'coldActivating'
  });
  const ready = encodeServiceInstanceAuthorityPayload({ ...base, state: 'ready' });
  const activationRecovery = {
    reference: 'relocation:first-message',
    sha256: Buffer.alloc(32, 0x5a),
    encodedSize: 256,
    inboxSequence: 1n,
    replayCursor: 0n
  };
  const recoveringReady = encodeServiceInstanceAuthorityPayload({
    ...base,
    state: 'ready',
    activationRecovery
  });
  assert.deepEqual(
    decodeServiceReadySpotAuthority(recoveringReady)?.activationRecovery,
    activationRecovery
  );
  assert.throws(
    () =>
      encodeServiceInstanceAuthorityPayload({
        ...base,
        state: 'coldActivating',
        activationRecovery
      }),
    /Ready Instance Spot/
  );
  assert.equal(
    cold.toString('hex'),
    '5a4c4155010000000000510102001d03001a0100170c54656e616e74576f726b6572' +
      '0974656e616e743a3432076f776e65722d610000000000000005066d6573682d6106' +
      '6e6f64652d61000000000000000100000000000000000000cfdf6035'
  );
  assert.equal(
    ready.toString('hex'),
    '5a4c4155010000000000510002001d03001a0200170c54656e616e74576f726b6572' +
      '0974656e616e743a3432076f776e65722d610000000000000005066d6573682d6106' +
      '6e6f64652d610000000000000001000000000000000000006761e989'
  );

  const malformed = Buffer.from(ready);
  const spotIdOffset = malformed.indexOf(Buffer.from('tenant:42'));
  assert.notEqual(spotIdOffset, -1);
  malformed[spotIdOffset] = 0xff;
  malformed.writeUInt32BE(crc32c(malformed.subarray(0, -4)), malformed.byteLength - 4);
  assert.equal(decodeServiceReadySpotAuthority(malformed), undefined);

  const closeWithRecovery = Buffer.from(recoveringReady);
  closeWithRecovery[11] = 3;
  closeWithRecovery.writeUInt32BE(
    crc32c(closeWithRecovery.subarray(0, -4)),
    closeWithRecovery.byteLength - 4
  );
  assert.equal(decodeServiceReadySpotAuthority(closeWithRecovery), undefined);

  const actorWithRecovery = Buffer.from(recoveringReady);
  actorWithRecovery[12] = 1;
  actorWithRecovery.writeUInt32BE(
    crc32c(actorWithRecovery.subarray(0, -4)),
    actorWithRecovery.byteLength - 4
  );
  assert.equal(decodeServiceReadySpotAuthority(actorWithRecovery), undefined);

  const userSpotWithRecovery = Buffer.from(recoveringReady);
  userSpotWithRecovery[15] = 2;
  userSpotWithRecovery.writeUInt32BE(
    crc32c(userSpotWithRecovery.subarray(0, -4)),
    userSpotWithRecovery.byteLength - 4
  );
  assert.equal(decodeServiceReadySpotAuthority(userSpotWithRecovery), undefined);

  const recoveryReferenceOffset = recoveringReady.indexOf(
    Buffer.from(activationRecovery.reference)
  );
  assert.notEqual(recoveryReferenceOffset, -1);
  const activationUnionOffset = recoveryReferenceOffset - 7;
  const relocationUnionOffset = activationUnionOffset - 5;
  const relocationWithRecovery = Buffer.from(recoveringReady);
  relocationWithRecovery[relocationUnionOffset] = 1;
  relocationWithRecovery.writeUInt32BE(
    crc32c(relocationWithRecovery.subarray(0, -4)),
    relocationWithRecovery.byteLength - 4
  );
  assert.equal(decodeServiceReadySpotAuthority(relocationWithRecovery), undefined);
});

test('Instance activation recovery envelope preserves the complete first operation', async () => {
  const input = {
    target: {
      targetSpotId: 'tenant:42',
      stableType: 'TenantWorker',
      targetNodeRid: 'node-b',
      targetNodeGeneration: 7n,
      descriptorVersion: 'descriptor-v3'
    },
    targetMeshName: 'mesh-b',
    sourceNodeRid: 'node-a',
    sourceNodeGeneration: 5n,
    sourceSpotId: 'source:spot',
    operationKind: 'request' as const,
    operation: { high: 5n, low: 19n },
    replyRouteId: 23n,
    deadlineUnixMs: 99_999n,
    applicationPayloadFrame: encodeApplicationPayload({
      packetName: 'TenantRequest',
      contentType: 'application/octet-stream',
      payload: Buffer.from('first')
    })
  };
  const encoded = encodeInstanceActivationRecoveryEnvelope(input);
  assert.deepEqual(decodeInstanceActivationRecoveryEnvelope(encoded), input);
  const corrupted = Buffer.from(encoded);
  corrupted[corrupted.byteLength - 1] ^= 0xff;
  assert.throws(() => decodeInstanceActivationRecoveryEnvelope(corrupted), /crc32c/);
});

test('Instance activation recovery envelope matches the cross-language golden bytes', async () => {
  const encoded = encodeInstanceActivationRecoveryEnvelope({
    target: {
      targetSpotId: 'spot-1',
      stableType: 'quest',
      targetNodeRid: 'target',
      targetNodeGeneration: 7n,
      descriptorVersion: 'descriptor-9'
    },
    targetMeshName: 'main',
    sourceNodeRid: 'source',
    sourceNodeGeneration: 3n,
    sourceSpotId: 'entry',
    operationKind: 'request',
    operation: { high: 0n, low: 9n },
    replyRouteId: 11n,
    deadlineUnixMs: 1_700_000_000_000n,
    metadataFrame: createServiceMetadata(new Map([['trace', 'abc']])),
    applicationPayloadFrame: encodeApplicationPayload({
      packetName: 'quest.start',
      contentType: 'application/json',
      payload: Buffer.from('{"x":1}')
    })
  });
  const fixture = JSON.parse(
    readFileSync(goldenPath('instance-activation-recovery-v2.json'), 'utf8')
  ) as {
    canonical: readonly { hex: string }[];
    reject: readonly { hex: string }[];
  };
  assert.equal(encoded.toString('hex'), fixture.canonical[0]!.hex);
  for (const malformed of fixture.reject) {
    assert.throws(
      () => decodeInstanceActivationRecoveryEnvelope(Buffer.from(malformed.hex, 'hex')),
      /envelope|CRC|magic|format|length/i
    );
  }
});

test('Spot and Actor wire records preserve identity and reject malformed records', async () => {
  const spot = {
    spotId: 'spot-a',
    generation: 7n
  };
  const spotHeader = encodeSpotHeader(
    'spotRequest',
    'source',
    {
      spot,
      targetNodeRid: 'node-b',
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: 9n,
      ownerLeaseGeneration: 4n,
      storeVersion: 'store-v1'
    },
    11n
  );
  assert.deepEqual(decodeStatefulHeader(spotHeader), {
    kind: 'spotRequest',
    correlation: 11n,
    operation: { high: 0n, low: 1n },
    messageFollowHopCount: 0,
    sourceSpotId: 'source',
    target: {
      spot,
      targetNodeRid: 'node-b',
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: 9n,
      ownerLeaseGeneration: 4n
    }
  });

  const target = { nodeRid: 'node-b', actorId: 'actor-a', generation: 5n };
  const source = { nodeRid: 'node-a', actorId: 'actor-source', generation: 2n };
  const actorHeader = encodeActorHeader(
    'actorRequest',
    {
      actor: target,
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: 5n,
      ownerLeaseGeneration: 6n
    },
    12n,
    source,
    { sessionRid: 'session-a', bindingGeneration: 4n, sequence: 8n }
  );
  assert.deepEqual(decodeStatefulHeader(actorHeader), {
    kind: 'actorRequest',
    correlation: 12n,
    operation: { high: 0n, low: 1n },
    messageFollowHopCount: 0,
    sourceActor: { nodeRid: '', actorId: source.actorId, generation: source.generation },
    target: {
      actor: target,
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: 5n,
      ownerLeaseGeneration: 6n
    },
    boundSession: {
      sessionRid: 'session-a',
      bindingGeneration: 4n,
      sequence: 8n
    }
  });
  assert.throws(() => decodeStatefulHeader(actorHeader.subarray(0, -1)));
  assert.throws(() => decodeStatefulHeader(Buffer.concat([spotHeader, Buffer.of(0)])));
});

test('stateful replies preserve the actor join tail and check its correlation', () => {
  const fixture = JSON.parse(readFileSync(goldenPath('actor-join-reply-v2.json'), 'utf8')) as {
    canonical: { name: string; framesHex: [string] }[];
  };
  const accepted = fixture.canonical.find(({ name }) => name === 'actorJoinAcceptedTypical');
  assert.ok(accepted);
  const header = Buffer.from(accepted.framesHex[0], 'hex');
  assert.deepEqual(decodeStatefulReply(header, 42n, 'actorJoin'), {
    correlation: 42n,
    terminalResult: RequestResult.Ok,
    failureCode: code.none,
    tail: {
      kind: 'actorJoin',
      joinResult: 0,
      spot: { spotId: 'spot-1', generation: 3n },
      membershipEpoch: 5n,
      receiveChunkLimitBytes: 32_768
    }
  });
  assert.throws(() => decodeStatefulReply(header, 43n, 'actorJoin'));
});

test('stateful reply decoder rejects a non-canonical terminal and failure pair', async () => {
  const malformedPairs = [
    [RequestResult.NotFound, 0],
    [RequestResult.TimedOut, code.actorLocationStale],
    [RequestResult.NotConnected, code.actorLocationStale],
    [RequestResult.Conflict, code.requestTargetNotFound],
    [RequestResult.InternalError, code.requestTargetNotFound]
  ] as const;
  for (const [terminalResult, failureCode] of malformedPairs) {
    const malformed = encodeStatefulReply(19n, terminalResult, failureCode);
    assert.throws(() => decodeStatefulReply(malformed, 19n, 'instanceSpotRequest'));
  }
  const validBoundary = encodeStatefulReply(20n, RequestResult.TimedOut, 0);
  assert.equal(
    decodeStatefulReply(validBoundary, 20n, 'instanceSpotRequest').terminalResult,
    RequestResult.TimedOut
  );
  const validFailure = encodeStatefulReply(21n, RequestResult.NotFound, code.actorLocationStale);
  assert.throws(() => decodeStatefulReply(validFailure, 21n, 'instanceSpotRequest', true));
  const validSuccess = encodeStatefulReply(
    22n,
    RequestResult.Ok,
    0,
    undefined,
    emptyFixturePayload
  );
  assert.equal(
    decodeStatefulReply(validSuccess, 22n, 'instanceSpotRequest', true).terminalResult,
    RequestResult.Ok
  );
});

test('outbound stateful routes use resolved authority generations and never object generations', async () => {
  const sent: Array<{ readonly target: string; readonly parts: readonly Buffer[] }> = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'node-b' || nodeRid === 'node-c'
          ? { descriptor: { lifecycleGeneration: 7n } }
          : undefined
    },
    peerLifecycleGeneration(this: RawServiceMeshRuntime, nodeRid: string) {
      return this.topology.peer(nodeRid)?.descriptor.lifecycleGeneration;
    },
    isPeerRouteReady: (_nodeRid: string, lifecycleGeneration?: bigint) =>
      lifecycleGeneration === undefined || lifecycleGeneration === 7n,
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: () => {},
    sendApplication: (target: string, parts: readonly Buffer[]) => {
      sent.push({ target, parts });
      return true;
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
  const payload = {
    packetName: 'AuthorityFence',
    contentType: 'application/octet-stream',
    payload: Buffer.from('payload')
  };
  const actor = { nodeRid: 'node-b', actorId: 'actor-a', generation: 5n };
  assert.equal(await runtime.sendToActor(actor, payload), SubmitResult.NotFound);
  runtime.rememberActorRoute({
    actor,
    targetNodeGeneration: 7n,
    authorityOwnerGeneration: 11n,
    ownerLeaseGeneration: 13n
  });
  assert.equal(await runtime.sendToActor(actor, payload), SubmitResult.Ok);
  const actorHeader = decodeStatefulHeader(sent.at(-1)!.parts[0]!);
  assert.equal(actorHeader.kind, 'actorSend');
  if (actorHeader.kind === 'actorSend') {
    assert.equal(actorHeader.target.authorityOwnerGeneration, 11n);
  }

  const spot = { spotId: 'spot-a', generation: 6n };
  const firstRoute = {
    spot,
    targetNodeRid: 'node-b',
    targetNodeGeneration: 7n,
    authorityOwnerGeneration: 13n,
    ownerLeaseGeneration: 17n,
    storeVersion: 'store-v1'
  };
  const wireRoute = (route: typeof firstRoute) => ({
    spot: route.spot,
    targetNodeRid: route.targetNodeRid,
    targetNodeGeneration: route.targetNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.ownerLeaseGeneration
  });
  assert.equal(await runtime.sendToSpot('source', firstRoute, payload), SubmitResult.Ok);
  const firstSpotHeader = decodeStatefulHeader(sent.at(-1)!.parts[0]!);
  assert.equal(firstSpotHeader.kind, 'spotSend');
  if (firstSpotHeader.kind === 'spotSend') {
    assert.deepEqual(firstSpotHeader.target, wireRoute(firstRoute));
  }
  const advancedRoute = { ...firstRoute, storeVersion: 'store-v2' };
  runtime.rememberSpotRoute(advancedRoute);
  assert.equal(await runtime.sendToSpot('source', advancedRoute, payload), SubmitResult.Ok);
  const advancedSpotHeader = decodeStatefulHeader(sent.at(-1)!.parts[0]!);
  assert.equal(advancedSpotHeader.kind, 'spotSend');
  if (advancedSpotHeader.kind === 'spotSend') {
    assert.deepEqual(advancedSpotHeader.target, wireRoute(advancedRoute));
  }
  const reactivatedRoute = {
    ...advancedRoute,
    spot: { spotId: spot.spotId, generation: 9n },
    storeVersion: 'store-v3'
  };
  runtime.rememberSpotRoute(reactivatedRoute);
  // Direct application routing uses the logical Spot ID. A caller holding
  // the previous object generation still reaches the current Ready route.
  assert.equal(await runtime.sendToSpot('source', firstRoute, payload), SubmitResult.Ok);
  const reactivatedHeader = decodeStatefulHeader(sent.at(-1)!.parts[0]!);
  assert.equal(reactivatedHeader.kind, 'spotSend');
  if (reactivatedHeader.kind === 'spotSend') {
    assert.deepEqual(reactivatedHeader.target, wireRoute(reactivatedRoute));
  }
  const successorRoute = {
    spot: reactivatedRoute.spot,
    targetNodeRid: 'node-c',
    targetNodeGeneration: 7n,
    authorityOwnerGeneration: 14n,
    ownerLeaseGeneration: 18n,
    storeVersion: 'store-v2'
  };
  runtime.rememberSpotRoute(successorRoute);
  // A larger owner generation can replace the current owner only for the
  // same object incarnation. The older object route remains stale even when
  // its owner generation is numerically larger.
  runtime.rememberSpotRoute({
    ...firstRoute,
    authorityOwnerGeneration: 12n,
    storeVersion: 'store-stale-owner'
  });
  runtime.forgetSpotRoute(spot, 13n, 'store-v1');
  assert.equal(await runtime.sendToSpot('source', successorRoute, payload), SubmitResult.Ok);
  const successorHeader = decodeStatefulHeader(sent.at(-1)!.parts[0]!);
  assert.equal(successorHeader.kind, 'spotSend');
  if (successorHeader.kind === 'spotSend') {
    assert.equal(successorHeader.target.targetNodeRid, 'node-c');
    assert.deepEqual(successorHeader.target, wireRoute(successorRoute));
  }
  runtime.close();
});

// Spec 01-submit §5:205: authority for G without a route to G is NotConnected.
// The newer authority stays observed, so an older node generation is stale.
test('a newer authority generation without its route is NotConnected and makes the older route stale', async () => {
  const sent: Array<{ readonly target: string; readonly parts: readonly Buffer[] }> = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'node-b' ? { descriptor: { lifecycleGeneration: 7n } } : undefined
    },
    peerLifecycleGeneration(this: RawServiceMeshRuntime, nodeRid: string) {
      return this.topology.peer(nodeRid)?.descriptor.lifecycleGeneration;
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: () => {},
    sendApplication: (target: string, parts: readonly Buffer[], generation: bigint) => {
      if (generation !== 7n) return false;
      sent.push({ target, parts });
      return true;
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
  const payload = {
    packetName: 'AuthorityFence',
    contentType: 'application/octet-stream',
    payload: Buffer.from('payload')
  };
  const olderRoute = {
    spot: { spotId: 'spot-a', generation: 6n },
    targetNodeRid: 'node-b',
    targetNodeGeneration: 7n,
    authorityOwnerGeneration: 13n,
    ownerLeaseGeneration: 17n,
    storeVersion: 'store-v1'
  };
  assert.equal(
    await runtime.sendToSpot('source', { ...olderRoute, targetNodeGeneration: 8n }, payload),
    SubmitResult.NotConnected
  );
  await assert.rejects(runtime.sendToSpot('source', olderRoute, payload), {
    name: 'ServiceStaleGenerationError'
  });
  assert.equal(sent.length, 0);
  runtime.close();
});

test('general Actor messages resolve the current incarnation while exact controls keep generation fences', async () => {
  const raw = {
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: () => {}
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
  const previous = runtime.createActor('actor-a');
  runtime.discardRelocatedActor(previous.ref);
  const current = runtime.createActor('actor-a');
  const previousFence = {
    actor: previous.ref,
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: previous.authorityOwnerGeneration
  };
  const internals = runtime as unknown as {
    validateActorMessageFence(fence: typeof previousFence): typeof current;
    validateActorFence(fence: typeof previousFence): typeof current;
  };

  assert.equal(
    internals.validateActorMessageFence(previousFence).ref.generation,
    current.ref.generation
  );
  assert.throws(() => internals.validateActorFence(previousFence), ServiceStaleGenerationError);
  runtime.close();
});

test('remote Actor request is fenced as moving when the target mailbox rejects admission', async () => {
  let ingress: ((record: TestIngressRecord) => unknown) | undefined;
  const replies: Buffer[][] = [];
  const raw = {
    mailbox: { tryEnqueue: () => false },
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 7n } })
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    },
    replyService(_record: unknown, parts: readonly Buffer[]) {
      replies.push([...parts]);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
  const actor = runtime.createActor('actor-capacity');
  const payload = encodeApplicationPayload({
    packetName: 'Blocked',
    contentType: 'application/octet-stream',
    payload: Buffer.from('payload')
  });

  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.actorRequest,

      sourceRoutingId: 'caller',
      sourceRoute: Buffer.from('reply-route'),
      requestSequence: 17n,
      parts: [
        encodeActorHeader(
          'actorRequest',
          {
            actor: actor.ref,
            targetNodeGeneration: 3n,
            authorityOwnerGeneration: actor.authorityOwnerGeneration,
            ownerLeaseGeneration: 3n
          },
          91n
        ),
        payload
      ]
    }),
    'infrastructure'
  );
  assert.equal(replies.length, 1);
  // A `tryEnqueue` refusal is the owner-no-longer-accepts-work path (spec
  // backpressure is a cancellable wait, never a hard refusal), so the target
  // mailbox rejecting admission fences the request as moving (SpotMoving).
  assert.deepEqual(decodeStatefulReply(replies[0]![0]!, 91n, 'actorRequest'), {
    correlation: 91n,
    terminalResult: RequestResult.Conflict,
    failureCode: code.spotMoving
  });
  runtime.close();
});

test('Actor owner admits only increasing relayed session sequences and reports stale terminals', async () => {
  let ingress: ((record: TestIngressRecord) => unknown) | undefined;
  const queued: unknown[] = [];
  const replies: Buffer[][] = [];
  const dispatchErrors: Array<{
    surface: string;
    messageKind: string;
    reason: string;
    action: string;
    sourceRid: string;
  }> = [];
  const dropped: Array<{
    outcome: string;
    surface: string;
    messageKind: string;
    errorReason: string;
    packetName?: string;
    correlationId?: string;
    sourceRid: string;
    streamSessionId?: string;
  }> = [];
  const raw = {
    mailbox: { tryEnqueue: (record: unknown) => (queued.push(record), true) },
    topology: { peer: () => ({ descriptor: { lifecycleGeneration: 7n } }) },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    },
    replyService(_record: unknown, parts: readonly Buffer[]) {
      replies.push([...parts]);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'actor-owner', 3n);
  const actor = runtime.createActor('relay-sequence-actor');
  let binding = {
    actor: actor.ref,
    sessionRid: 'session-rid',
    sessionOwnerNodeRid: 'session-owner',
    sessionOwnerNodeGeneration: 7n,
    bindingGeneration: 33n,
    membershipEpoch: actor.membershipEpoch
  };
  runtime.registry.installSessionBinding(binding);
  runtime.setDispatchErrorReporter(
    {
      captureEnabled: () => true,
      report: (event: (typeof dispatchErrors)[number]) => dispatchErrors.push(event),
      flow: {
        accepts: () => true,
        trace: (event: (typeof dropped)[number]) => dropped.push(event)
      }
    } as unknown as ZLinkDispatchErrorReporter,
    'test-mesh'
  );

  const send = async (kind: 'actorSend' | 'actorRequest', sequence: bigint, correlation: bigint) =>
    ingress?.({
      command:
        kind === 'actorSend' ? M6bServiceWireCommand.actorSend : M6bServiceWireCommand.actorRequest,

      sourceRoutingId: 'session-owner',
      sourceNodeGeneration: 7n,
      requestSequence: kind === 'actorRequest' ? correlation : undefined,
      parts: [
        encodeActorHeader(
          kind,
          {
            actor: actor.ref,
            targetNodeGeneration: 3n,
            authorityOwnerGeneration: actor.authorityOwnerGeneration,
            ownerLeaseGeneration: 3n
          },
          kind === 'actorRequest' ? correlation : undefined,
          undefined,
          { sessionRid: binding.sessionRid, bindingGeneration: binding.bindingGeneration, sequence }
        ),
        encodeApplicationPayload({
          packetName: kind === 'actorRequest' ? 'StaleRelayRequest' : 'StaleRelaySend',
          contentType: 'application/octet-stream',
          payload: Buffer.from('payload')
        })
      ]
    });

  assert.equal(await send('actorSend', 5n, 91n), 'application');
  assert.equal(await send('actorSend', 5n, 92n), 'application');
  assert.equal(await send('actorRequest', 4n, 93n), 'infrastructure');
  assert.equal(await send('actorRequest', 6n, 94n), 'application');
  assert.equal(queued.length, 2);
  assert.equal(replies.length, 1);
  assert.deepEqual(decodeStatefulReply(replies[0]![0]!, 93n, 'actorRequest'), {
    correlation: 93n,
    terminalResult: RequestResult.InvalidState,
    failureCode: ServiceWireFrameworkErrorCode.none
  });
  assert.deepEqual(
    dispatchErrors.map(({ surface, messageKind, reason, action, sourceRid }) => ({
      surface,
      messageKind,
      reason,
      action,
      sourceRid
    })),
    [
      {
        surface: 'streamSession',
        messageKind: 'request',
        reason: 'stale_target',
        action: 'reply_error',
        sourceRid: 'session-owner'
      }
    ]
  );
  assert.deepEqual(
    dropped.map(
      ({
        outcome,
        surface,
        messageKind,
        errorReason,
        packetName,
        correlationId,
        sourceRid,
        streamSessionId
      }) => ({
        outcome,
        surface,
        messageKind,
        errorReason,
        ...(packetName === undefined ? {} : { packetName }),
        ...(correlationId === undefined ? {} : { correlationId }),
        sourceRid,
        ...(streamSessionId === undefined ? {} : { streamSessionId })
      })
    ),
    [
      {
        outcome: 'dropped',
        surface: 'streamSession',
        messageKind: 'send',
        errorReason: 'stale_target',
        packetName: 'StaleRelaySend',
        sourceRid: 'session-owner',
        streamSessionId: 'session-rid'
      }
    ]
  );

  binding = { ...binding, bindingGeneration: 34n };
  runtime.registry.installSessionBinding(binding);
  assert.equal(await send('actorSend', 1n, 95n), 'application');
  assert.equal(queued.length, 3);
  assert.equal(runtime.registry.unbindSession(actor.ref, 34n), true);
  runtime.close();
});

test('a new Instance incarnation outranks a reset authority owner generation', async () => {
  const raw = {
    topology: { peer: () => undefined },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress() {},
    sendService: () => true
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-b', 3n);
  const oldDirect = {
    spot: { spotId: 'tenant:incarnation', generation: 1n },
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n,
    storeVersion: 'store-v1'
  };
  const newDirect = {
    ...oldDirect,
    spot: { spotId: oldDirect.spot.spotId, generation: 2n },
    targetNodeRid: 'node-b',
    storeVersion: 'store-v2'
  };
  runtime.rememberSpotRoute(oldDirect);
  runtime.rememberSpotRoute(newDirect);

  const oldIntent: ServiceInstanceRouteFence = {
    targetNodeRid: 'node-b',
    targetNodeGeneration: 3n,
    targetSpotId: oldDirect.spot.spotId,
    objectGeneration: 1n,
    ownerId: 'node-a',
    authorityOwnerGeneration: 1n,
    leaseGeneration: 1n,
    storeVersion: 'store-v1'
  };
  const newIntent: ServiceInstanceRouteFence = {
    ...oldIntent,
    objectGeneration: 2n,
    ownerId: 'node-b',
    storeVersion: 'store-v2'
  };
  runtime.registerInstanceIntent('TenantWorker', oldIntent);
  runtime.registerInstanceIntent('TenantWorker', newIntent);

  // Cleanup from the closed generation must not remove its successor.
  runtime.forgetSpotRoute(
    oldDirect.spot,
    oldDirect.authorityOwnerGeneration,
    oldDirect.storeVersion
  );
  runtime.forgetInstanceIntent(
    oldIntent.targetSpotId,
    oldIntent.objectGeneration,
    oldIntent.authorityOwnerGeneration,
    oldIntent.storeVersion
  );

  assert.deepEqual(runtime[inspectRuntime]().directSpotRoute(newDirect.spot.spotId), newDirect);
  assert.deepEqual(runtime[inspectRuntime]().instanceRoute(newIntent.targetSpotId), newIntent);
  const observed = runtime[inspectRuntime]();
  assert.ok(Object.isFrozen(observed));
  assert.ok(Object.isFrozen(observed.instanceRoute(newIntent.targetSpotId)));
  assert.ok(Object.isFrozen(observed.directSpotRoute(newDirect.spot.spotId)?.spot));

  assert.throws(
    () =>
      runtime.rememberSpotRoute({
        ...newDirect,
        targetNodeRid: 'node-c',
        storeVersion: 'store-invalid'
      }),
    ServiceStaleGenerationError
  );
  assert.throws(
    () =>
      runtime.registerInstanceIntent('TenantWorker', {
        ...newIntent,
        ownerId: 'node-c',
        storeVersion: 'store-invalid'
      }),
    ServiceStaleGenerationError
  );

  // Location runtime §5.1: a token replacement keeps the object and its owner. The routes follow
  // the newer lease, and a late projection of the older one does not take them back.
  const replacedDirect = { ...newDirect, ownerLeaseGeneration: 2n, storeVersion: 'store-v3' };
  const replacedIntent = { ...newIntent, leaseGeneration: 2n, storeVersion: 'store-v3' };
  for (const [direct, intent] of [
    [replacedDirect, replacedIntent],
    [newDirect, newIntent]
  ] as const) {
    runtime.rememberSpotRoute(direct);
    runtime.registerInstanceIntent('TenantWorker', intent);
    assert.deepEqual(
      runtime[inspectRuntime]().directSpotRoute(newDirect.spot.spotId),
      replacedDirect
    );
    assert.deepEqual(
      runtime[inspectRuntime]().instanceRoute(newIntent.targetSpotId),
      replacedIntent
    );
  }
  runtime.close();
});

test('a token replacement refreshes only the bindings of that exact Session owner lifecycle', () => {
  const registry = new ServiceStatefulRegistry('node-a', 1n);
  const actor = registry.createActor('actor-a');
  const binding = registry.installSessionBinding({
    actor: actor.ref,
    sessionRid: 'session-a',
    sessionOwnerNodeRid: 'node-session',
    sessionOwnerNodeGeneration: 3n,
    sessionOwnerId: 'session-host',
    sessionOwnerLeaseGeneration: 4n,
    bindingGeneration: 1n,
    membershipEpoch: actor.membershipEpoch
  });
  const owner = {
    rid: 'node-session' as never,
    lifecycleGeneration: 3n,
    ownerId: 'session-host',
    leaseGeneration: 9n
  };
  for (const other of [
    { ...owner, rid: 'node-other' as never },
    { ...owner, lifecycleGeneration: 5n },
    { ...owner, ownerId: 'other-host' },
    { ...owner, leaseGeneration: 3n }
  ]) {
    registry.refreshSessionOwnerLeases([other]);
    assert.equal(registry.binding(actor.ref), binding);
  }
  registry.refreshSessionOwnerLeases([owner]);
  assert.deepEqual(registry.binding(actor.ref), { ...binding, sessionOwnerLeaseGeneration: 9n });
});

test('a Ready Instance terminal forgets its route after local close releases authority', async () => {
  const raw = {
    topology: { peer: () => undefined },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress() {},
    sendService: () => true
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-b', 3n);
  const route: ServiceInstanceRouteFence = {
    targetNodeRid: 'node-b',
    targetNodeGeneration: 3n,
    targetSpotId: 'tenant:closed-ready',
    objectGeneration: 2n,
    ownerId: 'node-b',
    authorityOwnerGeneration: 4n,
    leaseGeneration: 1n,
    storeVersion: 'store-v2'
  };
  runtime.activateInstanceSpot(
    route.targetSpotId,
    'TenantWorker',
    route.objectGeneration,
    route.authorityOwnerGeneration
  );
  runtime.registerInstanceIntent('TenantWorker', route);
  runtime.rememberSpotRoute({
    spot: { spotId: route.targetSpotId, generation: route.objectGeneration },
    targetNodeRid: route.targetNodeRid,
    targetNodeGeneration: route.targetNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.leaseGeneration,
    storeVersion: route.storeVersion
  });
  runtime.registerInstanceApplicationLifecycle({
    isMaterialized: () => true,
    materialize: async () => undefined,
    discard: async () => undefined,
    beginTerminal: () => undefined,
    completeTerminal: async () => true
  });

  const terminal = (
    runtime as unknown as {
      instanceApplicationTerminalCompletion(target: {
        targetSpotId: string;
        stableType: string;
        objectGeneration: bigint;
      }): () => Promise<void>;
    }
  ).instanceApplicationTerminalCompletion({
    targetSpotId: route.targetSpotId,
    stableType: 'TenantWorker',
    objectGeneration: route.objectGeneration
  });
  await terminal();

  assert.equal(runtime.instanceSpotApplicationTarget(route.targetSpotId), undefined);
  assert.equal(runtime.registry.spot(route.targetSpotId), undefined);
  runtime.close();
});

test('Instance Close removes a stale Ready target without removing a newer generation', () => {
  const raw = {
    topology: { peer: () => undefined },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved: () => () => {},
    setServiceIngress() {},
    sendService: () => true
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-b', 3n);
  const route: ServiceInstanceRouteFence = {
    targetNodeRid: 'node-b',
    targetNodeGeneration: 3n,
    targetSpotId: 'tenant:closed-after-terminal',
    objectGeneration: 8n,
    ownerId: 'node-b',
    authorityOwnerGeneration: 4n,
    leaseGeneration: 1n,
    storeVersion: 'store-v8'
  };
  const closed = runtime as ServiceStatefulRuntime & {
    completeClosedInstance(spotId: string, objectGeneration: bigint): void;
  };
  runtime.activateInstanceSpot(route.targetSpotId, 'TenantWorker', 8n, 4n);
  runtime.registerInstanceIntent('TenantWorker', route);
  assert.deepEqual(runtime.instanceSpotApplicationTarget(route.targetSpotId), {
    stableType: 'TenantWorker',
    objectGeneration: 8n
  });

  closed.completeClosedInstance(route.targetSpotId, 8n);
  assert.equal(runtime.instanceSpotApplicationTarget(route.targetSpotId), undefined);
  assert.equal(runtime.registry.spot(route.targetSpotId), undefined);

  const successor = { ...route, objectGeneration: 9n, storeVersion: 'store-v9' };
  runtime.activateInstanceSpot(route.targetSpotId, 'TenantWorker', 9n, 4n);
  runtime.registerInstanceIntent('TenantWorker', successor);
  closed.completeClosedInstance(route.targetSpotId, 8n);
  assert.equal(runtime.instanceSpotApplicationTarget(route.targetSpotId)?.objectGeneration, 9n);
  runtime.close();
});

test('Instance Close without an intent or generation leaves stateful cleanup empty', () => {
  const raw = {
    topology: { peer: () => undefined },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved: () => () => {},
    setServiceIngress() {},
    sendService: () => true
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-b', 3n);
  assert.doesNotThrow(() =>
    runtime.completeClosedInstance('tenant:untracked', undefined as unknown as bigint)
  );
  runtime.close();
});

test('direct Spot ingress accepts a prior incarnation route for the current Ready object', async () => {
  let ingress: ((record: TestIngressRecord) => unknown) | undefined;
  const admitted: unknown[] = [];
  const raw = {
    mailbox: {
      tryEnqueue(record: unknown) {
        admitted.push(record);
        return true;
      }
    },
    topology: {
      peer: () => undefined
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
  runtime.restoreSpotAuthority('room', 'user_spot', 'Room', 9n, 13n);
  const current = {
    spot: { spotId: 'room', generation: 9n },
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 13n,
    ownerLeaseGeneration: 17n,
    storeVersion: 'store-v9'
  };
  runtime.rememberSpotRoute(current);
  const previous = {
    ...current,
    spot: { spotId: 'room', generation: 6n },
    storeVersion: 'store-v6'
  };
  const payload = encodeApplicationPayload({
    packetName: 'CurrentObject',
    contentType: 'application/octet-stream',
    payload: Buffer.from('payload')
  });
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.spotSend,

      sourceRoutingId: 'source',
      parts: [encodeSpotHeader('spotSend', 'source-spot', previous), payload]
    }),
    'application'
  );
  assert.equal(admitted.length, 1);
  runtime.close();
});

test('direct Spot application admission accepts a StoreVersion-only authority advance', async () => {
  for (const operationKind of ['send', 'request'] as const) {
    let ingress: ((record: TestIngressRecord) => unknown) | undefined;
    const admitted: unknown[] = [];
    const replies: Buffer[][] = [];
    const raw = {
      mailbox: {
        tryEnqueue(record: unknown) {
          admitted.push(record);
          return true;
        }
      },
      topology: {
        peer: () => undefined
      },
      observePeerRoute: () => ({ generation: 1n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved() {
        return () => {};
      },
      setServiceIngress(handler: typeof ingress) {
        ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
      },
      replyService(_record: unknown, parts: readonly Buffer[]) {
        replies.push([...parts]);
      }
    } as unknown as RawServiceMeshRuntime;
    const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
    runtime.restoreSpotAuthority('room', 'user_spot', 'Room', 9n, 13n);
    const current = {
      spot: { spotId: 'room', generation: 9n },
      targetNodeRid: 'node-a',
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: 13n,
      ownerLeaseGeneration: 17n,
      storeVersion: 'store-v9'
    };
    runtime.rememberSpotRoute(current);
    const cached = { ...current, storeVersion: 'store-v8' };
    const payload = encodeApplicationPayload({
      packetName: 'CurrentObject',
      contentType: 'application/octet-stream',
      payload: Buffer.from('payload')
    });
    const request = operationKind === 'request';
    assert.equal(
      await ingress?.({
        command: request ? M6bServiceWireCommand.spotRequest : M6bServiceWireCommand.spotSend,

        sourceRoutingId: 'source',
        ...(request
          ? {
              sourceRoute: Buffer.from('reply-route'),
              requestSequence: 1n
            }
          : {}),
        parts: [
          encodeSpotHeader(
            request ? 'spotRequest' : 'spotSend',
            'source-spot',
            cached,
            request ? 7n : undefined
          ),
          payload
        ]
      }),
      'application'
    );
    assert.equal(admitted.length, 1);
    assert.equal(replies.length, 0);
    runtime.close();
  }
});

test('direct Spot request maps an owner fence mismatch to Unavailable', async () => {
  let ingress: ((record: TestIngressRecord) => unknown) | undefined;
  const replies: Buffer[][] = [];
  const raw = {
    mailbox: {
      tryEnqueue: () => true
    },
    topology: {
      peer: () => undefined
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    },
    replyService(_record: unknown, parts: readonly Buffer[]) {
      replies.push([...parts]);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
  runtime.restoreSpotAuthority('room', 'user_spot', 'Room', 9n, 13n);
  const route = {
    spot: { spotId: 'room', generation: 9n },
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 13n,
    ownerLeaseGeneration: 17n,
    storeVersion: 'store-v9'
  };
  runtime.rememberSpotRoute(route);
  const payload = encodeApplicationPayload({
    packetName: 'Ping',
    contentType: 'application/octet-stream',
    payload: Buffer.from('payload')
  });
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.spotRequest,

      sourceRoutingId: 'caller',
      sourceRoute: Buffer.from('reply-route'),
      requestSequence: 1n,
      parts: [
        encodeSpotHeader(
          'spotRequest',
          'source-spot',
          {
            ...route,
            ownerLeaseGeneration: route.ownerLeaseGeneration + 1n
          },
          7n
        ),
        payload
      ]
    }),
    'infrastructure'
  );
  assert.equal(replies.length, 1);
  assert.deepEqual(decodeStatefulReply(replies[0]![0]!, 7n, 'spotRequest'), {
    correlation: 7n,
    terminalResult: RequestResult.Conflict,
    failureCode: code.spotMoving
  });
  runtime.close();
});

const spotCloseFixture = JSON.parse(
  readFileSync('../../runtime/conformance/spot-close-v1.json', 'utf8')
);
for (const scenario of spotCloseFixture.readyRouteCases) {
  for (const instanceIntent of scenario.given.instanceIntent) {
    test(`shared Ready route ${scenario.name} (instanceIntent=${instanceIntent})`, async () => {
      const current: ServiceInstanceRouteFence = {
        targetNodeRid: 'node-a',
        targetNodeGeneration: 3n,
        targetSpotId: 'close-room',
        objectGeneration: 9n,
        ownerId: 'owner-a',
        authorityOwnerGeneration: 13n,
        leaseGeneration: 17n,
        storeVersion: 'store-v9'
      };
      assert.equal(scenario.given.ownerFence, 'mismatch');
      const harness = readyInstanceIngressHarness(
        scenario.given.authority === 'Ready' ? current : undefined
      );
      const diagnostics: string[] = [];
      harness.runtime.setDispatchErrorReporter(
        {
          captureEnabled: () => true,
          report: (event: {
            readonly error?: unknown;
            readonly surface: string;
            readonly reason: string;
          }) => {
            assert.ok(event.error instanceof ZLinkFrameworkException);
            diagnostics.push(ZLinkFrameworkErrorKind[event.error.kind]);
            assert.equal(event.surface, scenario.expect.surface);
            assert.equal(event.reason, scenario.expect.reason);
          }
        } as unknown as import('../../packages/framework/src/runtime/channels/dispatch-error-reporter').ZLinkDispatchErrorReporter,
        'mesh'
      );
      // The caller still holds the Ready route it cached before the owner
      // fence changed; the owner refuses it before admission.
      const cachedFence = {
        ...current,
        authorityOwnerGeneration: current.authorityOwnerGeneration + 1n
      };
      try {
        const kind = scenario.given.messageKind as 'request' | 'send';
        if (kind === 'request') {
          const outcome = await requestThroughCachedReadyRoute(
            harness,
            cachedFence,
            scenario.given.authority === 'Ready' ? current : undefined,
            instanceIntent
          );
          assert.equal(harness.replies.length, 1);
          const reply = decodeStatefulReply(harness.replies[0]![0]!, 2n, 'instanceSpotRequest');
          assert.equal(reply.failureCode, code.spotMoving);
          assert.equal(outcome.terminal, scenario.expect.messageTerminal);
          assert.equal(outcome.terminalCount, scenario.expect.messageTerminalCount);
          assert.equal(
            harness.queued.length + outcome.coldActivations,
            scenario.expect.handlerCalls
          );
          assert.equal(
            harness.factoryCalls() + outcome.coldActivations,
            scenario.expect.factoryCalls
          );
          assert.equal(
            harness.missingPlacementCalls() + outcome.coldActivations,
            scenario.expect.missingPlacementCalls
          );
          return;
        }
        const ingressResult = await harness.ingress(
          harness.request(cachedFence, kind, instanceIntent)
        );
        assert.equal(ingressResult, 'protocolError');
        assert.deepEqual(diagnostics, scenario.expect.diagnostics);
        assert.equal(harness.replies.length, 0);
        assert.equal(harness.queued.length, scenario.expect.handlerCalls);
        assert.equal(harness.factoryCalls(), scenario.expect.factoryCalls);
        assert.equal(harness.missingPlacementCalls(), scenario.expect.missingPlacementCalls);
      } finally {
        harness.runtime.close();
      }
    });
  }
}

// Drives one public Instance Spot request from a caller holding `cachedFence`
// through the owner's Ready ingress. After the owner's refusal the caller reads
// authority once: `authority` is the current Ready fence, or undefined when
// Close released it. A cold placement stands for one Missing activation, which
// the Missing Instance tests cover; here it counts as one factory and one
// handler call on the new incarnation.
async function requestThroughCachedReadyRoute(
  harness: ReturnType<typeof readyInstanceIngressHarness>,
  cachedFence: ServiceInstanceRouteFence,
  authority: ServiceInstanceRouteFence | undefined,
  instanceIntent: boolean
): Promise<{
  readonly terminal: string;
  readonly terminalCount: number;
  readonly coldActivations: number;
}> {
  const routeTarget = (fence: ServiceInstanceRouteFence) => ({
    routerChannelId: 'mesh',
    targetNodeRid: fence.targetNodeRid,
    spotId: fence.targetSpotId,
    spotKind: ZLinkSpotKind.Instance,
    stableType: 'TenantWorker',
    targetSpotGeneration: fence.objectGeneration,
    targetNodeGeneration: fence.targetNodeGeneration,
    authorityOwnerGeneration: fence.authorityOwnerGeneration,
    targetOwnerId: fence.ownerId,
    ownerLeaseGeneration: fence.leaseGeneration,
    authorityStoreVersion: fence.storeVersion
  });
  let invalidated = false;
  let ownerIngress: Promise<unknown> | undefined;
  let coldActivations = 0;
  let coldReply: Message[] = [];
  const node = {
    requestInstanceSpot(
      fence: ServiceInstanceRouteFence,
      _parts: unknown,
      _timeoutMs?: number,
      _source?: string,
      _metadata?: ReadonlyMap<string, string>,
      intent?: boolean
    ) {
      ownerIngress = Promise.resolve(
        harness.ingress(harness.request(fence, 'request', intent === true))
      );
      return 2n;
    },
    instanceSpotPlacementTypes: () => ['TenantWorker'],
    selectObjectPlacement: () => ({
      kind: 'selected',
      target: { targetNodeRid: 'node-b', targetNodeGeneration: 4n, descriptorVersion: '1' }
    }),
    requestToMissingInstanceSpot(_target: unknown, parts: readonly ZLinkBackendMessageLike[]) {
      coldActivations += 1;
      coldReply = encodeChannelReplyParts(
        decodeChannelEnvelope(parts.map(toBindingMessage)).header,
        'new-incarnation'
      ).map(toBindingMessage);
      return { high: 9n, low: 1n };
    }
  } as unknown as ZLinkBackendMeshNode;
  const ownerCompletions = {
    async submit(
      submit: () => unknown,
      _signal: AbortSignal | undefined,
      requestOperation: OperationHandle<unknown>,
      receiver: OperationObserver<unknown, unknown>
    ) {
      try {
        submit();
        await ownerIngress;
        const reply = decodeStatefulReply(harness.replies[0]![0]!, 2n, 'instanceSpotRequest');
        const completion = {
          terminalResult: reply.terminalResult,
          failureCode: reply.failureCode,
          operationKind: 39,
          kindData: null,
          parts: []
        };
        receiver.operationCompleted(requestOperation.id, completion, undefined);
      } catch (error) {
        receiver.operationFailed(requestOperation.id, error, undefined);
      }
    }
  };
  const coldCompletions = {
    async submit(submit: () => unknown) {
      submit();
      return {
        terminalResult: RequestResult.Ok,
        failureCode: 0,
        operationKind: 39,
        kindData: null,
        parts: coldReply
      };
    }
  };
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        if (!invalidated) return routeTarget(cachedFence);
        if (authority !== undefined) return routeTarget(authority);
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          'Close released the Instance authority.'
        );
      },
      invalidate() {
        invalidated = true;
      }
    }),
    routed: new ZLinkRuntimeRouteTransport(
      () => undefined,
      undefined,
      () => ({
        meshNode: () => node,
        meshCompletionTable: () => ownerCompletions as never
      })
    ),
    meshNames: () => ['mesh'],
    meshNode: () => node,
    completions: () => coldCompletions as never,
    defaultRequestTimeoutMs: 1_000
  });
  class ReadyInstanceApplication {}
  try {
    const reply = await address.requestToSpotAddress(
      cachedFence.targetSpotId,
      new ReadyInstanceApplication(),
      { instanceSpot: instanceIntent, instanceSpotType: 'TenantWorker' }
    );
    assert.equal(reply, 'new-incarnation');
    return { terminal: 'reply', terminalCount: 1, coldActivations };
  } catch (error) {
    assert.ok(error instanceof ZLinkFrameworkException);
    return { terminal: ZLinkFrameworkErrorKind[error.kind], terminalCount: 1, coldActivations };
  }
}

test('Ready Instance application admission uses the current same-owner incarnation', async () => {
  const current: ServiceInstanceRouteFence = {
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    targetSpotId: 'tenant-logical-target',
    objectGeneration: 9n,
    ownerId: 'owner-a',
    authorityOwnerGeneration: 13n,
    leaseGeneration: 17n,
    storeVersion: 'store-v9'
  };
  const harness = readyInstanceIngressHarness(current);
  const previous = {
    ...current,
    objectGeneration: 6n,
    authorityOwnerGeneration: 11n,
    storeVersion: 'store-v6'
  };

  assert.equal(await harness.ingress(harness.request(previous, 'send')), 'application');
  assert.equal(harness.queued.length, 1);
  assert.deepEqual(
    (
      harness.queued[0] as {
        readonly stateful: { readonly targetSpot: { readonly generation: bigint } };
      }
    ).stateful.targetSpot,
    { spotId: current.targetSpotId, generation: current.objectGeneration }
  );
  harness.runtime.close();
});

test('Ready Instance admission repairs a local projection published after authority commit', async () => {
  const current: ServiceInstanceRouteFence = {
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    targetSpotId: 'tenant-ready-publication-race',
    objectGeneration: 9n,
    ownerId: 'owner-a',
    authorityOwnerGeneration: 13n,
    leaseGeneration: 17n,
    storeVersion: 'store-v9'
  };
  const harness = readyInstanceIngressHarness(current, false);

  assert.equal(await harness.ingress(harness.request(current, 'request')), 'application');
  assert.equal(harness.queued.length, 1);
  assert.equal(harness.replies.length, 0);
  harness.runtime.close();
});

test('Ready Instance application admission preserves generation and owner error categories', async () => {
  const current: ServiceInstanceRouteFence = {
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    targetSpotId: 'tenant-error-category',
    objectGeneration: 9n,
    ownerId: 'owner-a',
    authorityOwnerGeneration: 13n,
    leaseGeneration: 17n,
    storeVersion: 'store-v9'
  };

  const generationHarness = readyInstanceIngressHarness(current);
  const generationReply = {
    ...current,
    objectGeneration: 10n
  };
  assert.equal(
    await generationHarness.ingress(generationHarness.request(generationReply, 'request')),
    'infrastructure'
  );
  assert.equal(generationHarness.replies.length, 1);
  const staleReply = decodeStatefulReply(
    generationHarness.replies[0]![0]!,
    2n,
    'instanceSpotRequest'
  );
  assert.deepEqual(staleReply, {
    correlation: 2n,
    terminalResult: RequestResult.Conflict,
    failureCode: code.spotGenerationStale
  });
  generationHarness.runtime.close();

  const ownerHarness = readyInstanceIngressHarness(current);
  const moved = {
    ...current,
    objectGeneration: 8n,
    ownerId: 'owner-b'
  };
  assert.equal(
    await ownerHarness.ingress(ownerHarness.request(moved, 'request')),
    'infrastructure'
  );
  const movedReply = decodeStatefulReply(ownerHarness.replies[0]![0]!, 2n, 'instanceSpotRequest');
  assert.deepEqual(movedReply, {
    correlation: 2n,
    terminalResult: RequestResult.Conflict,
    failureCode: code.spotMoving
  });
  ownerHarness.runtime.close();

  const missingHarness = readyInstanceIngressHarness();
  assert.equal(
    await missingHarness.ingress(
      missingHarness.request({ ...current, objectGeneration: 1n }, 'request')
    ),
    'infrastructure'
  );
  const missingReply = decodeStatefulReply(
    missingHarness.replies[0]![0]!,
    2n,
    'instanceSpotRequest'
  );
  assert.deepEqual(missingReply, {
    correlation: 2n,
    terminalResult: RequestResult.Conflict,
    failureCode: code.spotMoving
  });
  missingHarness.runtime.close();

  const storeHarness = readyInstanceIngressHarness(current);
  const storeMismatch = { ...current, storeVersion: 'store-v8' };
  assert.equal(
    await storeHarness.ingress(storeHarness.request(storeMismatch, 'request')),
    'application'
  );
  assert.equal(storeHarness.queued.length, 1);
  assert.equal(storeHarness.replies.length, 0);
  storeHarness.runtime.close();
});

test('remote Entry Spot actor join derives the well-known node route fence', async () => {
  const requests: Array<{
    readonly target: string;
    readonly header: ReturnType<typeof decodeStatefulHeader>;
  }> = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'entry-node' ? { descriptor: { lifecycleGeneration: 7n } } : undefined
    },
    peerLifecycleGeneration(this: RawServiceMeshRuntime, nodeRid: string) {
      return this.topology.peer(nodeRid)?.descriptor.lifecycleGeneration;
    },
    mailbox: {
      tryEnqueue: () => true
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: () => {},
    async requestService(target: string, parts: readonly Buffer[]) {
      const header = decodeStatefulHeader(parts[0]!);
      requests.push({ target, header });
      assert.equal(header.kind, 'actorJoin');
      if (header.kind !== 'actorJoin') throw new Error('expected actor join header');
      return [
        encodeStatefulReply(header.correlation, RequestResult.Ok, 0, {
          kind: 'actorJoin',
          joinResult: 0,
          spot: { spotId: 'entry-node', generation: 7n },
          membershipEpoch: 2n,
          receiveChunkLimitBytes: 32 * 1024
        })
      ];
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = withTestSessionOwners(new ServiceStatefulRuntime(raw, 'actor-node', 3n));
  const actor = runtime.createActor('remote-entry-actor').ref;

  const result = await runtime.joinActorEntrySpot(actor, 'entry-node', undefined, 1_000).promise;

  assert.equal(result.terminalResult, RequestResult.Ok);
  assert.equal(requests.length, 1);
  assert.equal(requests[0]!.target, 'entry-node');
  assert.equal(requests[0]!.header.kind, 'actorJoin');
  if (requests[0]!.header.kind === 'actorJoin') {
    assert.equal(requests[0]!.header.entry, true);
    assert.deepEqual(requests[0]!.header.target, {
      spot: { spotId: 'entry-node', generation: 7n },
      targetNodeRid: 'entry-node',
      targetNodeGeneration: 7n,
      authorityOwnerGeneration: 7n,
      ownerLeaseGeneration: 7n
    });
  }
  runtime.close();
});

test('Spot Message Follow holds ingress, relays with the committed fence, and restores on abort', async () => {
  let ingress: ((record: TestIngressRecord) => unknown) | undefined;
  const relayed: Array<{ readonly target: string; readonly parts: readonly Buffer[] }> = [];
  const restored: unknown[] = [];
  const replies: Buffer[][] = [];
  const operations = new OperationRegistry<readonly Uint8Array[]>();
  const raw = {
    beginInfrastructureRequest(timeoutMs: number) {
      return operations.register(timeoutMs);
    },
    mailbox: {
      tryEnqueue(record: unknown) {
        restored.push(record);
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    },
    sendService(target: string, parts: readonly Buffer[]) {
      relayed.push({ target, parts });
      return true;
    },
    async requestService(_target: string, _parts: readonly Buffer[]) {
      return [encodeStatefulReply(91n, RequestResult.Ok, 0)];
    },
    replyService(_record: unknown, parts: readonly Buffer[]) {
      replies.push([...parts]);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
  runtime.restoreSpotAuthority('room', 'user_spot', 'Room', 5n, 7n);
  const source = {
    spot: { spotId: 'room', generation: 5n },
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 7n,
    ownerLeaseGeneration: 3n,
    storeVersion: 'source-v1'
  };
  runtime.rememberSpotRoute(source);
  const payload = encodeApplicationPayload({
    packetName: 'Move',
    contentType: 'application/octet-stream',
    payload: Buffer.from('payload')
  });
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.spotSend,

      sourceRoutingId: 'caller',
      parts: [
        encodeSpotHeader('spotSend', 'source-spot', {
          ...source,
          ownerLeaseGeneration: source.ownerLeaseGeneration + 1n
        }),
        payload
      ]
    }),
    'protocolError'
  );
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.spotSend,

      sourceRoutingId: 'caller',
      parts: [
        encodeSpotHeader('spotSend', 'source-spot', {
          ...source,
          storeVersion: 'stale-store-version'
        }),
        payload
      ]
    }),
    'application'
  );
  const seal = runtime.sealSpotMessageFollowIngress(source);
  assert.ok(seal);
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.spotSend,

      sourceRoutingId: 'caller',
      parts: [encodeSpotHeader('spotSend', 'source-spot', source), payload]
    }),
    'application'
  );
  assert.equal(relayed.length, 0);

  const target = {
    spot: source.spot,
    targetNodeRid: 'node-b',
    targetNodeGeneration: 9n,
    authorityOwnerGeneration: 8n,
    ownerLeaseGeneration: 4n,
    storeVersion: 'target-v1'
  };
  assert.equal(await runtime.commitSpotMessageFollowIngress(seal, target, 30_000), true);
  assert.equal(runtime[inspectRuntime]().directSpotRoute('room'), undefined);
  assert.equal(relayed.length, 2);
  const relayedHeader = decodeStatefulHeader(
    relayed.find((record) => record.target === 'node-b')!.parts[0]!
  );
  assert.equal(relayedHeader.kind, 'spotSend');
  if (relayedHeader.kind === 'spotSend') {
    assert.deepEqual(relayedHeader.target, {
      spot: target.spot,
      targetNodeRid: target.targetNodeRid,
      targetNodeGeneration: target.targetNodeGeneration,
      authorityOwnerGeneration: target.authorityOwnerGeneration,
      ownerLeaseGeneration: target.ownerLeaseGeneration
    });
    assert.equal(relayedHeader.sourceSpotId, 'source-spot');
    assert.equal(relayedHeader.messageFollowHopCount, 1);
  }
  const sendFollow = decodeStatefulHeader(
    relayed.find((record) => record.target === 'caller')!.parts[0]!
  );
  assert.equal(sendFollow.kind, 'messageFollow');
  if (sendFollow.kind === 'messageFollow') {
    assert.deepEqual(sendFollow.source, {
      kind: 'spot',
      spot: source.spot,
      targetNodeRid: source.targetNodeRid,
      targetNodeGeneration: source.targetNodeGeneration,
      authorityOwnerGeneration: source.authorityOwnerGeneration,
      ownerLeaseGeneration: source.ownerLeaseGeneration
    });
    assert.deepEqual(sendFollow.target, {
      kind: 'spot',
      spot: target.spot,
      targetNodeRid: target.targetNodeRid,
      targetNodeGeneration: target.targetNodeGeneration,
      authorityOwnerGeneration: target.authorityOwnerGeneration,
      ownerLeaseGeneration: target.ownerLeaseGeneration
    });
    assert.equal(sendFollow.queuedMessages, 1);
    assert.equal(sendFollow.originalOperation.low, 1n);
    assert.equal(sendFollow.originalReplyRouteId, 0n);
  }
  const callerFollowCount = relayed.filter((record) => record.target === 'caller').length;

  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.spotRequest,

      sourceRoutingId: 'caller',
      sourceRoute: Buffer.from('reply-route'),
      requestSequence: 17n,
      parts: [encodeSpotHeader('spotRequest', 'source-spot', source, 91n), payload]
    }),
    'application'
  );
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(replies.length, 1);
  assert.deepEqual(decodeStatefulReply(replies[0]![0]!, 91n, 'spotRequest'), {
    correlation: 91n,
    terminalResult: RequestResult.Ok,
    failureCode: 0
  });
  assert.equal(
    relayed.filter((record) => record.target === 'caller').length,
    callerFollowCount,
    'the exact source/target route sends one Message Follow notification'
  );

  runtime.restoreSpotAuthority('abort-room', 'user_spot', 'Room', 6n, 11n);
  const abortSource = {
    spot: { spotId: 'abort-room', generation: 6n },
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 11n,
    ownerLeaseGeneration: 3n,
    storeVersion: 'abort-v1'
  };
  runtime.rememberSpotRoute(abortSource);
  const abortSeal = runtime.sealSpotMessageFollowIngress(abortSource);
  assert.ok(abortSeal);
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.spotSend,

      sourceRoutingId: 'caller',
      parts: [encodeSpotHeader('spotSend', 'source-spot', abortSource), payload]
    }),
    'application'
  );
  assert.equal(runtime.abortSpotMessageFollowIngress(abortSeal), true);
  assert.equal(restored.length, 2);
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.spotSend,

      sourceRoutingId: 'caller',
      parts: [encodeSpotHeader('spotSend', 'source-spot', abortSource), payload]
    }),
    'application',
    'the next local message is admitted immediately after rollback'
  );

  const restoredBeforeChained = restored.length;
  runtime.restoreSpotAuthority('chained-room', 'user_spot', 'Room', 9n, 13n);
  const chainedSource = {
    ...source,
    spot: { spotId: 'chained-room', generation: 9n },
    authorityOwnerGeneration: 13n
  };
  runtime.rememberSpotRoute(chainedSource);
  const chainedSeal = runtime.sealSpotMessageFollowIngress(chainedSource);
  assert.ok(chainedSeal);
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.spotRequest,

      sourceRoutingId: 'caller',
      sourceRoute: Buffer.from('reply-route'),
      requestSequence: 18n,
      parts: [encodeSpotHeader('spotRequest', 'source-spot', chainedSource, 92n), payload]
    }),
    'application'
  );
  const relayCount = relayed.length;
  assert.equal(await runtime.commitSpotMessageFollowIngress(chainedSeal, null, 30_000), true);
  assert.equal(runtime[inspectRuntime]().directSpotRoute('chained-room'), undefined);
  assert.equal(
    await runtime.commitSpotMessageFollowIngress(chainedSeal, null, 30_000),
    false,
    'the seal is consumed once'
  );
  assert.equal(relayed.length, relayCount, 'a chained commit sends no Follow');
  assert.equal(
    restored.length,
    restoredBeforeChained,
    'a chained commit never restores ingress to the source'
  );
  assert.equal(replies.length, 2);
  assert.equal(
    decodeStatefulReply(replies[1]![0]!, 92n, 'spotRequest').failureCode,
    ServiceWireFrameworkErrorCode.actorLocationStale
  );
  runtime.close();
});

test('confirmed Preserve publishes the affected Instance fence before local rollback admission', async () => {
  let ingress: ((record: TestIngressRecord) => unknown) | undefined;
  const raw = {
    topology: {},
    mailbox: { tryEnqueue: () => true },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    }
  } as unknown as RawServiceMeshRuntime;
  const local = new ServiceStatefulRuntime(raw, 'node-a', 1n);
  const primary = instanceAuthoritySnapshot({
    spotId: 'preserved-room',
    meshName: 'mesh-a',
    nodeRid: 'node-a',
    storeVersion: 'source-v1',
    authorityOwnerGeneration: 7n,
    state: 'ready'
  });
  local.restoreSpotAuthority('preserved-room', 'instance_spot', 'TenantWorker', 11n, 7n);
  const preserved = { ...primary, kind: 'stored' as const, storeVersion: { value: 'source-v2' } };
  const key = encodeAuthorityKey('instance_spot', 'preserved-room').value;
  const relocation = new ZLinkHostServiceRelocationRuntime({
    locationStore: () => ({
      async readAuthority() {
        return primary;
      },
      async readOwnerLease() {
        return {
          kind: 'found',
          token: { ownerId: 'owner-a', leaseGeneration: 5n },
          leaseExpiresAt: new Date(Date.now() + 30_000),
          storeNow: new Date()
        };
      },
      async compareExchangeAuthority() {
        return preserved;
      }
    }),
    meshNode: () => local
  } as never);
  try {
    const settlement = await relocation.settleSourceAuthority(
      {
        aggregateId: 'preserve-local',
        aggregateGeneration: 1n,
        participants: [
          {
            key,
            objectKind: 'instance_spot',
            stableType: 'TenantWorker',
            objectGeneration: 11n,
            authorityOwnerGeneration: 7n,
            applicationState: Buffer.alloc(0),
            boundSessionState: Buffer.alloc(0),
            queuedMessages: [],
            timers: []
          }
        ],
        memberships: []
      },
      primary,
      { ownerId: 'other-owner', ownerLeaseGeneration: 6n } as never,
      () => true,
      undefined
    );
    assert.equal(settlement, 'source');
    assert.equal(
      local[inspectRuntime]().directSpotRoute('preserved-room')?.storeVersion,
      'source-v2'
    );
    assert.equal(
      local[inspectRuntime]().instanceRoute('preserved-room')?.storeVersion,
      'source-v2'
    );
    const route = {
      spot: { spotId: 'preserved-room', generation: 11n },
      targetNodeRid: 'node-a',
      targetNodeGeneration: 1n,
      authorityOwnerGeneration: 7n,
      ownerLeaseGeneration: 5n,
      storeVersion: 'source-v2'
    };
    assert.equal(
      await ingress?.({
        command: M6bServiceWireCommand.spotSend,

        sourceRoutingId: 'caller',
        parts: [
          encodeSpotHeader('spotSend', 'caller-spot', route),
          encodeApplicationPayload({
            packetName: 'AfterRollback',
            contentType: 'application/octet-stream',
            payload: Buffer.alloc(0)
          })
        ]
      }),
      'application'
    );
    // Membership and recovery completion may have advanced only StoreVersion.
    local.rememberSpotRoute({ ...route, storeVersion: 'same-owner-later-version' });
    const intent = local[inspectRuntime]().instanceRoute('preserved-room');
    assert.ok(intent);
    local.registerInstanceIntent('TenantWorker', {
      ...intent,
      storeVersion: 'same-owner-later-version'
    });
    const seal = local.sealSpotMessageFollowIngress(route);
    assert.ok(seal);
    await local.commitSpotMessageFollowIngress(
      seal,
      {
        ...route,
        targetNodeRid: 'node-b',
        targetNodeGeneration: 2n,
        authorityOwnerGeneration: 8n,
        ownerLeaseGeneration: 6n,
        storeVersion: 'target-v3'
      },
      30_000
    );
    assert.equal(local[inspectRuntime]().directSpotRoute('preserved-room'), undefined);
    assert.equal(local[inspectRuntime]().instanceRoute('preserved-room'), undefined);
  } finally {
    local.close();
  }
});

test('Spot Message Follow does not impose a record-count or stored-byte admission bound', async () => {
  let ingress: ((record: TestIngressRecord) => unknown) | undefined;
  const raw = {
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
  runtime.restoreSpotAuthority('room', 'user_spot', 'Room', 5n, 7n);
  const source = {
    spot: { spotId: 'room', generation: 5n },
    targetNodeRid: 'node-a',
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 7n,
    ownerLeaseGeneration: 3n,
    storeVersion: 'source-v1'
  };
  runtime.rememberSpotRoute(source);
  assert.ok(runtime.sealSpotMessageFollowIngress(source));
  const smallPayload = encodeApplicationPayload({
    packetName: 'Held',
    contentType: 'application/octet-stream',
    payload: Buffer.alloc(17 * 1024)
  });
  for (let index = 0; index < 1_025; index += 1) {
    assert.equal(
      await ingress?.({
        command: M6bServiceWireCommand.spotSend,

        sourceRoutingId: 'caller',
        parts: [encodeSpotHeader('spotSend', 'source-spot', source), smallPayload]
      }),
      'application'
    );
  }
  const follow = runtime[inspectRuntime]().spotMessageFollow;
  assert.ok(Object.isFrozen(follow));
  assert.ok(Object.isFrozen(follow[0]));
  const state = follow[0];
  assert.equal(state?.queuedCount, 1_025);
  assert.ok((state?.queuedBytes ?? 0) > 16 * 1024 * 1024);
  runtime.close();
});

test('Instance activation normalizes absent and explicitly empty metadata to absence', async () => {
  const sent: Array<{ readonly target: string; readonly parts: readonly Buffer[] }> = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 7n } })
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: () => {},
    isPeerRouteReady: () => true,
    sendApplication: (target: string, parts: readonly Buffer[]) => {
      sent.push({ target, parts });
      return false;
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'source', 3n);
  const target = {
    targetNodeRid: 'target',
    targetNodeGeneration: 7n,
    targetSpotId: 'room',
    stableType: 'Room',
    targetMeshName: 'mesh',
    descriptorVersion: '1'
  };
  const payload = {
    packetName: 'Open',
    contentType: 'application/octet-stream',
    payload: Buffer.from('open')
  };
  assert.equal(
    await runtime.sendToMissingInstanceSpot(target, payload, BigInt(Date.now() + 1_000)),
    SubmitResult.NotConnected
  );
  assert.equal(
    await runtime.sendToMissingInstanceSpot(
      target,
      payload,
      BigInt(Date.now() + 1_000),
      undefined,
      createServiceMetadata(new Map())
    ),
    SubmitResult.NotConnected
  );
  assert.equal(sent.length, 2);
  for (const { parts } of sent) {
    assert.equal(parts.length, 2);
    const record = decodeRouteMeshIngress(parts, false);
    assert.equal((record.wire.instanceSpot as ServiceWireValue).metadata, undefined);
    assert.deepEqual(record.payload, payload.payload);
    const presentEmpty = encodeServiceRecord('instanceSpot', {
      ...(record.wire.instanceSpot as ServiceWireValue),
      metadata: { items: [] }
    });
    assert.throws(
      () => decodeRouteMeshIngress([presentEmpty, payload.payload], false),
      (error: Error) =>
        error instanceof ServiceWireValidationError && error.rule === 'metadata-entry-total'
    );
  }
  runtime.close();
});

test('stateful sends use outbound admission without a separate readiness probe', async () => {
  const sent: Array<{ readonly target: string; readonly parts: readonly Buffer[] }> = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'retained-peer' ? { descriptor: { lifecycleGeneration: 7n } } : undefined
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: () => {},
    isPeerRouteReady: () => assert.fail('outbound admission owns route readiness'),
    sendApplication: (target: string, parts: readonly Buffer[]) => {
      sent.push({ target, parts });
      return true;
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'source', 3n);
  const actor = {
    nodeRid: 'retained-peer',
    actorId: 'actor-retained-route',
    generation: 5n
  };
  runtime.rememberActorRoute({
    actor,
    targetNodeGeneration: 7n,
    authorityOwnerGeneration: 11n,
    ownerLeaseGeneration: 13n
  });

  const result = await runtime.sendToActor(actor, {
    packetName: 'RetainedRoute',
    contentType: 'application/octet-stream',
    payload: Buffer.from('payload')
  });

  assert.equal(result, SubmitResult.Ok);
  assert.equal(sent.length, 1);
  assert.equal(sent[0]!.target, 'retained-peer');
  runtime.close();
});

test('global Spot and Actor identities fence stale generations and retain stable type', async () => {
  const registry = new ServiceStatefulRegistry('node-a', 4n);
  const entry = registry.createEntrySpot();
  assert.equal(entry.kind, 'entry');
  assert.equal(entry.stableType, 'entry');
  assert.equal(registry.closeSpot(entry.ref), false);
  assert.throws(
    () => registry.restoreSpot({ spotId: 'another-entry', generation: 4n }, 'entry', 'entry', 4n),
    /identity is fixed/
  );
  const spotV1 = registry.createSpot('spot-a', 'user', 'Room');
  assert.equal(spotV1.kind, 'user');
  const instance = registry.createSpot('instance-a', 'instance', 'TenantWorker');
  assert.equal(instance.kind, 'instance');
  assert.equal(registry.closeSpot(instance.ref), true);
  const actorV1 = registry.createActor('actor-a', 'Player', spotV1.ref);
  assert.equal(registry.closeSpot(spotV1.ref), false);
  registry.destroyActor(actorV1.ref);
  assert.equal(registry.closeSpot(spotV1.ref), true);

  const spotV2 = registry.createSpot('spot-a', 'user', 'Room');
  const actorV2 = registry.createActor('actor-a', 'Player', spotV2.ref);
  assert.equal(spotV2.ref.generation, 2n);
  assert.equal(actorV2.ref.generation, 2n);
  assert.throws(() => registry.requireSpot(spotV1.ref), ServiceStaleGenerationError);
  assert.throws(() => registry.requireActor(actorV1.ref), ServiceStaleGenerationError);
  registry.destroyActor(actorV2.ref);
  assert.throws(() => registry.createActor('actor-a', 'Enemy', spotV2.ref), TypeError);
});

test('remote create reservations are idempotent per attempt and fence stale attempts', async () => {
  const target = new ServiceStatefulRegistry('node-target', 2n);
  const first = target.reserve('instanceSpot', 'tenant-42', 'TenantWorker', 10n);
  assert.equal(first.kind, 'reserved');
  if (first.kind !== 'reserved') return;
  const duplicate = target.reserve('instanceSpot', 'tenant-42', 'TenantWorker', 10n);
  assert.deepEqual(duplicate, first);

  const newer = target.reserve('instanceSpot', 'tenant-42', 'TenantWorker', 11n);
  assert.equal(newer.kind, 'reserved');
  if (newer.kind !== 'reserved') return;
  assert.equal(
    target.reserve('instanceSpot', 'tenant-42', 'TenantWorker', 10n).kind,
    'attemptStale'
  );
  assert.throws(() => target.commitReservation(first.reservation), ServiceStaleGenerationError);
  const committed = target.commitReservation(newer.reservation);
  assert.equal('kind' in committed ? committed.kind : undefined, 'instance');
  assert.equal(
    target.reserve('instanceSpot', 'tenant-42', 'OtherWorker', 12n).kind,
    'typeMismatch'
  );
});

test('target-owned Instance activation reserves before factory, commits before one queue admission', async () => {
  const queued: unknown[] = [];
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'source' ? { descriptor: { lifecycleGeneration: 7n } } : undefined
    },
    mailbox: {
      tryEnqueue: (record: unknown) => {
        queued.push(record);
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  const events: string[] = [];
  let committedRoute: ReturnType<ServiceInstanceActivationAuthority['read']> = { kind: 'missing' };
  const authority: ServiceInstanceActivationAuthority = {
    read: () => {
      events.push('read');
      return committedRoute;
    },
    reserve: () => {
      events.push('reserve');
      assert.equal(runtime.registry.spot('tenant-42'), undefined);
      return {
        kind: 'reserved',
        reservation: {
          attempt: 11n,
          authorityOwnerGeneration: 17n,
          token: 'reservation-11'
        }
      };
    },
    commit: (_target, _reservation, spot) => {
      events.push('commit');
      assert.equal(runtime.registry.spot('tenant-42'), spot);
      assert.equal(spot.ref.generation, 11n);
      assert.equal(spot.authorityOwnerGeneration, 17n);
      const committed = {
        kind: 'committed',
        route: {
          targetNodeRid: 'target',
          targetNodeGeneration: 3n,
          targetSpotId: 'tenant-42',
          objectGeneration: spot.ref.generation,
          ownerId: 'target',
          authorityOwnerGeneration: spot.authorityOwnerGeneration,
          leaseGeneration: 1n,
          storeVersion: '12'
        }
      } as const;
      committedRoute = { kind: 'ready', route: committed.route };
      return committed;
    },
    abort: () => {
      assert.fail('successful activation must not abort');
    }
  };
  runtime.registerInstanceActivationAuthority(authority);

  const target = {
    targetNodeRid: 'target',
    targetNodeGeneration: 3n,
    targetSpotId: 'tenant-42',
    stableType: 'TenantWorker',
    targetMeshName: 'mesh',
    descriptorVersion: 'descriptor-5'
  };
  const header = encodeInstanceSpotActivationHeader(
    target,
    7n,
    'source',
    undefined,
    'send',
    { high: 7n, low: 31n },
    BigInt(Date.now() + 10_000)
  );
  const parts = [
    header,
    encodeApplicationPayload({
      packetName: 'FirstMessage',
      contentType: 'application/octet-stream',
      payload: Buffer.from('first')
    })
  ];
  const record = {
    command: M6bServiceWireCommand.instanceSpot,

    sourceRoutingId: 'source',
    parts
  };
  assert.equal(await ingress(record), 'application');
  assert.deepEqual(events, ['read', 'reserve', 'commit']);
  assert.equal(runtime.registry.spot('tenant-42')?.stableType, 'TenantWorker');
  assert.equal(queued.length, 1);

  assert.equal(await ingress(record), 'application');
  assert.deepEqual(events, ['read', 'reserve', 'commit', 'read']);
  assert.equal(queued.length, 1);
  runtime.close();
});

test('durable missing Instance authority discards a materialized orphan before replacing its local projection', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  const queued: unknown[] = [];
  const events: string[] = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 7n } })
    },
    mailbox: {
      tryEnqueue: (record: unknown) => {
        queued.push(record);
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  runtime.restoreSpotAuthority('tenant-orphan', 'instance_spot', 'TenantWorker', 1n, 1n);
  let materialized = true;
  runtime.registerInstanceApplicationLifecycle({
    isMaterialized: (target) => {
      events.push(`check:${target.targetSpotId}`);
      return materialized;
    },
    materialize: (target, generation) => {
      events.push(`materialize:${target.targetSpotId}:${String(generation)}`);
      return Promise.resolve();
    },
    discard: async (target) => {
      events.push(`discard:${target.targetSpotId}`);
      materialized = false;
    },
    beginTerminal: () => undefined,
    completeTerminal: async () => false
  });
  const originalDeadlineUnixMs = BigInt(Date.now() + 10_000);
  const authority: ServiceAsyncInstanceActivationAuthority = {
    read: async () => ({ kind: 'missing' }),
    reserve: async (activation) => {
      assert.equal(activation.deadlineUnixMs, originalDeadlineUnixMs);
      events.push('reserve');
      assert.equal(runtime.registry.spot(activation.target.targetSpotId)?.ref.generation, 1n);
      return {
        kind: 'reserved',
        reservation: {
          attempt: 2n,
          authorityOwnerGeneration: 2n,
          token: 'reservation-orphan'
        }
      };
    },
    resume: async () => assert.fail('Live activation must not resume a startup reservation'),
    commit: async (_target, _reservation, spot, ...deadlines: unknown[]) => {
      events.push('commit');
      assert.equal(typeof deadlines[0], 'bigint');
      assert.equal(deadlines[0], originalDeadlineUnixMs);
      assert.equal(spot.ref.generation, 2n);
      return {
        kind: 'committed',
        route: {
          targetNodeRid: 'target',
          targetNodeGeneration: 3n,
          targetSpotId: 'tenant-orphan',
          objectGeneration: 2n,
          ownerId: 'target',
          authorityOwnerGeneration: 2n,
          leaseGeneration: 1n,
          storeVersion: 'orphan-v2'
        }
      };
    },
    complete: async () => assert.fail('The admitted message has not completed yet'),
    abort: async () => assert.fail('Successful activation must not abort')
  };
  runtime.registerAsyncInstanceActivationAuthority(authority);

  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        encodeInstanceSpotActivationHeader(
          {
            targetNodeRid: 'target',
            targetNodeGeneration: 3n,
            targetSpotId: 'tenant-orphan',
            stableType: 'TenantWorker',
            targetMeshName: 'mesh',
            descriptorVersion: 'descriptor-orphan'
          },
          7n,
          'source',
          undefined,
          'send',
          { high: 7n, low: 45n },
          originalDeadlineUnixMs
        ),
        encodeApplicationPayload({
          packetName: 'FirstMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('first')
        })
      ]
    }),
    'infrastructure'
  );
  await new Promise<void>((resolve) => setImmediate(resolve));

  assert.deepEqual(events, [
    'check:tenant-orphan',
    'discard:tenant-orphan',
    'check:tenant-orphan',
    'reserve',
    'materialize:tenant-orphan:2',
    'commit'
  ]);
  assert.equal(runtime.registry.spot('tenant-orphan')?.ref.generation, 2n);
  assert.equal(queued.length, 1);
  runtime.close();
});

test('Instance activation joins a Creating authority when local materialization is still pending', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  const queued: unknown[] = [];
  const events: string[] = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 7n } })
    },
    mailbox: {
      tryEnqueue: (record: unknown) => {
        queued.push(record);
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  runtime.activateInstanceSpot('tenant-overlap', 'TenantWorker', 4n, 9n);
  runtime.registerInstanceApplicationLifecycle({
    isMaterialized: () => true,
    isMaterializing: () => true,
    materialize: (target, generation) => {
      events.push(`materialize:${target.targetSpotId}:${String(generation)}`);
      return Promise.resolve();
    },
    discard: async () => undefined,
    beginTerminal: () => undefined,
    completeTerminal: async () => false
  });
  runtime.registerAsyncInstanceActivationAuthority({
    read: async () => {
      events.push('read');
      return { kind: 'missing' };
    },
    reserve: async () => {
      events.push('reserve');
      return {
        kind: 'reserved',
        reservation: {
          attempt: 4n,
          authorityOwnerGeneration: 9n,
          token: 'reservation-overlap'
        }
      };
    },
    resume: async () => assert.fail('Live activation must not resume a startup reservation'),
    commit: async (_target, _reservation, spot) => {
      events.push('commit');
      return {
        kind: 'committed',
        route: {
          targetNodeRid: 'target',
          targetNodeGeneration: 3n,
          targetSpotId: 'tenant-overlap',
          objectGeneration: spot.ref.generation,
          ownerId: 'target',
          authorityOwnerGeneration: spot.authorityOwnerGeneration,
          leaseGeneration: 1n,
          storeVersion: 'overlap-v1'
        }
      };
    },
    complete: async () => assert.fail('The admitted message has not completed yet'),
    abort: async () => assert.fail('Successful activation must not abort')
  });

  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        encodeInstanceSpotActivationHeader(
          {
            targetNodeRid: 'target',
            targetNodeGeneration: 3n,
            targetSpotId: 'tenant-overlap',
            stableType: 'TenantWorker',
            targetMeshName: 'mesh',
            descriptorVersion: 'descriptor-overlap'
          },
          7n,
          'source',
          undefined,
          'send',
          { high: 7n, low: 46n },
          BigInt(Date.now() + 10_000)
        ),
        encodeApplicationPayload({
          packetName: 'FirstMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('first')
        })
      ]
    }),
    'infrastructure'
  );
  await new Promise<void>((resolve) => setImmediate(resolve));

  assert.deepEqual(events, ['read', 'reserve', 'materialize:tenant-overlap:4', 'commit']);
  assert.equal(queued.length, 1);
  runtime.close();
});

test('Instance activation joins a Creating authority after local materialization completes', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  const queued: unknown[] = [];
  const events: string[] = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 7n } })
    },
    mailbox: {
      tryEnqueue: (record: unknown) => {
        queued.push(record);
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  runtime.activateInstanceSpot('tenant-creating', 'TenantWorker', 4n, 9n);
  runtime.registerInstanceApplicationLifecycle({
    isMaterialized: () => true,
    isMaterializing: () => false,
    materialize: () => {
      events.push('materialize');
      return Promise.resolve();
    },
    discard: async () => undefined,
    beginTerminal: () => undefined,
    completeTerminal: async () => false
  });
  runtime.registerAsyncInstanceActivationAuthority({
    read: async () => ({
      kind: 'creating',
      objectGeneration: 4n,
      authorityOwnerGeneration: 9n
    }),
    reserve: async () => {
      events.push('reserve');
      return {
        kind: 'reserved',
        reservation: {
          attempt: 4n,
          authorityOwnerGeneration: 9n,
          token: 'reservation-creating'
        }
      };
    },
    resume: async () => assert.fail('Live activation must not resume a startup reservation'),
    commit: async (_target, _reservation, spot) => {
      events.push('commit');
      return {
        kind: 'committed',
        route: {
          targetNodeRid: 'target',
          targetNodeGeneration: 3n,
          targetSpotId: 'tenant-creating',
          objectGeneration: spot.ref.generation,
          ownerId: 'target',
          authorityOwnerGeneration: spot.authorityOwnerGeneration,
          leaseGeneration: 1n,
          storeVersion: 'creating-v1'
        }
      };
    },
    complete: async () => assert.fail('The admitted message has not completed yet'),
    abort: async () => assert.fail('Successful activation must not abort')
  });

  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        encodeInstanceSpotActivationHeader(
          {
            targetNodeRid: 'target',
            targetNodeGeneration: 3n,
            targetSpotId: 'tenant-creating',
            stableType: 'TenantWorker',
            targetMeshName: 'mesh',
            descriptorVersion: 'descriptor-creating'
          },
          7n,
          'source',
          undefined,
          'send',
          { high: 7n, low: 47n },
          BigInt(Date.now() + 10_000)
        ),
        encodeApplicationPayload({
          packetName: 'FirstMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('first')
        })
      ]
    }),
    'infrastructure'
  );
  await new Promise<void>((resolve) => setImmediate(resolve));

  assert.deepEqual(events, ['reserve', 'materialize', 'commit']);
  assert.equal(queued.length, 1);
  runtime.close();
});

test('Ready Instance route rematerializes a missing application before admission', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  const queued: unknown[] = [];
  const events: string[] = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'source' ? { descriptor: { lifecycleGeneration: 7n } } : undefined
    },
    mailbox: {
      tryEnqueue: (record: unknown) => {
        queued.push(record);
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  const route: ServiceInstanceRouteFence = {
    targetNodeRid: 'target',
    targetNodeGeneration: 3n,
    targetSpotId: 'tenant-rematerialize',
    objectGeneration: 4n,
    ownerId: 'target',
    authorityOwnerGeneration: 12n,
    leaseGeneration: 2n,
    storeVersion: 'route-4'
  };
  runtime.registerInstanceIntent('TenantWorker', route);
  runtime.registerInstanceApplicationLifecycle({
    isMaterialized: (target) => {
      events.push(`check:${target.targetSpotId}`);
      return false;
    },
    materialize: (target, generation) => {
      events.push(`materialize:${target.stableType}:${String(generation)}`);
      return Promise.resolve();
    },
    discard: async () => undefined,
    beginTerminal: () => undefined,
    completeTerminal: async () => false
  });

  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        encodeInstanceSpotHeader(route, 7n, 'source', undefined, 'send', { high: 0n, low: 0n }),
        encodeApplicationPayload({
          packetName: 'FirstMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('first')
        })
      ]
    }),
    'infrastructure'
  );
  await new Promise<void>((resolve) => setImmediate(resolve));

  assert.deepEqual(events, ['check:tenant-rematerialize', 'materialize:TenantWorker:4']);
  assert.equal(queued.length, 1);
  assert.equal(runtime.registry.spot('tenant-rematerialize')?.stableType, 'TenantWorker');
  runtime.close();
});

test('Instance activation CAS loser does not invoke the local factory', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 7n } })
    },
    mailbox: { tryEnqueue: () => true },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  runtime.registerInstanceActivationAuthority({
    read: () => ({ kind: 'missing' }),
    reserve: () => {
      throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'Reserve refused');
    },
    commit: () => assert.fail('CAS loser must not commit'),
    abort: () => assert.fail('CAS loser must not abort another owner')
  });
  const header = encodeInstanceSpotActivationHeader(
    {
      targetNodeRid: 'target',
      targetNodeGeneration: 3n,
      targetSpotId: 'tenant-42',
      stableType: 'TenantWorker',
      targetMeshName: 'mesh',
      descriptorVersion: 'descriptor-5'
    },
    7n,
    'source',
    undefined,
    'send',
    { high: 7n, low: 32n },
    BigInt(Date.now() + 10_000)
  );
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        header,
        encodeApplicationPayload({
          packetName: 'FirstMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('first')
        })
      ]
    }),
    'infrastructure'
  );
  assert.equal(runtime.registry.spot('tenant-42'), undefined);
  runtime.close();
});

for (const scenario of [
  { operationKind: 'request', expired: false },
  { operationKind: 'request', expired: true },
  { operationKind: 'send', expired: false }
] as const) {
  test(`cold activation refuses another node Ready authority (${scenario.operationKind}, expired=${scenario.expired})`, async () => {
    let ingress!: (record: {
      readonly command: number;

      readonly sourceRoutingId: string;
      readonly requestSequence?: bigint;
      readonly parts: readonly Buffer[];
    }) => string | undefined;
    let redirected:
      { readonly targetNodeRid: string; readonly parts: readonly Buffer[] } | undefined;
    let forwardedRequests = 0;
    const diagnostics: unknown[] = [];
    const replies: Array<{
      readonly ingress: TestIngressRecord;
      readonly parts: readonly Buffer[];
    }> = [];
    const raw = {
      topology: {
        peer: () => ({ descriptor: { lifecycleGeneration: 7n } })
      },
      mailbox: { tryEnqueue: () => assert.fail('CAS loser must not admit locally') },
      sendService: (targetNodeRid: string, parts: readonly Buffer[]) => {
        redirected = { targetNodeRid, parts };
        return true;
      },
      requestService: () => {
        forwardedRequests += 1;
        assert.fail('Cold activation must not forward the original request');
      },
      replyService: (record: TestIngressRecord, parts: readonly Buffer[]) => {
        replies.push({ ingress: record, parts });
      },
      observePeerRoute: () => ({ generation: 1n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved() {
        return () => {};
      },
      setServiceIngress: (handler: typeof ingress) => {
        ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
      }
    } as unknown as RawServiceMeshRuntime;
    const runtime = new ServiceStatefulRuntime(raw, 'loser', 3n);
    runtime.setDispatchErrorReporter(
      {
        captureEnabled: () => true,
        report: (event: { readonly error?: unknown }) => diagnostics.push(event.error)
      } as unknown as ZLinkDispatchErrorReporter,
      'test-mesh'
    );
    runtime.registerAsyncInstanceActivationAuthority({
      read: async () => ({
        kind: 'ready',
        route: {
          targetNodeRid: 'winner',
          targetNodeGeneration: 9n,
          targetSpotId: 'tenant-redirect',
          objectGeneration: 4n,
          ownerId: 'winner-owner',
          authorityOwnerGeneration: 6n,
          leaseGeneration: 2n,
          storeVersion: 'ready-v1'
        }
      }),
      reserve: async () => assert.fail('Ready authority must not reserve'),
      resume: async () => assert.fail('Ready authority must not resume'),
      commit: async () => assert.fail('Ready authority must not commit'),
      complete: async () => assert.fail('Refused activation must not complete locally'),
      abort: async () => assert.fail('Ready authority must not abort')
    });

    const operation = { high: 7n, low: 44n };
    assert.equal(
      await ingress({
        command: M6bServiceWireCommand.instanceSpot,

        sourceRoutingId: 'source',
        ...(scenario.operationKind === 'request' ? { requestSequence: 44n } : {}),
        parts: [
          encodeInstanceSpotActivationHeader(
            {
              targetNodeRid: 'loser',
              targetNodeGeneration: 3n,
              targetSpotId: 'tenant-redirect',
              stableType: 'TenantWorker',
              targetMeshName: 'mesh',
              descriptorVersion: 'descriptor-loser'
            },
            7n,
            'source',
            'source-spot',
            scenario.operationKind,
            operation,
            BigInt(Date.now() + (scenario.expired ? -1 : 10_000)),
            scenario.operationKind === 'request' ? 144n : undefined
          ),
          encodeApplicationPayload({
            packetName: 'FirstMessage',
            contentType: 'application/octet-stream',
            payload: Buffer.from('first')
          })
        ]
      }),
      'infrastructure'
    );
    await new Promise<void>((resolve) => setImmediate(resolve));

    assert.equal(redirected, undefined);
    assert.equal(forwardedRequests, 0);
    assert.equal(replies.length, scenario.operationKind === 'request' && !scenario.expired ? 1 : 0);
    if (scenario.operationKind === 'request' && !scenario.expired) {
      assert.equal(replies[0]!.ingress.sourceRoutingId, 'source');
      assert.equal(replies[0]!.ingress.requestSequence, 44n);
      const reply = decodeStatefulReply(replies[0]!.parts[0]!, 144n, 'instanceSpotRequest');
      assert.equal(reply.terminalResult, RequestResult.InternalError);
      assert.equal(reply.failureCode, ServiceWireFrameworkErrorCode.routeNotConnected);
    }
    assert.equal(diagnostics.length, scenario.operationKind === 'send' ? 1 : 0);
    if (scenario.operationKind === 'send') {
      assert.ok(diagnostics[0] instanceof ZLinkFrameworkException);
      assert.equal(diagnostics[0].kind, ZLinkFrameworkErrorKind.Unavailable);
    }
    assert.equal(runtime.registry.spot('tenant-redirect'), undefined);
    runtime.close();
  });
}

test('Missing Instance activation refuses a concurrent reservation after the prior local generation closes', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  let redirected: { readonly targetNodeRid: string; readonly parts: readonly Buffer[] } | undefined;
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 7n } })
    },
    mailbox: {
      tryEnqueue: () => assert.fail('Closing local generation must not admit the old projection')
    },
    sendService: (targetNodeRid: string, parts: readonly Buffer[]) => {
      redirected = { targetNodeRid, parts };
      return true;
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  runtime.restoreSpotAuthority('tenant-close-race', 'instance_spot', 'TenantWorker', 1n, 1n);
  const prior = runtime.registry.spot('tenant-close-race');
  assert.notEqual(prior, undefined);
  assert.equal(runtime.registry.closeSpot(prior!.ref), true);
  assert.equal(runtime.registry.spot('tenant-close-race'), undefined);
  runtime.registerInstanceApplicationLifecycle({
    isMaterialized: () => false,
    materialize: async () => assert.fail('A refused reservation must not materialize here'),
    discard: async () => undefined,
    beginTerminal: () => undefined,
    completeTerminal: async () => false
  });
  runtime.registerAsyncInstanceActivationAuthority({
    read: async () => ({
      kind: 'creating',
      objectGeneration: 2n,
      authorityOwnerGeneration: 4n
    }),
    reserve: async () => {
      throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'Reserve refused');
    },
    resume: async () => assert.fail('Live activation must not resume a startup reservation'),
    commit: async () => assert.fail('A refused reservation must not commit'),
    complete: async () => assert.fail('A refused reservation must not complete locally'),
    abort: async () => assert.fail('A refused reservation must not abort another owner')
  });

  const operation = { high: 7n, low: 48n };
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        encodeInstanceSpotActivationHeader(
          {
            targetNodeRid: 'target',
            targetNodeGeneration: 3n,
            targetSpotId: 'tenant-close-race',
            stableType: 'TenantWorker',
            targetMeshName: 'mesh',
            descriptorVersion: 'descriptor-close-race'
          },
          7n,
          'source',
          undefined,
          'send',
          operation,
          BigInt(Date.now() + 10_000)
        ),
        encodeApplicationPayload({
          packetName: 'FirstMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('close-race-payload')
        })
      ]
    }),
    'infrastructure'
  );
  await new Promise<void>((resolve) => setImmediate(resolve));

  assert.equal(redirected, undefined);
  runtime.close();
});

test('draining Instance owner rejects stale Missing activation before materialization', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  let reserved = false;
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 7n } }),
      localDescriptor: () => ({ state: 'retiring', placementWeight: 0 })
    },
    mailbox: { tryEnqueue: () => assert.fail('A draining owner must not admit the stale message') },
    sendService: () => true,
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  runtime.registerAsyncInstanceActivationAuthority({
    read: async () => ({ kind: 'missing' }),
    reserve: async () => {
      reserved = true;
      throw new Error('draining owner must fence before reserve');
    },
    resume: async () => assert.fail('A stale activation must not resume'),
    commit: async () => assert.fail('A stale activation must not commit'),
    complete: async () => assert.fail('A stale activation must not complete'),
    abort: async () => assert.fail('A stale activation must not abort')
  });

  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        encodeInstanceSpotActivationHeader(
          {
            targetNodeRid: 'target',
            targetNodeGeneration: 3n,
            targetSpotId: 'draining-spot',
            stableType: 'TenantWorker',
            targetMeshName: 'mesh',
            descriptorVersion: 'descriptor-draining'
          },
          7n,
          'source',
          undefined,
          'send',
          { high: 7n, low: 49n },
          BigInt(Date.now() + 10_000)
        ),
        encodeApplicationPayload({
          packetName: 'FirstMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('draining')
        })
      ]
    }),
    'infrastructure'
  );
  await new Promise<void>((resolve) => setImmediate(resolve));

  assert.equal(reserved, false);
  assert.equal(runtime.registry.spot('draining-spot'), undefined);
});

test('stale local Instance projection refuses a newer remote Ready authority', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  let redirected: { readonly targetNodeRid: string; readonly parts: readonly Buffer[] } | undefined;
  let materializeCalls = 0;
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'source' ? { descriptor: { lifecycleGeneration: 7n } } : undefined
    },
    mailbox: { tryEnqueue: () => assert.fail('Remote Ready must not admit locally') },
    sendService: (targetNodeRid: string, parts: readonly Buffer[]) => {
      redirected = { targetNodeRid, parts };
      return true;
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) => invokeStatefulIngress(handler!, withIngressOwner(record));
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  runtime.restoreSpotAuthority('tenant-remote-ready', 'instance_spot', 'TenantWorker', 1n, 1n);
  runtime.registerInstanceApplicationLifecycle({
    isMaterialized: () => false,
    materialize: async () => {
      materializeCalls += 1;
      assert.fail('Remote Ready must not materialize locally');
    },
    discard: async () => undefined,
    beginTerminal: () => undefined,
    completeTerminal: async () => false
  });
  const route: ServiceInstanceRouteFence = {
    targetNodeRid: 'remote',
    targetNodeGeneration: 8n,
    targetSpotId: 'tenant-remote-ready',
    objectGeneration: 2n,
    ownerId: 'remote-owner',
    authorityOwnerGeneration: 4n,
    leaseGeneration: 5n,
    storeVersion: 'remote-ready-v2'
  };
  runtime.registerAsyncInstanceActivationAuthority({
    read: async () => ({ kind: 'ready', route }),
    reserve: async () => assert.fail('Remote Ready must not reserve'),
    resume: async () => assert.fail('Remote Ready must not resume'),
    commit: async () => assert.fail('Remote Ready must not commit'),
    complete: async () => assert.fail('Refused activation must not complete locally'),
    abort: async () => assert.fail('Remote Ready must not abort')
  });

  const operation = { high: 9n, low: 1n };
  const deadline = BigInt(Date.now() + 10_000);
  const metadata = createServiceMetadata(new Map([['trace', 'remote-ready']]));
  const payload = encodeApplicationPayload({
    packetName: 'FirstMessage',
    contentType: 'application/octet-stream',
    payload: Buffer.from('remote-ready-payload')
  });
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        encodeInstanceSpotActivationHeader(
          {
            targetNodeRid: 'target',
            targetNodeGeneration: 3n,
            targetSpotId: 'tenant-remote-ready',
            stableType: 'TenantWorker',
            targetMeshName: 'mesh',
            descriptorVersion: 'descriptor-remote-ready'
          },
          7n,
          'source',
          undefined,
          'send',
          operation,
          deadline,
          undefined,
          metadata
        ),
        payload
      ]
    }),
    'infrastructure'
  );
  await new Promise<void>((resolve) => setImmediate(resolve));

  assert.equal(materializeCalls, 0);
  assert.equal(redirected, undefined);
  runtime.close();
});

test('stale local Instance projection reconciles a newer same-node Ready authority once', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  const queued: unknown[] = [];
  const sent: string[] = [];
  const events: string[] = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'source' ? { descriptor: { lifecycleGeneration: 7n } } : undefined
    },
    mailbox: {
      tryEnqueue: (record: unknown) => {
        queued.push(record);
        return true;
      }
    },
    sendService: (targetNodeRid: string) => {
      sent.push(targetNodeRid);
      return true;
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  runtime.restoreSpotAuthority('tenant-same-node-ready', 'instance_spot', 'TenantWorker', 1n, 1n);
  runtime.registerInstanceApplicationLifecycle({
    isMaterialized: () => false,
    materialize: async (target, generation) => {
      events.push(`materialize:${target.targetSpotId}:${String(generation)}`);
    },
    discard: async () => undefined,
    beginTerminal: () => undefined,
    completeTerminal: async () => false
  });
  const route: ServiceInstanceRouteFence = {
    targetNodeRid: 'target',
    targetNodeGeneration: 3n,
    targetSpotId: 'tenant-same-node-ready',
    objectGeneration: 2n,
    ownerId: 'target-owner',
    authorityOwnerGeneration: 4n,
    leaseGeneration: 5n,
    storeVersion: 'same-node-ready-v2'
  };
  let reads = 0;
  runtime.registerAsyncInstanceActivationAuthority({
    read: async () => {
      reads += 1;
      events.push(`read:${reads}`);
      return { kind: 'ready', route };
    },
    reserve: async () => assert.fail('Ready authority must not reserve'),
    resume: async () => assert.fail('Ready authority must not resume'),
    commit: async () => assert.fail('Ready authority must not commit'),
    complete: async () => assert.fail('The admitted message has not completed yet'),
    abort: async () => assert.fail('Ready authority must not abort')
  });

  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        encodeInstanceSpotActivationHeader(
          {
            targetNodeRid: 'target',
            targetNodeGeneration: 3n,
            targetSpotId: 'tenant-same-node-ready',
            stableType: 'TenantWorker',
            targetMeshName: 'mesh',
            descriptorVersion: 'descriptor-same-node-ready'
          },
          7n,
          'source',
          undefined,
          'send',
          { high: 9n, low: 2n },
          BigInt(Date.now() + 10_000)
        ),
        encodeApplicationPayload({
          packetName: 'FirstMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('same-node-ready-payload')
        })
      ]
    }),
    'infrastructure'
  );
  await new Promise<void>((resolve) => setImmediate(resolve));

  assert.deepEqual(events, ['read:1', 'materialize:tenant-same-node-ready:2', 'read:2']);
  assert.equal(reads, 2);
  assert.deepEqual(sent, []);
  assert.equal(queued.length, 1);
  const local = runtime.registry.spot('tenant-same-node-ready');
  assert.ok(local);
  assert.equal(local.ref.generation, route.objectGeneration);
  assert.equal(local.authorityOwnerGeneration, route.authorityOwnerGeneration);
  runtime.close();
});

test('Promise authority resumes the retained activation envelope after Store completion', async () => {
  let ingress!: (record: {
    readonly command: number;

    readonly sourceRoutingId: string;
    readonly parts: readonly Buffer[];
  }) => string | undefined;
  const queued: unknown[] = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 7n } })
    },
    mailbox: {
      tryEnqueue: (record: unknown) => {
        queued.push(record);
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingress) => {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'target', 3n);
  const events: string[] = [];
  let committedRoute: ServiceInstanceRouteFence | undefined;
  let completedRoute: ServiceInstanceRouteFence | undefined;
  let releaseRead!: () => void;
  const readBarrier = new Promise<void>((resolve) => {
    releaseRead = resolve;
  });
  const authority: ServiceAsyncInstanceActivationAuthority = {
    read: async () => {
      events.push('read');
      await readBarrier;
      return { kind: 'missing' };
    },
    reserve: async (activation) => {
      events.push('reserve');
      assert.deepEqual(
        activation.metadataFrame,
        createServiceMetadata(new Map([['trace', 'activation-1']]))
      );
      return {
        kind: 'reserved',
        reservation: {
          attempt: 12n,
          authorityOwnerGeneration: 12n,
          token: 'reservation-12'
        }
      };
    },
    resume: async () => assert.fail('Live activation must not resume a startup reservation'),
    commit: async (_target, _reservation, spot) => {
      events.push('commit');
      const committed = {
        kind: 'committed',
        route: {
          targetNodeRid: 'target',
          targetNodeGeneration: 3n,
          targetSpotId: 'tenant-async',
          objectGeneration: spot.ref.generation,
          ownerId: 'target',
          authorityOwnerGeneration: spot.authorityOwnerGeneration,
          leaseGeneration: 1n,
          storeVersion: '20'
        }
      } as const;
      committedRoute = committed.route;
      return committed;
    },
    complete: async (_target, route) => {
      events.push('complete');
      completedRoute = { ...route, storeVersion: '21' };
      return completedRoute;
    },
    abort: async () => {
      assert.fail('successful activation must not abort');
    }
  };
  runtime.registerAsyncInstanceActivationAuthority(authority);

  const activationMetadata = createServiceMetadata(new Map([['trace', 'activation-1']]));
  const header = encodeInstanceSpotActivationHeader(
    {
      targetNodeRid: 'target',
      targetNodeGeneration: 3n,
      targetSpotId: 'tenant-async',
      stableType: 'TenantWorker',
      targetMeshName: 'mesh',
      descriptorVersion: 'descriptor-5'
    },
    7n,
    'source',
    undefined,
    'send',
    { high: 7n, low: 33n },
    BigInt(Date.now() + 10_000),
    undefined,
    activationMetadata
  );
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        header,
        encodeApplicationPayload({
          packetName: 'FirstMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('first')
        })
      ]
    }),
    'infrastructure'
  );
  assert.deepEqual(events, ['read']);
  assert.equal(queued.length, 0);

  releaseRead();
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.deepEqual(events, ['read', 'reserve', 'commit']);
  assert.equal(runtime.registry.spot('tenant-async')?.stableType, 'TenantWorker');
  assert.equal(queued.length, 1);
  const firstRecord = queued[0] as {
    readonly stateful?: {
      readonly applicationMetadata?: ServiceMetadataWire;
      readonly onTerminalCompletion?: () => Promise<void>;
    };
  };
  assert.deepEqual(firstRecord.stateful?.applicationMetadata, activationMetadata);
  assert.ok(firstRecord.stateful?.onTerminalCompletion);
  await firstRecord.stateful!.onTerminalCompletion!();
  assert.deepEqual(events, ['read', 'reserve', 'commit', 'complete']);
  if (committedRoute === undefined) throw new Error('Ready route was not committed.');
  if (completedRoute === undefined) throw new Error('Terminal route was not committed.');
  assert.deepEqual(runtime[inspectRuntime]().instanceRoute('tenant-async'), completedRoute);
  const followingHeader = encodeInstanceSpotHeader(
    completedRoute,
    7n,
    'source',
    undefined,
    'send',
    { high: 0n, low: 0n }
  );
  assert.equal(
    await ingress({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      parts: [
        followingHeader,
        encodeApplicationPayload({
          packetName: 'FollowingMessage',
          contentType: 'application/octet-stream',
          payload: Buffer.from('following')
        })
      ]
    }),
    'application'
  );
  assert.equal(queued.length, 2);
  runtime.close();
});

test('Instance application factory initializes before the first recovered handler turn', async () => {
  const events: string[] = [];
  class FirstMessageHandler implements ZLinkSpotPacketHandler<
    ZLinkInstanceSpot,
    { value: number }
  > {
    async handle(_spot: ZLinkInstanceSpot, message: { value: number }): Promise<void> {
      events.push(`handle:${message.value}`);
    }
  }
  class TenantInstance implements ZLinkInstanceSpot {
    declare readonly context: ZLinkInstanceSpotContext;

    configure(): void {
      events.push('configure');
      this.context.handlers.addPacket(FirstMessageHandler);
    }

    async onInitialize(): Promise<void> {
      events.push('initialize');
    }
  }
  const manager = new DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['mesh-a', new Map([['TenantWorker', TenantInstance]])]])
  });
  await manager.materializeInstance('mesh-a', 'TenantWorker', 'tenant:factory', 1n);
  const parts = encodeChannelEnvelopeParts(
    ZLinkChannelMessageKind.Command,
    'instance',
    FirstMessageHandler.name,
    { value: 7 }
  ).map(toBindingMessage);
  try {
    await manager.dispatchMeshInstance(
      'mesh-a',
      {
        ownerKind: 2,
        domain: ReadyDomain.Application,
        spotId: 'tenant:factory',
        actor: null
      },
      {
        kind: ReceiveKind.InstanceSpotActivation,
        domain: ReadyDomain.Application,
        sourceNodeRid: null,
        sourceSpotId: null,
        sourceBindingGeneration: 0n,
        sourceActor: null,
        operationId: { high: 1n, low: 1n },
        operationKind: 0,
        channelName: null,
        topic: null,
        applicationMetadata: null,
        kindData: null,
        terminalResult: 0,
        failureCode: 0,
        parts,
        reply: () => SubmitResult.InvalidState,
        replyActorJoin: () => SubmitResult.NotSupported
      }
    );
  } finally {
    for (const part of parts) part.close();
  }
  assert.deepEqual(events, ['configure', 'initialize', 'handle:7']);
});

test('direct Spot route rematerializes an Instance Spot before dispatch', async () => {
  const events: string[] = [];
  let handlerCompleted!: () => void;
  const handled = new Promise<void>((resolve) => {
    handlerCompleted = resolve;
  });
  class FirstMessageHandler implements ZLinkSpotPacketHandler<
    ZLinkInstanceSpot,
    { value: number }
  > {
    async handle(_spot: ZLinkInstanceSpot, message: { value: number }): Promise<void> {
      events.push(`handle:${message.value}`);
      handlerCompleted();
    }
  }
  class TenantInstance implements ZLinkInstanceSpot {
    declare readonly context: ZLinkInstanceSpotContext;

    configure(): void {
      events.push('configure');
      this.context.handlers.addPacket(FirstMessageHandler);
    }

    async onInitialize(): Promise<void> {
      events.push('initialize');
    }
  }
  const manager = new DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['mesh-a', new Map([['TenantWorker', TenantInstance]])]]),
    instanceSpotApplicationTargetProvider: () => ({
      stableType: 'TenantWorker',
      objectGeneration: 2n
    })
  });
  const parts = encodeChannelEnvelopeParts(
    ZLinkChannelMessageKind.Command,
    'instance',
    FirstMessageHandler.name,
    { value: 8 }
  ).map(toBindingMessage);
  try {
    await manager.dispatchMeshSpot(
      'mesh-a',
      {
        ownerKind: 2,
        domain: ReadyDomain.Application,
        spotId: 'tenant:direct-route',
        actor: null
      },
      {
        kind: ReceiveKind.SpotSend,
        domain: ReadyDomain.Application,
        sourceNodeRid: null,
        sourceSpotId: null,
        sourceBindingGeneration: 0n,
        sourceActor: null,
        operationId: { high: 1n, low: 2n },
        operationKind: 0,
        channelName: null,
        topic: null,
        applicationMetadata: null,
        kindData: null,
        terminalResult: 0,
        failureCode: 0,
        parts,
        reply: () => SubmitResult.InvalidState,
        replyActorJoin: () => SubmitResult.NotSupported
      }
    );
  } finally {
    for (const part of parts) part.close();
  }
  await handled;
  assert.deepEqual(events, ['configure', 'initialize', 'handle:8']);
});

test('Instance Close prevents a waiting materialization of the closed generation', async () => {
  class TenantInstance implements ZLinkInstanceSpot {
    declare readonly context: ZLinkInstanceSpotContext;
  }
  let ready = true;
  let releaseStarted!: () => void;
  const releasing = new Promise<void>((resolve) => (releaseStarted = resolve));
  let finishRelease!: () => void;
  const releaseFinished = new Promise<void>((resolve) => (finishRelease = resolve));
  const manager = new DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['mesh-a', new Map([['TenantWorker', TenantInstance]])]]),
    instanceSpotApplicationTargetProvider: () =>
      ready ? { stableType: 'TenantWorker', objectGeneration: 8n } : undefined,
    beginInstanceClosingAuthority: async (_meshName, _spotId, onCommitted) => {
      onCommitted();
      return {
        release: async () => {
          releaseStarted();
          await releaseFinished;
          ready = false;
        }
      };
    }
  });
  await manager.materializeInstance('mesh-a', 'TenantWorker', 'tenant:closed-race', 8n);
  const closing = manager.close('mesh-a', 'tenant:closed-race');
  await releasing;
  const rematerializing = manager.materializeInstance(
    'mesh-a',
    'TenantWorker',
    'tenant:closed-race',
    8n
  );
  finishRelease();
  await closing;
  await assert.rejects(rematerializing, /no longer has its Ready/);
  assert.equal(manager.relocationActivations('mesh-a').length, 0);
});

test('Instance Spot activation dispatch rematerializes a missing application before the handler turn', async () => {
  const events: string[] = [];
  class FirstMessageHandler implements ZLinkSpotPacketHandler<
    ZLinkInstanceSpot,
    { value: number }
  > {
    async handle(_spot: ZLinkInstanceSpot, message: { value: number }): Promise<void> {
      events.push(`handle:${message.value}`);
    }
  }
  class TenantInstance implements ZLinkInstanceSpot {
    declare readonly context: ZLinkInstanceSpotContext;

    configure(): void {
      events.push('configure');
      this.context.handlers.addPacket(FirstMessageHandler);
    }

    async onInitialize(): Promise<void> {
      events.push('initialize');
    }
  }
  const manager = new DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [],
    instanceSpotFactories: new Map([['mesh-a', new Map([['TenantWorker', TenantInstance]])]]),
    instanceSpotApplicationTargetProvider: () => ({
      stableType: 'TenantWorker',
      objectGeneration: 3n
    })
  });
  const parts = encodeChannelEnvelopeParts(
    ZLinkChannelMessageKind.Command,
    'instance',
    FirstMessageHandler.name,
    { value: 9 }
  ).map(toBindingMessage);
  try {
    await manager.dispatchMeshInstance(
      'mesh-a',
      {
        ownerKind: 2,
        domain: ReadyDomain.Application,
        spotId: 'tenant:stateful-route',
        actor: null
      },
      {
        kind: ReceiveKind.InstanceSpotActivation,
        domain: ReadyDomain.Application,
        sourceNodeRid: null,
        sourceSpotId: null,
        sourceBindingGeneration: 0n,
        sourceActor: null,
        operationId: { high: 1n, low: 3n },
        operationKind: 0,
        channelName: null,
        topic: null,
        applicationMetadata: null,
        kindData: null,
        terminalResult: 0,
        failureCode: 0,
        parts,
        reply: () => SubmitResult.InvalidState,
        replyActorJoin: () => SubmitResult.NotSupported
      }
    );
  } finally {
    for (const part of parts) part.close();
  }
  assert.deepEqual(events, ['configure', 'initialize', 'handle:9']);
});

const registrationFixture = JSON.parse(
  readFileSync('../../runtime/protocol/fixtures/bind-registration-v1.json', 'utf8')
) as {
  current: RegistrationVector;
  cases: (RegistrationVector & { name: string; success: boolean })[];
};
interface RegistrationVector {
  node: string;
  lifecycle: string;
  session: string;
  generation: string;
  ownerId: string;
  lease: string;
}
for (const vector of registrationFixture.cases) {
  test(`bind registration table: ${vector.name}`, () => {
    const registry = new ServiceStatefulRegistry('actor-owner', 1n);
    const actor = registry.createActor('registration-actor');
    const binding = (value: RegistrationVector) => ({
      actor: actor.ref,
      sessionRid: value.session,
      sessionOwnerNodeRid: value.node,
      sessionOwnerNodeGeneration: BigInt(value.lifecycle),
      sessionOwnerId: value.ownerId,
      sessionOwnerLeaseGeneration: BigInt(value.lease),
      bindingGeneration: BigInt(value.generation),
      membershipEpoch: actor.membershipEpoch
    });
    const initial = binding(registrationFixture.current);
    registry.installSessionBinding(initial);
    if (vector.success) {
      const accepted = registry.installSessionBinding(binding(vector));
      assert.equal(accepted.bindingGeneration, BigInt(vector.generation));
      assert.deepEqual(registry.binding(actor.ref), accepted);
    } else {
      assert.throws(
        () => registry.installSessionBinding(binding(vector)),
        ServiceStaleGenerationError
      );
      assert.deepEqual(registry.binding(actor.ref), initial);
    }
  });
}
test('membership and session binding generations advance and remain scoped to their session owner', async () => {
  const registry = new ServiceStatefulRegistry('node-a', 1n);
  const firstSpot = registry.createSpot('spot-a');
  const secondSpot = registry.createSpot('spot-b');
  const actor = registry.createActor('actor-a', 'Player', firstSpot.ref);
  const binding = registry.installSessionBinding({
    actor: actor.ref,
    sessionRid: 'session-a',
    sessionOwnerNodeRid: 'node-session',
    sessionOwnerNodeGeneration: 3n,
    sessionOwnerId: 'node-session',
    sessionOwnerLeaseGeneration: 3n,
    bindingGeneration: 1n,
    membershipEpoch: actor.membershipEpoch
  });
  const transition = registry.joinActor(actor.ref, secondSpot.ref);
  assert.equal(transition.previousMembershipEpoch, 1n);
  assert.equal(transition.currentMembershipEpoch, 2n);
  assert.equal(registry.binding(actor.ref)?.membershipEpoch, 2n);
  assert.equal(
    registry.validateBoundSession(actor.ref, binding.bindingGeneration).sessionRid,
    'session-a'
  );
  assert.throws(
    () => registry.unbindSession(actor.ref, binding.bindingGeneration + 1n),
    ServiceStaleGenerationError
  );
  registry.installSessionBinding({
    ...binding,
    bindingGeneration: 100n
  });
  registry.installSessionBinding({
    ...binding,
    sessionOwnerNodeGeneration: 4n,
    sessionOwnerLeaseGeneration: 4n,
    bindingGeneration: 1n
  });
  registry.installSessionBinding({
    ...binding,
    sessionRid: 'session-b',
    sessionOwnerNodeGeneration: 4n,
    sessionOwnerLeaseGeneration: 4n,
    bindingGeneration: 2n
  });
  assert.throws(
    () =>
      registry.installSessionBinding({
        ...binding,
        sessionOwnerNodeGeneration: 4n,
        sessionOwnerLeaseGeneration: 4n,
        bindingGeneration: 1n
      }),
    ServiceStaleGenerationError
  );
  assert.throws(
    () => registry.unbindSession(actor.ref, 100n, binding.sessionRid, binding.sessionOwnerNodeRid),
    ServiceStaleGenerationError
  );
  assert.equal(registry.binding(actor.ref)?.sessionOwnerNodeGeneration, 4n);
  assert.equal(registry.binding(actor.ref)?.sessionRid, 'session-b');
  assert.equal(registry.binding(actor.ref)?.bindingGeneration, 2n);
  assert.equal(registry.unbindSession(actor.ref, 2n, 'session-b', 'node-session'), true);
});

test('Spot and Actor turns serialize per owner while independent owners progress', async () => {
  const registry = new ServiceStatefulRegistry('node-a', 1n);
  const events: string[] = [];
  let releaseFirst!: () => void;
  const firstBarrier = new Promise<void>((resolve) => {
    releaseFirst = resolve;
  });
  const first = registry.runTurn('spot:a', async () => {
    events.push('a1-start');
    await firstBarrier;
    events.push('a1-end');
  });
  const second = registry.runTurn('spot:a', () => {
    events.push('a2');
  });
  const independent = registry.runTurn('spot:b', () => {
    events.push('b1');
  });

  await independent;
  assert.deepEqual(events, ['a1-start', 'b1']);
  releaseFirst();
  await Promise.all([first, second]);
  assert.deepEqual(events, ['a1-start', 'b1', 'a1-end', 'a2']);
});

test('reply, timeout and shutdown races settle each Promise exactly once', async () => {
  const clock = new ManualClock();
  const operations = new ServiceTerminalOperationRegistry<number>(
    new OperationRegistry<number>(clock)
  );

  const replyWins = operations.register(10);
  assert.equal(operations.reply(replyWins.id, 7), true);
  operations.expire(clock.advance(10), clock.now() + 1);
  assert.equal(await replyWins.promise, 7);
  assert.equal(operations.reply(replyWins.id, 8), false);

  const timeoutWins = operations.register(10);
  const timeoutResult = assert.rejects(timeoutWins.promise, OperationTimeoutError);
  operations.expire(clock.advance(10), clock.now() + 1);
  await timeoutResult;
  assert.equal(operations.reply(timeoutWins.id, 9), false);

  const shutdownWins = operations.register(10);
  const shutdownResult = assert.rejects(shutdownWins.promise, OperationCancelledError);
  operations.close();
  operations.expire(clock.advance(10), clock.now() + 1);
  await shutdownResult;
});

test('durable sender owns deadline settlement while the registry retains identity and cancellation', async () => {
  const clock = new ManualClock();
  const registry = new OperationRegistry<string>(clock);
  const operations = new ServiceTerminalOperationRegistry(registry);
  const pending = operations.register(10, 'sender');
  const concurrentlyRegistered = operations.register(10, 'sender');
  operations.expire(clock.advance(10), clock.now() + 1);
  assert.equal(operations.isPending(pending.id), true);
  // Registration has no capacity limit since dfef9dea7d: both sender-owned
  // operations stay registered until their sender settles them.
  assert.equal(operations.isPending(concurrentlyRegistered.id), true);
  assert.equal(registry.size, 2);
  const exhausted = new Error('sender classified exhaustion');
  const rejected = assert.rejects(pending.promise, (error) => error === exhausted);
  assert.equal(operations.fail(pending.id, exhausted), true);
  assert.equal(operations.reply(pending.id, 'late'), false);
  assert.equal(operations.fail(pending.id, exhausted), false);
  await rejected;
  assert.equal(operations.fail(concurrentlyRegistered.id, exhausted), true);
  await assert.rejects(concurrentlyRegistered.promise, (error) => error === exhausted);
  assert.equal(registry.size, 0);

  const cancelled = operations.register(10, 'sender');
  const cancellation = assert.rejects(cancelled.promise, OperationCancelledError);
  assert.equal(operations.cancel(cancelled.id), true);
  operations.expire(clock.advance(10), clock.now() + 1);
  await cancellation;
  assert.equal(registry.size, 0);

  const closed = operations.register(10, 'sender');
  const shutdown = assert.rejects(closed.promise, OperationCancelledError);
  operations.close();
  operations.expire(clock.advance(10), clock.now() + 1);
  await shutdown;
  assert.equal(registry.size, 0);
});

test('bound session transition wire format fences the binding generation', async () => {
  const header = encodeBoundSessionBindHeader(
    23n,
    {
      actor: { nodeRid: 'node-a', actorId: 'actor-a', generation: 2n },
      targetNodeGeneration: 4n,
      authorityOwnerGeneration: 6n,
      ownerLeaseGeneration: 7n
    },
    'session-a',
    { state: 'tombstone', retiredGeneration: 9n }
  );
  assert.deepEqual(decodeStatefulHeader(header), {
    kind: 'boundSessionBind',
    correlation: 23n,
    actor: {
      actor: { nodeRid: 'node-a', actorId: 'actor-a', generation: 2n },
      targetNodeGeneration: 4n,
      authorityOwnerGeneration: 6n,
      ownerLeaseGeneration: 7n
    },
    sessionRid: 'session-a',
    binding: { state: 'tombstone', retiredGeneration: 9n }
  });
});

test('boundSessionReplaced command 51 matches its golden and malformed fixtures', async () => {
  const fixture = JSON.parse(
    readFileSync(goldenPath('bound-session-replaced-v2.json'), 'utf8')
  ) as {
    readonly canonical: readonly { readonly framesHex: readonly string[] }[];
    readonly reject: readonly {
      readonly framesHex: readonly string[];
      readonly layer: string;
      readonly rule?: string;
    }[];
  };
  const actorAuthority = {
    actor: { nodeRid: 'actor-owner', actorId: 'actor-a', generation: 1n },
    targetNodeGeneration: 2n,
    authorityOwnerGeneration: 3n,
    ownerLeaseGeneration: 4n
  };
  const retiredSession = {
    sessionOwnerNodeRid: 'session-owner',
    sessionOwnerNodeGeneration: 5n,
    sessionOwnerId: 'session-runtime',
    sessionOwnerLeaseGeneration: 6n,
    sessionRid: 'session-a',
    retiredBindingGeneration: 7n
  };
  const encoded = encodeBoundSessionReplacedHeader(actorAuthority, retiredSession);
  assert.deepEqual(encoded, Buffer.from(fixture.canonical[0]!.framesHex[0]!, 'hex'));
  assert.deepEqual(decodeStatefulHeader(encoded), {
    kind: 'boundSessionReplaced',
    actorAuthority,
    retiredSession
  });
  for (const malformed of fixture.reject) {
    assert.throws(
      () => decodeStatefulHeader(Buffer.from(malformed.framesHex[0]!, 'hex')),
      (error: Error) =>
        malformed.layer === 'parse'
          ? error instanceof ServiceWireParseError
          : error instanceof ServiceWireValidationError && error.rule === malformed.rule
    );
  }
});

test('a Node Actor owner stores the Session owner descriptor identity at bind and commands 51 and 54 echo it', async () => {
  type TestIngress = TestIngressRecord & {
    readonly resolveReply?: (parts: readonly Buffer[]) => void;
  };
  const generations = new Map<string, bigint>([
    ['actor-node', 2n],
    ['session-node', 5n],
    ['session-next', 8n]
  ]);
  const tokens = new Map<string, ServiceSessionOwnerToken>([
    ['actor-node', { ownerId: 'actor-host-1c2d', leaseGeneration: 4n }],
    ['session-node', { ownerId: 'session-host-7f3a', leaseGeneration: 6n }],
    ['session-next', { ownerId: 'session-host-9b0e', leaseGeneration: 9n }]
  ]);
  const ingresses = new Map<string, (record: TestIngressRecord) => unknown>();
  const sent54: Buffer[] = [];
  const createRaw = (nodeRid: string): RawServiceMeshRuntime =>
    ({
      topology: {
        peer: (target: string) =>
          generations.has(target)
            ? { descriptor: { lifecycleGeneration: generations.get(target)! } }
            : undefined
      },
      mailbox: {
        tryEnqueue(record: {
          readonly stateful?: { reply(terminalResult: number, failureCode: number): boolean };
        }) {
          // The Actor binding control turn completes after admission.
          queueMicrotask(() => record.stateful?.reply(RequestResult.Ok, 0));
          return true;
        }
      },
      observePeerRoute: () => ({ generation: 1n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved: () => () => {},
      setServiceIngress(handler: (record: TestIngressRecord) => unknown) {
        ingresses.set(nodeRid, (record) =>
          invokeStatefulIngress(
            handler,
            withIngressOwner(record, generations.get(record.sourceRoutingId))
          )
        );
      },
      async sendService(target: string, parts: readonly Buffer[]) {
        const result = await ingresses.get(target)?.({
          command: serviceRecordCommand(parseServiceWireMessage('ServiceRecord', parts[0]!))!,

          sourceRoutingId: nodeRid,
          parts
        });
        return result === 'infrastructure' || result === 'application';
      },
      async requestService(target: string, parts: readonly Buffer[]) {
        if (
          serviceRecordCommand(parseServiceWireMessage('ServiceRecord', parts[0]!)) ===
          M6bServiceWireCommand.boundSessionClose
        )
          sent54.push(parts[0]!);
        return await new Promise<readonly Buffer[]>((resolve) => {
          void ingresses.get(target)?.({
            command: serviceRecordCommand(parseServiceWireMessage('ServiceRecord', parts[0]!))!,

            sourceRoutingId: nodeRid,
            requestSequence: 1n,
            parts,
            resolveReply: resolve
          } as TestIngress);
        });
      },
      replyService(record: TestIngressRecord, parts: readonly Buffer[]) {
        (record as TestIngress).resolveReply?.(parts);
      }
    }) as unknown as RawServiceMeshRuntime;
  const createRuntime = (nodeRid: string): ServiceStatefulRuntime => {
    const runtime = new ServiceStatefulRuntime(
      createRaw(nodeRid),
      nodeRid,
      generations.get(nodeRid)!
    );
    runtime.setSessionOwnerDescriptors({
      local: () => tokens.get(nodeRid),
      peer: async (peerRid, peerGeneration) =>
        generations.get(peerRid) === peerGeneration ? tokens.get(peerRid) : undefined
    });
    return runtime;
  };
  const actorRuntime = createRuntime('actor-node');
  const sessionRuntime = createRuntime('session-node');
  const nextSessionRuntime = createRuntime('session-next');
  try {
    const actor = actorRuntime.createActor('actor-a').ref;
    const actorRoute = {
      actor,
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: actorRuntime.actor(actor.actorId)!.authorityOwnerGeneration,
      ownerLeaseGeneration: 4n
    };
    sessionRuntime.rememberActorRoute(actorRoute);
    nextSessionRuntime.rememberActorRoute(actorRoute);
    let closed = 0;
    const replaced: Array<{ readonly ownerId: string; readonly lease: bigint }> = [];
    const bound = await sessionRuntime.bindSession(
      'session-a',
      actor,
      1_000,
      async () => true,
      (_actorId, retired) =>
        replaced.push({
          ownerId: retired.sessionOwnerId,
          lease: retired.sessionOwnerLeaseGeneration
        }),
      undefined,
      async () => {
        closed += 1;
      }
    ).promise;
    assert.equal(bound.terminalResult, RequestResult.Ok);

    // The Actor owner stores the Session owner's descriptor values, not its RID.
    const actorBinding = (
      actorRuntime as unknown as { readonly registry: ServiceStatefulRegistry }
    ).registry.binding(actor)!;
    assert.equal(actorBinding.sessionOwnerNodeRid, 'session-node');
    assert.equal(actorBinding.sessionOwnerNodeGeneration, 5n);
    assert.equal(actorBinding.sessionOwnerId, 'session-host-7f3a');
    assert.equal(actorBinding.sessionOwnerLeaseGeneration, 6n);

    // Command 54 echoes the stored identity and the Session owner accepts it.
    const close = await actorRuntime.closeBoundSession(actor, actorBinding.bindingGeneration, 1_000)
      .promise;
    assert.equal(close.terminalResult, RequestResult.Ok);
    assert.equal(closed, 1);
    const close54 = decodeStatefulHeader(sent54[0]!);
    assert.equal(close54.kind, 'boundSessionClose');
    if (close54.kind === 'boundSessionClose') {
      assert.equal(close54.session.sessionOwnerId, 'session-host-7f3a');
      assert.equal(close54.session.sessionOwnerLeaseGeneration, 6n);
    }

    // A command 54 whose lease generation is the node generation names another owner.
    const staleReplies: Buffer[][] = [];
    await ingresses.get('session-node')!({
      command: M6bServiceWireCommand.boundSessionClose,

      sourceRoutingId: 'actor-node',
      requestSequence: 2n,
      parts: [
        Buffer.from(
          encodeBoundSessionCloseFixture({
            correlation: 77n,
            actor: { actorId: actor.actorId, objectGeneration: actor.generation },
            session: {
              sessionOwnerNodeRid: Buffer.from('session-node'),
              sessionOwnerNodeGeneration: 5n,
              sessionOwnerId: 'session-host-7f3a',
              sessionOwnerLeaseGeneration: 5n,
              sessionRid: Buffer.from('session-a'),
              retiredBindingGeneration: actorBinding.bindingGeneration
            }
          })
        )
      ],
      resolveReply: (parts: readonly Buffer[]) => staleReplies.push([...parts])
    } as TestIngress);
    assert.notEqual(
      decodeStatefulReply(staleReplies[0]![0]!, 77n, 'boundSessionClose').terminalResult,
      RequestResult.Ok
    );
    assert.equal(closed, 1);

    // §5: the Session owner replaces its token. The Actor owner still sends the lease of the bind
    // until its next discovery, and the Session owner accepts it as the one it held right before.
    const replaceSessionToken = (leaseGeneration: bigint): void => {
      const { ownerId, leaseGeneration: previousLeaseGeneration } = tokens.get('session-node')!;
      tokens.set('session-node', { ownerId, leaseGeneration, previousLeaseGeneration });
    };
    const closeBound = async () =>
      (await actorRuntime.closeBoundSession(actor, actorBinding.bindingGeneration, 1_000).promise)
        .terminalResult;
    replaceSessionToken(8n);
    assert.equal(await closeBound(), RequestResult.Ok);
    assert.equal(closed, 2);
    // The Session owner's own binding reports its current lease.
    assert.equal(sessionRuntime.sessionBindings('session-a')[0]?.sessionOwnerLeaseGeneration, 8n);

    // After a second replacement that lease is two tokens old: commands 54 and 51 are refused.
    replaceSessionToken(11n);
    assert.notEqual(await closeBound(), RequestResult.Ok);
    assert.equal(closed, 2);
    await ingresses.get('session-node')!({
      command: M6bServiceWireCommand.boundSessionReplaced,
      sourceRoutingId: 'actor-node',
      parts: [
        encodeBoundSessionReplacedHeader(actorRoute, {
          sessionOwnerNodeRid: 'session-node',
          sessionOwnerNodeGeneration: 5n,
          sessionOwnerId: 'session-host-7f3a',
          sessionOwnerLeaseGeneration: 6n,
          sessionRid: 'session-a',
          retiredBindingGeneration: actorBinding.bindingGeneration
        })
      ]
    });
    assert.deepEqual(replaced, []);
    // So the Actor owner must take the new lease from the live descriptor of that owner.
    actorRuntime.refreshSessionOwnerLeases([
      {
        rid: 'session-node' as never,
        lifecycleGeneration: 5n,
        ownerId: 'session-host-7f3a',
        leaseGeneration: 11n
      }
    ]);
    assert.equal(await closeBound(), RequestResult.Ok);
    assert.equal(closed, 3);

    // Command 51 to the retired Session owner echoes the same stored identity, which is accepted
    // right after another replacement too.
    replaceSessionToken(13n);
    const rebound = await nextSessionRuntime.bindSession(
      'session-b',
      actor,
      1_000,
      async () => true
    ).promise;
    assert.equal(rebound.terminalResult, RequestResult.Ok);
    for (let turn = 0; turn < 10 && replaced.length === 0; turn += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    assert.deepEqual(replaced, [{ ownerId: 'session-host-7f3a', lease: 11n }]);
  } finally {
    nextSessionRuntime.close();
    sessionRuntime.close();
    actorRuntime.close();
  }
});

test('bound-session replacement is one-way, does not retry admission, and fences a late tombstone', async () => {
  type TestIngress = TestIngressRecord & {
    readonly resolveReply?: (parts: readonly Buffer[]) => void;
  };
  const rejectSendOnce = new Set<string>();
  const rejectRequestOnce = new Set<string>();
  const holdBindingControlOnce = new Set<string>();
  const nodes = new Map<
    string,
    {
      ingress?: (record: TestIngressRecord) => unknown;
      readonly mailbox: Array<{
        readonly stateful?: {
          reply(terminalResult: number, failureCode: number): boolean;
        };
      }>;
    }
  >();
  const createRaw = (nodeRid: string): RawServiceMeshRuntime => {
    const state = {
      mailbox: [] as Array<{
        readonly stateful?: {
          reply(terminalResult: number, failureCode: number): boolean;
        };
      }>,
      ingress: undefined as ((record: TestIngressRecord) => unknown) | undefined
    };
    nodes.set(nodeRid, state);
    return {
      topology: {
        peer: (targetNodeRid: string) =>
          nodes.has(targetNodeRid) ? { descriptor: { lifecycleGeneration: 3n } } : undefined
      },
      mailbox: {
        tryEnqueue(record: unknown) {
          state.mailbox.push(record as (typeof state.mailbox)[number]);
          return true;
        }
      },
      observePeerRoute: () => ({ generation: 1n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved() {
        return () => {};
      },
      setServiceIngress(handler: (record: TestIngressRecord) => unknown) {
        state.ingress = (record) =>
          invokeStatefulIngress(
            handler!,
            withIngressOwner(record, nodes.has(record.sourceRoutingId) ? 3n : undefined)
          );
      },
      async sendService(targetNodeRid: string, parts: readonly Buffer[]) {
        if (rejectSendOnce.delete(`${nodeRid}->${targetNodeRid}`)) return false;
        const target = nodes.get(targetNodeRid);
        if (target?.ingress === undefined) return false;
        const result = await target.ingress({
          command: serviceRecordCommand(parseServiceWireMessage('ServiceRecord', parts[0]!))!,

          sourceRoutingId: nodeRid,
          parts
        });
        return result === 'infrastructure' || result === 'application';
      },
      async requestService(targetNodeRid: string, parts: readonly Buffer[]) {
        if (rejectRequestOnce.delete(`${nodeRid}->${targetNodeRid}`)) {
          throw new Error(`Rejected test request '${nodeRid}->${targetNodeRid}'.`);
        }
        const target = nodes.get(targetNodeRid);
        if (target?.ingress === undefined) throw new Error(`Missing test node '${targetNodeRid}'.`);
        return await new Promise<readonly Buffer[]>((resolve) => {
          const admitted = target.ingress?.({
            command: serviceRecordCommand(parseServiceWireMessage('ServiceRecord', parts[0]!))!,

            sourceRoutingId: nodeRid,
            requestSequence: 1n,
            parts,
            resolveReply: resolve
          } as TestIngress);
          if (!holdBindingControlOnce.delete(`${nodeRid}->${targetNodeRid}`)) {
            void Promise.resolve(admitted).then(() => {
              const control = target.mailbox.shift();
              control?.stateful?.reply(RequestResult.Ok, 0);
            });
          }
        });
      },
      replyService(record: TestIngressRecord, parts: readonly Buffer[]) {
        (record as TestIngress).resolveReply?.(parts);
      }
    } as unknown as RawServiceMeshRuntime;
  };

  const actorRuntime = withTestSessionOwners(
    new ServiceStatefulRuntime(createRaw('actor-node'), 'actor-node', 3n)
  );
  const oldSessionRuntime = withTestSessionOwners(
    new ServiceStatefulRuntime(createRaw('session-old'), 'session-old', 3n)
  );
  const newSessionRuntime = withTestSessionOwners(
    new ServiceStatefulRuntime(createRaw('session-new'), 'session-new', 3n)
  );
  const actor = actorRuntime.createActor('actor-rebind').ref;
  const replacementNotices: Array<{
    readonly actorId: string;
    readonly sessionRid: string;
    readonly bindingGeneration: bigint;
  }> = [];
  const actorRoute = {
    actor,
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: actorRuntime.actor(actor.actorId)!.authorityOwnerGeneration,
    ownerLeaseGeneration: 3n
  };
  oldSessionRuntime.rememberActorRoute(actorRoute);
  newSessionRuntime.rememberActorRoute(actorRoute);
  try {
    holdBindingControlOnce.add('session-old->actor-node');
    const oldBindPromise = oldSessionRuntime.bindSession(
      'old-rid',
      actor,
      1_000,
      async () => true,
      (actorId, retiredSession) => {
        replacementNotices.push({
          actorId,
          sessionRid: retiredSession.sessionRid,
          bindingGeneration: retiredSession.retiredBindingGeneration
        });
      }
    ).promise;
    assert.equal(oldSessionRuntime.sessionBindings('old-rid').length, 0);
    await settleUntil(() => nodes.get('actor-node')!.mailbox.length > 0);
    const initialControl = nodes.get('actor-node')!.mailbox.shift();
    assert.equal(initialControl?.stateful?.reply(RequestResult.Ok, 0), true);
    const oldBind = await oldBindPromise;
    assert.equal(oldBind.terminalResult, RequestResult.Ok);
    assert.equal(oldSessionRuntime.sessionBindings('old-rid').length, 1);

    // A same-session duplicate keeps the authority-owned binding generation,
    // rather than exposing the local retry sequence to later sends.
    const duplicateOldBind = await oldSessionRuntime.bindSession(
      'old-rid',
      actor,
      1_000,
      async () => true,
      (actorId, retiredSession) => {
        replacementNotices.push({
          actorId,
          sessionRid: retiredSession.sessionRid,
          bindingGeneration: retiredSession.retiredBindingGeneration
        });
      }
    ).promise;
    assert.equal(duplicateOldBind.terminalResult, RequestResult.Ok);
    assert.equal(duplicateOldBind.streamBinding?.bindingGeneration, 1n);
    const oldBindingGeneration = oldSessionRuntime.sessionBindings('old-rid')[0]!.bindingGeneration;
    assert.equal(oldBindingGeneration, 1n);

    // A failed remote bind must restore the previous delivery instead of
    // deleting it after the new request has been admitted locally.
    rejectRequestOnce.add('session-old->actor-node');
    await assert.rejects(
      oldSessionRuntime.bindSession('failed-rid', actor, 1_000, async () => true).promise,
      /Rejected test request/
    );
    assert.deepEqual(
      oldSessionRuntime.sessionBindings('old-rid').map((binding) => binding.bindingGeneration),
      [oldBindingGeneration]
    );
    assert.equal(oldSessionRuntime.sessionBindings('failed-rid').length, 0);

    rejectSendOnce.add('actor-node->session-old');
    const newBindPromise = newSessionRuntime.bindSession(
      'new-rid',
      actor,
      1_000,
      async () => true
    ).promise;
    const newBind = await newBindPromise;
    assert.equal(newBind.terminalResult, RequestResult.Ok);

    // The replacement is current before the old owner receives any notice.
    const actorRegistry = (
      actorRuntime as unknown as {
        readonly registry: ServiceStatefulRegistry;
      }
    ).registry;
    assert.equal(actorRegistry.binding(actor)?.sessionRid, 'new-rid');
    assert.equal(actorRegistry.binding(actor)?.sessionOwnerNodeRid, 'session-new');
    assert.deepEqual(replacementNotices, []);

    const oldBinding = oldSessionRuntime.sessionBindings('old-rid')[0]!;
    assert.equal(oldSessionRuntime.sessionBindings('old-rid').length, 1);
    await new Promise((resolve) => setTimeout(resolve, 80));
    assert.deepEqual(replacementNotices, []);

    // A delayed one-way notice is still accepted once. No framework retry
    // occurs after the original send admission failed.
    const replacementHeader = encodeBoundSessionReplacedHeader(
      {
        actor,
        targetNodeGeneration: 3n,
        authorityOwnerGeneration: actorRuntime.actor(actor.actorId)!.authorityOwnerGeneration,
        ownerLeaseGeneration: 3n
      },
      {
        sessionOwnerNodeRid: 'session-old',
        sessionOwnerNodeGeneration: 3n,
        sessionOwnerId: testSessionOwnerToken('session-old', 3n).ownerId,
        sessionOwnerLeaseGeneration: testSessionOwnerToken('session-old', 3n).leaseGeneration,
        sessionRid: 'old-rid',
        retiredBindingGeneration: oldBinding.bindingGeneration
      }
    );
    const oldIngress = nodes.get('session-old')!.ingress!;
    assert.equal(
      await oldIngress({
        command: M6bServiceWireCommand.boundSessionReplaced,

        sourceRoutingId: 'actor-node',
        parts: [replacementHeader]
      }),
      'infrastructure'
    );
    assert.deepEqual(replacementNotices, [
      {
        actorId: actor.actorId,
        sessionRid: 'old-rid',
        bindingGeneration: oldBinding.bindingGeneration
      }
    ]);

    const lateReplies: Buffer[][] = [];
    const lateHeader = encodeBoundSessionBindHeader(
      97n,
      {
        actor,
        targetNodeGeneration: 3n,
        authorityOwnerGeneration: actorRuntime.actor(actor.actorId)!.authorityOwnerGeneration,
        ownerLeaseGeneration: 3n
      },
      'old-rid',
      { state: 'tombstone', retiredGeneration: oldBinding.bindingGeneration }
    );
    const actorIngress = nodes.get('actor-node')!.ingress!;
    await actorIngress({
      command: M6bServiceWireCommand.boundSessionBind,

      sourceRoutingId: 'session-old',
      requestSequence: 1n,
      parts: [lateHeader],
      resolveReply: (parts) => lateReplies.push([...parts])
    } as TestIngress);
    assert.equal(
      decodeStatefulReply(lateReplies[0]![0]!, 97n, 'streamUnbind').terminalResult,
      RequestResult.Ok
    );
    assert.equal(actorRegistry.binding(actor)?.sessionRid, 'new-rid');
  } finally {
    newSessionRuntime.close();
    oldSessionRuntime.close();
    actorRuntime.close();
  }
});

test('session bind target separates an ObjectGeneration mismatch from a stale location fence', async () => {
  let ingress: ((record: TestIngressRecord) => string | undefined) | undefined;
  const replies: Buffer[][] = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 3n } })
    },
    mailbox: { tryEnqueue: () => true },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    },
    replyService(_record: TestIngressRecord, parts: readonly Buffer[]) {
      replies.push([...parts]);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = withTestSessionOwners(new ServiceStatefulRuntime(raw, 'actor-node', 3n));
  const actor = runtime.createActor('actor-generation-bind');
  const bindError = async (
    correlation: bigint,
    fence: { readonly generation: bigint; readonly targetNodeGeneration: bigint }
  ) => {
    replies.length = 0;
    await ingress?.({
      command: M6bServiceWireCommand.boundSessionBind,

      sourceRoutingId: 'session-node',
      requestSequence: correlation,
      parts: [
        encodeBoundSessionBindHeader(
          correlation,
          {
            actor: { ...actor.ref, generation: fence.generation },
            targetNodeGeneration: fence.targetNodeGeneration,
            authorityOwnerGeneration: actor.authorityOwnerGeneration,
            ownerLeaseGeneration: 3n
          },
          'session-a',
          { state: 'active', generation: 9n }
        )
      ]
    });
    assert.equal(replies.length, 1);
    const reply = decodeStatefulReply(replies[0]![0]!, correlation, 'streamBind');
    return wireReplyFailureException(reply.terminalResult, reply.failureCode, 'bind');
  };

  // Session-Actor binding §12: another ObjectGeneration of a known ActorId is InvalidOperation.
  assert.equal(
    (await bindError(51n, { generation: actor.ref.generation + 1n, targetNodeGeneration: 3n }))
      .kind,
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  // Every other fence mismatch (here the target node generation) stays Unavailable.
  assert.equal(
    (await bindError(52n, { generation: actor.ref.generation, targetNodeGeneration: 4n })).kind,
    ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(runtime.registry.binding(actor.ref), undefined);
  runtime.close();
});

test('mailbox saturation reports dropped actor binding control records', async () => {
  let ingress: ((record: TestIngressRecord) => string | undefined) | undefined;
  const dropped: Array<{ readonly kind: string; readonly owner: string }> = [];
  const replies: Buffer[][] = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 3n } })
    },
    mailbox: { tryEnqueue: () => false },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    },
    replyService(_record: TestIngressRecord, parts: readonly Buffer[]) {
      replies.push([...parts]);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = withTestSessionOwners(new ServiceStatefulRuntime(raw, 'actor-node', 3n));
  runtime.setMailboxDropHandler((record) => dropped.push(record));
  const actor = runtime.createActor('actor-control-drop');
  const header = encodeBoundSessionBindHeader(
    41n,
    {
      actor: actor.ref,
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: actor.authorityOwnerGeneration,
      ownerLeaseGeneration: 3n
    },
    'session-a',
    { state: 'active', generation: 9n }
  );

  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.boundSessionBind,

      sourceRoutingId: 'session-node',
      requestSequence: 7n,
      parts: [header]
    }),
    'infrastructure'
  );
  assert.deepEqual(dropped, [{ kind: 'actor_binding', owner: actor.ref.actorId }]);
  assert.equal(replies.length, 1);
  runtime.close();
});

test('active session bind replies only after the Actor binding control turn', async () => {
  let ingress: ((record: TestIngressRecord) => string | undefined) | undefined;
  const mailbox: Array<{
    readonly stateful?: {
      readonly kindData?: {
        readonly kind?: string;
        readonly transition?: string;
        readonly sessionOwnerId?: string;
        readonly sessionOwnerLeaseGeneration?: bigint;
      };
      reply(terminalResult: number, failureCode: number): boolean;
    };
  }> = [];
  const replies: Buffer[][] = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 3n } })
    },
    mailbox: {
      tryEnqueue(record: unknown) {
        mailbox.push(record as (typeof mailbox)[number]);
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress(handler: typeof ingress) {
      ingress = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    },
    replyService(_record: TestIngressRecord, parts: readonly Buffer[]) {
      replies.push([...parts]);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = withTestSessionOwners(new ServiceStatefulRuntime(raw, 'actor-node', 3n));
  const actor = runtime.createActor('actor-bind-linearization');
  const header = encodeBoundSessionBindHeader(
    43n,
    {
      actor: actor.ref,
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: actor.authorityOwnerGeneration,
      ownerLeaseGeneration: 3n
    },
    'session-linearized',
    { state: 'active', generation: 11n }
  );
  const duplicateHeader = encodeBoundSessionBindHeader(
    44n,
    {
      actor: actor.ref,
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: actor.authorityOwnerGeneration,
      ownerLeaseGeneration: 3n
    },
    'session-linearized',
    { state: 'active', generation: 11n }
  );

  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.boundSessionBind,

      sourceRoutingId: 'session-node',
      requestSequence: 8n,
      parts: [header]
    }),
    'infrastructure'
  );
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.boundSessionBind,

      sourceRoutingId: 'session-node',
      requestSequence: 9n,
      parts: [duplicateHeader]
    }),
    'infrastructure'
  );
  assert.equal(replies.length, 0);
  assert.equal(runtime.registry.binding(actor.ref), undefined);
  assert.equal(mailbox.length, 2);
  assert.deepEqual(mailbox[0]!.stateful?.kindData, {
    kind: 'actorBinding',
    transition: 'active',
    actor: actor.ref,
    actorNodeGeneration: 3n,
    authorityOwnerGeneration: actor.authorityOwnerGeneration,
    ownerLeaseGeneration: 3n,
    bindingGeneration: 11n,
    sessionNodeRid: 'session-node',
    sessionRid: 'session-linearized',
    sessionOwnerNodeGeneration: 3n,
    sessionOwnerId: testSessionOwnerToken('session-node', 3n).ownerId,
    sessionOwnerLeaseGeneration: testSessionOwnerToken('session-node', 3n).leaseGeneration
  });

  assert.equal(mailbox.shift()!.stateful!.reply(RequestResult.Ok, 0), true);
  assert.equal(replies.length, 1);
  assert.equal(runtime.registry.binding(actor.ref)?.sessionRid, 'session-linearized');
  const reply = decodeStatefulReply(replies[0]![0]!, 43n, 'streamBind');
  assert.equal(reply.terminalResult, RequestResult.Ok);
  assert.equal(reply.tail?.kind, 'streamBind');
  assert.equal(reply.tail?.kind === 'streamBind' ? reply.tail.bindingGeneration : undefined, 11n);

  assert.equal(mailbox.shift()!.stateful!.reply(RequestResult.Ok, 0), true);
  assert.equal(runtime.registry.binding(actor.ref)?.bindingGeneration, 11n);
  const duplicateReply = decodeStatefulReply(replies[1]![0]!, 44n, 'streamBind');
  assert.equal(duplicateReply.terminalResult, RequestResult.Ok);
  assert.equal(duplicateReply.tail?.kind, 'streamBind');
  assert.equal(
    duplicateReply.tail?.kind === 'streamBind' ? duplicateReply.tail.bindingGeneration : undefined,
    11n
  );

  runtime.setSessionOwnerDescriptors({
    local: () => testSessionOwnerToken('actor-node', 3n),
    peer: async () => ({ ownerId: 'renewed-owner', leaseGeneration: 999n })
  });
  await ingress?.({
    command: M6bServiceWireCommand.boundSessionBind,

    sourceRoutingId: 'session-node',
    requestSequence: 10n,
    parts: [duplicateHeader]
  });
  const renewedControl = mailbox.shift()!.stateful!;
  assert.equal(renewedControl.kindData?.sessionOwnerId, 'renewed-owner');
  assert.equal(renewedControl.reply(RequestResult.Ok, 0), true);
  assert.equal(
    renewedControl.kindData?.sessionOwnerId,
    testSessionOwnerToken('session-node', 3n).ownerId
  );
  assert.equal(
    renewedControl.kindData?.sessionOwnerLeaseGeneration,
    testSessionOwnerToken('session-node', 3n).leaseGeneration
  );
  assert.equal(
    runtime.registry.binding(actor.ref)?.sessionOwnerId,
    testSessionOwnerToken('session-node', 3n).ownerId
  );
  const tombstoneHeader = encodeBoundSessionBindHeader(
    45n,
    {
      actor: actor.ref,
      targetNodeGeneration: 3n,
      authorityOwnerGeneration: actor.authorityOwnerGeneration,
      ownerLeaseGeneration: 3n
    },
    'session-linearized',
    { state: 'tombstone', retiredGeneration: 11n }
  );
  assert.equal(
    await ingress?.({
      command: M6bServiceWireCommand.boundSessionBind,

      sourceRoutingId: 'session-node',
      sourceNodeGeneration: 3n,
      requestSequence: 11n,
      parts: [tombstoneHeader]
    }),
    'infrastructure'
  );
  assert.equal(replies.length, 3);
  assert.equal(runtime.registry.binding(actor.ref)?.bindingGeneration, 11n);
  assert.deepEqual(mailbox[0]!.stateful?.kindData, {
    kind: 'actorBinding',
    transition: 'tombstone',
    actor: actor.ref,
    actorNodeGeneration: 3n,
    authorityOwnerGeneration: actor.authorityOwnerGeneration,
    ownerLeaseGeneration: 3n,
    bindingGeneration: 11n,
    sessionNodeRid: 'session-node',
    sessionRid: 'session-linearized',
    sessionOwnerNodeGeneration: 3n,
    sessionOwnerId: testSessionOwnerToken('session-node', 3n).ownerId,
    sessionOwnerLeaseGeneration: testSessionOwnerToken('session-node', 3n).leaseGeneration
  });
  assert.equal(mailbox.shift()!.stateful!.reply(RequestResult.Ok, 0), true);
  assert.equal(runtime.registry.binding(actor.ref), undefined);
  assert.equal(
    decodeStatefulReply(replies[3]![0]!, 45n, 'streamUnbind').terminalResult,
    RequestResult.Ok
  );
  runtime.close();
});

test('concurrent remote bind completions publish the newest Session-owner generation', async () => {
  const requests: Array<{
    readonly correlation: bigint;
    readonly resolve: (parts: readonly Buffer[]) => void;
  }> = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 3n } })
    },
    mailbox: { tryEnqueue: () => true },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress() {},
    requestService(_targetNodeRid: string, parts: readonly Buffer[]) {
      const header = decodeStatefulHeader(parts[0]!);
      if (header.kind !== 'boundSessionBind') {
        throw new Error(`Unexpected request kind '${header.kind}'.`);
      }
      return new Promise<readonly Buffer[]>((resolve) => {
        requests.push({ correlation: header.correlation, resolve });
      });
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = withTestSessionOwners(new ServiceStatefulRuntime(raw, 'session-owner', 3n));
  const actor: ServiceActorRef = {
    nodeRid: 'actor-node',
    actorId: 'actor-concurrent-session-bind',
    generation: 7n
  };
  const authorityOwnerGeneration = 9n;
  runtime.rememberActorRoute({
    actor,
    targetNodeGeneration: 3n,
    authorityOwnerGeneration,
    ownerLeaseGeneration: 10n
  });
  try {
    const first = runtime.bindSession('session-a', actor, 1_000, async () => true).promise;
    const second = runtime.bindSession('session-b', actor, 1_000, async () => true).promise;
    assert.equal(requests.length, 2);
    assert.equal(runtime.allSessionBindings().length, 0);

    requests[0]!.resolve([
      encodeStatefulReply(requests[0]!.correlation, RequestResult.Ok, 0, {
        kind: 'streamBind',
        bindingGeneration: 1n,
        authorityOwnerGeneration
      })
    ]);
    assert.equal((await first).terminalResult, RequestResult.Ok);
    assert.deepEqual(
      runtime.sessionBindings('session-a').map((value) => value.bindingGeneration),
      [1n]
    );

    requests[1]!.resolve([
      encodeStatefulReply(requests[1]!.correlation, RequestResult.Ok, 0, {
        kind: 'streamBind',
        bindingGeneration: 2n,
        authorityOwnerGeneration
      })
    ]);
    assert.equal((await second).terminalResult, RequestResult.Ok);
    assert.equal(runtime.sessionBindings('session-a').length, 0);
    assert.deepEqual(
      runtime.sessionBindings('session-b').map((value) => value.bindingGeneration),
      [2n]
    );
  } finally {
    runtime.close();
  }
});

test('remote Session bind publishes its exact Location fence for the first Actor relay', async () => {
  const bindHeaders: Array<ReturnType<typeof decodeStatefulHeader>> = [];
  const relayHeaders: Array<ReturnType<typeof decodeStatefulHeader>> = [];
  const raw = {
    topology: {
      peer: () => ({ descriptor: { lifecycleGeneration: 3n } })
    },
    mailbox: { tryEnqueue: () => true },
    isPeerRouteReady: (nodeRid: string, generation?: bigint) =>
      nodeRid === 'actor-node' && (generation === undefined || generation === 3n),
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress() {},
    requestService(_targetNodeRid: string, parts: readonly Buffer[]) {
      const header = decodeStatefulHeader(parts[0]!);
      if (header.kind !== 'boundSessionBind') {
        throw new Error(`Unexpected request kind '${header.kind}'.`);
      }
      bindHeaders.push(header);
      return Promise.resolve([
        encodeStatefulReply(header.correlation, RequestResult.Ok, 0, {
          kind: 'streamBind',
          bindingGeneration: 1n,
          authorityOwnerGeneration: 9n
        })
      ]);
    },
    sendApplication(_targetNodeRid: string, parts: readonly Buffer[]) {
      relayHeaders.push(decodeStatefulHeader(parts[0]!));
      return true;
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = withTestSessionOwners(new ServiceStatefulRuntime(raw, 'session-owner', 3n));
  const actor: ServiceActorRef = {
    nodeRid: 'actor-node',
    actorId: 'actor-exact-session-bind',
    generation: 7n
  };
  const exactAuthority = {
    targetNodeGeneration: 3n,
    authorityOwnerGeneration: 9n,
    ownerLeaseGeneration: 10n
  };
  runtime.rememberActorRoute({
    actor,
    ...exactAuthority,
    ownerLeaseGeneration: 3n
  });

  try {
    const completion = await runtime.bindSession(
      'session',
      actor,
      1_000,
      async () => true,
      undefined,
      exactAuthority
    ).promise;
    assert.equal(completion.terminalResult, RequestResult.Ok);
    assert.equal(bindHeaders.length, 1);
    const bindHeader = bindHeaders[0]!;
    assert.equal(bindHeader.kind, 'boundSessionBind');
    if (bindHeader.kind === 'boundSessionBind') {
      assert.deepEqual(bindHeader.actor, { actor, ...exactAuthority });
    }

    assert.equal(
      await runtime.sendSessionToActor('session', actor, {
        packetName: 'JoinWorldReq',
        contentType: 'application/json',
        payload: Buffer.from('{}')
      }),
      SubmitResult.Ok
    );
    assert.equal(relayHeaders.length, 1);
    const relayHeader = relayHeaders[0]!;
    assert.equal(relayHeader.kind, 'actorSend');
    if (relayHeader.kind === 'actorSend') {
      assert.deepEqual(relayHeader.target, { actor, ...exactAuthority });
    }
  } finally {
    runtime.close();
  }
});

test('startup recovery scans steady authorities without publishing source routes', async () => {
  const ready = instanceAuthoritySnapshot({
    spotId: 'tenant:42',
    meshName: 'mesh-b',
    nodeRid: 'node-b',
    storeVersion: 'store-v1',
    authorityOwnerGeneration: 7n,
    state: 'ready'
  });
  const store = new ReconcileAuthorityStore([['row:tenant:42', ready]]);
  const node = new RecordingAuthorityNode('mesh-b', 'node-b');
  const runtime = new ZLinkStatefulAuthorityRouteRuntime({
    store,
    meshNodes: new Map([['mesh-b', node as unknown as ZLinkBackendMeshNode]]),
    pageSize: 1,
    reportError: (error) => {
      throw error;
    }
  });
  await runtime.start();
  assert.deepEqual(store.readKeys, []);
  assert.equal(node.remembered.length, 0);
  assert.equal(node.intents.length, 0);
  assert.equal(node.forgotten.length, 0);
  assert.equal(node.forgottenIntents.length, 0);
});

test('local Instance publication rejects an older expected-current route', async () => {
  const raw = {
    topology: { peer: () => undefined },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress() {},
    sendService: () => true
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 1n);
  const routeV1: ServiceInstanceRouteFence = {
    targetNodeRid: 'node-a',
    targetNodeGeneration: 1n,
    targetSpotId: 'tenant:race',
    objectGeneration: 11n,
    ownerId: 'owner-a',
    authorityOwnerGeneration: 7n,
    leaseGeneration: 5n,
    storeVersion: 'store-v1'
  };
  const routeV2 = { ...routeV1, storeVersion: 'store-v2' };
  const directV1 = {
    spot: { spotId: routeV1.targetSpotId, generation: routeV1.objectGeneration },
    targetNodeRid: routeV1.targetNodeRid,
    targetNodeGeneration: routeV1.targetNodeGeneration,
    authorityOwnerGeneration: routeV1.authorityOwnerGeneration,
    ownerLeaseGeneration: routeV1.leaseGeneration,
    storeVersion: routeV1.storeVersion
  };
  const directV2 = { ...directV1, storeVersion: routeV2.storeVersion };

  runtime.registerInstanceIntent('TenantWorker', routeV1, null);
  runtime.rememberSpotRoute(directV1, null);
  // The live terminal completion advances the opaque StoreVersion.
  runtime.registerInstanceIntent('TenantWorker', routeV2);
  runtime.rememberSpotRoute(directV2);
  // An older local completion must not replace the live v2 route.
  runtime.registerInstanceIntent('TenantWorker', routeV1, routeV1);
  runtime.rememberSpotRoute(directV1, directV1);
  // An already-current route remains valid with the earlier expected fence.
  runtime.registerInstanceIntent('TenantWorker', routeV2, routeV1);
  runtime.rememberSpotRoute(directV2, directV1);

  assert.equal(
    runtime[inspectRuntime]().instanceRoute(routeV1.targetSpotId)?.storeVersion,
    'store-v2'
  );
  assert.equal(
    runtime[inspectRuntime]().directSpotRoute(routeV1.targetSpotId)?.storeVersion,
    'store-v2'
  );
  runtime.close();
});

test('startup authority recovery refuses startup when the recovery scan expires', async () => {
  const store = new ReconcileAuthorityStore([]);
  store.scanExpired = true;
  const runtime = new ZLinkStatefulAuthorityRouteRuntime({
    store,
    meshNodes: new Map(),
    pageSize: 1,
    reportError: () => undefined
  });

  await assert.rejects(runtime.start(), /initial authority recovery scan expired/);
});

test('startup authority recovery restores the durable Instance inbox before startup returns', async () => {
  const recoveryEnvelope = encodeInstanceActivationRecoveryEnvelope({
    target: {
      targetSpotId: 'tenant:recover',
      stableType: 'TenantWorker',
      targetNodeRid: 'node-a',
      targetNodeGeneration: 1n,
      descriptorVersion: '1'
    },
    targetMeshName: 'mesh-a',
    sourceNodeRid: 'source-a',
    sourceNodeGeneration: 2n,
    operationKind: 'send',
    operation: { high: 1n, low: 7n },
    deadlineUnixMs: 99_999n,
    applicationPayloadFrame: encodeApplicationPayload({
      packetName: 'TenantRequest',
      contentType: 'application/octet-stream',
      payload: Buffer.from('recover')
    })
  });
  const snapshot = instanceAuthoritySnapshot({
    spotId: 'tenant:recover',
    meshName: 'mesh-a',
    nodeRid: 'node-a',
    storeVersion: 'store-recovery',
    authorityOwnerGeneration: 3n,
    state: 'ready',
    activationRecovery: {
      reference: 'relocation:recover',
      sha256: createHash('sha256').update(recoveryEnvelope).digest(),
      encodedSize: recoveryEnvelope.byteLength,
      inboxSequence: 1n,
      replayCursor: 0n
    }
  });
  const node = new RecordingAuthorityNode('mesh-a', 'node-a');
  const runtime = new ZLinkStatefulAuthorityRouteRuntime({
    store: new ReconcileAuthorityStore([['row:tenant:recover', snapshot]]),
    relocationStore: {
      put: async () => assert.fail('Recovery must not write a second root.'),
      read: async () => foundBlob(recoveryEnvelope),
      renew: async () => missingRenewal(),
      delete: async () => assert.fail('The authority adapter owns root deletion.')
    },
    meshNodes: new Map([['mesh-a', node as unknown as ZLinkBackendMeshNode]]),
    pageSize: 10,
    reportError: (error) => {
      throw error;
    }
  });

  await runtime.start();
  assert.equal(node.recovered.length, 1);
  assert.equal(node.recovered[0]!.envelope.target.targetSpotId, 'tenant:recover');
  assert.equal(node.recovered[0]!.route.storeVersion, 'store-recovery');

  const staleDescriptorNode = new RecordingAuthorityNode('mesh-a', 'node-a', undefined, 2n);
  const staleDescriptorRuntime = new ZLinkStatefulAuthorityRouteRuntime({
    store: new ReconcileAuthorityStore([['row:tenant:recover', snapshot]]),
    relocationStore: {
      put: async () => assert.fail('Recovery must not write a second root.'),
      read: async () => foundBlob(recoveryEnvelope),
      renew: async () => missingRenewal(),
      delete: async () => assert.fail('The authority adapter owns root deletion.')
    },
    meshNodes: new Map([['mesh-a', staleDescriptorNode as unknown as ZLinkBackendMeshNode]]),
    pageSize: 10,
    reportError: () => undefined
  });
  await staleDescriptorRuntime.start();
  assert.equal(staleDescriptorNode.recovered.length, 0);
  assert.equal(staleDescriptorNode.remembered.length, 0);
  assert.equal(staleDescriptorNode.intents.length, 0);
});

test('startup authority recovery exact-reads Ready Instance activation recovery candidates', async () => {
  const recovery = {
    reference: 'relocation:stale-ready',
    sha256: Buffer.alloc(32, 0x5a),
    encodedSize: 256,
    inboxSequence: 2n,
    replayCursor: 1n
  };
  const scanSnapshot = instanceAuthoritySnapshot({
    spotId: 'tenant:stale-ready',
    meshName: 'mesh-a',
    nodeRid: 'node-a',
    storeVersion: 'store-scan',
    authorityOwnerGeneration: 3n,
    state: 'ready',
    activationRecovery: recovery
  });
  const exactSnapshot = instanceAuthoritySnapshot({
    spotId: 'tenant:stale-ready',
    meshName: 'mesh-a',
    nodeRid: 'node-a',
    storeVersion: 'store-exact',
    authorityOwnerGeneration: 4n,
    state: 'ready'
  });
  const store = new ReconcileAuthorityStore([['row:tenant:stale-ready', exactSnapshot]]);
  store.scanOverrides.set('row:tenant:stale-ready', scanSnapshot);
  const node = new RecordingAuthorityNode('mesh-a', 'node-a');
  const runtime = new ZLinkStatefulAuthorityRouteRuntime({
    store,
    relocationStore: {
      put: async () => assert.fail('The exact Ready snapshot must not recover stale data.'),
      read: async () => assert.fail('The exact Ready snapshot has no recovery pointer.'),
      renew: async () => missingRenewal(),
      delete: async () => assert.fail('The exact Ready snapshot has no recovery pointer.')
    },
    meshNodes: new Map([['mesh-a', node as unknown as ZLinkBackendMeshNode]]),
    pageSize: 10,
    reportError: (error) => {
      throw error;
    }
  });

  await runtime.start();

  assert.deepEqual(store.readKeys, ['row:tenant:stale-ready']);
  assert.equal(node.recovered.length, 0);
  assert.equal(node.intents.length, 0);
  assert.equal(node.remembered.length, 0);
});

test('startup authority recovery resumes an exact Pending Instance reservation', async () => {
  const recoveryEnvelope = encodeInstanceActivationRecoveryEnvelope({
    target: {
      targetSpotId: 'tenant:pending',
      stableType: 'TenantWorker',
      targetNodeRid: 'node-a',
      targetNodeGeneration: 1n,
      descriptorVersion: '1'
    },
    targetMeshName: 'mesh-a',
    sourceNodeRid: 'source-a',
    sourceNodeGeneration: 2n,
    operationKind: 'send',
    operation: { high: 1n, low: 8n },
    deadlineUnixMs: 99_999n,
    applicationPayloadFrame: encodeApplicationPayload({
      packetName: 'TenantRequest',
      contentType: 'application/octet-stream',
      payload: Buffer.from('pending')
    })
  });
  const requestSha256 = createHash('sha256').update(recoveryEnvelope).digest();
  const snapshot = instanceAuthoritySnapshot({
    spotId: 'tenant:pending',
    meshName: 'mesh-a',
    nodeRid: 'node-a',
    storeVersion: 'store-pending',
    authorityOwnerGeneration: 3n,
    state: 'coldActivating',
    pendingCreation: {
      reservationId: 'reservation-pending',
      requestContentReference: 'relocation:pending',
      requestSha256,
      requestEncodedSize: BigInt(recoveryEnvelope.byteLength)
    }
  });
  const node = new RecordingAuthorityNode('mesh-a', 'node-a');
  const store = new ReconcileAuthorityStore([['row:tenant:pending', snapshot]]);
  const runtime = new ZLinkStatefulAuthorityRouteRuntime({
    store,
    relocationStore: {
      put: async () => assert.fail('Recovery must not write a second root.'),
      read: async () => foundBlob(recoveryEnvelope),
      renew: async () => missingRenewal(),
      delete: async () => assert.fail('The authority adapter owns root deletion.')
    },
    meshNodes: new Map([['mesh-a', node as unknown as ZLinkBackendMeshNode]]),
    pageSize: 10,
    reportError: (error) => {
      throw error;
    }
  });

  await runtime.start();
  assert.deepEqual(store.readKeys, ['row:tenant:pending']);
  assert.equal(node.recoveredPending.length, 1);
  assert.equal(node.recoveredPending[0]!.pending.reservationId, 'reservation-pending');
  assert.equal(node.recoveredPending[0]!.envelope.target.targetSpotId, 'tenant:pending');
});

test('production Instance authority adapter writes schema ColdActivating then Ready payloads', async () => {
  const storeNow = new Date('2026-10-07T00:00:00.000Z');
  const store = new ZLinkInMemoryAuthorityStore(
    { isOwnerLive: () => true, isTargetLive: () => true },
    () => new Date(storeNow)
  );
  const compareExchangeAuthority = store.compareExchangeAuthority.bind(store);
  let preserveAttempts = 0;
  store.compareExchangeAuthority = async (key, expected, mutation, signal) => {
    preserveAttempts += 1;
    if (preserveAttempts === 2) {
      throw new Error('simulated crash before recovery pointer release');
    }
    return await compareExchangeAuthority(key, expected, mutation, signal);
  };
  let recordedRequestReference: string | undefined;
  const reserve = store.reserve.bind(store);
  store.reserve = async (request, signal) => {
    recordedRequestReference =
      'requestContentReference' in request.intent
        ? request.intent.requestContentReference
        : undefined;
    return await reserve(request, signal);
  };
  let storedRequest: Uint8Array | undefined;
  let requestReference: ZLinkBlobReference | undefined;
  const relocationStore: ZLinkRelocationStore = {
    put: async (reference, payload) => {
      requestReference = reference;
      storedRequest = Buffer.from(payload);
      const now = new Date();
      return {
        kind: 'stored',
        expiresAt: new Date(now.getTime() + 60_000),
        storeNow: now
      };
    },
    read: async () => (storedRequest === undefined ? missingBlob() : foundBlob(storedRequest)),
    renew: async () => missingRenewal(),
    delete: async () => {
      throw new Error('simulated orphan cleanup failure');
    }
  };
  const authority = new ZLinkInstanceActivationAuthority({
    store,
    relocationStore,
    meshName: 'mesh-a',
    owner: () => ({ ownerId: 'owner-a', leaseGeneration: 5n })
  });
  const target = {
    targetNodeRid: 'node-a',
    targetNodeGeneration: 1n,
    targetSpotId: 'tenant:42',
    stableType: 'TenantWorker',
    targetMeshName: 'mesh',
    descriptorVersion: 'descriptor-v1'
  };
  assert.deepEqual(await authority.read(target), { kind: 'missing' });
  const reserved = await authority.reserve({
    target,
    sourceNodeRid: 'source-a',
    sourceNodeGeneration: 2n,
    operationKind: 'send',
    operation: { high: 1n, low: 2n },
    deadlineUnixMs: 99_999n,
    applicationPayloadFrame: encodeApplicationPayload({
      packetName: 'TenantRequest',
      contentType: 'application/octet-stream',
      payload: Buffer.from('create')
    })
  });
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') throw new Error('Instance reservation failed.');
  const creating = await store.readAuthority({
    value: encodeAuthorityKey('instance_spot', 'tenant:42').value
  } as ZLinkAuthorityKey);
  assert.equal(creating.kind, 'snapshot');
  if (creating.kind !== 'snapshot') throw new Error('Creating authority is missing.');
  assert.equal(decodeServiceReadySpotAuthority(creating.payload), undefined);
  assert.deepEqual(await authority.read(target), {
    kind: 'creating',
    objectGeneration: creating.objectGeneration,
    authorityOwnerGeneration: creating.authorityOwnerGeneration,
    authority: creating
  });
  assert.ok(storedRequest !== undefined);
  assert.equal(recordedRequestReference, requestReference?.value);
  assert.equal(decodeInstanceActivationRecoveryEnvelope(storedRequest!).targetMeshName, 'mesh-a');

  let readyCallbackRoute: ServiceInstanceRouteFence | undefined;
  let commitPromiseResolved = false;
  const resumedAuthority = new ZLinkInstanceActivationAuthority({
    store,
    relocationStore,
    meshName: 'mesh-a',
    owner: () => ({ ownerId: 'owner-a', leaseGeneration: 5n }),
    onReady: (_readyTarget, route) => {
      // The route projection must be updated before commit resolves so the
      // first application admission cannot observe a durable Ready without
      // its local target intent.
      assert.equal(commitPromiseResolved, false);
      readyCallbackRoute = route;
    }
  });
  const projection = creating.pendingCreation;
  if (projection === undefined) throw new Error('Pending creation projection is missing.');
  const resumed = await resumedAuthority.resume(target, {
    reservationId: projection.reservationId,
    storeVersion: creating.storeVersion.value,
    objectGeneration: creating.objectGeneration,
    authorityOwnerGeneration: creating.authorityOwnerGeneration,
    ownerId: creating.ownerId,
    ownerLeaseGeneration: creating.ownerLeaseGeneration,
    meshName: creating.allocation.descriptor.meshName,
    nodeRid: String(creating.allocation.descriptor.rid),
    nodeGeneration: creating.allocation.descriptorLifecycleGeneration,
    requestReference: projection.requestContentReference,
    requestSha256: projection.requestSha256,
    requestEncodedSize: projection.requestEncodedSize
  });
  assert.deepEqual(resumed, reserved.reservation);
  const commitPromise = resumedAuthority.commit(target, resumed, {
    kind: 'instance',
    stableType: 'TenantWorker',
    ref: { spotId: 'tenant:42', generation: reserved.reservation.attempt },
    authorityOwnerGeneration: creating.authorityOwnerGeneration
  } as never);
  void commitPromise.then(() => {
    commitPromiseResolved = true;
  });
  const committed = await commitPromise;
  assert.equal(committed.kind, 'committed');
  assert.deepEqual(readyCallbackRoute, committed.route);
  const committedSnapshot = await store.readAuthority({
    value: encodeAuthorityKey('instance_spot', 'tenant:42').value
  } as ZLinkAuthorityKey);
  assert.equal(committedSnapshot.kind, 'snapshot');
  if (committedSnapshot.kind !== 'snapshot') throw new Error('Ready authority is missing.');
  assert.equal(
    decodeServiceReadySpotAuthority(committedSnapshot.payload)?.activationRecovery?.reference,
    requestReference?.value
  );
  const ready = await resumedAuthority.read(target);
  assert.equal(ready.kind, 'ready');
  if (ready.kind === 'ready') {
    assert.equal(ready.route.targetSpotId, 'tenant:42');
    assert.equal(ready.route.storeVersion, committed.route.storeVersion);
  }
  await assert.rejects(
    resumedAuthority.complete(target, committed.route),
    /simulated crash before recovery pointer release/
  );
  const terminalRecorded = await store.readAuthority({
    value: encodeAuthorityKey('instance_spot', 'tenant:42').value
  } as ZLinkAuthorityKey);
  assert.equal(terminalRecorded.kind, 'snapshot');
  if (terminalRecorded.kind !== 'snapshot') {
    throw new Error('Terminal completion authority is missing.');
  }
  assert.deepEqual(decodeServiceReadySpotAuthority(terminalRecorded.payload)?.activationRecovery, {
    reference: requestReference?.value,
    sha256: createHash('sha256').update(storedRequest!).digest(),
    encodedSize: storedRequest!.byteLength,
    inboxSequence: 1n,
    replayCursor: 1n
  });
  assert.ok(storedRequest !== undefined);

  // A restarted authority observes the durable cursor and performs only the
  // pointer release; it must not need to repeat the terminal handler.
  store.compareExchangeAuthority = compareExchangeAuthority;
  const restartedAuthority = new ZLinkInstanceActivationAuthority({
    store,
    relocationStore,
    meshName: 'mesh-a',
    owner: () => ({ ownerId: 'owner-a', leaseGeneration: 5n })
  });
  let recoveryReleaseCount = 0;
  const recoveredLocal = new ServiceStatefulRuntime(
    {
      topology: {},
      setServiceIngress() {}
    } as unknown as RawServiceMeshRuntime,
    'node-a',
    1n
  );
  recoveredLocal.registerAsyncInstanceActivationAuthority(restartedAuthority);
  const recoveryNode = new RecordingAuthorityNode(
    'mesh-a',
    'node-a',
    async (recoveryTarget, route) => {
      recoveryReleaseCount += 1;
      const released = await recoveredLocal.completeRecoveredInstanceActivation(
        recoveryTarget,
        route,
        null
      );
      assert.ok(released);
      return released;
    }
  );
  const recoveryRuntime = new ZLinkStatefulAuthorityRouteRuntime({
    store,
    relocationStore,
    meshNodes: new Map([['mesh-a', recoveryNode as unknown as ZLinkBackendMeshNode]]),
    pageSize: 10,
    reportError: (error) => {
      throw error;
    }
  });
  await recoveryRuntime.start();
  assert.equal(recoveryReleaseCount, 1);
  assert.equal(recoveryNode.recovered.length, 0);
  const releasedSnapshot = await store.readAuthority({
    value: encodeAuthorityKey('instance_spot', 'tenant:42').value
  } as ZLinkAuthorityKey);
  assert.equal(releasedSnapshot.kind, 'snapshot');
  if (releasedSnapshot.kind !== 'snapshot') throw new Error('Released authority is missing.');
  assert.notEqual(releasedSnapshot.storeVersion.value, committed.route.storeVersion);
  assert.equal(
    recoveredLocal[inspectRuntime]().directSpotRoute('tenant:42')?.storeVersion,
    releasedSnapshot.storeVersion.value
  );
  assert.equal(
    decodeServiceReadySpotAuthority(releasedSnapshot.payload)?.activationRecovery,
    undefined
  );
  assert.ok(storedRequest !== undefined);
  recoveredLocal.close();
});

test('production Instance Ready commit Store rejection is exposed as RequestFailed with the original cause', async () => {
  const store = new ZLinkInMemoryAuthorityStore({
    isOwnerLive: () => true,
    isTargetLive: () => true
  });
  const requestPayloads = new Map<string, Uint8Array>();
  const relocationStore: ZLinkRelocationStore = {
    put: async (reference, payload) => {
      requestPayloads.set(reference.value, Buffer.from(payload));
      const now = new Date();
      return {
        kind: 'stored',
        expiresAt: new Date(now.getTime() + 60_000),
        storeNow: now
      };
    },
    read: async (reference) => {
      const payload = requestPayloads.get(reference.value);
      return payload === undefined ? missingBlob() : foundBlob(payload);
    },
    renew: async () => missingRenewal(),
    delete: async (reference) => {
      requestPayloads.delete(reference.value);
    }
  };
  const authority = new ZLinkInstanceActivationAuthority({
    store,
    relocationStore,
    meshName: 'mesh-a',
    owner: () => ({ ownerId: 'owner-a', leaseGeneration: 5n })
  });
  const target = {
    targetNodeRid: 'node-a',
    targetNodeGeneration: 1n,
    targetSpotId: 'tenant:commit-fault',
    stableType: 'TenantWorker',
    targetMeshName: 'mesh',
    descriptorVersion: 'descriptor-v1'
  };
  const reserved = await authority.reserve({
    target,
    sourceNodeRid: 'source-a',
    sourceNodeGeneration: 2n,
    operationKind: 'send',
    operation: { high: 1n, low: 2n },
    deadlineUnixMs: 99_999n,
    applicationPayloadFrame: encodeApplicationPayload({
      packetName: 'TenantRequest',
      contentType: 'application/octet-stream',
      payload: Buffer.from('create')
    })
  });
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') return;
  const creating = await store.readAuthority({
    value: encodeAuthorityKey('instance_spot', target.targetSpotId).value
  } as ZLinkAuthorityKey);
  assert.equal(creating.kind, 'snapshot');
  if (creating.kind !== 'snapshot') return;
  const commitFault = new Error('Instance commit unavailable');
  store.commit = async () => {
    throw commitFault;
  };
  await assert.rejects(
    () =>
      authority.commit(target, reserved.reservation, {
        kind: 'instance',
        stableType: target.stableType,
        ref: {
          spotId: target.targetSpotId,
          generation: reserved.reservation.attempt
        },
        authorityOwnerGeneration: creating.authorityOwnerGeneration
      } as never),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InternalFailure &&
      error.cause === commitFault
  );
});

test('concurrent Instance activation CAS loser returns Unavailable without waiting or routing to the winner', async () => {
  const store = new ZLinkInMemoryAuthorityStore({
    isOwnerLive: () => true,
    isTargetLive: () => true
  });
  const roots = new Map<string, Buffer>();
  const relocationStore: ZLinkRelocationStore = {
    put: async (reference, payload) => {
      const bytes = Buffer.from(payload);
      roots.set(reference.value, bytes);
      const now = new Date();
      return {
        kind: 'stored',
        expiresAt: new Date(now.getTime() + 60_000),
        storeNow: now
      };
    },
    read: async (reference) => {
      const payload = roots.get(reference.value);
      return payload === undefined ? missingBlob() : foundBlob(payload);
    },
    renew: async () => missingRenewal(),
    delete: async () => {
      throw new Error('simulated CAS-loser orphan cleanup failure');
    }
  };
  const winnerAuthority = new ZLinkInstanceActivationAuthority({
    store,
    relocationStore,
    meshName: 'mesh-a',
    owner: () => ({ ownerId: 'owner-a', leaseGeneration: 1n })
  });
  const loserAuthority = new ZLinkInstanceActivationAuthority({
    store,
    relocationStore,
    meshName: 'mesh-a',
    owner: () => ({ ownerId: 'owner-b', leaseGeneration: 1n })
  });
  const winnerTarget = {
    targetNodeRid: 'winner-node',
    targetNodeGeneration: 3n,
    targetSpotId: 'tenant:concurrent',
    stableType: 'TenantWorker',
    descriptorVersion: 'winner-descriptor'
  };
  const loserTarget = {
    ...winnerTarget,
    targetNodeRid: 'loser-node',
    targetNodeGeneration: 4n,
    descriptorVersion: 'loser-descriptor'
  };
  const activation = {
    sourceNodeRid: 'source',
    sourceNodeGeneration: 7n,
    operationKind: 'send' as const,
    operation: { high: 9n, low: 1n },
    deadlineUnixMs: BigInt(Date.now() + 2_000),
    applicationPayloadFrame: encodeApplicationPayload({
      packetName: 'FirstMessage',
      contentType: 'application/octet-stream',
      payload: Buffer.from('concurrent')
    })
  };
  const winner = await winnerAuthority.reserve({
    ...activation,
    target: winnerTarget
  });
  assert.equal(winner.kind, 'reserved');
  if (winner.kind !== 'reserved') throw new Error('Winner did not reserve activation.');

  const loser = loserAuthority.reserve({
    ...activation,
    target: loserTarget
  });
  await assert.rejects(
    () => loser,
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  const stillReserved = await store.readAuthority(
    encodeAuthorityKey('instance_spot', winnerTarget.targetSpotId)
  );
  assert.equal(stillReserved.kind, 'snapshot');
  if (stillReserved.kind !== 'snapshot') throw new Error('Winner reservation is missing.');
  assert.equal(stillReserved.allocation.state, 'reserved');
  assert.equal(roots.size, 2);
});

test('raw backend dispatches Spot requests and Actor sends through M6B owners', async () => {
  const nonce = `${process.pid}-${Date.now()}`;
  const endpoint = `inproc://zlink-m6b-node-${nonce}`;
  const backend = new ZLinkNodeRawMeshBackend(
    'm6b-mesh',
    'm6b-node',
    new ZLinkNodeRawBindingPort(),
    hostApplicationJobQueue()
  );
  backend.setBind(endpoint);
  backend.addChannelName('events');
  backend.setSessionOwnerDescriptors({
    local: () => testSessionOwnerToken('m6b-node', backend.status().lifecycleGeneration),
    peer: async (peerRid, peerGeneration) => testSessionOwnerToken(peerRid, peerGeneration)
  });
  backend.start();
  const instanceRoute = {
    targetNodeRid: 'm6b-node',
    targetNodeGeneration: backend.status().lifecycleGeneration,
    targetSpotId: 'tenant:42',
    objectGeneration: 1n,
    ownerId: 'owner-a',
    authorityOwnerGeneration: 1n,
    leaseGeneration: 1n,
    storeVersion: 'store-v1'
  };
  // The local activation commit publishes the confirmed Instance intent.
  backend.registerInstanceIntent('TenantWorker', instanceRoute);
  backend.rememberSpotRoute({
    spot: { spotId: instanceRoute.targetSpotId, generation: instanceRoute.objectGeneration },
    targetNodeRid: instanceRoute.targetNodeRid,
    targetNodeGeneration: instanceRoute.targetNodeGeneration,
    authorityOwnerGeneration: instanceRoute.authorityOwnerGeneration,
    ownerLeaseGeneration: instanceRoute.leaseGeneration,
    storeVersion: instanceRoute.storeVersion
  });
  try {
    const targetSpot = backend.getOrCreateSpot('spot-target').spot;
    const sourceSpot = backend.entrySpot();
    const spotRoute = {
      spot: {
        spotId: 'spot-target',
        generation: targetSpot.status().lifecycleGeneration
      },
      targetNodeRid: 'm6b-node',
      targetNodeGeneration: backend.status().lifecycleGeneration,
      authorityOwnerGeneration: targetSpot.status().lifecycleGeneration,
      ownerLeaseGeneration: 1n,
      storeVersion: 'spot-store-v1'
    };
    backend.rememberSpotRoute(spotRoute);
    const operation = sourceSpot.requestToSpot(
      'm6b-node',
      'spot-target',
      targetSpot.status().lifecycleGeneration,
      Buffer.from('spot-request'),
      { timeoutMs: 2_000, routeFence: spotRoute }
    );
    const receivedSpot = await drainOne(backend, ReadyDomain.Application);
    assert.equal(receivedSpot.kind, ReceiveKind.SpotRequest);
    assert.equal(String(receivedSpot.sourceSpotId), 'm6b-node');
    assert.equal(receivedSpot.parts[0]!.toBytes().toString(), 'spot-request');
    assert.equal(receivedSpot.reply(Buffer.from('spot-reply')), SubmitResult.Ok);
    closeParts(receivedSpot);

    const completion = await drainOne(backend, ReadyDomain.Infrastructure);
    assert.deepEqual(completion.operationId, operation);
    assert.equal(completion.terminalResult, RequestResult.Ok);
    assert.equal(completion.parts[0]!.toBytes().toString(), 'spot-reply');
    closeParts(completion);

    const actor = backend.createActor('actor-target');
    const actorRoute = {
      actor,
      targetNodeGeneration: backend.status().lifecycleGeneration,
      authorityOwnerGeneration: actor.generation,
      ownerLeaseGeneration: 43n
    };
    assert.equal(
      await backend.sendToActor(actor, Buffer.from('actor-send'), { routeFence: actorRoute }),
      SubmitResult.Ok
    );
    const receivedActor = await drainOne(backend, ReadyDomain.Application);
    assert.equal(receivedActor.kind, ReceiveKind.ActorSend);
    assert.equal(receivedActor.kindData, null);
    assert.equal(receivedActor.parts[0]!.toBytes().toString(), 'actor-send');
    assert.deepEqual(receivedActor.messageFollowOrigin?.target, actorRoute);
    closeParts(receivedActor);

    const actorRequest = backend.requestToActor(actor, Buffer.from('actor-request'), {
      routeFence: actorRoute
    });
    const receivedRequest = await drainOne(backend, ReadyDomain.Application);
    assert.equal(receivedRequest.kind, ReceiveKind.ActorRequest);
    assert.deepEqual(receivedRequest.messageFollowOrigin?.target, actorRoute);
    assert.equal(receivedRequest.parts[0]!.toBytes().toString(), 'actor-request');
    assert.equal(receivedRequest.reply(Buffer.from('actor-reply')), SubmitResult.Ok);
    closeParts(receivedRequest);
    const actorCompletion = await drainOne(backend, ReadyDomain.Infrastructure);
    assert.deepEqual(actorCompletion.operationId, actorRequest);
    assert.equal(actorCompletion.terminalResult, RequestResult.Ok);
    assert.equal(actorCompletion.parts[0]!.toBytes().toString(), 'actor-reply');
    closeParts(actorCompletion);

    const instanceOperation = backend.requestInstanceSpot(
      instanceRoute,
      Buffer.from('instance-request'),
      2_000,
      'm6b-node'
    );
    const instance = await drainOne(backend, ReadyDomain.Application);
    assert.equal(instance.kind, ReceiveKind.InstanceSpotActivation);
    assert.equal(instance.parts[0]!.toBytes().toString(), 'instance-request');
    assert.equal(instance.reply(Buffer.from('instance-reply')), SubmitResult.Ok);
    closeParts(instance);
    const instanceCompletion = await drainOne(backend, ReadyDomain.Infrastructure);
    assert.deepEqual(instanceCompletion.operationId, instanceOperation);
    assert.equal(instanceCompletion.parts[0]!.toBytes().toString(), 'instance-reply');
    closeParts(instanceCompletion);

    const delivered: Buffer[] = [];
    const streamState: FakeStreamState = {
      disconnected: false,
      backpressured: false,
      disconnectCount: 0
    };
    const sessionService = backend.createStreamSessionService(
      createFakeStream(delivered, streamState)
    );
    // Since #933 every bound-session STREAM frame carries the Actor slot the
    // Session binding owner issued; this raw harness stands in for that owner.
    registerServiceSessionBindingIngressPort(sessionService, {
      actorSlot: async () => 1
    });
    sessionService.start();
    const bindOperation = sessionService.bindActor('session-a', actor, 2_000);
    const bindControl = await drainOne(backend, ReadyDomain.Infrastructure);
    assert.equal(bindControl.kind, ReceiveKind.ActorBinding);
    assert.equal(bindControl.reply(Buffer.alloc(0)), SubmitResult.Ok);
    closeParts(bindControl);
    const bindCompletion = await drainOne(backend, ReadyDomain.Infrastructure);
    assert.deepEqual(bindCompletion.operationId, bindOperation);
    assert.equal(bindCompletion.terminalResult, RequestResult.Ok);
    const binding = sessionService.bindings('session-a')[0]!;
    assert.equal(
      await backend.sendActorBoundSession(
        actor,
        binding.bindingGeneration,
        boundSessionFrame('session-message')
      ),
      SubmitResult.Ok
    );
    assert.deepEqual(delivered.map(deliveredBoundSessionText), ['session-message']);

    // The binding async terminal owns the exact WRITABLE wait and resubmit.
    streamState.backpressured = true;
    let pendingSettled = false;
    const pendingSend = backend
      .sendActorBoundSession(
        actor,
        binding.bindingGeneration,
        boundSessionFrame('backpressured-session-message')
      )
      .finally(() => {
        pendingSettled = true;
      });
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.equal(pendingSettled, false);
    assert.deepEqual(delivered.map(deliveredBoundSessionText), ['session-message']);
    streamState.backpressured = false;
    streamState.releaseWritable?.();
    assert.equal(await pendingSend, SubmitResult.Ok);
    assert.deepEqual(delivered.map(deliveredBoundSessionText), [
      'session-message',
      'backpressured-session-message'
    ]);

    // A typed capacity terminal is preserved without deleting the session.
    streamState.nextSubmitError = new SubmitError(SubmitResult.Backpressured);
    assert.equal(
      await backend.sendActorBoundSession(
        actor,
        binding.bindingGeneration,
        boundSessionFrame('capacity-terminal')
      ),
      SubmitResult.Backpressured
    );
    assert.equal(
      await backend.sendActorBoundSession(
        actor,
        binding.bindingGeneration,
        boundSessionFrame('resumed-session-message')
      ),
      SubmitResult.Ok
    );
    assert.deepEqual(delivered.map(deliveredBoundSessionText), [
      'session-message',
      'backpressured-session-message',
      'resumed-session-message'
    ]);

    // A lost peer route (NotConnected, or Core NotFound for a removed RID) is
    // reported as NotConnected: route loss is Unavailable, not target absence
    // (01-submit-and-completion §7 :296). It requests the existing
    // monitor-driven close. A local Terminated socket is shutting down, is
    // returned as is and needs no peer disconnect (:297, #30, #265).
    for (const [terminal, expected, disconnects] of [
      [SubmitResult.NotConnected, SubmitResult.NotConnected, 1],
      [SubmitResult.NotFound, SubmitResult.NotConnected, 1],
      [SubmitResult.Terminated, SubmitResult.Terminated, 0]
    ] as const) {
      const before = streamState.disconnectCount;
      streamState.nextSubmitError = new SubmitError(terminal);
      assert.equal(
        await backend.sendActorBoundSession(
          actor,
          binding.bindingGeneration,
          boundSessionFrame(`close-terminal-${terminal}`)
        ),
        expected,
        `result after ${terminal}`
      );
      assert.equal(
        streamState.disconnectCount - before,
        disconnects,
        `disconnects after ${terminal}`
      );
    }

    // Non-terminal/programming errors are not converted into session close.
    const unknownDeliveryError = new Error('unknown STREAM delivery failure');
    const disconnectsBeforeUnknownError = streamState.disconnectCount;
    streamState.nextSubmitError = unknownDeliveryError;
    await assert.rejects(
      backend.sendActorBoundSession(
        actor,
        binding.bindingGeneration,
        boundSessionFrame('unknown-error-message')
      ),
      (error) => error === unknownDeliveryError
    );
    assert.equal(streamState.disconnectCount, disconnectsBeforeUnknownError);
    assert.equal(
      await backend.sendActorBoundSession(
        actor,
        binding.bindingGeneration,
        boundSessionFrame('after-unknown-message')
      ),
      SubmitResult.Ok
    );
    const unbindOperation = sessionService.unbindActor(
      'session-a',
      actor,
      binding.bindingGeneration,
      2_000
    );
    const unbindCompletion = await drainOne(backend, ReadyDomain.Infrastructure);
    assert.deepEqual(unbindCompletion.operationId, unbindOperation);
    assert.equal(unbindCompletion.terminalResult, RequestResult.Ok);
    assert.equal(sessionService.bindings('session-a').length, 0);
    sessionService.close();

    targetSpot.setSubscription('events', 'room-*');
    const publisher = backend.createPublisher();
    publisher.publish('events', 'room-42', Buffer.from('multicast'));
    const multicast = await drainOne(backend, ReadyDomain.Application);
    assert.equal(multicast.kind, ReceiveKind.SpotMulticast);
    assert.equal(multicast.channelName, 'events');
    assert.equal(multicast.topic, 'room-42');
    assert.equal(multicast.parts[0]!.toBytes().toString(), 'multicast');
    closeParts(multicast);
    publisher.close();

    const staleGeneration = targetSpot.status().lifecycleGeneration;
    targetSpot.close();
    const staleOperation = sourceSpot.requestToSpot(
      'm6b-node',
      'spot-target',
      staleGeneration,
      Buffer.from('stale'),
      { timeoutMs: 2_000, routeFence: spotRoute }
    );
    const staleCompletion = await drainOne(backend, ReadyDomain.Infrastructure);
    assert.deepEqual(staleCompletion.operationId, staleOperation);
    assert.equal(staleCompletion.terminalResult, RequestResult.Conflict);
    assert.equal(staleCompletion.failureCode, code.actorLocationStale);
  } finally {
    await backend.close();
  }
});

test('closed raw backend accepts a completed Instance Close notification', async () => {
  const backend = new ZLinkNodeRawMeshBackend(
    'm6b-mesh',
    'm6b-node',
    new ZLinkNodeRawBindingPort()
  );
  await backend.close();
  assert.doesNotThrow(() => backend.completeClosedInstance('tenant:closed', 8n));
});

test('public SpotId call reaches production host Missing Instance placement without raw runtime access', async () => {
  const submissions: Array<{
    readonly target: {
      readonly targetNodeRid: string;
      readonly targetNodeGeneration: bigint;
      readonly targetSpotId: string;
      readonly stableType: string;
      readonly descriptorVersion: string;
    };
    readonly deadline: bigint;
    readonly metadata?: ReadonlyMap<string, string>;
  }> = [];
  let requested = false;
  const node = {
    selectObjectPlacement(stableType: string) {
      assert.equal(stableType, 'chat-room');
      return {
        kind: 'selected',
        target: {
          targetNodeRid: 'node-b',
          targetNodeGeneration: 7n,
          descriptorVersion: '11'
        }
      };
    },
    async sendToMissingInstanceSpot(
      target: (typeof submissions)[number]['target'],
      _parts: unknown,
      deadline: bigint,
      _source?: string,
      metadata?: ReadonlyMap<string, string>
    ) {
      submissions.push({ target, deadline, metadata });
      return SubmitResult.Ok;
    },
    requestToMissingInstanceSpot() {
      requested = true;
      return { high: 9n, low: 1n };
    }
  } as unknown as ZLinkBackendMeshNode;
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          'missing'
        );
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('Ready route must not be used for Missing authority.');
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw new Error('request is not used by this test.');
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['mesh'],
    meshNode: () => node,
    completions: () =>
      ({
        async submit(operation: () => { readonly high: bigint; readonly low: bigint }) {
          operation();
          return {
            terminalResult: 0,
            failureCode: 0,
            operationKind: 39,
            kindData: null,
            parts: encodeChannelReplyParts(
              {
                kind: ZLinkChannelMessageKind.Request,
                channelName: 'mesh',
                messageName: 'Ping',
                contentType: 'application/json',
                correlationId: '1',
                deadline: null,
                topic: null,
                metadata: {}
              },
              'ready-reply'
            ).map((part) => (part instanceof Message ? part : toBindingMessage(part)))
          };
        }
      }) as never,
    defaultRequestTimeoutMs: 5_000
  });
  const outbound = new DefaultZLinkSpotOutbound({
    serial: new ZLinkSpotSerialTurnExecutor(),
    meshName: 'mesh',
    addressTransport: address
  });

  class Notice {
    readonly text = 'hello';
  }
  await outbound
    .sendToSpot('instance-42', new Notice())
    .metadata('trace', 'abc')
    .instanceSpot('chat-room')
    .inMesh('mesh')
    .submit();

  assert.equal(submissions.length, 1);
  assert.deepEqual(submissions[0]?.target, {
    targetNodeRid: 'node-b',
    targetNodeGeneration: 7n,
    targetMeshName: 'mesh',
    descriptorVersion: '11',
    targetSpotId: 'instance-42',
    stableType: 'chat-room'
  });
  assert.equal(submissions[0]?.metadata?.get('trace'), 'abc');
  assert.ok((submissions[0]?.deadline ?? 0n) > BigInt(Date.now()));

  await outbound
    .sendToSpot('instance-absent-metadata', new Notice())
    .instanceSpot('chat-room')
    .inMesh('mesh')
    .submit();
  await outbound
    .sendToSpot('instance-empty-metadata', new Notice())
    .metadata(ZLinkMessageMetadataEmpty)
    .instanceSpot('chat-room')
    .inMesh('mesh')
    .submit();
  assert.equal(submissions[1]?.metadata, undefined);
  assert.equal(submissions[2]?.metadata?.size, 0);

  class Ping {}
  const reply = await outbound
    .requestToSpot('instance-43', new Ping())
    .instanceSpot('chat-room')
    .inMesh('mesh')
    .timeout(250)
    .submit<string>();
  assert.equal(reply, 'ready-reply');
  assert.equal(requested, true);
});

test('Missing Instance distinguishes unsupported types from exhausted placement capacity', async () => {
  for (const mode of ['zeroTypes', 'noEligible'] as const) {
    const address = new ZLinkHostSpotAddressTransport({
      resolver: () => ({
        async resolve() {
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
            'missing'
          );
        }
      }),
      routed: {
        async sendToSpot() {
          throw new Error('Ready route must not be used.');
        },
        requestToSpot() {
          return prepareZLinkRequestReply(
            (async () => {
              throw new Error('Ready route must not be used.');
            })(),
            identityRequestReply
          );
        }
      },
      meshNames: () => ['mesh'],
      isMeshConfigured: () => true,
      meshNode: () =>
        ({
          instanceSpotPlacementTypes() {
            return mode === 'zeroTypes' ? [] : ['room'];
          },
          selectObjectPlacement() {
            return { kind: 'capacity' };
          }
        }) as never,
      completions: () => undefined,
      defaultRequestTimeoutMs: 100
    });
    const call = {
      instanceSpot: true,
      initialMeshName: 'mesh',
      metadata: new Map<string, string>()
    };
    if (mode === 'zeroTypes') {
      assert.deepEqual(await address.sendToSpotAddress('missing-room', { hello: true }, call), {
        status: ZLinkSubmitStatus.TargetNotFound
      });
      await assert.rejects(
        () => address.requestToSpotAddress('missing-room', { hello: true }, call),
        (error: unknown) =>
          error instanceof ZLinkFrameworkException &&
          error.kind === ZLinkFrameworkErrorKind.NotFound
      );
    } else {
      await assert.rejects(
        () => address.sendToSpotAddress('missing-room', { hello: true }, call),
        (error: unknown) =>
          error instanceof ZLinkFrameworkException &&
          error.kind === ZLinkFrameworkErrorKind.Unavailable
      );
      await assert.rejects(
        () => address.requestToSpotAddress('missing-room', { hello: true }, call),
        (error: unknown) =>
          error instanceof ZLinkFrameworkException &&
          error.kind === ZLinkFrameworkErrorKind.Unavailable
      );
    }
  }
});

test('Missing Instance placement capacity fails without polling or retaining a call timer', async () => {
  let selectionAttempts = 0;
  const node = {
    instanceSpotPlacementTypes() {
      return ['chat-room'];
    },
    selectObjectPlacement(stableType: string) {
      assert.equal(stableType, 'chat-room');
      selectionAttempts += 1;
      return {
        kind: 'capacity'
      };
    },
    requestToMissingInstanceSpot() {
      return { high: 9n, low: 1n };
    }
  } as unknown as ZLinkBackendMeshNode;
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          'missing'
        );
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('Ready route must not be used.');
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw new Error('Ready route must not be used.');
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['mesh'],
    meshNode: () => node,
    completions: () =>
      ({
        async submit(operation: () => { readonly high: bigint; readonly low: bigint }) {
          operation();
          return {
            terminalResult: 0,
            failureCode: 0,
            operationKind: 39,
            kindData: null,
            parts: encodeChannelReplyParts(
              {
                kind: ZLinkChannelMessageKind.Request,
                channelName: 'mesh',
                messageName: 'Ping',
                contentType: 'application/json',
                correlationId: '1',
                deadline: null,
                topic: null,
                metadata: {}
              },
              'delayed-reply'
            ).map((part) => (part instanceof Message ? part : toBindingMessage(part)))
          };
        }
      }) as never,
    defaultRequestTimeoutMs: 200
  });

  class DelayedPing {}
  await assert.rejects(
    () =>
      address.requestToSpotAddress('delayed-room', new DelayedPing(), {
        instanceSpot: true,
        instanceSpotType: 'chat-room',
        initialMeshName: 'mesh',
        timeoutMs: 200
      }),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(selectionAttempts, 1);
});

test('Missing Instance request classifies an actorLocationStale terminal as Unavailable', async (context) => {
  const originalPerformanceNow = Object.getOwnPropertyDescriptor(performance, 'now');
  let monotonicNow = 0;
  Object.defineProperty(performance, 'now', {
    configurable: true,
    value: () => ++monotonicNow
  });
  context.after(() => {
    if (originalPerformanceNow === undefined) Reflect.deleteProperty(performance, 'now');
    else Object.defineProperty(performance, 'now', originalPerformanceNow);
  });
  let requests = 0;
  let placementSelections = 0;
  const reportedErrors: unknown[] = [];
  const node = {
    instanceSpotPlacementTypes() {
      return ['chat-room'];
    },
    selectObjectPlacement() {
      placementSelections += 1;
      if (placementSelections > 1) return { kind: 'capacity' };
      return {
        kind: 'selected',
        target: {
          targetNodeRid: 'node-b',
          targetNodeGeneration: 7n,
          descriptorVersion: '11'
        }
      };
    },
    requestToMissingInstanceSpot() {
      requests += 1;
      return { high: 9n, low: 1n };
    }
  } as unknown as ZLinkBackendMeshNode;
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        throw createInternalFrameworkException(
          ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
          'missing'
        );
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('Ready route must not be used.');
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw new Error('Ready route must not be used.');
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['mesh'],
    meshNode: () => node,
    dispatchErrors: {
      captureEnabled: () => true,
      flow: {
        flowCreationEnabled: () => false,
        accepts: () => false
      },
      report(event: { readonly error?: unknown }) {
        reportedErrors.push(event.error);
      }
    } as never,
    completions: () =>
      ({
        async submit(operation: () => { readonly high: bigint; readonly low: bigint }) {
          operation();
          return {
            terminalResult: RequestResult.Conflict,
            failureCode: code.actorLocationStale,
            operationKind: 39,
            kindData: null,
            parts: []
          };
        }
      }) as never,
    defaultRequestTimeoutMs: 200
  });
  class MissingPing {}

  await assert.rejects(
    () =>
      address.requestToSpotAddress('missing-room', new MissingPing(), {
        instanceSpot: true,
        instanceSpotType: 'chat-room',
        initialMeshName: 'mesh',
        timeoutMs: 200
      }),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(requests, 1);
  assert.equal(placementSelections, 2);
  assert.ok(reportedErrors[0] instanceof ZLinkFrameworkException);
  assert.equal(
    (reportedErrors[0] as ZLinkFrameworkException).kind,
    ZLinkFrameworkErrorKind.Unavailable
  );
});

test('Ready Instance request ends on a disconnected stale route without resubmission', async () => {
  let invalidations = 0;
  let attempts = 0;
  const target = (nodeRid: string) => ({
    routerChannelId: 'mesh',
    targetNodeRid: nodeRid,
    spotId: 'instance-42',
    spotKind: ZLinkSpotKind.Instance,
    stableType: 'chat-room',
    targetNodeGeneration: 7n,
    targetSpotGeneration: 3n,
    authorityOwnerGeneration: 4n,
    targetOwnerId: 'owner-b',
    ownerLeaseGeneration: 5n,
    authorityStoreVersion: nodeRid === 'node-a' ? 'old' : 'new'
  });
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        return target(invalidations === 0 ? 'node-a' : 'node-b');
      },
      invalidate() {
        invalidations += 1;
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('send is not used by this test.');
      },
      requestToSpot<TReply>(route: unknown): ZLinkRequestResult<TReply> {
        return prepareZLinkRequestReply(
          (async () => {
            attempts += 1;
            if (attempts === 1) {
              throw createInternalFrameworkException(
                ZLinkFrameworkInternalErrorKind.RouteNotConnected,
                `disconnected route ${String((route as { targetNodeRid: string }).targetNodeRid)}`
              );
            }
            return 'unexpected' as TReply;
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['mesh'],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: 100
  });
  await assert.rejects(
    () =>
      address.requestToSpotAddress(
        'instance-42',
        { hello: true },
        {
          instanceSpot: true,
          instanceSpotType: 'chat-room',
          initialMeshName: 'mesh'
        }
      ),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException && error.kind === ZLinkFrameworkErrorKind.Unavailable
  );
  assert.equal(attempts, 1);
  // The positive route is reused until a specified invalidation event or
  // the failed physical admission invalidates it. The call never retries.
  assert.equal(invalidations, 1);
});

test('Instance target-not-found completes once and a new call cold-activates Missing authority', async () => {
  let invalidations = 0;
  let refreshReads = 0;
  let directAttempts = 0;
  let missingAttempts = 0;
  const targetFailure = createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.RequestTargetNotFound,
    'closed target'
  );
  const readyTarget = {
    routerChannelId: 'mesh',
    targetNodeRid: 'node-a',
    spotId: 'instance-42',
    spotKind: ZLinkSpotKind.Instance,
    stableType: 'chat-room',
    targetNodeGeneration: 7n,
    targetSpotGeneration: 3n,
    authorityOwnerGeneration: 4n,
    targetOwnerId: 'owner-a',
    ownerLeaseGeneration: 5n,
    authorityStoreVersion: 'old'
  };
  const resolver = {
    async resolve() {
      if (invalidations === 0) return readyTarget;
      refreshReads += 1;
      if (refreshReads === 1) return readyTarget;
      throw createInternalFrameworkException(
        ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
        'authority is Missing after close'
      );
    },
    invalidate() {
      invalidations += 1;
    }
  };
  const node = {
    selectObjectPlacement(stableType: string) {
      assert.equal(stableType, 'chat-room');
      return {
        kind: 'selected',
        target: {
          targetNodeRid: 'node-b',
          targetNodeGeneration: 8n,
          descriptorVersion: '12'
        }
      };
    },
    requestToMissingInstanceSpot(target: {
      readonly targetNodeRid: string;
      readonly targetSpotId: string;
      readonly stableType: string;
    }) {
      missingAttempts += 1;
      assert.deepEqual(target, {
        targetNodeRid: 'node-b',
        targetNodeGeneration: 8n,
        targetSpotId: 'instance-42',
        stableType: 'chat-room',
        targetMeshName: 'mesh',
        descriptorVersion: '12'
      });
      return { high: 9n, low: 1n };
    }
  } as unknown as ZLinkBackendMeshNode;
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => resolver,
    routed: {
      async sendToSpot() {
        throw new Error('send is not used by this test.');
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            directAttempts += 1;
            throw targetFailure;
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['mesh'],
    meshNode: () => node,
    completions: () =>
      ({
        async submit(operation: () => { readonly high: bigint; readonly low: bigint }) {
          operation();
          return {
            terminalResult: RequestResult.Ok,
            failureCode: 0,
            operationKind: 39,
            kindData: null,
            parts: encodeChannelReplyParts(
              {
                kind: ZLinkChannelMessageKind.Request,
                channelName: 'mesh',
                messageName: 'Lookup',
                contentType: 'application/json',
                correlationId: '1',
                deadline: null,
                topic: null,
                metadata: {}
              },
              'reactivated'
            ).map((part) => (part instanceof Message ? part : toBindingMessage(part)))
          };
        }
      }) as never,
    defaultRequestTimeoutMs: 1_000
  });

  class Lookup {}
  const request = () =>
    address.requestToSpotAddress('instance-42', new Lookup(), {
      instanceSpot: true,
      instanceSpotType: 'chat-room',
      initialMeshName: 'mesh'
    });

  // Spot Address and Submit §5: stale-target completion preserves the original
  // failure; cache invalidation does not re-resolve or resubmit this operation.
  await assert.rejects(request(), (error: unknown) => error === targetFailure);
  assert.equal(directAttempts, 1);
  assert.equal(invalidations, 1);
  assert.equal(refreshReads, 0);
  assert.equal(missingAttempts, 0);

  // A separate application call still finds the old Ready owner and fails once.
  await assert.rejects(request(), (error: unknown) => error === targetFailure);
  assert.equal(directAttempts, 2);
  assert.equal(invalidations, 2);
  assert.equal(refreshReads, 1);
  assert.equal(missingAttempts, 0);

  // Only this new call resolves Missing and submits one cold activation.
  const reply = await request();

  assert.equal(reply, 'reactivated');
  assert.equal(directAttempts, 2);
  assert.equal(invalidations, 2);
  assert.equal(refreshReads, 2);
  assert.equal(missingAttempts, 1);
});

test('accepted Instance one-way admission keeps the positive route cache', async () => {
  let invalidations = 0;
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        return {
          routerChannelId: 'mesh',
          targetNodeRid: 'node-a',
          spotId: 'instance-42',
          spotKind: ZLinkSpotKind.Instance,
          stableType: 'chat-room',
          targetNodeGeneration: 7n,
          targetSpotGeneration: 3n,
          authorityOwnerGeneration: 4n,
          targetOwnerId: 'owner-a',
          ownerLeaseGeneration: 5n,
          authorityStoreVersion: 'old'
        };
      },
      invalidate() {
        invalidations += 1;
      }
    }),
    routed: {
      async sendToSpot() {
        return { status: ZLinkSubmitStatus.Submitted };
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw new Error('request is not used by this test.');
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['mesh'],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: 100
  });

  assert.deepEqual(
    await address.sendToSpotAddress(
      'instance-42',
      { close: true },
      {
        instanceSpot: false
      }
    ),
    { status: ZLinkSubmitStatus.Submitted }
  );
  assert.equal(invalidations, 0);
});

test('successful Instance request keeps the positive route cache', async () => {
  let invalidations = 0;
  const target = {
    routerChannelId: 'mesh',
    targetNodeRid: 'node-a',
    spotId: 'instance-42',
    spotKind: ZLinkSpotKind.Instance,
    stableType: 'chat-room',
    targetNodeGeneration: 7n,
    targetSpotGeneration: 3n,
    authorityOwnerGeneration: 4n,
    targetOwnerId: 'owner-a',
    ownerLeaseGeneration: 5n,
    authorityStoreVersion: 'old'
  };
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        return target;
      },
      invalidate() {
        invalidations += 1;
      }
    }),
    routed: {
      async sendToSpot() {
        throw new Error('send is not used by this test.');
      },
      requestToSpot<TReply>(): ZLinkRequestResult<TReply> {
        return prepareZLinkRequestReply(
          (async () => {
            return 'reply' as TReply;
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['mesh'],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: 100
  });

  assert.equal(
    await address.requestToSpotAddress(
      'instance-42',
      { probe: true },
      {
        instanceSpot: false
      }
    ),
    'reply'
  );
  assert.equal(invalidations, 0);
});

test('Instance one-way admission invalidates a route rejected by the target', async () => {
  let invalidations = 0;
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => ({
      async resolve() {
        return {
          routerChannelId: 'mesh',
          targetNodeRid: 'node-a',
          spotId: 'instance-42',
          spotKind: ZLinkSpotKind.Instance,
          stableType: 'chat-room',
          targetNodeGeneration: 7n,
          targetSpotGeneration: 3n,
          authorityOwnerGeneration: 4n,
          targetOwnerId: 'owner-a',
          ownerLeaseGeneration: 5n,
          authorityStoreVersion: 'old'
        };
      },
      invalidate() {
        invalidations += 1;
      }
    }),
    routed: {
      async sendToSpot() {
        return { status: ZLinkSubmitStatus.RouteNotConnected };
      },
      requestToSpot() {
        return prepareZLinkRequestReply(
          (async () => {
            throw new Error('request is not used by this test.');
          })(),
          identityRequestReply
        );
      }
    },
    meshNames: () => ['mesh'],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: 100
  });

  assert.deepEqual(
    await address.sendToSpotAddress(
      'instance-42',
      { close: true },
      {
        instanceSpot: false
      }
    ),
    { status: ZLinkSubmitStatus.RouteNotConnected }
  );
  assert.equal(invalidations, 1);
});

test('Object Server role includes Object Client calling capability', async () => {
  assert.equal(hasObjectClientCapability('none'), false);
  assert.equal(hasObjectClientCapability(undefined), false);
  assert.equal(hasObjectClientCapability('client'), true);
  assert.equal(hasObjectClientCapability('server'), true);
});

test('Ready one-way Spot send forwards application metadata through runtime route transport', async () => {
  const metadata = new Map([['trace', 'ready-send']]);
  let observed: ReadonlyMap<string, string> | undefined;
  const transport = new ZLinkRuntimeRouteTransport(
    () =>
      ({
        async routeSendToSpot(
          _target: unknown,
          _packet: unknown,
          _message: unknown,
          forwarded: ReadonlyMap<string, string> | undefined
        ) {
          observed = forwarded;
        }
      }) as never
  );
  const result = await transport.sendToSpot(
    {
      routerChannelId: 'mesh',
      targetNodeRid: 'node-a',
      spotId: 'ready-room',
      spotKind: 2 as never,
      stableType: 'room',
      targetSpotGeneration: 9n
    },
    { hello: true },
    { metadata }
  );
  assert.equal(result.status, ZLinkSubmitStatus.Submitted);
  assert.equal(observed, metadata);
  assert.equal(observed?.get('trace'), 'ready-send');
});

test('Ready Instance routes use command 39 with the complete authority fence', async () => {
  const metadata = new Map([['trace', 'instance-ready']]);
  const target = {
    routerChannelId: 'mesh',
    targetNodeRid: 'node-b',
    spotId: 'instance-42',
    spotKind: ZLinkSpotKind.Instance,
    stableType: 'chat-room',
    targetSpotGeneration: 17n,
    targetNodeGeneration: 19n,
    authorityOwnerGeneration: 23n,
    targetOwnerId: 'owner-b',
    ownerLeaseGeneration: 29n,
    authorityStoreVersion: 'store-31'
  } as const;
  let sentRoute: ServiceInstanceRouteFence | undefined;
  let sentMetadata: ReadonlyMap<string, string> | undefined;
  let requestedRoute: ServiceInstanceRouteFence | undefined;
  let requestedMetadata: ReadonlyMap<string, string> | undefined;
  const operation = { high: 37n, low: 41n };
  const node = {
    sendToInstanceSpot(
      route: ServiceInstanceRouteFence,
      _parts: unknown,
      _sourceSpotId: string | undefined,
      forwarded: ReadonlyMap<string, string> | undefined
    ) {
      sentRoute = route;
      sentMetadata = forwarded;
      return SubmitResult.Ok;
    },
    requestInstanceSpot(
      route: ServiceInstanceRouteFence,
      _parts: unknown,
      _timeoutMs: number | undefined,
      _sourceSpotId: string | undefined,
      forwarded: ReadonlyMap<string, string> | undefined
    ) {
      requestedRoute = route;
      requestedMetadata = forwarded;
      return operation;
    },
    entrySpot() {
      throw new Error('Ready Instance traffic must not use the generic Spot route.');
    }
  } as unknown as ZLinkBackendMeshNode;
  const completionParts = encodeChannelReplyParts(
    {
      kind: ZLinkChannelMessageKind.Request,
      channelName: 'mesh',
      messageName: 'Ping',
      contentType: 'application/json',
      correlationId: '1',
      deadline: null,
      topic: null,
      metadata: {}
    },
    'instance-reply'
  ).map((part) => (part instanceof Message ? part : toBindingMessage(part)));
  const transport = new ZLinkRuntimeRouteTransport(
    () => undefined,
    undefined,
    () => ({
      meshNode: () => node,
      meshCompletionTable: () =>
        ({
          submit(
            operation: () => { readonly high: bigint; readonly low: bigint },
            _signal: AbortSignal | undefined,
            requestOperation: OperationHandle<unknown>,
            receiver: OperationObserver<unknown, unknown>
          ): void {
            try {
              operation();
              const completion = {
                terminalResult: 0,
                failureCode: 0,
                operationKind: 39,
                kindData: null,
                parts: completionParts
              };
              receiver.operationCompleted(requestOperation.id, completion, undefined);
            } catch (error) {
              receiver.operationFailed(requestOperation.id, error, undefined);
            }
          }
        }) as never
    })
  );

  const sendResult = await transport.sendToSpot(
    target,
    { hello: true },
    {
      packetName: 'Ping',
      metadata
    }
  );
  assert.equal(sendResult.status, ZLinkSubmitStatus.Submitted);
  assert.deepEqual(sentRoute, {
    targetNodeRid: 'node-b',
    targetNodeGeneration: 19n,
    targetSpotId: 'instance-42',
    objectGeneration: 17n,
    ownerId: 'owner-b',
    authorityOwnerGeneration: 23n,
    leaseGeneration: 29n,
    storeVersion: 'store-31'
  });
  assert.equal(sentMetadata, metadata);

  const reply = await mapZLinkRequestReply(
    transport.requestToSpot<string>(
      target,
      { hello: true },
      {
        packetName: 'Ping',
        metadata
      }
    )
  );
  assert.equal(reply, 'instance-reply');
  assert.deepEqual(requestedRoute, sentRoute);
  assert.equal(requestedMetadata, metadata);
});

test('stateful request failure codes preserve typed Instance route errors', async () => {
  const target = {
    routerChannelId: 'mesh',
    targetNodeRid: 'node-b',
    spotId: 'instance-error',
    spotKind: ZLinkSpotKind.Instance,
    stableType: 'TenantWorker',
    targetSpotGeneration: 9n,
    targetNodeGeneration: 7n,
    authorityOwnerGeneration: 13n,
    targetOwnerId: 'owner-b',
    ownerLeaseGeneration: 17n,
    authorityStoreVersion: 'store-v9'
  } as const;
  for (const [failureCode, expectedKind, expectedPublicKind] of [
    [
      code.spotGenerationStale,
      ZLinkFrameworkInternalErrorKind.SpotGenerationStale,
      ZLinkFrameworkErrorKind.InvalidOperation
    ],
    [
      code.spotMoving,
      ZLinkFrameworkInternalErrorKind.SpotMoving,
      ZLinkFrameworkErrorKind.Unavailable
    ]
  ] as const) {
    const node = {
      requestInstanceSpot() {
        return { high: 1n, low: 2n };
      },
      entrySpot() {
        throw new Error('Typed Instance route failures must use command 39.');
      }
    } as unknown as ZLinkBackendMeshNode;
    const transport = new ZLinkRuntimeRouteTransport(
      () => undefined,
      undefined,
      () => ({
        meshNode: () => node,
        meshCompletionTable: () =>
          ({
            submit(
              operation: () => { readonly high: bigint; readonly low: bigint },
              _signal: AbortSignal | undefined,
              requestOperation: OperationHandle<unknown>,
              receiver: OperationObserver<unknown, unknown>
            ): void {
              try {
                operation();
                const completion = {
                  terminalResult: RequestResult.Conflict,
                  failureCode: failureCode,
                  operationKind: 39,
                  kindData: null,
                  parts: []
                };
                receiver.operationCompleted(requestOperation.id, completion, undefined);
              } catch (error) {
                receiver.operationFailed(requestOperation.id, error, undefined);
              }
            }
          }) as never
      })
    );

    await assert.rejects(
      () =>
        mapZLinkRequestReply(
          transport.requestToSpot(target, { ping: true }, { packetName: 'Ping' })
        ),
      (error: unknown) =>
        error instanceof ZLinkFrameworkException &&
        internalFrameworkErrorKind(error) === expectedKind &&
        error.kind === expectedPublicKind
    );
  }
});

function readyInstanceIngressHarness(
  current?: ServiceInstanceRouteFence,
  registerIntent = true
): {
  readonly runtime: ServiceStatefulRuntime;
  readonly ingress: (record: TestIngressRecord) => string | undefined;
  readonly request: (
    route: ServiceInstanceRouteFence,
    operationKind: 'send' | 'request',
    instanceIntent?: boolean
  ) => TestIngressRecord;
  readonly queued: unknown[];
  readonly replies: readonly (readonly Buffer[])[];
  readonly factoryCalls: () => number;
  readonly missingPlacementCalls: () => number;
} {
  let ingressHandler: ((record: TestIngressRecord) => string | undefined) | undefined;
  const queued: unknown[] = [];
  const replies: Array<readonly Buffer[]> = [];
  const raw = {
    topology: {
      peer: (nodeRid: string) =>
        nodeRid === 'source' ? { descriptor: { lifecycleGeneration: 7n } } : undefined
    },
    mailbox: {
      tryEnqueue: (record: unknown) => {
        queued.push(record);
        return true;
      }
    },
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved() {
      return () => {};
    },
    setServiceIngress: (handler: typeof ingressHandler) => {
      ingressHandler = (record) =>
        invokeStatefulIngress(
          handler!,
          withIngressOwner(
            record,
            raw.topology.peer(record.sourceRoutingId)?.descriptor.lifecycleGeneration
          )
        );
    },
    replyService: (_ingress: TestIngressRecord, parts: readonly Buffer[]) => {
      replies.push(parts);
    }
  } as unknown as RawServiceMeshRuntime;
  const runtime = new ServiceStatefulRuntime(raw, 'node-a', 3n);
  let factoryCalls = 0;
  let missingPlacementCalls = 0;
  runtime.registerInstanceApplicationLifecycle({
    isMaterialized: () => true,
    materialize: async () => {
      factoryCalls++;
    },
    discard: async () => {},
    beginTerminal: () => {},
    completeTerminal: async () => false
  });
  runtime.registerAsyncInstanceActivationAuthority({
    reserve: async () => {
      missingPlacementCalls++;
      throw new Error('Ready ingress must not place Missing authority');
    }
  } as unknown as import('../../packages/framework/src/runtime/foundation/service-stateful-runtime').ServiceAsyncInstanceActivationAuthority);
  if (current !== undefined) {
    runtime.restoreSpotAuthority(
      current.targetSpotId,
      'instance_spot',
      'TenantWorker',
      current.objectGeneration,
      current.authorityOwnerGeneration
    );
    if (registerIntent) runtime.registerInstanceIntent('TenantWorker', current);
  }
  return {
    runtime,
    ingress: (record) => {
      if (ingressHandler === undefined) throw new Error('Stateful ingress was not registered.');
      return ingressHandler(record);
    },
    request: (route, operationKind, instanceIntent = false) => ({
      command: M6bServiceWireCommand.instanceSpot,

      sourceRoutingId: 'source',
      requestSequence: operationKind === 'request' ? 2n : undefined,
      parts: [
        encodeInstanceSpotHeader(
          route,
          7n,
          'source',
          undefined,
          operationKind,
          operationKind === 'request' ? { high: 1n, low: 1n } : { high: 0n, low: 0n },
          operationKind === 'request' ? 2n : undefined,
          undefined,
          instanceIntent
        ),
        encodeApplicationPayload({
          packetName: 'ReadyInstanceApplication',
          contentType: 'application/octet-stream',
          payload: Buffer.from('payload')
        })
      ]
    }),
    queued,
    replies,
    factoryCalls: () => factoryCalls,
    missingPlacementCalls: () => missingPlacementCalls
  };
}

class ManualClock implements OperationClock {
  private timeMs = 0;
  now(): number {
    return this.timeMs;
  }
  advance(delayMs: number): number {
    this.timeMs += delayMs;
    return this.timeMs;
  }
}

function toBindingMessage(part: ZLinkBackendMessageLike): Message {
  if (part instanceof Message) return part;
  if (typeof part === 'string' || part instanceof Uint8Array) {
    return Message.from(part);
  }
  return Message.from(Buffer.from(part.data()));
}

async function drainOne(backend: ZLinkNodeRawMeshBackend, domain: number): Promise<ReceiveRecord> {
  let ready = backend.createReadyBatch(4);
  await pollUntil(() => {
    ready.close();
    ready = backend.createReadyBatch(4);
    return backend.drainReady(domain, ready).records.length > 0;
  });
  const claim = ready.takeClaim(0);
  const receive = backend.createReceiveBatch(4, 8);
  const result = claim.recvBatch(receive);
  assert.equal(result.ok, true);
  assert.equal(result.records.length, 1);
  // Received records belong to the receive batch; take the record before closing it.
  const record = result.records[0]!;
  claim.release();
  receive.close();
  ready.close();
  return record;
}

async function pollUntil(condition: () => boolean): Promise<void> {
  const deadline = Date.now() + 2_000;
  while (Date.now() < deadline) {
    if (condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error('Timed out waiting for M6B runtime progress.');
}

function closeParts(record: ReceiveRecord): void {
  for (const part of record.parts) part.close();
}

interface FakeStreamState {
  disconnected: boolean;
  backpressured: boolean;
  disconnectCount: number;
  nextSubmitError?: Error;
  releaseWritable?: () => void;
}

function boundSessionFrame(text: string): Buffer {
  return Buffer.from(
    encodeStreamWireFrame(
      encodeStreamWireHeader({
        flags: 0,
        kind: 1,
        codec: 0,

        name: 'SessionMessage',
        metadata: new Map()
      }),
      Buffer.from(text)
    )
  );
}

function deliveredBoundSessionText(frame: Buffer): string {
  const decoded = decodeStreamWireFrame(frame);
  assert.equal(decodeStreamWireHeader(decoded.header).actorSlot, 1);
  return Buffer.from(decoded.payload).toString();
}

function createFakeStream(
  delivered: Buffer[],
  state: FakeStreamState
): Pick<StreamSocket, 'send' | 'disconnectRid'> {
  const writableWaiters: Array<() => void> = [];
  state.releaseWritable = () => {
    for (const resolve of writableWaiters.splice(0)) resolve();
  };
  const createSubmit = () => {
    const pending: Buffer[] = [];
    const submitPending = async (): Promise<void> => {
      const terminal = state.nextSubmitError;
      state.nextSubmitError = undefined;
      if (terminal !== undefined) throw terminal;
      if (state.disconnected) {
        throw new SubmitError(SubmitResult.NotConnected);
      }
      if (state.backpressured) {
        await new Promise<void>((resolve) => writableWaiters.push(resolve));
      }
      if (state.disconnected) {
        throw new SubmitError(SubmitResult.NotConnected);
      }
      delivered.push(...pending);
    };
    const submit = {
      message(part: Uint8Array) {
        pending.push(Buffer.from(part));
        return submit;
      },
      submit() {
        return { result: SubmitResult.Backpressured, admitted: submitPending() };
      },
      submit_sync() {
        throw new Error('bound-session delivery must use the binding async terminal');
      }
    };
    return submit;
  };
  return {
    send: createSubmit,
    disconnectRid() {
      state.disconnectCount += 1;
    }
  };
}

function instanceAuthoritySnapshot(options: {
  readonly spotId: string;
  readonly meshName: string;
  readonly nodeRid: string;
  readonly storeVersion: string;
  readonly authorityOwnerGeneration: bigint;
  readonly state: 'coldActivating' | 'ready';
  readonly activationRecovery?: Parameters<
    typeof encodeServiceInstanceAuthorityPayload
  >[0]['activationRecovery'];
  readonly pendingCreation?: ZLinkAuthoritySnapshot['pendingCreation'];
}): ZLinkAuthoritySnapshot {
  const payload = encodeServiceInstanceAuthorityPayload({
    state: options.state,
    stableType: 'TenantWorker',
    spotId: options.spotId,
    ownerId: 'owner-a',
    ownerLeaseGeneration: 5n,
    ownerMeshName: options.meshName,
    ownerNodeRid: options.nodeRid,
    ownerNodeGeneration: 1n,
    ...(options.activationRecovery === undefined
      ? {}
      : { activationRecovery: options.activationRecovery })
  });
  if (options.state === 'ready') {
    assert.equal(decodeServiceReadySpotAuthority(payload)?.spotId, options.spotId);
  } else {
    assert.equal(decodeServiceReadySpotAuthority(payload), undefined);
  }
  return {
    kind: 'snapshot',
    storeVersion: { value: options.storeVersion } as ZLinkAuthoritySnapshot['storeVersion'],
    payload,
    objectGeneration: 11n,
    authorityOwnerGeneration: options.authorityOwnerGeneration,
    ownerId: 'owner-a',
    ownerLeaseGeneration: 5n,
    allocation: {
      // Active provider allocation alone is not the Framework Ready barrier.
      state: options.state === 'ready' ? 'active' : 'reserved',
      objectKind: 'instance_spot',
      stableType: 'TenantWorker',
      descriptor: {
        meshName: options.meshName,
        rid: options.nodeRid
      },
      descriptorLifecycleGeneration: 1n,
      capacity: {
        actors: 0,
        spots: 1,
        spotType: {
          objectKind: 'instance_spot',
          stableType: 'TenantWorker',
          count: 1
        }
      }
    },
    ...(options.pendingCreation === undefined ? {} : { pendingCreation: options.pendingCreation }),
    storeNow: new Date()
  };
}

class ReconcileAuthorityStore implements ZLinkAuthorityStore {
  readonly readKeys: string[] = [];
  readonly scanOverrides = new Map<string, ZLinkAuthoritySnapshot>();
  scanExpired = false;
  private readonly rows: Array<[string, ZLinkAuthoritySnapshot]>;

  constructor(rows: Array<[string, ZLinkAuthoritySnapshot]>) {
    this.rows = rows;
  }

  async readAuthority(key: ZLinkAuthorityKey) {
    this.readKeys.push(key.value);
    const snapshot = this.rows.find((entry) => entry[0] === key.value)?.[1];
    return snapshot ?? { kind: 'missing' as const, storeNow: new Date() };
  }

  async compareExchangeAuthority(): Promise<never> {
    throw new Error('Not used by the reconciliation test.');
  }

  async listAuthorities(_prefix: string, cursor: ZLinkAuthorityScanCursor | undefined) {
    if (this.scanExpired) return { kind: 'scanExpired' as const };
    const index = cursor === undefined ? 0 : 1;
    const row = this.rows[index];
    if (row === undefined) return { kind: 'page' as const, items: [] };
    return {
      kind: 'page' as const,
      items: [
        {
          key: { value: row[0] } as ZLinkAuthorityKey,
          snapshot: this.scanOverrides.get(row[0]) ?? row[1]
        }
      ],
      ...(index === 0 ? { nextCursor: ZLinkAuthorityScanCursor.from('page-2') } : {})
    };
  }
}

class RecordingAuthorityNode {
  readonly recovered: Array<{
    readonly envelope: Parameters<ZLinkNodeRawMeshBackend['recoverInstanceActivation']>[0];
    readonly route: Parameters<ZLinkNodeRawMeshBackend['recoverInstanceActivation']>[1];
  }> = [];
  readonly recoveredPending: Array<{
    readonly envelope: Parameters<ZLinkNodeRawMeshBackend['recoverPendingInstanceActivation']>[0];
    readonly pending: Parameters<ZLinkNodeRawMeshBackend['recoverPendingInstanceActivation']>[1];
  }> = [];
  readonly remembered: Array<{
    readonly route: Parameters<ZLinkNodeRawMeshBackend['rememberSpotRoute']>[0];
    readonly storeVersion: string;
  }> = [];
  readonly forgotten: Array<{
    readonly spotId: string;
    readonly authorityOwnerGeneration: bigint;
    readonly storeVersion: string;
  }> = [];
  readonly intents: Array<{
    readonly instanceType: string;
    readonly route: Parameters<ZLinkNodeRawMeshBackend['registerInstanceIntent']>[1];
  }> = [];
  readonly forgottenIntents: Array<{
    readonly spotId: string;
    readonly objectGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
    readonly storeVersion: string;
  }> = [];

  constructor(
    private readonly meshName: string,
    private readonly nodeRid: string,
    private readonly completeRecovery: (
      target: Parameters<ZLinkNodeRawMeshBackend['completeRecoveredInstanceActivation']>[0],
      route: Parameters<ZLinkNodeRawMeshBackend['completeRecoveredInstanceActivation']>[1]
    ) => Promise<ServiceInstanceRouteFence> = async (_target, route) => route,
    private readonly descriptorRevision = 1n
  ) {}

  status() {
    return {
      meshName: this.meshName,
      routingId: this.nodeRid,
      lifecycleGeneration: 1n,
      descriptorRevision: this.descriptorRevision
    };
  }

  rememberSpotRoute(
    route: Parameters<ZLinkNodeRawMeshBackend['rememberSpotRoute']>[0],
    storeVersion: string
  ): void {
    this.remembered.push({ route, storeVersion });
  }

  forgetSpotRoute(
    spot: Parameters<ZLinkNodeRawMeshBackend['forgetSpotRoute']>[0],
    authorityOwnerGeneration: bigint,
    storeVersion: string
  ): void {
    this.forgotten.push({ spotId: spot.spotId, authorityOwnerGeneration, storeVersion });
  }

  registerInstanceIntent(
    instanceType: string,
    route: Parameters<ZLinkNodeRawMeshBackend['registerInstanceIntent']>[1]
  ): void {
    this.intents.push({ instanceType, route });
  }

  async recoverInstanceActivation(
    envelope: Parameters<ZLinkNodeRawMeshBackend['recoverInstanceActivation']>[0],
    route: Parameters<ZLinkNodeRawMeshBackend['recoverInstanceActivation']>[1]
  ): Promise<void> {
    this.recovered.push({ envelope, route });
  }

  async recoverPendingInstanceActivation(
    envelope: Parameters<ZLinkNodeRawMeshBackend['recoverPendingInstanceActivation']>[0],
    pending: Parameters<ZLinkNodeRawMeshBackend['recoverPendingInstanceActivation']>[1]
  ): Promise<void> {
    this.recoveredPending.push({ envelope, pending });
  }

  async completeRecoveredInstanceActivation(
    target: Parameters<ZLinkNodeRawMeshBackend['completeRecoveredInstanceActivation']>[0],
    route: Parameters<ZLinkNodeRawMeshBackend['completeRecoveredInstanceActivation']>[1]
  ): Promise<ServiceInstanceRouteFence> {
    return await this.completeRecovery(target, route);
  }

  forgetInstanceIntent(
    spotId: string,
    objectGeneration: bigint,
    authorityOwnerGeneration: bigint,
    storeVersion: string
  ): void {
    this.forgottenIntents.push({
      spotId,
      objectGeneration,
      authorityOwnerGeneration,
      storeVersion
    });
  }
}

function foundBlob(bytes: Uint8Array) {
  const storeNow = new Date();
  return {
    kind: 'found' as const,
    bytes: Buffer.from(bytes),
    expiresAt: new Date(storeNow.getTime() + 60_000),
    storeNow
  };
}

function missingBlob() {
  return {
    kind: 'missing' as const,
    storeNow: new Date()
  };
}

function missingRenewal() {
  return {
    kind: 'missing' as const,
    storeNow: new Date()
  };
}

test('an unbound actor session fails at the send terminal, not while building the call', async () => {
  // Spec 04-actor-model §8.1: an operation needing a bound session with no
  // valid binding fails, and the failure surfaces at the call's terminal like
  // every other call failure. send() used to throw, so a caller could not await
  // the rejection the way .NET and the JVM do.
  const context = new DefaultZLinkActorContext(
    { actorId: 'actor-unbound' } as never,
    undefined,
    undefined,
    undefined,
    undefined
  );

  const call = context.boundSession.send({});
  assert.ok(call, 'building the call must not throw');
  assert.equal(call.metadata('trace-id', 't1'), call);

  await assert.rejects(
    () => call.submit(),
    (error: Error) => /not bound/i.test(error.message)
  );
  await assert.rejects(
    () => context.boundSession.disconnect(),
    (error: Error) => /not bound/i.test(error.message)
  );
});

for (const remote of [false, true]) {
  test(`bound Session close uses the physical close terminal and exact identity (remote=${remote})`, async (t) => {
    let ingress: ((record: TestIngressRecord) => Promise<unknown>) | undefined;
    let statefulIngress!: RawServiceIngressHandler;
    let physicalCloses = 0;
    const closeEvents: string[] = [];
    let notifyCloseStarted!: () => void;
    const closeStarted = new Promise<void>((resolve) => {
      notifyCloseStarted = resolve;
    });
    let resolveClose!: () => void;
    const closeTerminal = new Promise<void>((resolve) => {
      resolveClose = resolve;
    });
    const raw = {
      topology: { peer: () => ({ descriptor: { lifecycleGeneration: 7n } }) },
      observePeerRoute: () => ({ generation: 1n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved: () => () => {},
      setServiceIngress(handler: RawServiceIngressHandler) {
        statefulIngress = handler;
        ingress = async (record) => invokeStatefulIngress(handler, record);
      },
      mailbox: {
        tryEnqueue(record: {
          stateful: { reply(terminal: number, code: number): boolean };
          applicationJob: { close(): void };
        }) {
          queueMicrotask(() => {
            record.stateful.reply(RequestResult.Ok, 0);
            record.applicationJob.close();
          });
          return true;
        }
      },
      reserveLocalIngress: async () => testIngressJobOwner(),
      replyService(record: TestIngressRecord, parts: readonly Buffer[]) {
        closeEvents.push('reply');
        record.reply?.(parts);
      },
      sendService: async () => true
    } as unknown as RawServiceMeshRuntime;
    const runtime = withTestSessionOwners(new ServiceStatefulRuntime(raw, 'session-owner', 7n));
    const actor = runtime.createActor('close-actor').ref;
    await runtime.bindSession(
      'session-rid',
      actor,
      1_000,
      async () => true,
      undefined,
      undefined,
      async () => {
        physicalCloses++;
        closeEvents.push('physical close started');
        notifyCloseStarted();
        await closeTerminal;
        closeEvents.push('physical close terminal');
      }
    ).promise;
    const binding = runtime.registry.binding(actor)!;
    const request = {
      command: 'boundSessionClose' as const,

      correlation: 17n,
      actor: { actorId: actor.actorId, objectGeneration: actor.generation },
      session: {
        sessionOwnerNodeRid: Buffer.from('session-owner'),
        sessionOwnerNodeGeneration: 7n,
        sessionOwnerId: testSessionOwnerToken('session-owner', 7n).ownerId,
        sessionOwnerLeaseGeneration: testSessionOwnerToken('session-owner', 7n).leaseGeneration,
        sessionRid: Buffer.from('session-rid'),
        retiredBindingGeneration: binding.bindingGeneration
      }
    };
    async function send(value: typeof request): Promise<ReturnType<typeof decodeStatefulReply>> {
      const frame = Buffer.from(encodeBoundSessionCloseFixture(value));
      return await new Promise((resolve, reject) => {
        void ingress!(
          withIngressOwner({
            command: M6bServiceWireCommand.boundSessionClose,

            sourceRoutingId: remote ? 'actor-owner' : 'session-owner',
            sourceNodeGeneration: 7n,
            requestSequence: value.correlation,
            parts: [frame],
            reply: (parts) => {
              const reply = parts[0];
              assert.ok(reply instanceof Uint8Array);
              resolve(decodeStatefulReply(reply, value.correlation, 'streamUnbind', false));
            }
          })
        ).then((result) => {
          if (result !== 'infrastructure') reject(new Error(`Close ingress rejected: ${result}`));
        }, reject);
      });
    }
    for (const session of [
      { ...request.session, sessionOwnerNodeRid: Buffer.from('other-owner') },
      { ...request.session, sessionOwnerNodeGeneration: 8n },
      { ...request.session, sessionOwnerId: 'other-owner' },
      { ...request.session, sessionOwnerLeaseGeneration: 8n },
      { ...request.session, sessionRid: Buffer.from('other-session') },
      { ...request.session, retiredBindingGeneration: binding.bindingGeneration + 1n }
    ]) {
      const result = await send({ ...request, session });
      assert.equal(
        wireReplyFailureException(result.terminalResult, result.failureCode, 'invalid close').kind,
        ZLinkFrameworkErrorKind.Unavailable
      );
      assert.equal(physicalCloses, 0);
    }
    closeEvents.length = 0;
    const terminal = remote
      ? send(request)
      : runtime.closeBoundSession(actor, binding.bindingGeneration, 1_000).promise;
    await Promise.race([
      closeStarted,
      terminal.then(() => assert.fail('reply must follow transport close terminal'))
    ]);
    assert.equal(physicalCloses, 1);
    resolveClose();
    assert.equal((await terminal).terminalResult, RequestResult.Ok);
    assert.deepEqual(closeEvents, ['physical close started', 'physical close terminal', 'reply']);
    assert.notEqual(runtime.registry.binding(actor), undefined, 'close does not separately unbind');
    const sourceRid = remote ? 'actor-owner' : 'session-owner';
    const production = admittedRouteMesh(sourceRid, 7n);
    t.after(() => production.runtime.close());
    let invocations = 0;
    production.runtime.setServiceIngress((record) => {
      invocations++;
      return statefulIngress(record);
    });
    const replies: Buffer[] = [];
    assert.equal(
      await production.receive(
        [Buffer.from(encodeBoundSessionCloseFixture(request)), Buffer.from('forbidden')],
        request.correlation,
        (parts) => {
          assert.equal(parts.length, 1);
          assert.ok(Buffer.isBuffer(parts[0]));
          replies.push(parts[0]);
        }
      ),
      'protocolError'
    );
    assert.equal(invocations, 0, 'malformed close must not reach the Session aggregate');
    assert.equal(replies.length, 1);
    const { head: malformedHead } = decodeServiceWireEnvelope([replies[0]!]);
    const malformed = decodeStatefulReply(malformedHead, request.correlation, 'streamUnbind');
    assert.equal(malformed.terminalResult, RequestResult.ProtocolError);
    assert.equal(malformed.failureCode, ServiceWireFrameworkErrorCode.requestProtocolError);
    assert.equal(physicalCloses, 1);

    const actorState = runtime.actor(actor.actorId)!;
    const controlDrops: Array<{ outcome: string; errorReason: string }> = [];
    runtime.setDispatchErrorReporter(
      {
        flow: {
          accepts: () => true,
          trace: (event: { outcome: string; errorReason: string }) => controlDrops.push(event)
        }
      } as never,
      'mesh'
    );
    runtime.setSessionOwnerDescriptors({ local: () => undefined, peer: async () => undefined });
    await ingress!(
      withIngressOwner({
        command: M6bServiceWireCommand.boundSessionReplaced,

        sourceRoutingId: actor.nodeRid,
        sourceNodeGeneration: 7n,
        parts: [
          encodeBoundSessionReplacedHeader(
            {
              actor,
              targetNodeGeneration: 7n,
              authorityOwnerGeneration: actorState.authorityOwnerGeneration,
              ownerLeaseGeneration: 7n
            },
            {
              sessionOwnerNodeRid: binding.sessionOwnerNodeRid,
              sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration!,
              sessionOwnerId: binding.sessionOwnerId!,
              sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration!,
              sessionRid: binding.sessionRid,
              retiredBindingGeneration: binding.bindingGeneration
            }
          )
        ]
      })
    );
    assert.equal(controlDrops.length, 1);
    assert.equal(controlDrops[0]!.outcome, 'dropped');
    assert.equal(controlDrops[0]!.errorReason, 'location_unavailable');
    assert.ok(runtime.registry.binding(actor), 'descriptor rejection preserves the binding');
    withTestSessionOwners(runtime);
    const replaced = await ingress!(
      withIngressOwner({
        command: M6bServiceWireCommand.boundSessionReplaced,

        sourceRoutingId: actor.nodeRid,
        sourceNodeGeneration: 7n,
        parts: [
          encodeBoundSessionReplacedHeader(
            {
              actor,
              targetNodeGeneration: 7n,
              authorityOwnerGeneration: actorState.authorityOwnerGeneration,
              ownerLeaseGeneration: 7n
            },
            {
              sessionOwnerNodeRid: binding.sessionOwnerNodeRid,
              sessionOwnerNodeGeneration: binding.sessionOwnerNodeGeneration!,
              sessionOwnerId: binding.sessionOwnerId!,
              sessionOwnerLeaseGeneration: binding.sessionOwnerLeaseGeneration!,
              sessionRid: binding.sessionRid,
              retiredBindingGeneration: binding.bindingGeneration
            }
          )
        ]
      })
    );
    assert.equal(replaced, 'infrastructure');
    const retiredClose = await send(request);
    assert.equal(
      wireReplyFailureException(
        retiredClose.terminalResult,
        retiredClose.failureCode,
        'retired close'
      ).kind,
      ZLinkFrameworkErrorKind.Unavailable
    );
    assert.equal(
      physicalCloses,
      1,
      'a replacement notice retires close admission before its callback'
    );

    let replacementCloses = 0;
    await runtime.bindSession(
      'replacement-rid',
      actor,
      1_000,
      async () => true,
      undefined,
      undefined,
      async () => {
        replacementCloses++;
      }
    ).promise;
    const current = runtime.registry.binding(actor)!;
    const stale = await send(request);
    assert.equal(
      wireReplyFailureException(stale.terminalResult, stale.failureCode, 'stale close').kind,
      ZLinkFrameworkErrorKind.Unavailable
    );
    assert.equal(replacementCloses, 0);
    assert.equal(physicalCloses, 1);
    const currentReply = await (remote
      ? send({
          ...request,
          session: {
            ...request.session,
            sessionRid: Buffer.from('replacement-rid'),
            retiredBindingGeneration: current.bindingGeneration
          }
        })
      : runtime.closeBoundSession(actor, current.bindingGeneration, 1_000).promise);
    assert.equal(currentReply.terminalResult, RequestResult.Ok);
    assert.equal(replacementCloses, 1);
    runtime.close();
  });
}

test('bound Session close rejects a payload on its terminal reply', () => {
  assert.throws(() =>
    decodeWireReply(
      [encodeStatefulReply(17n, RequestResult.Ok, 0), Buffer.from('forbidden')],
      17n,
      'boundSessionClose'
    )
  );
});
