import { ServiceWireFrameworkErrorCode as code } from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import { ConnectError, ConnectResult, ConnectionAttemptState } from '@zlink-systems/zlink';
import { disconnectSocketPeer } from '../../packages/framework/src/runtime/backend/node/node-socket-backend-adapter';
import { inspectRuntime } from '../../packages/framework/src/runtime/internal-observation';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import { zlink } from '../../packages/framework/src/runtime/protocol/generated/service-wire-v1';
import { meshRequestFailure } from '../../packages/framework/src/runtime/channels/channel-transports';
import { ZLinkFrameworkErrorKind } from '../../packages/framework/src/contracts/Errors/ZLinkFrameworkException';
import {
  RawServiceMeshRuntime,
  type RawServiceMeshRuntimeOptions,
  ServiceStatefulRuntime
} from '../../packages/framework/src/internal';
import { ZLinkNodeRawBindingPort } from '../../packages/framework/src/runtime/backend/node/node-raw-binding-port';
import type {
  ZLinkRawBindingPort,
  ZLinkRawHostPort,
  ZLinkRawRouterPort
} from '../../packages/framework/src/runtime/backend/raw-binding-port';
import { ZLinkNodeRawMeshBackend } from '../../packages/framework/src/internal';
import { ZLinkBufferMessage } from '../../packages/framework/src/runtime/backend/runtime-message';
import {
  RequestResult,
  SubmitResult,
  ZLinkBackendResultError
} from '../../packages/framework/src/runtime/backend/runtime-values';
import { ServiceDiscoveryRegistry } from '../../packages/framework/src/runtime/foundation/service-discovery-registry';
import { ServiceLivenessRegistry } from '../../packages/framework/src/runtime/foundation/service-liveness-registry';
import {
  OperationKind,
  operationRequiresReply
} from '../../packages/framework/src/runtime/foundation/service-runtime-contracts';
import { ServiceMailbox } from '../../packages/framework/src/runtime/foundation/service-mailbox';
import {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} from '../../packages/framework/src/runtime/host/application-job-queue';
import {
  ServiceTopologyRegistry,
  type ServiceNodeDescriptor
} from '../../packages/framework/src/runtime/foundation/service-topology-registry';
import {
  encodeRouteMeshAdmission,
  routeMeshDescriptor,
  serviceRecordCommand
} from '../../packages/framework/src/runtime/foundation/route-mesh-service-wire';
import {
  ServiceWireParseError,
  decodeServiceWireRecord,
  decodeServiceWireEnvelope,
  decodeServiceWireFields,
  encodeServiceWireFields,
  encodeServiceRecord,
  serviceApplicationPayload,
  type ServiceWireValue
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
import {
  decodeStatefulReply,
  encodeStatefulReply
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';

const { RejectReason } = zlink.framework.service.v1;

function descriptor(
  nodeRoutingId: string,
  endpoint = `inproc://m6a-${nodeRoutingId}-${process.pid}`
): ServiceNodeDescriptor {
  return {
    meshName: 'm6a-mesh',
    nodeRoutingId,
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    advertisedEndpoint: endpoint,
    channels: [
      { name: 'alpha', weight: 100 },
      { name: 'beta', weight: 50 }
    ],
    // Direct raw-runtime fixtures own readiness through their input descriptor.
    state: 'serving',
    securityIdentity: 'default',
    applicationVersion: 1n,
    protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
    objectRole: 'server',
    placementWeight: 100,
    activeCapacityLimit: 10_000,
    pendingCapacityLimit: 128,
    activeCapacityUsed: 0,
    pendingCapacityUsed: 0
  };
}

function nativeTestEndpoint(name: string): string {
  return process.platform === 'win32' ? 'tcp://127.0.0.1:0' : `ipc:///tmp/${name}.sock`;
}

function rawServiceRuntime(
  options: Omit<RawServiceMeshRuntimeOptions, 'bindingPort'> &
    Partial<Pick<RawServiceMeshRuntimeOptions, 'bindingPort'>>
): RawServiceMeshRuntime {
  return new RawServiceMeshRuntime({
    ...options,
    bindingPort: options.bindingPort ?? new ZLinkNodeRawBindingPort(),
    applicationJobQueue: options.applicationJobQueue ?? applicationJobQueue()
  });
}

function applicationJobQueue(): ApplicationJobQueue {
  return new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 2_048n }, () => 1n)
  );
}

function runtimeStateWireValue(frame: Uint8Array): number {
  const { value } = decodeServiceWireRecord([frame]);
  const update = value.update as zlink.framework.service.v1.IUpdate;
  return update.admission!.case_1!.routeMesh!.extension!.runtimeState!;
}

function decodeRouteMeshAdmission(frame: Uint8Array, command: number, sourceRid: string) {
  const { value } = decodeServiceWireRecord([frame]);
  assert.equal(serviceRecordCommand(value), command);
  return routeMeshDescriptor(value, sourceRid);
}

test('RouteMesh HELLO uses the generated v2 wire major and required capability', () => {
  const peer = {
    ...descriptor('peer'),
    spotTypes: ['Town'],
    statefulCapabilities: [{ objectKind: 'actor', stableType: 'Player', policy: 'snapshot' }]
  } satisfies ServiceNodeDescriptor;
  const head = encodeRouteMeshAdmission(ServiceWireCommand.hello, peer);
  const [frame] = encodeServiceWireFields([head]);
  const { value } = decodeServiceWireRecord([frame]);
  assert.equal(serviceRecordCommand(value), ServiceWireCommand.hello);
  assert.equal((value.hello as ServiceWireValue).wireMajor, 2);
  const decoded = routeMeshDescriptor(value, 'peer');
  assert.deepEqual(decoded.protocolCapabilities, ['framework-service-v15']);
  assert.deepEqual(decoded.spotTypes, peer.spotTypes);
  assert.deepEqual(decoded.statefulCapabilities, peer.statefulCapabilities);
  assert.throws(() => decodeServiceWireRecord([frame, Buffer.alloc(0)]), ServiceWireParseError);
});

test('RouteMesh admission requires the generated capability but accepts sorted unknown extras', () => {
  const topology = new ServiceTopologyRegistry(descriptor('local'));
  assert.equal(
    topology.admit(
      {
        ...descriptor('peer'),
        protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY, 'object-type:quest']
      },
      'connection-extra'
    ),
    'admitted'
  );
  assert.throws(
    () =>
      new ServiceTopologyRegistry({
        ...descriptor('old'),
        protocolCapabilities: ['framework-service-v12']
      }),
    /framework-service-v15/
  );
});

test('RouteMesh runtime state uses the shared service wire values', () => {
  const expected = [
    ['preparing', 1],
    ['serving', 2],
    ['draining', 3],
    ['stopped', 4],
    ['error', 5]
  ] as const;

  for (const [state, wireValue] of expected) {
    const frame = encodeRouteMeshAdmission(ServiceWireCommand.update, {
      ...descriptor(`state-${state}`),
      state
    });
    assert.equal(runtimeStateWireValue(encodeServiceWireFields([frame])[0]), wireValue);
    assert.equal(
      decodeRouteMeshAdmission(
        encodeServiceWireFields([frame])[0],
        ServiceWireCommand.update,
        `state-${state}`
      ).state,
      state
    );
  }

  const retiring = encodeRouteMeshAdmission(ServiceWireCommand.update, {
    ...descriptor('state-retiring'),
    state: 'retiring'
  });
  assert.equal(runtimeStateWireValue(encodeServiceWireFields([retiring])[0]), 3);
  assert.equal(
    decodeRouteMeshAdmission(
      encodeServiceWireFields([retiring])[0],
      ServiceWireCommand.update,
      'state-retiring'
    ).state,
    'draining'
  );
});

test('RouteMesh admission preserves an optional maintenance wave across updates', () => {
  const initial = {
    ...descriptor('wave-peer'),
    maintenanceWave: 'rolling-a'
  };
  const frame = encodeRouteMeshAdmission(ServiceWireCommand.update, initial);
  assert.equal(
    decodeRouteMeshAdmission(
      encodeServiceWireFields([frame])[0],
      ServiceWireCommand.update,
      initial.nodeRoutingId
    ).maintenanceWave,
    'rolling-a'
  );

  const topology = new ServiceTopologyRegistry(descriptor('wave-local'));
  assert.equal(topology.admit(initial, 'connection-a'), 'admitted');
  assert.equal(
    topology.admit(
      {
        ...initial,
        descriptorRevision: 2n,
        maintenanceWave: 'rolling-b'
      },
      'connection-a',
      undefined,
      undefined,
      ServiceWireCommand.update
    ),
    'admitted'
  );
  assert.equal(topology.peer(initial.nodeRoutingId)?.descriptor.maintenanceWave, 'rolling-b');

  const backend = new ZLinkNodeRawMeshBackend(
    'wave-mesh',
    'wave-node',
    new ZLinkNodeRawBindingPort(),
    applicationJobQueue()
  );
  backend.configureObjectPlacement({
    role: 'server',
    placementWeight: 100,
    activeCapacityLimit: 10,
    pendingCapacityLimit: 2,
    statefulCapabilities: [{ objectKind: 'actor', stableType: 'player', policy: 'disabled' }],
    spotTypes: [],
    maintenanceWave: 'rolling-a'
  });
  const created = (
    backend as unknown as { createDescriptor(): ServiceNodeDescriptor }
  ).createDescriptor();
  assert.equal(created.maintenanceWave, 'rolling-a');
});

test('RouteMesh hello advertises the configured host instead of the bind host', async () => {
  const sent: Array<{ readonly target: string; readonly parts: readonly Buffer[] }> = [];
  let routes: Array<{ readonly routingId: string; readonly routeGeneration: bigint }> = [];
  let readableHandler: ((receiveReady: boolean, routeReady: boolean) => void) | undefined;
  let completeHello!: () => void;
  const helloSent = new Promise<void>((resolve) => {
    completeHello = resolve;
  });
  const toBytes = (parts: readonly (Uint8Array | { data(): Buffer })[]) =>
    parts.map((part) =>
      part instanceof Uint8Array ? Buffer.from(part) : Buffer.from(part.data())
    );
  const router = {
    allocateRecord: (byteLength: number) =>
      ZLinkBufferMessage.fromOwned(Buffer.allocUnsafe(byteLength)),
    setReadableHandler(handler: (receiveReady: boolean, routeReady: boolean) => void) {
      readableHandler = handler;
    },
    setRoutingId() {},
    setReceiveFlowState() {},
    bind(endpoint: string) {
      assert.equal(endpoint, 'tcp://127.0.0.2:0');
    },
    localEndpoint: () => 'tcp://127.0.0.2:28730',
    routesSnapshot: () => routes,
    connectToRoutingId(routingId: string, endpoint: string) {
      assert.equal(routingId, 'peer-node');
      assert.equal(endpoint, 'tcp://127.0.0.1:28731');
    },
    submitSend(target: string, parts: readonly (Uint8Array | { data(): Buffer })[]) {
      sent.push({ target, parts: toBytes(parts) });
      completeHello();
      return { result: SubmitResult.Ok, admitted: Promise.resolve() };
    },
    async send(target: string, parts: readonly (Uint8Array | { data(): Buffer })[]) {
      sent.push({ target, parts: toBytes(parts) });
      completeHello();
    },
    receive: () => undefined,
    close() {}
  } as unknown as ZLinkRawRouterPort;
  const binding = {
    createHost: () =>
      ({
        createRouter: () => router,
        close() {},
        shutdown() {}
      }) as unknown as ZLinkRawHostPort
  } satisfies ZLinkRawBindingPort;
  const backend = new ZLinkNodeRawMeshBackend(
    'advertise-mesh',
    'advertise-node',
    binding,
    applicationJobQueue()
  );
  backend.setBind('tcp://127.0.0.2:0');
  backend.setAdvertiseHost('127.0.0.1');
  backend.start();
  try {
    assert.equal(typeof readableHandler, 'function');
    await backend.connectPeer({
      endpoint: 'tcp://127.0.0.1:28731',
      expectedRid: 'peer-node'
    });
    assert.equal(sent.length, 0);
    routes = [{ routingId: 'peer-node', routeGeneration: 1n }];
    readableHandler!(false, true);
    await helloSent;
    assert.equal(sent.length, 1);
    assert.equal(sent[0]!.target, 'peer-node');
    assert.equal(
      decodeRouteMeshAdmission(sent[0]!.parts[0]!, ServiceWireCommand.hello, 'advertise-node')
        .advertisedEndpoint,
      'tcp://127.0.0.1:28730'
    );
  } finally {
    await backend.close();
  }
});

test('RouteMesh admission rejects malformed UTF-8 instead of replacing bytes', () => {
  const meshName = 'canonical-utf8-mesh';
  const frame = Buffer.from(
    encodeServiceWireFields([
      encodeRouteMeshAdmission(ServiceWireCommand.update, { ...descriptor('utf8-peer'), meshName })
    ])[0]
  );
  const meshOffset = frame.indexOf(Buffer.from(meshName, 'utf8'));
  assert.ok(meshOffset > 0);
  frame[meshOffset] = 0xff;
  assert.throws(
    () => decodeRouteMeshAdmission(frame, ServiceWireCommand.update, 'utf8-peer'),
    (error: Error) =>
      error instanceof ServiceWireParseError &&
      (error.cause as NodeJS.ErrnoException).code === 'ERR_ENCODING_INVALID_ENCODED_DATA'
  );
});

test('golden: RouteMesh reply records carry the selected protobuf tail', () => {
  const ok = encodeStatefulReply(7n, RequestResult.Ok, 0);
  assert.equal(ok.toString('hex'), 'a201080807100122024200');
  const denied = encodeStatefulReply(8n, 106, code.requestRejected, {
    kind: 'streamBindRejected',
    rejectionMessage: 'denied'
  });
  assert.equal(denied.toString('hex'), 'a201120808106b1810220a22080a0664656e696564');
});

test('reply headers round-trip a typed Stream bind rejection and reject the wrong operation', () => {
  const ok = encodeStatefulReply(7n, RequestResult.Ok, 0);
  assert.deepEqual(decodeStatefulReply([ok], 7n, 'nodeRequest'), {
    correlation: 7n,
    terminalResult: RequestResult.Ok,
    failureCode: 0
  });
  const denied = encodeStatefulReply(8n, 106, code.requestRejected, {
    kind: 'streamBindRejected',
    rejectionMessage: 'denied'
  });
  assert.deepEqual(decodeStatefulReply([denied], 8n, 'streamBind'), {
    correlation: 8n,
    terminalResult: 106,
    failureCode: code.requestRejected,
    tail: { kind: 'streamBindRejected', rejectionMessage: 'denied' }
  });
  assert.throws(() => decodeStatefulReply([denied], 8n, 'nodeRequest'), {
    name: 'ServiceWireValidationError',
    rule: 'request-specific-tail'
  });
});

test('application receives a view of the record payload in the original part', () => {
  const payload = Uint8Array.from([0, 1, 2, 3, 4, 5]).subarray(2, 5);
  const payloadDescriptor = { packetName: 'Notice', contentType: 'application/octet-stream' };
  const head = encodeServiceRecord('nodeSend', { payloadDescriptor });
  const [record] = encodeServiceWireFields([head, payload]);
  const received = decodeServiceWireRecord([record]);
  assert.equal(received.payload!.buffer, record.buffer);
  assert.equal(received.payload!.byteOffset, record.byteOffset + record.length - payload.length);
  assert.deepEqual(
    serviceApplicationPayload(received.value.nodeSend as ServiceWireValue, received.payload!),
    {
      ...payloadDescriptor,
      payload: Buffer.from([2, 3, 4])
    }
  );
});

test('topology snapshots fence reconnect and exclude retiring placement targets', () => {
  const topology = new ServiceTopologyRegistry(descriptor('local'));
  const peer = { ...descriptor('peer'), state: 'serving' as const };
  assert.equal(
    topology.admit(peer, 'connection-a', undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );
  assert.equal(topology.selectChannel('alpha')?.descriptor.nodeRoutingId, 'peer');
  assert.equal(topology.selectPlacement()?.descriptor.nodeRoutingId, 'peer');

  // An admission on the route Core selected after connection-a replaces it; a
  // late disconnect of the replaced route does not remove the new admission.
  assert.equal(
    topology.admit(peer, 'connection-b', undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );
  assert.equal(topology.disconnect('peer', 'connection-a'), false);
  assert.equal(topology.peer('peer')?.connectionId, 'connection-b');

  const conflicting = { ...peer, state: 'retiring' as const };
  assert.equal(topology.admit(conflicting, 'connection-b'), 'staleDescriptor');
  const retiring = { ...conflicting, descriptorRevision: 2n };
  assert.equal(
    topology.admit(retiring, 'connection-b', undefined, undefined, ServiceWireCommand.update),
    'admitted'
  );
  assert.equal(topology.disconnect('peer', 'connection-a'), false);
  assert.equal(topology.selectChannel('alpha'), undefined);
  assert.equal(topology.selectPlacement(), undefined);
});

test('RouteMesh admission classifies stale and conflicting descriptor revisions as protocol errors', async () => {
  const runtime = rawServiceRuntime({ descriptor: descriptor('local') });
  const current = {
    ...descriptor('peer'),
    descriptorRevision: 2n,
    state: 'serving' as const
  };
  assert.equal(
    runtime.topology.admit(current, 'route:7', undefined, () =>
      runtime.liveness.admit(current.nodeRoutingId, 7n, 0)
    ),
    'admitted'
  );
  (runtime as unknown as { selectedRoutes: Map<string, bigint> }).selectedRoutes.set(
    current.nodeRoutingId,
    7n
  );
  const processReceived = (
    runtime as unknown as {
      processReceived(
        record: {
          sourceRid: string;
          routeGeneration: bigint;
          parts: readonly Buffer[];
        },
        nowMs: number
      ): Promise<string>;
    }
  ).processReceived.bind(runtime);

  assert.equal(
    await processReceived(
      {
        sourceRid: current.nodeRoutingId,
        routeGeneration: 7n,
        parts: encodeServiceWireFields([
          encodeRouteMeshAdmission(ServiceWireCommand.update, {
            ...current,
            descriptorRevision: 1n
          })
        ])
      },
      performance.now()
    ),
    'protocolError'
  );
  assert.equal(
    await processReceived(
      {
        sourceRid: current.nodeRoutingId,
        routeGeneration: 7n,
        parts: encodeServiceWireFields([
          encodeRouteMeshAdmission(ServiceWireCommand.update, {
            ...current,
            channels: [{ name: 'alpha', weight: 99 }]
          })
        ])
      },
      performance.now()
    ),
    'protocolError'
  );
  assert.equal(runtime.topology.peer(current.nodeRoutingId)?.descriptor.descriptorRevision, 2n);
});

test('channel selection excludes admitted peers until the caller confirms readiness', () => {
  const topology = new ServiceTopologyRegistry({
    ...descriptor('local'),
    state: 'serving',
    channels: [{ name: 'alpha', weight: 0 }]
  });
  const peer = { ...descriptor('peer'), state: 'serving' as const };
  assert.equal(
    topology.admit(peer, 'connection-a', undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );

  assert.equal(
    topology.selectChannel('alpha', () => false),
    undefined
  );
  assert.equal(
    topology.selectChannel('alpha', (candidate) => candidate.descriptor.nodeRoutingId === 'peer')
      ?.descriptor.nodeRoutingId,
    'peer'
  );
});

test('object placement excludes admitted peers until the caller confirms readiness', () => {
  const topology = new ServiceTopologyRegistry({
    ...descriptor('local'),
    state: 'serving',
    objectRole: 'client',
    channels: [{ name: 'alpha', weight: 0 }]
  });
  const peer = {
    ...descriptor('peer'),
    state: 'serving' as const,
    statefulCapabilities: [{ objectKind: 'actor', stableType: 'quest', policy: 'disabled' }]
  } satisfies ServiceNodeDescriptor;
  assert.equal(
    topology.admit(peer, 'connection-a', undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );
  assert.equal(
    topology.selectObjectPlacement('quest', () => false),
    undefined
  );
  assert.equal(
    topology.selectObjectPlacement('quest', (candidate) => candidate.nodeRoutingId === 'peer')
      ?.nodeRoutingId,
    'peer'
  );
});

test('object placement checks capacity before applying a zero placement weight', () => {
  const exhausted = new ServiceTopologyRegistry({
    ...descriptor('zero-weight-exhausted'),
    state: 'serving',
    placementWeight: 0,
    statefulCapabilities: [{ objectKind: 'actor', stableType: 'quest', policy: 'disabled' }],
    activeCapacityLimit: 1,
    activeCapacityUsed: 1
  });
  assert.equal(exhausted.objectPlacementStatus('quest'), 'capacity');

  const filtered = new ServiceTopologyRegistry({
    ...descriptor('zero-weight-available'),
    state: 'serving',
    placementWeight: 0,
    statefulCapabilities: [{ objectKind: 'actor', stableType: 'quest', policy: 'disabled' }]
  });
  // Spot address §4.1 steps 5–7: weight does not remove the registered type.
  assert.equal(filtered.objectPlacementStatus('quest'), 'unavailable');
});

test('topology admission fences expected identity, immutable revisions, duplicate pipes, and late disconnect', () => {
  const topology = new ServiceTopologyRegistry(descriptor('local'));
  const peer = { ...descriptor('peer'), state: 'serving' as const };
  assert.equal(
    topology.admit(peer, 'pipe-z', {
      endpoint: peer.advertisedEndpoint,
      securityIdentity: peer.securityIdentity,
      lifecycleGeneration: peer.lifecycleGeneration
    }),
    'admitted'
  );
  assert.equal(
    topology.admit(peer, 'pipe-z', {
      endpoint: peer.advertisedEndpoint,
      securityIdentity: peer.securityIdentity,
      lifecycleGeneration: peer.lifecycleGeneration
    }),
    'admitted'
  );

  assert.equal(
    topology.admit({ ...peer, advertisedEndpoint: 'inproc://unexpected' }, 'pipe-y', {
      endpoint: peer.advertisedEndpoint,
      securityIdentity: peer.securityIdentity
    }),
    'invalidDescriptor'
  );
  assert.equal(
    topology.admit({ ...peer, lifecycleGeneration: 2n }, 'pipe-y', {
      endpoint: peer.advertisedEndpoint,
      securityIdentity: peer.securityIdentity,
      lifecycleGeneration: peer.lifecycleGeneration
    }),
    'invalidDescriptor'
  );
  assert.equal(
    topology.admit({ ...peer, securityIdentity: 'other' }, 'pipe-y', {
      endpoint: peer.advertisedEndpoint,
      securityIdentity: peer.securityIdentity
    }),
    'invalidDescriptor'
  );

  assert.equal(
    topology.admit(
      {
        ...peer,
        descriptorRevision: 2n,
        channels: [{ name: 'different', weight: 100 }]
      },
      'pipe-z',
      undefined,
      undefined,
      ServiceWireCommand.update
    ),
    'invalidDescriptor'
  );
  assert.equal(
    topology.admit(
      {
        ...peer,
        descriptorRevision: 2n,
        objectRole: 'client'
      },
      'pipe-z',
      undefined,
      undefined,
      ServiceWireCommand.update
    ),
    'invalidDescriptor'
  );
  const immutableRevisions: ServiceNodeDescriptor[] = [
    {
      ...peer,
      descriptorRevision: 2n,
      applicationVersion: peer.applicationVersion + 1n
    },
    {
      ...peer,
      descriptorRevision: 2n,
      statefulCapabilities: [{ objectKind: 'actor', stableType: 'other', policy: 'disabled' }]
    },
    {
      ...peer,
      descriptorRevision: 2n,
      activeCapacityLimit: peer.activeCapacityLimit + 1
    },
    {
      ...peer,
      descriptorRevision: 2n,
      pendingCapacityLimit: peer.pendingCapacityLimit + 1
    }
  ];
  for (const revision of immutableRevisions) {
    assert.equal(
      topology.admit(revision, 'pipe-z', undefined, undefined, ServiceWireCommand.update),
      'invalidDescriptor'
    );
  }

  // Core selects the one route per RID. An admission on the route that
  // replaced it wins, and a late disconnect of the replaced route is ignored.
  assert.equal(topology.admit(peer, 'pipe-a'), 'admitted');
  assert.equal(topology.peer('peer')?.connectionId, 'pipe-a');
  assert.equal(topology.admit(peer, 'pipe-0'), 'admitted');
  assert.equal(topology.disconnect('peer', 'pipe-a'), false);
  assert.equal(topology.peer('peer')?.connectionId, 'pipe-0');
});

test('topology treats lifecycle generation as an opaque equality token', () => {
  const topology = new ServiceTopologyRegistry(descriptor('local'));
  const first = {
    ...descriptor('peer'),
    lifecycleGeneration: 99n,
    state: 'serving' as const
  };
  const replacement = {
    ...first,
    lifecycleGeneration: 3n,
    descriptorRevision: 1n
  };

  assert.equal(topology.admit(first, 'old-connection'), 'admitted');
  assert.equal(topology.admit(replacement, 'current-connection'), 'admitted');
  assert.equal(topology.peer('peer')?.descriptor.lifecycleGeneration, 3n);
  assert.equal(topology.disconnect('peer', 'old-connection'), false);
  assert.equal(topology.peer('peer')?.connectionId, 'current-connection');
});

test('raw runtime admits a discovered same-RID replacement only after its exact lifecycle fence', async () => {
  const runtime = rawServiceRuntime({ descriptor: descriptor('local') });
  const old = {
    ...descriptor('peer', 'tcp://old-peer:41001'),
    lifecycleGeneration: 99n,
    state: 'serving' as const
  };
  const replacement = {
    ...old,
    advertisedEndpoint: 'tcp://replacement-peer:42001',
    securityIdentity: 'replacement-security',
    lifecycleGeneration: 3n,
    descriptorRevision: 1n
  };
  const oldConnection = 'route:1';
  const replacementConnection = 'route:2';
  const disconnectedEndpoints: string[] = [];
  const disconnectedRids: string[] = [];
  const internal = runtime as unknown as {
    expectedPeers: Map<
      string,
      {
        meshName: string;
        nodeRoutingId: string;
        endpoint: string;
        securityIdentity: string;
        lifecycleGeneration: bigint;
      }
    >;
    router: {
      send(targetRid: string, parts: readonly Uint8Array[]): Promise<void>;
      submitSend: ZLinkRawRouterPort['submitSend'];
      disconnectRid(routingId: string): void;
      disconnect(endpoint: string): void;
    };
    admitPeer(
      descriptor: ServiceNodeDescriptor,
      connectionId: string,
      nowMs: number,
      expected: {
        endpoint: string;
        securityIdentity: string;
        lifecycleGeneration: bigint;
      },
      command?: number
    ): string;
  };
  internal.router = {
    submitSend() {
      return { result: SubmitResult.Ok, admitted: Promise.resolve() };
    },
    async send(): Promise<void> {},
    disconnectRid(routingId): void {
      disconnectedRids.push(routingId);
    },
    disconnect(endpoint): void {
      disconnectedEndpoints.push(endpoint);
    }
  };
  assert.equal(
    runtime.topology.admit(old, oldConnection, undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );
  runtime.liveness.admit(old.nodeRoutingId, oldConnection, 1);
  const oldProbe = runtime.liveness.tick(1).probes[0]!;
  assert.equal(
    runtime.liveness.acknowledge(old.nodeRoutingId, oldConnection, oldProbe.probeId, 1),
    true
  );
  assert.equal(runtime.isPeerRouteReady(old.nodeRoutingId, old.lifecycleGeneration), true);

  runtime.expectPeerByRoutingId(
    replacement.advertisedEndpoint,
    replacement.nodeRoutingId,
    replacement.securityIdentity,
    replacement.lifecycleGeneration
  );
  runtime.disconnectPeer(old.advertisedEndpoint, old.nodeRoutingId, old.lifecycleGeneration);
  assert.deepEqual(disconnectedRids, []);
  assert.equal(runtime.topology.peer(old.nodeRoutingId)?.connectionId, oldConnection);
  assert.equal(runtime.isPeerRouteReady(old.nodeRoutingId, old.lifecycleGeneration), true);

  const expected = internal.expectedPeers.get(old.nodeRoutingId)!;
  assert.equal(
    internal.admitPeer(replacement, replacementConnection, 2, expected, ServiceWireCommand.admit),
    'admitted'
  );
  assert.equal(
    runtime.topology.peer(old.nodeRoutingId)?.descriptor.lifecycleGeneration,
    replacement.lifecycleGeneration
  );
  assert.equal(runtime.topology.peer(old.nodeRoutingId)?.connectionId, replacementConnection);
  assert.equal(runtime.isPeerRouteReady(old.nodeRoutingId, replacement.lifecycleGeneration), true);
  assert.equal(runtime.isPeerRouteReady(old.nodeRoutingId, old.lifecycleGeneration), false);
  // Core owns physical replacement. Framework keeps the replacement intent
  // while applying the descriptor fence.
  assert.deepEqual(disconnectedEndpoints, []);
  assert.deepEqual(disconnectedRids, []);

  assert.equal(internal.admitPeer(old, 'route:3', 3, expected), 'invalidDescriptor');
  assert.equal(
    runtime.topology.peer(old.nodeRoutingId)?.descriptor.lifecycleGeneration,
    replacement.lifecycleGeneration
  );
  assert.equal(runtime.topology.peer(old.nodeRoutingId)?.connectionId, replacementConnection);
  assert.deepEqual(disconnectedEndpoints, []);
  assert.deepEqual(disconnectedRids, []);
  assert.deepEqual(internal.expectedPeers.get(old.nodeRoutingId), expected);
});

test('raw disconnect fences a late lifecycle generation after peer replacement', () => {
  const endpoint = nativeTestEndpoint(`zlink-m6a-generation-fence-${process.pid}-${Date.now()}`);
  const runtime = rawServiceRuntime({
    descriptor: descriptor('local-generation-fence', endpoint)
  });
  runtime.start();
  try {
    const peerEndpoint = 'tcp://peer-generation-fence:7001';
    const current = {
      ...descriptor('peer-generation-fence', peerEndpoint),
      lifecycleGeneration: 3n,
      state: 'serving' as const
    };
    assert.equal(runtime.topology.admit(current, 'current-connection'), 'admitted');

    runtime.disconnectPeer(peerEndpoint, current.nodeRoutingId, 99n);

    assert.equal(runtime.topology.peer(current.nodeRoutingId)?.descriptor.lifecycleGeneration, 3n);
    assert.equal(runtime.topology.peer(current.nodeRoutingId)?.connectionId, 'current-connection');
  } finally {
    runtime.close();
  }
});

test('raw disconnect tolerates a late native route removal after the peer is already gone', () => {
  const endpoint = nativeTestEndpoint(`zlink-m6a-late-disconnect-${process.pid}-${Date.now()}`);
  const runtime = rawServiceRuntime({
    descriptor: descriptor('local-late-disconnect', endpoint)
  });
  runtime.start();
  try {
    const peer = {
      ...descriptor('peer-late-disconnect', 'tcp://peer-late-disconnect:7001'),
      state: 'serving' as const
    };
    assert.equal(runtime.topology.admit(peer, 'late-connection'), 'admitted');
    assert.doesNotThrow(() => {
      runtime.disconnectPeer(peer.advertisedEndpoint, peer.nodeRoutingId, peer.lifecycleGeneration);
    });
    assert.equal(runtime.topology.peer(peer.nodeRoutingId), undefined);
  } finally {
    runtime.close();
  }
});

test('Object Client pairs are NotRequired only when neither side has a RouteMesh server channel', () => {
  const client = {
    ...descriptor('local-client'),
    objectRole: 'client' as const,
    channels: [],
    state: 'serving' as const
  };
  const remoteClient = {
    ...client,
    nodeRoutingId: 'remote-client',
    advertisedEndpoint: 'inproc://remote-client'
  };
  const topology = new ServiceTopologyRegistry(client);

  assert.equal(topology.admit(remoteClient, 'client-pair'), 'notRequired');
  assert.equal(topology.peers().length, 0);
  assert.equal(topology.notRequiredPeerDescriptor('remote-client')?.nodeRoutingId, 'remote-client');

  const weightZeroServerMembership = {
    ...remoteClient,
    lifecycleGeneration: remoteClient.lifecycleGeneration + 1n,
    descriptorRevision: 2n,
    channels: [{ name: 'control', weight: 0 }]
  };
  // ChannelName membership is immutable within a lifecycle (MeshNode §7.1).
  assert.equal(
    topology.admit(
      { ...weightZeroServerMembership, lifecycleGeneration: remoteClient.lifecycleGeneration },
      'client-pair'
    ),
    'staleDescriptor'
  );
  assert.equal(
    topology.notRequiredPeerDescriptor('remote-client')?.descriptorRevision,
    remoteClient.descriptorRevision
  );
  assert.equal(topology.admit(weightZeroServerMembership, 'weight-zero-server'), 'admitted');
  assert.equal(topology.notRequiredPeerDescriptor('remote-client'), undefined);
  assert.equal(topology.peer('remote-client')?.connectionId, 'weight-zero-server');

  const remoteServer = {
    ...remoteClient,
    nodeRoutingId: 'remote-server',
    advertisedEndpoint: 'inproc://remote-server',
    objectRole: 'server' as const
  };
  assert.equal(topology.admit(remoteServer, 'object-server'), 'admitted');
});

test('public weights preserve boundaries, descriptor revisions, ratios, and capacity-first selection', () => {
  const topology = new ServiceTopologyRegistry({
    ...descriptor('local'),
    state: 'serving',
    placementWeight: 0,
    channels: [{ name: 'alpha', weight: 0 }]
  });
  const low = {
    ...descriptor('low'),
    state: 'serving' as const,
    channels: [{ name: 'alpha', weight: 100 }],
    placementWeight: 100
  };
  const high = {
    ...descriptor('high'),
    state: 'serving' as const,
    channels: [{ name: 'alpha', weight: 300 }],
    placementWeight: 300
  };
  const full = {
    ...descriptor('full'),
    state: 'serving' as const,
    channels: [{ name: 'alpha', weight: 0 }],
    placementWeight: 10_000,
    activeCapacityUsed: 10_000
  };
  assert.equal(
    topology.admit(low, 'low-1', undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );
  assert.equal(
    topology.admit(high, 'high-1', undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );
  assert.equal(
    topology.admit(full, 'full-1', undefined, undefined, ServiceWireCommand.admit),
    'admitted'
  );

  const channelCounts = new Map<string, number>();
  const placementCounts = new Map<string, number>();
  for (let index = 0; index < 400; index++) {
    const channel = topology.selectChannel('alpha')!.descriptor.nodeRoutingId;
    channelCounts.set(channel, (channelCounts.get(channel) ?? 0) + 1);
    const placement = topology.selectPlacement()!.descriptor.nodeRoutingId;
    placementCounts.set(placement, (placementCounts.get(placement) ?? 0) + 1);
  }
  assert.deepEqual(Object.fromEntries(channelCounts), { high: 300, low: 100 });
  assert.deepEqual(Object.fromEntries(placementCounts), { high: 300, low: 100 });
  assert.equal(channelCounts.has('full'), false);
  assert.equal(placementCounts.has('full'), false);

  const balanced = new ServiceTopologyRegistry({
    ...descriptor('balanced-local'),
    state: 'serving',
    channels: [{ name: 'alpha', weight: 0 }]
  });
  assert.equal(
    balanced.admit(
      {
        ...descriptor('balanced-a'),
        state: 'serving',
        channels: [{ name: 'alpha', weight: 100 }]
      },
      'balanced-a-1',
      undefined,
      undefined,
      ServiceWireCommand.admit
    ),
    'admitted'
  );
  assert.equal(
    balanced.admit(
      {
        ...descriptor('balanced-b'),
        state: 'serving',
        channels: [{ name: 'alpha', weight: 100 }]
      },
      'balanced-b-1',
      undefined,
      undefined,
      ServiceWireCommand.admit
    ),
    'admitted'
  );
  const balancedCounts = new Map<string, number>();
  for (let index = 0; index < 40; index += 1) {
    const selected = balanced.selectChannel('alpha')!.descriptor.nodeRoutingId;
    balancedCounts.set(selected, (balancedCounts.get(selected) ?? 0) + 1);
  }
  assert.deepEqual(Object.fromEntries(balancedCounts), { 'balanced-a': 20, 'balanced-b': 20 });

  const disabledHigh = {
    ...high,
    descriptorRevision: 2n,
    channels: [{ name: 'alpha', weight: 0 }],
    placementWeight: 0
  };
  assert.equal(
    topology.admit(disabledHigh, 'high-1', undefined, undefined, ServiceWireCommand.update),
    'admitted'
  );
  assert.equal(topology.selectChannel('alpha')?.descriptor.nodeRoutingId, 'low');
  assert.equal(topology.selectPlacement()?.descriptor.nodeRoutingId, 'low');
  assert.throws(
    () =>
      topology.publishLocal({
        ...topology.localDescriptor(),
        descriptorRevision: 2n,
        placementWeight: -1
      }),
    /0\.\.10000/
  );
  assert.throws(
    () =>
      topology.publishLocal({
        ...topology.localDescriptor(),
        descriptorRevision: 2n,
        channels: [{ name: 'alpha', weight: 10_001 }]
      }),
    /0\.\.10000/
  );
});

test('ClientServer selection uses overflow-safe weights and excludes zero-weight revisions', () => {
  const discovery = new ServiceDiscoveryRegistry();
  const add = (serverRoutingId: string, weight: number, descriptorRevision = 1n) =>
    discovery.admitClientServer(
      {
        channelName: 'orders',
        serverRoutingId,
        lifecycleGeneration: 1n,
        descriptorRevision,
        weight,
        state: 'serving',
        securityIdentity: 'default',
        effectiveMaxMessageBytes: 1024,
        advertisedEndpoint: `tcp://${serverRoutingId}:7001`
      },
      `${serverRoutingId}-${descriptorRevision}`
    );
  assert.equal(add('low', 100), true);
  assert.equal(add('high', 300), true);

  const counts = new Map<string, number>();
  for (let index = 0; index < 400; index++) {
    const selected = discovery.selectClientServer('orders')!.serverRoutingId;
    counts.set(selected, (counts.get(selected) ?? 0) + 1);
  }
  assert.deepEqual(Object.fromEntries(counts), { high: 300, low: 100 });
  assert.equal(add('high', 0, 2n), true);
  assert.equal(discovery.selectClientServer('orders')?.serverRoutingId, 'low');
  assert.throws(() => add('invalid-negative', -1), /0\.\.10000/);
  assert.throws(() => add('invalid-high', 10_001), /0\.\.10000/);
});

test('ClientServer keeps a known target observable while its transport is disconnected', () => {
  const discovery = new ServiceDiscoveryRegistry();
  const descriptor = {
    channelName: 'orders',
    serverRoutingId: 'server-a',
    lifecycleGeneration: 1n,
    descriptorRevision: 1n,
    weight: 100,
    state: 'serving' as const,
    securityIdentity: 'default',
    effectiveMaxMessageBytes: 1024,
    advertisedEndpoint: 'tcp://server-a:7001'
  };

  assert.equal(discovery.admitClientServer(descriptor, 'connection-a'), true);
  assert.equal(discovery.markClientServerDisconnected('orders', 'server-a', 'connection-a'), true);
  assert.equal(discovery.selectClientServer('orders'), undefined);
  assert.equal(discovery.clientServerDescriptors('orders')[0]?.state, 'disconnected');

  assert.equal(
    discovery.admitClientServer({ ...descriptor, state: 'serving' }, 'connection-b'),
    true
  );
  assert.equal(discovery.selectClientServer('orders')?.serverRoutingId, 'server-a');
  assert.equal(discovery.markClientServerDisconnected('orders', 'server-a', 'connection-a'), false);
});

test('runtime weight changes increment the local descriptor revision and preserve public bounds', async () => {
  const runtime = rawServiceRuntime({
    descriptor: {
      ...descriptor('runtime-options'),
      state: 'serving'
    }
  });
  const initial = runtime.topology.localDescriptor();
  await runtime.updateLocalDescriptor({ placementWeight: 0 });
  const placement = runtime.topology.localDescriptor();
  assert.equal(placement.descriptorRevision, initial.descriptorRevision + 1n);
  assert.equal(placement.placementWeight, 0);

  await runtime.updateLocalDescriptor({
    channelName: 'alpha',
    channelWeight: 10_000
  });
  const channel = runtime.topology.localDescriptor();
  assert.equal(channel.descriptorRevision, placement.descriptorRevision + 1n);
  assert.equal(channel.channels.find((candidate) => candidate.name === 'alpha')?.weight, 10_000);
});

test('mailbox has no hidden admission cap and owner claims progress independently', () => {
  const mailbox = new ServiceMailbox();
  assert.equal(
    mailbox.tryEnqueue({
      owner: 'spot-a',
      domain: 'application',
      parts: [Buffer.from([1, 2, 3])]
    }),
    true
  );
  assert.equal(
    mailbox.tryEnqueue({
      owner: 'spot-a',
      domain: 'application',
      parts: [Buffer.from([4, 5])]
    }),
    true
  );
  assert.equal(
    mailbox.tryEnqueue({
      owner: 'spot-b',
      domain: 'application',
      parts: [Buffer.from([6])]
    }),
    true
  );
  assert.equal(
    mailbox.tryEnqueue({
      owner: 'peer-a',
      domain: 'infrastructure',
      parts: [Buffer.from([9])]
    }),
    true
  );

  const application = mailbox.tryClaim('application', 1, 8)!;
  const parallelOwner = mailbox.tryClaim('application', 1, 8)!;
  assert.equal(parallelOwner.owner, 'spot-b');
  mailbox.releaseClaimedPayload(application.records![0]!);
  assert.equal(application.records![0]!.parts.length, 0);
  const infrastructure = mailbox.tryClaim('infrastructure', 1, 8)!;
  assert.equal(infrastructure.records!.length, 1);
  assert.equal(mailbox.release(infrastructure), true);
  assert.equal(mailbox.release(infrastructure), false);
  assert.equal(mailbox.release(parallelOwner), true);
  assert.equal(mailbox.release(application), true);
  assert.equal(mailbox.tryClaim('application', 1, 8)?.records!.length, 1);
});

test('remote request is not rejected by legacy mailbox limits after shared admission', async () => {
  const jobs = applicationJobQueue();
  const runtime = rawServiceRuntime({
    descriptor: descriptor('local'),
    applicationJobQueue: jobs
  });
  assert.equal(
    runtime.topology.admit(
      {
        ...descriptor('peer'),
        state: 'serving'
      },
      'peer-connection',
      undefined,
      () => runtime.liveness.admit('peer', 1n, 0),
      ServiceWireCommand.admit
    ),
    'admitted'
  );
  assert.equal(
    runtime.mailbox.tryEnqueue({
      owner: 'node:occupied',
      domain: 'application',
      parts: [Buffer.from('occupied')]
    }),
    true
  );
  let reply: readonly Uint8Array[] | undefined;
  const internals = runtime as unknown as {
    processReceived(
      received: {
        sourceRid: string;
        routeGeneration: bigint;
        requestSeq: bigint;
        parts: readonly Buffer[];
        reply(parts: readonly Uint8Array[]): void;
      },
      nowMs: number,
      applicationJobOwner: Awaited<ReturnType<RawServiceMeshRuntime['reserveLocalIngress']>>
    ): Promise<string>;
  };
  const applicationJobOwner = await runtime.reserveLocalIngress();
  const result = await internals.processReceived(
    {
      sourceRid: 'peer',
      routeGeneration: 1n,
      requestSeq: 19n,
      parts: encodeServiceWireFields([
        encodeServiceRecord('nodeRequest', {
          correlation: 7n,
          payloadDescriptor: { packetName: 'Blocked', contentType: 'application/octet-stream' }
        }),
        Buffer.from('payload')
      ]),
      reply(parts) {
        reply = parts;
      }
    },
    0,
    applicationJobOwner
  );
  applicationJobOwner.close();

  assert.equal(result, 'application');
  assert.equal(reply, undefined);
  assert.equal(runtime.mailbox.pendingMessages('application'), 2);
  runtime.close();
});

test('raw protocol errors reply when correlation is recoverable and always report diagnostics', async () => {
  const observed: Array<{
    sourceRoutingId: string;
    request: boolean;
    replied: boolean;
    command?: number;
  }> = [];
  const runtime = rawServiceRuntime({
    descriptor: descriptor('local'),
    onProtocolError: (record) => observed.push(record)
  });
  runtime.start();
  for (const peer of ['peer-request', 'peer-send']) {
    assert.equal(
      runtime.topology.admit(
        descriptor(peer),
        1n,
        undefined,
        () => runtime.liveness.admit(peer, 1n, 0),
        ServiceWireCommand.admit
      ),
      'admitted'
    );
  }
  const owner = await runtime.reserveLocalIngress();
  try {
    let reply: readonly Uint8Array[] | undefined;
    assert.equal(
      await runtime.processReceived(
        {
          sourceRid: 'peer-request',
          sourceRoute: Buffer.from('peer-request'),
          routeGeneration: 1n,
          requestSeq: 41n,
          parts: encodeServiceWireFields([encodeServiceRecord('nodeRequest', { correlation: 9n })]),
          reply(parts: readonly (Uint8Array | string | { data(): Buffer; close(): void })[]) {
            assert.ok(
              parts.every(
                (part) =>
                  part instanceof Uint8Array ||
                  (typeof part === 'object' && part !== null && typeof part.data === 'function')
              )
            );
            reply = parts.map((part) =>
              part instanceof Uint8Array
                ? part
                : typeof part === 'string'
                  ? Buffer.from(part)
                  : part.data()
            );
          },
          close() {}
        },
        0,
        owner
      ),
      'protocolError'
    );
    assert.ok(reply);
    assert.deepEqual(
      decodeStatefulReply([decodeServiceWireEnvelope(reply).head], 9n, 'nodeRequest'),
      {
        correlation: 9n,
        terminalResult: 104,
        failureCode: code.requestProtocolError
      }
    );
    assert.equal(
      await runtime.processReceived(
        {
          sourceRid: 'peer-send',
          sourceRoute: Buffer.from('peer-send'),
          routeGeneration: 1n,
          parts: [Buffer.from([0xff])],
          close() {}
        },
        0,
        owner
      ),
      'protocolError'
    );
    assert.deepEqual(observed, [
      {
        sourceRoutingId: 'peer-request',
        request: true,
        replied: true,
        command: ServiceWireCommand.nodeRequest
      },
      { sourceRoutingId: 'peer-send', request: false, replied: false, command: undefined }
    ]);
  } finally {
    owner.close();
    runtime.close();
  }
});

test('#2512 malformed requests recover only schema correlations and original reply paths', async () => {
  const observed: Array<{ request: boolean; replied: boolean }> = [];
  const runtime = rawServiceRuntime({
    descriptor: descriptor('decode-target'),
    onProtocolError: (event) => observed.push(event)
  });
  runtime.start();
  assert.equal(
    runtime.topology.admit(
      descriptor('decode-source'),
      1n,
      undefined,
      () => runtime.liveness.admit('decode-source', 1n, 0),
      ServiceWireCommand.admit
    ),
    'admitted'
  );
  const owner = await runtime.reserveLocalIngress();
  try {
    const correlation = 0x7fffffffffffffffn;
    const commands = [
      ['nodeRequest', 'nodeRequest'],
      ['channelRequest', 'channelRequest'],
      ['spotRequest', 'spotRequest'],
      ['actorRequest', 'actorRequest'],
      ['actorDestroy', 'actorDestroy'],
      ['actorJoin', 'actorJoin'],
      ['boundSessionBind', 'streamBind'],
      ['userSpotCreate', 'userSpotCreate'],
      ['userSpotClose', 'userSpotClose'],
      ['actorCreate', 'actorCreate'],
      ['boundSessionClose', 'boundSessionClose']
    ] as const;
    for (const [command, operation] of commands) {
      for (const mode of [
        'request',
        'truncated',
        'admitted-truncated',
        'unadmitted',
        'zero',
        'above-bound',
        'one-way',
        'no-token'
      ] as const) {
        let replies = 0;
        const diagnosticsBefore = observed.length;
        // The incomplete body parses as protobuf but fails generated field or frame validation.
        const suppliedCorrelation =
          mode === 'zero' ? 0n : mode === 'above-bound' ? correlation + 1n : correlation;
        const [head] = encodeServiceWireFields([
          encodeServiceRecord(command, { correlation: suppliedCorrelation })
        ]);
        const bytes =
          mode === 'truncated' || mode === 'admitted-truncated' ? head.subarray(0, -1) : head;
        const outsideAdmission = mode === 'truncated' || mode === 'unadmitted';
        const result = await runtime.processReceived(
          {
            sourceRid: 'decode-source',
            sourceRoute: Buffer.from('decode-source'),
            routeGeneration: outsideAdmission ? 2n : 1n,
            ...(mode === 'one-way' ? {} : { requestSeq: 1n }),
            parts: [bytes],
            ...(mode === 'no-token'
              ? {}
              : {
                  reply(
                    parts: readonly (Uint8Array | string | { data(): Buffer; close(): void })[]
                  ) {
                    ++replies;
                    assert.ok(
                      parts.every(
                        (part) =>
                          part instanceof Uint8Array ||
                          (typeof part === 'object' &&
                            part !== null &&
                            typeof part.data === 'function')
                      )
                    );
                    assert.deepEqual(
                      decodeStatefulReply(
                        [
                          decodeServiceWireEnvelope(
                            parts.map((part) =>
                              part instanceof Uint8Array
                                ? part
                                : typeof part === 'string'
                                  ? Buffer.from(part)
                                  : part.data()
                            )
                          ).head
                        ],
                        correlation,
                        operation
                      ),
                      {
                        correlation,
                        terminalResult: 104,
                        failureCode: code.requestProtocolError
                      }
                    );
                  }
                }),
            close() {}
          },
          0,
          owner
        );
        assert.equal(result, outsideAdmission ? 'dropped' : 'protocolError', `${command}/${mode}`);
        assert.equal(replies, mode === 'request' ? 1 : 0, `${command}/${mode}`);
        // 06-wire-protocol.ko.md:174-177 requires observing discarded records without a reply path.
        assert.equal(observed.length, diagnosticsBefore + 1, `${command}/${mode}`);
        assert.equal(observed.at(-1)!.replied, replies === 1, `${command}/${mode}`);
      }
    }
  } finally {
    owner.close();
    runtime.close();
  }
});

test('unsequenced canonical actorJoin(28) drops with ProtocolError observation and no reply', async () => {
  type UnsequencedReceived = {
    readonly sourceRid: string;
    readonly routeGeneration: bigint;
    readonly parts: readonly Buffer[];
    reply(parts: readonly Uint8Array[]): void;
    close(): void;
  };
  const observed: Array<{
    sourceRoutingId: string;
    request: boolean;
    replied: boolean;
    command?: number;
  }> = [];
  const runtime = rawServiceRuntime({
    descriptor: descriptor('local'),
    onProtocolError: (record) => observed.push(record)
  });
  runtime.topology.admit(
    { ...descriptor('peer'), state: 'serving' },
    'peer-connection',
    undefined,
    () => runtime.liveness.admit('peer', 1n, 0)
  );
  const stateful = new ServiceStatefulRuntime(runtime, 'local', 1n);
  const frames = [
    encodeServiceRecord('actorJoin', {
      correlation: 17n,
      actor: {
        actorId: 'actor-a',
        actorObjectGeneration: 3n,
        targetNodeRid: Buffer.from('peer'),
        targetNodeGeneration: 1n,
        expectedAuthorityOwnerGeneration: 5n,
        expectedOwnerLeaseGeneration: 7n
      },
      entry: false,
      targetSpot: {
        spotId: 'missing-spot',
        spotObjectGeneration: 11n,
        targetNodeRid: Buffer.from('local'),
        targetNodeGeneration: 1n,
        expectedAuthorityOwnerGeneration: 13n,
        expectedOwnerLeaseGeneration: 17n
      }
    })
  ];
  let replyAttempts = 0;
  const received: UnsequencedReceived = {
    sourceRid: 'peer',
    routeGeneration: 1n,
    parts: encodeServiceWireFields(frames),
    reply(_parts) {
      replyAttempts++;
    },
    close() {}
  };
  const internals = runtime as unknown as {
    processReceived(
      received: UnsequencedReceived,
      nowMs: number,
      applicationJobOwner: Awaited<ReturnType<RawServiceMeshRuntime['reserveLocalIngress']>>
    ): Promise<string>;
  };
  const applicationJobOwner = await runtime.reserveLocalIngress();
  try {
    await assert.doesNotReject(async () => {
      assert.equal(
        await internals.processReceived(received, 0, applicationJobOwner),
        'protocolError'
      );
    });
  } finally {
    applicationJobOwner.close();
  }

  assert.equal(replyAttempts, 0);
  assert.deepEqual(observed, [
    {
      sourceRoutingId: 'peer',
      request: false,
      replied: false,
      command: ServiceWireCommand.actorJoin
    }
  ]);
  stateful.close();
  runtime.close();
});

// 05-transport-liveness.ko.md:228 (§5): admission readiness has no ACK condition.
test('liveness uses 5s/15s defaults, reuses outstanding probes, and fences old connections', () => {
  const liveness = new ServiceLivenessRegistry();
  liveness.admit('peer', 'connection-a', 0);
  const first = liveness.tick(5_000);
  assert.equal(first.probes.length, 1);
  const probeId = first.probes[0]!.probeId;
  assert.equal(liveness.tick(10_000).probes[0]!.probeId, probeId);
  assert.equal(liveness.acknowledge('peer', 'connection-a', probeId, 10_001), true);

  liveness.admit('peer', 'connection-b', 10_002);
  assert.equal(liveness.disconnect('peer', 'connection-a'), false);
  assert.equal(liveness.acknowledge('peer', 'connection-a', probeId, 10_003), false);
  assert.deepEqual(liveness.tick(25_002).timedOutNodes, ['peer']);
});

test('ClientServer selection and classic fanout discovery use dedicated descriptor sets', () => {
  const discovery = new ServiceDiscoveryRegistry();
  assert.equal(
    discovery.admitClientServer(
      {
        channelName: 'orders',
        serverRoutingId: 'server-a',
        lifecycleGeneration: 1n,
        descriptorRevision: 1n,
        weight: 100,
        state: 'serving',
        securityIdentity: 'default',
        effectiveMaxMessageBytes: 1024,
        advertisedEndpoint: 'tcp://server-a:7001'
      },
      'connection-a'
    ),
    true
  );
  assert.equal(discovery.selectClientServer('orders')?.serverRoutingId, 'server-a');
  assert.equal(discovery.removeClientServer('orders', 'server-a', 'old-connection'), false);
  assert.equal(
    discovery.admitClientServer(
      {
        channelName: 'orders',
        serverRoutingId: 'server-a',
        lifecycleGeneration: 1n,
        descriptorRevision: 1n,
        weight: 100,
        state: 'serving',
        securityIdentity: 'default',
        effectiveMaxMessageBytes: 1024,
        advertisedEndpoint: 'tcp://server-a:7001'
      },
      'connection-b'
    ),
    true
  );
  assert.equal(discovery.removeClientServer('orders', 'server-a', 'connection-a'), false);

  assert.equal(
    discovery.admitFanoutPublisher(
      {
        channelName: 'events',
        publisherRoutingId: 'publisher-a',
        lifecycleGeneration: 1n,
        descriptorRevision: 1n,
        advertisedEndpoint: 'tcp://publisher-a:7002',
        state: 'serving'
      },
      'fanout-a'
    ),
    true
  );
  assert.deepEqual(
    discovery.fanoutEndpoints('events').map((value) => value.publisherRoutingId),
    ['publisher-a']
  );
});

test('security identity mismatch reject does not mark a peer NotRequired', async () => {
  const runtime = rawServiceRuntime({
    descriptor: { ...descriptor('local'), channels: [], objectRole: 'client' }
  });
  const internals = runtime as unknown as {
    processReceived(
      received: { sourceRid: string; parts: readonly Buffer[] },
      nowMs: number
    ): Promise<string>;
  };
  try {
    assert.equal(
      await internals.processReceived(
        {
          sourceRid: 'peer',
          parts: encodeServiceWireFields([
            encodeServiceRecord('reject', {
              reason: RejectReason.REJECT_REASON_SECURITY_IDENTITY_MISMATCH
            })
          ])
        },
        0
      ),
      'infrastructure'
    );
    assert.equal(runtime.topology.notRequiredPeerDescriptor('peer'), undefined);
  } finally {
    runtime.close();
  }
});
test('raw admission keeps Object Client-only pairs out of liveness and records NotRequired', async () => {
  const nonce = `${process.pid}-${Date.now()}`;
  let leftDescriptor: ServiceNodeDescriptor = {
    ...descriptor('client-left', nativeTestEndpoint(`zlink-m6a-client-left-${nonce}`)),
    channels: [],
    objectRole: 'client' as const
  };
  let rightDescriptor: ServiceNodeDescriptor = {
    ...descriptor('client-right', nativeTestEndpoint(`zlink-m6a-client-right-${nonce}`)),
    channels: [],
    objectRole: 'client' as const
  };
  const left = rawServiceRuntime({ descriptor: leftDescriptor });
  const right = rawServiceRuntime({ descriptor: rightDescriptor });
  left.start();
  right.start();
  leftDescriptor = left.topology.localDescriptor();
  rightDescriptor = right.topology.localDescriptor();
  try {
    left.connectPeer(rightDescriptor.advertisedEndpoint, rightDescriptor);
    await pollUntil(async () => {
      await left.observeSelectedRoutes();
      await right.observeSelectedRoutes();
      await left.announceExpectedPeers();
      await right.pumpOne();
      await left.pumpOne();
      return (
        left.topology.notRequiredPeerDescriptor('client-right') !== undefined &&
        right.topology.notRequiredPeerDescriptor('client-left') !== undefined
      );
    });

    assert.equal(left.topology.peers().length, 0);
    assert.equal(right.topology.peers().length, 0);
    assert.equal(left.liveness.size, 0);
    assert.equal(right.liveness.size, 0);
    assert.equal(left.isObjectClientNodeDirectTarget('client-right'), true);
  } finally {
    left.close();
    right.close();
  }

  const backend = new ZLinkNodeRawMeshBackend(
    'm6a-mesh',
    'client-monitor',
    new ZLinkNodeRawBindingPort(),
    applicationJobQueue()
  );
  backend.configureObjectPlacement({
    role: 'client',
    placementWeight: 100,
    activeCapacityLimit: 10_000,
    pendingCapacityLimit: 128,
    statefulCapabilities: [],
    spotTypes: []
  });
  backend.setBind(nativeTestEndpoint(`zlink-m6a-client-monitor-${process.pid}-${Date.now()}`));
  backend.start();
  try {
    backend.replaceDiscoveredNotRequiredPeers([
      {
        nodeRoutingId: 'client-peer',
        lifecycleGeneration: 7n,
        descriptorRevision: 9n,
        endpoint: 'tcp://client-peer'
      }
    ]);
    assert.equal(backend.status().admittedPeerCount, 0);
    assert.deepEqual(
      backend.peers().map((peer) => ({
        rid: String(peer.routingId),
        state: peer.state,
        lifecycleGeneration: peer.lifecycleGeneration
      })),
      [
        {
          rid: 'client-peer',
          state: 6,
          lifecycleGeneration: 7n
        }
      ]
    );
  } finally {
    await backend.close();
  }
});

test('raw runtime admits peers and completes node/channel requests once', async () => {
  const endpointNonce = `${process.pid}-${Date.now()}`;
  let leftDescriptor: ServiceNodeDescriptor = {
    ...descriptor('m6a-left', nativeTestEndpoint(`zlink-m6a-left-${endpointNonce}`)),
    channels: [
      { name: 'alpha', weight: 0 },
      { name: 'beta', weight: 50 }
    ]
  };
  let rightDescriptor = descriptor(
    'm6a-right',
    nativeTestEndpoint(`zlink-m6a-right-${endpointNonce}`)
  );
  const left = rawServiceRuntime({ descriptor: leftDescriptor });
  const right = rawServiceRuntime({ descriptor: rightDescriptor });
  left.start();
  right.start();
  leftDescriptor = left.topology.localDescriptor();
  rightDescriptor = right.topology.localDescriptor();
  try {
    left.connectPeer(rightDescriptor.advertisedEndpoint, rightDescriptor);
    await pollUntil(async () => {
      await left.observeSelectedRoutes();
      await right.observeSelectedRoutes();
      await left.announceExpectedPeers();
      await right.pumpOne();
      await left.pumpOne();
      await left.tickLiveness();
      await right.tickLiveness();
      return (
        left.topology.peer('m6a-right') !== undefined &&
        right.topology.peer('m6a-left') !== undefined &&
        left.isPeerRouteReady('m6a-right') &&
        right.isPeerRouteReady('m6a-left')
      );
    });
    assert.equal(left.isPeerRouteReady('m6a-right', rightDescriptor.lifecycleGeneration), true);
    assert.equal(
      left.isPeerRouteReady('m6a-right', rightDescriptor.lifecycleGeneration + 1n),
      false
    );

    assert.equal(
      await left.sendToChannel('alpha', {
        packetName: 'ChannelNotice',
        contentType: 'application/json',
        payload: Buffer.from('notice')
      }),
      SubmitResult.Ok
    );
    let observedSourceRoutingId: string | undefined;
    let observedByteCount = 0;
    await pollUntil(
      async () =>
        (await right.pumpOne(performance.now(), (sourceRoutingId, byteCount) => {
          observedSourceRoutingId = sourceRoutingId;
          observedByteCount = byteCount;
        })) === 'application'
    );
    assert.equal(observedSourceRoutingId, 'm6a-left');
    assert.ok(observedByteCount > Buffer.byteLength('notice'));
    const sent = right.mailbox.tryClaim('application', 1, 4096)!;
    assert.equal(sent.owner, 'channel:alpha');
    assert.equal(right.mailbox.release(sent), true);

    const pending = left.requestToNode(
      'm6a-right',
      {
        packetName: 'Question',
        contentType: 'application/json',
        payload: Buffer.from('request')
      },
      2_000
    );
    await pollUntil(async () => (await right.pumpOne()) === 'application');
    const request = right.mailbox.tryClaim('application', 1, 4096)!;
    right.reply(request.record!, {
      packetName: 'Answer',
      contentType: 'application/json',
      payload: Buffer.from('reply')
    });
    assert.equal(right.mailbox.release(request), true);
    const result = await awaitWithin(
      pending.promise,
      2_000,
      'Timed out waiting for the raw request reply.'
    );
    assert.equal(result.terminalResult, 0);
    assert.equal(Buffer.from(result.payload!.payload).toString(), 'reply');
  } finally {
    left.close();
    right.close();
  }

  const backend = new ZLinkNodeRawMeshBackend(
    'm6a-mesh',
    'backend-host',
    new ZLinkNodeRawBindingPort(),
    applicationJobQueue()
  );
  backend.setBind(nativeTestEndpoint(`zlink-m6a-backend-${process.pid}-${Date.now()}`));
  backend.addChannelName('alpha');
  backend.start();
  try {
    assert.equal(backend.status().state, 2);
    const initialRevision = backend.status().descriptorRevision;
    await backend.setPlacementWeight(0);
    assert.equal(backend.status().descriptorRevision, initialRevision + 1n);
    await backend.setChannelWeight('alpha', 0);
    assert.equal(backend.status().descriptorRevision, initialRevision + 2n);
    await assert.rejects(backend.setPlacementWeight(-1), /0\.\.10000/);
    await assert.rejects(backend.setChannelWeight('alpha', 10_001), /0\.\.10000/);
    const publisher = backend.createPublisher();
    await publisher.publishAsync('alpha', 'topic', [Buffer.from('event')]);
    publisher.close();
  } finally {
    await backend.close();
  }
});

//  Spec 33-core-hwm-application-job-flow §8 (R6): a terminal reply completion
//  progresses independently of ordinary job-flow saturation. The requester's
//  ApplicationJobQueue is saturated at limit 1 (permit held, the ordinary
//  receive pump parked pre-receive as a capacity waiter), yet the wire reply
//  for an outstanding request still completes — reply completions resolve on
//  the native request path and never pass the application admission gate.
test('terminal reply completion progresses while ordinary job flow is saturated', async () => {
  const endpointNonce = `${process.pid}-${Date.now()}`;
  let leftDescriptor = descriptor(
    'm6a-r6-left',
    nativeTestEndpoint(`zlink-m6a-r6-left-${endpointNonce}`)
  );
  let rightDescriptor = descriptor(
    'm6a-r6-right',
    nativeTestEndpoint(`zlink-m6a-r6-right-${endpointNonce}`)
  );
  const leftJobs = new ApplicationJobQueue(
    resolveApplicationJobQueueConfiguration({ maxQueuedApplicationJobs: 1n }, () => 1n)
  );
  const left = rawServiceRuntime({
    descriptor: leftDescriptor,
    applicationJobQueue: leftJobs
  });
  const right = rawServiceRuntime({ descriptor: rightDescriptor });
  left.start();
  right.start();
  leftDescriptor = left.topology.localDescriptor();
  rightDescriptor = right.topology.localDescriptor();
  try {
    left.connectPeer(rightDescriptor.advertisedEndpoint, rightDescriptor);
    await pollUntil(async () => {
      await left.observeSelectedRoutes();
      await right.observeSelectedRoutes();
      await left.announceExpectedPeers();
      await right.pumpOne();
      await left.pumpOne();
      await left.tickLiveness();
      await right.tickLiveness();
      return (
        left.topology.peer('m6a-r6-right') !== undefined &&
        right.topology.peer('m6a-r6-left') !== undefined &&
        left.isPeerRouteReady('m6a-r6-right') &&
        right.isPeerRouteReady('m6a-r6-left')
      );
    });
    // Queue control traffic before the application record. Both need a permit,
    // so one receive result cannot establish that the application record drained.
    await right.updateLocalDescriptor({ placementWeight: rightDescriptor.placementWeight });

    //  Saturate the requester's ordinary job flow: hold its only permit and
    //  park the receive pump as a capacity waiter.
    const occupied = await leftJobs.acquire(undefined, 'remote');
    const parked = left.pumpOne();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(leftJobs.snapshot().capacityWaiters, 1n);
    assert.equal(leftJobs.snapshot().permitsInUse, 1n);

    //  An ordinary inbound record cannot be received while saturated.
    const source = Buffer.from('xparkedy');
    const pendingOrdinarySend = right.sendToNode('m6a-r6-left', {
      packetName: 'OrdinaryNotice',
      contentType: 'application/json',
      payload: source.subarray(1, -1)
    });
    source.fill(0);

    const submittedAt = performance.now();
    //  The terminal reply completion still progresses.
    const pending = left.requestToNode(
      'm6a-r6-right',
      {
        packetName: 'Question',
        contentType: 'application/json',
        payload: Buffer.from('request')
      },
      2_000
    );
    await pollUntil(async () => (await right.pumpOne()) === 'application');
    const request = right.mailbox.tryClaim('application', 1, 4096)!;
    right.reply(request.record!, {
      packetName: 'Answer',
      contentType: 'application/json',
      payload: Buffer.from('reply')
    });
    assert.equal(right.mailbox.release(request), true);
    const result = await awaitWithin(
      pending.promise,
      2_000,
      'Timed out waiting for the reply terminal under saturation.'
    );
    assert.equal(result.terminalResult, 0);
    assert.equal(Buffer.from(result.payload!.payload).toString(), 'reply');
    assert.ok(
      left.topology.admittedPeer('m6a-r6-right')!.liveness!.deadlineMs >= submittedAt + 15_000
    );
    //  The ordinary job flow stayed saturated the whole time: the reply
    //  terminal did not consume (or wait for) an application permit.
    assert.equal(leftJobs.snapshot().capacityWaiters, 1n);
    assert.equal(leftJobs.snapshot().permitsInUse, 1n);
    assert.equal(left.mailbox.pendingMessages('application'), 0);
    assert.equal(
      left.topology.peer('m6a-r6-right')!.descriptor.descriptorRevision,
      rightDescriptor.descriptorRevision
    );

    //  Releasing the permit drains the parked ordinary record normally.
    occupied.releaseAfterInternalProcessing();
    assert.equal(await pendingOrdinarySend, true);
    await parked;
    await pollUntil(async () => {
      if (left.mailbox.pendingMessages('application') !== 0) return true;
      await left.pumpOne();
      return false;
    });
    assert.equal(
      left.topology.peer('m6a-r6-right')!.descriptor.descriptorRevision,
      right.topology.localDescriptor().descriptorRevision
    );
    const drained = left.mailbox.tryClaim('application', 1, Number.MAX_SAFE_INTEGER)!;
    assert.equal(drained.owner, 'node:m6a-r6-left');
    assert.ok(drained.record, 'Node owner claim carries one original');
    const record = drained.record;
    assert.equal(record.sourceRoutingId, 'm6a-r6-right');
    const { value, payload } = decodeServiceWireFields(record.parts);
    assert.deepEqual(serviceApplicationPayload(value.nodeSend as ServiceWireValue, payload!), {
      packetName: 'OrdinaryNotice',
      contentType: 'application/json',
      payload: Buffer.from('parked')
    });
    record.applicationJob!.releaseBeforeHandler();
    record.applicationJob!.close();
    assert.equal(left.mailbox.release(drained), true);
    assert.equal(leftJobs.snapshot().permitsInUse, 0n);
  } finally {
    left.close();
    right.close();
  }
});

test('normal receive pump carries application and liveness traffic on one route', async () => {
  const endpointNonce = `${process.pid}-${Date.now()}`;
  let leftDescriptor = descriptor(
    'completion-left',
    nativeTestEndpoint(`zlink-m6a-completion-left-${endpointNonce}`)
  );
  let rightDescriptor = descriptor(
    'completion-right',
    nativeTestEndpoint(`zlink-m6a-completion-right-${endpointNonce}`)
  );
  const left = rawServiceRuntime({
    descriptor: leftDescriptor,
    probeIntervalMs: 1,
    peerTimeoutMs: 5_000
  });
  const right = rawServiceRuntime({
    descriptor: rightDescriptor,
    probeIntervalMs: 1,
    peerTimeoutMs: 5_000
  });
  left.start();
  right.start();
  leftDescriptor = left.topology.localDescriptor();
  rightDescriptor = right.topology.localDescriptor();
  try {
    left.connectPeer(rightDescriptor.advertisedEndpoint, rightDescriptor);
    await pollUntil(async () => {
      await left.observeSelectedRoutes();
      await right.observeSelectedRoutes();
      await left.announceExpectedPeers();
      await right.pumpOne();
      await left.pumpOne();
      return (
        left.isPeerRouteReady(rightDescriptor.nodeRoutingId) &&
        right.isPeerRouteReady(leftDescriptor.nodeRoutingId)
      );
    });

    assert.equal(
      await left.sendToNode(rightDescriptor.nodeRoutingId, {
        packetName: 'ApplicationOnNormalRoute',
        contentType: 'application/octet-stream',
        payload: Buffer.from('normal-route')
      }),
      true
    );

    const before = performance.now() + 10;
    const probe = await left.tickLiveness(before);
    assert.equal(probe.probes.length, 1);
    await pollUntil(async () => {
      await right.pumpOne();
      await left.pumpOne();
      return (
        left.topology.admittedPeer(rightDescriptor.nodeRoutingId)?.liveness?.outstandingProbe ===
        undefined
      );
    });
    assert.equal(right.mailbox.pendingMessages('application'), 1);

    right.expectPeerByRoutingId(
      leftDescriptor.advertisedEndpoint,
      leftDescriptor.nodeRoutingId,
      leftDescriptor.securityIdentity,
      leftDescriptor.lifecycleGeneration
    );
    assert.equal(
      await left.sendService(rightDescriptor.nodeRoutingId, [
        encodeRouteMeshAdmission(ServiceWireCommand.update, {
          ...leftDescriptor,
          lifecycleGeneration: leftDescriptor.lifecycleGeneration + 1n,
          descriptorRevision: leftDescriptor.descriptorRevision + 1n,
          state: 'serving'
        })
      ]),
      true
    );
    await pollUntil(async () => (await right.pumpOne()) === 'infrastructure');
    assert.equal(
      right.topology.peer(leftDescriptor.nodeRoutingId)?.descriptor.lifecycleGeneration,
      leftDescriptor.lifecycleGeneration
    );
  } finally {
    left.close();
    right.close();
  }
});

test('one-sided endpoint-only client upgrades the provisional route before Ready', async () => {
  const endpointNonce = `${process.pid}-${Date.now()}`;
  let providerDescriptor = descriptor(
    'm6a-manual-provider',
    nativeTestEndpoint(`zlink-m6a-manual-provider-${endpointNonce}`)
  );
  let clientDescriptor = descriptor(
    'm6a-manual-client',
    nativeTestEndpoint(`zlink-m6a-manual-client-${endpointNonce}`)
  );
  const provider = rawServiceRuntime({ descriptor: providerDescriptor });
  const client = rawServiceRuntime({ descriptor: clientDescriptor });
  provider.start();
  client.start();
  providerDescriptor = provider.topology.localDescriptor();
  clientDescriptor = client.topology.localDescriptor();
  try {
    client.connectPeerEndpoint(providerDescriptor.advertisedEndpoint);
    await pollUntil(async () => {
      await provider.observeSelectedRoutes();
      await client.observeSelectedRoutes();
      await provider.pumpOne();
      await client.pumpOne();
      await provider.tickLiveness();
      await client.tickLiveness();
      await client.observeSelectedRoutes();
      await client.announceExpectedPeers();
      return (
        client.isPeerRouteReady(providerDescriptor.nodeRoutingId) &&
        provider.isPeerRouteReady(clientDescriptor.nodeRoutingId)
      );
    });

    const pending = client.requestToNode(
      providerDescriptor.nodeRoutingId,
      {
        packetName: 'ManualEndpointQuestion',
        contentType: 'application/json',
        payload: Buffer.from('request')
      },
      2_000
    );
    await pollUntil(async () => {
      await provider.observeSelectedRoutes();
      await client.observeSelectedRoutes();
      await provider.pumpOne();
      await client.pumpOne();
      return provider.mailbox.pendingMessages('application') > 0;
    });
    const request = provider.mailbox.tryClaim('application', 1, 4_096)!;
    provider.reply(request.record!, {
      packetName: 'ManualEndpointAnswer',
      contentType: 'application/json',
      payload: Buffer.from('reply')
    });
    assert.equal(provider.mailbox.release(request), true);
    const result = await awaitWithin(
      pending.promise,
      2_000,
      'Timed out waiting for one-sided manual endpoint reply.'
    );
    assert.equal(result.terminalResult, 0);
  } finally {
    client.close();
    provider.close();
  }
});

test('bilateral endpoint-only manual connections learn peer RIDs and converge', async () => {
  await verifyBilateralEndpointRequests();
});

test('bilateral TCP port-zero endpoints connect using their bound addresses', async () => {
  await verifyBilateralEndpointRequests(undefined, () => 'tcp://127.0.0.1:0');
});

test('bilateral endpoint requests keep liveness progressing after re-admission', async () => {
  await verifyBilateralEndpointRequests((left, right) => {
    const rid = left.topology.localDescriptor().nodeRoutingId;
    const peer = right.topology.peer(rid)!;
    // End and re-admit the Framework lifetime on the same selected Core route.
    assert.notEqual(peer.liveness, undefined);
    const connectionId = peer.liveness!.connectionId;
    assert.equal(right.liveness.disconnect(rid, connectionId), true);
    assert.equal(right.topology.disconnect(rid, peer.connectionId), true);
    const now = performance.now();
    assert.equal(
      right.topology.admit(
        peer.descriptor,
        peer.connectionId,
        undefined,
        () => right.liveness.admit(rid, connectionId, now),
        ServiceWireCommand.admit
      ),
      'admitted'
    );
    // 05-transport-liveness.ko.md:228 (§5): the completed handshake stays Ready without ACK.
    assert.equal(right.isPeerRouteReady(rid), true);
  });
});

async function verifyBilateralEndpointRequests(
  afterFirstReply?: (left: RawServiceMeshRuntime, right: RawServiceMeshRuntime) => void,
  endpoint: (name: string) => string = nativeTestEndpoint
): Promise<void> {
  const endpointNonce = `${process.pid}-${Date.now()}`;
  const leftDescriptor = descriptor(
    'm6a-endpoint-left',
    endpoint(`zlink-m6a-endpoint-left-${endpointNonce}`)
  );
  const rightDescriptor = descriptor(
    'm6a-endpoint-right',
    endpoint(`zlink-m6a-endpoint-right-${endpointNonce}`)
  );
  const left = rawServiceRuntime({ descriptor: leftDescriptor });
  const right = rawServiceRuntime({ descriptor: rightDescriptor });
  const progress = async (): Promise<void> => {
    for (const runtime of [right, left]) {
      await runtime.pumpBatch(false, false, true);
      await runtime.observeSelectedRoutes();
      await runtime.announceExpectedPeers();
    }
    for (const runtime of [right, left]) await runtime.observeSelectedRoutes();
    for (const runtime of [right, left]) await runtime.pumpOne();
    for (const runtime of [left, right]) await runtime.tickLiveness();
  };
  right.start();
  try {
    left.start();
    const leftEndpoint = left.topology.localDescriptor().advertisedEndpoint;
    const rightEndpoint = right.topology.localDescriptor().advertisedEndpoint;
    right.connectPeerEndpoint(leftEndpoint);
    left.connectPeerEndpoint(rightEndpoint);
    for (const [source, target, targetRid] of [
      [left, right, rightDescriptor.nodeRoutingId],
      [right, left, leftDescriptor.nodeRoutingId]
    ] as const) {
      await pollUntil(async () => {
        await progress();
        return (
          // Core's connect snapshot includes standby connections. Both outbound
          // intents must finish before Ready describes the converged selection.
          left
            .observePeerRoute(rightDescriptor.nodeRoutingId)
            .connectionAttempts?.some(
              (attempt) =>
                attempt.endpoint === rightEndpoint &&
                attempt.state === ConnectionAttemptState.Connected
            ) === true &&
          right
            .observePeerRoute(leftDescriptor.nodeRoutingId)
            .connectionAttempts?.some(
              (attempt) =>
                attempt.endpoint === leftEndpoint &&
                attempt.state === ConnectionAttemptState.Connected
            ) === true &&
          left.isPeerRouteReady(rightDescriptor.nodeRoutingId) &&
          right.isPeerRouteReady(leftDescriptor.nodeRoutingId)
        );
      });
      assert.equal(
        left.topology.peer(rightDescriptor.nodeRoutingId)?.descriptor.nodeRoutingId,
        rightDescriptor.nodeRoutingId
      );
      assert.equal(
        right.topology.peer(leftDescriptor.nodeRoutingId)?.descriptor.nodeRoutingId,
        leftDescriptor.nodeRoutingId
      );
      // Core selects the one route per RID; each side's admission belongs to
      // the route it observed, not to a direction the Framework preferred.
      assert.equal(
        left.topology.peer(rightDescriptor.nodeRoutingId)?.connectionId,
        observedRouteConnection(left, rightDescriptor.nodeRoutingId)
      );
      assert.equal(
        right.topology.peer(leftDescriptor.nodeRoutingId)?.connectionId,
        observedRouteConnection(right, leftDescriptor.nodeRoutingId)
      );
      const pending = source.requestToNode(
        targetRid,
        {
          packetName: 'BilateralQuestion',
          contentType: 'application/json',
          payload: Buffer.from('request')
        },
        2_000
      );
      await pollUntil(async () => {
        await progress();
        return target.mailbox.pendingMessages('application') > 0;
      });
      const request = target.mailbox.tryClaim('application', 1, 4_096)!;
      target.reply(request.record!, {
        packetName: 'BilateralAnswer',
        contentType: 'application/json',
        payload: Buffer.from('reply')
      });
      assert.equal(target.mailbox.release(request), true);
      const result = await awaitWithin(
        pending.promise,
        2_000,
        `Timed out waiting for '${targetRid}' bilateral reply.`
      );
      assert.equal(result.terminalResult, 0);
      if (source === left) afterFirstReply?.(left, right);
    }

    left.disconnectPeerEndpoint(rightEndpoint);
    assert.equal(left.topology.peer(rightDescriptor.nodeRoutingId), undefined);
  } finally {
    left.close();
    right.close();
  }
}

test('remote channel requests preserve successful and failed terminal results', async () => {
  const nonce = `${process.pid}-${Date.now()}`;
  const source = rawServiceRuntime({
    descriptor: {
      ...descriptor('m6a-channel-source', nativeTestEndpoint(`zlink-m6a-channel-source-${nonce}`)),
      channels: []
    }
  });
  const peer = rawServiceRuntime({
    descriptor: descriptor(
      'm6a-channel-peer',
      nativeTestEndpoint(`zlink-m6a-channel-peer-${nonce}`)
    )
  });
  source.start();
  peer.start();
  try {
    const peerDescriptor = peer.topology.localDescriptor();
    source.connectPeer(peerDescriptor.advertisedEndpoint, peerDescriptor);
    await pollUntil(async () => {
      await source.observeSelectedRoutes();
      await peer.observeSelectedRoutes();
      await source.announceExpectedPeers();
      await peer.pumpOne();
      await source.pumpOne();
      await source.tickLiveness();
      await peer.tickLiveness();
      return (
        source.isPeerRouteReady('m6a-channel-peer') && peer.isPeerRouteReady('m6a-channel-source')
      );
    });
    const success = source.requestToChannel(
      'alpha',
      {
        packetName: 'Question',
        contentType: 'application/json',
        payload: Buffer.from('request')
      },
      2_000
    )!;
    let successClaim!: NonNullable<ReturnType<ServiceMailbox['tryClaim']>>;
    await pollUntil(async () => {
      await peer.pumpOne();
      const claimed = peer.mailbox.tryClaim('application', 1, 4096);
      if (claimed === undefined) return false;
      successClaim = claimed;
      return true;
    });
    peer.reply(successClaim.record!, {
      packetName: 'Answer',
      contentType: 'application/json',
      payload: Buffer.from('reply')
    });
    successClaim.record!.applicationJob?.close();
    assert.equal(peer.mailbox.release(successClaim), true);
    const successResult = await success.promise;
    assert.equal(successResult.terminalResult, 0);
    assert.equal(Buffer.from(successResult.payload!.payload).toString(), 'reply');

    const failure = source.requestToChannel(
      'alpha',
      {
        packetName: 'MissingTarget',
        contentType: 'application/json',
        payload: Buffer.from('request')
      },
      2_000
    )!;
    let failureClaim!: NonNullable<ReturnType<ServiceMailbox['tryClaim']>>;
    await pollUntil(async () => {
      await peer.pumpOne();
      const claimed = peer.mailbox.tryClaim('application', 1, 4096);
      if (claimed === undefined) return false;
      failureClaim = claimed;
      return true;
    });
    peer.reply(
      failureClaim.record!,
      {
        packetName: 'Ignored',
        contentType: 'application/json',
        payload: Buffer.from('must-not-be-returned')
      },
      RequestResult.NotFound,
      code.requestTargetNotFound
    );
    failureClaim.record!.applicationJob?.close();
    assert.equal(peer.mailbox.release(failureClaim), true);
    const failureResult = await failure.promise;
    assert.equal(failureResult.terminalResult, RequestResult.NotFound);
    assert.equal(failureResult.failureCode, code.requestTargetNotFound);
    assert.equal(failureResult.payload, undefined);
  } finally {
    source.close();
    peer.close();
  }
});

test('channel send and request report no advertised member as NotFound', async () => {
  const payload = {
    packetName: 'ChannelNotice',
    contentType: 'application/json',
    payload: Buffer.from('notice')
  };
  const runtime = rawServiceRuntime({
    descriptor: { ...descriptor('m6a-no-target'), state: 'serving', channels: [] }
  });

  try {
    assert.equal(await runtime.sendToChannel('alpha', payload), SubmitResult.NotFound);
    const request = await runtime.requestToChannel('alpha', payload, 2_000).promise;
    assert.equal(request.terminalResult, RequestResult.NotFound);
    assert.equal(request.failureCode, code.requestTargetNotFound);
  } finally {
    runtime.close();
  }
});

test('channel send and request report a known disconnected member as NotConnected', async () => {
  const runtime = rawServiceRuntime({
    descriptor: { ...descriptor('m6a-disconnected-source'), state: 'serving', channels: [] }
  });
  const target = {
    ...descriptor('m6a-disconnected-target'),
    state: 'serving' as const
  };

  try {
    assert.equal(runtime.topology.admit(target, 'disconnected-connection'), 'admitted');
    assert.equal(
      runtime.topology.disconnect(target.nodeRoutingId, 'disconnected-connection'),
      true
    );
    const payload = {
      packetName: 'ChannelNotice',
      contentType: 'application/json',
      payload: Buffer.from('notice')
    };
    assert.equal(await runtime.sendToChannel('alpha', payload), SubmitResult.NotConnected);
    const request = await runtime.requestToChannel('alpha', payload, 2_000).promise;
    assert.equal(request.terminalResult, RequestResult.NotConnected);
    assert.equal(request.failureCode, 0);
  } finally {
    runtime.close();
  }
});

test('channel send projects absent routes and propagates other admission failures', async () => {
  for (const [index, cause] of [
    new ZLinkBackendResultError('submit', SubmitResult.NotFound, undefined, {
      phase: 'completion'
    }),
    new ZLinkBackendResultError('submit', SubmitResult.Terminated, undefined, {
      phase: 'completion'
    }),
    new Error('injected unexpected transport failure')
  ].entries()) {
    const runtime = rawServiceRuntime({
      descriptor: { ...descriptor('m6a-transport-source'), state: 'serving', channels: [] }
    });
    try {
      runtime.topology.admit(
        { ...descriptor('m6a-transport-target'), state: 'serving' as const },
        'transport-target-connection',
        undefined,
        undefined,
        ServiceWireCommand.admit
      );
      (
        runtime as unknown as { router: Pick<ZLinkRawRouterPort, 'allocateRecord' | 'submitSend'> }
      ).router = {
        allocateRecord: (byteLength: number) =>
          ZLinkBufferMessage.fromOwned(Buffer.allocUnsafe(byteLength)),
        submitSend() {
          return { result: SubmitResult.Backpressured, admitted: Promise.reject(cause) };
        }
      };
      const pending = runtime.sendToChannel('alpha', {
        packetName: 'ChannelNotice',
        contentType: 'application/json',
        payload: Buffer.from('notice')
      });
      assert.ok(pending instanceof Promise);
      if (index === 0) assert.equal(await pending, SubmitResult.NotConnected);
      else await assert.rejects(pending, (error) => error === cause);
    } finally {
      runtime.close();
    }
  }
});

test('completion send admission applies only to operations with a reply route', () => {
  assert.equal(operationRequiresReply(OperationKind.NodeRequest), true);
  assert.equal(operationRequiresReply(OperationKind.ChannelRequest), true);
  assert.equal(operationRequiresReply(OperationKind.SpotRequest), true);
  assert.equal(operationRequiresReply(OperationKind.ActorRequest), true);
  assert.equal(operationRequiresReply(OperationKind.InstanceSpotRequest), true);
  assert.equal(operationRequiresReply(OperationKind.ActorLookup), false);
  assert.equal(operationRequiresReply(OperationKind.ActorJoin), false);
  assert.equal(operationRequiresReply(OperationKind.UserSpotCreate), false);
});

function observedRouteConnection(runtime: RawServiceMeshRuntime, nodeRoutingId: string): string {
  const generation = runtime[inspectRuntime](nodeRoutingId).selectedRouteGeneration;
  assert.notEqual(generation, undefined);
  return `route:${generation!.toString()}`;
}

async function pollUntil(condition: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = performance.now() + 2_000;
  while (performance.now() < deadline) {
    if (await condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error('Timed out waiting for deterministic runtime progress.');
}

async function awaitWithin<T>(promise: Promise<T>, timeoutMs: number, message: string): Promise<T> {
  let timeout: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timeout = setTimeout(() => reject(new Error(message)), timeoutMs);
      })
    ]);
  } finally {
    if (timeout !== undefined) clearTimeout(timeout);
  }
}

test('a channel request validates NotFound wire pairs after handling local no-member', () => {
  const empty = meshRequestFailure('game', 102, 0);
  assert.equal(empty.kind, ZLinkFrameworkErrorKind.NotFound);

  const namedMissing = meshRequestFailure('game', 102, code.requestTargetNotFound);
  assert.equal(namedMissing.kind, ZLinkFrameworkErrorKind.NotFound);

  const invalid = meshRequestFailure('game', 102, code.workerQueueFull);
  assert.equal(invalid.kind, ZLinkFrameworkErrorKind.ProtocolError);
});

for (const { missing, notificationFails } of [
  { missing: false, notificationFails: false },
  { missing: true, notificationFails: false },
  { missing: false, notificationFails: true }
]) {
  test(`liveness cleanup finishes every expired peer before reporting disconnect failure (${missing}, ${notificationFails})`, () => {
    const failure = new Error('original disconnect failure');
    const notificationFailure = new Error('notification failure');
    const disconnected: string[] = [];
    const notified: string[] = [];
    const runtime = rawServiceRuntime({
      descriptor: descriptor('local'),
      onPeerDisconnected: (rid) => {
        assert.equal(runtime.topology.peer(rid), undefined);
        notified.push(rid);
        if (notificationFails && notified.length === 1) throw notificationFailure;
      }
    });
    const internal = runtime as unknown as { router: Pick<ZLinkRawRouterPort, 'disconnectRid'> };
    internal.router = {
      disconnectRid(rid) {
        disconnected.push(rid);
        disconnectSocketPeer(
          {
            disconnectRid() {
              if (disconnected.length === 1)
                throw missing ? new ConnectError(ConnectResult.NotFound) : failure;
            }
          },
          rid
        );
      }
    };
    for (const rid of ['expired-a', 'expired-b', 'expired-c']) {
      assert.equal(
        runtime.topology.admit(
          descriptor(rid),
          'route:' + rid,
          undefined,
          () => runtime.liveness.admit(rid, 'route:' + rid, 0),
          ServiceWireCommand.admit
        ),
        'admitted'
      );
    }
    const reported: unknown[] = [];
    try {
      runtime.tickLiveness(15_000);
    } catch (error) {
      reported.push(error);
    }
    assert.deepEqual(disconnected.sort(), ['expired-a', 'expired-b', 'expired-c']);
    assert.deepEqual(notified.sort(), ['expired-a', 'expired-b', 'expired-c']);
    assert.equal(runtime.topology.peers().length, 0);
    assert.equal(runtime.liveness.size, 0);
    if (notificationFails) {
      assert.equal(reported.length, 1);
      assert.ok(reported[0] instanceof AggregateError);
      assert.deepEqual(reported[0].errors, [failure, notificationFailure]);
    } else assert.deepEqual(reported, missing ? [] : [failure]);
    runtime.tickLiveness(16_000);
    assert.equal(disconnected.length, 3);
    assert.equal(notified.length, 3);
  });
}
