import { ServiceWireFrameworkErrorCode as code } from '../../packages/framework/src/runtime/foundation/service-wire-constants';
import { readRelocationStream, readSavedWork, encodeSavedWork } from './relocation-stream-fixture';
import { goldenPath } from '../../scripts/wire-paths';
import { encodeServiceUserSpotAuthorityPayload } from '../../packages/framework/src/runtime/foundation/service-authority-payload-codec';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { zlink } from '../../packages/framework/src/runtime/protocol/generated/service-wire-v1';
import { ServiceWireValidationError } from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
import { ZLinkSpotKind } from '../../packages/framework/src/contracts';
import { ServiceMaintenanceRuntime } from '../../packages/framework/src/runtime/foundation/service-maintenance-runtime';
import { ServiceMailbox } from '../../packages/framework/src/runtime/foundation/service-mailbox';
import { ZLinkInMemoryAuthorityStore } from '../../packages/framework/src/runtime/locations/in-memory-authority-store';
import type {
  ZLinkAuthorityKey,
  ZLinkAuthoritySnapshot,
  ZLinkLocationOwnerToken,
  ZLinkObjectCreationTarget
} from '../../packages/framework/src/runtime/locations/internal-location-contracts';
import {
  encodeServiceRelocationEnvelope,
  type ServiceRelocationEnvelope,
  type ServiceRelocationQueuedMessage,
  type ServiceRelocationTimer
} from '../../packages/framework/src/runtime/foundation/service-relocation-runtime';
import {
  ServiceCapturedObjectRelocation,
  ServiceRelocationObjectCaptureOwner,
  ServiceRelocationObjectRestoreOwner,
  type ServiceRelocationCaptureUnit
} from '../../packages/framework/src/runtime/foundation/service-relocation-object-owner';
import { ZLinkManagedTimer } from '../../packages/framework/src/runtime/spots/spot-timer';
import { ZLinkStatefulAuthorityRouteRuntime } from '../../packages/framework/src/runtime/host/stateful-authority-route-runtime';
import { encodeAuthorityKey } from '../../packages/framework/src/runtime/locations/authority-key-codec';
import { encodeActorAuthorityIdentity } from '../../packages/framework/src/runtime/actors';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotRelocationCoordinationMode,
  ZLinkSpotRelocationReadyOutcome,
  ZLinkTimerOverrunPolicy,
  ZLinkUserSpotExecutionMode
} from '../../packages/framework/src/contracts';
import { ZLinkSpotActivation } from '../../packages/framework/src/runtime/spots/spot-activation-state';
import { ZLinkSpotSerialTurnExecutor } from '../../packages/framework/src/runtime/spots/spot-serial-turn-executor';
import {
  decodeMaintenanceReplyRelay,
  projectMaintenanceReplyRelayAck,
  decodeMaintenanceRelocationControl,
  projectSessionRelocationSeal,
  encodeMaintenanceRelocationData,
  encodeMaintenanceReplyRelay,
  encodeMaintenanceReplyRelayAck,
  encodeSessionRelocationSeal
} from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  decodeRoutingId,
  encodeRoutingIdStorageHex
} from '../../packages/framework/src/runtime/routing-id';

import { decodeServiceWireFields } from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';
const readSessionSeal = (bytes: Uint8Array) =>
  projectSessionRelocationSeal(decodeServiceWireFields([bytes]).value);
const readMaintenanceAck = (bytes: Uint8Array) =>
  projectMaintenanceReplyRelayAck(decodeServiceWireFields([bytes]).value);

test('stateful service wire separates opaque routing IDs from canonical UTF-8 text', () => {
  const fixture = JSON.parse(
    readFileSync(goldenPath('session-relocation-barrier-v2.json'), 'utf8')
  ) as { readonly canonical: readonly { readonly name: string; readonly framesHex: string[] }[] };
  const sealBytes = Buffer.from(
    fixture.canonical.find((entry) => entry.name === 'sessionRelocationSeal')!.framesHex[0]!,
    'hex'
  );
  const seal = readSessionSeal(sealBytes);
  const opaqueNodeRid = decodeRoutingId('opaque-node', 'ff00fe');
  const roundTrip = readSessionSeal(
    encodeSessionRelocationSeal({
      ...seal,
      coordinator: {
        ...seal.coordinator,
        nodeRid: opaqueNodeRid as never
      }
    })
  );
  assert.equal(encodeRoutingIdStorageHex(roundTrip.coordinator.nodeRid as never), 'ff00fe');

  const ownerId = 'canonical-utf8-owner';
  const malformed = Buffer.from(
    encodeSessionRelocationSeal({
      ...seal,
      coordinator: { ...seal.coordinator, ownerId }
    })
  );
  const ownerOffset = malformed.indexOf(Buffer.from(ownerId, 'utf8'));
  assert.ok(ownerOffset > 0);
  malformed[ownerOffset] = 0xff;
  assert.throws(() => readSessionSeal(malformed), Error);
});

test('ApplicationSignaled relocation consumes one deferred boundary and reports exact completion', async () => {
  const completions: ZLinkSpotRelocationReadyOutcome[] = [];
  const serial = new ZLinkSpotSerialTurnExecutor(true);
  const activation = new ZLinkSpotActivation({
    meshName: 'mesh-a',
    spotId: 'spot-a',
    domain: {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.SpotWide,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
    },
    spotType: class {} as never,
    spot: {
      async onRelocationReadyCompleted(completion: { outcome: ZLinkSpotRelocationReadyOutcome }) {
        completions.push(completion.outcome);
      }
    } as never,
    serial,
    timers: {} as never,
    actorHandlers: {} as never,
    handlers: {} as never
  });

  const boundary = activation.waitForRelocationBoundary();
  await serial.execute(() => activation.relocationReadyCall().defer());
  assert.equal(await boundary, true);
  assert.deepEqual(completions, []);
  await activation.completeConsumedRelocationBoundary(ZLinkSpotRelocationReadyOutcome.Continued);
  assert.deepEqual(completions, [ZLinkSpotRelocationReadyOutcome.Continued]);
  await activation.notifyRelocatedBoundary();
  assert.deepEqual(completions, [
    ZLinkSpotRelocationReadyOutcome.Continued,
    ZLinkSpotRelocationReadyOutcome.Relocated
  ]);
  assert.throws(
    () => activation.relocationReadyCall().defer(),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InvalidOperation
  );

  const duplicateBoundary = activation.waitForRelocationBoundary();
  await serial.execute(() => {
    const call = activation.relocationReadyCall();
    call.defer();
    assert.throws(
      () => activation.ensureContextOperationAllowed(),
      (error: unknown) =>
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.InvalidOperation
    );
    assert.throws(
      () => call.defer(),
      (error: unknown) =>
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.InvalidOperation
    );
  });
  assert.equal(await duplicateBoundary, true);
  await activation.completeConsumedRelocationBoundary(ZLinkSpotRelocationReadyOutcome.Continued);

  const anyTurn = new ZLinkSpotActivation({
    meshName: 'mesh-a',
    spotId: 'spot-b',
    domain: {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.SpotWide,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.FrameworkManaged
    },
    spotType: class {} as never,
    spot: {} as never,
    serial: new ZLinkSpotSerialTurnExecutor(true),
    timers: {} as never,
    actorHandlers: {} as never,
    handlers: {} as never
  });
  assert.throws(
    () => anyTurn.relocationReadyCall().defer(),
    (error: unknown) =>
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.InvalidOperation &&
      /requires a SpotWide User Spot with ApplicationSignaled/.test(error.message)
  );
});

test('ApplicationSignaled defer without active relocation completes before the next application turn', async () => {
  const events: string[] = [];
  const serial = new ZLinkSpotSerialTurnExecutor(true);
  const activation = new ZLinkSpotActivation({
    meshName: 'mesh-a',
    spotId: 'spot-ready-without-relocation',
    domain: {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.SpotWide,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
    },
    spotType: class {} as never,
    spot: {
      async onRelocationReadyCompleted(completion: { outcome: ZLinkSpotRelocationReadyOutcome }) {
        events.push(`completion:${completion.outcome}`);
      }
    } as never,
    serial,
    timers: {} as never,
    actorHandlers: {} as never,
    handlers: {} as never
  });

  let nextTurn!: Promise<void>;
  await serial.execute(() => {
    events.push('handler');
    const call = activation.relocationReadyCall();
    call.defer();
    assert.throws(
      () => call.defer(),
      (error: unknown) =>
        error instanceof ZLinkFrameworkException &&
        error.kind === ZLinkFrameworkErrorKind.InvalidOperation
    );
    nextTurn = serial.post(() => {
      events.push('next-application-turn');
    });
  });
  await nextTurn;

  assert.deepEqual(events, [
    'handler',
    `completion:${ZLinkSpotRelocationReadyOutcome.Continued}`,
    'next-application-turn'
  ]);
});

const frozenSourceBase = {
  sourceNodeRid: Buffer.from('node-s'),
  sourceNodeGeneration: 8n,
  sourceOwnerId: 'owner-s',
  sourceOwnerLeaseGeneration: 9n
};
const frozenSources = [
  { case_1: frozenSourceBase },
  { case_2: { ...frozenSourceBase, sourceSpotId: 'spot-s' } },
  { case_3: { ...frozenSourceBase, sourceActorId: 'actor-s', sourceActorObjectGeneration: 3n } },
  {
    case_4: {
      ...frozenSourceBase,
      sourceActorId: 'actor-s',
      sourceActorObjectGeneration: 3n,
      sourceSessionRid: Buffer.from('session-s'),
      sourceBindingGeneration: 10n,
      sourceSessionSequence: 11n
    }
  }
];
const frozenPayloadDescriptor = { contentType: 'application/json', packetName: 'Packet' };
const frozenRoute = {
  targetNodeRid: Buffer.from('node-t'),
  targetNodeGeneration: 5n,
  expectedAuthorityOwnerGeneration: 6n,
  expectedOwnerLeaseGeneration: 7n
};
const frozenActorRoute = { ...frozenRoute, actorId: 'actor', actorObjectGeneration: 3n };
const frozenSpotRoute = { ...frozenRoute, spotId: 'spot', spotObjectGeneration: 4n };

function frozenRecord(
  recordKind: number,
  sourceKind: number,
  operationKind: number | undefined,
  operationLow: bigint,
  replyRoute: zlink.framework.service.v1.IFrozenReplyRoute | undefined,
  body: Record<string, unknown>,
  metadata = false
): Buffer {
  return encodeSavedWork(
    {
      source: frozenSources[sourceKind - 1],
      operationKind,
      operationId:
        operationKind === undefined && recordKind !== 5 && recordKind !== 9
          ? undefined
          : { high: 0n, low: operationLow },
      replyRoute,
      body: { [`case_${recordKind}`]: body },
      metadata: metadata ? { items: [{ key: 'trace', value: 'abc' }] } : undefined
    },
    body.payloadDescriptor === undefined ? Buffer.alloc(0) : Buffer.of(1, 2)
  );
}

test('canonical frozen-record closed union validates all 14 bodies and bound-session request identity', () => {
  const payload = { payloadDescriptor: frozenPayloadDescriptor };
  const channel = { ...payload, channelName: 'channel' };
  const spot = { ...payload, targetSpot: frozenSpotRoute };
  const actor = { ...payload, targetActor: frozenActorRoute };
  const {
    MESH_OPERATION_KIND_NODE_REQUEST,
    MESH_OPERATION_KIND_CHANNEL_REQUEST,
    MESH_OPERATION_KIND_SPOT_REQUEST,
    MESH_OPERATION_KIND_ACTOR_REQUEST,
    MESH_OPERATION_KIND_ACTOR_JOIN,
    MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST
  } = zlink.framework.service.v1.MeshOperationKind;
  const writerVectors = [
    frozenRecord(1, 1, undefined, 0n, undefined, payload, true),
    frozenRecord(
      2,
      4,
      MESH_OPERATION_KIND_NODE_REQUEST,
      1n,
      { case_1: { replyRouteId: 12 } },
      payload,
      true
    ),
    frozenRecord(3, 2, undefined, 0n, undefined, channel, true),
    frozenRecord(
      4,
      3,
      MESH_OPERATION_KIND_CHANNEL_REQUEST,
      2n,
      { case_2: { replyRouteId: 13 } },
      channel,
      true
    ),
    frozenRecord(5, 1, undefined, 3n, undefined, spot, true),
    frozenRecord(
      6,
      4,
      MESH_OPERATION_KIND_SPOT_REQUEST,
      4n,
      { case_3: { replyRouteId: 14 } },
      spot,
      true
    ),
    frozenRecord(7, 2, undefined, 0n, undefined, { ...channel, topic: 'topic' }, true),
    frozenRecord(8, 1, MESH_OPERATION_KIND_ACTOR_JOIN, 5n, undefined, {
      control: {
        case_1: {
          current: {
            actorId: 'actor',
            actorObjectGeneration: 3n,
            membershipSpotId: 'spot',
            membershipSpotObjectGeneration: 4n
          }
        }
      }
    }),
    frozenRecord(9, 3, undefined, 6n, undefined, actor, true),
    frozenRecord(
      10,
      4,
      MESH_OPERATION_KIND_ACTOR_REQUEST,
      7n,
      { case_4: { replyRouteId: 15 } },
      actor,
      true
    ),
    frozenRecord(
      11,
      1,
      MESH_OPERATION_KIND_ACTOR_REQUEST,
      8n,
      { case_4: { replyRouteId: 16 } },
      { ...payload, terminalResult: 1 }
    ),
    frozenRecord(12, 1, undefined, 0n, undefined, {
      destination: { case_1: { targetNodeRid: Buffer.from('node-t') } }
    }),
    frozenRecord(13, 1, undefined, 0n, undefined, {
      control: {
        phase: 5,
        role: 2,
        relocation: { high: 4n, low: 5n },
        object: {
          case_2: {
            spotId: 'spot-1',
            spotObjectGeneration: 9n,
            expectedAuthorityOwnerGeneration: 10n
          }
        },
        terminalResult: 1
      }
    }),
    frozenRecord(
      14,
      2,
      MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST,
      9n,
      { case_5: { replyRouteId: 17 } },
      {
        ...payload,
        sourceNodeGeneration: 8n,
        operationKind: 3,
        route: {
          case_2: {
            targetNodeRid: Buffer.from('node-t'),
            targetNodeGeneration: 5n,
            targetSpotId: 'spot-1',
            targetMeshName: 'mesh',
            stableType: 'instance-type',
            targetDescriptorVersion: 'descriptor-v1',
            deadlineUnixMs: 1000n
          }
        }
      },
      true
    )
  ];
  const { frozenCases } = JSON.parse(
    readFileSync('test/fixtures/frozen-record-protoc-v2.json', 'utf8')
  ) as { frozenCases: string[] };
  const records = frozenCases.map((hex) => Buffer.from(hex, 'hex'));
  assert.deepEqual(writerVectors, records);
  for (const [index, record] of records.entries()) {
    const decoded = readSavedWork(record);
    assert.equal((decoded.wire.body as { selectedCase: string }).selectedCase, `case_${index + 1}`);
    assert.deepEqual(encodeSavedWork(decoded.wire, decoded.rawPayload!), record);
    assert.throws(() => readSavedWork(record.subarray(0, -1)), {
      name: 'ServiceWireValidationError'
    });
  }
  const boundRequest = readSavedWork(records[1]!);
  const source = boundRequest.wire.source as {
    selectedCase: string;
    case_4: Record<string, unknown>;
  };
  assert.equal(source.selectedCase, 'case_4');
  assert.equal(source.case_4.sourceActorId, 'actor-s');
  assert.equal(source.case_4.sourceActorObjectGeneration, 3n);
  assert.equal(Buffer.from(source.case_4.sourceSessionRid as Uint8Array).toString(), 'session-s');
  assert.equal(source.case_4.sourceBindingGeneration, 10n);
  assert.equal(source.case_4.sourceSessionSequence, 11n);
  assert.equal(boundRequest.replyRouteId, 12n);
  assert.throws(
    () =>
      readSavedWork(
        encodeSavedWork({ ...boundRequest.wire, operationKind: 3 }, boundRequest.rawPayload!)
      ),
    { name: 'ServiceWireValidationError' }
  );
  assert.throws(
    () =>
      readSavedWork(
        frozenRecord(
          2,
          4,
          MESH_OPERATION_KIND_NODE_REQUEST,
          0n,
          { case_1: { replyRouteId: 12 } },
          payload,
          true
        )
      ),
    { name: 'ServiceWireValidationError' }
  );
  const { frame: frames, recordBytes } = encodeMaintenanceRelocationData({
    kind: 'data',
    relocation: { high: 4n, low: 5n },
    targetAttemptGeneration: 6n,
    coordinator: {
      ownerId: 'coordinator',
      leaseGeneration: 7n,
      nodeRid: 'node-a',
      nodeGeneration: 11n,
      expectedAuthorityStoreVersion: 'store-3'
    },
    senderRole: 'source',
    object: {
      kind: 'userSpot',
      spotId: 'spot-1',
      objectGeneration: 9n,
      expectedAuthorityOwnerGeneration: 10n
    },
    frozenRecord: boundRequest
  });
  const decoded = decodeMaintenanceRelocationControl(frames);
  if (decoded.kind !== 'data') return assert.fail('Expected RelocationData.');
  assert.deepEqual(recordBytes, boundRequest.recordBytes);
  assert.deepEqual(decoded.frozenRecord.recordBytes, boundRequest.recordBytes);
  assert.deepEqual(decoded.frozenRecord.wire, boundRequest.wire);
  assert.equal(decoded.frozenRecord.applicationPayload?.bytes, frames[1]);
});

test('canonical command 33 and 46 match the shared reply-relay byte fixture', () => {
  const fixture = JSON.parse(readFileSync(goldenPath('reply-relay-v2.json'), 'utf8')) as {
    readonly canonical: readonly { readonly name: string; readonly framesHex: readonly string[] }[];
  };
  const command33 = Buffer.from(
    fixture.canonical.find((value) => value.name === 'maintenanceReplyRelay')!.framesHex[0]!,
    'hex'
  );
  const command46 = Buffer.from(
    fixture.canonical.find((value) => value.name === 'replyRelayAlreadyTerminalAck')!.framesHex[0]!,
    'hex'
  );
  const coordinator = {
    ownerId: 'coordinator',
    leaseGeneration: 7n,
    nodeRid: 'node-a',
    nodeGeneration: 11n,
    expectedAuthorityStoreVersion: 'store-3'
  };
  const relay = {
    relocation: { high: 4n, low: 5n },
    targetAttemptGeneration: 6n,
    coordinator,
    operation: { high: 1n, low: 2n },
    replyRouteId: 3n,
    participantId: 8n,
    sequence: 9n,
    terminalResult: 101,
    failureCode: 0
  };
  assert.deepEqual(encodeMaintenanceReplyRelay(relay), [command33]);
  assert.deepEqual(decodeMaintenanceReplyRelay([command33]), relay);
  assert.throws(
    () =>
      encodeMaintenanceReplyRelay({
        ...relay,
        terminalResult: 105,
        failureCode: code.actorRouteNotFound
      }),
    /terminal-failure-integrity/
  );
  assert.throws(
    () =>
      encodeMaintenanceReplyRelay({
        ...relay,
        payload: {
          packetName: 'Reply',
          contentType: 'application/json',
          bytes: Buffer.from('{}')
        }
      }),
    /terminal-failure-integrity/
  );

  const successfulPayloadRelay = {
    ...relay,
    terminalResult: 0,
    payload: {
      packetName: 'Reply',
      contentType: 'application/json',
      bytes: Buffer.from('{}')
    }
  };
  const payloadFrames = encodeMaintenanceReplyRelay(successfulPayloadRelay);
  assert.equal(payloadFrames.length, 2);
  assert.deepEqual(decodeMaintenanceReplyRelay(payloadFrames), successfulPayloadRelay);

  const ack = {
    relocation: { high: 4n, low: 5n },
    coordinator,
    operation: { high: 1n, low: 2n },
    replyRouteId: 3n,
    requestSource: {
      ownerId: 'source',
      leaseGeneration: 13n,
      nodeRid: 'node-s',
      nodeGeneration: 17n
    },
    status: 'alreadyTerminal' as const
  };
  assert.deepEqual(encodeMaintenanceReplyRelayAck(ack), command46);
  assert.deepEqual(readMaintenanceAck(command46), ack);
  assert.throws(
    () =>
      encodeMaintenanceReplyRelayAck({
        ...ack,
        replyRouteId: 0n
      }),
    /nonzero-u64/
  );
  assert.throws(() => decodeMaintenanceReplyRelay([command33.subarray(0, -1)]));
  assert.throws(() => readMaintenanceAck(Buffer.concat([command46, Buffer.of(0)])));
});

test('active reply relay decoder rejects the v2 malformed vectors', () => {
  const fixture = JSON.parse(readFileSync(goldenPath('reply-relay-v2.json'), 'utf8')) as {
    reject: { framesHex: string[]; rule: string }[];
  };
  for (const entry of fixture.reject) {
    assert.throws(
      () => decodeMaintenanceReplyRelay(entry.framesHex.map((hex) => Buffer.from(hex, 'hex'))),
      (error: unknown) =>
        error instanceof ServiceWireValidationError &&
        error.rule === entry.rule &&
        error.field === 'replyRelay.failureCode'
    );
  }
});

test('startup authority scan submits published Actor roots before admission', async () => {
  const authority = new ZLinkInMemoryAuthorityStore({
    isOwnerLive: () => true,
    isTargetLive: () => true
  });
  const actor = await createActorAuthority(authority, 'actor-restart');
  const recovered: ZLinkAuthoritySnapshot[] = [];
  const runtime = new ZLinkStatefulAuthorityRouteRuntime({
    store: authority,
    meshNodes: new Map(),
    pageSize: 32,
    reportError: (error) => {
      throw error;
    },
    recoverActor: async (snapshot) => {
      recovered.push(snapshot);
    }
  });

  await runtime.start();

  assert.equal(recovered.length, 1);
  assert.equal(recovered[0]?.storeVersion.value, actor.storeVersion.value);
  assert.equal(recovered[0]?.allocation.objectKind, 'actor');
});

test('Retire preflight precedes publication and starts every ready unit without relocation permits', async () => {
  const events: string[] = [];
  const states: string[] = [];
  let active = 0;
  let peak = 0;
  const runtime = new ServiceMaintenanceRuntime({
    preflight: async () => {
      events.push('preflight');
      return true;
    },
    publishState: (state) => events.push(state),
    forceStop: () => {
      events.push('force');
    }
  });
  runtime.observe((snapshot) => states.push(snapshot.state));
  for (let index = 0; index < 4; index++) {
    runtime.enqueue({
      id: `unit-${index}`,
      ready: () => true,
      relocate: async () => {
        active++;
        peak = Math.max(peak, active);
        await new Promise((resolve) => setImmediate(resolve));
        active--;
      }
    });
  }
  const terminal = await runtime.start('retire', 2_000);
  assert.equal(terminal.state, 'completed');
  assert.equal(peak, 4);
  assert.deepEqual(events.slice(0, 3), ['preflight', 'retiring', 'draining']);
  assert.deepEqual(states.slice(0, 4), ['serving', 'serving', 'serving', 'serving']);
  assert.ok(states.includes('preparing'));
  assert.ok(states.includes('retiring'));
  assert.ok(states.includes('draining'));
  assert.equal(states.at(-1), 'completed');
});

test('Two successfully completed units leave the relocation batch completed', async () => {
  let resolveFirst!: () => void;
  let resolveLast!: () => void;
  const first = new Promise<void>((resolve) => {
    resolveFirst = resolve;
  });
  const last = new Promise<void>((resolve) => {
    resolveLast = resolve;
  });
  const runtime = new ServiceMaintenanceRuntime({
    preflight: async () => true,
    publishState: () => undefined,
    forceStop: () => undefined
  });
  for (const [index, promise] of [first, last].entries()) {
    runtime.enqueue({
      id: `completed-${index}`,
      ready: () => true,
      relocate: () => promise
    });
  }

  let bothStarted = false;
  const unobserve = runtime.observe(({ activeOutbound }) => {
    if (activeOutbound === 2) {
      bothStarted = true;
      setImmediate(resolveFirst);
    } else if (activeOutbound === 1 && bothStarted) {
      let release = Promise.resolve();
      for (let step = 0; step < 3; step++) release = release.then(() => {});
      void release.then(resolveLast);
    }
  });
  try {
    const terminal = await runtime.start('retire', 1_000);
    assert.equal(terminal.queued, 0);
    assert.equal(terminal.activeOutbound, 0);
    assert.equal(terminal.state, 'completed', terminal.terminalError?.toString());
  } finally {
    unobserve();
  }
});

test('external maintenance abort cancels an admitted relocation unit', async () => {
  const abort = new AbortController();
  let started!: () => void;
  let observedAbort = false;
  let forced = 0;
  const startedPromise = new Promise<void>((resolve) => {
    started = resolve;
  });
  const runtime = new ServiceMaintenanceRuntime({
    preflight: async () => true,
    publishState: () => undefined,
    forceStop: () => {
      forced++;
    }
  });
  runtime.enqueue({
    id: 'active',
    ready: () => true,
    relocate: (signal) =>
      new Promise<void>((_resolve, reject) => {
        started();
        signal.addEventListener(
          'abort',
          () => {
            observedAbort = true;
            reject(signal.reason);
          },
          { once: true }
        );
      })
  });

  const operation = runtime.start('retire', 2_000, undefined, abort.signal);
  await startedPromise;
  abort.abort(new Error('Relocation deadline exceeded.'));
  const terminal = await operation;
  assert.equal(terminal.state, 'forceStopped');
  assert.equal(observedAbort, true);
  assert.equal(forced, 1);
});

test('first maintenance intent wins and blocked preflight keeps admission uncommitted', async () => {
  const runtime = new ServiceMaintenanceRuntime({
    preflight: async () => false,
    publishState: () => assert.fail('blocked preflight must not publish host state'),
    forceStop: () => assert.fail('preflight failure must not force stop')
  });
  const first = runtime.start('retire', 100);
  const second = runtime.start('shutdown', 100);
  assert.equal(first, second);
  const terminal = await first;
  assert.equal(terminal.kind, 'retire');
  assert.equal(terminal.state, 'blocked');
});

test('deadline after publication forces bounded terminal shutdown and observers see it', async () => {
  const states: string[] = [];
  let forced = 0;
  const runtime = new ServiceMaintenanceRuntime({
    preflight: async () => true,
    publishState: () => {},
    forceStop: () => {
      forced++;
    }
  });
  runtime.observe((snapshot) => states.push(snapshot.state));
  runtime.enqueue({
    id: 'slow',
    ready: () => true,
    relocate: (signal) =>
      new Promise((_, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      })
  });
  const terminal = await runtime.start('retire', 5);
  assert.equal(terminal.state, 'forceStopped');
  assert.equal(forced, 1);
  assert.equal(states.includes('forceStopped'), true);
});

test('relocation envelope preserves queued work and logical timers deterministically', () => {
  const envelope = relocationEnvelope();
  const encoded = encodeServiceRelocationEnvelope(envelope, 7n);
  const decoded = readRelocationStream(encoded, envelope.aggregateGeneration);
  assert.deepEqual(
    decoded.participants.map(({ participantId }) => participantId),
    [1n, 2n]
  );
  assert.deepEqual(decoded.participants[0]?.rootSpotId, 'room');
  const actor = decoded.participants[0]!;
  const spot = decoded.participants[1]!;
  assert.deepEqual(
    actor.queuedMessages.map(({ sequence }) => sequence),
    [1n]
  );
  assert.deepEqual(
    spot.timers.map(({ timerId }) => timerId),
    ['heartbeat', 'idle']
  );
  assert.deepEqual(
    decoded.participants.map((participant) =>
      Buffer.from(participant.applicationState).toString('utf8')
    ),
    ['actor-state', 'spot-state']
  );

  const standalone = envelope.participants.find((value) => value.objectKind === 'actor')!;
  const standaloneEncoded = encodeServiceRelocationEnvelope(
    {
      aggregateId: '22222222-2222-4222-8222-222222222222',
      aggregateGeneration: 1n,
      participants: [standalone],
      memberships: []
    },
    7n
  );
  assert.notEqual(
    standaloneEncoded[0],
    0x7b,
    'standalone Actor must not use the legacy JSON envelope'
  );
  const standaloneDecoded = readRelocationStream(standaloneEncoded, 1n);
  assert.deepEqual(standaloneDecoded.participants[0]?.participantId, 1n);
  assert.deepEqual(standaloneDecoded.participants[0]?.rootObjectKind, 'actor');
  assert.deepEqual(standaloneDecoded.participants[0]?.rootSpotId, 'a');
  assert.deepEqual(standaloneDecoded.participants[0]?.queuedMessages, standalone.queuedMessages);

  const zeroVersionDecoded = readRelocationStream(
    encodeServiceRelocationEnvelope(
      {
        aggregateId: '33333333-3333-4333-8333-333333333333',
        aggregateGeneration: 0n,
        participants: [standalone],
        memberships: []
      },
      0n
    ),
    9n
  );
  assert.equal(
    zeroVersionDecoded.aggregateGeneration,
    9n,
    'local restore attempt generation must not be derived from applicationVersion'
  );
  assert.equal(zeroVersionDecoded.applicationVersion, 0n);
});

test('relocation envelope rejects malformed root and trailing stream bytes', () => {
  const encoded = encodeServiceRelocationEnvelope(relocationEnvelope(), 1n);
  const malformedRoot = Buffer.from(encoded);
  // The root message must occupy the first stream record.
  malformedRoot[1] = 0;
  assert.throws(() => readRelocationStream(malformedRoot, 1n), {
    name: 'ServiceWireValidationError',
    rule: 'relocation-record-header',
    field: 'header'
  });
  assert.throws(
    () => readRelocationStream(Buffer.concat([encoded, Buffer.of(0)]), 1n),
    /relocation-record-header/
  );
});

test('relocation envelope rejects duplicate participant queue and timer identities', () => {
  const envelope = relocationEnvelope();
  const actor = envelope.participants.find((value) => value.objectKind === 'actor')!;
  const spot = envelope.participants.find((value) => value.objectKind === 'user_spot')!;
  const queueEnvelope: ServiceRelocationEnvelope = {
    ...envelope,
    participants: envelope.participants.map((value) =>
      value === actor
        ? {
            ...actor,
            queuedMessages: [actor.queuedMessages[0]!, actor.queuedMessages[0]!]
          }
        : value
    )
  };
  assert.throws(
    () => encodeServiceRelocationEnvelope(queueEnvelope, 1n),
    /queue sequences must be unique per participant/
  );

  const timerEnvelope: ServiceRelocationEnvelope = {
    ...envelope,
    participants: envelope.participants.map((value) =>
      value === spot
        ? {
            ...spot,
            timers: [spot.timers[0]!, spot.timers[0]!]
          }
        : value
    )
  };
  assert.throws(
    () => encodeServiceRelocationEnvelope(timerEnvelope, 1n),
    /timer ids must be unique per participant/
  );
});

test('relocation inventory preserves 10,100 participants without a Spot member count ceiling', () => {
  const base = relocationEnvelope();
  const spot = {
    ...base.participants[0]!,
    queuedMessages: [],
    timers: []
  };
  const actors = Array.from({ length: 10_099 }, (_, index) => ({
    key: `actor:profile:${index.toString().padStart(5, '0')}`,
    objectKind: 'actor' as const,
    stableType: 'ProfileActor',
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    applicationState: Buffer.alloc(0),
    boundSessionState: Buffer.alloc(0),
    queuedMessages: [],
    timers: []
  }));
  const envelope: ServiceRelocationEnvelope = {
    aggregateId: '66666666-6666-4666-8666-666666666666',
    aggregateGeneration: 1n,
    participants: [spot, ...actors],
    memberships: actors.map((actor, index) => ({
      actorKey: actor.key,
      spotKey: spot.key,
      spotObjectGeneration: spot.objectGeneration,
      membershipEpoch: BigInt(index + 1)
    }))
  };

  const decoded = readRelocationStream(
    encodeServiceRelocationEnvelope(envelope, 1n),
    envelope.aggregateGeneration
  );
  assert.equal(decoded.participants.length, 10_100);
  assert.equal(decoded.memberships.length, 0);
  assert.equal(decoded.participants[0]?.participantId, 1n);
  assert.equal(decoded.participants.at(-1)?.participantId, 10_100n);
});

test('mailbox seal captures queued work, holds new ingress, and restores or relays in order', () => {
  const mailbox = new ServiceMailbox();
  assert.equal(mailbox.tryEnqueue(mailboxRecord('spot:room', 'application', 'one')), true);
  assert.equal(mailbox.tryEnqueue(mailboxRecord('spot:room', 'application', 'two')), true);
  assert.equal(mailbox.tryEnqueue(mailboxRecord('node', 'infrastructure', 'probe')), true);
  const first = mailbox.trySealApplicationOwner('spot:room');
  assert.ok(first);
  assert.deepEqual(first.captured.map(firstPart), ['one', 'two']);
  assert.equal(mailbox.tryEnqueue(mailboxRecord('spot:room', 'application', 'three')), true);
  assert.equal(mailbox.tryClaim('application', 16, 1_024), undefined);
  const infrastructure = mailbox.tryClaim('infrastructure', 4, 256);
  assert.ok(infrastructure);
  assert.equal(firstPart(infrastructure.records![0]!), 'probe');
  assert.equal(mailbox.release(infrastructure), true);

  assert.equal(mailbox.abortRelocation(first), true);
  const restored = mailbox.tryClaim('application', 16, 1_024);
  assert.ok(restored);
  assert.deepEqual(restored.records!.map(firstPart), ['one', 'two', 'three']);
  assert.equal(mailbox.release(restored), true);

  assert.equal(mailbox.tryEnqueue(mailboxRecord('spot:room', 'application', 'four')), true);
  const second = mailbox.trySealApplicationOwner('spot:room');
  assert.ok(second);
  assert.equal(mailbox.tryEnqueue(mailboxRecord('spot:room', 'application', 'five')), true);
  const relay = mailbox.commitRelocation(second);
  assert.deepEqual(relay?.map(firstPart), ['five']);
  assert.equal(mailbox.pendingMessages('application'), 0);
  assert.equal(mailbox.tryEnqueue(mailboxRecord('spot:room', 'application', 'six')), false);
  mailbox.close();
});

test('relocation ingress hold adds no relocation-specific message or byte cap', () => {
  const byCount = new ServiceMailbox();
  const countSeal = byCount.trySealApplicationOwner('spot:count');
  assert.ok(countSeal);
  for (let index = 0; index < 1024; index++) {
    assert.equal(byCount.tryEnqueue(mailboxRecord('spot:count', 'application', 'x')), true);
  }
  assert.equal(byCount.tryEnqueue(mailboxRecord('spot:count', 'application', 'overflow')), true);
  assert.equal(byCount.abortRelocation(countSeal), true);
  const restored = byCount.tryClaim('application', 2048, 32 * 1024 * 1024);
  assert.equal(restored?.records!.length, 1025);
  assert.ok(restored);
  assert.equal(byCount.release(restored), true);
  byCount.close();

  const byBytes = new ServiceMailbox();
  const byteSeal = byBytes.trySealApplicationOwner('spot:bytes');
  assert.ok(byteSeal);
  assert.equal(
    byBytes.tryEnqueue({
      owner: 'spot:bytes',
      domain: 'application',
      parts: [Buffer.alloc(16 * 1024 * 1024)]
    }),
    true
  );
  assert.equal(
    byBytes.tryEnqueue({
      owner: 'spot:bytes',
      domain: 'application',
      parts: [Buffer.alloc(1)]
    }),
    true
  );
  assert.equal(byBytes.commitRelocation(byteSeal)?.length, 2);
  byBytes.close();
});

test('managed timer pauses and restores its logical schedule without native handles', async () => {
  const options = {
    overrunPolicy: ZLinkTimerOverrunPolicy.CatchUpBounded,
    maxCatchUpTicks: 3,
    stopOnUnhandledException: true
  };
  const source = new ZLinkManagedTimer('heartbeat', 60_000, options, async () => {});
  const captured = await source.captureRelocation();
  assert.equal(captured.name, 'heartbeat');
  assert.equal(captured.periodMs, 60_000);
  assert.equal(captured.handlerType, '');
  assert.deepEqual(captured.pendingTicks, []);

  const target = new ZLinkManagedTimer(
    'heartbeat',
    60_000,
    options,
    async () => {},
    undefined,
    undefined,
    undefined,
    { paused: true, cursor: captured }
  );
  const restored = await target.captureRelocation();
  assert.deepEqual(restored, captured);
  await source.dispose();
  await target.dispose();
});

test('source rollback attempts every unit when one cleanup fence is stale', async () => {
  const events: string[] = [];
  const units = [
    {
      async abortSeal() {
        events.push('spot-abort');
        throw new Error('stale Message Follow abort fence');
      }
    },
    {
      async abortSeal() {
        events.push('actor-rollback');
      }
    }
  ] as unknown as ServiceRelocationCaptureUnit[];
  const captured = new ServiceCapturedObjectRelocation(relocationEnvelope(), units);
  await assert.rejects(captured.abortSource(), AggregateError);
  assert.deepEqual(events, ['actor-rollback', 'spot-abort']);
  await captured.abortSource();
  assert.deepEqual(events, ['actor-rollback', 'spot-abort']);
});

test('SpotWide Capture and Restore callbacks run eight at a time and preserve participant order', async () => {
  let captureActive = 0;
  let capturePeak = 0;
  const captureReleases: Array<() => void> = [];
  const makeUnit = (
    index: number,
    objectKind: 'user_spot' | 'actor'
  ): ServiceRelocationCaptureUnit => ({
    authorityKey: objectKind === 'user_spot' ? 'spot:bounded' : `actor:${index}`,
    objectKind,
    stableType: objectKind === 'user_spot' ? 'room' : 'player',
    objectGeneration: 1n,
    authorityOwnerGeneration: 1n,
    async seal() {
      return { boundSessionState: Buffer.alloc(0), queuedMessages: [], timers: [] };
    },
    async captureApplicationState() {
      captureActive++;
      capturePeak = Math.max(capturePeak, captureActive);
      await new Promise<void>((resolve) => captureReleases.push(resolve));
      captureActive--;
      return Buffer.from(String(index));
    },
    commitSeal() {},
    abortSeal() {}
  });
  const spot = makeUnit(0, 'user_spot');
  const actors = Array.from({ length: 16 }, (_, index) => makeUnit(index + 1, 'actor'));
  const memberships = actors.map((actor, index) => ({
    actorKey: actor.authorityKey,
    spotKey: spot.authorityKey,
    spotObjectGeneration: 1n,
    membershipEpoch: BigInt(index + 1)
  }));
  const capturing = new ServiceRelocationObjectCaptureOwner(8).captureUserSpotAggregate(
    '55555555-5555-4555-8555-555555555555',
    1n,
    spot,
    actors,
    memberships
  );
  await waitUntil(() => captureReleases.length === 8);
  assert.equal(capturePeak, 8);
  while (captureReleases.length > 0) {
    captureReleases.splice(0).forEach((resolve) => resolve());
    await new Promise((resolve) => setImmediate(resolve));
  }
  const captured = await capturing;
  assert.deepEqual(
    captured.envelope.participants.map((value) => Buffer.from(value.applicationState).toString()),
    Array.from({ length: 17 }, (_, index) => String(index))
  );

  let restoreActive = 0;
  let restorePeak = 0;
  const restoreReleases: Array<() => void> = [];
  const restored: string[] = [];
  const restoreOwner = new ServiceRelocationObjectRestoreOwner(
    {
      async createHidden(participant) {
        return { authorityKey: participant.key };
      },
      async restoreApplicationState(_hidden, payload) {
        restoreActive++;
        restorePeak = Math.max(restorePeak, restoreActive);
        await new Promise<void>((resolve) => restoreReleases.push(resolve));
        restored.push(Buffer.from(payload).toString());
        restoreActive--;
      },
      async restoreMemberships() {},
      async publish() {},
      async restoreBoundSession() {},
      async replayQueuedMessage() {},
      async normalize() {},
      async openAdmission() {},
      abort() {}
    },
    authorityKey,
    8
  );
  const restoring = restoreOwner.prepare(captured.envelope);
  await waitUntil(() => restoreReleases.length === 8);
  assert.equal(restorePeak, 8);
  while (restoreReleases.length > 0) {
    restoreReleases.splice(0).forEach((resolve) => resolve());
    await new Promise((resolve) => setImmediate(resolve));
  }
  await restoring;
  assert.equal(restored.length, 17);
});

test('concrete standalone Actor owner preserves external membership and exact generation', async () => {
  const events: string[] = [];
  const captureOwner = new ServiceRelocationObjectCaptureOwner();
  const actor = captureUnit(events, {
    authorityKey: 'actor:solo',
    objectKind: 'actor',
    stableType: 'player',
    objectGeneration: 13n,
    authorityOwnerGeneration: 7n,
    state: 'solo-state',
    journal: 'solo-journal',
    queuedMessages: [{ sequence: 9n, payload: Buffer.from('solo-job') }],
    timers: []
  });
  const captured = await captureOwner.captureStandaloneActor(
    '33333333-3333-4333-8333-333333333333',
    4n,
    actor,
    {
      actorKey: 'actor:solo',
      spotKey: 'entry:node-a',
      spotObjectGeneration: 6n,
      membershipEpoch: 11n
    }
  );
  const restored: string[] = [];
  const ownerRuntime = new ServiceRelocationObjectRestoreOwner(
    {
      async createHidden(participant) {
        restored.push(
          `factory:${participant.objectGeneration}:${participant.authorityOwnerGeneration}`
        );
        return { authorityKey: participant.key };
      },
      async restoreApplicationState(_hidden, payload) {
        restored.push(`state:${Buffer.from(payload).toString()}`);
      },
      async restoreMemberships(_hidden, memberships) {
        restored.push(`membership:${memberships[0]?.spotKey}:${memberships[0]?.membershipEpoch}`);
      },
      async publish() {},
      async restoreBoundSession() {},
      async replayQueuedMessage() {},
      async normalize() {},
      async openAdmission() {},
      abort() {
        restored.push('abort');
      }
    },
    authorityKey
  );
  const staging = await ownerRuntime.prepare(captured.envelope);
  assert.deepEqual(restored, ['factory:13:7', 'state:solo-state', 'membership:entry:node-a:11']);
  assert.equal(staging.envelope.participants[0]?.queuedMessages[0]?.sequence, 9n);
  await ownerRuntime.abort(staging);
  assert.equal(restored.at(-1), 'abort');
  await captured.abortSource();
  assert.equal(events.at(-1), 'source-abort:actor:solo');
});

test('concrete User Spot aggregate preserves Actor membership and relocation payload', async () => {
  const events: string[] = [];
  const captureOwner = new ServiceRelocationObjectCaptureOwner();
  const spot = captureUnit(events, {
    authorityKey: 'user:match:42',
    objectKind: 'user_spot',
    stableType: 'match',
    objectGeneration: 5n,
    authorityOwnerGeneration: 8n,
    state: 'instance-state',
    journal: 'instance-journal',
    queuedMessages: [],
    timers: []
  });
  const actor = captureUnit(events, {
    authorityKey: 'actor:player',
    objectKind: 'actor',
    stableType: 'player',
    objectGeneration: 9n,
    authorityOwnerGeneration: 4n,
    state: 'actor-state',
    journal: 'actor-journal',
    queuedMessages: [],
    timers: []
  });

  const captured = await captureOwner.captureUserSpotAggregate(
    '44444444-4444-4444-8444-444444444444',
    3n,
    spot,
    [actor],
    [
      {
        actorKey: 'actor:player',
        spotKey: 'user:match:42',
        spotObjectGeneration: 5n,
        membershipEpoch: 12n
      }
    ]
  );

  assert.deepEqual(
    captured.envelope.participants.map((participant) => participant.objectKind),
    ['user_spot', 'actor']
  );
  assert.equal(captured.envelope.memberships[0]?.membershipEpoch, 12n);
  await captured.abortSource();
  assert.deepEqual(events.slice(-2), ['source-abort:actor:player', 'source-abort:user:match:42']);
});

test('concrete Instance Spot captures only its Spot payload and timers', async () => {
  const events: string[] = [];
  const owner = new ServiceRelocationObjectCaptureOwner();
  const spot = captureUnit(events, {
    authorityKey: 'instance:match:42',
    objectKind: 'instance_spot',
    stableType: 'match',
    objectGeneration: 5n,
    authorityOwnerGeneration: 8n,
    state: 'instance-state',
    journal: 'instance-journal',
    queuedMessages: [],
    timers: []
  });
  const captured = await owner.captureInstanceSpotAggregate(
    '44444444-4444-4444-8444-444444444444',
    3n,
    spot
  );
  assert.deepEqual(
    captured.envelope.participants.map(({ objectKind }) => objectKind),
    ['instance_spot']
  );
  assert.deepEqual(captured.envelope.memberships, []);
  assert.equal(captured.envelope.participants[0]!.applicationState.toString(), 'instance-state');
  await captured.abortSource();
  assert.equal(events.at(-1), 'source-abort:instance:match:42');
});

function captureUnit(
  events: string[],
  options: {
    readonly authorityKey: string;
    readonly objectKind: 'actor' | 'user_spot' | 'instance_spot';
    readonly stableType: string;
    readonly objectGeneration: bigint;
    readonly authorityOwnerGeneration: bigint;
    readonly state: string;
    readonly journal: string;
    readonly queuedMessages: readonly ServiceRelocationQueuedMessage[];
    readonly timers: readonly ServiceRelocationTimer[];
  }
): ServiceRelocationCaptureUnit {
  return {
    authorityKey: options.authorityKey,
    objectKind: options.objectKind,
    stableType: options.stableType,
    objectGeneration: options.objectGeneration,
    authorityOwnerGeneration: options.authorityOwnerGeneration,
    async seal() {
      events.push(`source-seal:${options.authorityKey}`);
      return {
        boundSessionState: Buffer.from(options.journal),
        queuedMessages: options.queuedMessages,
        timers: options.timers
      };
    },
    async captureApplicationState() {
      events.push(`source-capture:${options.authorityKey}`);
      return Buffer.from(options.state);
    },
    commitSeal() {
      events.push(`source-commit:${options.authorityKey}`);
    },
    abortSeal() {
      events.push(`source-abort:${options.authorityKey}`);
    }
  };
}

async function waitUntil(predicate: () => boolean): Promise<void> {
  for (let attempt = 0; attempt < 1000; attempt++) {
    if (predicate()) return;
    await new Promise((resolve) => setImmediate(resolve));
  }
  throw new Error('Timed out waiting for the relocation callback gate.');
}

async function createActorAuthority(
  authority: ZLinkInMemoryAuthorityStore,
  actorId: string
): Promise<ZLinkAuthoritySnapshot> {
  const target: ZLinkObjectCreationTarget = {
    meshName: 'mesh',
    nodeRid: 'node-a',
    nodeLifecycleGeneration: 1n,
    owner: owner('owner-a', 1n)
  };
  const spotKey = { kind: 'user_spot' as const, globalId: 'room-a' };
  const spotReservation = await authority.reserve({
    key: spotKey,
    intent: {
      stableType: 'room',
      requestBytes: Buffer.alloc(1, 1)
    },
    target,
    creatingPayload: Buffer.of(1),
    capacity: { actors: 0, spots: 1 }
  });
  assert.equal(spotReservation.kind, 'reserved');
  if (spotReservation.kind !== 'reserved') throw new Error('Spot reservation failed.');
  const spot = await authority.commit({
    key: spotKey,
    reservationId: spotReservation.reservationId,
    expectedStoreVersion: spotReservation.creating.storeVersion.value,
    target,
    readyPayload: encodeServiceUserSpotAuthorityPayload({
      state: 'ready',
      stableType: 'room',
      spotId: 'room-a',
      ownerId: target.owner.ownerId,
      ownerLeaseGeneration: target.owner.leaseGeneration,
      ownerMeshName: target.meshName,
      ownerNodeRid: String(target.nodeRid),
      ownerNodeGeneration: target.nodeLifecycleGeneration
    })
  });
  assert.equal(spot.kind, 'committed');
  if (spot.kind !== 'committed') throw new Error('Spot commit failed.');
  const payload = (objectGeneration: bigint) =>
    encodeActorAuthorityIdentity({
      actorType: 'player',
      actor: {
        actorId,
        objectGeneration,
        meshName: 'mesh',
        nodeRid: 'node-a'
      },
      meshName: 'mesh',
      ownerNodeGeneration: 1n,
      owner: target.owner,
      spotId: 'room-a',
      spotGeneration: spot.ready.objectGeneration,
      spotKind: ZLinkSpotKind.User
    });
  const reserved = await authority.reserve({
    key: { kind: 'actor', globalId: actorId },
    intent: {
      stableType: 'player',
      requestBytes: payload(1n)
    },
    target,
    creatingPayload: payload(1n),
    capacity: { actors: 1, spots: 0 }
  });
  assert.equal(reserved.kind, 'reserved');
  if (reserved.kind !== 'reserved') throw new Error('Actor authority reservation failed.');
  const terminalEnvelope = Buffer.from(`created:${actorId}`, 'utf8');
  const committed = await authority.completeCreation({
    key: { kind: 'actor', globalId: actorId },
    reservationId: reserved.reservationId,
    expectedStoreVersion: reserved.creating.storeVersion.value,
    target,
    completion: {
      kind: 'created',
      readyPayload: payload(reserved.creating.objectGeneration),
      terminal: {
        operation: {
          sourceNodeRid: 'node-a',
          sourceNodeGeneration: 1n,
          operationId: { high: 1n, low: 2n }
        },
        terminalEnvelope,
        operationDeadline: new Date(Date.now() + 60_000)
      }
    }
  });
  assert.equal(committed.kind, 'created');
  if (committed.kind !== 'created') throw new Error('Actor authority completion failed.');
  return committed.ready;
}

function authorityKey(value: string): ZLinkAuthorityKey {
  return encodeAuthorityKey('user_spot', value);
}

function owner(ownerId: string, leaseGeneration: bigint): ZLinkLocationOwnerToken {
  return { ownerId, leaseGeneration };
}

function relocationEnvelope(): ServiceRelocationEnvelope {
  return {
    aggregateId: '11111111-1111-4111-8111-111111111111',
    aggregateGeneration: 1n,
    memberships: [
      {
        actorKey: 'actor:a',
        spotKey: 'spot:room',
        spotObjectGeneration: 3n,
        membershipEpoch: 4n
      }
    ],
    participants: [
      {
        key: 'spot:room',
        objectKind: 'user_spot',
        stableType: 'room',
        objectGeneration: 3n,
        authorityOwnerGeneration: 2n,
        applicationState: Buffer.from('spot-state'),
        boundSessionState: Buffer.from('spot-journal'),
        queuedMessages: [],
        timers: [
          {
            timerId: 'idle',
            handlerType: 'IdleTimerHandler',
            startedAtUnixMs: 100,
            dueAtUnixMs: 1_000,
            intervalMs: 900,
            deliveryIndex: 0n,
            lastScheduledIndex: 0n,
            overrunPolicy: 'skipLateTicks',
            maxCatchUpTicks: 1,
            stopOnUnhandledException: false,
            pendingTicks: []
          },
          {
            timerId: 'heartbeat',
            handlerType: 'HeartbeatTimerHandler',
            startedAtUnixMs: 100,
            dueAtUnixMs: 500,
            intervalMs: 100,
            deliveryIndex: 3n,
            lastScheduledIndex: 4n,
            overrunPolicy: 'catchUpBounded',
            maxCatchUpTicks: 2,
            stopOnUnhandledException: true,
            pendingTicks: [
              {
                deliveryIndex: 4n,
                scheduledIndex: 5n,
                scheduledAtUnixMs: 600,
                skippedTicks: 0n
              }
            ]
          }
        ]
      },
      {
        key: 'actor:a',
        objectKind: 'actor',
        stableType: 'player',
        objectGeneration: 8n,
        authorityOwnerGeneration: 5n,
        applicationState: Buffer.from('actor-state'),
        boundSessionState: Buffer.from('actor-journal'),
        queuedMessages: [
          {
            sequence: 1n,
            payload: readSavedWork(
              frozenRecord(
                9,
                1,
                undefined,
                1n,
                undefined,
                {
                  targetActor: frozenActorRoute,
                  payloadDescriptor: frozenPayloadDescriptor
                },
                true
              )
            )
          }
        ],
        timers: []
      }
    ]
  };
}

function mailboxRecord(owner: string, domain: 'application' | 'infrastructure', value: string) {
  return { owner, domain, parts: [Buffer.from(value)] } as const;
}

function firstPart(record: { readonly parts: readonly Uint8Array[] }): string {
  return Buffer.from(record.parts[0]!).toString();
}
