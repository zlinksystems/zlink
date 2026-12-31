const {
  readRelocationStream,
  readSavedWork,
  encodeSavedWork
} = require('./helpers/relocation-stream');
const relocationControlIngress = require('./helpers/relocation-control-ingress');
const assert = require('node:assert/strict');
const test = require('node:test');
// Node 20 is a required runtime (scripts/verify_node_abi_matrix.js:16) and it has no
// Promise.withResolvers; that arrived in Node 22.
function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}
const { replyFixture } = require('./helpers/relocation-reply');
const { frozenUserSpotRecord, multipartApplication } = require('./helpers/frozen-user-spot-record');
const { relocationAuthorityStore } = require('./fixtures/relocation-authority-store');
const {
  ReceiveKind
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  ZLinkActorHandoffCoordinator,
  ZLinkActorTransferRuntime,
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/internal');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const wire = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  decodeServiceWireFields
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  encodeChannelEnvelopeParts,
  decodeChannelReply
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  decodeMultipartParts
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');

const {
  ApplicationIngressRecordOwner
} = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  encodeServiceRelocationEnvelope,
  computeBoundaryChecksum
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-runtime');

const authorityKey = (kind) => encodeAuthorityKey(kind, 'room');
const source = {
  nodeRid: 'source',
  nodeGeneration: 7n,
  ownerId: 'source-owner',
  leaseGeneration: 11n
};
const route = {
  targetNodeRid: 'target',
  targetNodeGeneration: 13n,
  targetSpotId: 'room',
  objectGeneration: 17n,
  ownerId: 'target-owner',
  authorityOwnerGeneration: 19n,
  leaseGeneration: 23n,
  storeVersion: 'store-version'
};
const requestOperation = { high: 1n << 63n, low: 37n };
const sendOperation = { high: 0n, low: 0n };
const payload = {
  packetName: 'room-packet',
  contentType: 'application/octet-stream',
  payload: Buffer.from([3, 5, 8])
};
const metadata = { items: [{ key: 'k', value: 'v' }] };
const instanceGolden = require('../fixtures/frozen-record-protoc-v2.json').instanceSpot.map((hex) =>
  Buffer.from(hex, 'hex')
);

const readMaintenanceAck = (bytes) =>
  wire.projectMaintenanceReplyRelayAck(decodeServiceWireFields([bytes]).value);

function frozenRecord(
  request,
  { application = payload, operation = requestOperation, replyRouteId = 41n } = {}
) {
  return wire.freezeReadyInstanceSpot(
    source,
    {
      kind: 'instanceSpot',
      activation: 'ready',
      route,
      instanceIntent: true,
      sourceNodeRid: source.nodeRid,
      sourceNodeGeneration: source.nodeGeneration,
      sourceSpotId: 'source-room',
      operationKind: request ? 'request' : 'send',
      operation: request ? operation : sendOperation,
      replyRouteId: request ? replyRouteId : undefined
    },
    application,
    metadata
  );
}

// Node targets receive User Spot sends and requests from the other languages.
function userSpotRecord(request, { application, operation, replyRouteId }) {
  return frozenUserSpotRecord({
    source,
    route,
    application,
    metadata,
    request: request ? { operation, replyRouteId } : undefined
  });
}

function assertFrozen(record, request) {
  assert.ok(record.wire.body.case_14);
  assert.equal(record.operationKind, request ? 12 : 0);
  assert.deepEqual(record.operationId, request ? requestOperation : sendOperation);
  assert.equal(record.replyRouteId, request ? 41n : undefined);
  assert.deepEqual(Buffer.from(record.applicationPayload.bytes), payload.payload);
}

test('reads v2 Instance Spot frozen send and request records', () => {
  for (const request of [false, true]) {
    const bytes = instanceGolden[Number(request)];
    const decoded = readSavedWork(bytes);
    assertFrozen(decoded, request);
    assert.equal(decoded.wire.source.case_2.sourceSpotId, 'source-room');
    assert.equal(decoded.source.nodeGeneration, 7n);
    assert.equal(decoded.instanceSpot?.route.targetSpotId, 'room');
    assert.equal(decoded.instanceSpot?.route.objectGeneration, 17n);
    assert.equal(decoded.instanceSpot?.instanceIntent, true);
    assert.throws(() => readSavedWork(bytes.subarray(0, -1)), {
      name: 'ServiceWireValidationError'
    });
  }
});

const relocation = { high: 1n, low: 2n };
const relocationId = '00000000-0000-0001-0000-000000000002';
const objects = {
  instance_spot: {
    kind: 'instanceSpot',
    stableType: 'Room',
    spotId: 'room',
    objectGeneration: 17n
  },
  user_spot: {
    kind: 'userSpot',
    spotId: 'room',
    objectGeneration: 17n,
    expectedAuthorityOwnerGeneration: 19n
  }
};
const coordinator = {
  ownerId: route.ownerId,
  leaseGeneration: route.leaseGeneration,
  nodeRid: route.targetNodeRid,
  nodeGeneration: route.targetNodeGeneration,
  expectedAuthorityStoreVersion: route.storeVersion
};
const target = {
  nodeRid: 'next-target',
  nodeGeneration: 29n,
  ownerId: 'next-owner',
  ownerLeaseGeneration: 31n
};

function application(label, request) {
  return multipartApplication(
    encodeChannelEnvelopeParts(
      request ? 1 : 3,
      'mesh',
      'RoomPacket',
      { label },
      request ? 10_000 : undefined
    )
  );
}

async function targetFixture(kind, queuedMessages, seen, sendReply, shutdown, refuse = false) {
  const key = authorityKey(kind);
  const jobs = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration({}, () => 1n));
  let permitsAcquired = 0;
  class Room {
    onClosing(context) {
      shutdown?.events.push(context.reason);
    }
  }
  class RoomPacket {
    handle(spot, message) {
      assert.equal(permitsAcquired, seen.length + 1);
      seen.push([spot, message.label]);
      if (refuse && message.label === 'request') {
        const {
          ZLinkFrameworkException,
          ZLinkFrameworkErrorKind
        } = require('../../packages/framework/dist');
        throw new ZLinkFrameworkException(
          ZLinkFrameworkErrorKind.Unavailable,
          'relocated room refused'
        );
      }
      if (shutdown && message.label === 'saved-send') {
        shutdown.started.resolve();
        return shutdown.release.promise.then(() => {
          shutdown.events.push('A');
          return { echoed: message.label };
        });
      }
      if (shutdown && ['B', 'C'].includes(message.label)) {
        return (async () => {
          for (let turn = 0; turn < 3; turn++) await new Promise(setImmediate);
          shutdown.events.push(message.label);
          return { echoed: message.label };
        })();
      }
      shutdown?.events.push(message.label);
      return { echoed: message.label };
    }
  }
  const spotManager = new DefaultZLinkSpotManager({
    detachedTaskRunner: {},
    spotFactories: [],
    spotPacketHandlers: [{ spotType: Room, handlerType: RoomPacket, packetName: 'RoomPacket' }]
  });
  const writer = { ownerId: target.ownerId, leaseGeneration: target.ownerLeaseGeneration };
  const replies = replyFixture(writer);
  await replies.setWriter(writer);
  const authorityFence = {
    ownerId: writer.ownerId,
    ownerLeaseGeneration: writer.leaseGeneration,
    nodeRid: Buffer.from(target.nodeRid).toString('hex'),
    nodeGeneration: target.nodeGeneration
  };
  const locationStore = relocationAuthorityStore(async () => ({
    kind: 'snapshot',
    storeVersion: { value: '1' },
    payload: Buffer.from('application'),
    objectGeneration: 17n,
    authorityOwnerGeneration: 53n,
    ownerId: writer.ownerId,
    ownerLeaseGeneration: writer.leaseGeneration,
    relocation: {
      relocationId,
      phase: 'committed',
      source: authorityFence,
      target: { ...authorityFence, attemptGeneration: 1n },
      coordinator: { ...authorityFence, expectedStoreVersion: 'source-version' },
      sourceInventorySha256: 'ab'.repeat(32),
      applicationVersion: 1n
    },
    allocation: {
      objectKind: kind,
      stableType: 'Room',
      descriptor: { rid: target.nodeRid },
      descriptorLifecycleGeneration: target.nodeGeneration
    }
  }))();
  const runtime = new ZLinkHostServiceRelocationRuntime({
    registration: {
      spotNodes: new Map([
        [
          'mesh',
          {
            [kind === 'user_spot'
              ? 'spotFactoryRegistrations'
              : 'instanceSpotFactoryRegistrations']: {
              Room: { implementation: Room, relocation: { kind: 'recreate' } }
            }
          }
        ]
      ])
    },
    spotManager: () => spotManager,
    acquireSpotReplayPermit(payloadBytes) {
      permitsAcquired += 1;
      assert.ok(payloadBytes > 0);
      const permit = jobs.takeResident('remote');
      permit.markApplicationQueued(payloadBytes);
      return permit;
    },
    currentOwner: () => ({ ownerId: target.ownerId, leaseGeneration: target.ownerLeaseGeneration }),
    locationStore: () => ({
      ...locationStore,
      relocationReplies: replies.store,
      async readOwnerLease(ownerId) {
        assert.equal(ownerId, source.ownerId);
        return {
          kind: 'held',
          token: source,
          leaseExpiresAt: new Date(200),
          storeNow: new Date(100)
        };
      },
      async commitAggregate(fence) {
        assert.equal(fence.capturedRequests.length, 1);
        assert.equal(fence.capturedRequests[0].objectKey, key.value);
        assert.deepEqual(seen, []);
        await replies.seed(fence.capturedRequests[0]);
        return { kind: 'committed' };
      }
    }),
    liveDescriptors: async () => [
      peerDescriptor(source.nodeRid, source.nodeGeneration, source.ownerId, source.leaseGeneration)
    ],
    meshNode: () => ({
      status: () => ({ routingId: target.nodeRid, lifecycleGeneration: target.nodeGeneration }),
      sendToNode: sendReply
    })
  });
  runtime.readAggregateForCommitRetry = async () => ({
    kind: 'committed',
    authorities: new Map([[key.value, await locationStore.readAuthority(key)]])
  });
  const materialized = await runtime.materializeTargetEnvelope('mesh', {
    aggregateId: relocationId,
    aggregateGeneration: 1n,
    participants: [
      {
        participantId: 1n,
        key: key.value,
        objectKind: kind,
        stableType: 'Room',
        objectGeneration: 17n,
        authorityOwnerGeneration: 19n,
        applicationState: Buffer.alloc(0),
        boundSessionState: Buffer.alloc(0),
        queuedMessages,
        timers: []
      }
    ],
    memberships: []
  });
  return {
    runtime,
    replies,
    spotManager,
    ...materialized,
    offer: {
      prepare: {
        target,
        object: objects[kind],
        coordinator,
        relocation,
        targetAttemptGeneration: target.nodeGeneration
      },
      reservation: {
        plan: {},
        prepared: {
          plan: {},
          fence: {
            aggregateId: { value: relocationId },
            aggregateGeneration: 1n
          }
        }
      },
      authenticatedSourceNodeRid: coordinator.nodeRid,
      prepareFingerprint: relocationId
    },
    phase: 'ready',
    lane: Promise.resolve(),
    boundaryRelay: [],
    releaseActivation() {},
    releaseJoinAdmission() {}
  };
}

function peerDescriptor(rid, lifecycleGeneration, ownerId, leaseGeneration) {
  return { rid, lifecycleGeneration, ownerId, leaseGeneration, state: 1 };
}

// Bitwise CRC-32C reference for the boundary checksum.
function crc32cReference(bytes) {
  let crc = 0xffff_ffff;
  for (const byte of bytes) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit++) {
      crc = (crc >>> 1) ^ ((crc & 1) === 0 ? 0 : 0x82f6_3b78);
    }
  }
  return ~crc >>> 0;
}

function receiveControl(runtime, sender, frames) {
  return runtime.tryHandleControl(
    'mesh',
    relocationControlIngress({
      kind: ReceiveKind.NodeSend,
      sourceNodeRid: sender.nodeRid,
      sourceNodeGeneration: sender.nodeGeneration,
      parts: (Array.isArray(frames) ? frames : [frames]).map(ZLinkBufferMessage.from)
    })
  );
}

for (const [kind, relay, closing, refuse] of [
  ['instance_spot', true, false, true],
  ['instance_spot', false],
  ['instance_spot', true],
  ['user_spot', false],
  ['user_spot', true],
  ['user_spot', false, true]
]) {
  const name = kind === 'user_spot' ? 'User' : 'Instance';
  const freeze = kind === 'user_spot' ? userSpotRecord : frozenRecord;
  test(
    refuse
      ? 'a relocated Instance request returns the handler error through the boundary relay'
      : closing
        ? 'HostShutdown drains accepted Spot turns before OnClosing'
        : relay
          ? `cutover replays command 31 ${name} Spot send and request after saved work`
          : `saved work replays ${name} Spot send and request on the restored handler`,
    async () => {
      const key = authorityKey(kind);
      const object = objects[kind];
      const shutdown = closing
        ? { events: [], started: deferred(), release: deferred() }
        : undefined;
      const seen = [];
      let originalRequest;
      const requester = new ServiceStatefulRuntime(
        {
          setServiceIngress() {},
          isPeerRouteReady: () => true,
          requestService(_rid, parts) {
            originalRequest = wire.decodeStatefulHeader(decodeServiceWireFields(parts).value);
            return new Promise(() => {});
          }
        },
        source.nodeRid,
        source.nodeGeneration
      );
      const pending = requester.requestToInstanceSpot(route, application('request', true), 10_000);
      const reply = pending.promise;
      void reply.catch(() => {});
      const savedSend = freeze(false, { application: application('saved-send', false) });
      const request = freeze(true, {
        application: application('request', true),
        operation: originalRequest.operation,
        replyRouteId: originalRequest.replyRouteId
      });
      const messages = relay ? [savedSend] : [savedSend, request];
      if (closing) {
        messages.splice(
          1,
          0,
          ...['B', 'C'].map((label) =>
            freeze(false, {
              application: application(label, false)
            })
          )
        );
      }
      const saved = messages.map((payload, index) => ({
        sequence: BigInt(index + 1),
        payload
      }));
      const acknowledgements = [];
      const caller = new ZLinkHostServiceRelocationRuntime({
        actorTransfer: new ZLinkActorTransferRuntime({
          actorHandoff: new ZLinkActorHandoffCoordinator({})
        }),
        currentOwner: () => source,
        liveDescriptors: async () => [
          peerDescriptor(
            target.nodeRid,
            target.nodeGeneration,
            target.ownerId,
            target.ownerLeaseGeneration
          )
        ],
        meshNode: () => ({
          status: () => ({ routingId: source.nodeRid, lifecycleGeneration: source.nodeGeneration }),
          acceptRelocatedActorTerminal: requester.acceptRelocatedActorTerminal.bind(requester),
          async sendToNode(rid, frame) {
            assert.equal(rid, target.nodeRid);
            const ack = readMaintenanceAck(frame);
            assert.deepEqual(ack.requestSource, source);
            assert.deepEqual(ack.operation, originalRequest.operation);
            assert.equal(ack.replyRouteId, originalRequest.replyRouteId);
            acknowledgements.push(ack.status);
            await receiveControl(stage.runtime, source, frame);
            return SubmitResult.Ok;
          }
        })
      });
      let replyFrames;
      const stage = await targetFixture(
        kind,
        saved,
        seen,
        async (rid, frames) => {
          assert.equal(rid, source.nodeRid);
          replyFrames = frames;
          await receiveControl(caller, target, frames);
          return SubmitResult.Ok;
        },
        shutdown,
        refuse
      );
      const stagingId = '1:2:29';
      stage.runtime.targetStages.set(stagingId, stage);
      try {
        const encoded = encodeServiceRelocationEnvelope(stage.staging.envelope, 0n);
        const decoded = readRelocationStream(encoded, 1n, object.kind);
        assert.deepEqual(
          decoded.participants[0].queuedMessages.map(({ sequence, payload }) => [
            sequence,
            encodeSavedWork(payload.wire, payload.rawPayload)
          ]),
          saved.map(({ sequence, payload }) => [
            sequence,
            encodeSavedWork(payload.wire, payload.rawPayload)
          ])
        );
        await stage.owner.restoreSavedWork(stage.staging);
        assert.deepEqual(seen, []);

        const control = {
          relocation,
          targetAttemptGeneration: target.nodeGeneration,
          coordinator,
          senderRole: 'source',
          object
        };
        const records = relay
          ? [freeze(false, { application: application('relay-send', false) }), request]
          : [];
        const recordBytes = [];
        for (const frozenRecord of records) {
          const { frame: command, recordBytes: encodedRecord } =
            wire.encodeMaintenanceRelocationData({ ...control, kind: 'data', frozenRecord });
          recordBytes.push(encodedRecord);
          assert.equal(await receiveControl(stage.runtime, coordinator, command), true);
        }
        const cutover = {
          ...control,
          kind: 'cutover',
          boundaryRecordCount: BigInt(records.length),
          boundaryChecksumCrc32c: crc32cReference(Buffer.concat(recordBytes))
        };
        assert.equal(computeBoundaryChecksum(recordBytes), cutover.boundaryChecksumCrc32c);
        if (relay) {
          assert.throws(
            () =>
              stage.runtime.reconcileBoundaryRelay(
                stage,
                {
                  ...cutover,
                  boundaryChecksumCrc32c: 0
                },
                stagingId
              ),
            /boundary confirmation mismatch/
          );
        }
        assert.deepEqual(seen, [], 'staged commands must wait for target commit');
        assert.equal(
          await receiveControl(
            stage.runtime,
            coordinator,
            wire.encodeMaintenanceRelocationControl(cutover)
          ),
          true
        );
        if (closing) {
          const framework = require('../../packages/framework/dist/internal');
          const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
            builder
              .addRouteMesh('mesh')
              .listen(`inproc://closing-${process.pid}`)
              .routingId('target');
          });
          const host = new framework.ZLinkFrameworkRuntimeHost({ registration });
          host.setSpotManager(stage.spotManager);
          try {
            await host.start();
            await stage.finalize;
            await shutdown.started.promise;
            const activation = stage.spotManager.resolveRelocationActivation('mesh', 'room');
            const pending = [];
            activation.serial.visitPendingApplication((record) => pending.push(record));
            assert.equal(pending.length, 3);
            const stopping = host.shutdown({ deadlineMs: 10_000 });
            let terminal;
            void stopping.then((result) => (terminal = result));
            while (stage.spotManager.closeOperations.size === 0) {
              assert.equal(terminal, undefined, 'Host stopped before accepting Close');
              await new Promise(setImmediate);
            }
            assert.ok(host.admission.isSealed('mesh'));
            shutdown.events.push('sealed');
            shutdown.release.resolve();
            const result = await stopping;
            const response = await reply.then(
              (value) => value,
              (error) => ({ kind: error.kind, message: error.message })
            );
            const order = JSON.stringify(
              { events: shutdown.events, response, result },
              (_, value) => (typeof value === 'bigint' ? String(value) : value)
            );
            assert.ok(shutdown.events.includes('request'), order);
            assert.deepEqual(
              shutdown.events,
              ['sealed', 'A', 'B', 'C', 'request', framework.ZLinkSpotCloseReason.HostShutdown],
              order
            );
            assert.equal(result.outcome, framework.ZLinkFrameworkTerminationOutcome.Stopped, order);
            assert.deepEqual(
              decodeChannelReply(
                decodeMultipartParts(response.payload.payload, ZLinkBufferMessage.fromOwned)
              ),
              { echoed: 'request' }
            );
            return;
          } finally {
            shutdown.release.resolve();
            await host.stop();
          }
        }
        await stage.finalize;
        await stage.staging.hidden.get(key.value).replayCompletion;
        assert.deepEqual(
          (await stage.replies.rows(relocationId)).map(({ state }) => state),
          ['terminalReceived']
        );
        await receiveControl(caller, target, replyFrames);
        const result = await reply;
        const decode = () =>
          decodeChannelReply(
            decodeMultipartParts(result.payload.payload, ZLinkBufferMessage.fromOwned)
          );
        if (refuse) {
          const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
          assert.throws(decode, {
            kind: ZLinkFrameworkErrorKind.Unavailable,
            message: 'relocated room refused'
          });
        } else {
          assert.deepEqual(decode(), { echoed: 'request' });
        }
        const activation = stage.spotManager.resolveRelocationActivation('mesh', 'room');
        assert.deepEqual(
          seen,
          (relay ? ['saved-send', 'relay-send', 'request'] : ['saved-send', 'request']).map(
            (label) => [activation.spot, label]
          )
        );
        await new Promise((resolve) => setImmediate(resolve));
        assert.deepEqual(acknowledgements, ['terminalReceived', 'alreadyTerminal']);
      } finally {
        requester.close();
        await stage.owner.abort(stage.staging);
      }
    }
  );
}

for (const [reason, change] of [
  ['names another Spot', { route: { ...route, targetSpotId: 'other-room' } }],
  ['names another owner', { route: { ...route, authorityOwnerGeneration: 18n } }],
  ['has no Framework payload', { application: payload }],
  [
    'has a truncated payload',
    { application: { ...application('truncated', false), payload: Buffer.from([0, 0, 0, 2]) } }
  ]
]) {
  test(`a User Spot target refuses a record that ${reason} before the commit`, async () => {
    const record = frozenUserSpotRecord({
      source,
      route,
      application: application('refused', false),
      ...change
    });
    const seen = [];
    const saved = await targetFixture('user_spot', [{ sequence: 1n, payload: record }], seen);
    const relayed = await targetFixture('user_spot', [], seen);
    relayed.runtime.options.locationStore = () => assert.fail('the target reached its commit');
    relayed.cutoverReceived = true;
    relayed.boundaryRelay.push({ object: objects.user_spot, frozenRecord: record });
    try {
      await assert.rejects(saved.owner.restoreSavedWork(saved.staging));
      await assert.rejects(
        relayed.runtime.commitTargetReservation(relayed, relayed.offer.reservation),
        (error) => error.code !== 'ERR_ASSERTION'
      );
      assert.deepEqual(seen, []);
    } finally {
      await saved.owner.abort(saved.staging);
      await relayed.owner.abort(relayed.staging);
    }
  });
}

test('source holds Ready Instance Spot ingress and freezes the original send and request IDs', async () => {
  const admitted = [];
  const runtime = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      mailbox: {
        tryEnqueue(record) {
          admitted.push(record);
          record.applicationJob.close();
          return true;
        }
      }
    },
    'target',
    13n
  );
  try {
    runtime.restoreSpotAuthority('room', 'instance_spot', 'Room', 17n, 19n);
    const seal = runtime.sealSpotMessageFollowIngress({
      spot: { spotId: 'room', generation: 17n },
      targetNodeRid: 'target',
      targetNodeGeneration: 13n,
      authorityOwnerGeneration: 19n,
      ownerLeaseGeneration: 23n,
      storeVersion: 'store-version'
    });
    const sources = [];
    runtime.setRequestSourceAcceptance((rid, generation) => {
      sources.push([rid, generation]);
      return source;
    });
    const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration({}, () => 8n));
    const records = [];
    for (const request of [false, true]) {
      const header = wire.encodeInstanceSpotHeader(
        route,
        7n,
        'source',
        'source-room',
        request ? 'request' : 'send',
        request ? requestOperation : sendOperation,
        request ? 41n : undefined,
        metadata,
        true,
        payload
      );
      const parts = [header, payload.payload];
      const { value } = decodeServiceWireFields(parts);
      const applicationJobOwner = ApplicationIngressRecordOwner.create(
        queue,
        await queue.acquire(undefined, 'remote'),
        { close() {} },
        0
      );
      try {
        await runtime.handleIngress(
          {
            sourceRoutingId: 'source',
            sourceNodeGeneration: 7n,
            parts,
            wire: value,
            applicationJobOwner,
            requestSequence: request ? 41n : undefined
          },
          wire.decodeStatefulHeader(value),
          parts[1],
          metadata
        );
      } finally {
        applicationJobOwner.close();
      }
      assert.deepEqual(admitted, []);
      const batch = await runtime.freezeSpotRelocationIngress(seal);
      assert.equal(batch.length, 1);
      records.push(batch[0]);
    }
    assert.deepEqual(admitted, []);
    assert.deepEqual(await runtime.freezeSpotRelocationIngress(seal), []);
    assert.deepEqual(sources, [
      [source.nodeRid, source.nodeGeneration],
      [source.nodeRid, source.nodeGeneration]
    ]);
    records.forEach((record, index) => {
      assertFrozen(record, index === 1);
      assert.deepEqual(encodeSavedWork(record.wire, record.rawPayload), instanceGolden[index]);
    });
    assert.equal(runtime.abortSpotMessageFollowIngress(seal), true);
    assert.deepEqual(
      admitted.map(({ stateful }) => stateful.activationRecord.operation),
      [sendOperation, requestOperation]
    );
  } finally {
    runtime.close();
  }
});
