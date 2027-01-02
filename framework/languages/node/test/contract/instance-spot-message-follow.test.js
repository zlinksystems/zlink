const { serviceRecord } = require('./helpers/framework-record');
'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { SubmitResult } = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist');
const { awaitWithAbort } = require('../../packages/framework/dist/runtime/abort');
const nest = require('../../packages/nestjs/dist');
const deferred = require('./helpers/deferred.cjs');
const telemetry = require('./helpers/telemetry-log-capture');
const { admitRawMeshPeer, rawMeshFixture, serviceNodeDescriptor } = require('./fixtures/raw-mesh-binding');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  createEmptyInMemoryLocationStoreForTesting
} = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const {
  ApplicationIngressRecordOwner
} = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  M6bServiceWireCommand,
  encodeActorHeader,
  encodeInstanceSpotHeader,
  encodeInstanceSpotFollow,
  encodeSpotHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  encodeMultipartPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  createServiceMetadata
} = require('../../packages/framework/dist/runtime/foundation/service-metadata-codec');
const { Writer } = require('protobufjs/minimal');
const { decodeRouteMeshIngress } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  ReadyDomain,
  ReceiveKind
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');

const {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkNodeRawMeshBackend
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');
const {
  encodeChannelEnvelopeParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');

const original = { rid: 'caller', generation: 3n };
const source = {
  targetSpotId: 'room',
  targetNodeRid: 'previous',
  targetNodeGeneration: 5n,
  objectGeneration: 7n,
  authorityOwnerGeneration: 11n,
  leaseGeneration: 13n,
  ownerId: 'previous-owner',
  storeVersion: 'previous-version'
};
const target = {
  ...source,
  targetNodeRid: 'target',
  targetNodeGeneration: 17n,
  authorityOwnerGeneration: 12n,
  leaseGeneration: 19n,
  ownerId: 'target-owner',
  storeVersion: 'target-version'
};
const metadata = createServiceMetadata(new Map([['trace', 'follow']]));
const application = {
  packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  payload: encodeMultipartPayload(
    encodeChannelEnvelopeParts(3, 'instance', 'Notice', { test: true })
  )
};
const payload = application.payload;

function directFence(route) {
  return {
    spot: { spotId: route.targetSpotId, generation: route.objectGeneration },
    targetNodeRid: route.targetNodeRid,
    targetNodeGeneration: route.targetNodeGeneration,
    authorityOwnerGeneration: route.authorityOwnerGeneration,
    ownerLeaseGeneration: route.leaseGeneration,
    storeVersion: route.storeVersion
  };
}

function readyParts(route = source) {
  return [
    encodeInstanceSpotHeader(
      route,
      original.generation,
      original.rid,
      'caller-spot',
      'send',
      { high: 0n, low: 0n },
      undefined,
      metadata,
      false,
      application
    ),
    payload
  ];
}

function followParts(route, hop, followApplication = application) {
  return encodeInstanceSpotFollow(
    { sourceNodeRid: original.rid, sourceNodeGeneration: original.generation },
    directFence(route),
    hop,
    followApplication
  );
}

function fixture(t, route) {
  const sent = [];
  const diagnostics = [];
  const protocolErrors = [];
  const queue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration({}, () => 1n));
  const { runtime: raw } = rawMeshFixture({
    descriptor: serviceNodeDescriptor('receive-fixture', {
      lifecycleGeneration: route.targetNodeGeneration
    }),
    applicationJobQueue: queue,
    onProtocolError: (error) => protocolErrors.push(error)
  });
  t.mock.method(raw, 'sendApplication', (rid, parts, generation) => {
    sent.push({ rid, generation, parts: parts.map((part) => Buffer.from(part)) });
    return true;
  });
  t.mock.method(raw, 'sendService', (rid, parts) => {
    sent.push({ rid, parts });
    return true;
  });
  const runtime = new ServiceStatefulRuntime(raw, route.targetNodeRid, route.targetNodeGeneration);
  const backend = new ZLinkNodeRawMeshBackend(
    'mesh',
    route.targetNodeRid,
    {},
    queue,
    undefined,
    undefined,
    undefined,
    { raw, stateful: runtime }
  );
  runtime.restoreSpotAuthority(
    route.targetSpotId,
    'instance_spot',
    'room',
    route.objectGeneration,
    route.authorityOwnerGeneration
  );
  runtime.registerInstanceIntent('room', route);
  runtime.setDispatchErrorReporter(
    { captureEnabled: () => true, report: (diagnostic) => diagnostics.push(diagnostic) },
    'mesh'
  );
  t.after(() => {
    runtime.close();
    raw.close();
  });
  return {
    sent,
    backend,
    queue,
    raw,
    runtime,
    pending: () => raw.mailbox.pendingMessages('application'),
    diagnostics,
    protocolErrors,
    async receive(parts, peer, options = {}) {
      const now = performance.now();
      const received = {
        sourceRid: peer.rid,
        sourceRoute: Buffer.from(peer.rid),
        routeGeneration: 1n,
        parts: serviceRecord(parts),
        ...(options.requestSequence === undefined
          ? {}
          : { requestSeq: options.requestSequence }),
        ...(options.onReply === undefined ? {} : { reply: options.onReply }),
        close() {
          options.onRecordClosed?.();
        }
      };
      admitRawMeshPeer(raw, serviceNodeDescriptor(peer.rid, {
        lifecycleGeneration: peer.generation
      }), received.routeGeneration, now);
      const permit = await queue.acquire(undefined, 'remote');
      options.onPermit?.(permit);
      const owner = ApplicationIngressRecordOwner.create(
        queue,
        permit,
        received,
        0
      );
      try {
        return await raw.processReceived(received, now, owner);
      } finally {
        owner.close();
      }
    },
    seal() {
      const seal = runtime.sealSpotMessageFollowIngress(directFence(route));
      assert.ok(seal);
      return seal;
    },
    async relocate(next, duration = 30_000, seal = this.seal()) {
      const fence = directFence(route);
      assert.equal(
        await runtime.commitSpotMessageFollowIngress(
          seal,
          next && { ...directFence(next), ownerId: next.ownerId },
          duration
        ),
        true
      );
      assert.equal(runtime.registry.closeSpot(fence.spot), true);
    }
  };
}

function observedIngress(queue, requestSequence) {
  const observation = { replies: 0, releases: 0, recordCloses: 0 };
  let resolveReply;
  const replyObserved = new Promise((resolve) => { resolveReply = resolve; });
  const options = {
    requestSequence,
    onPermit(permit) {
      const release = permit.releaseAfterInternalProcessing.bind(permit);
      permit.releaseAfterInternalProcessing = () => {
        const wasReleased = permit.isReleased;
        release();
        if (!wasReleased && permit.isReleased) observation.releases += 1;
      };
    },
    onReply(replyParts) {
      observation.replies += 1;
      assert.equal(queue.snapshot().permitsInUse, 0n, 'permit is released before the reply');
      resolveReply(replyParts);
    },
    onRecordClosed() {
      observation.recordCloses += 1;
    }
  };
  return { options, observation, replyObserved };
}

test('RouteMesh Follow holds an ingress permit until terminal cleanup', async (t) => {
  const current = fixture(t, source);
  const seal = current.seal();
  const observed = observedIngress(current.queue, undefined);
  assert.equal(
    await current.receive(readyParts(), original, observed.options),
    'application'
  );
  // A held message keeps the permit it arrived with, and the queue does not count it as waiting.
  assert.deepEqual(
    [observed.observation.replies, observed.observation.releases, observed.observation.recordCloses],
    [0, 0, 0]
  );

  assert.equal(await current.runtime.commitSpotMessageFollowIngress(seal, null, 0), true);
  assert.deepEqual(
    [observed.observation.replies, observed.observation.releases, observed.observation.recordCloses],
    [0, 1, 1]
  );
});

test('temporary Actor rejection releases before its reply once', async (t) => {
  const current = fixture(t, source);
  const actorFence = {
    actor: { nodeRid: source.targetNodeRid, actorId: 'actor', generation: 1n },
    targetNodeGeneration: source.targetNodeGeneration,
    authorityOwnerGeneration: source.authorityOwnerGeneration,
    ownerLeaseGeneration: source.leaseGeneration
  };
  current.runtime.setRelocationRequestAdmission((request) =>
    request.kind === 'actor'
      ? {
          kind: 'actor',
          route: (...args) => {
            args[4](new Error('terminal'));
            return true;
          }
        }
      : undefined
  );
  const parts = [
    encodeActorHeader(
      'actorRequest',
      actorFence,
      2n,
      undefined,
      undefined,
      { high: 0n, low: 2n },
      0,
      application
    ),
    payload
  ];
  const observed = observedIngress(current.queue, 2n);
  await current.receive(parts, original, observed.options);
  await observed.replyObserved;
  assert.deepEqual(
    [observed.observation.replies, observed.observation.releases, observed.observation.recordCloses],
    [1, 1, 1]
  );
});

test('stale direct Spot request releases before its reply once', async (t) => {
  const current = fixture(t, source);
  const staleFence = {
    ...directFence(source),
    targetNodeGeneration: source.targetNodeGeneration + 1n
  };
  const parts = [
    encodeSpotHeader('spotRequest', 'caller-spot', staleFence, 3n, undefined, 0, application),
    payload
  ];
  const observed = observedIngress(current.queue, 3n);
  await current.receive(parts, original, observed.options);
  await observed.replyObserved;
  assert.deepEqual(
    [observed.observation.replies, observed.observation.releases, observed.observation.recordCloses],
    [1, 1, 1]
  );
});

test('Spot confirmation rejection releases the queued lease before its reply once', async (t) => {
  const current = fixture(t, source);
  current.runtime.setRelocationRequestAdmission(() => ({
    kind: 'spot',
    activation: {},
    confirm: async () => 'stale'
  }));
  const parts = [
    encodeSpotHeader(
      'spotRequest',
      'caller-spot',
      directFence(source),
      4n,
      undefined,
      0,
      application
    ),
    payload
  ];
  const observed = observedIngress(current.queue, 4n);
  assert.equal(await current.receive(parts, original, observed.options), 'application');
  await observed.replyObserved;
  assert.deepEqual(
    [observed.observation.replies, observed.observation.releases, observed.observation.recordCloses],
    [1, 1, 1]
  );
});

const previousPeer = { rid: source.targetNodeRid, generation: source.targetNodeGeneration };

test('Ready Instance one-way reaches the new owner with its original sender and no completion', async (t) => {
  const previous = fixture(t, source);
  const current = fixture(t, target);
  await previous.relocate(target);

  await previous.receive(readyParts(), original);
  assert.equal(previous.sent.length, 1, 'previous owner must relay the Ready one-way');
  assert.equal(previous.sent[0].rid, target.targetNodeRid);
  assert.equal(previous.sent[0].generation, target.targetNodeGeneration);
  const { parts } = previous.sent[0];
  assert.equal(decodeRouteMeshIngress(parts, false).command, M6bServiceWireCommand.instanceSpotFollow);
  const follow = decodeRouteMeshIngress(parts, false).wire.instanceSpotFollow;
  assert.equal(Object.hasOwn(follow, 'operation'), false);
  assert.equal(Object.hasOwn(follow, 'replyRoute'), false);
  assert.equal(follow.sourceNodeGeneration, original.generation);
  assert.equal(follow.messageFollowHopCount, 1);
  assert.deepEqual(follow.metadata, { items: [{ key: 'trace', value: 'follow' }] });
  assert.deepEqual(parts.slice(1), [payload]);
  assert.equal(await current.receive(parts, previousPeer), 'application');
  assert.equal(previous.pending(), 0);
  assert.equal(current.pending(), 1);
  const handled = [];
  class Room {}
  class Notice {
    handle(_room, message) {
      handled.push(message);
    }
  }
  const manager = new DefaultZLinkSpotManager({
    detachedTaskRunner: new ZLinkRuntimeTaskRunner(
      new ZLinkRuntimeTaskErrorSink(),
      new AbortController().signal
    ),
    spotFactories: [],
    instanceSpotFactories: new Map([['mesh', new Map([['room', Room]])]]),
    spotPacketHandlers: [{ spotType: Room, handlerType: Notice, packetName: 'Notice' }],
    instanceSpotApplicationTargetProvider: () => ({
      stableType: 'room',
      objectGeneration: target.objectGeneration
    })
  });
  const ready = current.backend.createReadyBatch(1);
  const batch = current.backend.createReceiveBatch(1, 2);
  const [owner] = current.backend.drainReady(ReadyDomain.Application, ready).records;
  const claim = ready.takeClaim(0);
  const [record] = claim.recvBatch(batch).records;
  try {
    assert.equal(record.kind, ReceiveKind.InstanceSpotActivation);
    assert.equal(record.sourceNodeRid, original.rid);
    assert.equal(record.activationRecord.sourceNodeGeneration, original.generation);
    assert.equal(record.sourceSpotId, 'caller-spot');
    assert.deepEqual(record.applicationMetadata, metadata);
    assert.deepEqual(record.operationId, { high: 0n, low: 0n });
    await manager.dispatchMeshInstance('mesh', owner, record);
    assert.deepEqual(handled, [{ test: true }]);
  } finally {
    for (const part of record.parts) part.close();
    record.releaseRetainedIngress();
    claim.release();
    batch.close();
    ready.close();
    await manager.close('mesh', target.targetSpotId);
  }
  assert.equal(previous.diagnostics.length + current.diagnostics.length, 0);
});

test('Ready one-ways held during relocation keep operation zero and send only command 55', async (t) => {
  const previous = fixture(t, source);
  const current = fixture(t, target);
  const seal = previous.seal();

  assert.equal(await previous.receive(readyParts(), original), 'application');
  assert.equal(await previous.receive(readyParts(), original), 'application');
  assert.equal(previous.sent.length, 0);
  await previous.relocate(target, 30_000, seal);

  assert.deepEqual(
    previous.sent.map(({ parts }) => decodeRouteMeshIngress(parts, false).command),
    [M6bServiceWireCommand.instanceSpotFollow, M6bServiceWireCommand.instanceSpotFollow]
  );
  for (const { parts } of previous.sent) {
    const follow = decodeRouteMeshIngress(parts, false).wire.instanceSpotFollow;
    assert.equal(Object.hasOwn(follow, 'operation'), false);
    assert.equal(Object.hasOwn(follow, 'replyRoute'), false);
    assert.deepEqual(follow.sourceNodeRid, Buffer.from(original.rid));
    assert.equal(follow.sourceNodeGeneration, original.generation);
    assert.equal(follow.sourceSpotId, 'caller-spot');
    assert.deepEqual(follow.metadata, { items: [{ key: 'trace', value: 'follow' }] });
  assert.deepEqual(parts.slice(1), [payload]);
    assert.equal(await current.receive(parts, previousPeer), 'application');
  }
  assert.equal(current.pending(), 2);
});

test('a held Ready one-way drops once when commit retains no Follow route', async (t) => {
  const previous = fixture(t, source);
  const seal = previous.seal();

  assert.equal(await previous.receive(readyParts(), original), 'application');
  await previous.relocate(null, 0, seal);

  assert.equal(previous.sent.length, 0);
  assert.equal(previous.pending(), 0);
  assert.equal(previous.diagnostics.length, 1);
  assert.equal(previous.diagnostics[0].sourceRid, original.rid);
  assert.equal(previous.diagnostics[0].action, 'drop');
});

test(
  'committed Instance Spot admits Follow before target publication',
  { timeout: 30_000 },
  committedInstanceSendScenario('follow')
);

test(
  'pending Follow confirmation allows the next record on the same connection',
  { timeout: 30_000 },
  committedInstanceSendScenario('pending-follow')
);

test(
  'committed Instance Spot admits direct command 39 before target publication',
  { timeout: 30_000 },
  committedInstanceSendScenario('direct')
);

function committedInstanceSendScenario(scenario) {
  return async (t) => {
    const hostClock = fixedRidHostClock(t);
    const wait = (operation) => awaitWithAbort(Promise.resolve(operation), t.signal);
    const direct = scenario === 'direct';
    const holdConfirmation = scenario === 'pending-follow';
    const mesh = direct
      ? 'instance-direct-barrier'
      : holdConfirmation
        ? 'instance-follow-pending'
        : 'instance-follow-barrier';
    const spotId = 'room';
    const callerRid = 'follow-caller';
    const key = encodeAuthorityKey('instance_spot', spotId);
    const locationStore = createEmptyInMemoryLocationStoreForTesting();
    const committed = deferred();
    const publish = deferred();
    const created = deferred();
    const delivered = deferred();
    const nextSpotCreated = deferred();
    const nextRecordDelivered = deferred();
    const handled = { previous: [], target: [] };
    const apps = [];
    let moving;
    t.after(async () => {
      publish.resolve();
      const errors = [];
      try {
        if (moving !== undefined) await wait(moving);
      } catch (error) {
        errors.push(error);
      }
      for (const app of apps.reverse()) {
        try {
          await app.close();
        } catch (error) {
          errors.push(error);
        }
      }
      if (errors.length === 1) throw errors[0];
      if (errors.length > 1)
        throw new AggregateError(errors, 'Instance Spot scenario cleanup failed.');
    });

    async function start(rid) {
      const builder = nest
        .zlinkFramework()
        .addLocationStore(locationStore);
      builder.configureDispatch().messageFlow('normal');
      builder.configureLocations().pollingIntervalMs(20).ownerLeaseFencingMarginMs(1_100);
      const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(rid);
      route.channel(mesh).server();
      class App {}
      class Room {}
      class NoticeHandler {
        handle(_spot, notice) {
          if (notice.marker === 'create') {
            created.resolve();
            return;
          }
          if (notice.marker === 'create-next') {
            nextSpotCreated.resolve();
            return;
          }
          if (notice.marker === 'next') {
            nextRecordDelivered.resolve();
            return;
          }
          handled[rid].push(notice);
          if (rid === 'target') delivered.resolve();
        }
      }
      if (rid === callerRid) route.objects().client();
      else {
        Injectable()(Room);
        Injectable()(NoticeHandler);
        nest.zlinkSpotPacketHandler({ spot: () => Room, packetName: 'Notice' })(NoticeHandler);
        route
          .objects()
          .server()
          .addInstanceSpotFactory('room', Room, (factory) => factory.recreateOnRelocation());
      }
      Module({
        imports: [nest.ZLinkModule.forRoot(builder.build())],
        providers: rid === callerRid ? [] : [Room, NoticeHandler]
      })(App);
      const app = await NestFactory.createApplicationContext(App, {
        logger: false,
        abortOnError: false
      });
      apps.push(app);
      const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
      await finishFixedRidHostStartup(
        host,
        hostClock,
        framework.ZLinkFrameworkRuntimeState.Preparing
      );
      const node = host.spotNodeRuntime.meshNode(mesh);
      const query = app.get(nest.ZLINK_LOCATION_RUNTIME_QUERY);
      while (!t.signal.aborted) {
        const descriptor = (await query.listMeshNodeDescriptors(mesh)).items.find(
          (item) => String(item.rid) === rid && item.state === 1
        );
        if (descriptor !== undefined) return { app, host, node, rid };
        await delay(10, undefined, { signal: t.signal });
      }
      t.signal.throwIfAborted();
    }

    function snapshotRoute(snapshot, targetSpotId = spotId) {
      assert.equal(snapshot.kind, 'snapshot');
      return {
        targetSpotId,
        targetNodeRid: String(snapshot.allocation.descriptor.rid),
        targetNodeGeneration: snapshot.allocation.descriptorLifecycleGeneration,
        objectGeneration: snapshot.objectGeneration,
        authorityOwnerGeneration: snapshot.authorityOwnerGeneration,
        leaseGeneration: snapshot.ownerLeaseGeneration,
        ownerId: snapshot.ownerId,
        storeVersion: snapshot.storeVersion.value
      };
    }

    const drops = () =>
      telemetry.records.filter(
        (record) =>
          record.eventId === 'zlink.dispatch_error' &&
          record.meshName === mesh &&
          record.spotId === spotId &&
          record.action === 'drop'
      );
    await wait(telemetry.observed());
    const previous = await start('previous');
    class Notice {
      constructor(marker) {
        this.marker = marker;
      }
    }
    await previous.app
      .get(nest.ZLINK_SPOT_OUTBOUND)
      .sendToSpot(spotId, new Notice('create'))
      .instanceSpot('room')
      .inMesh(mesh)
      .submit();
    await wait(created.promise);
    const runtime = previous.host.serviceRelocation;
    const oldRoute = snapshotRoute(await runtime.options.locationStore().readAuthority(key));
    assert.equal(oldRoute.targetNodeRid, previous.rid);
    const current = await start('target');
    const callerPeer = direct ? current : previous;
    const caller = await start(callerRid);
    let nextRoute;
    if (holdConfirmation) {
      const nextSpotId = 'next-room';
      await current.app
        .get(nest.ZLINK_SPOT_OUTBOUND)
        .sendToSpot(nextSpotId, new Notice('create-next'))
        .instanceSpot('room')
        .inMesh(mesh)
        .submit();
      await wait(nextSpotCreated.promise);
      const nextKey = encodeAuthorityKey('instance_spot', nextSpotId);
      const store = current.host.serviceRelocation.options.locationStore();
      nextRoute = snapshotRoute(await store.readAuthority(nextKey), nextSpotId);
    }
    while (
      !previous.node.stateful.raw.isPeerRouteReady(current.rid) ||
      !current.node.stateful.raw.isPeerRouteReady(previous.rid) ||
      !caller.node.stateful.raw.isPeerRouteReady(callerPeer.rid)
    ) {
      await delay(10, undefined, { signal: t.signal });
    }

    const targetRuntime = current.host.serviceRelocation;
    const targetStore = targetRuntime.options.locationStore();
    if (direct) {
      const commitAggregate = targetStore.commitAggregate.bind(targetStore);
      t.mock.method(
        targetStore,
        'commitAggregate',
        async (fence, signal, attemptGeneration, primaryKey) => {
          const result = await commitAggregate(fence, signal, attemptGeneration, primaryKey);
          if (primaryKey?.value === key.value && result.kind === 'committed') {
            const [stage] = targetRuntime.targetStages.values();
            committed.resolve(stage);
            // The source can read committed authority while the target awaits this response.
            await publish.promise;
          }
          return result;
        }
      );
    } else {
      const progress = targetRuntime.targetProgress.bind(targetRuntime);
      t.mock.method(targetRuntime, 'targetProgress', async (stage, authority, phase, signal) => {
        if (phase === 'activating' && stage.staging.hidden.has(key.value)) {
          committed.resolve(stage);
          await publish.promise;
        }
        return progress(stage, authority, phase, signal);
      });
    }

    const validIngress = deferred();
    const invalidIngress = deferred();
    let submission = validIngress;
    const ingress = current.node.stateful.ingress.bind(current.node.stateful);
    t.mock.method(current.node.stateful, 'ingress', async (record) => {
      const result = await ingress(record);
      if (direct) {
        if (record.sourceRoutingId === caller.rid) {
          submission.resolve({ command: record.command, result });
        }
      } else if (record.command === M6bServiceWireCommand.instanceSpotFollow) {
        const follow = record.wire.instanceSpotFollow;
        const receipt =
          Buffer.from(follow.sourceNodeRid).toString() === caller.rid
            ? validIngress
            : invalidIngress;
        receipt.resolve(result);
      }
      return result;
    });

    moving = previous.host.relocate({
      mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
      deadlineMs: 15_000
    });
    let validResult;
    let validDrops;
    let stage;
    let stagedSerial;
    const stagedAdmission = deferred();
    const marker = direct ? 'direct' : 'follow';
    const releaseRead = deferred();
    try {
      stage = await wait(
        Promise.race([
          committed.promise,
          moving.then((result) => {
            if (!direct) {
              assert.equal(result.outcome, framework.ZLinkFrameworkRelocationOutcome.Relocated);
            }
            return committed.promise;
          })
        ])
      );
      const snapshot = await wait(targetStore.readAuthority(key));
      const newRoute = snapshotRoute(snapshot);
      assert.equal(snapshot.relocation.phase, 'committed');
      assert.equal(newRoute.targetNodeRid, current.rid);
      assert.equal(newRoute.objectGeneration, oldRoute.objectGeneration);
      if (!direct) {
        assert.equal(
          (await wait(moving)).outcome,
          framework.ZLinkFrameworkRelocationOutcome.Relocated
        );
      }

      if (direct) {
        assert.equal(targetRuntime.targetStages.size, 1);
        assert.equal(
          stage.phase,
          'finalizing',
          'the target must still be waiting for the Store response'
        );
        stagedSerial = stage.staging.hidden.get(key.value).activation.serial;
        const executeRelocationRequest = stagedSerial.executeRelocationRequest.bind(stagedSerial);
        t.mock.method(
          stagedSerial,
          'executeRelocationRequest',
          (operation, workOptions, admission) => {
            const completion = executeRelocationRequest(operation, workOptions, admission);
            stagedAdmission.resolve(admission.confirmed);
            return completion;
          }
        );
      }

      const readStarted = deferred();
      if (holdConfirmation) {
        const store = targetRuntime.options.locationStore();
        const readAuthority = store.readAuthority.bind(store);
        t.mock.method(store, 'readAuthority', async (authorityKey, signal) => {
          if (authorityKey.value === key.value) {
            readStarted.resolve();
            await releaseRead.promise;
          }
          return readAuthority(authorityKey, signal);
        });
      }

      assert.equal(
        await wait(
          caller.node.sendToInstanceSpot(
            direct ? newRoute : oldRoute,
            encodeChannelEnvelopeParts(3, mesh, 'Notice', new Notice(marker))
          )
        ),
        SubmitResult.Ok
      );
      if (holdConfirmation) {
        await wait(readStarted.promise);
        assert.equal(
          await wait(
            previous.node.sendToInstanceSpot(
              nextRoute,
              encodeChannelEnvelopeParts(3, mesh, 'Notice', new Notice('next'))
            )
          ),
          SubmitResult.Ok
        );
        const timeout = new AbortController();
        try {
          await wait(
            Promise.race([
              nextRecordDelivered.promise,
              delay(2_000, undefined, { signal: timeout.signal }).then(() =>
                assert.fail(
                  'the next record did not dispatch while Follow confirmation was pending'
                )
              )
            ])
          );
          assert.deepEqual(
            handled,
            { previous: [], target: [] },
            'Follow must wait for publication'
          );
        } finally {
          timeout.abort();
          releaseRead.resolve();
        }
      }
      if (direct) {
        const receipt = await wait(validIngress.promise);
        assert.equal(receipt.command, M6bServiceWireCommand.instanceSpot);
        assert.equal(receipt.result, 'application', 'command 39 must be accepted during staging');
        validResult = receipt.result;
        assert.equal(
          await wait(stagedAdmission.promise),
          true,
          'the staged Spot must confirm command 39'
        );
        assert.deepEqual(
          handled,
          { previous: [], target: [] },
          'handlers must wait for publication'
        );
      } else {
        validResult = await wait(validIngress.promise);
      }
      await wait(telemetry.observed());
      validDrops = drops().length;

      const wrongRoute = {
        ...newRoute,
        authorityOwnerGeneration: newRoute.authorityOwnerGeneration + 1n
      };
      const wrongPayload = encodeChannelEnvelopeParts(3, mesh, 'Notice', new Notice('wrong-fence'));
      if (direct) {
        submission = invalidIngress;
        assert.equal(
          await wait(caller.node.sendToInstanceSpot(wrongRoute, wrongPayload)),
          SubmitResult.Ok
        );
        assert.equal(
          (await wait(invalidIngress.promise)).command,
          M6bServiceWireCommand.instanceSpot
        );
      } else {
        assert.equal(
          await wait(
            previous.node.stateful.raw.sendApplication(
              current.rid,
              followParts(wrongRoute, 1, {
                ...application,
                payload: encodeMultipartPayload(wrongPayload)
              }),
              newRoute.targetNodeGeneration
            )
          ),
          true
        );
        await wait(invalidIngress.promise);
      }
      assert.deepEqual(handled, { previous: [], target: [] }, 'handlers must wait for publication');
    } finally {
      releaseRead.resolve();
      publish.resolve();
    }

    if (direct) {
      assert.equal(
        (await wait(moving)).outcome,
        framework.ZLinkFrameworkRelocationOutcome.Relocated
      );
    }
    if (stage.finalize !== undefined) await wait(stage.finalize);
    if (validResult === 'application' || validResult === 'infrastructure')
      await wait(delivered.promise);
    if (stagedSerial !== undefined) await wait(stagedSerial.whenIdle());
    await wait(telemetry.observed());
    assert.deepEqual(
      { previous: handled.previous, target: handled.target, drops: validDrops },
      { previous: [], target: [{ marker }], drops: 0 }
    );
    assert.equal(drops().length, 1, 'wrong target generation must produce one drop');
    assert.equal(drops()[0].reason, 'stale_target');
    assert.equal(drops()[0].sourceRid, direct ? caller.rid : original.rid);
  };
}

test('invalid Ready Follow routes drop once without handler admission', async (t) => {
  for (const scenario of [
    'missing',
    'expired',
    'hop limit',
    'loop',
    'old source generation',
    'old target generation'
  ]) {
    await t.test(scenario, async (t) => {
      const previous = fixture(t, source);
      const current = fixture(t, target);
      let receiver = previous;
      let peer = original;
      let parts = readyParts();
      if (scenario === 'missing') {
        await previous.relocate(null);
      } else if (scenario === 'expired') {
        await previous.relocate(target, 1);
        await new Promise((resolve) => setTimeout(resolve, 10));
      } else if (scenario === 'hop limit') {
        await previous.relocate(target);
        parts = followParts(source, 8);
        peer = previousPeer;
      } else if (scenario === 'loop') {
        await previous.relocate(target);
        const loop = { ...source, authorityOwnerGeneration: target.authorityOwnerGeneration + 1n };
        await current.relocate(loop);
        await previous.receive(followParts(source, 1), original);
        assert.equal(previous.sent.length, 1);
        await current.receive(previous.sent.pop().parts, previousPeer);
        assert.equal(current.sent.length, 1);
        parts = current.sent.pop().parts;
        peer = { rid: target.targetNodeRid, generation: target.targetNodeGeneration };
      } else if (scenario === 'old source generation') {
        await previous.relocate(target);
        parts = readyParts({ ...source, objectGeneration: source.objectGeneration - 1n });
      } else {
        receiver = current;
        parts = followParts({ ...target, objectGeneration: target.objectGeneration - 1n }, 1);
        peer = previousPeer;
      }
      assert.equal(await receiver.receive(parts, peer), 'dropped');
      assert.equal(receiver.diagnostics.length, 1);
      assert.equal(receiver.diagnostics[0].sourceRid, original.rid);
      assert.equal(previous.pending() + current.pending(), 0);
      assert.equal(previous.sent.length + current.sent.length, 0);
    });
  }
});

test('service ingress rejects invalid Follow hops and reserved commands', async (t) => {
  const current = fixture(t, target);
  for (const hop of [0, 9]) {
    const parts = followParts(target, hop);
    assert.throws(() => decodeRouteMeshIngress(parts, false), /messageFollowHopCount/);
    assert.equal(await current.receive(parts, previousPeer), 'protocolError');
  }
  for (const command of [56, 255]) {
    const head = Writer.create().uint32((command << 3) | 2).bytes(Buffer.alloc(0)).finish();
    assert.equal(await current.receive([head, payload], previousPeer), 'protocolError');
  }
  assert.equal(current.protocolErrors.length, 4);
  assert.ok(current.protocolErrors.every((error) => !error.request && !error.replied));
  assert.equal(current.pending(), 0);
  assert.equal(current.diagnostics.length, 0);
  assert.equal(current.sent.length, 0);
});
