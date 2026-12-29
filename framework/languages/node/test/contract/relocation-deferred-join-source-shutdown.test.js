'use strict';

const { observeDiagnosticSubmissions } = require('./helpers/diagnostic-submissions.cjs');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setImmediate: nextTurn } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { MeterProvider, MetricReader } = require('@opentelemetry/sdk-metrics');
const { Message } = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  opaqueRecordPreimage
} = require('../../packages/framework/dist/runtime/locations/opaque-record-key');
const {
  encodeStreamHeader,
  ZLinkStreamMessageKind,
  ZLinkStreamCodec,
  ZLinkStreamHeaderFlags
} = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  ServiceCapturedObjectRelocation
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-object-owner');
const nest = require('../../packages/nestjs/dist');
const deferred = require('./helpers/deferred.cjs');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../helpers/fixed-rid-host-clock');
const telemetry = require('./helpers/telemetry-log-capture');

test.after(() => telemetry.close());

class RelocationMetricReader extends MetricReader {
  async onShutdown() {}
}

for (const [name, holdPreserve, holdInitialRead = false, restore = false] of [
  [
    'source releases the failed Join before restoring the Actor for another deferred Join',
    false,
    false,
    true
  ],
  [
    'remote Deferred Join reports Unavailable to an unsettled source Actor at the stop deadline',
    false
  ],
  ['public shutdown completes remote Deferred Join while its Preserve write is pending', true],
  [
    'public shutdown cancels a source authority read submitted before the stop deadline',
    false,
    true
  ]
]) {
  test(name, { timeout: 15_000 }, async (t) => {
    await telemetry.observed();
    telemetry.reset();
    const metricReader = new RelocationMetricReader();
    const meterProvider = new MeterProvider({ readers: [metricReader] });
    const clock = fixedRidHostClock(t);
    const mesh = 'join-stop-' + randomUUID();
    const actorId = 'player';
    const roomId = 'target-room';
    let destination = roomId;
    const key = encodeAuthorityKey('actor', actorId);
    const provider = new ZLinkInMemoryProviderLocationStore();
    const settlementStarted = deferred();
    const releaseSettlement = deferred();
    const settlementFinished = deferred();
    const preserveSubmitted = deferred();
    const releasePreserve = deferred();
    const initialReadSubmitted = deferred();
    const releaseInitialRead = deferred();
    const targetJoined = deferred();
    const sourceJoined = deferred();
    const completions = [];
    const apps = [];
    t.after(async () => {
      releaseSettlement.resolve();
      releasePreserve.resolve();
      releaseInitialRead.resolve();
      try {
        for (const app of apps.reverse()) await app.close();
      } finally {
        await meterProvider.shutdown();
      }
    });

    class Player {
      constructor(context, role) {
        this.context = context;
        this.role = role;
      }

      onJoinCompleted(completion) {
        completions.push({ role: this.role, completion });
        if (this.role === 'target') targetJoined.resolve({ actor: this, completion });
        else sourceJoined.resolve(completion);
      }
    }
    class Factory {
      constructor(role) {
        this.role = role;
      }

      async create(context) {
        return new Player(context, this.role);
      }
    }
    class Entry {
      onCreateActor() {
        return { accepted: true };
      }

      onJoinedActor() {}

      onLeaveActor() {}
    }
    class Room {
      onCreate() {
        return { accepted: true };
      }

      onActorJoin() {
        return { accepted: true };
      }

      onJoinedActor() {}

      onLeaveActor() {}
    }
    class Move {
      handle(_spot, actor) {
        actor.context.joinSpot(destination).defer();
        return { queued: true };
      }
    }
    for (const Type of [Entry, Room, Move]) Injectable()(Type);
    nest.zlinkEntrySpotActorRequestHandler({
      actor: () => Player,
      entrySpot: () => Entry,
      packetName: 'Move'
    })(Move);

    async function start(role) {
      const builder = nest.zlinkFramework().addLocationStore(provider);
      if (role === 'source') builder.options({ metrics: { meterProvider } });
      builder.configureDispatch().messageFlow('normal');
      builder.configureLocations().ownerLeaseFencingMarginMs(1_100).pollingIntervalMs(20);
      const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0').routingId(role);
      route.channel(mesh).server();
      const objects = route.objects().server();
      objects.addEntrySpot(Entry, 'Player');
      objects.addActorFactory('Player', Factory, (factory) => factory.recreateOnRelocation());
      if (role === 'target') {
        objects.addSpotFactory('Room', Room, (factory) => factory.disableRelocation());
      }
      class App {}
      Module({
        imports: [nest.ZLinkModule.forRoot(builder.build())],
        providers: [Entry, Room, Move, { provide: Factory, useValue: new Factory(role) }]
      })(App);
      const app = await NestFactory.createApplicationContext(App, {
        logger: false,
        abortOnError: false
      });
      apps.push(app);
      const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
      await finishFixedRidHostStartup(host, clock, framework.ZLinkFrameworkRuntimeState.Preparing);
      assert.equal(host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
      return {
        app,
        host,
        actors: app.get(nest.ZLINK_ACTOR_MANAGER)
      };
    }

    const source = await start('source');
    const created = await source.actors.getOrCreate(actorId, 'Player').inMesh(mesh).submit();
    assert.equal(created.status, 'created');
    const target = await start('target');
    for (const { app } of [source, target]) {
      for await (const snapshot of app
        .get(nest.ZLINK_ROUTE_MESH_RUNTIME)
        .observe(mesh, 64, t.signal)) {
        if (snapshot.status.isReady && snapshot.status.readyPeerCount === 1) break;
      }
    }
    const room = await target.app
      .get(nest.ZLINK_SPOT_MANAGER)
      .getOrCreate(roomId, 'Room')
      .inMesh(mesh)
      .submit();
    assert.equal(String(room.spot.nodeRid), 'target');

    const runtime = source.host.serviceRelocation;
    const relocate = t.mock.method(runtime, 'relocateActorJoin');
    const relocateSource = t.mock.method(runtime, 'relocateStandaloneActor');
    if (restore) {
      const secondRoom = 'second-room';
      await target.app
        .get(nest.ZLINK_SPOT_MANAGER)
        .getOrCreate(secondRoom, 'Room')
        .inMesh(mesh)
        .submit();
      const receiver = target.host.serviceRelocation;
      const releaseDiscard = deferred();
      const inventory = receiver.resolveTargetParticipantInventory.bind(receiver);
      t.mock.method(receiver, 'resolveTargetParticipantInventory', async (...args) => {
        const result = await inventory(...args);
        if (destination === secondRoom) nextTurn().then(releaseDiscard.resolve);
        return result;
      });
      const discard = receiver.discardTargetStage.bind(receiver);
      t.mock.method(receiver, 'discardTargetStage', async (...args) => {
        await releaseDiscard.promise;
        await discard(...args);
      });
      const submit = runtime.submitControlFrame.bind(runtime);
      t.mock.method(runtime, 'submitControlFrame', async (...args) => {
        if (args[3] === 'cutover' && destination === roomId) throw new Error('cutover unavailable');
        return submit(...args);
      });
      const state = source.host.actorManager.getState(actorId);
      const release = t.mock.method(state, 'endDeferredJoin');
      const prototype = ServiceCapturedObjectRelocation.prototype;
      const abort = prototype.abortSource;
      const restored = deferred();
      t.mock.method(prototype, 'abortSource', async function (...args) {
        const released = release.mock.calls.map(({ arguments: [id] }) => id);
        await abort.apply(this, args);
        restored.resolve(released);
      });
      const move = () =>
        source.app
          .get(nest.ZLINK_ACTOR_CLIENT)
          .requestToActor(actorId, {})
          .packetName('Move')
          .submit();
      assert.deepEqual(await move(), { queued: true });
      const failed = await sourceJoined.promise;
      assert.equal(failed.status, 'failed');
      assert.deepEqual(await restored.promise, [failed.operationId], 'release before abortSource');
      destination = secondRoom;
      assert.deepEqual(await move(), { queued: true });
      assert.equal((await targetJoined.promise).completion.status, 'accepted');
      return;
    }
    const settle = runtime.settleSourceAuthority.bind(runtime);
    t.mock.method(runtime, 'settleSourceAuthority', async (...args) => {
      try {
        return await settle(...args);
      } finally {
        settlementFinished.resolve();
      }
    });
    const readSettlement = runtime.readSourceSettlement.bind(runtime);
    t.mock.method(runtime, 'readSourceSettlement', async (...args) => {
      settlementStarted.resolve();
      await releaseSettlement.promise;
      return readSettlement(...args);
    });
    const store = runtime.options.locationStore();
    const read = store.readAuthority.bind(store);
    const sourceAuthority = await read(key);
    assert.equal(sourceAuthority.kind, 'snapshot');
    const postDeadlineStoreCalls = [];
    let stopDeadline;
    let sourceReadFailures = 0;
    let preserveSettled = false;
    let preserveSettledAtReturn;
    const readFailure = new Error('Source settlement Store read failed');
    let initialReadSignal;
    let initialReadSettled = false;
    let holdNextSourceRead = false;
    t.mock.method(store, 'readAuthority', async (authorityKey, signal) => {
      if (holdNextSourceRead && authorityKey.value === key.value) {
        holdNextSourceRead = false;
        initialReadSignal = signal;
        initialReadSubmitted.resolve();
        try {
          await new Promise((resolve, reject) => {
            signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
            releaseInitialRead.promise.then(resolve);
          });
          return sourceAuthority;
        } finally {
          initialReadSettled = true;
        }
      }
      if (authorityKey.value === key.value && stopDeadline !== undefined) {
        if (stopDeadline.aborted) postDeadlineStoreCalls.push('read');
        assert.equal(runtime.options.shutdownRequested().aborted, true);
        if (holdPreserve) return sourceAuthority;
        sourceReadFailures += 1;
        throw readFailure;
      }
      return read(authorityKey, signal);
    });
    const compareExchange = store.compareExchangeAuthority.bind(store);
    t.mock.method(
      store,
      'compareExchangeAuthority',
      async (authorityKey, version, change, signal) => {
        if (authorityKey.value === key.value && stopDeadline?.aborted) {
          postDeadlineStoreCalls.push('compareExchangeAuthority');
        } else if (
          holdPreserve &&
          authorityKey.value === key.value &&
          change.generationTransition === 'preserve' &&
          stopDeadline !== undefined
        ) {
          preserveSubmitted.resolve({ signal });
          try {
            // Store contract: the submitted CAS rejects when its signal aborts.
            await new Promise((resolve, reject) => {
              // Cancellation takes a Store round trip to take effect.
              const cancel = () => setTimeout(() => reject(signal.reason), 50);
              if (signal.aborted) cancel();
              else signal.addEventListener('abort', cancel, { once: true });
              releasePreserve.promise.then(resolve);
            });
            return { ...sourceAuthority, kind: 'stored', payload: change.payload };
          } finally {
            preserveSettled = true;
          }
        }
        return compareExchange(authorityKey, version, change, signal);
      }
    );
    const releaseAuthority = t.mock.method(runtime, 'releaseSourceAuthority');
    const rowKey = { value: opaqueRecordPreimage('authority', 'actor', actorId) };
    const readRow = provider.read.bind(provider);
    t.mock.method(provider, 'read', (requestedKey, ...args) => {
      if (requestedKey.value === rowKey.value && stopDeadline?.aborted) {
        postDeadlineStoreCalls.push('read');
      }
      return readRow(requestedKey, ...args);
    });
    const write = provider.write.bind(provider);
    t.mock.method(provider, 'write', (request, ...args) => {
      if (
        stopDeadline?.aborted &&
        request.mutations.some(({ key }) => key.value === rowKey.value)
      ) {
        postDeadlineStoreCalls.push('write');
      }
      return write(request, ...args);
    });

    assert.deepEqual(
      await source.app
        .get(nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(actorId, {})
        .packetName('Move')
        .submit(),
      { queued: true }
    );
    await Promise.race([
      settlementStarted.promise,
      sourceJoined.promise.then((completion) => {
        assert.fail(
          `Join completed before source settlement: ${require('node:util').inspect(completion)}`
        );
      })
    ]);
    const { actor: targetActor, completion: accepted } = await targetJoined.promise;
    assert.equal(accepted.status, 'accepted');
    assert.equal(String(accepted.actor.nodeRid), 'target');
    await target.host.serviceRelocation.drainTargetActorRelocation(targetActor);
    const targetAuthority = await read(key);
    assert.equal(targetAuthority.kind, 'snapshot');
    assert.equal(
      (
        await write({
          conditions: [{ kind: 'version', key: rowKey, expected: targetAuthority.storeVersion }],
          mutations: [{ kind: 'delete', key: rowKey }]
        })
      ).kind,
      'applied'
    );
    assert.equal((await read(key)).kind, 'missing');

    // Append after the cutover boundary, so the source still owns this backlog record.
    const handoff = source.host.actorHandoff;
    const parts = [
      Message.from(
        encodeStreamHeader({
          kind: ZLinkStreamMessageKind.Request,
          codec: ZLinkStreamCodec.Json,
          flags: ZLinkStreamHeaderFlags.None,
          requestSeq: 1n,
          name: 'Backlog',
          metadata: new Map()
        })
      ),
      Message.from('{}')
    ];
    const admitted = deferred();
    let backlogSettled = false;
    try {
      const captured = handoff.capture(
        'local',
        actorId,
        parts,
        true,
        undefined,
        created.actor,
        undefined,
        undefined,
        undefined,
        admitted.resolve
      );
      assert.ok(captured);
      const markSettled = () => {
        backlogSettled = true;
      };
      await Promise.race([admitted.promise, captured.then(markSettled, markSettled)]);
      assert.equal(
        backlogSettled,
        false,
        'backlog request must be admitted while settlement is held'
      );
    } finally {
      parts.forEach((part) => part.close());
    }

    const deadlineDiagnostics = [];
    const joinDiagnostics = [];
    const debug = process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
    process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = '1';
    const observeSubmissions = observeDiagnosticSubmissions(
      ({ marker, message, detail }) => {
        if (marker === '[zlink.runtime.relocation]' && message === 'shutdown_deadline_exceeded') {
          deadlineDiagnostics.push(detail);
        }
      },
      t.mock,
      (record, lease) => {
        if (
          lease === source.host.telemetryLease &&
          record.eventId === 'zlink.dispatch_error' &&
          record.packetName === 'JoinSpot'
        ) {
          joinDiagnostics.push(lease.retired);
        }
      }
    );
    let stopped;
    let completionsAtReturn;
    let preserveSignal;
    try {
      if (holdInitialRead) {
        holdNextSourceRead = true;
        releaseSettlement.resolve();
        await initialReadSubmitted.promise;
        assert.equal(
          runtime.options.shutdownDeadline(),
          undefined,
          'read must start before shutdown creates a deadline'
        );
      }
      const stopping = source.host.shutdown({ deadlineMs: 400 });
      stopDeadline = runtime.options.shutdownDeadline();
      assert.ok(stopDeadline);
      assert.equal(stopDeadline.aborted, false);
      if (!holdInitialRead) releaseSettlement.resolve();
      if (holdPreserve) {
        const submission = await Promise.race([
          preserveSubmitted.promise,
          stopping.then(() => undefined)
        ]);
        assert.ok(submission, 'Preserve must be submitted before public shutdown returns');
        assert.equal(stopDeadline.aborted, false, 'Preserve must be submitted before the deadline');
        preserveSignal = submission.signal;
      }
      stopped = await stopping;
      preserveSettledAtReturn = preserveSettled;
      completionsAtReturn = [...completions];
      t.diagnostic(
        `shutdown=${JSON.stringify(stopped)}; source callbacks at return=${completionsAtReturn.filter(({ role }) => role === 'source').length}`
      );
    } finally {
      releasePreserve.resolve();
      await settlementFinished.promise;
      await nextTurn();
      observeSubmissions.mock.restore();
      if (debug === undefined) delete process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
      else process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = debug;
    }

    assert.equal(stopped.outcome, framework.ZLinkFrameworkTerminationOutcome.ForceStopped);
    assert.equal(stopped.reason, framework.ZLinkFrameworkTerminationReason.DeadlineExceeded);
    assert.equal(stopDeadline.aborted, true);
    if (holdInitialRead) {
      assert.equal(initialReadSignal?.aborted, true, 'submitted read signal must be aborted');
      assert.equal(initialReadSettled, true, 'public shutdown must wait for the submitted read');
    }
    if (!holdPreserve && !holdInitialRead) {
      assert.ok(
        sourceReadFailures > 0,
        'source settlement must encounter Store failures during shutdown'
      );
    }
    assert.equal(relocate.mock.callCount(), 1);
    const profile = relocateSource.mock.calls[0].arguments[7];
    assert.equal(typeof profile.releaseClaim, 'function');
    assert.equal(profile.releaseClaim, relocate.mock.calls[0].arguments[0].releaseClaim);
    const [
      {
        arguments: [{ operationId, completionRequested }]
      }
    ] = relocate.mock.calls;
    assert.equal(completionRequested, true);
    assert.deepEqual(completionsAtReturn, [
      { role: 'target', completion: accepted },
      {
        role: 'source',
        completion: {
          status: 'failed',
          kind: framework.ZLinkFrameworkErrorKind.Unavailable,
          operationId
        }
      }
    ]);
    assert.deepEqual(completions, completionsAtReturn);
    if (holdPreserve) {
      assert.notEqual(
        preserveSignal,
        stopDeadline,
        'Preserve must receive the settlement-owned signal'
      );
      assert.equal(preserveSignal.aborted, true, 'Preserve signal must abort at the stop deadline');
      assert.equal(
        preserveSettledAtReturn,
        true,
        'public shutdown must return only after the submitted Preserve CAS settled'
      );
      assert.equal(
        releaseAuthority.mock.callCount(),
        0,
        'late Preserve must not restore the source'
      );
    }
    assert.deepEqual(joinDiagnostics, [false], 'Join diagnostic must be queued with a live lease');
    assert.ok(source.host.telemetryLease.retired);
    await telemetry.observed();
    const joinErrors = telemetry.records.filter(
      (record) => record.eventId === 'zlink.dispatch_error' && record.packetName === 'JoinSpot'
    );
    assert.equal(joinErrors.length, 1, 'expected one public JoinSpot stop-deadline diagnostic');
    assert.equal(joinErrors[0].actorId, actorId);
    assert.equal(
      joinErrors[0].errorMessage,
      'Relocation authority was unsettled at the host stop deadline.'
    );
    const { resourceMetrics, errors } = await metricReader.collect();
    assert.deepEqual(errors, []);
    const relocationTerminals = resourceMetrics.scopeMetrics
      .flatMap(({ metrics }) => metrics)
      .filter(({ descriptor }) => descriptor.name === 'zlink.relocation.completed')
      .flatMap(({ dataPoints }) => dataPoints)
      .filter(({ attributes }) => attributes.mesh_name === mesh);
    assert.deepEqual(
      relocationTerminals.map(({ value, attributes }) => ({ value, attributes })),
      [
        {
          value: 1,
          attributes: {
            mesh_name: mesh,
            object_kind: 'actor',
            policy: 'recreate',
            outcome: 'shutdown'
          }
        }
      ],
      'source Actor relocation must record exactly one shutdown terminal'
    );
    assert.deepEqual(postDeadlineStoreCalls, []);
    const backlog = handoff.snapshot(actorId);
    assert.equal(backlog.length, 1, 'source backlog must remain queued');
    assert.ok(backlog[0].source);
    assert.equal(backlogSettled, false, 'backlog request must keep its pending terminal');
    assert.equal((await readRow(rowKey)).kind, 'missing');
    assert.equal(deadlineDiagnostics.length, 1);
    assert.ok(
      deadlineDiagnostics[0].pendingSteps.every(
        ({ stage }) => stage !== 'owner_cleanup.spots' && stage !== 'transport_cleanup.spot_nodes'
      ),
      'Spot drain must not be pending at the stop deadline'
    );
    t.diagnostic(
      'source callbacks=1 (Failed/Unavailable), public JoinSpot deadline diagnostics=1 before lease retirement, post-deadline Store calls=0, backlog=1, Spot drain pending=0'
    );
    t.diagnostic('source relocation terminals=1 (shutdown)');
  });
}
