const { relocationInventoryStore } = require('./fixtures/relocation-authority-store');
const { actorAuthorityPayload } = require('./helpers/location-aggregate-fixture');
const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: turn } = require('node:timers/promises');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const { ZLinkHostServiceRelocationRuntime } = require('../../packages/framework/dist/internal');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  encodeAuthorityAggregate
} = require('../../packages/framework/dist/runtime/locations/authority-relocation-record');

for (const outcome of ['success', 'failure']) {
  test(`terminal progress follows admission before ${outcome} request delivery`, async () => {
    const fence = {
      nodeRid: '746172676574',
      nodeGeneration: 6n,
      ownerId: 'target-owner',
      ownerLeaseGeneration: 14n
    };
    const key = encodeAuthorityKey('actor', 'terminal');
    const events = [];
    let finish;
    const delivery = new Promise((resolve, reject) => {
      finish = outcome === 'success' ? resolve : reject;
    });
    let current = {
      kind: 'snapshot',
      ownerId: fence.ownerId,
      ownerLeaseGeneration: fence.ownerLeaseGeneration,
      storeVersion: { value: 'v1' },
      payload: Buffer.from('opaque'),
      relocation: {
        relocationId: '11111111-1111-1111-1111-111111111111',
        phase: 'committed',
        source: { ...fence, nodeRid: '736f75726365' },
        target: { ...fence, attemptGeneration: 1n },
        coordinator: { ...fence, expectedStoreVersion: 'source-v1' },
        sourceInventorySha256: '0'.repeat(64),
        applicationVersion: 1n
      },
      allocation: { objectKind: 'actor' }
    };
    const runtimeOptions = {
      locationStore: () => ({
        async readAuthority() {
          return current;
        },
        async compareExchangeAuthority(_key, expected, mutation) {
          assert.equal(expected.value, current.storeVersion.value);
          current = {
            ...current,
            relocation: mutation.relocation ?? undefined,
            storeVersion: { value: `${expected.value}:cas` }
          };
          const json = encodeAuthorityAggregate(undefined, current.relocation);
          events.push(json?.relocation?.phase ?? 'clear');
          assert.equal(json?.relocation?.aggregateGeneration, undefined);
          return { ...current, kind: 'stored' };
        }
      }),
      spotManager: () => undefined,
      actorTransfer: {}
    };
    const runtime = new ZLinkHostServiceRelocationRuntime(runtimeOptions);
    runtime.commitTargetReservation = async () => {
      events.push(current.relocation.phase);
      return current;
    };
    runtime.publishSessionRoutes = async () => {
      events.push('command44 submitted');
    };
    const stage = {
      phase: 'ready',
      lane: Promise.resolve(),
      cutoverReceived: true,
      boundaryRelay: [],
      offer: { prepareFingerprint: 'terminal', prepare: { target: fence } },
      staging: {
        primaryAuthorityKey: key,
        envelope: {
          aggregateId: current.relocation.relocationId,
          participants: [{ key: key.value }],
          memberships: []
        },
        hidden: new Map()
      },
      owner: {
        async publish() {
          events.push('publish');
        },
        async normalize() {
          await delivery;
          events.push('delivered');
        },
        async openAdmission() {
          events.push('open');
        }
      },
      releaseActivation() {},
      releaseJoinAdmission() {}
    };
    const finalized = runtime.finalizeTargetStage('mesh', 'terminal', stage);
    const settled = Promise.allSettled([finalized]);
    try {
      await turn();
      assert.deepEqual(events, [
        'committed',
        'activating',
        'publish',
        'activated',
        'command44 submitted',
        'open',
        'cleaning',
        'completed',
        'clear'
      ]);
      assert.equal(current.relocation, undefined);
    } finally {
      finish(outcome === 'failure' ? new Error('delivery failed') : undefined);
      const [result] = await settled;
      assert.equal(result.status, 'fulfilled');
    }
  });
}

for (const phase of ['preparing', 'captured', 'prepared']) {
  test(`source cleanup records Aborted before removing ${phase} progress`, async () => {
    const fence = {
      nodeRid: '736f75726365',
      nodeGeneration: 2n,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 3n
    };
    const key = encodeAuthorityKey('user_spot', 'aborted');
    const member = encodeAuthorityKey('actor', 'member');
    const phases = [];
    let current = {
      kind: 'snapshot',
      storeVersion: { value: 'prepared' },
      objectGeneration: 1n,
      authorityOwnerGeneration: 1n,
      ownerId: fence.ownerId,
      ownerLeaseGeneration: fence.ownerLeaseGeneration,
      allocation: {
        state: 'active',
        objectKind: 'user_spot',
        stableType: 'test',
        descriptor: { meshName: 'mesh', rid: 'source' },
        descriptorLifecycleGeneration: fence.nodeGeneration
      },
      payload: Buffer.from('opaque'),
      relocation: {
        relocationId: '11111111-1111-1111-1111-111111111111',
        phase,
        source: fence,
        target:
          phase === 'prepared'
            ? { ...fence, nodeRid: '746172676574', attemptGeneration: 1n }
            : null,
        coordinator: { ...fence, expectedStoreVersion: 'original' },
        sourceInventorySha256: '0'.repeat(64),
        applicationVersion: 1n
      }
    };
    const original = current.relocation;
    const runtime = new ZLinkHostServiceRelocationRuntime({
      locationStore: () => ({
        async readAuthority(requested) {
          assert.equal(requested.value, key.value);
          return current;
        },
        async compareExchangeAuthority(requested, expected, mutation) {
          assert.equal(requested.value, key.value);
          assert.equal(expected.value, current.storeVersion.value);
          assert.deepEqual(mutation.payload, Buffer.from('opaque'));
          if (mutation.relocation != null)
            assert.deepEqual(mutation.relocation, { ...original, phase: 'aborted' });
          current = {
            ...current,
            relocation: mutation.relocation ?? undefined,
            storeVersion: { value: `${expected.value}:cas` }
          };
          phases.push(encodeAuthorityAggregate(undefined, current.relocation)?.relocation?.phase);
          return { ...current, kind: 'stored' };
        }
      })
    });
    await runtime.releaseSourceAuthority(
      {
        aggregateId: original.relocationId,
        aggregateGeneration: 1n,
        participants: [
          { key: member.value, objectKind: 'actor' },
          { key: key.value, objectKind: 'user_spot' }
        ],
        memberships: []
      },
      current,
      async () => {
        phases.push('source restored');
      }
    );
    assert.deepEqual(phases, ['aborted', 'source restored', undefined]);
  });
}

test('a Join receives the prior target publication failure', async () => {
  const actorId = 'publication-failure';
  const relocationId = '11111111-1111-1111-1111-111111111111';
  const key = encodeAuthorityKey('actor', actorId);
  const publicationFailure = new Error('target publication failed');
  let failPublication;
  const publicationHeld = new Promise((resolve) => {
    failPublication = resolve;
  });
  let current = {
    kind: 'snapshot',
    ownerId: 'owner',
    ownerLeaseGeneration: 1n,
    storeVersion: { value: 'v1' },
    relocation: {
      relocationId,
      phase: 'committed',
      source: {
        nodeRid: 'source',
        nodeGeneration: 1n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n
      },
      target: {
        nodeRid: 'target',
        nodeGeneration: 2n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n,
        attemptGeneration: 1n
      },
      coordinator: {
        nodeRid: 'source',
        nodeGeneration: 1n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n,
        expectedStoreVersion: 'v0'
      },
      sourceInventorySha256: '0'.repeat(64),
      applicationVersion: 1n
    },
    allocation: { objectKind: 'actor' }
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    locationStore: () => ({
      async readAuthority() {
        return current;
      }
    })
  });
  runtime.commitTargetReservation = async () => current;
  runtime.targetProgress = async (_stage, authority, phase) => {
    current = {
      ...authority,
      relocation: { ...authority.relocation, phase },
      storeVersion: { value: `${authority.storeVersion.value}:${phase}` }
    };
    return current;
  };
  const stage = {
    phase: 'ready',
    lane: Promise.resolve(),
    offer: {
      prepareFingerprint: 'failure',
      prepare: { target: current.relocation.target }
    },
    staging: {
      primaryAuthorityKey: key,
      envelope: {
        aggregateId: relocationId,
        participants: [{ key: key.value }],
        memberships: []
      },
      hidden: new Map()
    },
    owner: {
      async publish() {
        await publicationHeld;
        throw publicationFailure;
      },
      async normalize() {},
      async openAdmission() {}
    },
    releaseActivation() {},
    releaseJoinAdmission() {}
  };
  const stagingId = `${BigInt('0x1111111111111111')}:${BigInt('0x1111111111111111')}:1`;
  runtime.targetStages.set(stagingId, stage);
  const publication = runtime.beginTargetFinalize('mesh', stagingId, stage);
  const joining = runtime.awaitPreviousActorRelocation(actorId);
  await turn();
  failPublication();
  const [publicationResult, joinResult] = await Promise.allSettled([publication, joining]);
  assert.equal(publicationResult.status, 'rejected');
  assert.equal(joinResult.status, 'rejected');
  assert.equal(joinResult.reason.cause, publicationFailure);
});

test('a consecutive Join resumes after the prior target reaches terminal', async () => {
  const actorId = 'successor-wait';
  const relocationId = '22222222-2222-2222-2222-222222222222';
  const key = encodeAuthorityKey('actor', actorId);
  const current = {
    kind: 'snapshot',
    ownerId: 'owner',
    ownerLeaseGeneration: 1n,
    storeVersion: { value: 'v1' },
    relocation: {
      relocationId,
      phase: 'committed',
      source: {
        nodeRid: 'source',
        nodeGeneration: 1n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n
      },
      target: {
        nodeRid: 'target',
        nodeGeneration: 2n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n,
        attemptGeneration: 1n
      },
      coordinator: {
        nodeRid: 'source',
        nodeGeneration: 1n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n,
        expectedStoreVersion: 'v0'
      },
      sourceInventorySha256: '0'.repeat(64),
      applicationVersion: 1n
    },
    allocation: { objectKind: 'actor' }
  };
  const store = {
    async readAuthority() {
      return current;
    }
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({ locationStore: () => store });
  const registry = new (require('../../packages/framework/dist/runtime/streams/actor-session-binding-registry')
    .ZLinkActorSessionBindingRegistry)();
  const session = { routingId: 'session', bindLocal() {}, unbindLocal() {} };
  const bindingFence = { objectGeneration: 1n, bindingGeneration: 1n };
  await registry.bind(
    session,
    { actorId, ref: { actorId, objectGeneration: 1n, bindingGeneration: 1n } },
    'token',
    bindingFence
  );
  const command42 = (low) => ({
    targetNodeRid: 'target',
    targetNodeGeneration: 4n,
    relocation: { high: 2n, low: BigInt(low) },
    coordinator: {
      nodeRid: 'source',
      nodeGeneration: 2n,
      ownerId: 'owner',
      leaseGeneration: 1n,
      expectedAuthorityStoreVersion: 'v1'
    },
    senderRole: 'source',
    actor: {
      actor: { nodeRid: 'source', actorId, generation: 1n },
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 4n,
      ownerLeaseGeneration: 5n
    },
    session: {
      sessionOwnerNodeRid: 'session-owner',
      sessionOwnerNodeGeneration: 7n,
      sessionOwnerId: 'session-owner-id',
      sessionOwnerLeaseGeneration: 8n,
      sessionRid: session.routingId,
      bindingGeneration: 1n
    }
  });
  const firstSeal = await registry.prepareSessionRelocationSeal(command42(1));
  assert.equal(firstSeal.response.sealResult, 'sealed');
  let finish;
  const terminal = new Promise((resolve) => {
    finish = resolve;
  });
  const wireHalf = BigInt('0x2222222222222222');
  runtime.targetStages.set(`${wireHalf}:${wireHalf}:1`, { finalize: terminal });
  const events = [];
  let resumed = false;
  const joining = runtime.awaitPreviousActorRelocation(actorId).then(() => {
    resumed = true;
  });
  await turn();
  assert.equal(resumed, false);
  events.push('command44 submitted');
  current.relocation = undefined;
  current.storeVersion = { value: 'v2' };
  finish();
  events.push('target terminal');
  await joining;
  assert.equal(resumed, true);
  await registry.abortSeal(actorId, (await registry.route(actorId)).sealId);
  events.push('command44 applied');
  events.push('command42 submitted');
  const secondSeal = await registry.prepareSessionRelocationSeal(command42(2));
  assert.equal(secondSeal.response.sealResult, 'sealed');
  assert.ok(events.indexOf('command44 submitted') < events.indexOf('target terminal'));
  assert.ok(events.indexOf('target terminal') < events.indexOf('command42 submitted'));
});

test('a Join deadline bounds waiting for the prior target terminal phase', async () => {
  const actorId = 'deadline-wait';
  const relocationId = '22222222-2222-2222-2222-222222222222';
  const key = encodeAuthorityKey('actor', actorId);
  const current = {
    kind: 'snapshot',
    ownerId: 'owner',
    ownerLeaseGeneration: 1n,
    storeVersion: { value: 'v1' },
    relocation: {
      relocationId,
      phase: 'committed',
      source: {
        nodeRid: 'source',
        nodeGeneration: 1n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n
      },
      target: {
        nodeRid: 'target',
        nodeGeneration: 2n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n,
        attemptGeneration: 1n
      },
      coordinator: {
        nodeRid: 'source',
        nodeGeneration: 1n,
        ownerId: 'owner',
        ownerLeaseGeneration: 1n,
        expectedStoreVersion: 'v0'
      },
      sourceInventorySha256: '0'.repeat(64),
      applicationVersion: 1n
    },
    allocation: { objectKind: 'actor' }
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    locationStore: () => ({
      async readAuthority() {
        return current;
      }
    })
  });
  let finish;
  const terminal = new Promise((resolve) => {
    finish = resolve;
  });
  const wireHalf = BigInt('0x2222222222222222');
  runtime.targetStages.set(`${wireHalf}:${wireHalf}:1`, { finalize: terminal });
  await assert.rejects(
    runtime.awaitPreviousActorRelocation(actorId, undefined, performance.now() + 10),
    { kind: ZLinkFrameworkErrorKind.DeadlineExceeded }
  );
  finish();
});

test('Actor destruction joins only the same incarnation target terminal', async () => {
  const runtime = new ZLinkHostServiceRelocationRuntime({});
  const actor = { context: { actorId: 'same-id' } };
  const otherIncarnation = { context: { actorId: 'same-id' } };
  let finish;
  const terminal = new Promise((resolve) => {
    finish = resolve;
  });
  runtime.targetStages.set('pending', {
    staging: { hidden: new Map([['actor', { actor }]]) },
    finalize: terminal
  });
  await runtime.drainTargetActorRelocation(otherIncarnation);
  let released = false;
  const destruction = runtime.drainTargetActorRelocation(actor).then(() => {
    released = true;
  });
  await turn();
  assert.equal(released, false, 'authority release must wait for this incarnation lifecycle');
  finish();
  await destruction;
  assert.equal(released, true);
});

for (const outcome of ['accepted', 'publication', 'deadline', 'unavailable', 'orphaned']) {
  test(
    `Actor Join after relocation commit: ${outcome}`,
    { timeout: 10_000 },
    async () => {
      const {
        DefaultZLinkActorContext
      } = require('../../packages/framework/dist/runtime/actors/actor-context');
      const {
        ZLinkActorRuntimeState
      } = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
      const {
        runActorHandlerWithDeferredJoins
      } = require('../../packages/framework/dist/runtime/actors/actor-join-deferred-scope');
      const { ZLinkFrameworkErrorKind, ZLinkSpotKind } = require('../../packages/framework/dist');
      const {
        ZLinkActorTransferRuntime
      } = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
      const actorId = 'returning-actor';
      const key = encodeAuthorityKey('actor', actorId);
      const relocationId = '11111111-1111-1111-1111-111111111111';
      const nodeGeneration = 6n;
      const ownerId = 'current-owner';
      const ownerLeaseGeneration = 14n;
      const fence = { nodeRid: '63757272656e74', nodeGeneration, ownerId, ownerLeaseGeneration };
      const next = { rid: 'next', lifecycleGeneration: 7n, applicationVersion: 1n };
      const completions = [];
      const targetActor = {
        context: { actorId },
        onJoinCompleted: (completion) => completions.push(completion)
      };
      const targetTransfer = new ZLinkActorTransferRuntime({ actorManager: () => undefined });
      let joinOperationId;
      let current = {
        kind: 'snapshot',
        ownerId,
        ownerLeaseGeneration,
        objectGeneration: 2n,
        authorityOwnerGeneration: 3n,
        storeVersion: { value: 'v1' },
        payload: actorAuthorityPayload(actorId, {
          owner: { ownerId, leaseGeneration: ownerLeaseGeneration },
          meshName: 'play',
          nodeRid: 'current',
          nodeLifecycleGeneration: nodeGeneration
        }, 'ready'),
        allocation: { objectKind: 'actor', stableType: 'player', descriptor: { rid: 'current' } },
        relocation: {
          relocationId,
          phase: outcome === 'unavailable' ? 'activated' : 'committed',
          source: { ...fence, nodeRid: '736f75726365' },
          target: { ...fence, attemptGeneration: 1n },
          coordinator: { ...fence, expectedStoreVersion: 'source-v1' },
          sourceInventorySha256: '0'.repeat(64),
          applicationVersion: 1n
        }
      };
      let releaseOpening;
      const openingHeld = new Promise((resolve) => {
        releaseOpening = resolve;
      });
      let openAdmission;
      const opened = new Promise((resolve) => {
        openAdmission = resolve;
      });
      let releasePublication;
      const publicationHeld = new Promise((resolve) => {
        releasePublication = resolve;
      });
      let publicationStarted;
      const clearing = new Promise((resolve) => {
        publicationStarted = resolve;
      });
      let joinRead;
      const joinObserved = new Promise((resolve) => {
        joinRead = resolve;
      });
      let joining = false;
      let captureCount = 0;
      const store = {
        ...relocationInventoryStore(),
        async readAuthority() {
          if (joining) joinRead();
          return current;
        },
        async compareExchangeAuthority(_key, expected, mutation) {
          assert.equal(expected.value, current.storeVersion.value);
          if (mutation.relocation === null) {
            publicationStarted();
            await publicationHeld;
          }
          current = {
            ...current,
            payload: mutation.payload,
            relocation: mutation.relocation ?? undefined,
            storeVersion: { value: `${expected.value}:cas` }
          };
          return { ...current, kind: 'stored' };
        }
      };
      const runtime = new ZLinkHostServiceRelocationRuntime({
        registration: {
          spotNodes: new Map([
            [
              'play',
              { actorFactoryRegistrations: { player: { relocation: { kind: 'recreate' } } } }
            ]
          ])
        },
        meshNode: () => ({
          status: () => ({ routingId: 'current', lifecycleGeneration: nodeGeneration })
        }),
        liveDescriptors: async () => [next],
        locationStore: () => store,
        spotManager: () => undefined,
        actorTransfer: {
          async prepareMaintenanceSession() {
            captureCount++;
            return { handoffBacklog: [], async rollback() {} };
          }
        }
      });
      runtime.commitTargetReservation = async () => current;
      runtime.waitForRelocationBudgetHeadroom = async () => {};
      runtime.runCoordinator = async (_mesh, target) => {
        current = { ...current, allocation: { ...current.allocation, descriptor: target } };
        const actorRef = {
          actorId,
          objectGeneration: current.objectGeneration,
          meshName: 'play',
          nodeRid: target.rid
        };
        const completion = targetTransfer.prepareDeferredJoinAccepted(
          actorId,
          joinOperationId,
          actorRef,
          Buffer.alloc(0)
        );
        await targetTransfer.deliverDeferredJoinCompletion(
          completion,
          targetActor,
          actorRef,
          (operation) => operation()
        );
      };
      let terminal;
      const stage = {
        phase: 'ready',
        lane: Promise.resolve(),
        offer: { prepareFingerprint: 'previous', prepare: { target: fence } },
        staging: {
          primaryAuthorityKey: key,
          envelope: {
            aggregateId: relocationId,
            participants: [{ key: key.value }],
            memberships: []
          },
          hidden: new Map()
        },
        owner: {
          async publish() {},
          normalize: () => Promise.resolve(),
          async openAdmission() {
            openAdmission();
            if (outcome !== 'publication') await openingHeld;
          }
        },
        releaseActivation() {},
        releaseJoinAdmission() {}
      };
      if (outcome !== 'unavailable' && outcome !== 'orphaned') {
        const wireHalf = BigInt('0x1111111111111111');
        const stagingId = `${wireHalf}:${wireHalf}:1`;
        runtime.targetStages.set(stagingId, stage);
        terminal = runtime.beginTargetFinalize('play', stagingId, stage);
      }
      try {
        if (terminal !== undefined) await Promise.race([opened, terminal]);
        const expectedPhase = outcome === 'orphaned' ? 'committed' : 'activated';
        assert.equal(current.relocation.phase, expectedPhase);
        if (outcome === 'publication') {
          // The Join starts while the completed relocation is still published.
          releaseOpening();
          await Promise.race([clearing, terminal]);
          assert.equal(current.relocation.phase, 'completed');
        }
        if (outcome === 'orphaned') {
          runtime.targetStages.set('orphaned-target', {});
          await assert.rejects(runtime.awaitPreviousActorRelocation('terminal'), {
            kind: ZLinkFrameworkErrorKind.Unavailable
          });
        }
        const state = new ZLinkActorRuntimeState(actorId);
        state.setNativeActorRef({ actorId, nodeRid: 'current', generation: 2n });
        const errors = [];
        const context = new DefaultZLinkActorContext(
          state,
          {
            messageFlow: () => ({
              begin: () => ({ trace: (event) => errors.push(event.errorMessage) })
            }),
            async joinSpot(
              actor,
              runtimeState,
              spotId,
              _request,
              _timeout,
              signal,
              operationId,
              deadlineAtMs
            ) {
              joinOperationId = operationId;
              const result = await runtime.relocateActorJoin({
                meshName: 'play',
                actor,
                state: runtimeState,
                target: {
                  spotId,
                  spotKind: ZLinkSpotKind.User,
                  targetNodeRid: next.rid,
                  targetNodeGeneration: next.lifecycleGeneration
                },
                relocationId: '22222222-2222-2222-2222-222222222222',
                signal,
                deadlineAtMs
              });
              return { accepted: true, actor: result.actorRef };
            }
          },
          undefined,
          undefined,
          () => 'play'
        );
        const actor = { context, onJoinCompleted: (completion) => completions.push(completion) };
        await state.getOrStartCreation('player', false, async () => {
          state.bindActor(actor, context);
          return { status: 'created', actor };
        }).task;
        joining = true;
        const join = runActorHandlerWithDeferredJoins(() => {
          context
            .joinSpot('room')
            .timeout(outcome === 'deadline' ? 250 : 5_000)
            .defer();
        });
        await Promise.race([joinObserved, join]);
        if (outcome === 'publication') {
          await turn();
          assert.deepEqual(
            completions.map(({ status }) => status),
            [],
            errors.join('\n')
          );
          assert.equal(captureCount, 0, 'capture must wait for publication release');
          releasePublication();
          await join;
          assert.equal(completions.length, 1);
          assert.equal(completions[0].status, 'accepted', errors.join('\n'));
          assert.equal(completions[0].actor.nodeRid, next.rid);
          assert.equal(captureCount, 1);
        } else if (outcome === 'accepted') {
          await turn();
          assert.deepEqual(
            completions.map(({ status }) => status),
            [],
            errors.join('\n')
          );
          assert.equal(captureCount, 0, 'capture must wait until the previous flow finishes');
          releaseOpening();
          await Promise.race([clearing, terminal]);
          assert.equal(current.relocation.phase, 'completed');
          await turn();
          assert.equal(captureCount, 0, 'terminal progress must include publication release');
          releasePublication();
          await join;
          assert.equal(completions.length, 1);
          assert.equal(completions[0].status, 'accepted');
          assert.equal(completions[0].actor.nodeRid, next.rid);
          assert.equal(current.allocation.descriptor.rid, next.rid);
          assert.equal(captureCount, 1);
        } else {
          await join;
          assert.equal(completions.length, 1);
          assert.equal(completions[0].status, 'failed');
          assert.equal(
            completions[0].kind,
            outcome === 'deadline'
              ? ZLinkFrameworkErrorKind.DeadlineExceeded
              : ZLinkFrameworkErrorKind.Unavailable,
            errors.join('\n')
          );
          assert.equal(captureCount, 0);
          assert.equal(current.relocation.phase, expectedPhase);
          if (outcome === 'unavailable') {
            await runActorHandlerWithDeferredJoins(() => context.joinSpot('room').defer());
            assert.equal(completions.length, 2);
            assert.equal(completions[1].status, 'failed');
            assert.equal(
              completions[1].kind,
              ZLinkFrameworkErrorKind.Unavailable,
              errors.join('\n')
            );
          }
        }
      } finally {
        releaseOpening();
        releasePublication();
        await terminal;
      }
    }
  );
}
