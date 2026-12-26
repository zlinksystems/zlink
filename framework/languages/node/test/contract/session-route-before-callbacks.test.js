const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkHostServiceRelocationRuntime } = require('../../packages/framework/dist/internal');
const {
  ZLinkActorHandoffCoordinator
} = require('../../packages/framework/dist/runtime/actors/actor-handoff');
const {
  ZLinkActorTransferRuntime
} = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  encodeActorAuthorityIdentity
} = require('../../packages/framework/dist/runtime/actors/actor-authority-publication');
const { ZLinkSpotKind } = require('../../packages/framework/dist/contracts/Spots/SpotKind');
const { encodeRoutingIdStorageHex } = require('../../packages/framework/dist/runtime/routing-id');
const {
  ZLinkMessageFlowDelivery
} = require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { Message } = require('@zlink-systems/zlink');

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function rid(value) {
  return value;
}

function encodeBoundSessionState(target) {
  return Buffer.from(
    JSON.stringify({
      version: 1,
      routerChannelId: target.routerChannelId,
      targetNodeRid: String(target.targetNodeRid),
      targetNodeRidHex: encodeRoutingIdStorageHex(target.targetNodeRid),
      spotId: String(target.spotId),
      sessionNodeRid: String(target.sessionNodeRid),
      sessionNodeRidHex: encodeRoutingIdStorageHex(target.sessionNodeRid),
      sessionRid: String(target.sessionRid),
      sessionRidHex: encodeRoutingIdStorageHex(target.sessionRid),
      sessionOwnerNodeGeneration: target.sessionOwnerNodeGeneration.toString(),
      sessionOwnerId: target.sessionOwnerId,
      sessionOwnerLeaseGeneration: target.sessionOwnerLeaseGeneration.toString(),
      bindingGeneration: target.bindingGeneration.toString(),
      previousAuthorityOwnerGeneration: target.previousAuthorityOwnerGeneration.toString(),
      previousOwnerLeaseGeneration: target.previousOwnerLeaseGeneration.toString(),
      relocationSealId: target.relocationSealId,
      serviceWireRelocation: {
        relocationHigh: target.serviceWireRelocation.relocation.high.toString(),
        relocationLow: target.serviceWireRelocation.relocation.low.toString(),
        coordinatorOwnerId: target.serviceWireRelocation.coordinator.ownerId,
        coordinatorLeaseGeneration:
          target.serviceWireRelocation.coordinator.leaseGeneration.toString(),
        coordinatorNodeRid: String(target.serviceWireRelocation.coordinator.nodeRid),
        coordinatorNodeRidHex: encodeRoutingIdStorageHex(
          target.serviceWireRelocation.coordinator.nodeRid
        ),
        coordinatorNodeGeneration:
          target.serviceWireRelocation.coordinator.nodeGeneration.toString(),
        expectedAuthorityStoreVersion:
          target.serviceWireRelocation.coordinator.expectedAuthorityStoreVersion,
        sessionOwnerNodeRid: String(target.serviceWireRelocation.session.sessionOwnerNodeRid),
        sessionOwnerNodeRidHex: encodeRoutingIdStorageHex(
          target.serviceWireRelocation.session.sessionOwnerNodeRid
        ),
        sessionOwnerNodeGeneration:
          target.serviceWireRelocation.session.sessionOwnerNodeGeneration.toString(),
        sessionOwnerId: target.serviceWireRelocation.session.sessionOwnerId,
        sessionOwnerLeaseGeneration:
          target.serviceWireRelocation.session.sessionOwnerLeaseGeneration.toString(),
        sessionRid: String(target.serviceWireRelocation.session.sessionRid),
        sessionRidHex: encodeRoutingIdStorageHex(target.serviceWireRelocation.session.sessionRid),
        bindingGeneration: target.serviceWireRelocation.session.bindingGeneration.toString()
      }
    }),
    'utf8'
  );
}

function makeSealedTarget(actorId, overrides = {}) {
  const sessionNodeRid = rid('session-owner');
  return {
    routerChannelId: 'mesh-a',
    targetNodeRid: sessionNodeRid,
    spotId: rid('entry-spot'),
    sessionNodeRid,
    sessionRid: rid(`session-${actorId}`),
    sessionOwnerNodeGeneration: 7n,
    sessionOwnerId: 'session-owner-id',
    sessionOwnerLeaseGeneration: 8n,
    bindingGeneration: 5n,
    previousAuthorityOwnerGeneration: 11n,
    previousOwnerLeaseGeneration: 13n,
    relocationSealId: `seal-${actorId}`,
    serviceWireRelocation: {
      relocation: { high: 17n, low: 19n },
      coordinator: {
        ownerId: 'source-owner',
        leaseGeneration: 13n,
        nodeRid: rid('source-node'),
        nodeGeneration: 2n,
        expectedAuthorityStoreVersion: 'source-v1'
      },
      session: {
        sessionOwnerNodeRid: sessionNodeRid,
        sessionOwnerNodeGeneration: 7n,
        sessionOwnerId: 'session-owner-id',
        sessionOwnerLeaseGeneration: 8n,
        sessionRid: rid(`session-${actorId}`),
        bindingGeneration: 5n
      }
    },
    ...overrides
  };
}

function makeSnapshot(actorId, generation = 5n, authorityOwnerGeneration = 12n) {
  return {
    kind: 'snapshot',
    storeVersion: { value: 'target-v2' },
    payload: Buffer.alloc(0),
    objectGeneration: generation,
    authorityOwnerGeneration,
    ownerId: 'target-owner',
    ownerLeaseGeneration: 14n,
    allocation: {
      state: 'active',
      objectKind: 'actor',
      stableType: 'Player',
      descriptor: { meshName: 'mesh-a', rid: rid('target-node') },
      descriptorLifecycleGeneration: 6n,
      capacity: { actors: 1, spots: 0 }
    },
    storeNow: new Date()
  };
}

function observeWarnings(observe) {
  const prototype = ZLinkMessageFlowDelivery.prototype;
  const original = prototype.submit;
  prototype.submit = function (lease, record) {
    if ('marker' in record && record.level === 'warn' && record.category === 'relocation') {
      observe(record.marker, record.error);
      return;
    }
    return original.call(this, lease, record);
  };
  return () => {
    prototype.submit = original;
  };
}

function actorJoinFixture(options = {}) {
  const events = [];
  const actorId = options.actorId ?? 'actor-order';
  const actor = { context: { actorId, meshName: 'mesh-a' } };
  const key = encodeAuthorityKey('actor', actorId);
  const nativeRef = { actorId, generation: 5n, nodeRid: rid('target-node') };
  const authority = makeSnapshot(actorId, 5n, 12n);
  const sealedTarget = makeSealedTarget(actorId);
  const onJoinedEntered = deferred();
  const releaseOnJoined = deferred();
  let stateAborted = 0;

  const state = {
    actorType: 'Player',
    nativeActorRef: nativeRef,
    locationGeneration: authority.authorityOwnerGeneration,
    clearAfterDestroy() {},
    setLocationGeneration(value) {
      this.locationGeneration = value;
    },
    setJoinedSpot() {},
    markLocationOwned() {},
    markLocationReleased() {
      stateAborted += 1;
    }
  };

  const handoff = new ZLinkActorHandoffCoordinator({
    requestSource: () => ({
      meshName: 'mesh-a',
      objectGeneration: 5n,
      ownerId: 'source-owner',
      ownerLeaseGeneration: 13n,
      nodeRid: rid('source-node'),
      nodeGeneration: 2n,
      authorityOwnerGeneration: 11n
    }),
    isCurrentActorRef: () => false
  });
  handoff.beginProvisional(actorId, 5n);

  const admittedOrder = [];
  let replayStart;
  const sessionOwnerReceived = [];

  const wirePort = {
    async requestSessionRelocationSeal() {
      throw new Error('command 44 target publication must not send command 42');
    },
    async sendSessionRelocationRoute(meshName, targetNodeRid, route) {
      if (options.sendRoute !== undefined) {
        return options.sendRoute({ meshName, targetNodeRid, route, events, handoff, actorId });
      }
      assert.equal(
        handoff.isProvisional(actorId),
        false,
        'regular route must be switched out of provisional before command 44'
      );
      events.push(`command44:${actorId}`);
      sessionOwnerReceived.push({ meshName, targetNodeRid, route });
    }
  };

  const transfer = new ZLinkActorTransferRuntime({
    currentOwner: () => ({ ownerId: 'target-owner', leaseGeneration: 14n }),
    routeTransport: {},
    spotManager: () => ({
      admitSourceActorPacketPrefix(_id, records) {
        events.push(`queue:merged:${actorId}:${records.length}`);
        for (const record of records) {
          admittedOrder.push(record);
        }
        return { terminal: Promise.resolve() };
      }
    }),
    actorManager: () => ({
      getState: () => state,
      async rollbackTransferredActor() {
        stateAborted += 1;
      }
    }),
    primaryMeshNode: () => ({
      status: () => ({ routingId: rid('target-node'), lifecycleGeneration: 6n })
    }),
    async notifyEntrySpotActorLeft() {},
    locationLifecycle: () => undefined,
    authorityStore: () => ({
      async readAuthority() {
        return authority;
      }
    }),
    actorHandoff: handoff,
    relocationStore: () => undefined,
    sessionRelocationWire: () => wirePort,
    clearRemoteActorPacketTarget() {}
  });

  const runtime = new ZLinkHostServiceRelocationRuntime({
    actorManager: () => ({ getState: () => state }),
    spotManager: () => ({
      formalRemoteActorAdmissions: { discardUnclaimedAccepted() {} },
      async finalizeActorJoinRelocation(
        _meshName,
        _relocationId,
        _actor,
        _actorRef,
        submitSourceLeave,
        _signal,
        beforeJoinCompletion
      ) {
        events.push('onJoined:enter');
        onJoinedEntered.resolve();
        if (options.holdOnJoined) {
          await releaseOnJoined.promise;
        }
        events.push('onJoined:exit');
        await submitSourceLeave(rid('source-node'));
        await beforeJoinCompletion?.();
        events.push('accepted');
        return true;
      }
    }),
    meshNode: () => ({
      async sendInfrastructureControl() {
        events.push('sourceLeave:submit');
        return SubmitResult.Ok;
      }
    }),
    actorTransfer: transfer
  });

  runtime.commitTargetReservation = async () => {
    events.push('cas');
    return authority;
  };
  runtime.targetReplyRelayCoordinator = () => ({});
  runtime.clearTargetRelocationPublication = async () => {
    events.push('publication:clear');
    return authority;
  };

  const hidden = {
    actor,
    replayPackets: [
      {
        index: 0,
        header: Buffer.from('header:saved-work').toString('base64'),
        payload: Buffer.from('saved-work').toString('base64'),
        returnResponse: false
      }
    ]
  };
  const stage = {
    offer: {
      prepareFingerprint: `fp-${actorId}`,
      reservation: {
        prepared: {
          actor: {
            expected: {
              ...authority,
              payload: encodeActorAuthorityIdentity({
                actorType: 'Player',
                actor: {
                  actorId,
                  meshName: 'mesh-a',
                  nodeRid: rid('source-node'),
                  objectGeneration: 5n
                },
                meshName: 'mesh-a',
                ownerNodeGeneration: 2n,
                owner: { ownerId: 'source-owner', leaseGeneration: 13n },
                spotId: rid('source-spot'),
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
        events.push('publish');
      },
      normalize() {
        const terminal = transfer.admitRelocationPrefix(
          actor,
          5n,
          hidden.replayPackets,
          hidden.replayStart,
          async () => {}
        );
        replayStart = hidden.replayStart;
        events.push('route:regular-switched');
        return terminal;
      },
      async openAdmission() {
        events.push('dispatch:open');
      }
    },
    staging: {
      primaryAuthorityKey: key,
      envelope: {
        aggregateId: '00000000-0000-0000-0000-000000000101',
        aggregateGeneration: 1n,
        participants: [
          {
            key: key.value,
            boundSessionState: encodeBoundSessionState(sealedTarget),
            queuedMessages: []
          }
        ],
        memberships: []
      },
      hidden: new Map([[key.value, hidden]])
    },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission() {},
    releaseActivation() {}
  };

  return {
    events,
    stage,
    runtime,
    handoff,
    actorId,
    admittedOrder,
    sessionOwnerReceived,
    onJoinedEntered: onJoinedEntered.promise,
    releaseOnJoined: () => releaseOnJoined.resolve(),
    stateAborted: () => stateAborted,
    replayStart: () => replayStart
  };
}

test('Remote Actor Join sends command 44 after queue merge and route switch while OnJoinedActor is held', async () => {
  const f = actorJoinFixture({ holdOnJoined: true });
  try {
    const finalize = f.runtime.finalizeTargetStage('mesh-a', 'stage-join-order', f.stage);
    const finalizeFailed = finalize.then(
      () => undefined,
      (error) => {
        throw error.cause ?? error;
      }
    );
    await Promise.race([f.onJoinedEntered, finalizeFailed]);

    assert.deepEqual(f.events, [
      'cas',
      'publish',
      `queue:merged:${f.actorId}:1`,
      'route:regular-switched',
      `command44:${f.actorId}`,
      'onJoined:enter'
    ]);
    assert.equal(f.sessionOwnerReceived.length, 1);
    assert.equal(f.sessionOwnerReceived[0].route.route.action, 'commit');
    assert.equal(f.events.includes('dispatch:open'), false);
    assert.equal(f.events.includes('accepted'), false);

    // A message arriving from the Session owner after command 44 and before
    // dispatch opening must queue behind the merged work and not run early.
    const packetName = Message.from('header:after-command44');
    const body = Message.from('after-command44');
    try {
      const captured = f.handoff.capture(
        'remote',
        f.actorId,
        [packetName, body],
        false,
        undefined,
        {
          actorId: f.actorId,
          nodeRid: rid('target-node'),
          objectGeneration: 5n,
          meshName: 'mesh-a'
        }
      );
      assert.ok(captured !== undefined);
      await captured;
    } finally {
      packetName.close();
      body.close();
    }
    assert.equal(f.admittedOrder.length, 2, 'new Session message queues behind merged work');
    assert.equal(f.events.includes('dispatch:open'), false);

    f.releaseOnJoined();
    await finalize;

    assert.deepEqual(f.events, [
      'cas',
      'publish',
      `queue:merged:${f.actorId}:1`,
      'route:regular-switched',
      `command44:${f.actorId}`,
      'onJoined:enter',
      `queue:merged:${f.actorId}:1`,
      'onJoined:exit',
      'sourceLeave:submit',
      'publication:clear',
      'accepted',
      'dispatch:open'
    ]);
    assert.equal(f.stage.phase, 'open');
  } finally {
    f.releaseOnJoined();
    await f.runtime.dispose();
  }
});

test('User Spot aggregate sends command 44 for every bound Actor before dispatch opens', async () => {
  const events = [];
  const spotKey = encodeAuthorityKey('user_spot', 'room-1');
  const actor1Key = encodeAuthorityKey('actor', 'member-1');
  const actor2Key = encodeAuthorityKey('actor', 'member-2');
  const authority = makeSnapshot('room-1', 3n, 20n);
  const runtime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    actorTransfer: {
      async publishRoutedActorOwnership(actor, sealed) {
        assert.ok(sealed?.serviceWireRelocation !== undefined);
        events.push(`command44:${actor.context.actorId}`);
      }
    }
  });
  runtime.commitTargetReservation = async () => {
    events.push('cas');
    return authority;
  };
  runtime.targetReplyRelayCoordinator = () => ({});
  runtime.clearTargetRelocationPublication = async () => authority;
  const stage = {
    offer: { prepareFingerprint: 'spot-fp', reservation: { prepared: {} } },
    owner: {
      async publish() {
        events.push('publish');
      },
      async normalize() {
        events.push('queue:merged-and-route-switched');
      },
      async openAdmission() {
        events.push('dispatch:open');
      }
    },
    staging: {
      primaryAuthorityKey: spotKey,
      envelope: {
        aggregateId: '00000000-0000-0000-0000-000000000102',
        aggregateGeneration: 1n,
        participants: [
          { key: spotKey.value, boundSessionState: Buffer.alloc(0) },
          {
            key: actor1Key.value,
            boundSessionState: encodeBoundSessionState(makeSealedTarget('member-1'))
          },
          {
            key: actor2Key.value,
            boundSessionState: encodeBoundSessionState(makeSealedTarget('member-2'))
          }
        ],
        memberships: []
      },
      hidden: new Map([
        [spotKey.value, { replayPackets: [] }],
        [actor1Key.value, { actor: { context: { actorId: 'member-1' } }, replayPackets: [] }],
        [actor2Key.value, { actor: { context: { actorId: 'member-2' } }, replayPackets: [] }]
      ])
    },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission() {},
    releaseActivation() {}
  };
  try {
    await runtime.finalizeTargetStage('mesh-a', 'stage-spot', stage);
    assert.deepEqual(events, [
      'cas',
      'publish',
      'queue:merged-and-route-switched',
      'command44:member-1',
      'command44:member-2',
      'dispatch:open'
    ]);
    assert.equal(stage.phase, 'open');
  } finally {
    await runtime.dispose();
  }
});

for (const failureMode of ['reject', 'sync-throw']) {
  test(`command 44 ${failureMode} preserves committed Join Accepted result and opens dispatch`, async () => {
    const warnings = [];
    const stopWarnings = observeWarnings((marker) => warnings.push(marker));
    const f = actorJoinFixture({
      sendRoute({ actorId, events }) {
        events.push(`command44:attempt:${actorId}`);
        const error = new Error(`command 44 ${failureMode}`);
        if (failureMode === 'sync-throw') throw error;
        return Promise.reject(error);
      }
    });
    try {
      await f.runtime.finalizeTargetStage('mesh-a', `stage-${failureMode}`, f.stage);
      assert.equal(f.stage.phase, 'open');
      assert.equal(f.stateAborted(), 0);
      assert.ok(f.events.includes(`command44:attempt:${f.actorId}`));
      assert.ok(f.events.includes('onJoined:exit'));
      assert.ok(f.events.includes('accepted'));
      assert.ok(f.events.includes('dispatch:open'));
      assert.ok(
        f.events.indexOf(`command44:attempt:${f.actorId}`) < f.events.indexOf('onJoined:enter')
      );
      assert.ok(
        warnings.some((marker) => marker.includes('session_route_submit_failed')),
        `expected warning diagnostic for command 44 failure, got ${JSON.stringify(warnings)}`
      );
    } finally {
      stopWarnings();
      await f.runtime.dispose();
    }
  });
}

test('partial command 44 failure in a User Spot aggregate still sends remaining routes and opens dispatch', async () => {
  const warnings = [];
  const stopWarnings = observeWarnings((marker) => warnings.push(marker));
  const events = [];
  const spotKey = encodeAuthorityKey('user_spot', 'room-2');
  const actor1Key = encodeAuthorityKey('actor', 'member-a');
  const actor2Key = encodeAuthorityKey('actor', 'member-b');
  const authority = makeSnapshot('room-2', 3n, 21n);
  const runtime = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => undefined,
    actorTransfer: {
      async publishRoutedActorOwnership(actor) {
        events.push(`command44:${actor.context.actorId}`);
        if (actor.context.actorId === 'member-a') {
          throw new Error('transient route send failure');
        }
      }
    }
  });
  runtime.commitTargetReservation = async () => authority;
  runtime.targetReplyRelayCoordinator = () => ({});
  runtime.clearTargetRelocationPublication = async () => authority;
  const stage = {
    offer: { prepareFingerprint: 'spot-partial-fp', reservation: { prepared: {} } },
    owner: {
      async publish() {
        events.push('publish');
      },
      async normalize() {
        events.push('normalize');
      },
      async openAdmission() {
        events.push('dispatch:open');
      }
    },
    staging: {
      primaryAuthorityKey: spotKey,
      envelope: {
        aggregateId: '00000000-0000-0000-0000-000000000103',
        aggregateGeneration: 1n,
        participants: [
          { key: spotKey.value, boundSessionState: Buffer.alloc(0) },
          {
            key: actor1Key.value,
            boundSessionState: encodeBoundSessionState(makeSealedTarget('member-a'))
          },
          {
            key: actor2Key.value,
            boundSessionState: encodeBoundSessionState(makeSealedTarget('member-b'))
          }
        ],
        memberships: []
      },
      hidden: new Map([
        [spotKey.value, { replayPackets: [] }],
        [actor1Key.value, { actor: { context: { actorId: 'member-a' } }, replayPackets: [] }],
        [actor2Key.value, { actor: { context: { actorId: 'member-b' } }, replayPackets: [] }]
      ])
    },
    phase: 'ready',
    lane: Promise.resolve(),
    cutoverReceived: true,
    boundaryRelay: [],
    releaseJoinAdmission() {},
    releaseActivation() {}
  };
  try {
    await runtime.finalizeTargetStage('mesh-a', 'stage-spot-partial', stage);
    assert.deepEqual(events, [
      'publish',
      'normalize',
      'command44:member-a',
      'command44:member-b',
      'dispatch:open'
    ]);
    assert.equal(stage.phase, 'open');
    assert.ok(warnings.some((marker) => marker.includes('session_route_submit_failed')));
  } finally {
    stopWarnings();
    await runtime.dispose();
  }
});
