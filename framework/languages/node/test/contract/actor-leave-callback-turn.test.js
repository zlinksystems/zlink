'use strict';
const assert = require('node:assert/strict');
const test = require('node:test');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkSpotActorMembership
} = require('../../packages/framework/dist/runtime/spots/spot-actor-membership');
const {
  ZLinkSpotTimerRegistry
} = require('../../packages/framework/dist/runtime/spots/spot-timer');
const {
  DefaultZLinkActorContext
} = require('../../packages/framework/dist/runtime/actors/actor-context');
const {
  ZLinkActorRuntimeState
} = require('../../packages/framework/dist/runtime/actors/actor-runtime-state');
const {
  ZLinkEntryActorRuntimeService
} = require('../../packages/framework/dist/runtime/host/entry-actor-runtime');
const {
  ZLinkActorPacketRelay
} = require('../../packages/framework/dist/runtime/host/actor-packet-relay');
const { createSpotContext } = require('../../packages/framework/dist/runtime/spots/spot-context');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function createManualClock() {
  const scheduled = new Map();
  let nextHandle = 1;
  return {
    now: () => 0,
    utcNow: () => 0,
    setTimeout(callback) {
      const handle = nextHandle++;
      scheduled.set(handle, callback);
      return handle;
    },
    clearTimeout(handle) {
      scheduled.delete(handle);
    },
    fireNext() {
      const next = scheduled.entries().next().value;
      assert.ok(next, 'expected a scheduled Spot timer callback');
      scheduled.delete(next[0]);
      next[1]();
    }
  };
}

async function flushTurns() {
  for (let i = 0; i < 10; i += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function createFixture({ onTimer, onJoined, onCommit, onPrevious, owner, actorId = 'alice' }) {
  const events = [];
  const actorRef = { actorId, nodeRid: 'node-a', generation: 1n };
  let location = { actor: actorRef, spotId: 'room', spotGeneration: 1n, membershipEpoch: 1n };
  const state = new ZLinkActorRuntimeState(actorId);
  state.rememberMeshName('game');
  state.setNativeActorRef(actorRef);
  state.setJoinedSpot('room', undefined, 1n, 1n);
  state.setRemoteActorPacketTarget({
    routerChannelId: 'game',
    targetNodeRid: 'node-a',
    spotId: 'room'
  });

  const serial = owner ?? new framework.ZLinkSpotSerialTurnExecutor();
  const originalExecute = serial.execute.bind(serial);
  const timerAdmitted = deferred();
  const handlerAdmitted = deferred();
  let markNextAdmitted = null;
  serial.execute = (operation, workOptions, replay, member) => {
    const marker = markNextAdmitted;
    markNextAdmitted = null;
    const result = originalExecute(operation, workOptions, replay, member);
    if (marker !== null) {
      marker.resolve();
    }
    return result;
  };

  const leaveEntered = deferred();
  const leaveRelease = deferred();
  let leaveFinished = false;
  let leaveIsSpotTurn = false;
  let leaveTurn;
  let activeCallbacks = 0;
  let maxConcurrent = 0;
  let overlapCount = 0;

  function enterCallback(label) {
    events.push(`${label}:start`);
    activeCallbacks += 1;
    if (activeCallbacks > maxConcurrent) maxConcurrent = activeCallbacks;
    if (activeCallbacks > 1) overlapCount += 1;
  }

  function exitCallback(label) {
    activeCallbacks -= 1;
    events.push(`${label}:end`);
  }

  const clock = createManualClock();
  const timers = new ZLinkSpotTimerRegistry(
    undefined,
    () => true,
    undefined,
    undefined,
    undefined,
    undefined,
    clock
  );

  let joiningActorId;
  const source = {
    spotId: 'room',
    meshName: 'game',
    serial,
    isJoiningActor: (actorId) => joiningActorId === actorId,
    async runJoinedActor(actorId, operation) {
      joiningActorId = actorId;
      try {
        return await operation();
      } finally {
        joiningActorId = undefined;
      }
    },
    beginActorTransfer() {
      events.push('source-begin');
    },
    commitActorDeparture() {
      events.push('source-departure');
    },
    spot: {
      async onLeaveActor() {
        assert.equal(location.spotId, 'node-a', 'source notification requires committed Entry');
        leaveIsSpotTurn = serial.isCurrentTurn;
        leaveTurn = serial.currentTurn;
        enterCallback('leave');
        try {
          leaveEntered.resolve();
          await leaveRelease.promise;
          leaveFinished = true;
        } finally {
          exitCallback('leave');
        }
      }
    }
  };

  const membership = new ZLinkSpotActorMembership({
    resolveActivation: () => source,
    entryNodeRid: 'node-a'
  });

  const node = {
    status: () => ({ routingId: 'node-a', lifecycleGeneration: 1n }),
    actorLookup: () => location,
    entrySpot: () => ({ routingId: 'node-a', status: () => ({ lifecycleGeneration: 1n }) }),
    restoreActorAuthority(_id, _type, _generation, _owner, spotId, spotGeneration, epoch) {
      events.push('membership');
      location = {
        actor: actorRef,
        spotId: spotId ?? 'node-a',
        spotGeneration,
        membershipEpoch: epoch
      };
      return actorRef;
    }
  };

  const packetRelay = new ZLinkActorPacketRelay({
    actorManager: () => ({ getState: () => state }),
    streamBindingRuntime: () => ({
      async find() {
        return undefined;
      }
    }),
    meshRouters: {
      defaultSpotRouterChannelId: () => 'game',
      defaultRouterChannelId: () => 'game'
    },
    spotNodeRuntime: () => ({ primaryMeshNode: node, resolveMeshNode: () => node })
  });

  const entryRuntime = new ZLinkEntryActorRuntimeService({
    actorManager: () => ({ getState: () => state }),
    spotManager: () => ({
      actorIngressMembership: {
        resolveOwner: () => ({
          nativeActorRef: actorRef,
          meshName: 'game',
          spotId: state.spotId
        })
      }
    }),
    spotNodeRuntime: () => ({ primaryMeshNode: node, resolveMeshNode: () => node }),
    streamBindingRuntime: { async refreshActor() {} },
    boundSessionRelay: {
      clearRemoteActorPacketTarget(actorId) {
        packetRelay.clearRemoteActorPacketTarget(actorId);
      }
    }
  });

  const entryJoined = deferred();
  const leaveFailed = deferred();
  leaveFailed.promise.catch(() => {});
  const coordinator = new framework.ZLinkActorNativeJoinCoordinator({
    node,
    entrySpotIdProvider: () => 'node-a',
    spotRouteResolver: {
      async resolve() {
        assert.fail('Leave uses the local Entry Spot');
      }
    },
    actorJoinRelocation: {
      async awaitPreviousActorRelocation() {
        await onPrevious?.((id) => {
          state.setJoinedSpot(id, undefined, 2n, 1n);
          location = { ...location, spotId: id, membershipEpoch: 2n };
        });
      }
    },
    locationLifecycle: {
      async commitActorMembership() {
        events.push('store');
        await onCommit?.();
      }
    },
    localEntryJoin: (actor) =>
      entryRuntime.commitActorTransaction(actor, async () => {
        events.push('joined');
        await onJoined?.();
      }),
    localSourceLeave: (actor, spotId, signal, joined) => {
      assert.equal(spotId, 'room', 'canonical Join retains the source membership');
      entryJoined.resolve(joined);
      return membership.notifyActorLeftAfterTransfer(spotId, actor, signal, joined);
    },
    reportSourceLeaveError(error) {
      leaveFailed.reject(error);
    }
  });

  const context = new DefaultZLinkActorContext(
    state,
    coordinator,
    undefined,
    undefined,
    () => 'game'
  );
  const actor = { context };
  state.getOrStartCreation('player', false, async () => ({ status: 'created', actor }));
  state.bindActor(actor, context);

  const spotContext = createSpotContext({
    meshName: 'game',
    spotId: 'room',
    objectGeneration: 1n,
    nodeRid: 'node-a',
    leaveActor: (leavingActor, signal) => membership.leaveActor('room', leavingActor, signal)
  });

  let timerStarted = false;
  let timerFollowedLeave = false;
  const timerDone = deferred();
  class TickTimerHandler {
    handle() {
      timerStarted = true;
      timerFollowedLeave = leaveFinished;
      enterCallback('timer');
      try {
        onTimer?.({ isSpotTurn: serial.isCurrentTurn, turn: serial.currentTurn });
      } finally {
        exitCallback('timer');
        timerDone.resolve();
      }
    }
  }

  return {
    events,
    actor,
    actorRef,
    source,
    serial,
    timers,
    clock,
    leaveEntered,
    leaveRelease,
    leaveFailed,
    entryJoined: entryJoined.promise,
    timerAdmitted,
    handlerAdmitted,
    timerDone,
    location: () => location,
    leave: () => spotContext.leaveActor(actor),
    leaveFrom: (id) => membership.leaveActor(id, actor),
    addTimer: () => timers.add('tick', 10, undefined, TickTimerHandler, serial, source.spot),
    submitTimerTick() {
      markNextAdmitted = timerAdmitted;
      clock.fireNext();
    },
    submitNextHandler(callback) {
      markNextAdmitted = handlerAdmitted;
      return serial.execute(() => {
        enterCallback('handler');
        try {
          return callback();
        } finally {
          exitCallback('handler');
        }
      });
    },
    state: () => ({
      leaveFinished,
      leaveIsSpotTurn,
      leaveTurn,
      timerStarted,
      timerFollowedLeave,
      maxConcurrent,
      overlapCount
    })
  };
}

for (const afterWait of [false, true]) {
  const mode = afterWait ? 'AfterTheHandlerWaited' : 'BeforeAnyWait';
  test(`ActorLeaveCallbackTurn: runs in its own turn of the Spot (${mode})`, async () => {
    let timerTurn;
    const f = createFixture({
      onTimer(observed) {
        timerTurn = observed;
      }
    });
    const entered = deferred();
    const go = deferred();
    let callingTurn;
    let returnedSettled = false;
    let leaveFinishedAtReturn = false;
    let nextHandlerStarted = false;
    let nextHandlerFollowedLeave = false;
    let nextHandlerDone;
    let callingDone;

    try {
      await f.addTimer();

      callingDone = f.serial.execute(async () => {
        callingTurn = f.serial.currentTurn;
        assert.equal(f.serial.isCurrentTurn, true);
        if (afterWait) {
          entered.resolve();
          await go.promise;
        } else {
          entered.resolve();
        }
        await f.leave();
        leaveFinishedAtReturn = f.state().leaveFinished;
        returnedSettled = true;
      });
      callingDone.catch((error) => {
        f.leaveFailed.reject(error);
      });

      await Promise.race([entered.promise, f.leaveFailed.promise]);
      if (afterWait) go.resolve();

      await Promise.race([f.leaveEntered.promise, f.leaveFailed.promise]);
      assert.equal(f.state().leaveIsSpotTurn, true, 'onLeaveActor must run inside a Spot turn');
      assert.ok(callingTurn, 'calling handler must have captured its Spot turn');
      assert.notEqual(
        f.state().leaveTurn,
        callingTurn,
        'onLeaveActor must run in a distinct turn rather than inside the calling turn'
      );
      const returnedBeforeLeave = returnedSettled;
      assert.ok(returnedBeforeLeave || callingTurn.isSuspended);

      nextHandlerDone = f.submitNextHandler(() => {
        nextHandlerStarted = true;
        nextHandlerFollowedLeave = f.state().leaveFinished;
      });
      await f.handlerAdmitted.promise;

      f.submitTimerTick();
      await f.timerAdmitted.promise;

      await flushTurns();
      assert.equal(
        nextHandlerStarted,
        false,
        'a subsequent Spot handler ran while onLeaveActor was waiting'
      );
      assert.equal(
        f.state().timerStarted,
        false,
        'a Spot timer ran while onLeaveActor was waiting'
      );
      assert.equal(
        returnedSettled,
        returnedBeforeLeave,
        'calling turn resumed while onLeaveActor was waiting'
      );
      assert.equal(f.state().overlapCount, 0, 'callbacks overlapped during onLeaveActor');

      f.leaveRelease.resolve();
      await Promise.all([callingDone, nextHandlerDone, f.timerDone.promise]);

      const snapshot = f.state();
      assert.equal(snapshot.leaveFinished, true);
      assert.equal(leaveFinishedAtReturn, !returnedBeforeLeave);
      assert.equal(nextHandlerStarted, true);
      assert.equal(
        nextHandlerFollowedLeave,
        true,
        'subsequent handler must run after onLeaveActor'
      );
      assert.equal(snapshot.timerStarted, true);
      assert.equal(snapshot.timerFollowedLeave, true, 'Spot timer must run after onLeaveActor');
      assert.equal(timerTurn.isSpotTurn, true, 'Spot timer must run inside a Spot turn');
      assert.notEqual(timerTurn.turn, snapshot.leaveTurn);
      assert.equal(snapshot.overlapCount, 0, 'no callbacks may overlap on the Spot gate');
      assert.equal(snapshot.maxConcurrent, 1, 'Spot gate must run at most one callback at a time');
      assert.equal(f.location().spotId, 'node-a');
      assert.equal(f.events.filter((event) => event === 'source-begin').length, 1);
      assert.equal(f.events.filter((event) => event === 'leave:start').length, 1);
      assert.equal(f.events.filter((event) => event === 'source-departure').length, 1);
      const leaveEndIdx = f.events.indexOf('leave:end');
      const handlerStartIdx = f.events.indexOf('handler:start');
      const timerStartIdx = f.events.indexOf('timer:start');
      assert.ok(leaveEndIdx >= 0, `missing leave:end in ${JSON.stringify(f.events)}`);
      assert.ok(
        handlerStartIdx > leaveEndIdx,
        `handler ran before leave:end: ${JSON.stringify(f.events)}`
      );
      assert.ok(
        timerStartIdx > handlerStartIdx,
        `timer ran before handler:start: ${JSON.stringify(f.events)}`
      );
    } finally {
      go.resolve();
      f.leaveRelease.resolve();
      await f.timers.dispose();
      await Promise.allSettled([callingDone, nextHandlerDone]);
    }
  });
}

for (const lifecycle of [false, true]) {
  test(`Actor membership §4.1 completion (${lifecycle ? 'lifecycle' : 'handler'})`, async () => {
    const entered = deferred();
    const release = deferred();
    const f = createFixture({
      onJoined() {
        entered.resolve();
        return release.promise;
      }
    });
    let returned = false;
    const call = () =>
      f.serial.execute(async () => {
        await f.leave();
        returned = true;
      });
    const result = lifecycle ? f.serial.executeLifecycleOperation(call) : call();
    try {
      await new Promise(setImmediate);
      assert.ok(f.events.includes('joined'));
      await entered.promise;
      assert.equal(f.location().spotId, 'node-a');
      assert.equal(returned, true);
      await result;
    } finally {
      release.resolve();
      f.leaveRelease.resolve();
    }
    await f.leaveEntered.promise;
    await f.serial.whenIdle();
    const events = [...f.events];
    await f.leave();
    assert.deepEqual(f.events, events);
  });
}

for (const mode of ['SpotWide', 'PerActor']) {
  async function runMember(f, action) {
    const turns = new framework.ZLinkSpotSerialExecutor(
      f.serial,
      framework.ZLinkUserSpotExecutionMode[mode],
      'room'
    );
    return turns.executeActor('alice', (serial) => serial.execute(action));
  }

  test(`Actor membership §4.1 remote Room leave during joined (${mode})`, async () => {
    const releaseEntry = deferred();
    const f = createFixture({ onJoined: () => releaseEntry.promise });
    const turns = new framework.ZLinkSpotSerialExecutor(
      f.serial,
      framework.ZLinkUserSpotExecutionMode[mode],
      'room'
    );
    f.leaveRelease.resolve();
    turns.setExecutionBarrier(new framework.ZLinkExecutionBarrier(mode === 'SpotWide'));
    const application = deferred();
    const runApplication = application.promise.then(() =>
      turns.executeSpot(() => f.events.push('application'))
    );
    f.source.spot.onJoinedActor = async () => {
      await f.leave();
      f.events.push('leave-returned');
      releaseEntry.resolve();
      await f.entryJoined;
      // Give Room a full application turn while its departure notification is ready.
      application.resolve();
      await f.serial.currentTurn.yieldFrameworkPromise(runApplication);
      f.events.push('joined-ending');
    };
    const manager = {
      options: { entryNodeRid: 'node-a' },
      activations: { resolve: () => f.source },
      formalRemoteActorAdmissions: {
        get: () => ({
          state: 'restoring',
          admission: { actorId: 'alice', spotId: 'room', actorRef: { nodeRid: 'source' } },
          result: { accepted: true }
        }),
        markCommitted() {}
      }
    };
    try {
      await DefaultZLinkSpotManager.prototype.finalizeActorJoinRelocation.call(
        manager,
        'game',
        'relocation',
        f.actor,
        f.actorRef,
        async () => {}
      );
      await Promise.race([f.leaveEntered.promise, f.leaveFailed.promise]);
      assert.equal(f.location().spotId, 'node-a');
      assert.deepEqual(
        f.events.filter((event) =>
          ['leave-returned', 'application', 'joined-ending', 'leave:start'].includes(event)
        ),
        ['leave-returned', 'application', 'joined-ending', 'leave:start']
      );
    } finally {
      await turns.close();
    }
  });

  test(`Actor membership §4.1 source application turn (${mode})`, async () => {
    const owner = new framework.ZLinkSpotSerialTurnExecutor();
    const turns = new framework.ZLinkSpotSerialExecutor(
      owner,
      framework.ZLinkUserSpotExecutionMode[mode],
      'room'
    );
    const f = createFixture({
      owner,
      async onJoined() {
        const reply = await turns.executeSpot(() => 'source');
        f.events.push(reply);
      }
    });
    try {
      await f.leave();
      await f.leaveEntered.promise;
      assert.ok(f.events.includes('source'));
      assert.ok(f.events.indexOf('source') < f.events.indexOf('leave:start'));
    } finally {
      f.leaveRelease.resolve();
      await turns.close();
    }
  });

  test(`Actor membership §4.1 source at admission (${mode})`, async () => {
    const f = createFixture({ onPrevious: (move) => move('other') });
    await assert.rejects(
      runMember(f, f.leave),
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
    );
    assert.equal(f.location().spotId, 'other');
    assert.deepEqual(f.events, []);
  });

  test(`Actor membership §4.1 source ownership (${mode})`, async () => {
    const failure = new Error('membership unavailable');
    const f = createFixture({
      onCommit() {
        throw failure;
      }
    });
    await runMember(f, async () => {
      await assert.rejects(
        f.leaveFrom('other'),
        (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
      );
      assert.deepEqual(f.events, []);
      await assert.rejects(f.leave(), failure);
    });
    assert.equal(f.location().spotId, 'room');
    assert.deepEqual(f.events, ['store']);
  });

  test(`Actor membership §4.1 source lifecycle order (${mode})`, async () => {
    const release = deferred();
    const f = createFixture({ onJoined: () => release.promise });
    const leaving = runMember(f, f.leave);
    try {
      await leaving;
      const close = f.serial.executeControlLifecycleOperation(() => f.events.push('closing'));
      release.resolve();
      await f.leaveEntered.promise;
      assert.ok(!f.events.includes('closing'));
      f.leaveRelease.resolve();
      await close;
      assert.ok(f.events.indexOf('leave:end') < f.events.indexOf('closing'));
    } finally {
      release.resolve();
      f.leaveRelease.resolve();
    }
  });

  test(`Actor membership §4.1 lifecycle members (${mode})`, async () => {
    const owner = new framework.ZLinkSpotSerialTurnExecutor();
    const turns = new framework.ZLinkSpotSerialExecutor(
      owner,
      framework.ZLinkUserSpotExecutionMode[mode],
      'room'
    );
    const first = createFixture({ owner });
    const second = createFixture({ owner, actorId: 'bob' });
    const callback = owner.executeLifecycleOperation(() =>
      turns.executeSpot(async () => {
        await second.leave();
        await first.leave();
        const committed = [...first.events];
        await first.leave();
        assert.deepEqual(first.events, committed);
        assert.equal(second.location().spotId, 'node-a');
        assert.equal(first.location().spotId, 'node-a');
        assert.ok(!first.events.includes('leave:start'));
        assert.ok(!second.events.includes('leave:start'));
      })
    );
    try {
      await callback;
    } finally {
      second.leaveRelease.resolve();
      first.leaveRelease.resolve();
    }
    await turns.close();
    for (const member of [first, second]) assert.equal(member.state().leaveFinished, true);
  });
}
