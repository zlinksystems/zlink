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

function createFixture({ onTimer }) {
  const events = [];
  const actorRef = { actorId: 'alice', nodeRid: 'node-a', generation: 1n };
  let location = { actor: actorRef, spotId: 'room', spotGeneration: 1n, membershipEpoch: 1n };
  const state = new ZLinkActorRuntimeState('alice');
  state.rememberMeshName('game');
  state.setNativeActorRef(actorRef);
  state.setJoinedSpot('room', undefined, 1n, 1n);
  state.setRemoteActorPacketTarget({
    routerChannelId: 'game',
    targetNodeRid: 'node-a',
    spotId: 'room'
  });

  const serial = new framework.ZLinkSpotSerialTurnExecutor();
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

  const source = {
    spotId: 'room',
    meshName: 'game',
    serial,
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
    entryNodeRid: 'node-a',
    actorTransferRuntime: {
      actorEntryNodeRid: () => 'node-a',
      clearRoutedActor() {
        events.push('source-clear');
        state.clearJoinedSpot();
      }
    }
  });

  const node = {
    status: () => ({ routingId: 'node-a', lifecycleGeneration: 1n }),
    actorLookup: () => location,
    entrySpot: () => ({ routingId: 'node-a', status: () => ({ lifecycleGeneration: 1n }) }),
    restoreActorAuthority(_id, _type, _generation, _owner, spotId, spotGeneration, epoch) {
      events.push('membership');
      location = { actor: actorRef, spotId: spotId ?? 'node-a', spotGeneration, membershipEpoch: epoch };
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
    spotNodeRuntime: () => ({ primaryMeshNode: node })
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
    spotNodeRuntime: () => ({ primaryMeshNode: node }),
    streamBindingRuntime: { async refreshActor() {} },
    boundSessionRelay: {
      clearRemoteActorPacketTarget(actorId) {
        packetRelay.clearRemoteActorPacketTarget(actorId);
      }
    }
  });

  const leaveFailed = deferred();
  leaveFailed.promise.catch(() => {});
  const coordinator = new framework.ZLinkActorNativeJoinCoordinator({
    node,
    entrySpotIdProvider: () => 'node-a',
    locationLifecycle: {
      async commitActorMembership() {
        events.push('store');
      }
    },
    localEntryJoin: (actor) =>
      entryRuntime.commitActorTransaction(actor, async () => {
        events.push('joined');
      }),
    localSourceLeave: (actor, spotId) => {
      assert.equal(spotId, 'room', 'canonical Join retains the source membership');
      return membership.notifyActorLeftAfterTransfer(spotId, actor);
    },
    reportSourceLeaveError(error) {
      leaveFailed.reject(error);
      leaveEntered.reject(error);
    }
  });

  const context = new DefaultZLinkActorContext(state, coordinator, undefined, undefined, () => 'game');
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
    serial,
    timers,
    clock,
    leaveEntered,
    leaveRelease,
    leaveFailed,
    timerAdmitted,
    handlerAdmitted,
    timerDone,
    location: () => location,
    leave: () => spotContext.leaveActor(actor),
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
    const returned = deferred();
    let callingTurn;
    let callingTurnWasSuspendedDuringLeave = false;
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
        returned.resolve();
      });
      callingDone.catch((error) => {
        entered.reject(error);
        f.leaveEntered.reject(error);
      });

      await entered.promise;
      if (afterWait) go.resolve();

      await Promise.race([f.leaveEntered.promise, f.leaveFailed.promise]);
      assert.equal(f.state().leaveIsSpotTurn, true, 'onLeaveActor must run inside a Spot turn');
      assert.ok(callingTurn, 'calling handler must have captured its Spot turn');
      assert.notEqual(
        f.state().leaveTurn,
        callingTurn,
        'onLeaveActor must run in a distinct turn rather than inside the calling turn'
      );
      callingTurnWasSuspendedDuringLeave = callingTurn.isSuspended;
      assert.equal(
        callingTurnWasSuspendedDuringLeave,
        true,
        'calling Spot turn must have yielded its gate before onLeaveActor entered'
      );
      assert.equal(
        returnedSettled,
        false,
        'calling handler continuation must not resume while onLeaveActor holds the Spot turn'
      );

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
      assert.equal(returnedSettled, false, 'calling turn resumed while onLeaveActor was waiting');
      assert.equal(f.state().overlapCount, 0, 'callbacks overlapped during onLeaveActor');

      f.leaveRelease.resolve();
      await Promise.all([callingDone, nextHandlerDone, f.timerDone.promise]);

      const snapshot = f.state();
      assert.equal(snapshot.leaveFinished, true);
      assert.equal(leaveFinishedAtReturn, true);
      assert.equal(nextHandlerStarted, true);
      assert.equal(nextHandlerFollowedLeave, true, 'subsequent handler must run after onLeaveActor');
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
      assert.ok(handlerStartIdx > leaveEndIdx, `handler ran before leave:end: ${JSON.stringify(f.events)}`);
      assert.ok(timerStartIdx > handlerStartIdx, `timer ran before handler:start: ${JSON.stringify(f.events)}`);
    } finally {
      go.resolve();
      f.leaveRelease.resolve();
      await f.timers.dispose();
      await Promise.allSettled([callingDone, nextHandlerDone]);
    }
  });
}
