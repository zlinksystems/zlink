import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  ZLinkSpotRelocationCoordinationMode,
  ZLinkUserSpotExecutionMode
} from '../../packages/framework/src/contracts/Configuration/ObjectRoles';
import {
  ZLinkExecutionBarrier,
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} from '../../packages/framework/src/runtime/execution';
import {
  ZLinkFrameworkInternalErrorKind,
  internalFrameworkErrorKind
} from '../../packages/framework/src/runtime/framework-errors-internal';
import { DefaultZLinkSpotManager } from '../../packages/framework/src/internal';
import { ZLinkSpotActivationRegistry } from '../../packages/framework/src/runtime/spots/spot-activation-registry';
import { ZLinkSpotActivation } from '../../packages/framework/src/runtime/spots/spot-activation-state';
import { ZLinkSpotSerialExecutor } from '../../packages/framework/src/runtime/spots/spot-serial-executor';
import { ZLinkSpotSerialTurnExecutor } from '../../packages/framework/src/runtime/spots/spot-serial-turn-executor';
import { ZLinkSpotTimerRegistry } from '../../packages/framework/src/runtime/spots/spot-timer';

const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);

interface Deferred {
  readonly promise: Promise<void>;
  resolve(): void;
}

function deferred(): Deferred {
  let resolve!: () => void;
  const promise = new Promise<void>((complete) => {
    resolve = complete;
  });
  return { promise, resolve };
}

function activation(
  serial: ZLinkSpotSerialTurnExecutor,
  timers: ZLinkSpotTimerRegistry,
  executionMode: ZLinkUserSpotExecutionMode,
  serialExecutor?: ZLinkSpotSerialExecutor
): ZLinkSpotActivation {
  return new ZLinkSpotActivation({
    meshName: 'mesh',
    spotId: 'spot-barrier' as never,
    spotType: class BarrierSpot {} as never,
    spot: {} as never,
    serial,
    serialExecutor,
    domain: {
      kind: 'user',
      executionMode,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.FrameworkManaged
    },
    timers,
    actorHandlers: {} as never,
    handlers: {} as never
  });
}

test('lifecycle seal quiesces a yielded turn and rejects its late continuation', async () => {
  const barrier = new ZLinkExecutionBarrier();
  const serial = new ZLinkSpotSerialTurnExecutor(true);
  serial.setExecutionBarrier(barrier);
  const response = deferred();
  const started = deferred();
  const events: string[] = [];

  const yielded = serial.execute(async () => {
    events.push('yielded:start');
    started.resolve();
    await serial.yieldPromise(response.promise);
    events.push('yielded:complete');
  });
  const yieldedError = yielded.then(
    () => undefined,
    (error: unknown) => error
  );
  await started.promise;
  await serial.execute(() => events.push('before-seal'));

  const seal = barrier.seal();
  const held = serial.post(() => events.push('after-abort'));
  let quiescent = false;
  const waiting = barrier.waitForQuiescence(seal).then(() => {
    quiescent = true;
  });
  await waiting;
  assert.equal(quiescent, true);
  assert.deepEqual(events, ['yielded:start', 'before-seal']);

  response.resolve();
  const error = await yieldedError;
  assert.equal(
    internalFrameworkErrorKind(error as never),
    ZLinkFrameworkInternalErrorKind.SpotMoving
  );
  assert.deepEqual(events, ['yielded:start', 'before-seal']);

  assert.equal(barrier.abort(seal), true);
  await held;
  assert.deepEqual(events, ['yielded:start', 'before-seal', 'after-abort']);
});

test('PerActor lifecycle barrier quiesces Actor, Spot, and timer lanes together', async () => {
  const spotSerial = new ZLinkSpotSerialTurnExecutor(false);
  const serialExecutor = new ZLinkSpotSerialExecutor(
    spotSerial,
    ZLinkUserSpotExecutionMode.PerActor,
    'spot-barrier'
  );
  const timers = new ZLinkSpotTimerRegistry(
    undefined,
    () => false,
    undefined,
    undefined,
    (name, operation) => serialExecutor.executeTimer(name, operation),
    (name) => serialExecutor.isTimerExecuting(name)
  );
  const state = activation(spotSerial, timers, ZLinkUserSpotExecutionMode.PerActor, serialExecutor);
  const actorDone = deferred();
  const actorStarted = deferred();
  const spotDone = deferred();
  const spotStarted = deferred();
  const timerDone = deferred();
  const timerStarted = deferred();

  const actor = state.executeActor('actor-a', (serial) =>
    serial.execute(async () => {
      actorStarted.resolve();
      await actorDone.promise;
    })
  );
  const spot = spotSerial.execute(async () => {
    spotStarted.resolve();
    await spotDone.promise;
  });
  class TimerHandler {
    async handle(): Promise<void> {
      timerStarted.resolve();
      await timerDone.promise;
    }
  }
  const timer = await timers.add(
    'heartbeat',
    1,
    undefined,
    TimerHandler as never,
    spotSerial,
    {} as never
  );
  await Promise.all([actorStarted.promise, spotStarted.promise, timerStarted.promise]);

  const seal = state.sealExecution('close');
  let quiescent = false;
  const waiting = state.waitForExecutionQuiescence(seal).then(() => {
    quiescent = true;
  });
  await Promise.resolve();
  assert.equal(quiescent, false);

  const cancelTimer = timer.cancel();
  actorDone.resolve();
  spotDone.resolve();
  timerDone.resolve();
  await Promise.all([actor, spot, cancelTimer, waiting]);
  assert.equal(quiescent, true);
  assert.equal(state.abortExecutionSeal(seal), true);
  await timers.dispose();
});

test('Spot close invokes lifecycle cleanup only after its execution seal is quiescent', async () => {
  const serial = new ZLinkSpotSerialTurnExecutor(true);
  const timers = new ZLinkSpotTimerRegistry();
  const events: string[] = [];
  const activeDone = deferred();
  const activeStarted = deferred();
  const state = new ZLinkSpotActivation({
    meshName: 'mesh',
    spotId: 'spot-close-barrier' as never,
    domain: {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.SpotWide,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.FrameworkManaged
    },
    spotType: class ClosingSpot {} as never,
    spot: {
      async onClosing() {
        events.push('closing');
      }
    } as never,
    serial,
    timers,
    actorHandlers: {} as never,
    handlers: {} as never
  });
  const manager = new DefaultZLinkSpotManager({
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: []
  });
  (manager as unknown as { activations: ZLinkSpotActivationRegistry }).activations.register(state);

  const active = serial.execute(async () => {
    events.push('active:start');
    activeStarted.resolve();
    await activeDone.promise;
    events.push('active:complete');
  });
  await activeStarted.promise;

  const closing = manager.closeUserWithAuthority(
    state.meshName,
    state.spotId,
    async (onCommitted) => {
      onCommitted();
      return {
        release: async () => {
          events.push('released');
        }
      };
    }
  );
  await Promise.resolve();
  assert.deepEqual(events, ['active:start']);

  activeDone.resolve();
  await Promise.all([active, closing]);
  assert.deepEqual(events, ['active:start', 'active:complete', 'closing', 'released']);
  await assert.rejects(
    () => serial.post(() => undefined),
    (error: unknown) => {
      assert.match((error as Error).message, /execution barrier is committed/);
      // Spot address messaging section 9 makes the closed incarnation NotFound.
      // This is completed Close, distinct from an ordinary admission rejection.
      assert.equal(
        internalFrameworkErrorKind(error as never),
        ZLinkFrameworkInternalErrorKind.RequestTargetNotFound
      );
      return true;
    }
  );
});

test('relocation abort restores only its exact barrier generation', async () => {
  const serial = new ZLinkSpotSerialTurnExecutor(false);
  const timers = new ZLinkSpotTimerRegistry();
  const state = activation(serial, timers, ZLinkUserSpotExecutionMode.PerActor);

  const first = await state.captureRelocation();
  assert.equal(state.abortRelocation(first), true);

  const second = await state.captureRelocation();
  let admitted = false;
  const held = serial.post(() => {
    admitted = true;
  });
  await Promise.resolve();
  assert.equal(state.abortRelocation(first), false);
  assert.equal(admitted, false);

  assert.equal(state.abortRelocation(second), true);
  await held;
  assert.equal(admitted, true);
  await timers.dispose();
});

for (const executionMode of [
  ZLinkUserSpotExecutionMode.PerActor,
  ZLinkUserSpotExecutionMode.SpotWide
]) {
  test(`${executionMode} relocation seal and its member Actor turns`, async () => {
    const perActor = executionMode === ZLinkUserSpotExecutionMode.PerActor;
    const spotSerial = new ZLinkSpotSerialTurnExecutor(!perActor);
    const serialExecutor = new ZLinkSpotSerialExecutor(spotSerial, executionMode, 'spot-barrier');
    const timers = new ZLinkSpotTimerRegistry();
    const state = activation(spotSerial, timers, executionMode, serialExecutor);
    const events: string[] = [];
    const settle = () => new Promise<void>((resolve) => setImmediate(resolve));
    const actorTurn = (label: string, operation?: () => Promise<void>) =>
      state.executeActor('actor-a', (serial) =>
        serial.execute(async () => {
          events.push(label);
          await operation?.();
        })
      );
    const release = deferred();
    const running = actorTurn('running', () => release.promise);
    await settle();
    const capturing = state.captureRelocation().then((capture) => {
      events.push('sealed');
      return capture;
    });
    const spotTurn = spotSerial
      .execute(() => events.push('spot'))
      .catch(() => events.push('moved'));
    await settle();
    // Only a PerActor Spot reaches its seal while a member Actor's turn runs.
    assert.deepEqual(events, perActor ? ['running', 'sealed'] : ['running']);
    release.resolve();
    await running;
    const capture = await capturing;
    assert.equal(state.isRelocated, false);
    assert.equal(await state.commitRelocation(capture), true);
    assert.equal(state.isRelocated, true);
    await spotTurn;
    assert.deepEqual(events, ['running', 'sealed', 'moved']);

    if (perActor) {
      await actorTurn('after');
      await spotSerial.executeForMember(() => events.push('disconnected'));
      await spotSerial.executeDeparture(() => events.push('departed'));
      assert.deepEqual(events.slice(3), ['after', 'disconnected', 'departed']);
    } else {
      await assert.rejects(actorTurn('after'), /execution barrier is committed/);
      await assert.rejects(
        spotSerial.executeForMember(() => events.push('disconnected')),
        /execution barrier is committed/
      );
      await assert.rejects(
        spotSerial.executeDeparture(() => events.push('departed')),
        /execution barrier is committed/
      );
    }
    await assert.rejects(
      spotSerial.executeLifecycleOperation(() => undefined),
      /execution barrier is committed/
    );
  });
}
