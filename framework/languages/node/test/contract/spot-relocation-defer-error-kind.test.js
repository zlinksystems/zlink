const assert = require('node:assert/strict');
const test = require('node:test');

const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotRelocationCoordinationMode,
  ZLinkSpotRelocationReadyOutcome,
  ZLinkUserSpotExecutionMode
} = require('../../packages/framework/dist/contracts');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  encodeChannelPublishEnvelopeParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const {
  ZLinkSpotActivationLifecycle
} = require('../../packages/framework/dist/runtime/spots/spot-activation');
const {
  ZLinkSpotActivation
} = require('../../packages/framework/dist/runtime/spots/spot-activation-state');
const {
  createEntrySpotContext,
  createInstanceSpotContext,
  createSpotContext
} = require('../../packages/framework/dist/runtime/spots/spot-context');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
const {
  ZLinkSpotSubscriptionDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-subscription-dispatch');

function isInvalidOperation(error) {
  return (
    error instanceof ZLinkFrameworkException &&
    error.kind === ZLinkFrameworkErrorKind.InvalidOperation
  );
}

function createActivation(domain, spotId) {
  const completions = [];
  const serial = new ZLinkSpotSerialTurnExecutor(
    domain.kind !== 'user' || domain.executionMode === ZLinkUserSpotExecutionMode.SpotWide,
    spotId
  );
  const activation = new ZLinkSpotActivation({
    meshName: 'mesh-a',
    spotId,
    domain,
    spotType: class TestSpot {},
    spot: {
      async onRelocationReadyCompleted(completion) {
        completions.push(completion.outcome);
      }
    },
    serial,
    timers: {
      dispose: async () => undefined
    },
    actorHandlers: {},
    handlers: {}
  });
  return { activation, serial, completions };
}

function baseContextOptions(overrides = {}) {
  return {
    meshName: 'mesh-a',
    spotId: 'spot-1',
    objectGeneration: 1n,
    nodeRid: 'node-a',
    handlers: {},
    outbound: {},
    timers: {},
    serial: {},
    getSpot: () => ({}),
    getEntrySpot: () => ({}),
    spotNodeName: 'mesh-a',
    workerRuntime: {},
    leaveActor: async () => undefined,
    close: async () => true,
    ...overrides
  };
}

for (const testCase of [
  {
    name: 'FrameworkManaged SpotWide User Spot',
    spotId: 'user-framework-managed',
    domain: {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.SpotWide,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.FrameworkManaged
    }
  },
  {
    name: 'PerActor User Spot with FrameworkManaged mode',
    spotId: 'user-per-actor-framework-managed',
    domain: {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.PerActor,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.FrameworkManaged
    }
  },
  {
    name: 'PerActor User Spot with ApplicationSignaled mode',
    spotId: 'user-per-actor-application-signaled',
    domain: {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.PerActor,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
    }
  },
  {
    name: 'Instance Spot',
    spotId: 'instance-spot',
    domain: {
      kind: 'instance',
      objectGeneration: 1n
    }
  }
]) {
  test(`relocationReady().defer() rejects with InvalidOperation for ${testCase.name} without side effects`, async () => {
    const { activation, serial, completions } = createActivation(testCase.domain, testCase.spotId);
    await serial.execute(() => {
      assert.throws(() => activation.relocationReadyCall().defer(), isInvalidOperation);
      assert.doesNotThrow(() => activation.ensureContextOperationAllowed());
      assert.equal(activation.executionBarrier.isSealed, false);
      const pending = [];
      serial.visitPendingApplication((record) => pending.push(record));
      assert.equal(pending.length, 0);
    });
    await serial.whenIdle();
    assert.equal(serial.hasPendingWork, false);
    assert.deepEqual(completions, []);
  });
}

test('Entry Spot and Instance Spot contexts do not expose relocationReady', () => {
  const entryContext = createEntrySpotContext(baseContextOptions());
  const instanceContext = createInstanceSpotContext(baseContextOptions());
  assert.equal('relocationReady' in entryContext, false);
  assert.equal('relocationReady' in instanceContext, false);
});

test('User Spot context without relocationReady rejects defer() with InvalidOperation', () => {
  const context = createSpotContext(baseContextOptions());
  const call = context.relocationReady();
  assert.equal(typeof call.defer, 'function');
  assert.throws(() => call.defer(), isInvalidOperation);
});

test('User Spot context rejects relocationReady().defer() before activation with InvalidOperation', async () => {
  const runner = new ZLinkRuntimeTaskRunner(
    new ZLinkRuntimeTaskErrorSink(),
    new AbortController().signal
  );

  for (const mode of ['native', 'without-native', 'relocation']) {
    let deferReached = false;
    class PrematureDeferSpot {
      constructor(context) {
        const call = context.relocationReady();
        assert.equal(typeof call.defer, 'function');
        deferReached = true;
        call.defer();
      }
    }
    const lifecycle = new ZLinkSpotActivationLifecycle({
      detachedTaskRunner: runner,
      workerRuntime: {},
      createNativeSpot:
        mode === 'without-native'
          ? undefined
          : () => ({
              lifecycleGeneration: 1n,
              dispose: async () => undefined
            }),
      locationClaim: {
        enabled: mode !== 'without-native',
        claimUserSpot: async () => ({ claimed: true, meshName: 'mesh-a' }),
        release: async () => undefined
      },
      leaveActor: async () => undefined,
      requestContextClose: async () => true,
      registerActivation: async () => undefined,
      releaseLocation: async () => undefined
    });

    const pending =
      mode === 'relocation'
        ? lifecycle.materializeRelocation(
            'mesh-a',
            'user_spot',
            'test-spot',
            PrematureDeferSpot,
            `pre-activation-${mode}`,
            1n,
            1n,
            []
          )
        : lifecycle.create('mesh-a', PrematureDeferSpot, `pre-activation-${mode}`, {});
    await assert.rejects(pending, isInvalidOperation, `Expected InvalidOperation for ${mode}`);
    assert.equal(deferReached, true, `Expected defer() to be reached for ${mode}`);
  }
});

test('ApplicationSignaled defer() rejects invalid turn contexts and duplicates with InvalidOperation', async () => {
  const { activation, serial, completions } = createActivation(
    {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.SpotWide,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
    },
    'user-app-signaled'
  );

  assert.throws(() => activation.relocationReadyCall().defer(), isInvalidOperation);
  assert.equal(activation.executionBarrier.isSealed, false);
  assert.deepEqual(completions, []);

  await serial.execute(() => {
    const call = activation.relocationReadyCall();
    call.defer();
    assert.throws(() => call.defer(), isInvalidOperation);
  });
});

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function createSubscriptionFixture(spotId, onHandle, onCompletion) {
  const completions = [];
  const serial = new ZLinkSpotSerialTurnExecutor(true, spotId);
  const spot = {
    context: undefined,
    async onRelocationReadyCompleted(completion) {
      completions.push(completion.outcome);
      await onCompletion?.(completion);
    }
  };
  const activation = new ZLinkSpotActivation({
    meshName: 'mesh-a',
    spotId,
    domain: {
      kind: 'user',
      executionMode: ZLinkUserSpotExecutionMode.SpotWide,
      relocationCoordinationMode: ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
    },
    spotType: class TestSpot {},
    spot,
    serial,
    timers: {
      captureRelocation: async () => [],
      abortRelocation: () => undefined,
      commitRelocation: async () => undefined,
      dispose: async () => undefined
    },
    actorHandlers: {},
    handlers: {}
  });
  spot.context = createSpotContext(
    baseContextOptions({
      spotId,
      serial,
      getSpot: () => spot,
      relocationReady: () => activation.relocationReadyCall(),
      ensureOperationAllowed: () => activation.ensureContextOperationAllowed()
    })
  );
  class TestSubscriptionHandler {
    handle(target, event, context) {
      return onHandle(target, event, context);
    }
  }
  const dispatch = new ZLinkSpotSubscriptionDispatch({
    nativeSpot: {
      setSubscription() {},
      unsetSubscription() {},
      subscribe() {
        return false;
      }
    },
    createTopicMessage: () => ({ close() {} }),
    serial,
    getTarget: () => spot,
    waitIdle: () => serial.whenIdle()
  });
  dispatch.configure([
    {
      kind: 'subscribe',
      channelName: 'events',
      topic: 'room.state',
      handlerType: TestSubscriptionHandler
    }
  ]);
  const dispatchPublish = (payload) => {
    const parts = encodeChannelPublishEnvelopeParts(
      'events',
      'room.state',
      'StateChanged',
      payload,
      undefined,
      false
    ).map((part) => ZLinkBufferMessage.from(part));
    return dispatch.dispatchRecord('room.state', parts, 'node-b');
  };
  return { spot, serial, activation, completions, dispatchPublish };
}

for (const timing of ['sync', 'after-await']) {
  test(`subscription handler relocationReady().defer() (${timing}) holds relocation barrier until completion`, async () => {
    const beforeDefer = deferred();
    const afterDefer = deferred();
    const handlerDeferred = deferred();
    const completionStarted = deferred();
    const releaseCompletion = deferred();
    const { spot, serial, activation, completions, dispatchPublish } = createSubscriptionFixture(
      `user-sub-defer-${timing}`,
      async (target) => {
        if (timing === 'after-await') await beforeDefer.promise;
        target.context.relocationReady().defer();
        assert.throws(() => target.context.relocationReady(), isInvalidOperation);
        assert.throws(() => target.context.outbound, isInvalidOperation);
        handlerDeferred.resolve();
        await afterDefer.promise;
      },
      async () => {
        completionStarted.resolve();
        await releaseCompletion.promise;
      }
    );

    const pending = dispatchPublish({ step: timing });
    pending.catch(() => {});
    const pendingFailure = pending.then(
      () => new Promise(() => {}),
      (error) => {
        throw error;
      }
    );
    pendingFailure.catch(() => {});
    try {
      if (timing === 'after-await') {
        assert.equal(activation.executionBarrier.isSealed, false);
        beforeDefer.resolve();
      }
      await Promise.race([handlerDeferred.promise, pendingFailure]);

      assert.equal(activation.executionBarrier.isSealed, true);
      await assert.rejects(() => activation.captureRelocation(), /already sealed/);
      assert.deepEqual(completions, []);

      afterDefer.resolve();
      await pending;
      await completionStarted.promise;

      assert.equal(activation.executionBarrier.isSealed, true);
      await assert.rejects(() => activation.captureRelocation(), /already sealed/);
      assert.deepEqual(completions, [ZLinkSpotRelocationReadyOutcome.Continued]);

      releaseCompletion.resolve();
      await serial.whenIdle();
      assert.equal(activation.executionBarrier.isSealed, false);

      const capture = await activation.captureRelocation();
      assert.equal(activation.abortRelocation(capture), true);
      assert.equal(activation.executionBarrier.isSealed, false);
      assert.ok(spot.context);
    } finally {
      beforeDefer.resolve();
      afterDefer.resolve();
      releaseCompletion.resolve();
      await Promise.allSettled([pending, serial.whenIdle()]);
    }
  });
}

test('subscription handler await continuation satisfies active waitForRelocationBoundary and blocks captureRelocation until turn ends', async () => {
  const beforeDefer = deferred();
  const afterDefer = deferred();
  const handlerEntered = deferred();
  let captured = false;
  const { serial, activation, completions, dispatchPublish } = createSubscriptionFixture(
    'user-sub-defer-waiter',
    async (target) => {
      handlerEntered.resolve();
      await beforeDefer.promise;
      target.context.relocationReady().defer();
      assert.throws(() => target.context.relocationReady(), isInvalidOperation);
      await afterDefer.promise;
    }
  );

  const boundaryAbort = new AbortController();
  const waiting = activation.waitForRelocationBoundary(boundaryAbort.signal);
  waiting.catch(() => {});
  const pending = dispatchPublish({ step: 'waiter' });
  pending.catch(() => {});
  const pendingFailure = pending.then(
    () => new Promise(() => {}),
    (error) => {
      throw error;
    }
  );
  pendingFailure.catch(() => {});
  try {
    await Promise.race([handlerEntered.promise, pendingFailure]);
    beforeDefer.resolve();
    assert.equal(await Promise.race([waiting, pendingFailure]), true);

    const capturing = activation.captureRelocation().then((capture) => {
      captured = true;
      return capture;
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(captured, false);

    afterDefer.resolve();
    await pending;
    const capture = await capturing;
    assert.equal(captured, true);
    assert.equal(activation.abortRelocation(capture), true);
    await activation.completeConsumedRelocationBoundary(ZLinkSpotRelocationReadyOutcome.Continued);
    await serial.whenIdle();
    assert.deepEqual(completions, [ZLinkSpotRelocationReadyOutcome.Continued]);
  } finally {
    boundaryAbort.abort();
    beforeDefer.resolve();
    afterDefer.resolve();
    await Promise.allSettled([waiting, pending, serial.whenIdle()]);
  }
});

test('relocationReady().defer() outside subscription handler turn rejects with InvalidOperation', async () => {
  const detachedResult = deferred();
  const { spot, serial, activation, completions, dispatchPublish } = createSubscriptionFixture(
    'user-sub-defer-outside',
    async (target) => {
      setImmediate(() => {
        try {
          target.context.relocationReady().defer();
          detachedResult.resolve(undefined);
        } catch (error) {
          detachedResult.resolve(error);
        }
      });
    }
  );

  await dispatchPublish({ step: 'outside' });
  await serial.whenIdle();

  const detachedError = await detachedResult.promise;
  assert.equal(isInvalidOperation(detachedError), true);
  assert.throws(() => spot.context.relocationReady().defer(), isInvalidOperation);
  assert.equal(activation.executionBarrier.isSealed, false);
  assert.deepEqual(completions, []);
});
