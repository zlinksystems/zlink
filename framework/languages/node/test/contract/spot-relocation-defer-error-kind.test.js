const assert = require('node:assert/strict');
const test = require('node:test');

const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  ZLinkSpotRelocationCoordinationMode,
  ZLinkUserSpotExecutionMode
} = require('../../packages/framework/dist/contracts');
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
