const {
  observeDiagnosticSubmissions,
  debugArguments
} = require('./helpers/diagnostic-submissions.cjs');
const assert = require('node:assert/strict');
const test = require('node:test');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const { isDeadlineExceededError } = require('../../packages/framework/dist/runtime/abort');
const { zlinkStreamConnectorFactory } = require('../../packages/stream-connector/dist');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');

const testOptions = { timeout: 10000 };
const meshName = 'play';
const listenerName = 'gateway';
const deadlineMs = 250;
const meshDrain = 'host.route_mesh_drain';
const meshShutdown = ['host.mesh_shutdown', meshName];
const streamDrain = 'host.unscoped_stream_drain';

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function heldCallback() {
  const entered = deferred();
  const released = deferred();
  return {
    entered: entered.promise,
    release: released.resolve,
    async wait() {
      entered.resolve();
      await released.promise;
    }
  };
}

function captureDeadlineDiagnostics(t, enabled = true) {
  const previous = process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
  process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = enabled ? '1' : '0';
  t.after(() => {
    if (previous === undefined) delete process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION;
    else process.env.ZLINK_DEBUG_FRAMEWORK_RELOCATION = previous;
  });

  const records = [];
  observeDiagnosticSubmissions((record) => {
    const [prefix, marker, detail] = debugArguments(record);
    if (prefix !== '[zlink.runtime.relocation]') return;
    if (marker === 'shutdown_deadline_exceeded') records.push(detail);
  }, t.mock);
  return { records };
}

async function createApp(builder, providers = []) {
  class AppModule {}
  Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers })(AppModule);
  return NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false
  });
}

async function assertDeadline(shutdown, records, stages) {
  assert.deepEqual(await shutdown, {
    outcome: framework.ZLinkFrameworkTerminationOutcome.ForceStopped,
    reason: framework.ZLinkFrameworkTerminationReason.DeadlineExceeded
  });
  if (stages.length === 0) {
    assert.deepEqual(records, []);
    return;
  }
  assert.equal(records.length, 1, 'expected one terminal deadline diagnostic');
  const { pendingSteps } = records[0];
  assert.deepEqual(
    pendingSteps.map(({ stage, meshName }) => [stage, meshName]),
    stages.map(([stage, meshName]) => [stage, meshName])
  );
  for (const { stage, elapsedMs } of pendingSteps) {
    assert.ok(elapsedMs > 0 && elapsedMs <= deadlineMs, `${stage}: elapsedMs=${elapsedMs}`);
  }
}

test(
  'shutdown deadline diagnostics include RouteMesh drain and Spot cleanup',
  testOptions,
  async (t) => {
    const closing = heldCallback();
    const closingDeadline = deferred();
    let closingSignal;
    class Spot {
      async onClosing(context, cleanupSignal) {
        closingSignal = cleanupSignal;
        closingDeadline.resolve(context.deadline);
        await closing.wait();
      }
    }
    Injectable({ scope: Scope.TRANSIENT })(Spot);
    const builder = nest.zlinkFramework().options({ locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() } });
    builder
      .addRouteMesh(meshName)
      .listen('tcp://127.0.0.1:0')
      .setRoutingIdPrefix(meshName)
      .objects()
      .server()
      .addSpotFactory('room', Spot, (factory) => factory.disableRelocation());
    const app = await createApp(builder, [Spot]);
    try {
      await app.get(nest.ZLINK_SPOT_MANAGER).create('room').inMesh(meshName).submit();
      const { records } = captureDeadlineDiagnostics(t);
      const baseNow = Date.now();
      let elapsed = Math.trunc(performance.now());
      t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: baseNow });
      t.mock.method(performance, 'now', () => elapsed);
      const shutdown = app.get(nest.ZLINK_FRAMEWORK_RUNTIME).shutdown({ deadlineMs });
      await closing.entered;
      const deadline = await closingDeadline.promise;
      elapsed += deadlineMs;
      t.mock.timers.tick(Math.max(0, deadline.getTime() - Date.now()));
      assert.equal(closingSignal?.aborted, true, 'shutdown deadline must abort onClosing signal');
      closing.release();
      assert.deepEqual(await shutdown, {
        outcome: framework.ZLinkFrameworkTerminationOutcome.ForceStopped,
        reason: framework.ZLinkFrameworkTerminationReason.DeadlineExceeded
      });
      assert.ok(
        Date.now() >= deadline.getTime(),
        'shutdown completed before its absolute deadline'
      );
      assert.equal(records.length, 1, 'expected one terminal deadline diagnostic');
    } finally {
      t.mock.timers.reset();
      closing.release();
      await app.close();
    }
  }
);

for (const scoped of [false, true]) {
  test(
    `shutdown deadline diagnostics include ${scoped ? 'mesh Session barrier' : 'unscoped Stream drain'}`,
    testOptions,
    async (t) => {
      const connected = deferred();
      const disconnected = heldCallback();
      class SessionFactory {
        async create(context) {
          return {
            context,
            async onConnected() {
              connected.resolve();
            },
            async onDisconnected() {
              await disconnected.wait();
            }
          };
        }
      }
      const builder = nest.zlinkFramework();
      const stream = builder
        .addStreamNode(listenerName)
        .bind('ws://127.0.0.1:0')
        .registerSession(SessionFactory);
      if (scoped) {
        builder.options({ locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() } });
        builder.addRouteMesh(meshName).listen('tcp://127.0.0.1:0').objects().client();
        stream.enableActorDispatch();
      }
      const app = await createBrowserSafeStreamApp(
        () => createApp(builder, [SessionFactory]),
        listenerName
      );
      const runtime = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
      const { endpoint } = runtime.getListenerStatus('stream', listenerName);
      const client = zlinkStreamConnectorFactory.create({ endpoint });
      try {
        await client.connect();
        await connected.promise;
        const { records } = captureDeadlineDiagnostics(t);
        const baseNow = Date.now();
        let elapsed = Math.trunc(performance.now());
        t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: baseNow });
        t.mock.method(performance, 'now', () => elapsed);
        const shutdown = runtime.shutdown({ deadlineMs });
        await disconnected.entered;
        elapsed += deadlineMs;
        t.mock.timers.tick(deadlineMs);
        disconnected.release();
        await assertDeadline(
          shutdown,
          records,
          scoped
            ? [[meshDrain], meshShutdown, ['session_barrier.notify', meshName]]
            : [[meshDrain], [streamDrain]]
        );
      } finally {
        t.mock.timers.reset();
        disconnected.release();
        try {
          await client.close();
        } finally {
          await app.close();
        }
      }
    }
  );
}

async function unexpectedStoreOperation() {
  assert.fail('shutdown of an idle host must not access the Location Store');
}

for (const [mode, enabled, timerFirst] of [
  ['timer', true, true],
  ['late completion', true, false],
  ['disabled, timer first', false, true],
  ['disabled, late completion', false, false]
]) {
  test(`shutdown deadline diagnostics for host teardown (${mode})`, testOptions, async (t) => {
    const disposal = heldCallback();
    const store = {
      read: unexpectedStoreOperation,
      write: unexpectedStoreOperation,
      scan: unexpectedStoreOperation,
      dispose: disposal.wait
    };
    const app = await createApp(nest.zlinkFramework().addLocationStore(store));
    try {
      const { records } = captureDeadlineDiagnostics(t, enabled);
      const runtime = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
      t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
      let elapsed = 0;
      t.mock.method(performance, 'now', () => elapsed);
      const abort = t.mock.method(AbortController.prototype, 'abort');
      const shutdown = runtime.shutdown({ deadlineMs });
      const deadline = runtime.status.deadline.getTime();
      await disposal.entered;
      elapsed = deadlineMs;
      if (timerFirst) t.mock.timers.tick(deadline - Date.now());
      else t.mock.timers.setTime(deadline);
      assert.equal(Date.now(), deadline);
      assert.equal(
        abort.mock.calls.some(({ arguments: [reason] }) => isDeadlineExceededError(reason)),
        timerFirst
      );
      disposal.release();
      await assertDeadline(
        shutdown,
        records,
        enabled ? [['host.teardown'], ['owner_cleanup.store']] : []
      );
    } finally {
      disposal.release();
      await app.close();
    }
  });
}

test('shutdown deadline diagnostics omit a normal shutdown', testOptions, async (t) => {
  const app = await createApp(nest.zlinkFramework());
  const { records } = captureDeadlineDiagnostics(t);
  try {
    assert.deepEqual(await app.get(nest.ZLINK_FRAMEWORK_RUNTIME).shutdown(), {
      outcome: framework.ZLinkFrameworkTerminationOutcome.Stopped,
      reason: framework.ZLinkFrameworkTerminationReason.None
    });
    assert.deepEqual(records, []);
  } finally {
    await app.close();
  }
});

test('Host relocation section 14 closing workers', testOptions, async (t) => {
  const { ZLinkWorkerRuntime } = require('../../packages/framework/dist/runtime/workers');
  const drain = ZLinkWorkerRuntime.prototype.drain;
  const draining = deferred();
  t.mock.method(ZLinkWorkerRuntime.prototype, 'drain', function () {
    draining.resolve();
    return drain.call(this);
  });
  const held = heldCallback();
  let result;
  let failed = false;
  class Failed {
    async onClosing() {
      failed = true;
      throw new Error('closing failed');
    }
  }
  class Other {
    async onClosing() {
      result = this.context
        .runIoWorker(async (signal) => {
          await held.wait();
          return !signal.aborted;
        })
        .submit();
      result.catch(() => {});
    }
  }
  for (const spot of [Failed, Other]) Injectable({ scope: Scope.TRANSIENT })(spot);
  const builder = nest.zlinkFramework().options({ locations: { storeInstance: new framework.ZLinkInMemoryLocationStore() } });
  builder
    .addRouteMesh(meshName)
    .listen('tcp://127.0.0.1:0')
    .setRoutingIdPrefix(meshName)
    .objects()
    .server()
    .addSpotFactory('broken', Failed, (factory) => factory.disableRelocation())
    .addSpotFactory('other', Other, (factory) => factory.disableRelocation());
  const app = await createApp(builder, [Failed, Other]);
  try {
    for (const type of ['broken', 'other'])
      await app.get(nest.ZLINK_SPOT_MANAGER).create(type).inMesh(meshName).submit();
    const shutdown = app.get(nest.ZLINK_FRAMEWORK_RUNTIME).shutdown({ deadlineMs: 5000 });
    await Promise.all([held.entered, draining.promise]);
    assert.equal(failed, true);
    held.release();
    assert.equal(await result, true);
    assert.equal((await shutdown).reason, framework.ZLinkFrameworkTerminationReason.TeardownFailed);
  } finally {
    held.release();
    await app.close();
  }
});
