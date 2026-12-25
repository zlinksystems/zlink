const assert = require('node:assert/strict');
const { createHook } = require('node:async_hooks');
const { Injectable, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../../packages/framework/dist');
const nestjs = require('../../../packages/nestjs/dist');
const { fixedRidHostClock, finishFixedRidHostStartup } = require('../../helpers/fixed-rid-host-clock');
const { MemoryRelocationStore } = require('./instance-relocation-memory-store');

const mode = process.argv[2] ?? 'normal';
const resources = new Map();
const tracking = createHook({
  init(id, type, _trigger, resource) {
    const stack = new Error().stack;
    if (/packages\/(framework|nestjs)\/dist\/|node_modules\/@zlink-systems\/zlink\//.test(stack)) {
      resources.set(id, { type, resource });
    }
  },
  destroy(id) { resources.delete(id); }
}).enable();
const initialized = [];
const closed = [];
class Tick { async handle() {} }
class TimedSpot {
  async onInitialize() {
    await this.context.addTimer('shutdown-regression', 1000, Tick);
    initialized.push(this.constructor.name);
  }
  async onClosing(context, cleanupSignal) {
    closed.push([this.constructor.name, context.reason]);
    if (this instanceof UserSpot && mode === 'failure') throw new Error('closing regression');
    if (this instanceof UserSpot && mode === 'deadline') {
      await new Promise((resolve, reject) => {
        cleanupSignal.addEventListener('abort', () => reject(cleanupSignal.reason), { once: true });
      });
    }
  }
}
class EntrySpot extends TimedSpot {}
class UserSpot extends TimedSpot {}
class InstanceSpot extends TimedSpot {}
for (const type of [EntrySpot, UserSpot, InstanceSpot]) Injectable({ scope: Scope.TRANSIENT })(type);

async function main() {
  const hostClock = fixedRidHostClock();
  const builder = nestjs.zlinkFramework().options({
    locations: { useInMemoryStores: true, options: { ownerLeaseFencingMarginMs: 1_100 } }
  }).addRelocationStore(new MemoryRelocationStore());
  builder.addRouteMesh('shutdown-test')
    .listen('tcp://127.0.0.1:0')
    .routingId('shutdown-node')
    .objects().server()
    .addEntrySpot(EntrySpot, 'player')
    .addSpotFactory('user', UserSpot, factory => factory.disableRelocation())
    .addInstanceSpotFactory('instance', InstanceSpot, factory => factory.disableRelocation());
  class AppModule {}
  Module({
    imports: [nestjs.ZLinkModule.forRoot(builder.build())],
    providers: [EntrySpot, UserSpot, InstanceSpot, Tick]
  })(AppModule);
  const app = await NestFactory.createApplicationContext(AppModule, { logger: false, abortOnError: false });
  await finishFixedRidHostStartup(
    app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME),
    hostClock,
    framework.ZLinkFrameworkRuntimeState.Preparing
  );
  const runtime = app.get(nestjs.ZLINK_FRAMEWORK_RUNTIME);
  await runtime.spotNodeRuntime.ensureEntryActivation('shutdown-test');
  await app.get(nestjs.ZLINK_SPOT_MANAGER).create('user').inMesh('shutdown-test').submit();
  // Isolate host teardown from remote Instance placement and admission.
  await runtime.spotManager.materializeInstance('shutdown-test', 'instance', 'shutdown-instance');
  assert.deepEqual(initialized.sort(), ['EntrySpot', 'InstanceSpot', 'UserSpot']);
  let contextDisposes = 0;
  const disposeContext = runtime.context.dispose.bind(runtime.context);
  runtime.context.dispose = async () => {
    contextDisposes++;
    if (mode === 'failure' && contextDisposes === 1) throw new Error('context dispose failed once');
    await disposeContext();
  };
  const existing = mode === 'normal' ? undefined : runtime.shutdown({ deadlineMs: mode === 'deadline' ? 50 : 5000 });
  const joined = existing === undefined ? undefined : runtime.shutdown();
  await app.close();
  const terminal = await runtime.shutdown();
  if (existing) {
    assert.equal(await existing, await joined, 'in-progress shutdown requests share their result');
    assert.deepEqual(await existing, terminal, 'explicit cleanup preserves the drain outcome and reason');
  }
  assert.equal(runtime.executionState, undefined, 'explicit cleanup releases the remaining execution state');
  assert.equal(contextDisposes, mode === 'failure' ? 2 : 1,
    mode === 'failure' ? 'failed context cleanup is retried within shutdown' : 'successful context cleanup is shared');
  assert.equal(terminal.outcome, mode === 'normal' || mode === 'shared'
    ? framework.ZLinkFrameworkTerminationOutcome.Stopped : framework.ZLinkFrameworkTerminationOutcome.ForceStopped);
  assert.equal(terminal.reason, mode === 'failure'
    ? framework.ZLinkFrameworkTerminationReason.TeardownFailed
    : mode === 'deadline' ? framework.ZLinkFrameworkTerminationReason.DeadlineExceeded
      : framework.ZLinkFrameworkTerminationReason.None);
  if (mode !== 'deadline') {
    assert.deepEqual(closed.map(([name]) => name).sort(), initialized);
    assert.ok(closed.every(([, reason]) => reason === framework.ZLinkSpotCloseReason.HostShutdown));
  }
  await new Promise(resolve => setImmediate(resolve));
  await new Promise(resolve => setImmediate(resolve));
  const owned = new Set([...resources.values()].map(entry => entry.resource));
  const handles = process._getActiveHandles().filter(handle => owned.has(handle));
  const timers = [...resources.values()].filter(({ type, resource }) =>
    type === 'Timeout' && resource.hasRef() && !resource._destroyed);
  assert.deepEqual(handles, [], 'framework-owned active handles after app.close');
  assert.deepEqual(timers, [], 'framework-owned referenced timers after app.close');
  tracking.disable();
  console.log(JSON.stringify({ mode, terminal, closed, handles: handles.length, timers: timers.length }));
}
main().catch(error => { console.error(error); process.exitCode = 1; });
