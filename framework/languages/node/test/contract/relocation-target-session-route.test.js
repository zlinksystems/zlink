const { inspectRuntime } = require('../../packages/framework/dist/runtime/internal-observation');
const assert = require('node:assert/strict');
const test = require('node:test');

const { fixture } = require('./helpers/relocation-session-target');

test('target waits for Session owner route before READY and first boundSession push', async () => {
  const f = fixture();
  let terminal = false;
  const operation = f.prepareTarget().then(value => { terminal = true; return value; });
  await f.restored.promise;
  // Allow the continuation after Restore to reach the route check without a clock delay.
  await new Promise(resolve => setImmediate(resolve));
  if (terminal) await f.session.send({ value: 1 }).packetName('Push').submit();
  assert.equal(terminal, false, 'READY must wait for Session owner route');
  await f.requested.promise;
  f.connect();
  assert.equal((await operation).kind, 'ready');
  await f.session.send({ value: 1 }).packetName('Push').submit();
  assert.deepEqual(f.events, ['reconcile']);
});




for (const terminal of ['deadline', 'shutdown']) {
  test(`target ${terminal} rejects READY explicitly and discards restored staging`, async () => {
    const f = fixture();
    const errors = require('../../packages/framework/dist/contracts');
    const timeout = require('../../packages/framework/dist/runtime/foundation/operation-registry');
    let rejectRoute;
    f.node.waitForPeerRoute = (_peer, _generation, _deadline, signal) =>
      new Promise((_resolve, reject) => {
        rejectRoute = reject;
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
    const operation = f.prepareTarget();
    f.runtime.targetPrepareOperations.set('attempt', { promise: operation });
    let failed;
    const delivered = f.runtime.deliverTargetReady('mesh', 'attempt', f.prepare,
      { reply(bytes) {
        failed = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec').decodeMaintenanceRelocationControl(bytes);
        return require('../../packages/framework/dist/runtime/backend/runtime-values').SubmitResult.Ok;
      } }, operation);
    await f.requested.promise;
    if (terminal === 'deadline') rejectRoute(new timeout.OperationTimeoutError(1n));
    else await f.runtime.drainTargetAttempts();
    await delivered;
    assert.equal(failed.kind, 'failed');
    assert.equal(f.runtime[inspectRuntime]().targetStages, 0);
    assert.equal(f.runtime[inspectRuntime]().targetAssemblies, 0);
    assert.equal(f.events.filter(e => e === 'abort').length, 1);
    if (terminal === 'deadline') {
      await assert.rejects(operation, error => error.kind === errors.ZLinkFrameworkErrorKind.DeadlineExceeded);
    }
  });
}

test('target shutdown during payload assembly sends ShuttingDown and removes assembly state', async () => {
  const f = fixture();
  const { ZLinkRelocationPayloadAssembly } = require('../../packages/framework/dist/runtime/host/relocation-direct-transfer');
  f.runtime.targetAssemblies.set('attempt', { assembly: new ZLinkRelocationPayloadAssembly(1, 1, 0) });
  const operation = f.prepareTarget();
  f.runtime.targetPrepareOperations.set('attempt', { promise: operation });
  const failure = assert.rejects(operation, error => error.kind ===
    require('../../packages/framework/dist/contracts').ZLinkFrameworkErrorKind.ShuttingDown);
  await f.runtime.drainTargetAttempts();
  await failure;
  assert.equal(f.runtime[inspectRuntime]().targetAssemblies, 0);
});

test('a ready notification after the source deadline cannot produce READY', async (t) => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const f = fixture();
  const operation = f.prepareTarget();
  await f.requested.promise;
  now += 10001;
  f.connect();
  await assert.rejects(operation, error => error.kind ===
    require('../../packages/framework/dist/contracts').ZLinkFrameworkErrorKind.DeadlineExceeded);
  assert.equal(f.runtime[inspectRuntime]().targetStages, 0);
  assert.equal(f.events.includes('abort'), true);
});
