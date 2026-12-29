'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ShutdownObservation
} = require('../../packages/framework/dist/runtime/host/shutdown-observation');

test('Host relocation section 14 diagnostic intervals', (t) => {
  t.mock.timers.enable({ apis: ['setInterval'] });
  let now = 200;
  const records = [];
  const running = [
    { owner: 'spot-a', kind: 'handler', name: 'first', started: 100 },
    { owner: 'host', kind: 'worker', name: 'second', started: 120 }
  ];
  const observation = new ShutdownObservation(
    () => running,
    (record) => records.push(record),
    () => now
  );
  observation.start();
  assert.deepEqual(
    records[0].map((item) => item.elapsedMs),
    [100, 80]
  );
  running.shift();
  now += 30000;
  t.mock.timers.tick(29999);
  assert.equal(records.length, 1);
  t.mock.timers.tick(1);
  assert.deepEqual(records[1], [
    { owner: 'host', kind: 'worker', name: 'second', elapsedMs: 30080 }
  ]);
  running.length = 0;
  t.mock.timers.tick(30000);
  assert.equal(records.length, 2);
  observation.stop();
  running.push({ owner: 'host', kind: 'handler', name: 'next', started: now });
  t.mock.timers.tick(30000);
  assert.equal(records.length, 2);
});

test('Host relocation section 14 lease scope', async () => {
  const {
    StoreProviderLifetime,
    StoreHandoffError
  } = require('../../packages/framework/dist/runtime/locations/store-provider-lifetime');
  const store = new StoreProviderLifetime({});
  const renew = new AbortController();
  const read = async () => 'observed';
  StoreProviderLifetime.markRenewal(renew.signal);
  const held = Promise.withResolvers();
  let provider;
  const pending = store.invoke(
    (signal) => {
      provider = signal;
      return held.promise;
    },
    [],
    renew.signal
  );
  store.expire(new Error('deadline'));
  held.resolve('active');
  assert.equal(await pending, 'active');
  assert.equal(provider.aborted, false);
  assert.equal(store.handedOff, false);
  await assert.rejects(store.invoke(read, []), StoreHandoffError);
  assert.equal(await store.invoke(read, [], renew.signal), 'observed');
  store.stopRenewals();
  await assert.rejects(store.invoke(read, [], renew.signal), StoreHandoffError);
  await store.dispose();
});

test('Host relocation section 14 store cleanup', async () => {
  const {
    StoreProviderLifetime,
    StoreHandoffError
  } = require('../../packages/framework/dist/runtime/locations/store-provider-lifetime');
  const store = new StoreProviderLifetime({});
  const renew = new AbortController();
  StoreProviderLifetime.markRenewal(renew.signal);
  const held = Promise.withResolvers();
  let provider;
  const pending = store.invoke(
    (signal) => {
      provider = signal;
      return held.promise;
    },
    [],
    renew.signal
  );
  store.expire(new Error('deadline'));
  assert.equal(store.handedOff, false);
  store.stopRenewals();
  await assert.rejects(pending, StoreHandoffError);
  assert.equal(provider.aborted, true);
  assert.equal(store.handedOff, true);
  await store.dispose();
  held.resolve('late');
});

for (const failure of [false, true]) {
  test(`Host relocation section 14 worker (failure=${failure})`, { timeout: 5000 }, async () => {
    const { ZLinkWorkerRuntime } = require('../../packages/framework/dist/runtime/workers');
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    const pending = Promise.withResolvers();
    const started = Promise.withResolvers();
    const call = pool.scheduleIo(async function run(signal) {
      started.resolve(signal);
      return pending.promise;
    }, 20);
    const signal = await started.promise;
    await assert.rejects(call, /timed out/);
    assert.equal(signal.aborted, true);
    let closed = false;
    try {
      const closing = pool.stop().then(() => {
        closed = true;
      });
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(closed, false);
      const running = [];
      pool.collectRunning(running);
      assert.equal(running.length, 1);
      assert.equal(running[0].name, 'run');
      if (failure) pending.reject(new Error('worker'));
      else pending.resolve();
      await closing;
      assert.equal(closed, true);
    } finally {
      pending.resolve();
    }
  });
}

test('Host relocation section 14 mesh dispatch diagnostics', async () => {
  const {
    ZLinkChannelDispatchPipeline
  } = require('../../packages/framework/dist/runtime/channels/channel-dispatch-pipeline');
  const errors = [];
  const replies = [];
  const pipeline = new ZLinkChannelDispatchPipeline({
    surface: 'channel',
    channelName: 'mesh',
    dispatchErrors: {
      flow: { flowCreationEnabled: () => false, begin: () => undefined },
      report: (record) => errors.push(record.error)
    }
  });
  const calls = [Promise.withResolvers(), Promise.withResolvers()];
  const admit = (run, _, target, record) => run.call(target, record);
  const first = pipeline.dispatchOneWay(
    {
      fields: { messageKind: 'send', packetName: 'one' },
      decodePayload: () => null,
      handler: { handle: () => calls[0].promise }
    },
    admit
  );
  const second = pipeline.dispatchRequest(
    {
      fields: { messageKind: 'request', packetName: 'two' },
      decodePayload: () => null,
      handler: { handle: () => calls[1].promise },
      encodeReply: (reply) => [reply],
      submitReply: (parts) => {
        replies.push(...parts);
      }
    },
    admit
  );
  const names = () => {
    const items = [];
    pipeline.collectRunning(items);
    return items.map((item) => item.name).sort();
  };
  assert.deepEqual(names(), ['one', 'two']);
  const failure = new Error('finished');
  calls[0].reject(failure);
  await first;
  assert.deepEqual(errors, [failure]);
  assert.deepEqual(names(), ['two']);
  const reply = Buffer.from('done');
  calls[1].resolve(reply);
  await second;
  assert.deepEqual(replies, [reply]);
  assert.deepEqual(names(), []);
});

for (const io of [false, true]) {
  test(`Host relocation section 14 Spot workers (io=${io})`, { timeout: 10000 }, async () => {
    const { setEnvironmentData } = require('node:worker_threads');
    const { ZLinkWorkerRuntime } = require('../../packages/framework/dist/runtime/workers');
    const { SpotWorkers } = require('../../packages/framework/dist/runtime/workers/spot-workers');
    const {
      ZLinkEntrySpotActivation
    } = require('../../packages/framework/dist/runtime/spots/spot-entry-activation');
    const a = new SpotWorkers('a');
    const b = new SpotWorkers('b');
    const gate = new Int32Array(new SharedArrayBuffer(8));
    setEnvironmentData('spot-worker-gate', gate);
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    const released = Promise.withResolvers();
    const counts = [0, 0];
    const handler = io
      ? pool.scheduleIo(
          () => {
            Atomics.store(gate, 0, 1);
            return released.promise;
          },
          undefined,
          undefined,
          a
        )
      : pool.scheduleCpu(
          () => {
            const gate = process
              .getBuiltinModule('worker_threads')
              .getEnvironmentData('spot-worker-gate');
            Atomics.store(gate, 0, 1);
            Atomics.notify(gate, 0);
            Atomics.wait(gate, 1, 0, 8000);
          },
          undefined,
          undefined,
          a
        );
    const cancelled = assert.rejects(handler);
    try {
      if (io) await Promise.resolve();
      else await Atomics.waitAsync(gate, 0, 0, 5000).value;
      assert.equal(Atomics.load(gate, 0), 1);
      const stopped = pool.stop();
      await cancelled;
      const close = (workers, index) =>
        ZLinkEntrySpotActivation.prototype.notifyClosing.call({
          initialized: true,
          serial: { workers },
          spotSerialExecutor: {
            waitForApplication: async () => {},
            executeLifecycle: (operation) => operation()
          },
          entrySpot: {
            onClosing: async () => {
              counts[index]++;
            }
          }
        });
      const first = close(a, 0);
      await close(b, 1);
      assert.deepEqual(counts, [0, 1]);
      const items = [];
      pool.collectRunning(items);
      assert.deepEqual(
        items.map((item) => item.owner),
        ['spot=a']
      );
      Atomics.store(gate, 1, 1);
      Atomics.notify(gate, 1);
      released.resolve();
      await Promise.all([first, stopped]);
      assert.deepEqual(counts, [1, 1]);
    } finally {
      Atomics.store(gate, 1, 1);
      Atomics.notify(gate, 1);
      released.resolve();
      await pool.stop();
      setEnvironmentData('spot-worker-gate', undefined);
    }
  });
}

for (const terminal of ['run', 'timeout', 'stop', 'closing']) {
  test('Host shutdown queued worker ' + terminal, { timeout: 10000 }, async () => {
    const { setEnvironmentData } = require('node:worker_threads');
    const { ZLinkWorkerRuntime } = require('../../packages/framework/dist/runtime/workers');
    const { SpotWorkers } = require('../../packages/framework/dist/runtime/workers/spot-workers');
    const {
      ZLinkEntrySpotActivation
    } = require('../../packages/framework/dist/runtime/spots/spot-entry-activation');
    const owner = new SpotWorkers('a');
    const gate = new Int32Array(new SharedArrayBuffer(12));
    setEnvironmentData('queue-gate', gate);
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    let closed = 0;
    const close = () =>
      ZLinkEntrySpotActivation.prototype.notifyClosing.call({
        initialized: true,
        serial: { workers: owner },
        spotSerialExecutor: {
          waitForApplication: async () => {},
          executeLifecycle: (operation) => operation()
        },
        entrySpot: {
          onClosing: async () => {
            closed++;
            if (terminal === 'closing') {
              assert.equal(await pool.scheduleCpu(() => 42, undefined, undefined, owner), 42);
              assert.equal(await pool.scheduleIo(async () => 43, undefined, undefined, owner), 43);
            } else assert.equal(Atomics.load(gate, 2), terminal === 'run' ? 1 : 0);
          }
        }
      });
    const release = () => {
      Atomics.store(gate, 1, 1);
      Atomics.notify(gate, 1);
    };
    try {
      if (terminal === 'closing') {
        await close();
        assert.equal(closed, 1);
        return;
      }
      const blocker = pool.scheduleCpu(() => {
        const gate = process.getBuiltinModule('worker_threads').getEnvironmentData('queue-gate');
        Atomics.store(gate, 0, 1);
        Atomics.notify(gate, 0);
        Atomics.wait(gate, 1, 0, 8000);
      });
      const blocked =
        terminal === 'stop' ? assert.rejects(blocker, /Worker pool stopped/) : blocker;
      await Atomics.waitAsync(gate, 0, 0, 5000).value;
      assert.equal(Atomics.load(gate, 0), 1);
      const job = pool.scheduleCpu(
        () => {
          const gate = process.getBuiltinModule('worker_threads').getEnvironmentData('queue-gate');
          Atomics.add(gate, 2, 1);
        },
        terminal === 'timeout' ? 100 : undefined,
        undefined,
        owner
      );
      const queued =
        terminal === 'run'
          ? job
          : assert.rejects(job, terminal === 'timeout' ? /timed out/ : /Worker pool stopped/);
      const closing = close();
      await new Promise((resolve) => setImmediate(resolve));
      if (terminal !== 'timeout') assert.equal(closed, 0);
      if (terminal === 'run') release();
      if (terminal === 'stop') void pool.stop();
      await queued;
      await closing;
      assert.equal(closed, 1);
      release();
      await blocked;
    } finally {
      release();
      await pool.stop();
      setEnvironmentData('queue-gate', undefined);
    }
  });
}
