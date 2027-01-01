'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { setEnvironmentData } = require('node:worker_threads');

const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const { ZLinkSpotCloseReason } = require('../../packages/framework/dist');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');
const { ZLinkWorkerRuntime } = require('../../packages/framework/dist/runtime/workers');
const { isDeadlineExceededError } = require('../../packages/framework/dist/runtime/abort');

const MESH = 'spot-closing-workers-mesh';

for (const expired of [false, true]) {
  test(`Spot model §3.4 HostShutdown passes the ${expired ? 'expired' : 'active'} closing signal`, async () => {
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    const { signal } = new AbortController();
    const budget = expired ? 0 : 60_000;
    const deadline = {
      wallTime: new Date(Date.now() + budget),
      at: performance.now() + budget,
      signal
    };
    let received;
    class ShutdownSpot {
      async onClosing(context, cleanup) {
        received = { context, cleanup };
      }
    }
    const manager = new framework.DefaultZLinkSpotManager({
      defaultRequestTimeoutMs: 5000,
      detachedTaskRunner: createRunner(),
      spotFactories: [ShutdownSpot],
      workerRuntime: pool
    });
    try {
      await manager.create(MESH, ShutdownSpot);
      await manager.drainForShutdown(MESH, undefined, deadline);
      assert.equal(received.context.reason, ZLinkSpotCloseReason.HostShutdown);
      assert.equal(received.context.deadline.getTime(), deadline.wallTime.getTime());
      assert.equal(received.cleanup.aborted, expired);
      assert.equal(signal.aborted, false);
      if (expired) {
        assert.equal(isDeadlineExceededError(received.cleanup.reason), true);
      } else {
        assert.equal(received.cleanup, signal);
      }
    } finally {
      await pool.stop();
    }
  });
}

function createDeferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function closeUserSpot(manager, meshName, spotId, { signal, committed } = {}) {
  return manager.closeUserWithAuthority(
    meshName,
    spotId,
    async (onCommitted) => {
      onCommitted();
      committed?.resolve();
      return { release: async () => undefined };
    },
    signal
  );
}

function createRunner() {
  return new ZLinkRuntimeTaskRunner(new ZLinkRuntimeTaskErrorSink(), new AbortController().signal);
}

async function startHeldCpuWorker(ctx, key) {
  const gate = new Int32Array(new SharedArrayBuffer(8));
  const started = 0;
  const released = 1;
  setEnvironmentData(key, gate);

  function release() {
    Atomics.store(gate, released, 1);
    Atomics.notify(gate, released);
  }

  function cleanup() {
    release();
    Atomics.notify(gate, started);
    setEnvironmentData(key, undefined);
  }

  try {
    // The worker gets a copy of the environment at startup. Only the gate is shared.
    const work = new Function(
      `const gate = process.getBuiltinModule('worker_threads').getEnvironmentData(${JSON.stringify(key)});
       Atomics.store(gate, ${started}, 1);
       Atomics.notify(gate, ${started});
       Atomics.wait(gate, ${released}, 0);
       return 'cpu-done';`
    );
    const call = ctx.runCpuWorker(work).submit();
    await Promise.race([
      Atomics.waitAsync(gate, started, 0, 5000).value,
      call.then(() => assert.fail('CPU worker completed before release'))
    ]);
    assert.equal(Atomics.load(gate, started), 1);
    return { release, cleanup };
  } catch (error) {
    cleanup();
    throw error;
  }
}

async function startHeldWorker(ctx, io, key) {
  if (!io) return startHeldCpuWorker(ctx, key);

  const started = createDeferred();
  const release = createDeferred();
  const callerAbort = new AbortController();
  const call = ctx
    .runIoWorker(async () => {
      started.resolve();
      await release.promise;
      return 'io-done';
    })
    .submit(callerAbort.signal);
  const rejected = assert.rejects(call);
  await started.promise;
  callerAbort.abort();
  await rejected;
  return { release: release.resolve, cleanup: release.resolve };
}

for (const io of [false, true]) {
  test(
    `Spot model §3.4 ExplicitClose waits for ${io ? 'IO' : 'CPU'} worker without blocking another Spot`,
    { timeout: 10000 },
    async () => {
      const key = `e16-explicit-${io ? 'io' : 'cpu'}-${Date.now()}`;
      const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 2 });
      const closingRecords = [];
      const spotContexts = [];

      class WorkerSpot {
        constructor(context) {
          this.context = context;
          this.label = spotContexts.length === 0 ? 'spot-a' : 'spot-b';
          spotContexts.push(context);
        }

        async onClosing(context, signal) {
          closingRecords.push({
            spotId: this.label,
            reason: context.reason,
            deadline: context.deadline,
            aborted: signal.aborted,
            calledAt: Date.now()
          });
        }
      }

      const manager = new framework.DefaultZLinkSpotManager({
        defaultRequestTimeoutMs: 5000,
        detachedTaskRunner: createRunner(),
        spotFactories: [WorkerSpot],
        workerRuntime: pool
      });

      let held;
      try {
        const spotA = await manager.create(MESH, WorkerSpot);
        const spotB = await manager.create(MESH, WorkerSpot);
        held = await startHeldWorker(spotContexts[0], io, key);

        let closeAResolved = false;
        const closeA = closeUserSpot(manager, MESH, spotA.spotId).then((result) => {
          closeAResolved = true;
          return result;
        });

        // Another Spot closes independently while spot-a waits for its worker.
        assert.equal(await closeUserSpot(manager, MESH, spotB.spotId), true);
        assert.deepEqual(
          closingRecords.map((record) => record.spotId),
          ['spot-b']
        );
        assert.equal(closeAResolved, false);

        held.release();
        assert.equal(await closeA, true);
        assert.equal(closingRecords.length, 2);
        const recordA = closingRecords[1];
        assert.equal(recordA.spotId, 'spot-a');
        assert.equal(recordA.reason, ZLinkSpotCloseReason.ExplicitClose);
        assert.equal(recordA.aborted, false);
        assert.ok(recordA.deadline.getTime() > recordA.calledAt + 1000);
      } finally {
        held?.cleanup();
        await pool.stop();
      }
    }
  );
}

test(
  'Spot model §3.4 ExplicitClose rejects with remaining member before waiting for worker',
  { timeout: 10000 },
  async () => {
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    let closingCount = 0;
    let ctx;

    class MemberSpot {
      constructor(context) {
        ctx = context;
      }

      async onClosing() {
        closingCount++;
      }
    }

    const manager = new framework.DefaultZLinkSpotManager({
      defaultRequestTimeoutMs: 5000,
      detachedTaskRunner: createRunner(),
      spotFactories: [MemberSpot],
      workerRuntime: pool,
      actorCountProvider: () => 1
    });

    let held;
    try {
      const spot = await manager.create(MESH, MemberSpot);
      held = await startHeldWorker(ctx, true, 'e16-member');

      // Must return false immediately without waiting for the worker.
      assert.equal(await closeUserSpot(manager, MESH, spot.spotId), false);
      assert.equal(closingCount, 0);
    } finally {
      held?.cleanup();
      await pool.stop();
    }
  }
);

test(
  'Spot model §3.4 ExplicitClose continues and calls onClosing once when caller aborts mid-wait',
  { timeout: 10000 },
  async () => {
    const closingDone = createDeferred();
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    let closingCount = 0;
    let ctx;

    class AbortSpot {
      constructor(context) {
        ctx = context;
      }

      async onClosing() {
        closingCount++;
        closingDone.resolve();
      }
    }

    const manager = new framework.DefaultZLinkSpotManager({
      defaultRequestTimeoutMs: 5000,
      detachedTaskRunner: createRunner(),
      spotFactories: [AbortSpot],
      workerRuntime: pool
    });

    let held;
    try {
      const spot = await manager.create(MESH, AbortSpot);
      held = await startHeldWorker(ctx, true, 'e16-abort');

      const callerAbort = new AbortController();
      const committed = createDeferred();
      const closePromise = closeUserSpot(manager, MESH, spot.spotId, {
        signal: callerAbort.signal,
        committed
      });
      await committed.promise;
      assert.equal(closingCount, 0);

      callerAbort.abort();
      await assert.rejects(closePromise);
      assert.equal(closingCount, 0);

      held.release();
      await closingDone.promise;
      assert.equal(closingCount, 1);
    } finally {
      held?.cleanup();
      await pool.stop();
    }
  }
);

test(
  'Spot model §3.4 waits again when a second worker is submitted as the first finishes, and ignores callback-started workers',
  { timeout: 10000 },
  async () => {
    const firstStarted = createDeferred();
    const firstRelease = createDeferred();
    const secondStarted = createDeferred();
    const secondRelease = createDeferred();
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    let closingCount = 0;
    let callbackWorkerResult;
    let ctx;

    class RearmSpot {
      constructor(context) {
        ctx = context;
      }

      async onClosing() {
        closingCount++;
        callbackWorkerResult = await ctx.runIoWorker(async () => 'from-callback').submit();
      }
    }

    const manager = new framework.DefaultZLinkSpotManager({
      defaultRequestTimeoutMs: 5000,
      detachedTaskRunner: createRunner(),
      spotFactories: [RearmSpot],
      workerRuntime: pool
    });

    try {
      const spot = await manager.create(MESH, RearmSpot);
      const callerAbort = new AbortController();
      const firstCall = ctx
        .runIoWorker(async () => {
          firstStarted.resolve();
          await firstRelease.promise;
          // Submit a second worker right as the first worker finishes.
          void ctx
            .runIoWorker(async () => {
              secondStarted.resolve();
              await secondRelease.promise;
            })
            .submit()
            .catch(() => {});
        })
        .submit(callerAbort.signal);
      const rejected = assert.rejects(firstCall);

      await firstStarted.promise;
      callerAbort.abort();
      await rejected;

      const closePromise = closeUserSpot(manager, MESH, spot.spotId);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(closingCount, 0);

      firstRelease.resolve();
      await secondStarted.promise;
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(closingCount, 0);

      secondRelease.resolve();
      assert.equal(await closePromise, true);
      assert.equal(closingCount, 1);
      assert.equal(callbackWorkerResult, 'from-callback');
    } finally {
      firstRelease.resolve();
      secondRelease.resolve();
      await pool.stop();
    }
  }
);

for (const io of [false, true]) {
  test(
    `Spot model §3.4 RelocationOut waits for ${io ? 'IO' : 'CPU'} worker before onClosing`,
    { timeout: 10000 },
    async () => {
      const key = `e16-reloc-${io ? 'io' : 'cpu'}-${Date.now()}`;
      const closingDone = createDeferred();
      const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
      const closingReasons = [];
      let ctx;

      class RelocSpot {
        constructor(context) {
          ctx = context;
        }

        async onClosing(context) {
          closingReasons.push(context.reason);
          closingDone.resolve();
        }
      }

      const manager = new framework.DefaultZLinkSpotManager({
        defaultRequestTimeoutMs: 5000,
        detachedTaskRunner: createRunner(),
        spotFactories: [RelocSpot],
        workerRuntime: pool
      });

      let held;
      try {
        const spot = await manager.create(MESH, RelocSpot);
        held = await startHeldWorker(ctx, io, key);

        const activation = manager.activations.resolve(MESH, spot.spotId);
        assert.ok(activation);
        const seal = activation.sealExecution('relocation');
        activation.commitExecutionSeal(seal);
        manager.completeRelocationSource(MESH, spot.spotId);

        await new Promise((resolve) => setImmediate(resolve));
        assert.deepEqual(closingReasons, []);

        held.release();
        await closingDone.promise;
        assert.deepEqual(closingReasons, [ZLinkSpotCloseReason.RelocationOut]);
      } finally {
        held?.cleanup();
        await pool.stop();
      }
    }
  );
}

test(
  'Host relocation §13 two-Spot RelocationOut completes without waiting for held worker, second Spot closes, and Shutdown waits for detached cleanup',
  { timeout: 10000 },
  async () => {
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    const runner = createRunner();
    const closingRecords = [];
    const spot2Closed = createDeferred();
    const spotContexts = [];

    class RelocTwoSpot {
      constructor(context) {
        this.label = spotContexts.length === 0 ? 'reloc-1' : 'reloc-2';
        spotContexts.push(context);
      }

      async onClosing(context) {
        closingRecords.push({ label: this.label, reason: context.reason });
        if (this.label === 'reloc-2') spot2Closed.resolve();
      }
    }

    const manager = new framework.DefaultZLinkSpotManager({
      defaultRequestTimeoutMs: 5000,
      detachedTaskRunner: runner,
      spotFactories: [RelocTwoSpot],
      workerRuntime: pool
    });

    let held;
    try {
      const spot1 = await manager.create(MESH, RelocTwoSpot);
      const spot2 = await manager.create(MESH, RelocTwoSpot);
      held = await startHeldWorker(spotContexts[0], true, 'e16-reloc-two');

      for (const spot of [spot1, spot2]) {
        const activation = manager.activations.resolve(MESH, spot.spotId);
        assert.ok(activation);
        const seal = activation.sealExecution('relocation');
        activation.commitExecutionSeal(seal);
        manager.completeRelocationSource(MESH, spot.spotId);
      }

      await spot2Closed.promise;
      assert.deepEqual(closingRecords, [
        { label: 'reloc-2', reason: ZLinkSpotCloseReason.RelocationOut }
      ]);

      let drainDone = false;
      const drainPromise = manager.drainForShutdown(MESH).then(() => {
        drainDone = true;
      });
      await new Promise((resolve) => setTimeout(resolve, 40));
      assert.equal(drainDone, false);
      assert.equal(closingRecords.length, 1);

      held.release();
      await drainPromise;
      assert.deepEqual(closingRecords, [
        { label: 'reloc-2', reason: ZLinkSpotCloseReason.RelocationOut },
        { label: 'reloc-1', reason: ZLinkSpotCloseReason.RelocationOut }
      ]);
    } finally {
      held?.cleanup();
      await pool.stop();
    }
  }
);

test(
  'Spot model §6.2 IdleEvicted defers while worker runs, re-checks on lifecycle lane, and resets idle timer on worker completion',
  { timeout: 10000 },
  async () => {
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    let closingCount = 0;
    let ctx;

    class IdleInstanceSpot {
      constructor(context) {
        ctx = context;
      }

      async onClosing() {
        closingCount++;
      }
    }

    const manager = new framework.DefaultZLinkSpotManager({
      defaultRequestTimeoutMs: 5000,
      detachedTaskRunner: createRunner(),
      spotFactories: [],
      instanceSpotFactories: new Map([[MESH, new Map([['idle-type', IdleInstanceSpot]])]]),
      instanceSpotIdleTimeoutMs: new Map([[MESH, 200]]),
      workerRuntime: pool
    });

    let held;
    let lateHeld;
    try {
      await manager.materializeInstance(MESH, 'idle-type', 'inst-1', 1n);
      const activation = manager.activations.resolve(MESH, 'inst-1');
      assert.ok(activation);

      held = await startHeldWorker(ctx, true, 'e16-idle');

      // Even if clock is far beyond idle timeout, in-flight worker blocks idle eviction.
      assert.equal(activation.isIdleFor(performance.now() + 60_000, 200), false);
      assert.equal(activation.beginIdleEviction(), false);
      assert.equal(closingCount, 0);

      // Release worker: lastActivityAt must advance to worker completion time.
      const beforeFinish = performance.now();
      held.release();
      await activation.serial.workers.drain();
      assert.ok(activation.serial.lastActivityAt >= beforeFinish);
      assert.equal(activation.isIdleFor(activation.serial.lastActivityAt + 50, 200), false);
      assert.equal(activation.isIdleFor(activation.serial.lastActivityAt + 201, 200), true);

      // Re-check on lifecycle lane: if a worker starts right after beginIdleEviction,
      // the lifecycle re-check must reject idle eviction and NOT call onClosing.
      assert.equal(activation.beginIdleEviction(), true);
      lateHeld = await startHeldWorker(ctx, true, 'e16-idle-late');

      assert.equal(activation.canIdleEvictOnLifecycle(performance.now() + 60_000, 200), false);
      assert.equal(closingCount, 0);
      activation.abortIdleEviction();

      lateHeld.release();
      await activation.serial.workers.drain();
      assert.equal(
        activation.canIdleEvictOnLifecycle(activation.serial.lastActivityAt + 201, 200),
        true
      );
    } finally {
      held?.cleanup();
      lateHeld?.cleanup();
      await pool.stop();
    }
  }
);

test(
  'Spot model §3.4 HostShutdown starting mid-wait takes over deadline and cancellation',
  { timeout: 10000 },
  async () => {
    const closingEntered = createDeferred();
    const closingFinish = createDeferred();
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    let shutdownDeadline;
    let observed;
    let ctx;

    class ShutdownMidWaitSpot {
      constructor(context) {
        ctx = context;
      }

      async onClosing(context, signal) {
        observed = {
          reason: context.reason,
          deadline: context.deadline,
          aborted: signal.aborted
        };
        closingEntered.resolve();
        await closingFinish.promise;
      }
    }

    const manager = new framework.DefaultZLinkSpotManager({
      defaultRequestTimeoutMs: 5000,
      detachedTaskRunner: createRunner(),
      spotFactories: [ShutdownMidWaitSpot],
      getHostShutdownDeadline: () => shutdownDeadline,
      workerRuntime: pool
    });

    let held;
    try {
      const spot = await manager.create(MESH, ShutdownMidWaitSpot);
      held = await startHeldWorker(ctx, true, 'e16-mid-wait');

      const committed = createDeferred();
      const closePromise = closeUserSpot(manager, MESH, spot.spotId, { committed });
      await committed.promise;
      assert.equal(observed, undefined);

      const expiredController = new AbortController();
      const expiredWallTime = new Date();
      shutdownDeadline = {
        wallTime: expiredWallTime,
        at: performance.now(),
        signal: expiredController.signal
      };

      held.release();
      await closingEntered.promise;
      assert.ok(observed);
      assert.equal(observed.reason, ZLinkSpotCloseReason.ExplicitClose);
      assert.equal(observed.deadline.getTime(), expiredWallTime.getTime());
      assert.equal(observed.aborted, true);
      assert.equal(expiredController.signal.aborted, false);

      const shutdownPromise = manager.drainForShutdown(MESH, undefined, shutdownDeadline);
      // Host relocation §14 awaits onClosing even after cancellation.
      let shutdownResolved = false;
      void shutdownPromise.then(() => {
        shutdownResolved = true;
      });
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(shutdownResolved, false);

      closingFinish.resolve();
      await Promise.all([closePromise, shutdownPromise]);
    } finally {
      held?.cleanup();
      closingFinish.resolve();
      await pool.stop();
    }
  }
);

test(
  'Spot model §3.4 actor-submitted worker is waited by submitting Spot before onClosing',
  { timeout: 10000 },
  async () => {
    const pool = new ZLinkWorkerRuntime({ minThreads: 0, maxThreads: 1 });
    let closingCount = 0;
    let ctx;

    let held;

    class ActorWorkerSpot {
      constructor(context) {
        ctx = context;
      }

      async onActorJoin() {
        return { accepted: true };
      }

      async onJoinedActor() {
        // Submit worker while Actor is a member of this Spot.
        held = await startHeldWorker(ctx, true, 'e16-actor-worker');
      }

      async onLeaveActor() {}

      async onClosing() {
        closingCount++;
      }
    }

    const manager = new framework.DefaultZLinkSpotManager({
      defaultRequestTimeoutMs: 5000,
      detachedTaskRunner: createRunner(),
      spotFactories: [ActorWorkerSpot],
      workerRuntime: pool
    });

    try {
      const spot = await manager.create(MESH, ActorWorkerSpot);
      const actor = {
        actorId: 'actor-worker-1',
        context: {
          actorId: 'actor-worker-1',
          [framework.ZLINK_ACTOR_LIFECYCLE_SNAPSHOT]() {
            return {
              actorRef: {
                nodeRid: zlink.RoutingId.from('actor-worker-node'),
                actorId: 'actor-worker-1',
                generation: 1n
              },
              actorType: 'probe-actor',
              membershipEpoch: 1n
            };
          }
        }
      };
      const request = zlink.Message.from(Buffer.alloc(0));
      try {
        await manager.admitActorJoin(spot.spotId, actor, request, () => undefined);
      } finally {
        request.close();
      }
      await manager.commitActorLeaveAfterTransfer(spot.spotId, actor.actorId);

      let closed = false;
      const closePromise = closeUserSpot(manager, MESH, spot.spotId).then((r) => {
        closed = true;
        return r;
      });
      await new Promise((resolve) => setTimeout(resolve, 40));
      assert.equal(closed, false);
      assert.equal(closingCount, 0);

      held.release();
      assert.equal(await closePromise, true);
      assert.equal(closingCount, 1);
    } finally {
      held?.cleanup();
      await pool.stop();
    }
  }
);
