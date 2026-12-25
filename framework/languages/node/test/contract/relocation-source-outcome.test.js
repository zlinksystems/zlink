const { relocationInventoryStore } = require('./fixtures/relocation-authority-store');
const assert = require('node:assert/strict');
const { performance } = require('node:perf_hooks');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const {
  ZLinkFormalRemoteActorAdmissionRegistry
} = require('../../packages/framework/dist/runtime/spots/formal-remote-actor-admission-registry');
const {
  createFrameworkRegistrationWithBuilder,
  ZLinkFrameworkRuntimeHost,
  ZLinkFrameworkTerminationOutcome,
  ZLinkFrameworkTerminationReason,
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/internal');
const {
  ZLinkActorTransferRuntime
} = require('../../packages/framework/dist/runtime/host/actor-transfer-runtime');
const {
  ServiceRelocationPostCommitError
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-coordinator');
const {
  ServiceRelocationObjectCaptureOwner,
  ServiceCapturedObjectRelocation
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-object-owner');
const {
  ZLinkRuntimeMetrics
} = require('../../packages/framework/dist/runtime/diagnostics/runtime-metrics');
const flowContext = require('../../packages/framework/dist/runtime/diagnostics/flow-context');
const {
  zlinkRuntimeDefaultLocationOptions
} = require('../../packages/framework/dist/contracts/Locations/Options');
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');

test('source actor relocation terminal records its captured flow once', () => {
  const events = [];
  const samples = [];
  const instrument = (name) => ({
    add: (value, attributes) => samples.push({ name, value, attributes }),
    record: (value, attributes) => samples.push({ name, value, attributes }),
    addCallback() {}
  });
  const metrics = new ZLinkRuntimeMetrics({
    getMeter: () => ({
      createCounter: instrument,
      createUpDownCounter: instrument,
      createHistogram: instrument,
      createObservableGauge: instrument
    })
  });
  const tracer = {
    flowCreationEnabled: () => true,
    begin: () => ({ trace: (event) => events.push(event) })
  };
  const runtime = new ZLinkHostServiceRelocationRuntime({
    metrics,
    messageFlow: () => tracer
  });
  const flowId = '01930000-0000-7000-8000-000000000003';
  let operation;
  flowContext.runWithFlow({ flowId, flowOrigin: 'Application' }, () => {
    operation = runtime.startSourceRelocationMetric('mesh', 'actor', 'snapshot', 'actor-1');
  });
  operation.complete('completed');
  operation.complete('failed');
  assert.equal(events.length, 1);
  assert.deepEqual(events[0], {
    outcome: 'completed',
    result: 'succeeded',
    surface: 'actorRelocation',
    messageKind: 'control',
    meshName: 'mesh',
    actorId: 'actor-1',
    flowId,
    flowOrigin: 'Application',
    errorMessage: undefined
  });
  assert.equal(samples.filter((sample) => sample.name === 'zlink.relocation.completed').length, 1);
});

for (const path of ['coordinator', 'shell', 'wide']) {
  for (const scenario of path === 'wide'
    ? ['preserve-cleanup', 'preserve-restore-failure', 'preserve-restore-failure-cleanup']
    : [
        'commit',
        'preserve',
        'preserve-cleanup',
        'preserve-restore-failure',
        'preserve-request-cleanup',
        'preserve-request-restore-failure',
        'preserve-stale-seal',
        'missing',
        'shutdown',
        'shutdown-during-session-wait',
        'cleanup-error',
        'cancel-after-commit',
        'cancel-without-preserve',
        ...(path === 'shell'
          ? [
              'interruption-after-cutover',
              'interruption-before-cutover',
              'preserve-cutover-failure'
            ]
          : []),
        ...(path === 'coordinator'
          ? [
              'draining',
              'draining-deadline',
              'window-preserve-cleanup',
              'window-target-cleanup',
              'window-store-primary'
            ]
          : [])
      ]) {
    test(`source relocation ${path} outcome: ${scenario}`, async (t) => {
      const samples = [];
      const interruptionDelay = {
        'interruption-after-cutover': { after: 2_000, seconds: 0 },
        'interruption-before-cutover': { before: 2_000, seconds: 2 },
        'preserve-cutover-failure': { before: 2_000, seconds: 2 }
      }[scenario];
      let now = 1_000;
      if (interruptionDelay !== undefined) t.mock.method(performance, 'now', () => now);
      let sourceResumed = false;
      let failure;
      const cleanupFailure = new Error('source resume cleanup failed');
      const restoreFailure = new Error('source FIFO admission failed');
      const requestFailure = new Error('original request failure');
      const windowControl = scenario.startsWith('window-');
      const windowCleanupFailure = new Error('source window cleanup failed');
      const storeFailure = new TypeError('invalid Store authority');
      const windowCleanupObservations = [];
      let followExpired;
      const followExpiration = windowControl
        ? new Promise((resolve) => {
            followExpired = resolve;
          })
        : undefined;
      const instrument = (name) => ({
        add: (value, tags) => samples.push({ name, value, tags, sourceResumed }),
        record: (value, tags) => {
          samples.push({ name, value, tags });
          if (name === 'zlink.relocation.route_convergence') followExpired?.();
        },
        addCallback() {}
      });
      const metrics = new ZLinkRuntimeMetrics({
        getMeter: () => ({
          createCounter: instrument,
          createUpDownCounter: instrument,
          createHistogram: instrument,
          createObservableGauge: instrument
        })
      });
      const signal = new AbortController();
      const key = encodeAuthorityKey(
        path === 'coordinator' ? 'actor' : 'user_spot',
        'player'
      ).value;
      const primary = {
        kind: 'snapshot',
        storeVersion: { value: 'source-version' },
        objectGeneration: 1n,
        authorityOwnerGeneration: 1n,
        ownerId: 'source-owner',
        ownerLeaseGeneration: 1n,
        payload: Buffer.alloc(0),
        allocation: {
          state: 'active',
          objectKind: path === 'coordinator' ? 'actor' : 'user_spot',
          stableType: 'player',
          descriptor: { meshName: 'mesh', rid: 'target' },
          descriptorLifecycleGeneration: 2n
        }
      };
      const target = {
        rid: 'target',
        lifecycleGeneration: 2n,
        ownerId: 'target-owner',
        leaseGeneration: 2n,
        applicationVersion: 1n
      };
      let storedAuthority = primary;
      const stopDeadlineMs = 500;
      const draining = scenario.startsWith('draining');
      const expires = scenario === 'draining-deadline';
      const sourceStops = scenario === 'shutdown' || draining;
      const lifecycle = [];
      const cleanupEntered = draining ? deferred() : undefined;
      const releaseCleanup = draining ? deferred() : undefined;
      let monotonicNow = 0;
      const host = draining
        ? new ZLinkFrameworkRuntimeHost({
            lifecycleSink: lifecycle,
            registration: createFrameworkRegistrationWithBuilder((builder) => {
              builder
                .addRouteMesh('mesh')
                .listen(`inproc://source-relocation-${scenario}-${process.pid}`)
                .routingId('source');
            })
          })
        : undefined;
      await host?.start();
      if (host !== undefined) {
        const wallStart = Date.now();
        t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: wallStart });
        t.mock.method(performance, 'now', () => monotonicNow);
        const state = host.executionState;
        const dispose = state.dispose.bind(state);
        t.mock.method(state, 'dispose', async () => {
          cleanupEntered.resolve();
          await releaseCleanup.promise;
          await dispose();
        });
      }
      const restoreDeadlineAtMs = performance.now() + 10_000;
      let shutdown;
      let deadline;
      let preserveWrites = 0;
      // Fixture assertions run outside the Store's failure and retry handling.
      const storeSignals = [];
      const admissions = new ZLinkFormalRemoteActorAdmissionRegistry();
      const runtimeOptions = {
        metrics,
        sourceQuiescenceChanged: () => {
          if (!windowControl || !runtime.isSafeToShutdown()) return;
          windowCleanupObservations.push({
            sourceResumed,
            completedOutcomes: samples
              .filter((sample) => sample.name === 'zlink.relocation.completed')
              .map((sample) => sample.tags.outcome)
          });
          throw windowCleanupFailure;
        },
        registration: {
          spotNodes: new Map([
            [
              'mesh',
              {
                spotFactoryRegistrations: { player: { relocation: { kind: 'recreate' } } }
              }
            ]
          ])
        },
        meshNode: () => ({
          status: () => ({ routingId: 'source', lifecycleGeneration: 1n }),
          freezeSpotRelocationIngress: async () => [],
          sealSpotMessageFollowIngress: () => ({}),
          commitSpotMessageFollowIngress: () => true,
          abortSpotMessageFollowIngress: () => {
            if (scenario.startsWith('preserve') && scenario.includes('cleanup'))
              throw cleanupFailure;
            return true;
          }
        }),
        spotManager: () => ({
          formalRemoteActorAdmissions: admissions,
          isSpotClosing: () => false,
          pendingSpotCloseDecision: () => undefined,
          completeRelocationSource: async () => {}
        }),
        locationStore: () => ({
          ...relocationInventoryStore(),
          async readAuthority(_key, storeSignal) {
            if (shutdown !== undefined) {
              // The read after Preserve releases authority already confirmed by settlement.
              const settlementSignal =
                preserveWrites === 0 ? runtime.options.shutdownDeadline() : undefined;
              storeSignals.push(['readAuthority', storeSignal, settlementSignal]);
            }
            return storedAuthority;
          },
          async readOwnerLease(ownerId, storeSignal) {
            storeSignals.push([
              'readOwnerLease',
              storeSignal,
              runtime.options.shutdownDeadline?.()
            ]);
            return {
              kind: 'found',
              token: { ownerId, leaseGeneration: primary.ownerLeaseGeneration },
              storeNow: new Date(0),
              leaseExpiresAt: new Date(60_000)
            };
          },
          async compareExchangeAuthority(_key, expected, mutation, storeSignal) {
            // The Preserve writes Aborted when the row holds this relocation.
            if (
              sourceStops &&
              (mutation.relocation === undefined || mutation.relocation?.phase === 'aborted')
            ) {
              storeSignals.push([
                'compareExchangeAuthority',
                storeSignal,
                runtime.options.shutdownDeadline?.()
              ]);
              assert.equal(mutation.generationTransition, 'preserve');
              preserveWrites += 1;
            }
            assert.equal(expected.value, storedAuthority.storeVersion.value);
            storedAuthority = {
              ...storedAuthority,
              payload: mutation.payload,
              relocation:
                mutation.relocation === undefined
                  ? storedAuthority.relocation
                  : (mutation.relocation ?? undefined),
              storeVersion: { value: `${storedAuthority.storeVersion.value}:cas` }
            };
            return { ...storedAuthority, kind: 'stored' };
          }
        })
      };
      const runtime =
        host?.serviceRelocation ?? new ZLinkHostServiceRelocationRuntime(runtimeOptions);
      if (host !== undefined) Object.assign(runtime.options, runtimeOptions);
      runtime.sendControl = async (
        _mesh,
        _rid,
        prepare,
        requestSignal,
        _deadlineAtMs,
        onSubmitted
      ) => {
        if (scenario === 'shutdown-during-session-wait') {
          const pending = new Promise((_resolve, reject) => {
            runtime.pendingSessionRelocations.set('source-stop-probe', { reject });
          });
          return Promise.all([pending, runtime.dispose()]);
        }
        await onSubmitted(requestSignal);
        if (scenario.startsWith('preserve-request')) throw requestFailure;
        return { ...prepare, kind: 'ready', senderRole: 'target' };
      };
      runtime.submitControlFrame = async (_mesh, _rid, _frame, kind) => {
        if (kind === 'cutover') {
          now += interruptionDelay?.before ?? 0;
          if (scenario === 'preserve-cutover-failure') throw requestFailure;
        }
        if (scenario === 'shutdown') await runtime.dispose();
        if (host !== undefined && kind === 'cutover') {
          assert.ok(performance.now() + stopDeadlineMs < restoreDeadlineAtMs);
          shutdown = host.shutdown({ deadlineMs: stopDeadlineMs }).then((result) => ({
            result,
            cleanupPhase: lifecycle.at(-1)
          }));
        }
      };
      const settle = runtime.settleSourceAuthority.bind(runtime);
      runtime.settleSourceAuthority = async (...args) => {
        now += interruptionDelay?.after ?? 0;
        if (windowControl) {
          t.mock.timers.tick(zlinkRuntimeDefaultLocationOptions.messageFollowDurationMs);
          await followExpiration;
        }
        if (scenario === 'window-store-primary') throw storeFailure;
        if (scenario.startsWith('preserve') || scenario === 'window-preserve-cleanup')
          return 'source';
        if (scenario === 'missing') return 'lost';
        if (sourceStops) {
          return settle(...args);
        }
        if (scenario === 'cancel-without-preserve') {
          signal.abort();
          throw new Error('caller cancelled');
        }
        return { kind: 'target', followAuthorities: new Map([[key, primary]]) };
      };
      const captured =
        path === 'coordinator'
          ? await new ServiceRelocationObjectCaptureOwner().captureStandaloneActor(
              '00000000-0000-0000-0000-000000000001',
              1n,
              {
                authorityKey: key,
                objectKind: 'actor',
                stableType: 'player',
                objectGeneration: 1n,
                authorityOwnerGeneration: 1n,
                seal: async () => ({
                  boundSessionState: Buffer.alloc(0),
                  queuedMessages: [],
                  timers: []
                }),
                captureApplicationState: async () => Buffer.alloc(0),
                commitSeal: async () => {
                  if (scenario === 'cancel-after-commit') signal.abort();
                  if (scenario === 'cleanup-error') throw new Error('source cleanup failed');
                },
                abortSeal: async (onCleanupError) => {
                  if (scenario.includes('restore-failure') || scenario === 'preserve-stale-seal')
                    throw restoreFailure;
                  sourceResumed = true;
                  if (scenario.startsWith('preserve') && scenario.includes('cleanup'))
                    onCleanupError(cleanupFailure);
                },
                discardSeal: async () => {}
              },
              {
                actorKey: key,
                spotKey: encodeAuthorityKey('user_spot', 'entry').value,
                spotObjectGeneration: 1n,
                membershipEpoch: 1n
              }
            )
          : undefined;
      const metric =
        path === 'coordinator' ? metrics.startRelocation('mesh', 'actor', 'recreate') : undefined;
      if (windowControl) t.mock.timers.enable({ apis: ['setTimeout'] });
      try {
        if (path === 'coordinator') {
          const relocate = () =>
            runtime.runCoordinator(
              'mesh',
              target,
              primary,
              captured,
              signal.signal,
              [],
              undefined,
              host === undefined ? undefined : restoreDeadlineAtMs,
              metric
            );
          if (host === undefined) await relocate();
          else await host.admission.run('mesh', 'source relocation', relocate);
        } else {
          const activation = {
            spotId: 'player',
            serial: new ZLinkSpotSerialTurnExecutor(),
            captureRelocation: async () => ({ timers: [] }),
            abortRelocation() {
              if (scenario.includes('restore-failure')) throw restoreFailure;
              if (scenario === 'preserve-stale-seal') return false;
              sourceResumed = true;
              return true;
            },
            commitRelocation: async () => {
              if (scenario === 'cancel-after-commit') signal.abort();
              if (scenario === 'cleanup-error') throw new Error('source cleanup failed');
              return true;
            }
          };
          if (path === 'wide')
            await runtime.relocateSpotAggregate(
              'mesh',
              activation,
              'user_spot',
              [],
              target,
              undefined,
              signal.signal
            );
          else
            await runtime.relocatePerActorSpotShell(
              'mesh',
              activation,
              target,
              undefined,
              signal.signal
            );
        }
      } catch (error) {
        failure = error;
        assert.ok(
          windowControl ||
            sourceStops ||
            scenario.startsWith('preserve') ||
            [
              'preserve',
              'missing',
              'shutdown-during-session-wait',
              'cleanup-error',
              'cancel-without-preserve'
            ].includes(scenario),
          String(error)
        );
      } finally {
        if (host === undefined) await runtime.dispose();
        else {
          try {
            assert.ok(shutdown, 'cutover must start public shutdown');
            const entered = await Promise.race([
              cleanupEntered.promise.then(() => true),
              shutdown.then(() => false)
            ]);
            assert.equal(entered, true, 'public shutdown must wait for execution state disposal');
            deadline = runtime.options.shutdownDeadline();
            assert.equal(deadline.aborted, false);
            assert.equal(preserveWrites, 1, 'source authority must reach Preserve before cleanup');
            assert.equal(sourceResumed, true, 'source must resume before cleanup');
            assert.equal(lifecycle.at(-1), 'framework:stop');
            if (expires) {
              monotonicNow += stopDeadlineMs;
              t.mock.timers.tick(stopDeadlineMs);
              assert.equal(deadline.aborted, true, 'deadline must fire while disposal is held');
            }
          } finally {
            releaseCleanup.resolve();
            await host.stop();
          }
        }
      }
      if (sourceStops) {
        assert.equal(preserveWrites, 1, 'source authority must reach Preserve');
        assert.equal(storedAuthority.ownerId, primary.ownerId);
        assert.equal(storedAuthority.authorityOwnerGeneration, primary.authorityOwnerGeneration);
        if (host !== undefined) {
          const { result, cleanupPhase } = await shutdown;
          assert.equal(cleanupPhase, 'framework:stopped');
          assert.equal(deadline.aborted, expires);
          t.diagnostic(
            `Preserve=${preserveWrites}, source resumed, deadline aborted=${deadline.aborted}, cleanup completed before shutdown returned, shutdown=${JSON.stringify(result)}`
          );
          assert.equal(
            result.outcome,
            expires
              ? ZLinkFrameworkTerminationOutcome.ForceStopped
              : ZLinkFrameworkTerminationOutcome.Stopped
          );
          assert.equal(
            result.reason,
            expires
              ? ZLinkFrameworkTerminationReason.DeadlineExceeded
              : ZLinkFrameworkTerminationReason.None
          );
          assert.equal(runtime.isSafeToShutdown(), true);
        }
      }
      for (const [operation, actual, expected] of storeSignals) {
        if (expected !== undefined) {
          assert.ok(actual instanceof AbortSignal, `${operation} must receive a settlement signal`);
          assert.notEqual(
            actual,
            expected,
            `${operation} must receive the settlement-owned signal`
          );
          assert.ok(
            !actual.aborted || expected.aborted,
            `${operation} settlement signal must abort only with the stop deadline`
          );
        } else
          assert.ok(
            actual === undefined || (actual instanceof AbortSignal && !actual.aborted),
            `${operation} must not be cancelled without a stop deadline`
          );
      }
      if (interruptionDelay !== undefined || scenario === 'preserve-request-cleanup') {
        const interruption = samples.filter(
          (sample) => sample.name === 'zlink.relocation.interruption'
        );
        assert.deepEqual(
          interruption.map((sample) => sample.value),
          interruptionDelay === undefined ? [] : [interruptionDelay.seconds]
        );
        t.diagnostic(
          `source interruption samples: ${JSON.stringify(interruption.map((sample) => sample.value))} s`
        );
      }
      const expected =
        scenario.startsWith('preserve') || scenario === 'window-preserve-cleanup' || sourceStops
          ? scenario.includes('restore-failure') || scenario === 'preserve-stale-seal'
            ? 'failed'
            : 'aborted'
          : scenario === 'shutdown-during-session-wait'
            ? 'shutdown'
            : ['missing', 'cancel-without-preserve', 'window-store-primary'].includes(scenario)
              ? 'failed'
              : 'completed';
      const completed = samples.filter((sample) => sample.name === 'zlink.relocation.completed');
      assert.equal(completed.length, 1);
      assert.equal(completed[0].tags.outcome, expected);
      if (expected === 'aborted') assert.equal(completed[0].sourceResumed, true);
      if (scenario.includes('restore-failure') || scenario === 'preserve-stale-seal') {
        assert.equal(sourceResumed, false);
        assert.equal(completed[0].sourceResumed, false);
      }
      if (windowControl) {
        if (scenario === 'window-target-cleanup') {
          assert(failure instanceof ServiceRelocationPostCommitError);
          assert.equal(failure.cause, windowCleanupFailure);
        } else
          assert.equal(
            failure,
            scenario === 'window-store-primary' ? storeFailure : windowCleanupFailure
          );
        assert.deepEqual(windowCleanupObservations, [
          {
            sourceResumed: scenario === 'window-preserve-cleanup',
            completedOutcomes: scenario === 'window-store-primary' ? [] : [expected]
          }
        ]);
        const convergence = samples.filter(
          (sample) => sample.name === 'zlink.relocation.route_convergence'
        );
        assert.equal(convergence.length, 1);
        assert.equal(runtime.isSafeToShutdown(), true);
      }
      if (scenario.startsWith('preserve-request') || scenario === 'preserve-cutover-failure') {
        assert.equal(failure, requestFailure);
      } else if (scenario.startsWith('preserve') && scenario !== 'preserve') {
        assert(failure instanceof AggregateError);
        assert.equal(failure.errors.length, 1);
        if (path === 'wide') {
          assert(failure.errors[0] instanceof AggregateError);
          const originals = scenario.includes('restore-failure')
            ? scenario.includes('cleanup')
              ? [restoreFailure, cleanupFailure]
              : [restoreFailure]
            : [cleanupFailure];
          assert.equal(failure.errors[0].errors.length, originals.length);
          originals.forEach((error, index) => assert.equal(failure.errors[0].errors[index], error));
        } else if (scenario.includes('cleanup')) assert.equal(failure.errors[0], cleanupFailure);
        else if (scenario !== 'preserve-stale-seal' || path === 'coordinator')
          assert.equal(failure.errors[0], restoreFailure);
        else assert.match(failure.errors[0].message, /relocation seal became stale/);
      }
      assert.equal(
        samples.filter((sample) => sample.name === 'zlink.relocation.duration').length,
        1
      );
      assert.equal(
        samples.find((sample) => sample.name === 'zlink.relocation.duration').tags.outcome,
        expected
      );
      assert.equal(
        samples.filter((sample) => sample.name === 'zlink.relocation.started').length,
        1
      );
      assert.equal(samples.filter((sample) => sample.name === 'zlink.relocation.bytes').length, 1);
    });
  }
}

for (const actualFailures of [0, 1, 2]) {
  for (const receivesCleanup of [false, true]) {
    test(`capture rollback keeps error owners/actual=${actualFailures}/receiver=${receivesCleanup}`, async () => {
      const events = [];
      const first = new Error('first actual restore failed');
      const second = new Error('second actual restore failed');
      const cleanup = new Error('cleanup failed');
      const capture = new ServiceCapturedObjectRelocation({}, [
        {
          abortSeal() {
            events.push('first');
            if (actualFailures > 0) throw first;
          }
        },
        {
          abortSeal(onCleanupError) {
            events.push('second');
            onCleanupError(cleanup);
            if (actualFailures > 1) throw second;
          }
        }
      ]);
      const received = [];
      const onCleanup = receivesCleanup
        ? (error) => {
            assert.deepEqual(events, ['second', 'first']);
            received.push(error);
          }
        : undefined;
      if (actualFailures === 0 && receivesCleanup) {
        await capture.abortSource(onCleanup);
        assert.equal(received.length, 1);
        assert(received[0] instanceof AggregateError);
        assert.equal(received[0].errors.length, 1);
        assert.equal(received[0].errors[0], cleanup);
      } else {
        await assert.rejects(capture.abortSource(onCleanup), (error) => {
          assert(error instanceof AggregateError);
          const originals =
            actualFailures === 2
              ? [second, first, cleanup]
              : actualFailures === 1
                ? [first, cleanup]
                : [cleanup];
          assert.equal(error.errors.length, originals.length);
          originals.forEach((original, index) => assert.equal(error.errors[index], original));
          return true;
        });
        assert.equal(received.length, 0);
      }
      assert.deepEqual(events, ['second', 'first']);
    });
  }
}

for (const failure of ['membership', 'FIFO', 'both']) {
  test(`Actor rollback preserves actual failure and always opens replay/${failure}`, async () => {
    const events = [];
    const actual = new Error('FIFO admission failed');
    const membership = new Error('membership cancellation failed');
    const actor = { context: { actorId: 'source-rollback' } };
    const state = {
      spotId: 'source',
      nativeActorRef: { generation: 1n },
      isMoving: false,
      beginMove() {
        this.isMoving = true;
      },
      endMove() {
        this.isMoving = false;
        events.push('ended');
      }
    };
    const runtime = new ZLinkActorTransferRuntime({
      actorHandoff: {
        isActive: () => false,
        begin() {},
        snapshot: () => [],
        admitCanceledPrefix(_actorId, _queue, _preparation, start) {
          events.push('fifo-admit-attempt');
          void start.then(() => events.push('replay-open'));
          if (failure !== 'membership') throw actual;
          return { terminal: Promise.resolve() };
        }
      },
      spotManager: () => ({
        async beginActorTransfer() {},
        async cancelActorTransfer() {
          events.push('membership-cancel');
          if (failure !== 'FIFO') throw membership;
        }
      })
    });
    const prepared = await runtime.prepareMaintenanceSession(actor, state);
    await assert.rejects(
      prepared.rollback(),
      (error) => error === (failure === 'membership' ? membership : actual)
    );
    assert.equal(state.isMoving, false);
    assert.deepEqual(events, ['membership-cancel', 'fifo-admit-attempt', 'ended', 'replay-open']);
  });
}
