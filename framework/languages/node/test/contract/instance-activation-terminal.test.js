'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: waitForTestGuard } = require('node:timers/promises');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/runtime/locations/location-store-repository');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const { ServiceStatefulRuntime } = require('../../packages/framework/dist/internal');
const {
  encodeMultipartPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  encodeChannelEnvelopeParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { runWithFlow } = require('../../packages/framework/dist/runtime/diagnostics/flow-context');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkRuntimeTaskRunner,
  ZLinkRuntimeTaskErrorSink
} = require('../../packages/framework/dist/runtime/execution');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');

function providerFailure(signal) {
  const repository = new ZLinkLocationStoreRepository(new ZLinkInMemoryProviderLocationStore());
  // The provider checks this expired absolute deadline before reading authority.
  return repository.commit(
    { key: { kind: 'instance_spot', globalId: 'room' } },
    signal,
    BigInt(Date.now() - 1)
  );
}

for (const phase of ['commit', 'after-reserve', 'shutdown', 'initialization']) {
  test(
    `activation metric covers ${phase} after application preparation`,
    { timeout: 3000 },
    async (t) => {
      t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1800000000000 });
      const deadlineUnixMs = BigInt(Date.now() + 1);
      const outcomes = [];
      const metrics = {
        recordSpotCount() {},
        startInstanceSpotActivation: () => ({ complete: (outcome) => outcomes.push(outcome) })
      };
      class Room {}
      const manager = new framework.DefaultZLinkSpotManager({
        detachedTaskRunner: new ZLinkRuntimeTaskRunner(
          new ZLinkRuntimeTaskErrorSink(),
          new AbortController().signal
        ),
        spotFactories: [Room],
        instanceSpotFactories: new Map([['mesh', new Map([['Room', Room]])]]),
        metrics
      });
      const runtime = new ServiceStatefulRuntime(
        { setServiceIngress() {}, topology: {} },
        'target',
        7n
      );
      runtime.setDispatchErrorReporter({ metrics }, 'mesh');
      const repository = new ZLinkLocationStoreRepository(new ZLinkInMemoryProviderLocationStore());
      const record = {
        kind: 'instanceSpot',
        activation: 'missing',
        operationKind: 'send',
        deadlineUnixMs,
        operation: { high: 1n, low: 1n },
        sourceNodeRid: 'source',
        sourceNodeGeneration: 1n,
        target: {
          targetSpotId: 'room',
          stableType: 'Room',
          targetNodeRid: 'target',
          targetNodeGeneration: 7n,
          targetMeshName: 'mesh',
          descriptorVersion: '1'
        }
      };
      let prepared = false;
      let release;
      runtime.registerAsyncInstanceActivationAuthority({
        read: async () => ({ kind: 'missing' }),
        async reserve() {
          if (phase === 'after-reserve') t.mock.timers.tick(2);
          if (phase === 'shutdown') runtime.close();
          return {
            kind: 'reserved',
            reservation: { attempt: 1n, authorityOwnerGeneration: 1n, token: 'reservation' }
          };
        },
        commit: () =>
          repository.commit(
            { key: { kind: 'instance_spot', globalId: 'room' } },
            undefined,
            deadlineUnixMs
          ),
        abort: async () => {}
      });
      runtime.registerInstanceApplicationLifecycle({
        isMaterialized: () => false,
        async materialize() {
          await manager.materializeInstance('mesh', 'Room', 'room', 1n);
          prepared = true;
          assert.deepEqual(outcomes, [], 'Preparation must not report Ready before commit.');
          t.mock.timers.tick(2);
          if (phase === 'initialization')
            await new Promise((resolve) => {
              release = resolve;
            });
        },
        discard: async () => {},
        beginTerminal() {},
        completeTerminal: async () => false
      });
      try {
        const operation = runtime.activateMissingInstanceAsync(record, () =>
          assert.fail('Failure admitted.')
        );
        await assert.rejects(
          phase === 'initialization'
            ? Promise.race([
                operation,
                waitForTestGuard(200).then(() => {
                  throw new Error('Activation did not finish at its deadline.');
                })
              ])
            : operation,
          {
            kind:
              phase === 'shutdown'
                ? framework.ZLinkFrameworkErrorKind.ShuttingDown
                : framework.ZLinkFrameworkErrorKind.DeadlineExceeded
          }
        );
        assert.equal(prepared, phase === 'commit' || phase === 'initialization');
        assert.deepEqual(outcomes, [phase === 'shutdown' ? 'shutdown' : 'timed_out']);
      } finally {
        release?.();
        runtime.close();
        await manager.discardInstance('mesh', 'room');
      }
    }
  );
}

test('provider Ready commit preserves DeadlineExceeded instead of cancellation or provider failure', async () => {
  await assert.rejects(providerFailure(), (error) => {
    assert.ok(error instanceof framework.ZLinkFrameworkException);
    assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.DeadlineExceeded);
    return true;
  });
});

test('actual cancellation takes precedence over an expired activation deadline', async () => {
  const cancellation = new AbortController();
  cancellation.abort();
  await assert.rejects(
    providerFailure(cancellation.signal),
    (error) => error === cancellation.signal.reason
  );
});

test('disabled activation diagnostics do not decode the retained message or inspect its error', () => {
  const runtime = new ServiceStatefulRuntime({ setServiceIngress() {} }, 'target', 7n);
  runtime.setDispatchErrorReporter(
    {
      captureEnabled: () => false,
      flow: { accepts: () => false, flowCreationEnabled: () => false }
    },
    'mesh'
  );
  try {
    runtime.finishMissingInstanceActivationFailure(
      {},
      { operationKind: 'send' },
      {
        get name() {
          assert.fail('Disabled diagnostics inspected the error.');
        }
      },
      undefined,
      Buffer.alloc(0)
    );
  } finally {
    runtime.close();
  }
});

for (const kind of ['deadline', 'rejected', 'shutdown']) {
  test(`activation metric consumes typed ${kind} result`, async () => {
    const error =
      kind === 'deadline'
        ? await providerFailure().catch((error) => error)
        : kind === 'shutdown'
          ? new DOMException('Runtime stopped.', 'AbortError')
          : new framework.ZLinkFrameworkException(
              framework.ZLinkFrameworkErrorKind.Rejected,
              'Factory rejected.'
            );
    const outcomes = [];
    const runtime = new ServiceStatefulRuntime({ setServiceIngress() {} }, 'target', 7n);
    runtime.setDispatchErrorReporter(
      {
        metrics: {
          startInstanceSpotActivation: () => ({ complete: (outcome) => outcomes.push(outcome) })
        }
      },
      'mesh'
    );
    runtime.runMissingInstanceActivation = async () => {
      throw error;
    };
    try {
      await assert.rejects(
        runtime.activateMissingInstanceAsync(
          {
            target: { targetSpotId: 'room', targetMeshName: 'mesh', stableType: 'Room' },
            operation: { high: 1n, low: 1n }
          },
          () => assert.fail('Failed activation was admitted.')
        ),
        (actual) => actual === error
      );
      assert.deepEqual(outcomes, [
        kind === 'deadline' ? 'timed_out' : kind === 'shutdown' ? 'shutdown' : 'rejected'
      ]);
    } finally {
      runtime.close();
    }
  });
  for (const local of [false, true]) {
    test(`${local ? 'local' : 'remote'} one-way ${kind} has exactly one original-flow drop`, async () => {
      const error =
        kind === 'deadline'
          ? await providerFailure().catch((error) => error)
          : kind === 'shutdown'
            ? new DOMException('Runtime stopped.', 'AbortError')
            : new framework.ZLinkFrameworkException(
                framework.ZLinkFrameworkErrorKind.Rejected,
                'Factory rejected.'
              );
      const flow = { flowId: '019a0000-0000-7000-8000-000000000001', flowOrigin: 'Application' };
      const payload = runWithFlow(flow, () => ({
        payload: encodeMultipartPayload(
          encodeChannelEnvelopeParts(3, 'instance', 'Notice', {}).map((part) =>
            ZLinkBufferMessage.retainPayload(ZLinkBufferMessage.from(part))
          )
        ),
        packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
        contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
      }));
      const events = [];
      const reports = [];
      let finished;
      const terminal = new Promise((resolve) => {
        finished = resolve;
      });
      const owner = {
        retain() {
          return this;
        },
        countWaiting() {},
        close() {}
      };
      let ingress;
      const runtime = new ServiceStatefulRuntime(
        {
          setServiceIngress(handler) {
            ingress = handler;
          },
          reserveLocalIngress: async () => owner
        },
        'target',
        7n
      );
      const source = local
        ? runtime
        : new ServiceStatefulRuntime(
            {
              setServiceIngress() {},
              async sendApplication(_target, parts) {
                await ingress({
                  sourceRoutingId: 'source',
                  sourceNodeGeneration: 1n,
                  parts,
                  ...decodeRouteMeshIngress(parts, false),
                  applicationJobOwner: owner
                });
                return true;
              }
            },
            'source',
            1n
          );
      runtime.setDispatchErrorReporter(
        {
          captureEnabled: () => true,
          report: (event) => {
            reports.push(event);
            finished();
          },
          flow: {
            accepts: () => true,
            flowCreationEnabled: () => true,
            trace: (event) => events.push(event)
          }
        },
        'mesh'
      );
      runtime.validateInstanceIngress = () => {};
      runtime.registerAsyncInstanceActivationAuthority({});
      runtime.runMissingInstanceActivation = async () => {
        throw error;
      };
      const record = {
        kind: 'instanceSpot',
        activation: 'missing',
        target: {
          targetSpotId: 'room',
          stableType: 'Room',
          targetNodeRid: 'target',
          targetNodeGeneration: 7n,
          targetMeshName: 'mesh',
          descriptorVersion: '1'
        },
        sourceNodeRid: local ? 'target' : 'source',
        sourceNodeGeneration: 1n,
        operation: { high: 1n, low: 1n },
        operationKind: 'send',
        deadlineUnixMs: BigInt(Date.now() - 1)
      };
      try {
        // Detached activation runs without the source ambient context.
        await source.sendToMissingInstanceSpot(record.target, payload, record.deadlineUnixMs);
        await terminal;
        await new Promise((resolve) => setImmediate(resolve));
        assert.equal(events.length, 1);
        assert.equal(events[0].outcome, 'dropped');
        assert.equal(events[0].surface, 'instance_spot');
        assert.equal(
          events[0].errorReason,
          kind === 'deadline'
            ? 'activation_timeout'
            : kind === 'shutdown'
              ? 'shutdown'
              : 'activation_rejected'
        );
        assert.equal(events[0].flowId, flow.flowId);
        assert.equal(events[0].flowOrigin, flow.flowOrigin);
        assert.equal(events[0].errorType, error.name);
        assert.equal(events[0].errorMessage, error.message);
        assert.equal(reports.length, 1);
        assert.equal(reports[0].error, error);
      } finally {
        runtime.close();
        if (!local) source.close();
      }
    });
  }
}

test('Location runtime §7.1 (1)', { timeout: 10000 }, async (t) => {
  const { fixture, SPOT } = require('./fixtures/instance-activation-host');
  const deferred = require('./helpers/deferred.cjs');
  const f = await fixture(t, true);
  const host = await f.start('target', 'owner');
  const read = deferred();
  const release = deferred();
  f.holdReads((key) => {
    if (!key.value.startsWith('authority\0')) return;
    read.resolve();
    return release.promise;
  });
  let admitted = 0;
  const request = () => host.receive(host.record(SPOT, 'room', 'request'), () => admitted++);
  const first = request();
  await read.promise;
  const second = request();
  host.shutdown.abort();
  release.resolve();
  const results = await Promise.allSettled([first, second]);
  assert.equal(f.authorityWrites.length, 0);
  assert.equal(host.factories, 0);
  assert.equal(admitted, 0);
  assert.equal(host.runtime.pendingInstanceActivations.size, 0);
  assert.equal((await f.read()).kind, 'missing');
  for (const result of results) {
    assert.equal(result.status, 'rejected');
    assert.equal(result.reason.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
  }
});

test('Location runtime §7.1 (2)', async (t) => {
  const { fixture } = require('./fixtures/instance-activation-host');
  const f = await fixture(t, true);
  const owner = await f.start('first', 'owner');
  const other = await f.start('second', 'other');
  await owner.activate();
  const reserve = other.authority.reserve.bind(other.authority);
  let attempts = 0;
  other.authority.reserve = (...args) => {
    attempts++;
    return reserve(...args);
  };
  await assert.rejects(other.activate(), { kind: framework.ZLinkFrameworkErrorKind.Unavailable });
  assert.equal(attempts, 0);
  other.shutdown.abort();
  await assert.rejects(other.activate(), { kind: framework.ZLinkFrameworkErrorKind.Unavailable });
  assert.equal(attempts, 0);
  assert.equal(other.factories, 0);
});

test('Location runtime §7.1 (3)', async () => {
  let closed = 0;
  class Room {
    onClosing() {
      closed++;
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    detachedTaskRunner: new ZLinkRuntimeTaskRunner(
      new ZLinkRuntimeTaskErrorSink(),
      new AbortController().signal
    ),
    spotFactories: [Room],
    instanceSpotFactories: new Map([['mesh', new Map([['Room', Room]])]])
  });
  for (const ready of [false, true]) {
    await manager.materializeInstance('mesh', 'Room', 'room', 1n, undefined, 'first-terminal');
    if (ready) manager.publishInstance({ targetSpotId: 'room', objectGeneration: 1n }, 'mesh');
    await manager.discardInstance('mesh', 'room');
    assert.equal(closed, ready ? 1 : 0);
  }
});

for (const phase of ['read', 'release', 'refresh']) {
  test(`Location runtime §7.1 channel completion during ${phase}`, async (t) => {
    const { fixture, SPOT } = require('./fixtures/instance-activation-host');
    const {
      decodeMultipartParts
    } = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
    const f = await fixture(t, true);
    const host = await f.start('target', 'owner');
    if (phase !== 'read') {
      const record = host.record();
      await host.authority.reserve(record.target, record.deadlineUnixMs);
      assert.equal((await f.read()).allocation.state, 'reserved');
    }
    const failure = new framework.ZLinkFrameworkException(
      framework.ZLinkFrameworkErrorKind.Unavailable,
      'Store unavailable'
    );
    const read = f.store.readAuthority.bind(f.store);
    let reads = 0;
    let releases = 0;
    f.store.readAuthority = async (...args) => {
      reads++;
      if (reads === 1 && phase === 'read') throw failure;
      if (reads === 2 && phase === 'refresh') throw failure;
      return read(...args);
    };
    f.store.releaseEndedReservation = async () => {
      releases++;
      if (phase === 'release') throw failure;
      return false;
    };
    const selected = [];
    const transport = new framework.ZLinkHostSpotAddressTransport({
      resolver: () => ({ resolve: async () => undefined }),
      routed: {},
      meshNames: () => ['mesh'],
      meshNode: () => ({
        instanceSpotPlacementTypes: () => ['room'],
        selectObjectPlacement() {
          const targetNodeRid = selected.length === 0 ? 'target' : 'other';
          selected.push(targetNodeRid);
          return {
            kind: 'selected',
            target: { targetNodeRid, targetNodeGeneration: 1n, descriptorVersion: '1' }
          };
        },
        async requestToMissingInstanceSpot(target, encoded) {
          assert.equal(target.targetNodeRid, 'target');
          const replies = [];
          await host.runtime.continueMissingInstanceActivation(
            { sourceRoutingId: 'source', sourceNodeGeneration: 1n },
            host.record(SPOT, 'room', 'request'),
            encodeMultipartPayload(
              encoded.map((part) => ZLinkBufferMessage.retainPayload(ZLinkBufferMessage.from(part)))
            ),
            (...args) => replies.push(args)
          );
          assert.equal(replies.length, 1);
          const [terminalResult, failureCode, body] = replies[0];
          return {
            terminalResult,
            failureCode,
            parts: body ? decodeMultipartParts(body.payload, ZLinkBufferMessage.fromOwned) : []
          };
        }
      }),
      completions: () => ({ submit: (operation) => operation() }),
      defaultRequestTimeoutMs: 5000
    });
    class Query {}
    await assert.rejects(
      transport.requestToSpotAddress(SPOT, new Query(), {
        instanceSpot: true,
        instanceSpotType: 'room'
      }),
      { kind: framework.ZLinkFrameworkErrorKind.Unavailable }
    );
    assert.deepEqual(selected, ['target']);
    assert.equal(reads, phase === 'refresh' ? 2 : 1);
    assert.equal(releases, phase === 'read' ? 0 : 1);
    assert.equal(host.factories, 0);
    if (phase === 'read') assert.equal((await f.read()).kind, 'missing');
    else assert.equal((await f.read()).allocation.state, 'reserved');
  });
}

test('a first request rechecks capacity at the target before the factory runs', async (t) => {
  const { fixture, SPOT } = require('./fixtures/instance-activation-host');
  const f = await fixture(t, true, { spotLimit: 1 });
  const host = await f.start('target', 'owner');
  await host.activate('occupied');
  const {
    internalFrameworkErrorKind,
    ZLinkFrameworkInternalErrorKind
  } = require('../../packages/framework/dist/runtime/framework-errors-internal');
  await assert.rejects(
    host.receive(host.record(SPOT, 'room', 'request'), () => assert.fail()),
    (error) => {
      assert.equal(error.kind, framework.ZLinkFrameworkErrorKind.Unavailable);
      assert.equal(
        internalFrameworkErrorKind(error),
        ZLinkFrameworkInternalErrorKind.RouteNotConnected
      );
      return true;
    }
  );
  assert.equal(host.factories, 1);
  assert.equal((await f.read()).kind, 'missing');
});

test('Location runtime §7.1 (4)', async (t) => {
  const { fixture } = require('./fixtures/instance-activation-host');
  const f = await fixture(t, true);
  const host = await f.start('target', 'owner');
  host.descriptor = { state: 'retiring', placementWeight: 0 };
  const { SPOT } = require('./fixtures/instance-activation-host');
  await assert.rejects(
    host.receive(host.record(SPOT, 'room', 'request'), () => assert.fail()),
    {
      kind: framework.ZLinkFrameworkErrorKind.Unavailable
    }
  );
  await assert.rejects(host.activate(), { name: 'ServiceStaleGenerationError' });
  host.shutdown.abort();
  await assert.rejects(host.activate(), { kind: framework.ZLinkFrameworkErrorKind.ShuttingDown });
  assert.equal(f.authorityWrites.length, 0);
});

for (const [index, own, type, expected] of [
  [6, false, 'room', 'Unavailable'],
  [7, false, 'other-room', 'TypeMismatch'],
  [8, true, 'room', 'ShuttingDown']
]) {
  test(`Location runtime §7.1 (${index})`, async (t) => {
    const { fixture } = require('./fixtures/instance-activation-host');
    const {
      internalFrameworkErrorKind,
      ZLinkFrameworkInternalErrorKind
    } = require('../../packages/framework/dist/runtime/framework-errors-internal');
    const f = await fixture(t, true);
    const owner = await f.start('first', 'owner');
    const target = own ? owner : await f.start('second', 'other');
    const record = owner.record();
    await owner.authority.reserve(record.target, record.deadlineUnixMs);
    const before = await f.read();
    assert.equal(before.allocation.state, 'reserved');
    target.shutdown.abort();
    await assert.rejects(target.activate(undefined, type), (error) =>
      expected === 'TypeMismatch'
        ? internalFrameworkErrorKind(error) === ZLinkFrameworkInternalErrorKind.SpotTypeMismatch
        : error.kind === framework.ZLinkFrameworkErrorKind[expected]
    );
    assert.equal(target.factories, 0);
    assert.equal((await f.read()).storeVersion.value, before.storeVersion.value);
  });
}
