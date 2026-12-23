const { ServiceWireFrameworkErrorCode: code } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const assert = require('node:assert/strict');
const test = require('node:test');
const { setImmediate: nextTurn } = require('node:timers/promises');
const { RequestResult } = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  RequestRuntime
} = require('../../packages/framework/dist/runtime/foundation/request-runtime');
const {
  ZLinkRuntimeRouteTransport
} = require('../../packages/framework/dist/runtime/channels/channel-transports');
const {
  ZLinkHostSpotAddressTransport
} = require('../../packages/framework/dist/runtime/host/spot-address-transport');
const protocol = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ZLinkBufferMessage
} = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  createInternalFrameworkException,
  ZLinkFrameworkInternalErrorKind
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const {
  ZLinkSubmitStatus
} = require('../../packages/framework/dist/runtime/messaging/submission-result');

const { v2Code } = require('./helpers/framework-error-mapping-fixture');
const fixture = require('../../../../runtime/conformance/spot-close-v1.json');
for (const scenario of fixture.authorityFollowCases) {
  const failureCode = scenario.failureCode === undefined ? code.spotMoving : v2Code(scenario.failureCode);
  test(`Instance authority follow keeps one entry and deadline: ${scenario.name}${
    scenario.authority === 'Creating' ? ' across two Object Servers' : ''
  }`, async (t) => {
    const waitsUntilDeadline = scenario.refusals < 0;
    const requestTimeoutMs = waitsUntilDeadline ? 20 : 1000;
    // Only an authority read moves this clock, so the deadline falls on a known read.
    const readMs = 5;
    let nowMs = 1000;
    if (waitsUntilDeadline) t.mock.method(performance, 'now', () => nowMs);
    const requests = new RequestRuntime();
    let reads = 0,
      invalidations = 0,
      activations = 0,
      attempts = 0;
    let originalEntry, originalDeadline, replyParts;
    const route = {
      routerChannelId: 'mesh',
      targetNodeRid: 'old-owner',
      spotId: 'room',
      spotKind: framework.ZLinkSpotKind.Instance,
      stableType: 'Room',
      targetSpotGeneration: 3n,
      targetNodeGeneration: 2n,
      authorityOwnerGeneration: 4n,
      targetOwnerId: 'owner',
      ownerLeaseGeneration: 5n,
      authorityStoreVersion: 'v1'
    };
    const node = {
      requestInstanceSpot(_route, parts) {
        assert.equal(_route.targetNodeRid, reads === 1 ? 'old-owner' : 'new-owner');
        replyParts = protocol
          .encodeChannelReplyParts(
            protocol.decodeChannelEnvelope(parts.map(ZLinkBufferMessage.from)).header,
            'new-incarnation'
          )
          .map(ZLinkBufferMessage.from);
        return 2n;
      },
      instanceSpotPlacementTypes: () => ['Room'],
      selectObjectPlacement: () => ({
        kind: 'selected',
        target: {
          targetNodeRid: 'other-object-server',
          targetNodeGeneration: 8n,
          descriptorVersion: 'other-server-v1'
        }
      }),
      requestToMissingInstanceSpot(_target, parts) {
        activations++;
        if (scenario.authority === 'Creating') {
          throw new framework.ZLinkFrameworkException(
            framework.ZLinkFrameworkErrorKind.Unavailable,
            'Instance Spot creation is in progress.'
          );
        }
        replyParts = protocol
          .encodeChannelReplyParts(
            protocol.decodeChannelEnvelope(parts.map(ZLinkBufferMessage.from)).header,
            'new-incarnation'
          )
          .map(ZLinkBufferMessage.from);
        return { high: 9n, low: 1n };
      }
    };
    const ownerCompletions = {
      submit(submit, _signal, entry, receiver) {
        originalEntry ??= entry;
        originalDeadline ??= entry.deadlineMs;
        assert.equal(entry, originalEntry);
        assert.equal(entry.deadlineMs, originalDeadline);
        assert.equal(entry.isPending(), true);
        assert.equal(requests.registry.size, 1);
        if (attempts > 0) assert.equal(reads, attempts + 1);
        submit();
        attempts++;
        const refused = scenario.refusals < 0 || attempts <= scenario.refusals;
        receiver.operationCompleted(entry.id, {
          terminalResult: refused
            ? failureCode === code.workerQueueFull
              ? RequestResult.Rejected
              : RequestResult.Conflict
            : RequestResult.Ok,
          failureCode: refused ? failureCode : code.none,
          parts: refused ? [] : replyParts
        });
      }
    };
    const coldCompletions = {
      async submit(submit, _signal, entry) {
        assert.equal(entry, originalEntry);
        assert.equal(entry.deadlineMs, originalDeadline);
        assert.equal(entry.isPending(), true);
        assert.equal(requests.registry.size, 1);
        submit();
        return {
          terminalResult: RequestResult.Ok,
          failureCode: 0,
          parts: replyParts
        };
      }
    };
    const routed = new ZLinkRuntimeRouteTransport(
      () => undefined,
      undefined,
      () => ({ meshNode: () => node, meshCompletionTable: () => ownerCompletions })
    );
    let targetReady = false;
    let releaseInitialization;
    const initializationGate = new Promise((resolve) => {
      releaseInitialization = resolve;
    });
    const targetInitialization = (async () => {
      await initializationGate;
      targetReady = true;
    })();
    let observedCreating;
    const creatingObserved = new Promise((resolve) => {
      observedCreating = resolve;
    });
    const creatingResolver = new framework.ZLinkAuthoritySpotRouteResolver(
      {
        async readAuthority() {
          if (targetReady) {
            return {
              kind: 'snapshot',
              storeVersion: { value: 'ready-attempt' },
              payload: framework.encodeServiceInstanceAuthorityPayload({
                state: 'ready',
                stableType: 'Room',
                spotId: 'room',
                ownerId: 'owner',
                ownerLeaseGeneration: 5n,
                ownerMeshName: 'mesh',
                ownerNodeRid: 'new-owner',
                ownerNodeGeneration: 3n
              }),
              objectGeneration: 3n,
              authorityOwnerGeneration: 4n,
              ownerId: 'owner',
              ownerLeaseGeneration: 5n,
              allocation: {
                state: 'active',
                objectKind: 'instance_spot',
                stableType: 'Room',
                descriptor: { meshName: 'mesh', rid: 'new-owner' },
                descriptorLifecycleGeneration: 3n
              },
              storeNow: new Date()
            };
          }
          observedCreating();
          return {
            kind: 'snapshot',
            storeVersion: { value: 'pending-attempt' },
            payload: framework.encodeServiceInstanceAuthorityPayload({
              state: 'coldActivating',
              stableType: 'Room',
              spotId: 'room',
              ownerId: 'owner',
              ownerLeaseGeneration: 5n,
              ownerMeshName: 'mesh',
              ownerNodeRid: 'new-owner',
              ownerNodeGeneration: 3n
            }),
            objectGeneration: 3n,
            authorityOwnerGeneration: 4n,
            ownerId: 'owner',
            ownerLeaseGeneration: 5n,
            allocation: { state: 'reserved', objectKind: 'instance_spot', stableType: 'Room' },
            pendingCreation: { requestContentReference: 'same-attempt' },
            storeNow: new Date()
          };
        }
      },
      (mesh) => mesh
    );
    const address = new framework.ZLinkHostSpotAddressTransport({
      requests,
      resolver: () => ({
        async resolve() {
          reads++;
          nowMs += readMs;
          if (reads === 1) return route;
          if (scenario.authority === 'Ready') return { ...route, targetNodeRid: 'new-owner' };
          if (scenario.authority === 'Creating')
            return creatingResolver.resolve('room', undefined, {});
          throw createInternalFrameworkException(
            ZLinkFrameworkInternalErrorKind.SpotRouteNotFound,
            'released'
          );
        },
        invalidate() {
          invalidations++;
        }
      }),
      routed,
      meshNames: () => ['mesh'],
      meshNode: () => node,
      completions: () => coldCompletions,
      defaultRequestTimeoutMs: requestTimeoutMs
    });
    class Ping {}
    try {
      const reply = address.requestToSpotAddress('room', new Ping(), {
        instanceSpot: scenario.intent,
        instanceSpotType: 'Room'
      });
      if (scenario.authority === 'Creating') {
        await creatingObserved;
        releaseInitialization();
        await targetInitialization;
      }
      if (scenario.terminal === 'reply') assert.equal(await reply, 'new-incarnation');
      else
        await assert.rejects(
          reply,
          (error) => error.kind === framework.ZLinkFrameworkErrorKind[scenario.terminal]
        );
      if (!waitsUntilDeadline) {
        assert.equal(reads, scenario.terminal === 'reply' ? scenario.refusals + 1 : 1);
        assert.equal(
          invalidations,
          failureCode === code.workerQueueFull ? 0 : scenario.intent ? scenario.refusals : 1
        );
      } else assert.equal(reads, requestTimeoutMs / readMs, 'authority is read until the deadline');
      assert.equal(activations, scenario.authority === 'Missing' ? 1 : 0);
      assert.equal(requests.registry.size, 0);
    } finally {
      requests.close();
    }
  });
}

test('Instance Spot send waits through Creating beyond its activation deadline', async () => {
  const timeoutMs = 20;
  let releaseInitialization;
  let observedCreating;
  const initializationGate = new Promise((resolve) => {
    releaseInitialization = resolve;
  });
  const creatingObserved = new Promise((resolve) => {
    observedCreating = resolve;
  });
  let observedSignal;
  let targetReady = false;
  const authorityResolver = new framework.ZLinkAuthoritySpotRouteResolver(
    {
      async readAuthority(_key, signal) {
        observedSignal ??= signal;
        if (targetReady) {
          return {
            kind: 'snapshot',
            storeVersion: { value: 'ready' },
            payload: framework.encodeServiceInstanceAuthorityPayload({
              state: 'ready',
              stableType: 'Room',
              spotId: 'room',
              ownerId: 'owner',
              ownerLeaseGeneration: 5n,
              ownerMeshName: 'mesh',
              ownerNodeRid: 'object-server-a',
              ownerNodeGeneration: 3n
            }),
            objectGeneration: 3n,
            authorityOwnerGeneration: 4n,
            ownerId: 'owner',
            ownerLeaseGeneration: 5n,
            allocation: {
              state: 'active',
              objectKind: 'instance_spot',
              stableType: 'Room',
              descriptor: { meshName: 'mesh', rid: 'object-server-a' },
              descriptorLifecycleGeneration: 3n
            },
            storeNow: new Date()
          };
        }
        observedCreating();
        return {
          kind: 'snapshot',
          storeVersion: { value: 'creating' },
          payload: framework.encodeServiceInstanceAuthorityPayload({
            state: 'coldActivating',
            stableType: 'Room',
            spotId: 'room',
            ownerId: 'owner',
            ownerLeaseGeneration: 5n,
            ownerMeshName: 'mesh',
            ownerNodeRid: 'object-server-a',
            ownerNodeGeneration: 3n
          }),
          objectGeneration: 3n,
          authorityOwnerGeneration: 4n,
          ownerId: 'owner',
          ownerLeaseGeneration: 5n,
          allocation: { state: 'reserved', objectKind: 'instance_spot', stableType: 'Room' },
          pendingCreation: { requestContentReference: 'same-attempt' },
          storeNow: new Date()
        };
      }
    },
    (meshName) => meshName
  );
  let delivered = false;
  const address = new ZLinkHostSpotAddressTransport({
    resolver: () => authorityResolver,
    routed: {
      async sendToSpot(target) {
        assert.equal(target.targetNodeRid, 'object-server-a');
        delivered = true;
        return { status: ZLinkSubmitStatus.Submitted };
      }
    },
    meshNames: () => [],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: timeoutMs
  });
  const send = address.sendToSpotAddress('room', {}, { instanceSpot: true }).then(
    () => undefined,
    (error) => error
  );
  await creatingObserved;
  await new Promise((resolve) => setTimeout(resolve, timeoutMs + 20));
  releaseInitialization();
  await initializationGate.then(() => {
    targetReady = true;
  });
  const error = await send;
  assert.equal(observedSignal, undefined);
  assert.equal(error, undefined);
  assert.equal(delivered, true);
});

test('Instance Spot request still ends at its request deadline while Creating', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  t.mock.method(performance, 'now', () => Date.now());
  const requestTimeoutMs = 20;
  const requests = new RequestRuntime();
  let observedSignal;
  const address = new ZLinkHostSpotAddressTransport({
    requests,
    resolver: () => ({
      resolve(_spotId, signal, instanceIntent) {
        assert.deepEqual(instanceIntent, { instanceSpot: true });
        observedSignal = signal;
        return new Promise((_resolve, reject) =>
          signal.addEventListener('abort', () => reject(signal.reason), { once: true })
        );
      }
    }),
    routed: {},
    meshNames: () => [],
    meshNode: () => undefined,
    completions: () => undefined,
    defaultRequestTimeoutMs: requestTimeoutMs
  });
  try {
    const reply = address.requestToSpotAddress('room', {}, { instanceSpot: true });
    let ended = false;
    reply.catch(() => {
      ended = true;
    });
    t.mock.timers.tick(requestTimeoutMs - 1);
    await nextTurn();
    assert.equal(ended, false, 'the request waits until its deadline');
    assert.equal(observedSignal?.aborted, false);
    t.mock.timers.tick(1);
    await nextTurn();
    assert.equal(ended, true, 'the request ends at its deadline');
    await assert.rejects(
      reply,
      (error) => error.kind === framework.ZLinkFrameworkErrorKind.DeadlineExceeded
    );
    assert.equal(observedSignal.aborted, true);
  } finally {
    requests.close();
  }
});

test('Instance Spot request waits on the target Object Server initialization gate', async () => {
  const requests = new RequestRuntime();
  let authority;
  let signalCreatingObserved;
  const creatingObserved = new Promise((resolve) => {
    signalCreatingObserved = resolve;
  });
  let releaseInitialization;
  const initializationGate = new Promise((resolve) => {
    releaseInitialization = resolve;
  });
  const targetInitialization = (async () => {
    await initializationGate;
    authority = ready;
  })();
  const creating = {
    kind: 'snapshot',
    storeVersion: { value: 'creating-attempt' },
    payload: framework.encodeServiceInstanceAuthorityPayload({
      state: 'coldActivating',
      stableType: 'Room',
      spotId: 'room',
      ownerId: 'owner-a',
      ownerLeaseGeneration: 5n,
      ownerMeshName: 'mesh',
      ownerNodeRid: 'object-server-a',
      ownerNodeGeneration: 3n
    }),
    objectGeneration: 3n,
    authorityOwnerGeneration: 4n,
    ownerId: 'owner-a',
    ownerLeaseGeneration: 5n,
    allocation: { state: 'reserved', objectKind: 'instance_spot', stableType: 'Room' },
    pendingCreation: { requestContentReference: 'same-attempt' },
    storeNow: new Date()
  };
  const ready = {
    ...creating,
    storeVersion: { value: 'ready-attempt' },
    payload: framework.encodeServiceInstanceAuthorityPayload({
      state: 'ready',
      stableType: 'Room',
      spotId: 'room',
      ownerId: 'owner-a',
      ownerLeaseGeneration: 5n,
      ownerMeshName: 'mesh',
      ownerNodeRid: 'object-server-a',
      ownerNodeGeneration: 3n
    }),
    allocation: {
      state: 'active',
      objectKind: 'instance_spot',
      stableType: 'Room',
      descriptor: { meshName: 'mesh', rid: 'object-server-a' },
      descriptorLifecycleGeneration: 3n
    },
    pendingCreation: undefined
  };
  authority = creating;
  const resolver = new framework.ZLinkAuthoritySpotRouteResolver(
    {
      async readAuthority() {
        if (authority === creating) signalCreatingObserved();
        return authority;
      }
    },
    (meshName) => meshName
  );
  let replyParts;
  let coldPlacements = 0;
  const objectServers = new Map([
    [
      'object-server-a',
      {
        requestInstanceSpot(route, parts) {
          assert.equal(route.targetNodeRid, 'object-server-a');
          replyParts = protocol
            .encodeChannelReplyParts(
              protocol.decodeChannelEnvelope(parts.map(ZLinkBufferMessage.from)).header,
              'same-attempt-ready'
            )
            .map(ZLinkBufferMessage.from);
          return { high: 1n, low: 1n };
        }
      }
    ],
    [
      'object-server-b',
      {
        requestToMissingInstanceSpot() {
          coldPlacements++;
          throw new framework.ZLinkFrameworkException(
            framework.ZLinkFrameworkErrorKind.Unavailable,
            'Instance Spot creation is in progress.'
          );
        }
      }
    ]
  ]);
  const sourceNode = {
    requestInstanceSpot(route, ...args) {
      return objectServers.get(route.targetNodeRid).requestInstanceSpot(route, ...args);
    },
    instanceSpotPlacementTypes: () => ['Room'],
    selectObjectPlacement: () => ({
      kind: 'selected',
      target: {
        targetNodeRid: 'object-server-b',
        targetNodeGeneration: 8n,
        descriptorVersion: 'server-b-v1'
      }
    }),
    requestToMissingInstanceSpot(target, ...args) {
      return objectServers.get(target.targetNodeRid).requestToMissingInstanceSpot(target, ...args);
    }
  };
  const completions = {
    submit(submit, _signal, entry, receiver) {
      submit();
      receiver.operationCompleted(entry.id, {
        terminalResult: RequestResult.Ok,
        failureCode: 0,
        parts: replyParts
      });
    }
  };
  const routed = new ZLinkRuntimeRouteTransport(
    () => undefined,
    undefined,
    () => ({ meshNode: () => sourceNode, meshCompletionTable: () => completions })
  );
  const address = new ZLinkHostSpotAddressTransport({
    requests,
    resolver: () => resolver,
    routed,
    meshNames: () => ['mesh'],
    meshNode: () => sourceNode,
    completions: () => completions,
    defaultRequestTimeoutMs: 1000
  });
  class Ping {}
  try {
    const reply = address.requestToSpotAddress('room', new Ping(), {
      instanceSpot: true,
      instanceSpotType: 'Room'
    });
    await creatingObserved;
    releaseInitialization();
    await targetInitialization;
    assert.equal(await reply, 'same-attempt-ready');
    assert.equal(coldPlacements, 0);
  } finally {
    requests.close();
  }
});
