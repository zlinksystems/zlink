const { decodeRouteMeshIngress } = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const assert = require('node:assert/strict');
const test = require('node:test');
const { SubmitResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  classifySubmitResult,
  requireOneWayCompletion
} = require('../../packages/framework/dist/runtime/messaging/submission-result');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/contracts');
const {
  zlinkRuntimeDefaultLocationOptions
} = require('../../packages/framework/dist/contracts/Locations/Options');

test('location queries default to a page of 100', () => {
  assert.equal(zlinkRuntimeDefaultLocationOptions.listPageSize, 100);
});

test('v2 channel weights accept the glossary bounds and reject values outside them', () => {
  const {
    encodeServiceWireMessage,
    parseServiceWireMessage,
    validateServiceWireMessage
  } = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
  const {
    requirePublicWeight
  } = require('../../packages/framework/dist/contracts/Configuration/RegistrationBuilderPolicy');
  // protoc --encode=zlink.framework.service.v1.ChannelEntry, channel_name: "orders".
  for (const [weight, hex] of [[0, '0a066f72646572731000'], [10_000, '0a066f726465727310904e']]) {
    const bytes = Buffer.from(hex, 'hex');
    const entry = { channelName: 'orders', weight };
    const decoded = parseServiceWireMessage('ChannelEntry', bytes);
    validateServiceWireMessage('ChannelEntry', decoded, {});
    assert.deepEqual(decoded, entry);
    validateServiceWireMessage('ChannelEntry', entry, {});
    assert.deepEqual(Buffer.from(encodeServiceWireMessage('ChannelEntry', entry)), bytes);
  }
  for (const weight of [-1, 10_001]) {
    assert.throws(() => requirePublicWeight(weight, 'Channel weight'), /Channel weight.*0.*10000/u);
  }
  const invalid = { channelName: 'orders', weight: 10_001 };
  const rejection = { name: 'ServiceWireValidationError', field: 'weight', rule: 'weight' };
  assert.throws(() => validateServiceWireMessage('ChannelEntry', invalid, {}), rejection);
  const decoded = parseServiceWireMessage('ChannelEntry', Buffer.from('0a066f726465727310914e', 'hex'));
  assert.deepEqual(decoded, invalid);
  assert.throws(() => validateServiceWireMessage('ChannelEntry', decoded, {}), rejection);
});

test('one-way NOT_ADMITTED completes with Rejected', () => {
  assert.throws(
    () => requireOneWayCompletion(classifySubmitResult(SubmitResult.NotAdmitted, 'Actor send'), 'Actor send'),
    (error) => error.kind === ZLinkFrameworkErrorKind.Rejected
  );
});

test('operation deadline cancellation completes with DeadlineExceeded instead of InternalFailure', async (context) => {
  const { ServiceStatefulRuntime } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const { encodeUserSpotCreateHeader, decodeStatefulReply } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
  const { ApplicationIngressRecordOwner } = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
  const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
  const { ServiceWireFrameworkErrorCode } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
  context.mock.timers.enable({ apis: ['setTimeout'] });
  let ingress;
  let handlerStarted;
  const started = new Promise((resolve) => { handlerStarted = resolve; });
  let replied;
  const reply = new Promise((resolve) => { replied = resolve; });
  const permit = {
    origin: 'remote',
    markApplicationQueued() {}, detachForHandlerTurn() {},
    releaseBeforeHandler() {}, releaseAfterInternalProcessing() {}
  };
  const runtime = new ServiceStatefulRuntime({
    topology: { peer: () => ({ descriptor: { lifecycleGeneration: 5n } }) },
    peerLifecycleGeneration: () => 5n,
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved: () => () => {},
    setServiceIngress(handler) { ingress = handler; },
    replyService(_record, parts) { replied(parts); }
  }, 'target', 7n);
  try {
    runtime.registerUserSpotOperationHandler({
      async create(_record, signal) {
        return await new Promise((_resolve, reject) => {
          signal.addEventListener('abort', () => reject(signal.reason), { once: true });
          handlerStarted();
        });
      },
      async close() { assert.fail('Close must not be called'); }
    });
    const parts = [encodeUserSpotCreateHeader({
        operation: { high: 1n, low: 2n }, correlation: 3n,
        sourceNodeRid: 'source', sourceNodeGeneration: 5n,
        spotId: 'gap-loc-spot', stableType: 'Room',
        reservation: {
          reservationId: 'reservation', expectedStoreVersion: 'version',
          objectGeneration: 1n, authorityOwnerGeneration: 1n,
          targetNodeRid: 'target', targetNodeGeneration: 7n,
          targetOwnerId: 'owner', targetOwnerLeaseGeneration: 1n,
          pendingCapacityDelta: 1
        },
        deadlineUnixMs: BigInt(Date.now() + 1000)
    })];
    await ingress({
      ...decodeRouteMeshIngress(parts, true),
      sourceRoutingId: 'source', sourceNodeGeneration: 5n, requestSequence: 1n,
      applicationJobOwner: ApplicationIngressRecordOwner.create({ acquire: async () => permit }, permit, { close() {} }, 0),
      parts
    });
    await started;
    context.mock.timers.tick(1000);
    // Error model §2.1: DeadlineExceeded is sent as its representative workerTimedOut,
    // whose exact terminal is internalError (schema terminal-failure-integrity).
    const deadlineReply = decodeStatefulReply(await reply, 3n, 'userSpotCreate');
    assert.equal(deadlineReply.terminalResult, RequestResult.InternalError);
    assert.equal(deadlineReply.failureCode, ServiceWireFrameworkErrorCode.workerTimedOut);
  } finally {
    runtime.close();
  }
});

test('Instance activation does not reserve when its deadline expires during authority read', async (context) => {
  const { ServiceStatefulRuntime } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const { encodeInstanceSpotActivationHeader } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
  const { ApplicationIngressRecordOwner } = require('../../packages/framework/dist/runtime/application-jobs/application-ingress-record-owner');
  const now = Date.now();
  const deadline = BigInt(now + 1000);
  context.mock.timers.enable({ apis: ['Date', 'setTimeout'], now });
  let ingress;
  const reports = [];
  let reserveCalls = 0;
  let released = 0;
  let closeIngress;
  const ingressClosed = new Promise((resolve) => { closeIngress = resolve; });
  const permit = {
    origin: 'remote',
    markApplicationQueued() {}, detachForHandlerTurn() {},
    releaseBeforeHandler() {},
    releaseAfterInternalProcessing() { released++; }
  };
  const runtime = new ServiceStatefulRuntime({
    topology: { peer: () => ({ descriptor: { lifecycleGeneration: 7n } }) },
    peerLifecycleGeneration: () => 7n,
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved: () => () => {},
    setServiceIngress(handler) { ingress = handler; }
  }, 'target', 3n);
  try {
    runtime.setDispatchErrorReporter({
      captureEnabled: () => true,
      report: (value) => reports.push(value)
    }, 'mesh');
    runtime.registerAsyncInstanceActivationAuthority({
      async read() {
        context.mock.timers.tick(Number(deadline) - Date.now() + 1);
        return { kind: 'missing' };
      },
      async reserve() {
        reserveCalls++;
        throw new Error('Unexpected expired-operation reservation');
      }
    });
    const payload = { packetName: 'TenantRequest', contentType: 'application/octet-stream', payload: Buffer.of(1) };
    const parts = [encodeInstanceSpotActivationHeader({
        targetNodeRid: 'target', targetNodeGeneration: 3n,
        targetSpotId: 'expired-gap-loc', stableType: 'Tenant', targetMeshName: 'mesh', descriptorVersion: 'v1'
    }, 7n, 'source', undefined, 'send', { high: 1n, low: 2n }, deadline,
    undefined, undefined, payload), payload.payload];
    const owner = ApplicationIngressRecordOwner.create(
      { acquire: async () => permit },
      permit,
      { close: closeIngress },
      0
    );
    await ingress({
      ...decodeRouteMeshIngress(parts, false),
      sourceRoutingId: 'source', sourceNodeGeneration: 7n,
      applicationJobOwner: owner,
      parts
    });
    owner.close();
    await ingressClosed;
    assert.equal(reserveCalls, 0);
    assert.equal(released, 1);
    assert.equal(reports.length, 1);
    assert.equal(reports[0].error.kind, ZLinkFrameworkErrorKind.DeadlineExceeded);
  } finally {
    runtime.close();
  }
});
