const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  createBoundSessionSubmission
} = require('../../packages/framework/dist/runtime/streams/bound-session-response-target');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  decodeStatefulReply,
  encodeStatefulReply,
  encodeBoundSessionReplyHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  encodeMultipartPayload
} = require('../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  RequestResult,
  SubmitResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/internal');
const protocol = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');

function barrier() {
  let open;
  let fail;
  const promise = new Promise((resolve, reject) => {
    open = resolve;
    fail = reject;
  });
  return { promise, open, fail };
}

const source = { sessionRid: 'stream', bindingGeneration: 5n, sequence: 3n };
const operation = { high: 9n, low: 7n };
const response = {
  packetName: 'ZLinkFrameworkMultipart',
  contentType: 'application/x-zlink-multipart',
  payload: encodeMultipartPayload([Buffer.from('response')])
};

const ownerBackends = new WeakMap();

function owner(t, rid, raw) {
  const backend = {
    setServiceIngress() {},
    isPeerRouteReady: () => true,
    peerLifecycleGeneration: () => 9n,
    observePeerRoute: () => ({ generation: 1n, ready: true }),
    observePeerRouteChanged: () => () => {},
    observePeerConnectionIntentRemoved: () => () => {},
    ...raw
  };
  const node = new ServiceStatefulRuntime(backend, rid, 9n);
  ownerBackends.set(node, backend);
  t.after(() => node.close());
  return node;
}

function ownerBackend(node) {
  return ownerBackends.get(node);
}

function install(node, id = 'actor') {
  const actor = node.createActor(id).ref;
  node.registry.installSessionBinding({
    actor,
    sessionRid: source.sessionRid,
    sessionOwnerNodeRid: 'session',
    sessionOwnerNodeGeneration: 9n,
    sessionOwnerId: 'stream-owner',
    sessionOwnerLeaseGeneration: 1n,
    bindingGeneration: source.bindingGeneration,
    membershipEpoch: 1n
  });
  return actor;
}

function sessionRequest(t, submitted, core = barrier()) {
  const node = owner(t, 'session', { requestService: () => core.promise });
  const actor = { actorId: 'actor', generation: 2n, nodeRid: 'owner' };
  const pending = node.requestToActor(
    actor,
    response,
    10000,
    undefined,
    source,
    submitted,
    undefined,
    {
      actor,
      targetNodeGeneration: 9n,
      authorityOwnerGeneration: 1n,
      ownerLeaseGeneration: 1n
    }
  );
  const id = node.operations.context(pending.id);
  const acknowledge = () =>
    core.open([
      encodeStatefulReply(pending.id, RequestResult.Ok, 0, { kind: 'boundSessionReplied' })
    ]);
  const deliver = (values = source, identity = id) => {
    const parts = [
      encodeBoundSessionReplyHeader(identity, values, RequestResult.Ok, 0, response),
      response.payload
    ];
    return node.ingress({
      ...decodeRouteMeshIngress(parts, false),
      sourceRoutingId: 'owner',
      sourceNodeGeneration: 9n,
      parts
    });
  };
  return { node, pending, id, acknowledge, deliver };
}

for (const acknowledgmentFirst of [false, true]) {
  test(`command 56 wins once with Core acknowledgment first=${acknowledgmentFirst}`, async (t) => {
    const stream = barrier();
    const submissionTicket = createBoundSessionSubmission();
    const f = sessionRequest(t, submissionTicket);
    if (acknowledgmentFirst) {
      f.acknowledge();
      await Promise.resolve();
      assert.equal(f.pending.isPending(), true);
    }
    await f.deliver({ ...source, bindingGeneration: 4n });
    await f.deliver({ ...source, sequence: 4n });
    await f.deliver(source, { high: 1n, low: 1n });
    assert.equal(f.pending.isPending(), true);
    const submitted = f.deliver();
    const result = await f.pending.promise;
    assert.deepEqual(result.payload.payload, response.payload);
    if (!acknowledgmentFirst) f.acknowledge();
    await f.deliver();
    assert.equal(f.node.boundRequests.size, 0);
    stream.open();
    submissionTicket.settle();
    await submitted;
    assert.equal(f.node.pendingOperationCount, 0);
  });
}

for (const end of ['deadline', 'cancel', 'shutdown']) {
  test(`missing 56 releases the request on ${end} and drops a late result`, async (t) => {
    const f = sessionRequest(t);
    const rejected = assert.rejects(f.pending.promise);
    f.acknowledge();
    await Promise.resolve();
    assert.equal(f.pending.isPending(), true);
    if (end === 'deadline') f.node.expireOperations(Infinity, Infinity);
    if (end === 'cancel') f.node.operations.cancel(f.pending.id);
    if (end === 'shutdown') f.node.close();
    await rejected;
    assert.equal(f.node.boundRequests.size, 0);
    if (end !== 'shutdown') await f.deliver();
    assert.equal(f.node.pendingOperationCount, 0);
  });
}

test('route loss before 20 fails the Core request once and drops late results', async (t) => {
  const core = barrier();
  const f = sessionRequest(t, undefined, core);
  const unavailable = new Error('source disconnected before 20');
  const rejected = assert.rejects(f.pending.promise, (error) => error === unavailable);
  core.fail(unavailable);
  await rejected;
  await f.deliver();
  assert.equal(f.node.boundRequests.size, 0);
  assert.equal(f.node.pendingOperationCount, 0);
});

test('33 waits for STREAM submission after the original Core acknowledgment', async (t) => {
  const stream = barrier();
  const submissionTicket = createBoundSessionSubmission();
  const f = sessionRequest(t, submissionTicket);
  f.acknowledge();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(f.pending.isPending(), true);
  const result = { terminalResult: RequestResult.Ok, failureCode: 0, payload: response };
  const first = f.node.acceptRelocatedActorTerminal(f.id, f.pending.id, result);
  assert.equal((await f.pending.promise).payload, response);
  const blocked = Symbol('blocked');
  assert.equal(await Promise.race([first, Promise.resolve(blocked)]), blocked);
  stream.open();
  submissionTicket.settle();
  assert.equal(await first, 'terminalReceived');
  await f.deliver();
  assert.equal(f.node.pendingOperationCount, 0);
});

for (const outcome of ['Response', 'Error']) {
  test(`the next turn cannot overtake a blocked ${outcome} submission`, async (t) => {
    const events = [];
    const held = barrier();
    const admitted = barrier();
    const core = barrier();
    const runtime = owner(t, 'owner', {
      sendApplication(_target, parts) {
        const { command } = decodeRouteMeshIngress(parts, false);
        events.push(command);
        if (command === 56) {
          assert.deepEqual(parts[1], frame.payload);
          admitted.open();
          return held.promise;
        }
        return true;
      },
      replyService(_record, parts) {
        core.open(decodeStatefulReply(parts, 42n, 'actorRequest'));
      }
    });
    const actor = install(runtime);
    const closed = barrier();
    ownerBackend(runtime).requestService = (_rid, parts, _timeout, onAdmitted) => {
      const request = decodeRouteMeshIngress(parts, true);
      events.push(request.command);
      onAdmitted?.();
      closed.open();
      return Promise.resolve([
        encodeStatefulReply(request.wire.boundSessionClose.correlation, RequestResult.Ok, 0)
      ]);
    };
    const reply = runtime.actorReplyPort(
      { sourceRoutingId: 'follow' },
      { kind: 'actorRequest', correlation: 42n, operation, target: { actor }, boundSession: source }
    );
    const streamFrame = protocol.encodeStreamFrame(
      {
        kind: protocol.ZLinkStreamMessageKind[outcome],
        codec: protocol.ZLinkStreamCodec.Json,
        flags: protocol.ZLinkStreamHeaderFlags.None,
        requestSeq: 11n,
        name: '',
        metadata: new Map(),
        correlationId: 'ordered'
      },
      Buffer.from(outcome === 'Response' ? '{"answer":42}' : '{"code":1,"message":"denied"}')
    );
    const frame = { ...response, payload: encodeMultipartPayload([streamFrame]) };
    await runtime.sendBoundSession(actor, 5n, response);
    assert.equal(reply(RequestResult.Ok, 0, frame), true);
    const push = runtime.sendBoundSession(actor, 5n, response);
    const close = runtime.closeBoundSession(actor, 5n, 10000);
    await admitted.promise;
    assert.deepEqual(events, [36, 56]);
    held.open(true);
    await Promise.all([push, closed.promise, close.promise]);
    assert.deepEqual(events, [36, 56, 36, 54]);
    const ack = await core.promise;
    assert.deepEqual(ack.tail, { kind: 'boundSessionReplied' });
    assert.equal(ack.payload, undefined);
  });
}

test('wire 56 and the empty Core reply use the canonical bytes', () => {
  const header = encodeBoundSessionReplyHeader(operation, source, RequestResult.Ok, 0, response);
  assert.equal(
    header.toString('hex'),
    'c2034d0a0b090900000000000000100710051803200132380a175a4c696e6b4672616d65776f726b4d' +
      '756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274'
  );
  const ack = encodeStatefulReply(42n, RequestResult.Ok, 0, { kind: 'boundSessionReplied' });
  assert.equal(ack.toString('hex'), 'a2010a082a1001220442020a00');
  assert.throws(() => decodeStatefulReply([ack], 42n, 'spotRequest'));
});

test('disconnect fails queued 36, 54 and 56 before the result CAS completes', async (t) => {
  const store = barrier();
  const connected = barrier();
  const events = [];
  const replies = [];
  const runtime = owner(t, 'owner', {
    sendApplication(_target, parts) {
      events.push(decodeRouteMeshIngress(parts, false).command);
      return true;
    },
    requestService() {
      events.push(54);
      throw new Error('stale close reached the new route');
    },
    replyService(_record, parts) {
      replies.push(decodeStatefulReply(parts, 43n, 'actorRequest'));
    }
  });
  const actor = install(runtime);
  const binding = runtime.registry.binding(actor);
  const retire = runtime.sessionOrder.retain(binding, 'prior', async () => {
    await connected.promise;
    events.push(33);
  });
  const writing = runtime.sessionOrder.publish(binding, () => store.promise);
  const push = runtime.sendBoundSession(actor, 5n, response);
  const close = runtime.closeBoundSession(actor, 5n, 10000);
  const failed = assert.rejects(close.promise, { kind: ZLinkFrameworkErrorKind.Unavailable });
  runtime.actorReplyPort(
    { sourceRoutingId: 'session' },
    { kind: 'actorRequest', correlation: 43n, operation, target: { actor }, boundSession: source }
  )(RequestResult.Ok, 0, response);
  await new Promise((resolve) => setImmediate(resolve));
  runtime.sessionOrder.disconnected('session');
  await failed;
  assert.equal(await push, SubmitResult.NotConnected);
  assert.equal(replies.length, 1);
  assert.notEqual(replies[0].terminalResult, RequestResult.Ok);
  assert.equal(replies[0].tail, undefined);
  const next = runtime.sendBoundSession(actor, 5n, response);
  store.open();
  await writing;
  assert.deepEqual(events, []);
  connected.open();
  assert.equal(await next, SubmitResult.Ok);
  assert.deepEqual(events, [33, 36]);
  assert.equal(replies.length, 1);
  retire();
});

test('a disconnected 56 frees its position and rejects the original request once', async (t) => {
  const answered = barrier();
  const events = [];
  const node = owner(t, 'owner', {
    async sendApplication(_target, parts) {
      const { command } = decodeRouteMeshIngress(parts, false);
      events.push(command);
      return command !== 56;
    },
    replyService(_record, parts) {
      answered.open(decodeStatefulReply(parts, 43n, 'actorRequest'));
    }
  });
  const actor = install(node);
  node.actorReplyPort(
    { sourceRoutingId: 'session' },
    { kind: 'actorRequest', correlation: 43n, operation, target: { actor }, boundSession: source }
  )(RequestResult.Ok, 0, response);
  const after = node.sendBoundSession(actor, 5n, response);
  const rejection = await answered.promise;
  assert.notEqual(rejection.terminalResult, RequestResult.Ok);
  assert.equal(rejection.tail, undefined);
  assert.equal(await after, SubmitResult.Ok);
  assert.deepEqual(events, [56, 36]);
});

test('a pending durable result waits for admission and replays before push', async (t) => {
  const node = owner(t, 'target', {});
  const binding = install(node);
  const other = install(node, 'other');
  const session = node.registry.binding(binding);
  const independent = { ...node.registry.binding(other), sessionRid: 'independent' };
  const events = [];
  const store = barrier();
  const ack = barrier();
  const connected = barrier();
  const row = node.sessionOrder.publish(session, async (release) => {
    await store.promise;
    events.push(33);
    release();
    await ack.promise;
  });
  const push = node.sessionOrder.submit(session, async () => events.push(36));
  await node.sessionOrder.submit(independent, async () => events.push('other'));
  assert.deepEqual(events, ['other']);
  store.open();
  await push;
  const retire = node.sessionOrder.retain(session, 'outstanding', async () => {
    await connected.promise;
    events.push(33);
  });
  node.sessionOrder.disconnected('session');
  const close = node.sessionOrder.submit(session, async () => events.push(54));
  await node.sessionOrder.submit(independent, async () => events.push('independent'));
  assert.deepEqual(events, ['other', 33, 36, 'independent']);
  connected.open();
  await close;
  assert.deepEqual(events, ['other', 33, 36, 'independent', 33, 54]);
  retire();
  ack.open();
  await row;
  assert.equal(node.sessionOrder.lanes.size, 0);
  assert.equal(node.sessionOrder.retained.size, 0);
});

test('an unresolved row error and a lost 43 both release the resumed turn', async (t) => {
  const node = owner(t, 'target', {});
  const binding = node.registry.binding(install(node));
  const abort = barrier();
  const events = [];
  const unavailable = new Error('writer lease expired');
  const row = node.sessionOrder.publish(binding, async () => {
    await abort.promise;
    throw unavailable;
  });
  const confirmation = node.sessionOrder.submit(binding, async () => {
    events.push(42);
    throw new Error('43 unavailable');
  });
  const resumed = node.sessionOrder.submit(binding, async () => events.push(36));
  const checked = Promise.all([
    assert.rejects(row, (error) => error === unavailable),
    assert.rejects(confirmation, /43 unavailable/),
    resumed
  ]);
  assert.deepEqual(events, []);
  abort.open();
  await checked;
  assert.deepEqual(events, [42, 36]);
  assert.equal(node.sessionOrder.lanes.size, 0);
});

test('rejection before dispatch ends with command 20 and removes the 56 waiter', async (t) => {
  const f = sessionRequest(t);
  f.node.completeRemoteReply(f.pending, 'owner', 'actorRequest', undefined, [
    encodeStatefulReply(
      f.pending.id,
      RequestResult.InternalError,
      ServiceWireFrameworkErrorCode.requestFailed
    )
  ]);
  assert.equal((await f.pending.promise).terminalResult, RequestResult.InternalError);
  assert.equal(f.node.boundRequests.size, 0);
  await f.deliver();
  assert.equal(f.node.pendingOperationCount, 0);
});

test('reconnect replays 33(A) before a stored successor', (t) => checkReplay(t, false));
test('an old retry cannot admit a successor after route loss', (t) => checkReplay(t, true));
test('a second disconnect restarts both outstanding replies in order', (t) =>
  checkReplay(t, false, true));

test('a retry reading the second row cannot bypass the first replay', (t) =>
  checkReplay(t, true, true));

for (const firstPending of [1n, 2n]) {
  test(`route loss during the first submission of reply ${firstPending} preserves its place`, (t) =>
    checkReplay(t, false, false, firstPending));
}

async function checkReplay(t, retryInFlight, disconnectAgain = false, firstPending = undefined) {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const retryStarted = barrier();
  const readingSecond = barrier();
  const finishRetry = barrier();
  const { ZLinkHostServiceRelocationRuntime } = require('../../packages/framework/dist/internal');
  const {
    decodeMaintenanceReplyRelay
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
  const node = owner(t, 'target', {});
  const binding = node.registry.binding(install(node));
  const origin = {
    ownerId: 'stream-owner',
    leaseGeneration: 1n,
    nodeRid: 'session',
    nodeGeneration: 9n
  };
  const coordinator = {
    ownerId: 'target-owner',
    leaseGeneration: 2n,
    nodeRid: 'target',
    nodeGeneration: 9n,
    expectedAuthorityStoreVersion: 'committed'
  };
  const sent = [];
  let holdFirst = firstPending;
  const firstStarted = barrier();
  const finishFirst = barrier();
  const beforeReplay = disconnectAgain ? [1n, 2n] : retryInFlight ? [1n, 1n] : [1n];
  const successor = firstPending === 2n || disconnectAgain ? 3n : 2n;
  const reconnect = barrier();
  const replaying = barrier();
  const storing = barrier();
  const stored = barrier();
  const relay = new ZLinkHostServiceRelocationRuntime({
    registration: { messageSerializers: undefined },
    spotManager: () => undefined,
    meshNode: () => ({
      status: () => ({ routingId: 'target', lifecycleGeneration: 9n }),
      sessionOrder: node.sessionOrder,
      sendInfrastructureControl() {
        throw new Error('33 requires multipart');
      },
      async sendInfrastructureControlFrames(_rid, parts) {
        const row = decodeMaintenanceReplyRelay(parts);
        if (row.sequence === holdFirst) {
          holdFirst = undefined;
          firstStarted.open();
          await finishFirst.promise;
          return SubmitResult.Ok;
        }
        if (row.sequence === 1n && sent.length === 1 && retryInFlight && !disconnectAgain) {
          retryStarted.open();
          await finishRetry.promise;
        } else if (row.sequence === 1n && sent.length === beforeReplay.length) {
          replaying.open();
          await reconnect.promise;
        }
        sent.push(row);
        return SubmitResult.Ok;
      }
    }),
    locationStore: () => ({
      readOwnerLease: async () => ({
        kind: 'found',
        token: origin,
        storeNow: new Date(0),
        leaseExpiresAt: new Date(10000)
      })
    })
  });
  t.after(() => relay.dispose());
  const publish = (sequence) =>
    node.sessionOrder.publish(binding, async (admitted) => {
      if (sequence === successor) {
        storing.open();
        await stored.promise;
      }
      return relay.sendReplyRelay(
        'mesh',
        'session',
        {
          relocation: operation,
          targetAttemptGeneration: 1n,
          coordinator,
          operation: { high: 9n, low: sequence },
          replyRouteId: sequence,
          participantId: 1n,
          sequence,
          terminalResult: RequestResult.Ok,
          failureCode: 0
        },
        origin,
        undefined,
        async () => {
          if (retryInFlight && disconnectAgain && sent.length === 2) {
            if (sequence === 2n) readingSecond.open();
            await finishRetry.promise;
          }
          return true;
        },
        admitted,
        binding
      );
    });
  const a = publish(1n);
  const b = publish(2n);
  const c = successor === 3n ? publish(3n) : undefined;
  if (firstPending !== undefined) {
    await firstStarted.promise;
    node.sessionOrder.disconnected('session');
    if (firstPending === 2n) await replaying.promise;
    reconnect.open();
    finishFirst.open();
    stored.open();
    await node.sessionOrder.submit(binding, async () => sent.length);
    const expected = firstPending === 1n ? [1n, 2n] : [1n, 1n, 2n, 3n];
    assert.deepEqual(
      sent.map((row) => row.sequence),
      expected
    );
  } else {
    await checkStoredSuccessor();
  }
  for (const row of sent.slice(-Number(successor))) {
    relay.acceptReplyRelayAck(
      { ...row, requestSource: origin, status: 'terminalReceived' },
      { sourceNodeRid: 'session', sourceNodeGeneration: 9n }
    );
  }
  await Promise.all([a, b, c]);
  assert.equal(node.sessionOrder.retained.size, 0);

  async function checkStoredSuccessor() {
    await storing.promise;
    assert.deepEqual(
      sent.map((row) => row.sequence),
      disconnectAgain ? [1n, 2n] : [1n]
    );
    if (retryInFlight) {
      t.mock.timers.tick(250);
      await (disconnectAgain ? readingSecond : retryStarted).promise;
    }
    node.sessionOrder.disconnected('session');
    await new Promise((resolve) => setImmediate(resolve));
    finishRetry.open();
    stored.open();
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(
      sent.map((row) => row.sequence),
      beforeReplay
    );
    await replaying.promise;
    if (disconnectAgain) node.sessionOrder.disconnected('session');
    reconnect.open();
    const pushed = await node.sessionOrder.submit(binding, async () => sent.length);
    const expected = disconnectAgain ? [1n, 2n, 1n, 1n, 2n, 3n] : [...beforeReplay, 1n, 2n];
    assert.equal(pushed, expected.length);
    assert.deepEqual(
      sent.map((row) => row.sequence),
      expected
    );
  }
}

test('a reconnect replays unacknowledged 33 before an admitted successor turn', async (t) => {
  const runtime = owner(t, 'target', {});
  const actor = install(runtime);
  const binding = runtime.registry.binding(actor);
  const events = [];
  const first = barrier();
  const connected = barrier();
  const finished = barrier();
  const outstanding = runtime.sessionOrder.publish(binding, async (admitted) => {
    const release = runtime.sessionOrder.retain(binding, 'request', async () => {
      await connected.promise;
      events.push(33);
    });
    events.push(33);
    admitted();
    first.open();
    await finished.promise;
    release();
  });
  await first.promise;
  runtime.sessionOrder.disconnected('session');
  const next = runtime.sessionOrder.submit(binding, async () => events.push(36));
  assert.deepEqual(events, [33]);
  connected.open();
  await next;
  assert.deepEqual(events, [33, 33, 36]);
  finished.open();
  await outstanding;
  runtime.sessionOrder.disconnected('session');
  await runtime.sessionOrder.submit(binding, async () => events.push(56));
  assert.deepEqual(events, [33, 33, 36, 56]);
});

for (const accepted of [true, false]) {
  test(`push, close and seal wait for a matching bind (accepted=${accepted})`, async (t) => {
    const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');
    const {
      decodeStatefulHeader,
      encodeBoundSessionSendHeader,
      encodeBoundSessionCloseHeader
    } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
    const started = barrier();
    const reply = barrier();
    const log = [];
    const runtime = withTestSessionOwners(
      owner(t, 'session', {
        requestService(_target, parts) {
          const request = decodeStatefulHeader(decodeRouteMeshIngress(parts, true).wire);
          started.open(request.correlation);
          return reply.promise;
        },
        replyService(_record, parts) {
          log.push(decodeStatefulReply(parts, 7n, 'boundSessionClose').terminalResult);
        }
      })
    );
    const actor = { nodeRid: 'owner', actorId: 'waiting', generation: 1n };
    const fence = {
      targetNodeGeneration: 9n,
      authorityOwnerGeneration: 1n,
      ownerLeaseGeneration: 1n
    };
    const binding = {
      actor,
      bindingGeneration: 1n,
      sessionRid: 'session-rid',
      sessionOwnerNodeRid: 'session'
    };
    const pending = runtime.bindSession(
      binding.sessionRid,
      actor,
      10000,
      async () => {
        log.push('push');
        return true;
      },
      undefined,
      fence,
      async () => log.push('close')
    );
    const correlation = await started.promise;
    const receive = (parts, request) =>
      runtime.ingress({
        ...decodeRouteMeshIngress(parts, request),
        sourceRoutingId: 'owner',
        sourceNodeGeneration: 9n,
        ...(request ? { requestSequence: 7n } : {}),
        parts
      });
    await receive(
      [encodeBoundSessionSendHeader({ actor, ...fence }, 1n, response), response.payload],
      false
    );
    const seal = { actor: { actor }, session: binding };
    assert.equal(
      runtime.deferBindingSeal({ ...seal, session: { ...binding, bindingGeneration: 8n } }, () =>
        log.push('retired')
      ),
      false
    );
    assert.equal(
      runtime.deferBindingSeal(seal, () => log.push(42)),
      true
    );
    await receive(
      [
        encodeBoundSessionCloseHeader(7n, actor, {
          sessionOwnerNodeRid: 'session',
          sessionOwnerNodeGeneration: 9n,
          sessionOwnerId: 'owner-of-session',
          sessionOwnerLeaseGeneration: 109n,
          sessionRid: binding.sessionRid,
          retiredBindingGeneration: 1n
        })
      ],
      true
    );
    const other = { ...actor, actorId: 'other' };
    assert.equal(
      runtime.deferBindingSeal({ ...seal, actor: { actor: other } }, () => {}),
      false
    );
    assert.deepEqual(log, []);
    reply.open([
      accepted
        ? encodeStatefulReply(correlation, RequestResult.Ok, 0, {
            kind: 'streamBind',
            bindingGeneration: 1n,
            authorityOwnerGeneration: 1n
          })
        : encodeStatefulReply(
            correlation,
            RequestResult.Rejected,
            ServiceWireFrameworkErrorCode.requestRejected,
            { kind: 'streamBindRejected', rejectionMessage: 'rejected' }
          )
    ]);
    await pending.promise;
    await new Promise((resolve) => setImmediate(resolve));
    if (accepted) {
      assert.deepEqual(log, ['push', 42, 'close', RequestResult.Ok]);
    } else {
      assert.equal(log[0], 42);
      assert.equal(log.length, 2);
      assert.notEqual(log[1], RequestResult.Ok);
    }
  });
}

test('a missing STREAM result sends failed 56 followed by 20', async (t) => {
  const done = barrier();
  const events = [];
  const runtime = owner(t, 'owner', {
    async sendApplication(_target, parts) {
      const record = decodeRouteMeshIngress(parts, false);
      const reply = record.wire.boundSessionReply;
      events.push(record.command);
      assert.equal(parts.length, 1);
      assert.equal(reply.payloadDescriptor, undefined);
      assert.equal(reply.failureCode, ServiceWireFrameworkErrorCode.requestFailed);
      return true;
    },
    replyService(_request, parts) {
      const ack = decodeStatefulReply(parts, 71n, 'actorRequest');
      events.push(20);
      done.open(ack);
    }
  });
  const actor = install(runtime);
  runtime.actorReplyPort(
    { sourceRoutingId: 'session' },
    { kind: 'actorRequest', operation, target: { actor }, boundSession: source, correlation: 71n }
  )(RequestResult.InternalError, ServiceWireFrameworkErrorCode.requestFailed);
  assert.deepEqual((await done.promise).tail, { kind: 'boundSessionReplied' });
  assert.deepEqual(events, [56, 20]);
});

test('the new owner restores both binding generation and sequence', () => {
  const {
    encodeServiceWireFrozenActorApplicationRecord
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
  const frozen = encodeServiceWireFrozenActorApplicationRecord({
    source: {
      ownerId: 'stream-owner',
      leaseGeneration: 8n,
      nodeRid: 'session',
      nodeGeneration: 7n
    },
    target: {
      actorId: 'actor',
      objectGeneration: 1n,
      nodeRid: 'target',
      nodeGeneration: 9n,
      authorityOwnerGeneration: 3n,
      ownerLeaseGeneration: 8n
    },
    operationId: operation,
    replyRouteId: 42n,
    boundSession: source,
    payload: {
      packetName: response.packetName,
      contentType: response.contentType,
      bytes: response.payload
    }
  });
  assert.deepEqual(frozen.boundSession, source);
  assert.equal(frozen.source.nodeRid, 'session');
  assert.equal(frozen.replyRouteId, 42n);
  assert.deepEqual(frozen.operationId, operation);
});

test('route loss before the Core response releases the request identity', async (t) => {
  const f = sessionRequest(t);
  const unavailable = new Error('Core route ended');
  const terminal = assert.rejects(f.pending.promise, (error) => error === unavailable);
  f.pending.replyFailure(unavailable);
  await terminal;
  await f.deliver();
  f.acknowledge();
  assert.equal(f.node.boundRequests.size, 0);
  assert.equal(f.node.pendingOperationCount, 0);
});

test('a same-owner bound request keeps its direct Core result and reserves no remote slot', (t) => {
  const node = owner(t, 'session', {});
  const actor = install(node);
  const replies = [];
  ownerBackend(node).replyService = (_ingress, parts) => replies.push(parts);
  const reply = node.actorReplyPort(
    { sourceRoutingId: 'session' },
    { kind: 'actorRequest', correlation: 99n, operation, target: { actor }, boundSession: source }
  );
  reply(RequestResult.Ok, 0, response);
  assert.equal(replies.length, 1);
  const decoded = decodeStatefulReply(replies[0], 99n, 'actorRequest');
  assert.equal(decoded.tail, undefined);
  assert.deepEqual(decoded.payload.payload, response.payload);
  assert.equal(node.sessionOrder.lanes.size, 0);
  assert.equal(node.boundRequests.size, 0);
});

test('channel pushes bypass reliable ingress and trace each rejection once', async (t) => {
  const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');
  const {
    decodeStatefulHeader,
    encodeBoundSessionSendHeader
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
  const runtime = withTestSessionOwners(
    owner(t, 'session', {
      async requestService(_target, parts) {
        const { correlation } = decodeStatefulHeader(decodeRouteMeshIngress(parts, true).wire);
        return [
          encodeStatefulReply(correlation, RequestResult.Ok, 0, {
            kind: 'streamBind',
            bindingGeneration: 1n,
            authorityOwnerGeneration: 1n
          })
        ];
      }
    })
  );
  const actor = { nodeRid: 'owner', actorId: 'channel-order', generation: 1n };
  const fence = {
    targetNodeGeneration: 9n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n
  };
  const held = barrier();
  const entered = barrier();
  const events = [];
  const rejected = [];
  runtime.setDispatchErrorReporter(
    {
      flow: { accepts: () => true, trace: (event) => rejected.push(event.actorId) }
    },
    'mesh'
  );
  await runtime.bindSession(
    'session-rid',
    actor,
    10000,
    async (_rid, packet, channel) => {
      events.push([channel, packet.payload[0]]);
      if (channel === undefined) {
        entered.open();
        await held.promise;
      }
      return packet.payload[0] !== 4;
    },
    undefined,
    fence
  ).promise;
  const push = (value, channel, generation = 1n) => {
    const parts = [
      encodeBoundSessionSendHeader({ actor, ...fence }, generation, response, channel),
      Buffer.from([value])
    ];
    return runtime.ingress({
      ...decodeRouteMeshIngress(parts, false),
      sourceRoutingId: 'owner',
      sourceNodeGeneration: 9n,
      parts
    });
  };
  const first = push(1);
  await entered.promise;
  const pushes = [push(2, 0), push(3, 0)];
  try {
    await new Promise(setImmediate);
    assert.deepEqual(events, [
      [undefined, 1],
      [0, 2],
      [0, 3]
    ]);
    await push(4, 0);
    assert.deepEqual(rejected, [actor.actorId]);
    await push(5, 0, 2n);
    assert.deepEqual(rejected, [actor.actorId, actor.actorId]);
    assert.equal(events.length, 4);
  } finally {
    held.open();
    await Promise.all([first, ...pushes]);
  }
});
