const assert = require('node:assert/strict');
const test = require('node:test');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  parseServiceWireMessage
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const { sessionBindingControlPorts } = require('./fixtures/session-binding-control');
const serviceStatefulWire = require(
  '../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec'
);
const { withTestSessionOwners } = require('./fixtures/session-owner-descriptors');

const {
  ZLinkManagedStream
} = require('../../packages/framework/dist/runtime/streams/managed-stream');
const {
  ZLinkSessionActorCoordinator
} = require('../../packages/framework/dist/runtime/streams/session-actor-coordinator');
const {
  ZLinkActorSessionBindingRegistry
} = require('../../packages/framework/dist/runtime/streams/actor-session-binding-registry');
const {
  DefaultZLinkSessionContext
} = require('../../packages/framework/dist/runtime/streams/session-context');
const {
  decodeStreamFrame,
  decodeStreamHeader
} = require('../../packages/framework/dist/runtime/streams/protocol');

function sessionBindingFixture(t) {
  const actor = { actorId: 'ordered', generation: 1n, nodeRid: 'actor-node' };
  const fence = {
    targetNodeGeneration: 4n,
    authorityOwnerGeneration: 3n,
    ownerLeaseGeneration: 4n
  };
  const events = [];
  const replies = [];
  let ingress;
  let admitted;
  const runtime = withTestSessionOwners(
    new ServiceStatefulRuntime(
      {
        ...sessionBindingControlPorts(),
        observePeerRoute: () => ({ generation: 4n, ready: true }),
        observePeerRouteChanged: () => () => {},
        observePeerConnectionIntentRemoved: () => () => {},
        setServiceIngress(handler) {
          ingress = handler;
        },
        requestService(_target, parts) {
          const header = parseServiceWireMessage('ServiceRecord', parts[0]);
          const request = serviceStatefulWire.decodeStatefulHeader(header);
          assert.equal(request.kind, 'boundSessionBind');
          return new Promise((resolve) => {
            admitted((generation) => {
              const tail = {
                kind: 'streamBind',
                bindingGeneration: generation,
                authorityOwnerGeneration: fence.authorityOwnerGeneration
              };
              resolve([
                serviceStatefulWire.encodeStatefulReply(
                  request.correlation,
                  RequestResult.Ok,
                  0,
                  tail
                )
              ]);
            });
          });
        },
        replyService(_record, parts) {
          replies.push(serviceStatefulWire.decodeStatefulReply(parts, 7n, 'boundSessionClose'));
        }
      },
      'session-owner',
      1n
    )
  );
  t.after(() => runtime.close());
  async function deliver(_rid, frame) {
    events.push(Buffer.from(frame.payload).toString());
    return true;
  }
  async function closeSession() {
    events.push('close');
  }
  async function start(rid = 'session', confirm = async () => {}) {
    const submitted = new Promise((resolve) => {
      admitted = resolve;
    });
    const socket = {
      async submit(_rid, message) {
        const frame = decodeStreamFrame(message.data());
        const name = decodeStreamHeader(frame.header).name;
        if (name === bound) events.push(name);
      }
    };
    const service = {
      status: () => ({ state: 2 }),
      bindings: (sessionRid) => runtime.sessionBindings(sessionRid),
      captureSubmission: (binding) => runtime.captureSessionSubmission(binding),
      bindActor(sessionRid, target, timeout, replaced, authority, _close, activation) {
        return runtime.bindSession(
          sessionRid,
          target,
          timeout,
          deliver,
          replaced,
          authority,
          closeSession,
          activation
        );
      }
    };
    const completions = {
      async submit(submit) {
        const reply = await submit().promise;
        return { ...reply, parts: [] };
      }
    };
    const stream = new ZLinkManagedStream(socket, rid, undefined, service, completions);
    const context = new DefaultZLinkSessionContext({}, stream, closeSession);
    context.setActorBindingReplacementHandler((target, retired) => {
      events.push(['replaced', target.actorId, retired.retiredBindingGeneration]);
    });
    const routes = new ZLinkActorSessionBindingRegistry();
    const coordinator = new ZLinkSessionActorCoordinator(routes, {}, {
      actorAuthorityFenceResolver: async () => ({
        ownerNodeGeneration: fence.targetNodeGeneration,
        authorityOwnerGeneration: fence.authorityOwnerGeneration,
        ownerLeaseGeneration: fence.ownerLeaseGeneration
      }),
      confirmRemoteActorSessionBinding: confirm
    });
    const result = coordinator.bind(context, {
      ...actor,
      meshName: 'play',
      objectGeneration: actor.generation
    });
    const reply = await Promise.race([submitted, result]);
    return {
      async activate(generation = 1n) {
        reply(generation);
        return await result;
      }
    };
  }
  async function bind(rid = 'session', ready = Promise.resolve(true)) {
    const submitted = new Promise((resolve) => {
      admitted = resolve;
    });
    const controller = new AbortController();
    const pending = runtime.bindSession(
      rid,
      actor,
      1000,
      deliver,
      undefined,
      fence,
      closeSession,
      { ready, signal: controller.signal }
    );
    const reply = await submitted;
    return {
      pending,
      controller,
      reply
    };
  }
  function receive(parts, request = false) {
    return ingress({
      ...decodeRouteMeshIngress(parts, request),
      sourceRoutingId: actor.nodeRid,
      sourceNodeGeneration: 4n,
      ...(request ? { requestSequence: 7n } : {}),
      parts
    });
  }
  function push(value, generation = 1n, channel) {
    const descriptor = { packetName: 'Notice', contentType: 'application/json' };
    const header = serviceStatefulWire.encodeBoundSessionSendHeader(
      { actor, ...fence },
      generation,
      descriptor,
      channel
    );
    return receive([header, Buffer.from(value)]);
  }
  const retired = {
    sessionOwnerNodeRid: 'session-owner',
    sessionOwnerNodeGeneration: 1n,
    sessionOwnerId: 'owner-of-session-owner',
    sessionOwnerLeaseGeneration: 101n,
    sessionRid: 'session',
    retiredBindingGeneration: 1n
  };
  function close() {
    return receive([serviceStatefulWire.encodeBoundSessionCloseHeader(7n, actor, retired)], true);
  }
  function replace() {
    const authority = { actor, ...fence };
    const header = serviceStatefulWire.encodeBoundSessionReplacedHeader(authority, retired);
    return receive([header]);
  }
  return { actor, bind, start, close, events, push, replies, runtime, replace };
}

const bound = '$zlink.actor.bound';

test('session binding submits ordered egress and close under §5', async (t) => {
  const { start, push, close, events, replies } = sessionBindingFixture(t);
  const binding = await start();
  assert.equal(await push('A'), 'application');
  assert.equal(await push('B'), 'application');
  assert.equal(await close(), 'infrastructure');
  assert.deepEqual(events, []);
  assert.deepEqual(replies, []);
  await binding.activate();
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, [bound, 'A', 'B', 'close']);
  assert.deepEqual(
    replies.map((reply) => reply.terminalResult),
    [RequestResult.Ok]
  );
});

test('session binding orders activation and subsequent submissions', async (t) => {
  const { start, push, events } = sessionBindingFixture(t);
  const binding = await start('session', async () => {
    await push('B');
    assert.deepEqual(events, [bound]);
  });
  await push('A');
  await binding.activate();
  await push('C');
  assert.deepEqual(events, [bound, 'A', 'B', 'C']);
});

test('same Session rebind waits for activation and preserves push and close', async (t) => {
  const { actor, bind, push, close, events, replies, runtime } = sessionBindingFixture(t);
  let activate;
  const ready = new Promise((resolve) => {
    activate = resolve;
  });
  const first = await bind('session', ready);
  await push('A');
  await close();
  first.reply(1n);
  const result = await first.pending.promise;
  assert.equal(result.terminalResult, RequestResult.Ok);
  const repeated = runtime.bindSession('session', actor, 1000, async () => {
    assert.fail('rebind replaced the original delivery');
  });
  await push('B');
  assert.equal(repeated.isPending(), true);
  assert.deepEqual(events, []);
  assert.deepEqual(replies, []);
  activate(true);
  assert.deepEqual(await repeated.promise, result);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, ['A', 'close', 'B']);
  assert.equal(replies.length, 1);
  assert.equal(replies[0].terminalResult, RequestResult.Ok);
  assert.equal(runtime.pendingSessionDeliveries.size, 0);
});

test('session binding preserves current delivery and queued submission order', async (t) => {
  const { start, push, events } = sessionBindingFixture(t);
  const first = await start();
  await first.activate();
  const replacement = await start('replacement');
  await push('first', 2n, 0);
  await push('current', 1n);
  await push('second', 2n, 1);
  await push('last', 2n, 0);
  assert.deepEqual(events, [bound, 'current']);
  await replacement.activate(2n);
  await push('end', 2n);
  assert.deepEqual(events, [bound, 'current', bound, 'first', 'second', 'last', 'end']);
});

test('session binding selects one active generation', async (t) => {
  const { bind, start, push, close, replies, events, runtime } = sessionBindingFixture(t);
  const first = await bind();
  await push('A');
  await close();
  const second = await start('second');
  await push('B', 2n);
  await second.activate(2n);
  first.reply(1n);
  assert.notEqual((await first.pending.promise).terminalResult, RequestResult.Ok);
  await push('C', 2n);
  assert.deepEqual(events, [bound, 'B', 'C']);
  assert.equal(replies.length, 1);
  assert.notEqual(replies[0].terminalResult, RequestResult.Ok);
  assert.equal(runtime.pendingSessionDeliveries.size, 0);
});

test('replacement during confirmation rejects the retired Session bind', async (t) => {
  const { start, push, replace, events, runtime } = sessionBindingFixture(t);
  const binding = await start('session', async () => {
    assert.equal(await push('B'), 'application');
    assert.equal(await replace(), 'infrastructure');
    assert.equal(await replace(), 'infrastructure');
  });
  await push('A');
  await assert.rejects(binding.activate(), /session binding changed during activation/);
  assert.deepEqual(events, [bound, ['replaced', 'ordered', 1n]]);
  assert.equal(runtime.pendingSessionDeliveries.size, 0);
  assert.deepEqual(runtime.allSessionBindings(), []);
});

const terminals = [
  'generation',
  'cancel',
  'timeout',
  'unbind',
  'disconnect',
  'shutdown'
];
for (const terminal of terminals) {
  test(`session binding releases submissions on ${terminal}`, async (t) => {
    const { actor, bind, push, close, events, replies, runtime } = sessionBindingFixture(t);
    const binding = await bind();
    assert.equal(await push('other', 9n), 'protocolError');
    await push('A');
    await close();
    assert.equal(replies.length, 0);
    if (terminal === 'cancel') runtime.operations.cancel(binding.pending.id);
    if (terminal === 'timeout') runtime.expireOperations(Infinity, Infinity);
    if (terminal === 'shutdown') runtime.close();
    if (terminal === 'unbind') {
      await runtime.unbindSession('session', actor, 1n, 1000).promise;
    }
    if (terminal === 'disconnect') binding.controller.abort();
    binding.reply(terminal === 'generation' ? 9n : 1n);
    const result = await binding.pending.promise.catch((error) => error);
    assert.notEqual(result.terminalResult, RequestResult.Ok);
    assert.deepEqual(events, []);
    assert.equal(replies.length, 1);
    assert.notEqual(replies[0].terminalResult, RequestResult.Ok);
    assert.equal(runtime.pendingSessionDeliveries.size, 0);
    assert.deepEqual(runtime.allSessionBindings(), []);
  });
}
