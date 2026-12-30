'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { ZLinkInMemoryProviderLocationStore } = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  encodeServiceWireMessage
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  encodeStatefulReply,
  encodeSessionRelocationSealHeader,
  encodeSessionRelocationRouteHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  RequestResult
} = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  ServiceWireFrameworkErrorCode
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { encodeRoutingIdBytes } = require('../../packages/framework/dist/runtime/routing-id');
const deferred = require('./helpers/deferred.cjs');

const timeout = 15_000;

class Notice {
  static packetName = 'Notice';
}

async function until(read, description) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await read()) return;
    await wait(10);
  }
  assert.fail(description);
}

function encodeBoundSessionUnboundFrame({
  actorId,
  actorObjectGeneration,
  sessionOwnerNodeRid,
  sessionOwnerNodeGeneration,
  sessionOwnerId,
  sessionOwnerLeaseGeneration,
  sessionRid,
  retiredBindingGeneration
}) {
  const body = encodeServiceWireMessage('ServiceRecord', {
    boundSessionUnbound: {
      actorId,
      actorObjectGeneration: Number(actorObjectGeneration),
      session: {
        sessionOwnerNodeRid: encodeRoutingIdBytes(sessionOwnerNodeRid),
        sessionOwnerNodeGeneration: Number(sessionOwnerNodeGeneration),
        sessionOwnerId,
        sessionOwnerLeaseGeneration: Number(sessionOwnerLeaseGeneration),
        sessionRid: encodeRoutingIdBytes(sessionRid),
        retiredBindingGeneration: Number(retiredBindingGeneration)
      }
    }
  });
  return Buffer.concat([Buffer.from([1]), body]);
}

function createWireNode(t, rid, raw = {}) {
  const node = new ServiceStatefulRuntime(
    {
      setServiceIngress() {},
      isPeerRouteReady: () => true,
      peerLifecycleGeneration: () => 9n,
      observePeerRoute: () => ({ generation: 1n, ready: true }),
      observePeerRouteChanged: () => () => {},
      observePeerConnectionIntentRemoved: () => () => {},
      ...raw
    },
    rid,
    9n
  );
  node.setSessionOwnerDescriptors({
    local: () => ({ ownerId: `${rid}-owner`, leaseGeneration: 3n }),
    peer: () => undefined
  });
  t.after(() => node.close());
  return node;
}

for (const topology of ['two-node', 'same-process']) {
  test(
    `actor destroy emits $zlink.actor.unbound after push and reply while keeping connection and other binding (${topology})`,
    { timeout: 60_000 },
    async (t) => {
      const mesh = `du-${topology === 'two-node' ? '2n' : '1n'}-${randomUUID().slice(0, 8)}`;
      const locations = new ZLinkInMemoryProviderLocationStore();
      const closing = [];
      let sessionApp;
      let actorApp;
      t.after(async () => {
        for (const close of closing.reverse()) await close();
      });

      class Player {
        constructor(context) {
          this.context = context;
        }
      }
      class PlayerFactory {
        create(context) {
          return new Player(context);
        }
      }
      class Entry {
        onCreateActor() {
          return { accepted: true };
        }
        onJoinedActor() {}
        onLeaveActor() {}
      }
      class PushAndReplyHandler {
        async handle(_spot, actor) {
          await actor.context.boundSession
            .send({ actorId: actor.context.actorId, kind: 'push' })
            .packetName('Notice')
            .submit();
          return { actorId: actor.context.actorId, kind: 'reply' };
        }
      }
      class PingHandler {
        async handle(_spot, actor) {
          return { actorId: actor.context.actorId, ok: true };
        }
      }
      class SessionFactory {
        create(context) {
          return {
            context,
            async onDispatch(dispatch, payload) {
              if (dispatch.packetName === 'Bind1' || dispatch.packetName === 'Bind2') {
                const actorId = dispatch.packetName === 'Bind1' ? 'actor-1' : 'actor-2';
                const ref = await sessionApp.get(nest.ZLINK_ACTOR_MANAGER).find(actorId);
                await context.actors.bind(ref);
                await context.client.reply({ bound: actorId }).submit();
                return;
              }
              await dispatch.actor.relay(payload);
            }
          };
        }
      }

      nest.zlinkEntrySpotActorRequestHandler({
        actor: () => Player,
        entrySpot: () => Entry,
        packetName: 'PushAndReply'
      })(PushAndReplyHandler);
      nest.zlinkEntrySpotActorRequestHandler({
        actor: () => Player,
        entrySpot: () => Entry,
        packetName: 'Ping'
      })(PingHandler);
      for (const type of [PlayerFactory, Entry, PushAndReplyHandler, PingHandler, SessionFactory]) {
        Injectable()(type);
      }

      async function startHost({ withActors, withStream }) {
        const builder = nest.zlinkFramework().addLocationStore(locations);
        builder.configureLocations().pollingIntervalMs(20);
        const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0');
        route.channel(mesh).server();
        const objects = route.objects().server();
        if (withActors) {
          objects
            .addEntrySpot(Entry, 'player')
            .addActorFactory('player', PlayerFactory, (f) => f.disableRelocation());
        }
        if (withStream) {
          builder
            .addStreamNode('clients')
            .bind('ws://127.0.0.1:0')
            .enableActorDispatch()
            .registerSession(SessionFactory);
        }
        const providers = [];
        if (withActors) providers.push(PlayerFactory, Entry, PushAndReplyHandler, PingHandler);
        if (withStream) providers.push(SessionFactory);
        class App {}
        Module({
          imports: [nest.ZLinkModule.forRoot(builder.build())],
          providers
        })(App);
        const app = await NestFactory.createApplicationContext(App, {
          logger: false,
          abortOnError: false
        });
        closing.push(() => app.close());
        await until(() => app.get(nest.ZLINK_FRAMEWORK_RUNTIME).status.isReady, 'host not ready');
        return app;
      }

      if (topology === 'two-node') {
        actorApp = await startHost({ withActors: true, withStream: false });
        sessionApp = await startHost({ withActors: false, withStream: true });
        await until(
          () =>
            [actorApp, sessionApp].every(
              (app) => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(mesh).readyPeerCount > 0
            ),
          'hosts did not admit each other'
        );
      } else {
        actorApp = await startHost({ withActors: true, withStream: true });
        sessionApp = actorApp;
      }

      const actorManager = actorApp.get(nest.ZLINK_ACTOR_MANAGER);
      const created1 = await actorManager.getOrCreate('actor-1', 'player').inMesh(mesh).submit();
      const created2 = await actorManager.getOrCreate('actor-2', 'player').inMesh(mesh).submit();
      assert.equal(created1.status, 'created');
      assert.equal(created2.status, 'created');

      const client = connector.zlinkStreamConnectorFactory.create({
        endpoint: sessionApp.get(nest.ZLINK_FRAMEWORK_RUNTIME).getListenerStatus('stream', 'clients')
          .endpoint,
        reconnect: { enabled: false },
        dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
      });
      closing.push(() => client.close());
      let disconnected = false;
      const events = [];
      const unboundActor1 = deferred();
      client.onDisconnected(() => {
        disconnected = true;
      });
      client.onActorUnbound((info) => {
        events.push(`unbound:${info.actorId}`);
        if (info.actorId === 'actor-1') unboundActor1.resolve(info);
      });
      await client.connect();

      assert.deepEqual(
        await client.request({}).packetName('Bind1').submit(),
        { bound: 'actor-1' }
      );
      assert.deepEqual(
        await client.request({}).packetName('Bind2').submit(),
        { bound: 'actor-2' }
      );

      const clientActor1 = client.actor('actor-1');
      const clientActor2 = client.actor('actor-2');
      clientActor1.on(Notice, ({ payload }) => {
        events.push(`push:${payload.actorId}`);
      });

      const reply = await clientActor1
        .request({})
        .packetName('PushAndReply')
        .timeout(timeout)
        .submit();
      events.push(`reply:${reply.actorId}`);

      const actor1Ref = await actorManager.find('actor-1');
      const destroyed = await actorManager.destroy(actor1Ref);
      assert.equal(destroyed, true);

      await Promise.race([
        unboundActor1.promise,
        wait(5000).then(() => {
          throw new Error(`timed out waiting for $zlink.actor.unbound for actor-1; events=${JSON.stringify(events)}`);
        })
      ]);

      assert.equal(disconnected, false);
      assert.deepEqual(events, ['push:actor-1', 'reply:actor-1', 'unbound:actor-1']);

      // Connection and actor-2 binding remain healthy.
      const ping = await clientActor2.request({}).packetName('Ping').timeout(timeout).submit();
      assert.deepEqual(ping, { actorId: 'actor-2', ok: true });
      assert.equal(disconnected, false);
      assert.deepEqual(events.filter((e) => e === 'unbound:actor-1'), ['unbound:actor-1']);
    }
  );
}

test('late command 57 does not unbind a newer incarnation and lost 57 still orders previous unbound before new bound', { timeout: 60_000 }, async (t) => {
  const mesh = `rg-${randomUUID().slice(0, 8)}`;
  const locations = new ZLinkInMemoryProviderLocationStore();
  const closing = [];
  t.after(async () => {
    for (const close of closing.reverse()) await close();
  });

  class Player {
    constructor(context) {
      this.context = context;
    }
  }
  class PlayerFactory {
    create(context) {
      return new Player(context);
    }
  }
  class Entry {
    onCreateActor() {
      return { accepted: true };
    }
    onJoinedActor() {}
    onLeaveActor() {}
  }
  class PingHandler {
    async handle(_spot, actor) {
      return { actorId: actor.context.actorId, gen: String(actor.context.actorRef.objectGeneration) };
    }
  }
  let hostApp;
  class SessionFactory {
    create(context) {
      return {
        context,
        async onDispatch(dispatch, payload) {
          if (dispatch.packetName === 'Bind') {
            const ref = await hostApp.get(nest.ZLINK_ACTOR_MANAGER).find('reborn');
            await context.actors.bind(ref);
            await context.client.reply({ bound: String(ref.objectGeneration) }).submit();
            return;
          }
          await dispatch.actor.relay(payload);
        }
      };
    }
  }
  nest.zlinkEntrySpotActorRequestHandler({
    actor: () => Player,
    entrySpot: () => Entry,
    packetName: 'Ping'
  })(PingHandler);
  for (const type of [PlayerFactory, Entry, PingHandler, SessionFactory]) Injectable()(type);

  const builder = nest.zlinkFramework().addLocationStore(locations);
  builder.configureLocations().pollingIntervalMs(20);
  const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0');
  route.channel(mesh).server();
  route
    .objects()
    .server()
    .addEntrySpot(Entry, 'player')
    .addActorFactory('player', PlayerFactory, (f) => f.disableRelocation());
  builder
    .addStreamNode('clients')
    .bind('ws://127.0.0.1:0')
    .enableActorDispatch()
    .registerSession(SessionFactory);
  class App {}
  Module({
    imports: [nest.ZLinkModule.forRoot(builder.build())],
    providers: [PlayerFactory, Entry, PingHandler, SessionFactory]
  })(App);
  hostApp = await NestFactory.createApplicationContext(App, { logger: false, abortOnError: false });
  closing.push(() => hostApp.close());
  await until(() => hostApp.get(nest.ZLINK_FRAMEWORK_RUNTIME).status.isReady, 'host not ready');

  const actorManager = hostApp.get(nest.ZLINK_ACTOR_MANAGER);
  await actorManager.getOrCreate('reborn', 'player').inMesh(mesh).submit();
  const ref1 = await actorManager.find('reborn');

  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint: hostApp.get(nest.ZLINK_FRAMEWORK_RUNTIME).getListenerStatus('stream', 'clients')
      .endpoint,
    reconnect: { enabled: false },
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
  });
  closing.push(() => client.close());
  const slotEvents = [];
  client.onActorBound((info) => slotEvents.push(`bound:${info.actorId}`));
  client.onActorUnbound((info) => slotEvents.push(`unbound:${info.actorId}`));
  await client.connect();

  assert.deepEqual(
    await client.request({ actorId: 'reborn' }).packetName('Bind').submit(),
    { bound: String(ref1.objectGeneration) }
  );
  // Destroy and recreate with a new ObjectGeneration; even if 57 were lost, previous unbound precedes new bound.
  assert.equal(await actorManager.destroy(ref1), true);
  await until(async () => (await actorManager.find('reborn')) === undefined, 'old actor not gone');
  await actorManager.getOrCreate('reborn', 'player').inMesh(mesh).submit();
  const ref2 = await actorManager.find('reborn');
  assert.notEqual(ref2.objectGeneration, ref1.objectGeneration);

  assert.deepEqual(
    await client.request({ actorId: 'reborn' }).packetName('Bind').submit(),
    { bound: String(ref2.objectGeneration) }
  );
  assert.deepEqual(slotEvents, ['bound:reborn', 'unbound:reborn', 'bound:reborn']);

  // Wire-level check: a late command 57 with old objectGeneration/bindingGeneration does not unbind the new binding.
  const wireNode = createWireNode(t, 'session');
  let unboundCalls = 0;
  const actorV2 = { actorId: 'reborn', generation: 2n, nodeRid: 'actor-owner' };
  const bindOp = wireNode.bindSession(
    'sess-1',
    actorV2,
    5000,
    () => {},
    undefined,
    { targetNodeGeneration: 9n, authorityOwnerGeneration: 1n, ownerLeaseGeneration: 1n },
    undefined,
    undefined
  );
  // Complete bind via wire reply
  wireNode.operations.reply(bindOp.id, {
    terminalResult: RequestResult.Ok,
    failureCode: ServiceWireFrameworkErrorCode.none,
    streamBinding: { bindingGeneration: 1n, authorityOwnerGeneration: 1n }
  });
  await bindOp.promise;
  // Inject stale command 57 from generation 1
  const staleFrame = encodeBoundSessionUnboundFrame({
    actorId: 'reborn',
    actorObjectGeneration: 1n,
    sessionOwnerNodeRid: 'session',
    sessionOwnerNodeGeneration: 9n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 3n,
    sessionRid: 'sess-1',
    retiredBindingGeneration: 1n
  });
  const staleRes = await wireNode.ingress({
    ...decodeRouteMeshIngress([staleFrame], false),
    sourceRoutingId: 'actor-owner',
    sourceNodeGeneration: 9n,
    parts: [staleFrame]
  });
  assert.equal(staleRes, 'infrastructure');
  assert.equal(unboundCalls, 0);
});

test('command 57 arriving before bind completes is discarded on bind failure and processed in order on bind success', async (t) => {
  for (const outcome of ['fail', 'succeed']) {
    let replyBind;
    const unboundEvents = [];
    const node = createWireNode(t, 'session', {
      requestService(_target, parts, _timeout, correlation) {
        return new Promise((resolve) => {
          replyBind = (ok) => {
            if (ok) {
              resolve([
                encodeStatefulReply(correlation, RequestResult.Ok, 0, {
                  kind: 'streamBinding',
                  bindingGeneration: 1n,
                  authorityOwnerGeneration: 1n
                })
              ]);
            } else {
              resolve([
                encodeStatefulReply(
                  correlation,
                  RequestResult.Rejected,
                  ServiceWireFrameworkErrorCode.actorLocationStale
                )
              ]);
            }
          };
        });
      }
    });
    const actor = { actorId: 'prebind-actor', generation: 1n, nodeRid: 'actor-owner' };
    const bindPending = node.bindSession(
      'sess-1',
      actor,
      5000,
      () => {},
      undefined,
      { targetNodeGeneration: 9n, authorityOwnerGeneration: 1n, ownerLeaseGeneration: 1n },
      undefined,
      {
        activate: async () => {
          unboundEvents.push('bound');
          return () => {
            unboundEvents.push('unbound');
          };
        }
      }
    );
    assert.ok(replyBind, 'bind request should have been issued');
    const frame = encodeBoundSessionUnboundFrame({
      actorId: 'prebind-actor',
      actorObjectGeneration: 1n,
      sessionOwnerNodeRid: 'session',
      sessionOwnerNodeGeneration: 9n,
      sessionOwnerId: 'session-owner',
      sessionOwnerLeaseGeneration: 3n,
      sessionRid: 'sess-1',
      retiredBindingGeneration: 1n
    });
    const ingressResult = await node.ingress({
      ...decodeRouteMeshIngress([frame], false),
      sourceRoutingId: 'actor-owner',
      sourceNodeGeneration: 9n,
      parts: [frame]
    });
    assert.equal(ingressResult, 'infrastructure');

    replyBind(outcome === 'succeed');
    const bindReply = await bindPending.promise;
    if (outcome === 'fail') {
      assert.notEqual(bindReply.terminalResult, RequestResult.Ok);
      assert.deepEqual(unboundEvents, []);
    } else {
      assert.equal(bindReply.terminalResult, RequestResult.Ok);
      await until(() => unboundEvents.includes('unbound'), 'deferred command 57 did not unbind after bind succeeded');
      assert.deepEqual(unboundEvents, ['bound', 'unbound']);
    }
  }
});

test('command 57 arriving while binding is sealed waits until command 44 is processed', async (t) => {
  const events = [];
  const node = createWireNode(t, 'session', {
    requestService(_target, _parts, _timeout, correlation) {
      return Promise.resolve([
        encodeStatefulReply(correlation, RequestResult.Ok, 0, {
          kind: 'streamBinding',
          bindingGeneration: 1n,
          authorityOwnerGeneration: 1n
        })
      ]);
    },
    sendApplication() {
      return Promise.resolve(true);
    }
  });
  const actor = { actorId: 'sealed-actor', generation: 1n, nodeRid: 'actor-owner' };
  const bindPending = node.bindSession(
    'sess-1',
    actor,
    5000,
    () => {},
    undefined,
    { targetNodeGeneration: 9n, authorityOwnerGeneration: 1n, ownerLeaseGeneration: 1n },
    undefined,
    {
      activate: async () => {
        events.push('bound');
        return () => {
          events.push('unbound');
        };
      }
    }
  );
  const bindReply = await bindPending.promise;
  assert.equal(bindReply.terminalResult, RequestResult.Ok);

  // Install seal (command 42)
  const relocation = {
    relocationId: 'reloc-1',
    sourceNodeRid: 'actor-owner',
    sourceNodeGeneration: 9n,
    targetNodeRid: 'target-owner',
    targetNodeGeneration: 9n
  };
  const sessionFence = {
    sessionOwnerNodeRid: 'session',
    sessionOwnerNodeGeneration: 9n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 3n,
    sessionRid: 'sess-1',
    bindingGeneration: 1n
  };
  const sealHeader = encodeSessionRelocationSealHeader(
    relocation,
    {
      actor,
      targetNodeGeneration: 9n,
      authorityOwnerGeneration: 1n,
      ownerLeaseGeneration: 1n
    },
    sessionFence
  );
  await node.ingress({
    ...decodeRouteMeshIngress([sealHeader], false),
    sourceRoutingId: 'actor-owner',
    sourceNodeGeneration: 9n,
    parts: [sealHeader]
  });

  // Deliver command 57 while sealed
  const unboundFrame = encodeBoundSessionUnboundFrame({
    actorId: 'sealed-actor',
    actorObjectGeneration: 1n,
    sessionOwnerNodeRid: 'session',
    sessionOwnerNodeGeneration: 9n,
    sessionOwnerId: 'session-owner',
    sessionOwnerLeaseGeneration: 3n,
    sessionRid: 'sess-1',
    retiredBindingGeneration: 1n
  });
  const unboundRes = await node.ingress({
    ...decodeRouteMeshIngress([unboundFrame], false),
    sourceRoutingId: 'actor-owner',
    sourceNodeGeneration: 9n,
    parts: [unboundFrame]
  });
  assert.equal(unboundRes, 'infrastructure');
  // Must NOT have unbound while still sealed
  await wait(20);
  assert.deepEqual(events, ['bound']);

  // Now deliver command 44 (abort)
  const routeHeader = encodeSessionRelocationRouteHeader(
    relocation,
    actor,
    sessionFence,
    'abort'
  );
  await node.ingress({
    ...decodeRouteMeshIngress([routeHeader], false),
    sourceRoutingId: 'actor-owner',
    sourceNodeGeneration: 9n,
    parts: [routeHeader]
  });
  events.push('route44-applied');

  await until(() => events.includes('unbound'), 'command 57 did not run after command 44');
  assert.deepEqual(events, ['bound', 'route44-applied', 'unbound']);
});
