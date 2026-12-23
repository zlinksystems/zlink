'use strict';
require('reflect-metadata');
const assert = require('node:assert/strict');
const test = require('node:test');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ZLinkInMemoryProviderLocationStore,
  ZLinkUserSpotExecutionMode
} = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');
const { MemoryRelocationStore } = require('./fixtures/instance-relocation-memory-store');
const { createBrowserSafeStreamApp } = require('./helpers/browser-safe-stream-app');
const deferred = require('./helpers/deferred.cjs');
const {
  decodeStreamHeader,
  tryDecodeStreamFrame,
  ZLinkStreamMessageKind
} = require('../../packages/framework/dist/runtime/streams/protocol');

const MESH = 'ingress-order';
const ACTOR_ID = 'player';
const BLOCKER_ID = 'blocker';
const HOLD = 'hold';
const LEAVE = 'leave';
const LAST = 'last';
const CONNECT_TIMEOUT_MS = 20_000;
const WAIT_TIMEOUT_MS = 10_000;
const JOIN_TIMEOUT_MS = 60_000;
// Longer than one connect and every wait of one test, so a stuck step reports its own reason.
const TEST_TIMEOUT_MS = 180_000;
// Above 80: a receive round reserves 64 permits, and smaller limits pause on every round.
const JOB_LIMIT = 100n;
const EARLIER = Array.from({ length: 20 }, (_, index) => index + 1);
const MODES = [
  ['PerActor user Spot', ZLinkUserSpotExecutionMode.PerActor],
  ['SpotWide user Spot', ZLinkUserSpotExecutionMode.SpotWide]
];

class Notice {
  constructor(value) {
    this.value = value;
  }
}
class Ask extends Notice {}
class Move {
  constructor(spotId) {
    this.spotId = spotId;
  }
}

async function until(read, label) {
  const end = Date.now() + WAIT_TIMEOUT_MS;
  while (!read()) {
    if (Date.now() > end) throw new Error(label);
    await new Promise((done) => setTimeout(done, 5));
  }
}

/**
 * One Actor, in the Entry Spot or `inRoom`, with both public ingresses: `push` is the Actor client of the owner
 * node or of another node, and `client` is a STREAM connection whose Session relays to the Actor.
 */
async function startActor(
  t,
  {
    executionMode,
    inRoom = executionMode !== undefined,
    pushFrom = 'the owner node',
    limit,
    relays = 1,
    joinOutcome = 'accepted'
  }
) {
  const locations = new ZLinkInMemoryProviderLocationStore();
  const relocations = new MemoryRelocationStore();
  const executed = [];
  const spotIds = new Set();
  const gates = {};
  const opened = [];
  const closers = [];
  let joined;
  t.after(async () => {
    for (const release of opened) release();
    // One failed close must not leave the other hosts running.
    const results = [];
    for (const close of closers.reverse()) results.push(...(await Promise.allSettled([close()])));
    const failed = results.find(({ status }) => status === 'rejected');
    if (failed !== undefined) throw failed.reason;
  });
  /** Stops the next pass through `name` until release; `reached` tells that it stopped. */
  const hold = (name) => {
    const { promise, resolve } = deferred();
    const gate = { promise, release: resolve, reached: false };
    gates[name] = gate;
    opened.push(resolve);
    return {
      release: resolve,
      reached: () => until(() => gate.reached, `nothing reached the '${name}' gate`)
    };
  };
  const pass = async (name) => {
    if (gates[name] === undefined) return;
    gates[name].reached = true;
    await gates[name].promise;
  };

  class Player {
    constructor(context) {
      this.context = context;
    }
    async onJoinCompleted(result) {
      joined = result;
    }
  }
  class Factory {
    async create(context) {
      return new Player(context);
    }
  }
  class Entry {
    async onJoinedActor() {
      await pass('joined');
    }
    async onLeaveActor() {}
  }
  class Room {
    async onActorJoin() {
      await pass('admission');
      return { accepted: joinOutcome !== 'refused' };
    }
    async onJoinedActor() {
      await pass('joined');
      if (joinOutcome === 'failed') throw new Error('the joined callback failed');
    }
    async onLeaveActor() {}
  }

  async function execute(spot, actor, { value }) {
    if (actor.context.actorId === BLOCKER_ID) return await pass('blocker');
    executed.push(value);
    spotIds.add(String(spot.context.spotId));
    if (value === LEAVE) await spot.context.leaveActor(actor);
    if (value === HOLD || value === LEAVE) await pass('handler');
  }
  class NoticeHandler {
    async handle(spot, actor, _context, message) {
      await execute(spot, actor, message);
    }
  }
  class AskHandler {
    async handle(spot, actor, _context, message) {
      await execute(spot, actor, message);
      return { value: message.value };
    }
  }
  class MoveHandler {
    async handle(_spot, actor, _context, { spotId }) {
      const join =
        spotId === undefined ? actor.context.joinEntrySpot() : actor.context.joinSpot(spotId, {});
      join.timeout(JOIN_TIMEOUT_MS).defer();
      await pass('move');
    }
  }
  const entry = { entrySpot: () => Entry, actor: () => Player };
  nest.zlinkEntrySpotActorSendHandler({ ...entry, packetName: 'Notice' })(NoticeHandler);
  nest.zlinkEntrySpotActorRequestHandler({ ...entry, packetName: 'Ask' })(AskHandler);
  nest.zlinkEntrySpotActorSendHandler({ ...entry, packetName: 'Move' })(MoveHandler);
  const room = { spot: () => Room, actor: () => Player };
  nest.zlinkSpotActorSendHandler({ ...room, packetName: 'Notice' })(NoticeHandler);
  nest.zlinkSpotActorRequestHandler({ ...room, packetName: 'Ask' })(AskHandler);
  nest.zlinkSpotActorSendHandler({ ...room, packetName: 'Move' })(MoveHandler);

  let actorRef;
  let relayed = 0;
  class SessionFactory {
    async create(context) {
      return {
        context,
        async onDispatch(dispatch, message) {
          if (dispatch.packetName === 'Notice' || dispatch.packetName === 'Ask') {
            await pass('session');
            for (let count = 0; count < relays; count++) {
              await context.actors.find(ACTOR_ID).relay(dispatch, message);
              relayed++;
            }
            return;
          }
          if (dispatch.packetName === 'Bind') await context.actors.bindOrGet(actorRef);
          await context.client.reply({}).submit();
        }
      };
    }
  }

  async function start(roomType, configure = () => {}) {
    const builder = nest
      .zlinkFramework()
      .addLocationStore(locations)
      .addRelocationStore(relocations);
    if (limit !== undefined) builder.configureInboundDispatch().maxQueuedApplicationJobs(limit);
    const objects = builder
      .addRouteMesh(MESH)
      .listen('tcp://127.0.0.1:0')
      .setRoutingIdPrefix(MESH)
      .objects();
    if (roomType === undefined) objects.client();
    else
      objects
        .server()
        .addEntrySpot(Entry, 'player')
        .addActorFactory('player', Factory, (factory) => factory.recreateOnRelocation())
        .addSpotFactory(roomType, Room, (factory) =>
          factory
            .executionMode(executionMode ?? ZLinkUserSpotExecutionMode.SpotWide)
            .recreateOnRelocation()
        );
    configure(builder);
    const handlers = [Factory, NoticeHandler, AskHandler, MoveHandler, SessionFactory];
    class Host {}
    Module({
      imports: [nest.ZLinkModule.forRoot(builder.build())],
      providers: roomType === undefined ? [] : handlers
    })(Host);
    return await NestFactory.createApplicationContext(Host, {
      logger: false,
      abortOnError: false
    });
  }
  const createRoom = async (app, type) =>
    (await app.get(nest.ZLINK_SPOT_MANAGER).create(type).inMesh(MESH).submit()).spot.spotId;

  const owner = await createBrowserSafeStreamApp(
    () =>
      start('room', (builder) =>
        builder
          .addStreamNode('clients')
          .bind('ws://127.0.0.1:*')
          .enableActorDispatch()
          .registerSession(SessionFactory)
      ),
    'clients'
  );
  closers.push(() => owner.close());
  const actors = owner.get(nest.ZLINK_ACTOR_MANAGER);
  for (const actorId of [ACTOR_ID, BLOCKER_ID])
    await actors.getOrCreate(actorId, 'player').inMesh(MESH).submit();

  /** Another host joins the mesh: a client of its Actors, or with `roomType` a second owner. */
  async function startPeer(roomType) {
    const peer = await start(roomType);
    closers.push(() => peer.close());
    for (const app of [owner, peer])
      await until(
        () => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(MESH).readyPeerCount > 0,
        'the two hosts did not connect'
      );
    return peer;
  }
  const pusher = pushFrom === 'another node' ? await startPeer() : owner;
  const push = (value, actorId = ACTOR_ID) =>
    pusher.get(nest.ZLINK_ACTOR_CLIENT).sendToActor(actorId, new Notice(value)).submit();
  const move = (spotId) =>
    owner.get(nest.ZLINK_ACTOR_CLIENT).sendToActor(ACTOR_ID, new Move(spotId)).submit();
  const moved = async () => {
    await until(() => joined !== undefined, 'the Join did not complete');
    assert.equal(joined.status, 'accepted');
    joined = undefined;
  };
  if (inRoom) {
    await move(await createRoom(owner, 'room'));
    await moved();
  }
  actorRef = await actors.find(ACTOR_ID);

  const runtime = owner.get(nest.ZLINK_FRAMEWORK_RUNTIME);
  const client = connector.zlinkStreamConnectorFactory.create({
    endpoint: runtime.getListenerStatus('stream', 'clients').endpoint,
    connectTimeoutMs: CONNECT_TIMEOUT_MS,
    reconnect: { enabled: false },
    dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
  });
  closers.push(() => client.close());
  // The connector drops a second reply to one request, so the frames are counted on its socket.
  const answered = [];
  t.mock.property(
    globalThis,
    'WebSocket',
    class extends WebSocket {
      constructor(...args) {
        super(...args);
        this.addEventListener('message', ({ data }) => {
          const { kind, requestSeq } = decodeStreamHeader(
            tryDecodeStreamFrame(new Uint8Array(data)).header
          );
          if (kind === ZLinkStreamMessageKind.Response || kind === ZLinkStreamMessageKind.Error)
            answered.push(requestSeq);
        });
      }
    }
  );
  await client.connect();
  await client.request({}).packetName('Bind').submit();

  // The host-wide job count and a completed relay do not name the queue that holds a packet.
  const queued = (spotId) =>
    (spotId === undefined
      ? runtime.spotNodeRuntime.primaryEntryActivation().spotSerialExecutor
      : runtime.spotManager.activations.resolve(MESH, spotId).serialExecutor
    ).actorExecutor(ACTOR_ID).scheduler.application.records.length;
  const currentSpotId = () => runtime.actorManager.getState(ACTOR_ID).spotId;
  return {
    hold,
    push,
    move,
    moved,
    startPeer,
    executed,
    /** The Session answers in order, so a second answer arrives before the one to Sync. */
    async answeredOnce(requests) {
      await client.request({}).packetName('Sync').submit();
      assert.equal(answered.length, requests + 2, 'a request was not answered exactly once');
    },
    createRoom: (app = owner, type = 'room') => createRoom(app, type),
    send: (value) => client.send(new Notice(value)).packetName('Notice').submit(),
    ask(value) {
      const reply = client.request(new Ask(value)).packetName('Ask').submit();
      reply.catch(() => {}); // Closing the client rejects it when an earlier check fails.
      return reply;
    },
    /** Waits until `count` packets are behind the running work of the Actor's current queue. */
    accepted: (count) =>
      until(
        () => queued(currentSpotId()) === count,
        `the Actor queue did not hold ${count} messages behind the running handler`
      ),
    /** The same during a move, where the source queue and the Join hold packets as well. */
    waiting: (count, ...spots) =>
      until(
        () =>
          spots.reduce((sum, spotId) => sum + queued(spotId), 0) +
            (runtime.actorHandoff.active.get(ACTOR_ID)?.pending.length ?? 0) ===
          count,
        `${count} messages did not wait for the move`
      ),
    queuedNow: () => queued(currentSpotId()),
    currentSpotId,
    entrySpotId: runtime.spotManager.entrySpotIdForMesh(MESH),
    jobs: () => runtime.status.capacity.applicationJobQueue,
    relayed: (count) => until(() => relayed === count, `${count} relays were not accepted`),
    async ran(count, spotId) {
      await until(() => executed.length >= count, `only ${executed} ran of ${count}`);
      if (spotId !== undefined) assert.deepEqual([...spotIds], [String(spotId)]);
      return executed;
    }
  };
}

for (const pushFrom of ['the owner node', 'another node'])
  for (const [placement, executionMode] of [['Entry Spot'], ...MODES]) {
    test(
      `${placement}: a STREAM request runs after the pushes accepted before it from ${pushFrom}`,
      { timeout: TEST_TIMEOUT_MS },
      async (t) => {
        const actor = await startActor(t, { executionMode, pushFrom });
        const handler = actor.hold('handler');
        await actor.push(HOLD);
        await handler.reached();
        for (const value of EARLIER) await actor.push(value);
        await actor.accepted(EARLIER.length);
        const reply = actor.ask(LAST);
        await actor.accepted(EARLIER.length + 1);
        handler.release();
        assert.deepEqual(await actor.ran(EARLIER.length + 2), [HOLD, ...EARLIER, LAST]);
        assert.deepEqual(await reply, { value: LAST });
        await actor.answeredOnce(1);
      }
    );

    test(
      `${placement}: a push from ${pushFrom} runs after the STREAM sends accepted before it`,
      { timeout: TEST_TIMEOUT_MS },
      async (t) => {
        const actor = await startActor(t, { executionMode, pushFrom });
        const handler = actor.hold('handler');
        await actor.push(HOLD);
        await handler.reached();
        for (const value of EARLIER) await actor.send(value);
        await actor.accepted(EARLIER.length);
        await actor.push(LAST);
        await actor.accepted(EARLIER.length + 1);
        handler.release();
        assert.deepEqual(await actor.ran(EARLIER.length + 2), [HOLD, ...EARLIER, LAST]);
      }
    );
  }

for (const [placement, executionMode] of [['Entry Spot'], ...MODES])
  test(
    `${placement}: relayed STREAM sends enter the Actor queue before a later push while no job permit is free`,
    { timeout: TEST_TIMEOUT_MS },
    async (t) => {
      // Each push that waits behind another Actor's handler keeps one permit until its turn.
      const actor = await startActor(t, { executionMode, limit: JOB_LIMIT, relays: 3 });
      const handler = actor.hold('handler');
      await actor.push(HOLD);
      await handler.reached();
      const session = actor.hold('session');
      await actor.send('stream');
      await session.reached();
      const blocker = actor.hold('blocker');
      await actor.push(0, BLOCKER_ID);
      await blocker.reached();
      for (let held = 0n; held < JOB_LIMIT; held++) await actor.push(0, BLOCKER_ID);
      await until(
        () => actor.jobs().queuedApplicationJobs === JOB_LIMIT,
        'a permit of the host is still free'
      );

      session.release();
      await actor.relayed(3);
      const enteredByRelay = actor.queuedNow();
      const pushed = actor.push(LAST);
      const next = actor.hold('blocker');
      blocker.release(); // One more handler starts and gives back one permit.
      await next.reached();
      await pushed;
      await actor.accepted(4);
      handler.release();
      assert.deepEqual(await actor.ran(5), [HOLD, 'stream', 'stream', 'stream', LAST]);
      assert.equal(enteredByRelay, 3, 'a relay completed before its packet was in the Actor queue');
    }
  );

for (const [placement, executionMode] of MODES)
  for (const direction of [
    'Entry Spot to user Spot',
    'user Spot to user Spot',
    'user Spot to Entry Spot'
  ])
    test(
      `${placement}: STREAM packets and pushes keep their order while the Actor moves from ${direction}`,
      { timeout: TEST_TIMEOUT_MS },
      async (t) => {
        const inRoom = direction.startsWith('user');
        const actor = await startActor(t, { executionMode, inRoom });
        const target = direction.endsWith('Entry Spot') ? undefined : await actor.createRoom();
        const source = actor.currentSpotId();
        const spots = [source, target];
        const replies = [];
        const values = [];
        // Each packet waits for the one before it to be accepted: a STREAM send, a push, a request.
        const arrive = async (phase) => {
          for (const submit of [
            actor.send,
            actor.push,
            (value) => replies.push(actor.ask(value))
          ]) {
            values.push(`${phase}-${values.length}`);
            await submit(values.at(-1));
            await actor.waiting(values.length, ...spots);
          }
        };

        const handler = actor.hold('move');
        const joined = actor.hold('joined');
        await actor.move(target);
        await handler.reached();
        await arrive('before');
        if (target !== undefined) {
          const admission = actor.hold('admission');
          handler.release();
          await admission.reached();
          await arrive('during');
          admission.release();
        } else handler.release();
        await joined.reached();
        await arrive('after');
        assert.deepEqual(actor.executed, [], 'a packet ran before the Actor joined');
        joined.release();

        assert.deepEqual(await actor.ran(values.length, target ?? actor.entrySpotId), values);
        await actor.moved();
        assert.deepEqual(
          await Promise.all(replies),
          values.filter((_, index) => index % 3 === 2).map((value) => ({ value }))
        );
        assert.deepEqual(actor.executed, values);
        await actor.answeredOnce(replies.length);
      }
    );

for (const [placement, executionMode] of MODES)
  test(
    `${placement}: packets that wait behind a handler do not start while it makes its Actor leave`,
    { timeout: TEST_TIMEOUT_MS },
    async (t) => {
      const actor = await startActor(t, { executionMode });
      const room = actor.currentSpotId();
      const start = actor.hold('handler');
      await actor.push(HOLD);
      await start.reached();
      await actor.push(LEAVE);
      const values = [HOLD, LEAVE];
      for (const submit of [actor.send, actor.push, actor.ask]) {
        values.push(`waiting-${values.length}`);
        const reply = submit(values.at(-1));
        if (submit !== actor.ask) await reply;
        await actor.accepted(values.length - 1);
      }
      const leaving = actor.hold('handler');
      start.release();
      await leaving.reached();
      assert.equal(actor.currentSpotId(), undefined);
      await actor.waiting(3, room, undefined);
      assert.deepEqual(actor.executed, [HOLD, LEAVE]);
      leaving.release();
      assert.deepEqual(await actor.ran(values.length), values);
    }
  );

for (const joinOutcome of ['refused', 'failed'])
  test(
    `every waiting packet runs once and in order when the Join of its Actor is ${joinOutcome}`,
    { timeout: TEST_TIMEOUT_MS },
    async (t) => {
      const actor = await startActor(t, { joinOutcome });
      const target = await actor.createRoom();
      const values = [];
      const replies = [];
      const arrive = async () => {
        for (const submit of [actor.send, actor.push, (value) => replies.push(actor.ask(value))]) {
          values.push(values.length + 1);
          await submit(values.at(-1));
          await actor.waiting(values.length, undefined, target);
        }
      };
      const handler = actor.hold('move');
      const admission = actor.hold('admission');
      await actor.move(target);
      await handler.reached();
      await arrive();
      handler.release();
      await admission.reached();
      await arrive();
      admission.release();
      // A refused Actor stays; a failed joined callback does not undo the committed membership.
      const place = joinOutcome === 'refused' ? actor.entrySpotId : target;
      assert.deepEqual(await actor.ran(values.length, place), values);
      assert.deepEqual(await Promise.all(replies), [{ value: 3 }, { value: 6 }]);
      assert.deepEqual(actor.executed, values);
      await actor.answeredOnce(replies.length);
    }
  );

test(
  'STREAM packets and pushes that wait in the Entry Spot follow the Actor to another node in order',
  { timeout: TEST_TIMEOUT_MS },
  async (t) => {
    const actor = await startActor(t, {});
    const target = await actor.createRoom(await actor.startPeer('remote-room'), 'remote-room');
    const replies = [];
    const values = [];
    const arrive = async (...submits) => {
      for (const submit of submits) {
        values.push(values.length + 1);
        await submit(values.at(-1));
        await actor.waiting(values.length, undefined);
      }
    };
    const stream = [actor.send, (value) => void replies.push(actor.ask(value)), actor.send];
    const handler = actor.hold('move');
    await actor.move(target);
    await handler.reached();
    await arrive(...EARLIER.map(() => actor.push), ...stream);
    const admission = actor.hold('admission');
    handler.release();
    await admission.reached();
    await arrive(actor.push, ...stream);
    admission.release();
    assert.deepEqual(await actor.ran(values.length, target), values);
    await actor.moved();
    assert.deepEqual(await Promise.all(replies), [{ value: 22 }, { value: 26 }]);
    assert.deepEqual(actor.executed, values);
    await actor.answeredOnce(replies.length);
  }
);
