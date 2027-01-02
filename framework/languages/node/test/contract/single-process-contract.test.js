'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const nest = require('../../packages/nestjs/dist');
const connector = require('../../packages/stream-connector/dist');
const deferred = require('./helpers/deferred.cjs');
const { waitForClientServerStatus } = require('./helpers/client-server-readiness');

const timeout = 10_000;

class RoomJoinedNotice {
  static packetName = 'RoomJoinedNotice';
}
class RoomLeftNotice {
  static packetName = 'RoomLeftNotice';
}
class ProfileApiRequest {
  constructor(playerId, roomId) {
    this.playerId = playerId;
    this.roomId = roomId;
  }
}
class ProfileApiHandler {
  handle({ playerId, roomId }) {
    return { playerId, roomId, greeting: `hello:${playerId}@${roomId}` };
  }
}

test(
  'one host connects a player, joins a room, calls the API, leaves and stops',
  { timeout: 60_000 },
  async (t) => {
    const roomLeft = deferred();
    const actorDisconnected = deferred();
    const sessionDisconnected = deferred();
    let app;

    class Player {
      constructor(context) {
        this.context = context;
      }

      notify(packetName, payload) {
        return this.context.boundSession.send(payload).packetName(packetName).submit();
      }
    }
    class PlayerFactory {
      create(context) {
        return new Player(context);
      }
    }
    class PlayerSessionFactory {
      create(context) {
        return {
          context,
          async onDispatch(dispatch, payload) {
            if (dispatch.packetName !== 'ConnectRequest') return dispatch.actor.relay(payload);
            const { playerId } = payload.decode();
            const created = await app
              .get(nest.ZLINK_ACTOR_MANAGER)
              .getOrCreate(playerId, 'player')
              .inMesh('game')
              .submit();
            await context.actors.bind(created.actor);
            await context.client.reply({ playerId }).submit();
          },
          async onDisconnected() {
            sessionDisconnected.resolve();
          }
        };
      }
    }
    class Lobby {
      async onCreateActor() {
        return { accepted: true };
      }
      async onJoinedActor(actor) {
        if (actor.activeRoomId !== undefined) {
          const roomId = actor.activeRoomId;
          actor.activeRoomId = undefined;
          await actor.notify('RoomLeftNotice', { roomId });
        }
      }
      async onLeaveActor() {}
      async onDisconnectActor() {
        actorDisconnected.resolve();
      }
    }
    class JoinRoom {
      async handle(_lobby, actor, _context, { roomId }) {
        await app.get(nest.ZLINK_SPOT_MANAGER).getOrCreate(roomId, 'room').inMesh('game').submit();
        actor.context.joinSpot(roomId).defer();
        return { roomId };
      }
    }
    class Room {
      members = new Set();

      async onCreate() {
        return { accepted: true };
      }
      async onActorJoin() {
        return { accepted: true };
      }
      async onJoinedActor(actor) {
        this.members.add(actor.context.actorId);
        actor.activeRoomId = String(this.context.spotId);
        await actor.notify('RoomJoinedNotice', {
          roomId: actor.activeRoomId,
          memberCount: this.members.size
        });
      }
      async onLeaveActor(actor) {
        this.members.delete(actor.context.actorId);
        roomLeft.resolve(this.members.size);
      }
    }
    class FetchProfile {
      handle(room, _actor, _context, { playerId }) {
        return app
          .get(nest.ZLINK_CHANNEL_CLIENT)
          .requestToChannel('api', new ProfileApiRequest(playerId, String(room.context.spotId)))
          .timeout(timeout)
          .submit();
      }
    }
    class LeaveRoom {
      handle(_room, actor, _context, { roomId }) {
        actor.context.joinEntrySpot().defer();
        return { roomId };
      }
    }
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Lobby,
      actor: () => Player,
      packetName: 'JoinRoomRequest'
    })(JoinRoom);
    nest.zlinkSpotActorRequestHandler({
      spot: () => Room,
      actor: () => Player,
      packetName: 'FetchProfileRequest'
    })(FetchProfile);
    nest.zlinkSpotActorRequestHandler({
      spot: () => Room,
      actor: () => Player,
      packetName: 'LeaveRoomRequest'
    })(LeaveRoom);
    const providers = [
      PlayerFactory,
      PlayerSessionFactory,
      Lobby,
      JoinRoom,
      Room,
      FetchProfile,
      LeaveRoom,
      ProfileApiHandler
    ];
    for (const type of providers) Injectable()(type);

    const builder = nest
      .zlinkFramework()
      .addLocationStore(new framework.ZLinkInMemoryLocationStore());
    builder
      .addRouteMesh('game')
      .listen('tcp://127.0.0.1:0')
      .objects()
      .server()
      .addEntrySpot(Lobby, 'player')
      .addActorFactory('player', PlayerFactory, (factory) => factory.disableRelocation())
      .addSpotFactory('room', Room, (factory) => {
        factory.executionMode(framework.ZLinkUserSpotExecutionMode.SpotWide);
        factory.disableRelocation();
      });
    const api = builder.addClientServerChannel('api');
    api.server().listen().setWeight(100).addRequestHandler('ProfileApiRequest', ProfileApiHandler);
    api.client();
    builder
      .addStreamNode('players')
      .bind('ws://127.0.0.1:0')
      .enableActorDispatch()
      .registerSession(PlayerSessionFactory);
    class Host {}
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers })(Host);
    app = await NestFactory.createApplicationContext(Host, { logger: false, abortOnError: false });
    t.after(() => app.close());
    const runtime = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    await waitForClientServerStatus(
      app.get(nest.ZLINK_CLIENT_SERVER_RUNTIME),
      'api',
      (status) => status.readyTargetCount === 1,
      timeout
    );
    const client = connector.zlinkStreamConnectorFactory.create({
      endpoint: runtime.getListenerStatus('stream', 'players').endpoint,
      dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
    });
    const playerId = 'player-1';
    const roomId = 'room-1';
    try {
      await client.connect();
      assert.deepEqual(
        await client.request({ playerId }).packetName('ConnectRequest').timeout(timeout).submit(),
        { playerId }
      );
      const actor = client.actor(playerId);
      const joined = deferred();
      const left = deferred();
      actor.on(RoomJoinedNotice, ({ payload }) => joined.resolve(payload));
      actor.on(RoomLeftNotice, ({ payload }) => left.resolve(payload));
      assert.deepEqual(
        await actor.request({ roomId }).packetName('JoinRoomRequest').timeout(timeout).submit(),
        { roomId }
      );
      assert.deepEqual(await joined.promise, { roomId, memberCount: 1 });
      assert.deepEqual(
        await actor
          .request({ playerId })
          .packetName('FetchProfileRequest')
          .timeout(timeout)
          .submit(),
        { playerId, roomId, greeting: 'hello:player-1@room-1' }
      );
      assert.deepEqual(
        await actor.request({ roomId }).packetName('LeaveRoomRequest').timeout(timeout).submit(),
        { roomId }
      );
      assert.deepEqual(await left.promise, { roomId });
      assert.equal(await roomLeft.promise, 0);
    } finally {
      await client.close();
    }
    await Promise.all([actorDisconnected.promise, sessionDisconnected.promise]);
    assert.deepEqual(await runtime.shutdown({ deadlineMs: timeout }), {
      outcome: framework.ZLinkFrameworkTerminationOutcome.Stopped,
      reason: framework.ZLinkFrameworkTerminationReason.None
    });
  }
);
