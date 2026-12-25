'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../../packages/framework/dist');
const nest = require('../../../packages/nestjs/dist');
const {
  ZLinkInMemoryProviderLocationStore
} = require('../../../packages/framework/dist/runtime/locations/in-memory-provider-location-store');
const { MemoryRelocationStore } = require('./instance-relocation-memory-store');

const channel = 'events';
// 'configured' is subscribed in configure(), 'decorated' by the handler decorator. No User Spot
// subscribes to 'probe'.
const topics = ['configured', 'decorated'];
const spotId = 'relocating-spot';
const actorId = 'joined-actor';

class Changed {
  constructor(marker) {
    this.marker = marker;
  }
}
class Ask {}
class Announce {
  constructor(marker) {
    this.marker = marker;
  }
}
class Note {
  constructor(marker) {
    this.marker = marker;
  }
}
class Join {}
class ActorAsk {}

async function until(read, label, timeoutMs = 10_000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const value = await read();
    if (value) return value;
    await wait(5);
  }
  assert.fail(label);
}

/**
 * Hosts that share one Location Store. Server hosts own an Entry Spot, which never relocates and
 * records every publish its node receives, and can own the relocating User Spot. The publisher host
 * owns no objects.
 */
function relocatedUserSpotHosts(t, { perActor = false, beat = false, stopSource = false } = {}) {
  const mesh = `relocated-spot-${randomUUID()}`;
  const locationStore = new ZLinkInMemoryProviderLocationStore();
  const relocationStore = new MemoryRelocationStore();
  const running = new Map();
  const handled = [];
  const beats = [];
  const entries = new Set();
  let warmActors = 0;
  let joined;
  // Tests replace these to hold or fail one relocation step.
  const hooks = { capture: undefined, restore: undefined, handle: undefined };

  const releases = [];

  t.after(async () => {
    for (const release of releases) release();
    const closing = [...running.values()].reverse();
    running.clear();
    for (const { app } of closing) await app.close();
  });

  function serverTypes(label) {
    const record = (receiver) => (spot, event, context) => {
      handled.push({
        host: label,
        receiver,
        topic: context.topic,
        marker: event.marker,
        metadata: Object.fromEntries(context.metadata.values)
      });
    };
    class Player {
      constructor(context) {
        this.context = context;
      }
      onJoinCompleted(result) {
        joined?.(result);
      }
    }
    class PlayerFactory {
      create(context) {
        return new Player(context);
      }
    }
    class Entry {
      configure() {
        entries.add(label);
      }
      onCreateActor() {
        return { accepted: true };
      }
      onJoinedActor() {}
      onLeaveActor() {}
    }
    class Room {
      async configure() {
        this.context.handlers.addSubscribe(ConfiguredSubscription, channel, 'configured');
        if (beat) await this.context.addTimer('beat', 20, Beat);
      }
      onCreate() {
        return { accepted: true };
      }
      onActorJoin() {
        return { accepted: true };
      }
      onJoinedActor() {}
      onLeaveActor() {}
    }
    class RoomState {
      async capture() {
        await hooks.capture?.(label);
        return new Uint8Array();
      }
      async restore() {
        await hooks.restore?.(label);
      }
    }
    class EntrySubscription {
      handle(...args) {
        record('entry')(...args);
      }
    }
    class ConfiguredSubscription {
      async handle(...args) {
        record('room')(...args);
        await hooks.handle?.(label, args[1].marker);
      }
    }
    class DecoratedSubscription extends ConfiguredSubscription {}
    class Beat {
      handle() {
        beats.push(label);
      }
    }
    class AskHandler {
      handle() {
        return { host: label };
      }
    }
    class AnnounceHandler {
      async handle(spot, packet) {
        await spot.context.outbound
          .publish(channel, 'configured', new Changed(packet.marker))
          .submit();
        return { host: label };
      }
    }
    class NoteHandler {
      handle(_spot, packet) {
        handled.push({ host: label, receiver: 'room', topic: 'packet', marker: packet.marker });
      }
    }
    class JoinHandler {
      handle(_spot, actor) {
        actor.context.joinSpot(spotId).defer();
        return {};
      }
    }
    class ActorAskHandler {
      handle(spot) {
        return { host: label, spot: String(spot.context.spotId) };
      }
    }
    const providers = [
      PlayerFactory,
      Entry,
      Room,
      RoomState,
      EntrySubscription,
      ConfiguredSubscription,
      DecoratedSubscription,
      Beat,
      AskHandler,
      AnnounceHandler,
      NoteHandler,
      JoinHandler,
      ActorAskHandler
    ];
    for (const type of providers) Injectable()(type);
    for (const topic of [...topics, 'probe'])
      nest.zlinkEntrySpotSubscriptionHandler({
        entrySpot: () => Entry,
        channelName: channel,
        topic
      })(EntrySubscription);
    nest.zlinkSpotSubscriptionHandler({
      spot: () => Room,
      channelName: channel,
      topic: 'decorated'
    })(DecoratedSubscription);
    for (const [packetName, type] of [
      ['Ask', AskHandler],
      ['Announce', AnnounceHandler],
      ['Note', NoteHandler]
    ])
      nest.zlinkSpotPacketHandler({ spot: () => Room, packetName })(type);
    nest.zlinkEntrySpotActorRequestHandler({
      entrySpot: () => Entry,
      actor: () => Player,
      packetName: 'Join'
    })(JoinHandler);
    nest.zlinkSpotActorRequestHandler({
      spot: () => Room,
      actor: () => Player,
      packetName: 'ActorAsk'
    })(ActorAskHandler);
    return { providers, PlayerFactory, Entry, Room, RoomState };
  }

  async function start(label, { server = true } = {}) {
    const builder = nest
      .zlinkFramework()
      .addLocationStore(locationStore)
      .addRelocationStore(relocationStore);
    builder.configureDispatch().messageFlow('normal');
    builder
      .configureLocations()
      .pollingIntervalMs(20)
      .ownerLeaseRenewIntervalMs(100)
      .ownerLeaseTtlMs(5000)
      .ownerLeaseFencingMarginMs(1_100)
      .ownerLeaseRenewTimeoutMs(500);
    if (stopSource)
      builder.configureLocations().routeCacheMaxAgeMs(1000).messageFollowDurationMs(6000);
    const route = builder
      .addRouteMesh(mesh)
      .listen('tcp://127.0.0.1:0')
      .setRoutingIdPrefix(label.toLowerCase());
    route.channel(channel).server();
    let providers = [];
    if (server) {
      const types = serverTypes(label);
      providers = types.providers;
      route
        .objects()
        .server()
        .addEntrySpot(types.Entry, 'player')
        .addActorFactory('player', types.PlayerFactory, (factory) => factory.recreateOnRelocation())
        .addSpotFactory('room', types.Room, (factory) => {
          if (perActor)
            factory
              .executionMode(framework.ZLinkUserSpotExecutionMode.PerActor)
              .recreateOnRelocation();
          else factory.preserveStateWith(types.RoomState);
        });
    } else route.objects().client();
    class App {}
    Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers })(App);
    const app = await NestFactory.createApplicationContext(App, {
      logger: false,
      abortOnError: false
    });
    const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
    running.set(label, { app, host, server });
    await until(
      () => host.status.state === framework.ZLinkFrameworkRuntimeState.Serving,
      `host ${label} did not reach Serving`
    );
    // Node creates an Entry Spot, and so its subscriptions, with the first Actor placed on the host.
    const actors = app.get(nest.ZLINK_ACTOR_MANAGER);
    for (let attempt = 0; server && !entries.has(label); attempt++) {
      assert.ok(attempt < 50, `no Actor was placed on ${label}`);
      const warm = await actors.create(`warm-${warmActors++}`, 'player').inMesh(mesh).submit();
      assert.equal(await actors.destroy(warm.actor), true);
    }
  }

  const client = (label, token) => running.get(label).app.get(token);
  const servers = () => [...running].filter(([, host]) => host.server).map(([label]) => label);
  const entryReceived = (host, topic, marker) =>
    handled.some(
      (item) =>
        item.receiver === 'entry' &&
        item.host === host &&
        item.topic === topic &&
        item.marker === marker
    );

  async function submitPublish(marker, publishedTopics, metadata = {}, from = 'P') {
    for (const topic of publishedTopics) {
      const call = client(from, nest.ZLINK_SPOT_PUBLISHER_CLIENT).publish(
        mesh,
        channel,
        topic,
        new Changed(marker)
      );
      for (const [key, value] of Object.entries(metadata)) call.metadata(key, value);
      await call.submit();
    }
  }

  return {
    hooks,
    beats,
    start,
    /** Runs before the hosts close, so a failed test holds no step they wait for. */
    beforeClose: (release) => releases.push(release),
    /** Publishes from P until every server node receives it, so later publishes reach them all. */
    async connected() {
      let attempt = 0;
      await until(async () => {
        const marker = `probe-${servers().join('-')}-${attempt++}`;
        await submitPublish(marker, ['probe']);
        return servers().every((host) =>
          handled.some(
            (item) =>
              item.receiver === 'entry' &&
              item.host === host &&
              item.marker.startsWith(`probe-${servers().join('-')}-`)
          )
        );
      }, 'the publisher did not reach every server host');
    },
    async createSpot(host) {
      await client(host, nest.ZLINK_SPOT_MANAGER).getOrCreate(spotId, 'room').inMesh(mesh).submit();
    },
    /** The relocation owner of a host, for tests that hold one of its steps. */
    relocation: (label) => running.get(label).host.serviceRelocation,
    async joinActor(host) {
      const completed = new Promise((resolve) => (joined = resolve));
      await client(host, nest.ZLINK_ACTOR_MANAGER)
        .getOrCreate(actorId, 'player')
        .inMesh(mesh)
        .submit();
      await client(host, nest.ZLINK_ACTOR_CLIENT).requestToActor(actorId, new Join()).submit();
      assert.equal((await completed).status, 'accepted');
    },
    /** Publishes and returns once the Entry Spot of each named node ran its handler. */
    async publish(
      marker,
      { receivedBy = servers(), publishedTopics = topics, metadata, from } = {}
    ) {
      await submitPublish(marker, publishedTopics, metadata, from);
      for (const host of receivedBy)
        for (const topic of publishedTopics)
          await until(
            () => entryReceived(host, topic, marker),
            `node ${host} did not receive '${marker}' on '${topic}'`
          );
    },
    /** A reply follows, in the Spot's queue, every publish P submitted to that node before it. */
    ask() {
      return client('P', nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(spotId, new Ask())
        .timeout(5000)
        .submit();
    },
    announce(marker) {
      return client('P', nest.ZLINK_SPOT_OUTBOUND)
        .requestToSpot(spotId, new Announce(marker))
        .timeout(5000)
        .submit();
    },
    askActor() {
      return client('P', nest.ZLINK_ACTOR_CLIENT)
        .requestToActor(actorId, new ActorAsk())
        .timeout(5000)
        .submit();
    },
    entryReceived,
    /** One '<host> <topic>' item per User Spot handler call for this publish. */
    received(marker) {
      return handled
        .filter((item) => item.receiver === 'room' && item.marker === marker)
        .map((item) => `${item.host} ${item.topic}`)
        .sort();
    },
    /** Every message the User Spot handled on a host, in handler order. */
    sequence(host) {
      return handled
        .filter((item) => item.receiver === 'room' && item.host === host)
        .map((item) => `${item.marker} ${item.topic}`);
    },
    metadataOf(marker) {
      return handled
        .filter((item) => item.receiver === 'room' && item.marker === marker)
        .map((item) => item.metadata);
    },
    async relocate(label) {
      const result = await running.get(label).host.relocate({
        mode: framework.ZLinkFrameworkRelocationMode.PlannedMaintenance,
        deadlineMs: 15_000
      });
      return `${framework.ZLinkFrameworkRelocationOutcome[result.outcome]}/${
        framework.ZLinkFrameworkRelocationReason[result.reason]
      }`;
    },
    state(label) {
      return framework.ZLinkFrameworkRuntimeState[running.get(label).host.status.state];
    },
    /**
     * Stops a relocated host once it reports that nothing follows it any more. The 'stopSource'
     * option shortens that wait.
     */
    async stopRelocated(label) {
      const { app, host } = running.get(label);
      await until(
        () => host.status.safeToShutdown,
        `host ${label} is not safe to shut down`,
        20_000
      );
      running.delete(label);
      await app.close();
    }
  };
}

module.exports = { relocatedUserSpotHosts, until, channel, spotId };
