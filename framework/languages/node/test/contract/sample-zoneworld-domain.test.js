const assert = require('node:assert/strict');
const test = require('node:test');

const spec = require('../../samples/ZoneWorld/dist/Shared/spec');
const world = require('../../samples/ZoneWorld/dist/Server/ZoneNode/Domain/world');
const { validateMove } = require('../../samples/ZoneWorld/dist/Server/ZoneNode/Domain/move-policy');
const { ZoneState } = require('../../samples/ZoneWorld/dist/Server/ZoneNode/Domain/zone-state');

test('ZoneWorld maps quadrants, adjacency, and edge-only border bands without fixed placement', () => {
  assert.equal(spec.zoneOf(25, 25), 'zone-nw');
  assert.equal(spec.zoneOf(50, 25), 'zone-ne');
  assert.equal(spec.zoneOf(25, 50), 'zone-sw');
  assert.equal(spec.zoneOf(50, 50), 'zone-se');
  assert.equal(spec.nodeOf, undefined);
  assert.equal(spec.zonesOf, undefined);
  assert.deepEqual(world.adjacentZones('zone-nw'), ['zone-ne', 'zone-sw']);
  assert.equal(world.inBorderBand(45, 45, 'zone-nw', 'zone-ne'), true);
  assert.equal(world.inBorderBand(45, 45, 'zone-nw', 'zone-se'), false);
});

test('ZoneWorld movement reports the first canonical rejection reason', () => {
  assert.deepEqual(validateMove({ x: 25, y: 25 }, -40, 25, () => false), {
    kind: 'rejected', reason: 'OutOfRange'
  });
  assert.deepEqual(validateMove({ x: 25, y: 25 }, 31, 25, () => false), {
    kind: 'rejected', reason: 'TooFar'
  });
  assert.deepEqual(validateMove({ x: 49, y: 49 }, 50, 50, () => false), {
    kind: 'rejected', reason: 'DiagonalCrossing'
  });
  assert.deepEqual(validateMove({ x: 48, y: 25 }, 52, 25, () => true), {
    kind: 'rejected', reason: 'ZoneMaintenance'
  });
});

test('ZoneWorld zone state replaces, expires, merges, and UTF-8 sorts border snapshots', () => {
  const state = new ZoneState('zone-nw');
  state.enter('player-z', 45, 25, false);
  state.applyBorderSnapshot('zone-ne', 2, [
    { playerId: 'player-a', x: 52, y: 25, zoneId: 'zone-ne', isBot: false }
  ]);
  state.applyBorderSnapshot('zone-ne', 1, []);
  assert.deepEqual(state.visiblePlayers().map((player) => player.playerId), ['player-a', 'player-z']);
  assert.deepEqual(state.borderBandFor('zone-ne').map((player) => player.playerId), ['player-z']);
  state.nextTick();
  state.nextTick();
  state.nextTick();
  state.expireStaleSnapshots();
  assert.deepEqual(state.visiblePlayers().map((player) => player.playerId), ['player-z']);
});

test('ZoneWorld ignores a delayed leave after returning to the same zone', async () => {
  const { ZoneSpot } = require('../../samples/ZoneWorld/dist/Server/ZoneNode/Infrastructure/ZLink/Spots/zone-spot');
  const { NodeRuntimeState } = require('../../samples/ZoneWorld/dist/Server/ZoneNode/Domain/node-runtime-state');
  const node = new NodeRuntimeState({ zoneNode: { nodeId: 'node' } });
  const spot = new ZoneSpot(node);
  spot.context = { spotId: 'zone-se', addTimer: async () => ({ cancel() {} }) };
  await spot.onInitialize();

  async function enter(fromZoneId) {
    const actor = { actorId: 'player' };
    const request = { playerId: actor.actorId, x: 75, y: 75, isBot: true, initialEntry: false, fromZoneId };
    await spot.onActorJoin(actor.actorId, { decode: () => request });
    await spot.onJoinedActor(actor);
    return actor;
  }

  const previous = await enter(null);
  const current = await enter('zone-ne');
  await spot.onLeaveActor(null);
  await spot.onLeaveActor({ actorId: 'missing' });
  await spot.onLeaveActor(previous);
  assert.equal(spot.actors.size, 1);
  assert.equal(spot.state.playerCount, 1);
  assert.equal(node.playerCount(), 1);

  const returning = { ...current };
  spot.rejoin(returning);
  await spot.onLeaveActor(current);
  assert.equal(spot.state.playerCount, 1);
  assert.equal(node.playerCount(), 1);

  await spot.onLeaveActor(returning);
  await spot.onLeaveActor(returning);
  assert.equal(spot.actors.size, 0);
  assert.equal(spot.state.playerCount, 0);
  assert.equal(node.playerCount(), 0);
  await spot.onClosing();
});
