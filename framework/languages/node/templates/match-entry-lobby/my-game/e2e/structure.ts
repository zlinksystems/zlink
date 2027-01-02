import { readFileSync, existsSync } from 'node:fs';
import assert from 'node:assert/strict';
import { Names, Scenarios } from '../server/shared/constants';
function object(value: unknown): Record<string, unknown> {
  assert(value !== null && typeof value === 'object' && !Array.isArray(value), 'Expected object');
  return value as Record<string, unknown>;
}
function text(value: unknown): string {
  assert(typeof value === 'string' && value.trim().length > 0, 'Expected nonempty string');
  return value;
}
function array(value: unknown): unknown[] {
  assert(Array.isArray(value), 'Expected array');
  return value;
}
function unique(values: string[], label: string): void {
  assert.equal(new Set(values).size, values.length, `Duplicate ${label}`);
}
export function checkStructure(path = 'zlink.structure.json'): void {
  const s = object(JSON.parse(readFileSync(path, 'utf8')));
  assert.equal(s.version, 1, 'Unknown structure version');
  for (const key of ['id', 'name', 'language']) text(s[key]);
  assert.equal(s.language, 'node');
  const run = object(s.run),
    commands = object(run.commands);
  assert.deepEqual(Object.keys(commands).sort(), ['powershell', 'sh']);
  assert.equal(array(commands.sh)[0], './run-server.sh');
  assert.equal(array(commands.powershell)[0], '.\\run-server.cmd');
  for (const command of Object.values(commands)) {
    const a = array(command);
    assert(a.length);
    a.forEach(text);
  }
  assert.deepEqual(run.scenarios, [...Scenarios]);
  const nodes = array(s.nodes).map(object);
  const ids = nodes.map((n) => text(n.id));
  unique(ids, 'node ID');
  function owner(value: unknown): Record<string, unknown> {
    const node = nodes.find((n) => n.id === text(value));
    assert(node, 'Unknown owner');
    return node;
  }
  assert(existsSync('server/main.ts'));
  assert.equal(owner('players').role, 'external');
  assert.equal(owner('server').role, 'single');
  for (const node of nodes) {
    text(node.title);
    assert.equal(node.config, null, 'Layouts use environment variables');
  }
  const channels = array(s.channels).map(object);
  unique(
    channels.map((c) => `${text(c.name)}:${text(c.owner)}`),
    'channel'
  );
  assert.equal(channels.length, 0, 'This application registers no channels');
  const spots = array(s.spots).map(object);
  unique(
    spots.map((n) => text(n.id)),
    'Spot ID'
  );
  const logical: string[] = [];
  for (const spot of spots) {
    const host = owner(spot.owner);
    assert(host.role === 'single');
    assert(['entry', 'user', 'instance'].includes(text(spot.kind)), 'Unknown Spot kind');
    if (spot.kind === 'entry') {
      assert.equal(spot.type, null);
      assert(!('dynamic' in spot) && !('logicalId' in spot));
    } else {
      assert.equal(spot.kind, 'user');
      assert([Names.matchmaking, Names.room].includes(text(spot.type) as typeof Names.room));
      if (spot.type === Names.room) assert.equal(spot.dynamic, true);
      else {
        assert.equal(spot.logicalId, Names.matchmakingId);
        assert.notEqual(spot.dynamic, true);
      }
      if (spot.dynamic === true) assert(!('logicalId' in spot));
      else {
        assert(!('dynamic' in spot) || spot.dynamic === false);
        logical.push(text(spot.logicalId));
      }
    }
  }
  unique(logical, 'logical Spot ID');
  assert(
    spots.some((s) => s.type === Names.room),
    'Missing Room type'
  );
  const matchmaking = spots.filter((s) => s.type === Names.matchmaking);
  assert.equal(matchmaking.length, 1, 'One fixed Matchmaking Spot required');
  assert.equal(spots.filter((spot) => spot.kind === 'entry').length, 1);
  const requiredEdges = [{ from: 'players', to: 'server', label: 'STREAM' }];
  const edges = array(s.edges).map(object);
  for (const required of requiredEdges)
    assert(
      edges.some((edge) => Object.entries(required).every(([key, value]) => edge[key] === value)),
      `Missing required edge: ${required.from} -> ${required.to} (${required.label})`
    );
  for (const edge of edges) {
    owner(edge.from);
    owner(edge.to);
    text(edge.label);
    if (edge.semantic !== undefined) text(edge.semantic);
  }
  console.log('Structure: valid');
}
