import { readFileSync, realpathSync } from 'node:fs';
import { isAbsolute, relative, resolve, sep, win32 } from 'node:path';
import assert from 'node:assert/strict';
import { Names, Scenarios, NodeEntrypoints, type NodeRole } from '../server/shared/constants';
export function isNodeRole(role: unknown): role is NodeRole {
  return typeof role === 'string' && Object.hasOwn(NodeEntrypoints, role);
}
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
  const root = realpathSync('.');
  const s = object(JSON.parse(readFileSync(path, 'utf8')));
  assert.equal(s.version, 1, 'Unknown structure version');
  for (const key of ['id', 'name', 'language']) text(s[key]);
  assert.equal(s.language, 'node');
  const run = object(s.run),
    commands = object(run.commands);
  assert.deepEqual(Object.keys(commands).sort(), ['powershell', 'sh']);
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
  for (const node of nodes) {
    assert(
      isNodeRole(node.role) ||
        node.role === 'external' ||
        node.role === 'location-store' ||
        node.role === 'player-db'
    );
    if (isNodeRole(node.role)) realpathSync(resolve(root, NodeEntrypoints[node.role]));
    text(node.title);
    if (node.config === null) {
      assert.equal(node.role, 'external');
      continue;
    }
    const config = text(node.config);
    assert(
      !isAbsolute(config) && !win32.isAbsolute(config) && !config.includes('\\'),
      'Config path must be relative with /'
    );
    const file = realpathSync(resolve(root, config));
    const rel = relative(root, file);
    assert(
      rel && rel !== '..' && !rel.startsWith('..' + sep) && !isAbsolute(rel),
      'Config escapes project root'
    );
    if (node.role !== 'location-store' && node.role !== 'player-db') {
      const cfg = object(JSON.parse(readFileSync(file, 'utf8')));
      assert.equal(cfg.id, node.id, 'Config ID mismatch');
      if (node.role === 'api') {
        assert.equal(cfg.meshEndpoint, null);
        text(cfg.apiBindHost);
      }
      if (node.role === 'session')
        assert.equal(
          new URL(text(cfg.streamEndpoint)).protocol,
          'ws:',
          'Session STREAM must use WebSocket'
        );
    }
  }
  const channels = array(s.channels).map(object);
  const apiNodes = nodes.filter((node) => node.role === 'api');
  assert.equal(apiNodes.length, 1);
  const tableNodes = nodes.filter((node) => node.role === 'table');
  assert.deepEqual(channels, [
    {
      name: Names.playerRecords,
      kind: 'clientServer',
      owner: apiNodes[0].id,
      clients: tableNodes.map((node) => node.id)
    }
  ]);
  const spots = array(s.spots).map(object);
  unique(
    spots.map((n) => text(n.id)),
    'Spot ID'
  );
  const logical: string[] = [];
  for (const spot of spots) {
    const role = owner(spot.owner).role;
    if (role === 'matchmaker') {
      assert.equal(spot.kind, 'instance');
      assert.equal(spot.type, Names.pool);
      assert.equal(spot.logicalId, Names.poolKey);
      assert(!('dynamic' in spot) || spot.dynamic === false);
      logical.push(Names.poolKey);
      continue;
    }
    assert.equal(role, 'table', 'Spot must be owned by a Table node');
    if (spot.kind === 'entry') {
      assert.equal(spot.type, null);
      assert(!('dynamic' in spot) && !('logicalId' in spot));
    } else if (spot.kind === 'instance') {
      assert.equal(spot.type, Names.roomProvisioner);
      assert.equal(spot.logicalId, Names.roomProvisionerKey);
      assert(!('dynamic' in spot));
      logical.push(Names.roomProvisionerKey);
    } else {
      assert.equal(spot.kind, 'user');
      assert.equal(spot.type, Names.table);
      if (spot.dynamic === true) assert(!('logicalId' in spot));
      else {
        assert(!('dynamic' in spot) || spot.dynamic === false);
        logical.push(text(spot.logicalId));
      }
    }
  }
  unique(logical, 'logical Spot ID');
  assert(
    spots.some((spot) => spot.kind === 'instance' && spot.type === Names.roomProvisioner),
    'Missing RoomProvisioner Spot'
  );
  assert.equal(nodes.filter((node) => node.role === 'matchmaker').length, 1);
  assert.equal(spots.filter((spot) => owner(spot.owner).role === 'matchmaker').length, 1);
  for (const node of tableNodes) {
    assert(
      spots.filter((spot) => spot.kind === 'entry' && spot.owner === node.id).length === 1,
      `Table node must declare exactly one application Entry Spot: ${node.id}`
    );
  }
  assert(
    spots.some((s) => s.kind === 'user' && s.type === Names.table && s.dynamic === true),
    'Missing dynamic Table family'
  );
  const requiredEdges = [
    { from: 'players', to: 'session', label: 'STREAM' },
    { from: 'session', to: 'tableA', label: 'relay' },
    { from: 'tableA', to: 'matchmaker', label: 'MatchRequest' },
    { from: 'matchmaker', to: 'tableA', label: 'PrepareRoom' },
    { from: 'tableA', to: 'location', label: 'Location / lease', semantic: 'location-authority' },
    ...tableNodes.map((node) => ({
      from: node.id,
      to: apiNodes[0].id,
      label: 'LoadPlayer / CommitRound'
    })),
    { from: apiNodes[0].id, to: 'redis', label: 'Player records' }
  ];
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
