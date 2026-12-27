import fs from 'node:fs';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { hostEnvironment } from '../scripts/host-environment.mjs';

export const sampleName = 'ZoneWorld';
export const usesRedis = true;

const requiredScenarioIds = [
  'ZW-A1', 'ZW-A2', 'ZW-A3', 'ZW-A4', 'ZW-A5',
  'ZW-B1', 'ZW-B2', 'ZW-B3', 'ZW-B4', 'ZW-B5', 'ZW-B6', 'ZW-B7',
  'ZW-C1', 'ZW-C2', 'ZW-C3', 'ZW-C4',
  'ZW-D1', 'ZW-D2',
  'ZW-E1', 'ZW-E2', 'ZW-E3', 'ZW-E4', 'ZW-E5', 'ZW-E6',
  'ZW-F1', 'ZW-F2', 'ZW-F3', 'ZW-F4',
  'ZW-G1', 'ZW-G2', 'ZW-G3', 'ZW-G4', 'ZW-G5'
];
const zoneNodeCapacities = new Map([['zone-node-1', 1], ['zone-node-2', 3]]);
const logicalZoneIds = ['zone-nw', 'zone-ne', 'zone-sw', 'zone-se'];

export async function runSample(ctx) {
  const redisKeyPrefix = `zoneworld:node:${process.pid}:`;
  const shared = {
    locationEndpoint: ctx.locationEndpoint,
    locationNamespace: ctx.locationNamespace,
    redisEndpoint: ctx.redisEndpoint,
    redisKeyPrefix,
    logDirectory: ctx.logDir
  };
  const botStartSignalPath = path.join(ctx.logDir, 'bots.start');
  const faultTickSignalPath = path.join(ctx.logDir, 'timer-failure.start');
  const west = await zoneNodeConfig(ctx, shared, 'zone-node-1', 'west', {
    botStartSignalPath,
    faultTickZone: 'zone-nw',
    faultTickSignalPath
  });
  const ops = {
    streamEndpoint: `ws://127.0.0.1:${await ctx.port()}`,
    broadcastEndpoint: `tcp://127.0.0.1:${await ctx.port()}`,
    reportEndpoint: `tcp://127.0.0.1:${await ctx.port()}`
  };
  const gateway = {
    streamEndpoint: `ws://127.0.0.1:${await ctx.port()}`,
    spotRouterEndpoint: `tcp://127.0.0.1:${await ctx.port()}`
  };

  const opsPath = ctx.writeConfig('ops', { shared, ops });
  await ctx.start('ops', 'dist/Server/Ops/main.js', ['--config', opsPath]);
  await ctx.waitTcp(ops.streamEndpoint);

  const timerFailure = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'C4'),
    'timer-failure'
  );
  await timerFailure.waitFor('scenario ZW-C4 armed');

  await ctx.start('zone-node-1', 'dist/Server/ZoneNode/main.js', ['--config', west.path]);
  await ctx.waitTcp(west.value.zoneNode.spotRouterEndpoint);
  await ctx.waitLog('zone-node-1', 'topology=ready');
  await ctx.waitLog('ops', 'node status received node=zone-node-1');
  const firstLayoutProbe = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'LAYOUT'),
    'initial-layout-probe'
  );
  await firstLayoutProbe.waitFor('ops-layout=');
  await firstLayoutProbe.complete();
  const initiallyHosted = parseOpsLayout(firstLayoutProbe.output()).flatMap((node) => node.zones);
  const remainingZones = logicalZoneIds.filter((zoneId) => !initiallyHosted.includes(zoneId));
  if (initiallyHosted.length !== west.value.zoneNode.zoneCapacity || remainingZones.length !== logicalZoneIds.length - west.value.zoneNode.zoneCapacity) {
    throw new Error(`First ZoneNode did not fill its capacity before peer bootstrap: ${initiallyHosted.join(',')}.`);
  }
  const east = await zoneNodeConfig(ctx, shared, 'zone-node-2', 'east', {
    botStartSignalPath,
    faultTickZone: 'zone-nw',
    faultTickSignalPath
  });
  await ctx.start('zone-node-2', 'dist/Server/ZoneNode/main.js', ['--config', east.path]);
  await ctx.waitTcp(east.value.zoneNode.spotRouterEndpoint);
  await ctx.waitLog('zone-node-1', 'topology=ready');
  await ctx.waitLog('zone-node-2', 'topology=ready');
  await ctx.waitLog('ops', 'node status received node=zone-node-1');
  await ctx.waitLog('ops', 'node status received node=zone-node-2');
  await ctx.waitLog('zone-node-1', 'bot-start=ready');
  await ctx.waitLog('zone-node-2', 'bot-start=ready');
  // Arm the injected timer failure only after the report RouteMesh is ready.
  // The sample must exercise timer monitoring, not the expected Unavailable
  // result for a send submitted before its selected route is connected.
  await ctx.waitLog('zone-node-1', 'mesh status node=zone-node-1 state=1');
  fs.writeFileSync(faultTickSignalPath, 'start\n', { mode: 0o600 });

  await timerFailure.waitFor('scenario ZW-C4 passed');
  await timerFailure.complete();
  const verdicts = new Set();
  collectVerdicts(verdicts, timerFailure.output());

  const opsProbe = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'PAIR'),
    'ops-probe'
  );
  await opsProbe.waitFor('ops-probe=');
  await opsProbe.complete();
  const layout = parseOpsProbe(opsProbe.output());
  assertZoneLayout(layout);
  assertGeneratedRoutingIds(layout.pair.sourceOwnerNodeRid, layout.pair.targetOwnerNodeRid);
  recordVerdict(verdicts, 'ZW-G1');
  const sourceNode = layout.nodes.find((node) => node.zones.includes(layout.pair.sourceZoneId));
  const targetNode = layout.nodes.find((node) => node.zones.includes(layout.pair.targetZoneId));
  if (sourceNode === undefined || targetNode === undefined || sourceNode.nodeId === targetNode.nodeId) {
    throw new Error('Ops probe did not identify distinct source and target ZoneNode owners.');
  }

  const gatewayPath = ctx.writeConfig('gateway', { shared, gateway });
  await ctx.start('gateway', 'dist/Server/Gateway/main.js', ['--config', gatewayPath]);
  await ctx.waitTcp(gateway.streamEndpoint);
  await ctx.waitLog('zone-node-1', 'mesh status node=zone-node-1 state=1');
  await ctx.waitLog('zone-node-2', 'mesh status node=zone-node-2 state=1');
  await ctx.waitLog('gateway', 'gateway mesh status mesh=zoneworld.zones state=1');
  await ctx.waitLog('zone-node-1', 'mesh status node=zone-node-1 state=1 readyPeers=3');
  await ctx.waitLog('zone-node-2', 'mesh status node=zone-node-2 state=1 readyPeers=3');
  recordVerdict(verdicts, 'ZW-G2');

  const clientPath = ctx.writeConfig('client', {
    shared,
    client: { gatewayEndpoint: gateway.streamEndpoint, opsEndpoint: ops.streamEndpoint, scenarios: 'ZW-A1' }
  });
  const mainClient = startScenarioClient(ctx, clientPath, 'main', 'dist/Client/main.js');
  await mainClient.waitFor('scenario ZW-B2 passed');
  // ZW-B7 completes the A->B->A round trip right where ZW-B2's flow ends.
  await mainClient.waitFor('scenario ZW-B7 passed');
  await mainClient.waitFor('scenario ZW-B5 passed');
  await mainClient.waitFor('scenario ZW-B6 passed');
  // Server-side halves of ZW-B6/ZW-B7 the client cannot see: the probes that
  // entered the stale bound route followed to the target owner (exactly once
  // for the one-way half), and the round trip re-entered the original node.
  await ctx.waitLog(sourceNode.nodeId, 'message-follow probe handled actor=player-a1 probe=zw-b6-request');
  await ctx.waitLog(sourceNode.nodeId, 'message-follow probe one-way handled actor=player-a1 probe=zw-b6-one-way');
  await ctx.waitLog(sourceNode.nodeId, `zone player entered zone=${layout.pair.sourceZoneId} player=player-a1 initial=false`);
  await mainClient.complete();
  ctx.assertLogCount(sourceNode.nodeId, 'message-follow probe one-way handled actor=player-a1 probe=zw-b6-one-way', 1);
  const mainOutput = mainClient.output();
  process.stdout.write(mainOutput);
  collectVerdicts(verdicts, mainOutput);
  const d1AnnouncementId = announcementIdFrom(mainOutput, 'd1');
  await ctx.waitLog(
    'zone-node-1',
    `fanout subscriber received announcement id=${d1AnnouncementId} topic=`
  );
  await ctx.waitLog(
    'zone-node-2',
    `fanout subscriber received announcement id=${d1AnnouncementId} topic=`
  );
  for (const node of layout.nodes) {
    for (const zoneId of node.zones) {
      await waitAnnouncementSpotLog(ctx, node.nodeId, zoneId, d1AnnouncementId);
    }
  }

  const extra = await zoneNodeConfig(ctx, shared, 'zone-node-3', 'extra', { disableBots: true, zoneCapacity: 0 });
  await ctx.start('zone-node-3', 'dist/Server/ZoneNode/main.js', ['--config', extra.path]);
  await ctx.waitLog('zone-node-3', 'topology=ready node=zone-node-3 zones=');
  await ctx.waitLog('zone-node-3', 'fanout subscriber=ready node=zone-node-3');
  const d2Client = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'D2'),
    'd2',
    'dist/Client/special.js'
  );
  await d2Client.complete();
  const d2Output = d2Client.output();
  process.stdout.write(d2Output);
  const d2AnnouncementId = announcementIdFrom(d2Output, 'd2');
  await ctx.waitLog(
    'zone-node-3',
    `fanout subscriber received announcement id=${d2AnnouncementId} topic=`
  );
  recordVerdict(verdicts, 'ZW-D2');

  // The common internals do not recreate an existing User Spot after a process
  // restart. Run application operations while their original owners are ready.
  const maintenance = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'E'),
    'maintenance'
  );
  await maintenance.complete();
  process.stdout.write(maintenance.output());
  collectVerdicts(verdicts, maintenance.output());

  // Bots are created during startup but remain paused until this signal. This
  // keeps the normal maintenance checks deterministic while using the same
  // owner processes for the bot scenario.
  fs.writeFileSync(botStartSignalPath, 'start\n', { mode: 0o600 });
  await ctx.waitLog('zone-node-1', 'topology=ready');
  await ctx.waitLog('zone-node-2', 'topology=ready');
  await ctx.waitLog('zone-node-1', 'mesh status node=zone-node-1 state=1');
  await ctx.waitLog('zone-node-2', 'mesh status node=zone-node-2 state=1');
  for (const name of ['zone-node-1', 'zone-node-2']) {
    await ctx.waitLog(name, 'bot spawned');
  }
  await waitForCrossOwnerBot(ctx, layout.nodes);
  const botLogs = ['zone-node-1', 'zone-node-2']
    .map((name) => fs.readFileSync(path.join(ctx.logDir, `${name}.log`), 'utf8'))
    .join('\n');
  const spawned = new Set([...botLogs.matchAll(/bot spawned bot=([^ ]+)/g)].map((match) => match[1]));
  if (spawned.size !== 8) throw new Error(`ZW-F1 expected 8 spawned bots, observed ${spawned.size}.`);
  recordVerdict(verdicts, 'ZW-F2');
  const bots = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'F'),
    'bots'
  );
  await bots.waitFor('scenario ZW-F4 passed');
  await bots.complete();
  process.stdout.write(bots.output());
  collectVerdicts(verdicts, bots.output());
  // ZW-F4 negative evidence covers the traffic the F client just drove through the push paths.
  const pushLogs = ['zone-node-1', 'zone-node-2']
    .map((name) => fs.readFileSync(path.join(ctx.logDir, `${name}.log`), 'utf8'))
    .join('\n');
  if (/No current session binding exists for actor 'bot-/.test(pushLogs)) {
    throw new Error('ZW-F4 attempted to push to an unbound bot actor.');
  }

  // The browser lane (dependency preparation, vite build, preview, Playwright start) finishes
  // before the transition client is armed: its ops session waits for pushes only, and the
  // stream session closes an application-idle connection after 30 s.
  const browser = await startSharedBrowser(ctx, gateway, ops, targetNode.nodeId);
  await waitForFile(browser.markerPath, 45_000);
  const transition = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'B4-C3'),
    'transition'
  );
  await transition.waitFor('scenario ZW-B4-C3 armed');
  await ctx.stop(targetNode.nodeId, 'SIGKILL');
  await browser.complete();
  await transition.waitFor('scenario ZW-B4 passed');
  await transition.waitFor('scenario ZW-C3 passed');
  await transition.waitFor('crash-boundary=Unavailable');
  await transition.complete();
  process.stdout.write(transition.output());
  collectVerdicts(verdicts, transition.output());
  const crashReplacementRid = await startReplacement(ctx, shared, targetNode.nodeId, 'target-after-failure');
  const crashRecreation = startScenarioClient(
    ctx,
    specialClientConfig(
      ctx,
      shared,
      gateway,
      ops,
      'G4',
      targetNode.nodeId
    ),
    'crash-recreation'
  );
  await crashRecreation.complete();
  process.stdout.write(crashRecreation.output());
  assertFreshReplacementProof(
    parseFreshActorProofs(crashRecreation.output(), 'G4'),
    targetNode.nodeId,
    crashReplacementRid
  );
  recordVerdict(verdicts, 'ZW-G4');
  const maintenanceArm = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'E5-arm', targetNode.nodeId),
    'maintenance-arm'
  );
  await maintenanceArm.complete();
  const maintenanceRestore = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'E5', targetNode.nodeId),
    'maintenance-restore'
  );
  await maintenanceRestore.waitFor('scenario ZW-E5 restore armed');
  await ctx.stop('target-after-failure', 'SIGKILL');
  await maintenanceRestore.waitFor('scenario ZW-E5 replacement waiting');
  await startReplacement(ctx, shared, targetNode.nodeId, 'target-after-maintenance');
  await ctx.waitLog('target-after-maintenance', `maintenance restored node=${targetNode.nodeId} enabled=true`);
  await maintenanceRestore.complete();
  process.stdout.write(maintenanceRestore.output());
  collectVerdicts(verdicts, maintenanceRestore.output());

  await ctx.stop('target-after-maintenance', 'SIGTERM');
  const normalReplacementRid = await startReplacement(ctx, shared, targetNode.nodeId, 'target-after-stop');
  const normalRecreation = startScenarioClient(
    ctx,
    specialClientConfig(
      ctx,
      shared,
      gateway,
      ops,
      'G3',
      targetNode.nodeId
    ),
    'normal-recreation'
  );
  await normalRecreation.complete();
  process.stdout.write(normalRecreation.output());
  assertFreshReplacementProof(
    parseFreshActorProofs(normalRecreation.output(), 'G3'),
    targetNode.nodeId,
    normalReplacementRid
  );
  recordVerdict(verdicts, 'ZW-G3');

  await ctx.stop('target-after-stop', 'SIGTERM');
  recordVerdict(verdicts, 'ZW-G5');
  const c2 = startScenarioClient(
    ctx,
    specialClientConfig(ctx, shared, gateway, ops, 'C2', sourceNode.nodeId),
    'graceful-disconnect'
  );
  await c2.waitFor('scenario ZW-C2 armed');
  await ctx.stop(sourceNode.nodeId, 'SIGTERM');
  await c2.complete();
  process.stdout.write(c2.output());
  collectVerdicts(verdicts, c2.output());
  assertCompleteVerdicts(verdicts);
  console.log('topology=ready');
  console.log('zoneworld-transfer=completed');
  console.log('zoneworld-border-sync=completed');
  console.log('zoneworld-ops-observe=completed');
  console.log('zoneworld-ops-announce=completed');
  console.log('zoneworld-ops-maintenance=completed');
  console.log('zoneworld=completed');
  console.log('PASS ZoneWorld');
}

async function zoneNodeConfig(ctx, shared, nodeId, name, overrides = {}) {
  const value = {
    shared,
    zoneNode: {
      nodeId,
      spotRouterEndpoint: `tcp://127.0.0.1:${await ctx.port()}`,
      zoneCapacity: zoneNodeCapacities.get(nodeId) ?? 0,
      ...overrides
    }
  };
  return { value, path: ctx.writeConfig(name, value) };
}

function specialClientConfig(ctx, shared, gateway, ops, scenarios, targetNodeId) {
  return ctx.writeConfig(`client-${scenarios.toLowerCase().replaceAll(/[^a-z0-9]+/g, '-')}`, {
    shared,
    client: {
      gatewayEndpoint: gateway.streamEndpoint,
      opsEndpoint: ops.streamEndpoint,
      scenarios,
      ...(targetNodeId === undefined ? {} : { targetNodeId })
    }
  });
}

function startScenarioClient(ctx, configPath, name, relativeExecutable = 'dist/Client/special.js') {
  const executable = path.join(ctx.sampleRoot, relativeExecutable);
  const state = ctx.startCommand(`client-${name}`, process.execPath, [executable, '--config', configPath], {
    cwd: ctx.sampleRoot,
    expectedStop: true
  });
  const { child } = state;
  let output = '';
  child.stdout.on('data', (chunk) => { output += chunk.toString(); });
  child.stderr.on('data', (chunk) => { output += chunk.toString(); });
  const complete = async () => {
    const status = await state.exited;
    if (state.error) throw state.error;
    if (status !== 0) throw new Error(`ZoneWorld ${name} client exited with ${status}.\n${output}`);
  };
  return {
    async waitFor(marker) {
      const deadline = Date.now() + 60_000;
      while (!output.includes(marker)) {
        if (state.closed) await complete();
        if (Date.now() >= deadline) throw new Error(`Timed out waiting for '${marker}'.\n${output}`);
        await delay(50);
      }
    },
    complete,
    output: () => output,
    isRunning: () => child.exitCode === null && child.signalCode === null
  };
}

// Every restart uses the replacement configuration: the same NodeId, no zones and a new RID.
// Returns the RID that Ops receives from the new process.
async function startReplacement(ctx, shared, nodeId, name) {
  // A late report of an earlier process can still arrive, so every RID reported so far is excluded.
  const earlierNodeRids = new Set(reportedNodeRids(ctx, nodeId));
  const config = await zoneNodeConfig(ctx, shared, nodeId, name, {
    disableBots: true,
    allowEmptyZoneSet: true
  });
  await ctx.start(name, 'dist/Server/ZoneNode/main.js', ['--config', config.path]);
  await waitForExactLogLine(ctx, name, `topology=ready node=${nodeId} zones=`);
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    const nodeRid = reportedNodeRids(ctx, nodeId).find((rid) => !earlierNodeRids.has(rid));
    if (nodeRid !== undefined) return nodeRid;
    await delay(50);
  }
  throw new Error(`Ops did not receive a new RID for replacement '${nodeId}'.`);
}

function reportedNodeRids(ctx, nodeId) {
  const log = fs.readFileSync(path.join(ctx.logDir, 'ops.log'), 'utf8');
  // The last line can still be in the middle of a write; read only lines that end with a newline.
  return [...log.matchAll(/^node status received node=(\S+) rid=(\S+)\r?\n/gm)]
    .filter((match) => match[1] === nodeId)
    .map((match) => match[2]);
}

function collectVerdicts(verdicts, output) {
  for (const match of output.matchAll(/scenario (ZW-[A-G][1-7]) passed/g)) {
    recordVerdict(verdicts, match[1]);
  }
}

function recordVerdict(verdicts, scenarioId) {
  if (!requiredScenarioIds.includes(scenarioId)) {
    throw new Error(`Unknown ZoneWorld scenario verdict '${scenarioId}'.`);
  }
  if (verdicts.has(scenarioId)) return;
  verdicts.add(scenarioId);
  console.log(`verdict ${scenarioId}=passed`);
}

function assertCompleteVerdicts(verdicts) {
  const missing = requiredScenarioIds.filter((scenarioId) => !verdicts.has(scenarioId));
  if (missing.length > 0) {
    throw new Error(`ZoneWorld completion is missing per-ID verdicts: ${missing.join(', ')}.`);
  }
}

function announcementIdFrom(output, scenario) {
  const match = output.match(new RegExp(`^${scenario} announcementId=(.+)$`, 'm'));
  if (match === null || match[1].trim() === '') {
    throw new Error('ZW-' + scenario.toUpperCase() + ' did not print its announcement id.');
  }
  return match[1].trim();
}

async function waitAnnouncementSpotLog(ctx, nodeId, zoneId, announcementId) {
  const marker = `zone spot announcement delivered zone=${zoneId} id=${announcementId}`;
  await ctx.waitLog(nodeId, marker);
  const logPath = path.join(ctx.logDir, `${nodeId}.log`);
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    const lines = fs.existsSync(logPath) ? fs.readFileSync(logPath, 'utf8').split(/\r?\n/) : [];
    const matched = lines.some(
      (line) => line === marker || line.endsWith(` ${marker}`) || line.includes(`${marker} `)
    );
    if (matched) return;
    await delay(100);
  }
  throw new Error(`Timed out waiting for ${nodeId} exact log marker '${marker}'.`);
}

function parseOpsProbe(output) {
  const match = output.match(/^ops-probe=(\{.+\})$/m);
  if (match === null) throw new Error(`ZoneWorld Ops probe output was missing.\n${output}`);
  return JSON.parse(match[1]);
}

function parseOpsLayout(output) {
  const match = output.match(/^ops-layout=(\[.+\])$/m);
  if (match === null) throw new Error(`ZoneWorld initial Ops layout output was missing.\n${output}`);
  return JSON.parse(match[1]);
}

function parseFreshActorProofs(output, expectedScenario) {
  const proofs = [...output.matchAll(/^fresh-actor-proof=(\{.+\})$/gm)]
    .map((match) => JSON.parse(match[1]));
  const matching = proofs.filter((candidate) => candidate.scenario === expectedScenario);
  if (matching.length === 0) {
    throw new Error(`ZoneWorld ${expectedScenario} fresh Actor proofs were missing.\n${output}`);
  }
  return matching;
}

function assertFreshReplacementProof(proofs, expectedNodeId, replacementNodeRid) {
  const canonical = /^zn-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
  const proof = proofs.find((candidate) => candidate.nodeId === expectedNodeId
    && canonical.test(candidate.nodeRid)
    && candidate.nodeRid === replacementNodeRid
    && /^[1-9][0-9]*$/.test(candidate.objectGeneration));
  if (proof === undefined) {
    throw new Error(
      `Replacement '${expectedNodeId}' did not accept a fresh Actor on a new RID: ${JSON.stringify(proofs)}.`
    );
  }
}

function assertZoneLayout(layout) {
  if (!Array.isArray(layout.nodes) || layout.nodes.length !== 2) {
    throw new Error('Ops probe must report exactly two ZoneNodes.');
  }
  const zones = layout.nodes.flatMap((node) => node.zones);
  if (layout.nodes.some((node) => node.zones.length !== zoneNodeCapacities.get(node.nodeId)) || zones.length !== logicalZoneIds.length || new Set(zones).size !== logicalZoneIds.length || logicalZoneIds.some((zone) => !zones.includes(zone))) {
    throw new Error(`Zone Spot capacity 1/3 did not produce the declared layout: ${JSON.stringify(layout.nodes)}.`);
  }
  if (layout.pair?.error !== null || layout.pair.sourceZoneId === layout.pair.targetZoneId) {
    throw new Error(`Ops probe did not return a valid cross-owner boundary: ${JSON.stringify(layout.pair)}.`);
  }
}

function assertGeneratedRoutingIds(source, target) {
  const canonical = /^zn-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
  if (!canonical.test(source) || !canonical.test(target)) {
    throw new Error(`ZW-G1 observed non-canonical ZoneNode RIDs '${source}' and '${target}'.`);
  }
  if (source === target) throw new Error(`ZW-G1 observed the same RID for both ZoneNodes: '${source}'.`);
}

async function waitForCrossOwnerBot(ctx, nodes) {
  const ownerByZone = new Map(nodes.flatMap((node) => node.zones.map((zoneId) => [zoneId, node.nodeId])));
  const { botRoutes } = await import('../dist/Server/ZoneNode/Domain/bot-patrol.js');
  const { zoneOf, ZoneWorldSpec } = await import('../dist/Shared/spec.js');
  const route = botRoutes.find((bot) => {
    if (bot.dirX === 0) return false;
    const targetZone = zoneOf(bot.dirX > 0 ? ZoneWorldSpec.zoneSplit : ZoneWorldSpec.zoneSplit - 1, bot.y);
    return ownerByZone.get(bot.zoneId) !== ownerByZone.get(targetZone);
  });
  if (route === undefined) throw new Error('Ops layout has no cross-owner X boundary.');
  const targetZone = zoneOf(route.dirX > 0 ? ZoneWorldSpec.zoneSplit : ZoneWorldSpec.zoneSplit - 1, route.y);
  const targetNode = ownerByZone.get(targetZone);
  const deadline = Date.now() + 60_000;
  while (Date.now() < deadline) {
    const log = path.join(ctx.logDir, `${targetNode}.log`);
    if (fs.existsSync(log) && fs.readFileSync(log, 'utf8').includes(
      `zone player entered zone=${targetZone} player=${route.playerId} initial=false`
    )) return;
    await delay(50);
  }
  throw new Error('ZW-F2 did not observe a bot crossing an Ops-discovered owner boundary.');
}

async function startSharedBrowser(ctx, gateway, ops, lifecycleNodeId) {
  const packagedBrowserRoot = path.join(ctx.sampleRoot, 'Browser');
  const packagedBrowser = ctx.nodeRoot === ctx.sampleRoot && fs.existsSync(packagedBrowserRoot);
  const browserRoot = packagedBrowser
    ? packagedBrowserRoot
    : path.resolve(ctx.nodeRoot, '../shared_sample/zoneworld/client');
  const browserToolsRoot = packagedBrowser ? ctx.sampleRoot : browserRoot;
  const browserEnv = hostEnvironment(packagedBrowser ? {} : {
    PLAYWRIGHT_BROWSERS_PATH: path.join(browserRoot, '.cache', 'ms-playwright')
  });
  const viteCli = path.join(browserToolsRoot, 'node_modules', 'vite', 'bin', 'vite.js');
  const playwrightCli = path.join(browserToolsRoot, 'node_modules', 'playwright', 'cli.js');
  const outputDirectory = path.join(ctx.workDir, 'zoneworld-browser-dist');
  const previewPort = await ctx.port();
  const markerPath = path.join(ctx.runDir, 'browser-lifecycle-armed');
  const playwrightConfig = path.join(ctx.runDir, 'zoneworld-playwright.live.mjs');
  if (!packagedBrowser) {
    await ctx.runCommand('npm', ['run', 'prepare:browser'], {
      cwd: browserRoot,
      env: browserEnv
    });
  }
  await ctx.runCommand(process.execPath, [viteCli, 'build', '--outDir', outputDirectory], {
    cwd: browserRoot,
    env: browserEnv
  });
  fs.writeFileSync(
    path.join(outputDirectory, 'config.json'),
    `${JSON.stringify({ gateway: gateway.streamEndpoint, ops: ops.streamEndpoint })}\n`,
    { mode: 0o600 }
  );
  fs.writeFileSync(playwrightConfig, `export default ${JSON.stringify({
    testDir: path.join(browserRoot, 'tests/live'),
    timeout: 45_000,
    workers: 1,
    use: { baseURL: `http://127.0.0.1:${previewPort}`, headless: true },
    metadata: { lifecycleMarker: markerPath, lifecycleNodeId }
  })}\n`, { mode: 0o600 });
  ctx.startCommand(
    'shared-browser-preview',
    process.execPath,
    [viteCli, 'preview', '--host', '127.0.0.1', '--port', String(previewPort), '--outDir', outputDirectory],
    { cwd: browserRoot, env: browserEnv }
  );
  await ctx.waitTcp(`tcp://127.0.0.1:${previewPort}`);
  const playwright = ctx.startCommand(
    'shared-browser-playwright',
    process.execPath,
    [playwrightCli, 'test', '--config', playwrightConfig],
    { cwd: browserRoot, env: browserEnv, expectedStop: true }
  );
  return {
    markerPath,
    async complete() {
      const status = await playwright.exited;
      if (status !== 0) throw new Error(`Shared ZoneWorld browser lane exited with ${status}.`);
      console.log('shared-browser=completed');
    }
  };
}

async function waitForFile(target, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (!fs.existsSync(target)) {
    if (Date.now() >= deadline) throw new Error(`Timed out waiting for '${target}'.`);
    await delay(50);
  }
}

async function waitForExactLogLine(ctx, name, expected) {
  const target = path.join(ctx.logDir, `${name}.log`);
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    if (fs.existsSync(target)) {
      const lines = fs.readFileSync(target, 'utf8').split(/\r?\n/);
      if (lines.includes(expected)) return;
    }
    await delay(50);
  }
  throw new Error(`Timed out waiting for exact ${name} log line '${expected}'.`);
}
