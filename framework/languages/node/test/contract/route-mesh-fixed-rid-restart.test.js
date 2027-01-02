'use strict';

const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const { randomInt, randomUUID } = require('node:crypto');
const { readFileSync } = require('node:fs');
const { setTimeout: delay } = require('node:timers/promises');
const test = require('node:test');
const { repeatCount } = require('../helpers/repeat-count');
const { BindResult } = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  fixedRidHostClock,
  waitForNextHostOwnerRecovery
} = require('../helpers/fixed-rid-host-clock');
const { laterStore } = require('./helpers/later-store');
const telemetry = require('./helpers/telemetry-log-capture');
const { etcdFixture } = require('./helpers/etcd-fixture');
const {
  ZLinkAutoConnectReconciler
} = require('../../packages/framework/dist/runtime/locations/auto-connect-reconciler');

const FIRST_NON_PRIVILEGED_PORT = 1024;
// IANA dynamic/private port range: https://www.iana.org/assignments/service-names-port-numbers/
const IANA_DYNAMIC_PORT_START = 49152;
/** Isolation timeout (TTL + 30 s) + fencing margin (1.1 s) - TTL, in steps shorter than the TTL. */
const RELEASE_WAIT_STEPS = 4;
const RELEASE_WAIT_STEP_MS = 31_100 / RELEASE_WAIT_STEPS;

class Notice {
  constructor(value) {
    this.value = value;
  }
}

class Ping extends Notice {}

async function waitFor(predicate, message) {
  const deadline = Date.now() + 4000;
  while (!predicate()) {
    if (Date.now() >= deadline) assert.fail(typeof message === 'function' ? message() : message);
    await delay(5);
  }
}

test('RouteMesh recovery retains only peers absent from the live descriptor scan', async () => {
  const local = {
    autoConnectType: framework.ZLinkLocationAutoConnectType.RouteMesh,
    meshName: 'fixed-rid-restart',
    role: framework.ZLinkLocationRole.Router,
    nodeRid: 'game',
    endpoint: 'tcp://127.0.0.1:5001'
  };
  const shared = { ...local, nodeRid: 'shared', endpoint: 'tcp://127.0.0.1:5002' };
  const absent = { ...local, nodeRid: 'standby', endpoint: 'tcp://127.0.0.1:5003' };
  let rows = [
    { ...shared, generation: 7n, ownerId: 'previous-owner', draining: false },
    { ...absent, generation: 3n, ownerId: 'other-owner', draining: false }
  ];
  let failed = false;
  let expected;
  let disconnected;
  const connected = [];
  const reconciler = new ZLinkAutoConnectReconciler({
    local,
    peerResolver: {
      async listLivePeers() {
        if (failed) throw new Error('Store unavailable');
        return rows;
      }
    },
    executor: {
      onDisconnected(handler) {
        disconnected = handler;
      },
      connect(target) {
        connected.push(target.lifecycleGeneration);
        return true;
      },
      disconnect() {},
      expectPeers(targets) {
        expected = targets.map(({ nodeRid, lifecycleGeneration }) => [
          nodeRid,
          lifecycleGeneration
        ]);
      }
    }
  });
  await reconciler.tick();
  failed = true;
  await reconciler.tick();
  assert.equal(reconciler.storeFailed, true);
  disconnected(shared.endpoint);
  connected.length = 0;

  failed = false;
  rows = [{ ...shared, generation: 5n, ownerId: 'replacement-owner', draining: false }];
  await reconciler.tick();
  assert.deepEqual(
    { expected, connected },
    {
      expected: [
        ['standby', 3n],
        ['shared', 5n]
      ],
      connected: [5n]
    }
  );
});

test(
  'RouteMesh follows each descriptor published for a restarted fixed RID',
  { timeout: 120000 },
  async (t) => {
    const clock = fixedRidHostClock(t);
    const useEtcd = process.env.ZLINK_NODE_FIXED_RID_ETCD === '1';
    const etcd = useEtcd
      ? await etcdFixture(t, { namespacePrefix: 'fixed-rid', clockMs: BigInt(Date.now()) })
      : undefined;
    if (useEtcd && etcd === undefined) return;
    const inMemory = createEmptyInMemoryLocationStoreForTesting();
    let elapsedMs = 0;
    const writtenAt = new Map();
    const openStore = () =>
      laterStore(
        etcd !== undefined ? etcd.createLocation() : inMemory,
        () => elapsedMs,
        writtenAt
      );
    let game;
    /** The descriptor of the stopped host is still there, so its successor waits. */
    async function passReleaseWait(host) {
      for (let step = 0; step < RELEASE_WAIT_STEPS; step++) {
        assert.equal(host.status.state, framework.ZLinkFrameworkRuntimeState.Preparing);
        clock.advance(RELEASE_WAIT_STEP_MS);
        elapsedMs += RELEASE_WAIT_STEP_MS;
        assert.equal(await game.host.locationOwner.currentRuntime.renewOwnerLeaseOnce(), true);
        const recovery = waitForNextHostOwnerRecovery(host);
        assert.equal(await host.locationOwner.currentRuntime.renewOwnerLeaseOnce(), true);
        await recovery;
      }
    }
    const mesh = 'fixed-rid-restart';
    async function start(rid, bind, restarted = false) {
      const notices = [];
      const NoticeHandler = class Notice {
        handle(message) {
          notices.push(message.value);
        }
      };
      const PingHandler = class Ping {
        handle(message) {
          return { value: message.value };
        }
      };
      const registration = framework.createFrameworkRegistrationWithBuilder((builder) => {
        builder.addLocationStore(openStore());
        builder.configureLocations().ownerLeaseFencingMarginMs(1_100).pollingIntervalMs(20);
        builder.configureDispatch().messageFlow('normal');
        const route = builder.addRouteMesh(mesh).listen(bind).routingId(rid);
        route.addRouteSendHandler(NoticeHandler);
        route.addRouteRequestHandler(PingHandler);
      });
      const host = new framework.ZLinkFrameworkRuntimeHost({
        registration,
        providerResolver: { resolve: (type) => new type() }
      });
      try {
        await host.start();
        if (restarted) await passReleaseWait(host);
        const node = host.requireMeshNode(undefined);
        assert.equal(host.status.state, framework.ZLinkFrameworkRuntimeState.Serving);
        return {
          host,
          node,
          notices,
          client: new framework.DefaultZLinkRouteClient(
            registration,
            host.routeTransport,
            host.spotRouterChannelIdForMesh
          )
        };
      } catch (error) {
        await host.stop();
        throw error;
      }
    }
    let shared;
    try {
      const ephemeralStart =
        process.platform === 'linux'
          ? Number(
              readFileSync('/proc/sys/net/ipv4/ip_local_port_range', 'utf8').trim().split(/\s+/)[0]
            )
          : IANA_DYNAMIC_PORT_START;
      const portCount = ephemeralStart - FIRST_NON_PRIVILEGED_PORT;
      assert.ok(portCount > 0, 'no non-privileged port below the ephemeral range');
      const firstPort = randomInt(portCount);
      let bind;
      game = await start('game', 'tcp://127.0.0.1:0');
      for (let offset = 0; offset < portCount; offset++) {
        bind = `tcp://127.0.0.1:${FIRST_NON_PRIVILEGED_PORT + ((firstPort + offset) % portCount)}`;
        try {
          shared = await start('shared', bind);
          break;
        } catch (error) {
          if (error.code !== BindResult.AddrInUse) throw error;
        }
      }
      assert.ok(shared, 'no available port outside the ephemeral range');
      const descriptorStore = game.host.locationOwner.currentStores.locationStore;
      let previous;
      const restarts = repeatCount(12);
      for (let iteration = 0; iteration <= restarts; iteration++) {
        if (iteration > 0) shared = await start('shared', bind, true);
        const generation = shared.node.status().lifecycleGeneration;
        assert.notEqual(generation, previous);
        previous = generation;

        const descriptors = (await descriptorStore.listMeshNodes(mesh)).items;
        assert.equal(descriptors.length, 2);
        const published = descriptors.find(({ rid }) => String(rid) === 'shared');
        assert.equal(published.lifecycleGeneration, generation);
        assert.equal(published.endpoint, shared.node.status().localEndpoint);
        const owner = await descriptorStore.readOwnerLease(published.ownerId);
        assert.equal(owner.kind, 'found');
        assert.equal(owner.token.leaseGeneration, published.leaseGeneration);

        await waitFor(
          () =>
            game.node.observePeerRoute('shared').expectation?.lifecycleGeneration === generation,
          () =>
            `restart ${iteration}: game expected ${game.node.observePeerRoute('shared').expectation?.lifecycleGeneration}, Store published ${generation}`
        );
        const startedAdmissionWait = Date.now();
        const readinessBudget = framework.DEFAULT_REQUEST_TIMEOUT_MS;
        const readinessDeadline = BigInt(startedAdmissionWait + readinessBudget);
        const readinessSignal = AbortSignal.timeout(readinessBudget);
        await Promise.all([
          game.node.waitForPeerRoute('shared', generation, readinessDeadline, readinessSignal),
          shared.node.waitForPeerRoute(
            'game',
            game.node.status().lifecycleGeneration,
            readinessDeadline,
            readinessSignal
          )
        ]);
        const admissionMs = Date.now() - startedAdmissionWait;
        for (const [source, destination, rid] of [
          [game, shared, 'shared'],
          [shared, game, 'game']
        ]) {
          const value = `${iteration}:${rid}`;
          await source.client.sendToNode(mesh, rid, new Notice(value)).submit();
          assert.deepEqual(
            await source.client.requestToNode(mesh, rid, new Ping(value)).timeout(1000).submit(),
            { value }
          );
          await waitFor(
            () => destination.notices.includes(value),
            `restart ${iteration}: received ${value}`
          );
        }
        t.diagnostic(
          `restart ${iteration}: descriptor rows=${descriptors.length}, owner=${published.ownerId}, expected=${generation}, ADMIT wait=${admissionMs}ms, both send/request OK`
        );
        await shared.host.stop();
        shared = undefined;
        assert.equal((await descriptorStore.readOwnerLease(published.ownerId)).kind, 'missing');
      }
      await telemetry.observed();
    } finally {
      await shared?.host.stop();
      await game?.host.stop();
    }
  }
);
