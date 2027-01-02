// SPDX-License-Identifier: Elastic-2.0
'use strict';

require('reflect-metadata');
const { createEmptyInMemoryLocationStoreForTesting } = require('./fixtures/in-memory-location-store');
const assert = require('node:assert/strict');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const framework = require('../../packages/framework/dist');
const internal = require('../../packages/framework/dist/internal');
const nest = require('../../packages/nestjs/dist');

async function until(predicate, what) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const value = await predicate();
    if (value) return value;
    await wait(10);
  }
  assert.fail(`${typeof what === 'function' ? what() : what} did not happen within 10 seconds.`);
}

test(
  'two real hosts keep admitted traffic and restore target selection after descriptor reappearance',
  { timeout: 30_000 },
  async (t) => {
    const mesh = `node-1716-${process.pid}`;
    const provider = createEmptyInMemoryLocationStoreForTesting();
    const entered = deferred();
    const release = deferred();
    class Ask {}
    class AskHandler {
      async handle() {
        entered.resolve();
        await release.promise;
        return { answer: 42 };
      }
    }
    Injectable()(AskHandler);
    const apps = [];
    t.after(async () => {
      release.resolve();
      for (const app of apps.reverse()) await app.close();
    });

    async function start(
      rid,
      role,
      endpoint = 'tcp://127.0.0.1:0',
      lease = { renewIntervalMs: 100, ttlMs: 5_000, fencingMarginMs: 1_100, renewTimeoutMs: 500 }
    ) {
      const builder = nest.zlinkFramework().addLocationStore(provider);
      builder
        .configureLocations()
        .pollingIntervalMs(20)
        .ownerLeaseRenewIntervalMs(lease.renewIntervalMs)
        .ownerLeaseTtlMs(lease.ttlMs)
        .ownerLeaseFencingMarginMs(lease.fencingMarginMs)
        .ownerLeaseRenewTimeoutMs(lease.renewTimeoutMs);
      const route = builder.addRouteMesh(mesh).listen(endpoint).routingId(rid);
      const channel = route.channel('work').server();
      channel.addRequestHandler('Ask', AskHandler);
      const options = builder.build();
      const registration = internal.createFrameworkRegistration(options);
      class App {}
      Module({
        imports: [nest.ZLinkModule.forRoot(options)],
        providers: role === 'server' ? [AskHandler] : []
      })(App);
      const app = await NestFactory.createApplicationContext(App, {
        logger: false,
        abortOnError: false
      });
      apps.push(app);
      const host = app.get(nest.ZLINK_FRAMEWORK_RUNTIME);
      await until(() => host.status.isReady, `${rid} readiness`);
      return { app, host, registration };
    }

    const server = await start('node-1716-server', 'server');
    const client = await start('node-1716-client', 'client');
    const serverNode = server.host.spotNodeRuntime.meshNode(mesh);
    const clientNode = client.host.spotNodeRuntime.meshNode(mesh);
    const serverSpotNodeRuntime = server.host.spotNodeRuntime;
    await until(
      () =>
        serverNode
          .peers()
          .some(
            (peer) =>
              String(peer.routingId) === 'node-1716-client' &&
              peer.state === internal.MeshPeerRuntimeState.Serving
          ) &&
        clientNode
          .peers()
          .some(
            (peer) =>
              String(peer.routingId) === 'node-1716-server' &&
              peer.state === internal.MeshPeerRuntimeState.Serving
          ),
      () =>
        `both MeshNodes becoming Ready (${JSON.stringify({ server: serverNode.peers().map((peer) => ({ rid: String(peer.routingId), state: peer.state })), client: clientNode.peers().map((peer) => ({ rid: String(peer.routingId), state: peer.state })) })})`
    );
    await until(
      () => clientNode.runtime.topology.selectChannel('work'),
      'client selecting the server target'
    );

    const visibility = [server, client].map(({ host }, index) => {
      const locationStore = host.locationOwner.currentRuntime.stores.locationStore;
      const listMeshNodes = locationStore.listMeshNodes.bind(locationStore);
      let hidden = false;
      let failing = false;
      const omittedRid = index === 0 ? 'node-1716-client' : 'node-1716-server';
      locationStore.listMeshNodes = async (...args) => {
        if (failing) throw new Error('simulated Location Store outage');
        const result = await listMeshNodes(...args);
        return hidden
          ? { ...result, items: result.items.filter((row) => String(row.rid) !== omittedRid) }
          : result;
      };
      return {
        setHidden: (value) => {
          hidden = value;
        },
        setFailing: (value) => {
          failing = value;
        }
      };
    });

    const channels = new internal.DefaultZLinkRouteClient(
      client.registration,
      client.host.routeTransport,
      client.host.spotRouterChannelIdForMesh
    );
    const pending = channels
      .requestToChannel('work', Object.assign(new Ask(), { value: 7 }))
      .timeout(5_000)
      .submit()
      .catch((error) => {
        throw new Error('initial client request failed', { cause: error });
      });
    await entered.promise;
    const serverConnection = serverNode
      .peers()
      .find((peer) => String(peer.routingId) === 'node-1716-client').connectionIntentId;
    const clientConnection = clientNode
      .peers()
      .find((peer) => String(peer.routingId) === 'node-1716-server').connectionIntentId;
    const serverEndpoint = serverNode.status().localEndpoint;
    visibility.forEach((item) => item.setHidden(true));
    await until(
      () => clientNode.runtime.topology.selectChannel('work') === undefined,
      'client topology excluding the descriptor-less new target'
    );
    release.resolve();
    assert.deepEqual(await pending, { answer: 42 });

    visibility.forEach((item) => item.setHidden(false));
    await until(
      () => clientNode.runtime.topology.selectChannel('work') !== undefined,
      'client topology restoring target eligibility'
    );
    assert.equal(
      serverNode.peers().find((peer) => String(peer.routingId) === 'node-1716-client')
        .connectionIntentId,
      serverConnection
    );
    assert.equal(
      clientNode.peers().find((peer) => String(peer.routingId) === 'node-1716-server')
        .connectionIntentId,
      clientConnection
    );
    const restored = await channels
      .requestToChannel('work', Object.assign(new Ask(), { value: 8 }))
      .timeout(5_000)
      .submit()
      .catch((error) => {
        throw new Error('restored client request failed', { cause: error });
      });
    assert.deepEqual(restored, { answer: 42 });

    visibility[1].setFailing(true);
    await until(
      () => client.host.spotNodeRuntime.autoConnectLoops[0].reconciler.storeFailed,
      'client observing the Location Store failure'
    );
    assert.ok(clientNode.runtime.topology.selectChannel('work'));
    assert.equal(
      clientNode.peers().find((peer) => String(peer.routingId) === 'node-1716-server')
        .connectionIntentId,
      clientConnection
    );
    visibility[1].setFailing(false);
    await until(
      () =>
        !client.host.spotNodeRuntime.autoConnectLoops[0].reconciler.storeFailed &&
        clientNode.runtime.topology.selectChannel('work') !== undefined,
      'client completing a Location Store recovery scan'
    );
    assert.equal(
      clientNode.peers().find((peer) => String(peer.routingId) === 'node-1716-server')
        .connectionIntentId,
      clientConnection
    );

    visibility.forEach((item) => item.setHidden(true));
    await until(
      () => clientNode.runtime.topology.selectChannel('work') === undefined,
      'target candidate removal before shutdown'
    );
    clientNode.removePeerConnection(clientConnection);
    await until(
      () => clientNode.hasPeerRouteOrConnectionIntent('node-1716-server', serverEndpoint) === false,
      'immediate explicit peer removal'
    );
    await wait(250);
    assert.equal(
      clientNode.hasPeerRouteOrConnectionIntent('node-1716-server', serverEndpoint),
      false
    );
    clientNode.expectPeer({
      nodeRoutingId: 'node-1716-server',
      endpoint: serverEndpoint,
      securityIdentity: 'default',
      lifecycleGeneration: serverNode.status().lifecycleGeneration
    });
    const manualConnection = await clientNode.connectPeer({
      endpoint: serverEndpoint,
      expectedRid: 'node-1716-server',
      expectedSecurityIdentity: 'default',
      expectedLifecycleGeneration: serverNode.status().lifecycleGeneration
    });
    await until(
      () =>
        clientNode
          .peers()
          .some(
            (peer) =>
              String(peer.routingId) === 'node-1716-server' &&
              peer.connectionIntentId === manualConnection &&
              peer.state === internal.MeshPeerRuntimeState.Serving
          ),
      'manually connected MeshNode admission'
    );
    visibility.forEach((item) => item.setHidden(false));
    await until(
      () => clientNode.runtime.topology.selectChannel('work') !== undefined,
      'manual peer candidate after descriptor restoration'
    );
    visibility[1].setFailing(true);
    await until(
      () => client.host.spotNodeRuntime.autoConnectLoops[0].reconciler.storeFailed,
      'manual peer observing the Location Store failure'
    );
    assert.ok(clientNode.runtime.topology.selectChannel('work'));
    assert.equal(
      clientNode.peers().find((peer) => String(peer.routingId) === 'node-1716-server')
        .connectionIntentId,
      manualConnection
    );
    visibility[1].setFailing(false);
    await client.host.spotNodeRuntime.autoConnectLoops[0].requestPeerReconcile(
      mesh,
      'node-1716-server'
    );
    assert.equal(
      client.host.spotNodeRuntime.autoConnectLoops[0].reconciler.storeFailed,
      false,
      'the explicit recovery reconcile must finish the full Store scan'
    );
    const replacement = await start('node-1716-server-replacement', 'server');
    const replacementNode = replacement.host.spotNodeRuntime.meshNode(mesh);
    await until(
      () =>
        clientNode
          .peers()
          .some(
            (peer) =>
              String(peer.routingId) === 'node-1716-server-replacement' &&
              peer.state === internal.MeshPeerRuntimeState.Serving
          ),
      'new RID descriptor being admitted while the existing peer remains admitted'
    );
    assert.equal(
      clientNode.peers().find((peer) => String(peer.routingId) === 'node-1716-server')
        .connectionIntentId,
      manualConnection
    );
    assert.notEqual(replacementNode.status().localEndpoint, serverEndpoint);
    const replacementEndpoint = replacementNode.status().localEndpoint;
    const replacementIntent = clientNode
      .peers()
      .find((peer) => String(peer.routingId) === 'node-1716-server-replacement').connectionIntentId;
    await replacement.app.close();
    apps.splice(apps.indexOf(replacement.app), 1);
    assert.notEqual(replacementIntent, undefined);
    assert.equal(
      clientNode.hasPeerRouteOrConnectionIntent(
        'node-1716-server-replacement',
        replacementEndpoint
      ),
      true,
      'the prior same-RID intent must still be present as the moved descriptor arrives'
    );
    const movedReplacement = await start('node-1716-server-replacement', 'server');
    const movedReplacementNode = movedReplacement.host.spotNodeRuntime.meshNode(mesh);
    await until(
      () =>
        clientNode
          .peers()
          .some(
            (peer) =>
              String(peer.routingId) === 'node-1716-server-replacement' &&
              peer.endpoint === movedReplacementNode.status().localEndpoint &&
              peer.state === internal.MeshPeerRuntimeState.Serving
          ),
      'same RID replacement route being admitted at its moved endpoint'
    );
    assert.notEqual(movedReplacementNode.status().localEndpoint, replacementEndpoint);
    const selectedMovedPeer = clientNode.runtime.topology.selectChannel(
      'work',
      (peer) => peer.descriptor.nodeRoutingId === 'node-1716-server-replacement'
    );
    assert.equal(
      selectedMovedPeer.descriptor.advertisedEndpoint,
      movedReplacementNode.status().localEndpoint,
      'selection must use the moved endpoint for the same RID'
    );
    await movedReplacement.app.close();
    apps.splice(apps.indexOf(movedReplacement.app), 1);
    await until(
      () =>
        clientNode.hasPeerRouteOrConnectionIntent(
          'node-1716-server-replacement',
          movedReplacementNode.status().localEndpoint
        ) === false,
      'same RID moved endpoint route removal after shutdown'
    );
    visibility[1].setHidden(true);
    await until(
      () =>
        !client.host.spotNodeRuntime.locationAutoConnect.requestSources.isTargetCandidateEligible(
          mesh,
          'node-1716-server',
          serverNode.status().lifecycleGeneration
        ),
      'manual peer candidate becoming invalid after descriptor removal'
    );
    visibility[1].setFailing(false);
    clientNode.removePeerConnection(manualConnection);
    await until(
      () =>
        client.host.spotNodeRuntime.locationAutoConnect.requestSources.isTargetCandidateEligible(
          mesh,
          'node-1716-server',
          serverNode.status().lifecycleGeneration
        ),
      'manual peer candidate record being collected after route termination'
    );
    await server.app.close();
    apps.splice(apps.indexOf(server.app), 1);
    assert.equal(serverSpotNodeRuntime.unsubscribeTargetCandidateChanges.length, 0);
    await until(
      () =>
        clientNode.hasPeerRouteOrConnectionIntent('node-1716-server', serverEndpoint) === false &&
        clientNode
          .peers()
          .every(
            (peer) =>
              String(peer.routingId) !== 'node-1716-server' ||
              peer.state !== internal.MeshPeerRuntimeState.Serving
          ) &&
        client.host.spotNodeRuntime.autoConnectLoops[0].reconciler.activeTargets.length === 0,
      () =>
        `outbound intent removal after peer termination (${JSON.stringify(clientNode.peers().map((peer) => ({ rid: String(peer.routingId), state: peer.state, intent: String(peer.connectionIntentId) })))}, active=${client.host.spotNodeRuntime.autoConnectLoops[0].reconciler.activeTargets.length})`
    );
    await wait(250);
    assert.equal(
      clientNode.hasPeerRouteOrConnectionIntent('node-1716-server', serverEndpoint),
      false
    );

    const moved = await start('node-1716-server-replacement', 'server', undefined, {
      renewIntervalMs: 100,
      ttlMs: 3_500,
      fencingMarginMs: 1_200,
      renewTimeoutMs: 100
    });
    const movedNode = moved.host.spotNodeRuntime.meshNode(mesh);
    await until(
      () =>
        clientNode
          .peers()
          .some(
            (peer) =>
              String(peer.routingId) === 'node-1716-server-replacement' &&
              peer.state === internal.MeshPeerRuntimeState.Serving
          ),
      'same-RID endpoint replacement'
    );
    assert.notEqual(movedNode.status().localEndpoint, serverEndpoint);
    const movedEndpoint = movedNode.status().localEndpoint;
    const ownerLeaseStore = moved.host.locationOwner.currentRuntime.stores.ownerLeaseStore;
    const movedOwnerId = moved.host.locationOwner.currentRuntime.ownerId;
    const clientLocation = client.host.locationOwner.currentRuntime;
    const clientOwnerLeaseStore = clientLocation.stores.ownerLeaseStore;
    const readClientOwnerLease = clientOwnerLeaseStore.readOwnerLease.bind(clientOwnerLeaseStore);
    let lastObservedMovedLease;
    clientOwnerLeaseStore.readOwnerLease = async (ownerId, signal) => {
      const lease = await readClientOwnerLease(ownerId, signal);
      if (ownerId === movedOwnerId) lastObservedMovedLease = lease;
      return lease;
    };
    ownerLeaseStore.renewOwnerLease = async (_token, leaseTtlMs) => ({
      kind: 'renewed',
      leaseExpiresAt: new Date(Date.now() + leaseTtlMs),
      storeNow: new Date()
    });
    await client.host.spotNodeRuntime.autoConnectLoops[0].requestPeerReconcile(
      mesh,
      'node-1716-server-replacement'
    );
    const movedIntent = clientNode
      .peers()
      .find((peer) => String(peer.routingId) === 'node-1716-server-replacement').connectionIntentId;
    await until(
      () => clientNode.runtime.topology.selectChannel('work') !== undefined,
      'moved endpoint being selectable before its lease expires'
    );
    assert.equal(
      clientNode.peers().find((peer) => String(peer.routingId) === 'node-1716-server-replacement')
        .connectionIntentId,
      movedIntent,
      'the admitted route must retain its original intent before lease expiry'
    );
    await until(() => {
      if (clientNode.runtime.topology.selectChannel('work') !== undefined) return false;
      assert.ok(
        lastObservedMovedLease,
        'candidate exclusion must have a preceding Store lease read'
      );
      // Location §4.1: another Store response can confirm expiry before the next
      // exact read of this owner. Check the already observed time, without a new read.
      assert.ok(
        lastObservedMovedLease.kind === 'missing' ||
          lastObservedMovedLease.leaseExpiresAt <= lastObservedMovedLease.storeNow ||
          clientLocation.hasStoreTimeReached(lastObservedMovedLease.leaseExpiresAt),
        'the last exact lease must be missing or expired by confirmed Store time at first exclusion'
      );
      return true;
    }, 'candidate exclusion after the preceding Store lease observation expires');
    assert.equal(
      clientNode.peers().find((peer) => String(peer.routingId) === 'node-1716-server-replacement')
        .connectionIntentId,
      movedIntent,
      'lease expiry must exclude selection while preserving the admitted intent until close'
    );
    const storedMovedDescriptor = (
      await moved.host.locationOwner.currentRuntime.stores.locationStore.listMeshNodes(mesh)
    ).items.find((row) => String(row.rid) === 'node-1716-server-replacement');
    assert.ok(storedMovedDescriptor, 'expired lease must not unregister the descriptor row');
    await movedNode.close();
    await until(
      () =>
        clientNode.hasPeerRouteOrConnectionIntent('node-1716-server-replacement', movedEndpoint) ===
        false,
      'intent cleanup after expired-lease peer transport termination'
    );
    await wait(250);
    assert.equal(
      clientNode.hasPeerRouteOrConnectionIntent('node-1716-server-replacement', movedEndpoint),
      false
    );
    assert.notEqual(movedIntent, undefined);
  }
);

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}
