'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const { ZLinkSpotCreateState } = require('../../packages/framework/dist');

const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');

const zlink = require('@zlink-systems/zlink');
const framework = require('../../packages/framework/dist/internal');
const {
  ZLinkPublicSpotManager
} = require('../../packages/framework/dist/runtime/spots/spot-manager-public');
const {
  ZLinkUserSpotCreationCoordinator
} = require('../../packages/framework/dist/runtime/host/user-spot-creation-coordinator');
const {
  ZLinkInMemoryAuthorityStore
} = require('../../packages/framework/dist/runtime/locations/in-memory-authority-store');

const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(),
  new AbortController().signal
);
const {
  encodeAuthorityKey
} = require('../../packages/framework/dist/runtime/locations/authority-key-codec');
const {
  decodeServiceClosingSpotAuthority,
  decodeServiceReadySpotAuthority
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  serviceRelocationAuthorityApplicationPayload
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-runtime');
const { ZLinkExecutionBarrier } = require('../../packages/framework/dist/runtime/execution');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
const { ZLinkRuntimeAdmissionGate } = require('../../packages/framework/dist/runtime/admission');
const protocol = require('../../packages/framework/dist/runtime/channels/channel-envelope');

const fixture = JSON.parse(
  fs.readFileSync(
    path.resolve(__dirname, '../../../../runtime/conformance/spot-close-v1.json'),
    'utf8'
  )
);

for (const row of [
  ...fixture.joinFailureCases,
  {
    name: 'closing-resolution-after-activation-removal',
    target: 'closing',
    warmRoute: false,
    errorKind: 'NotFound',
    removeAfterResolution: true
  }
]) {
  test(`deferred Join failure contract: ${row.name}`, async () => {
    const {
      ZLinkAuthoritySpotRouteResolver
    } = require('../../packages/framework/dist/runtime/locations/resolvers');
    const {
      runActorHandlerWithDeferredJoins
    } = require('../../packages/framework/dist/runtime/actors/actor-join-deferred-scope');
    const owner = await createOwner({ authority: 'Ready', holdOnClosing: true });
    const ready = await owner.store.readAuthority(encodeAuthorityKey('user_spot', owner.spotId));
    let replay = false;
    let sourceReads = 0;
    const readHeld = deferred();
    const releaseRead = deferred();
    let holdClosingRead = false;
    const resolver = new ZLinkAuthoritySpotRouteResolver(
      {
        readAuthority: async (key, signal) => {
          sourceReads++;
          const snapshot = replay ? ready : await owner.store.readAuthority(key, signal);
          if (holdClosingRead) {
            holdClosingRead = false;
            readHeld.resolve();
            await releaseRead.promise;
          }
          return snapshot;
        }
      },
      (mesh) => mesh,
      undefined,
      { ownerTokenLeaseDeadlineMs: async () => performance.now() + 60_000 }
    );
    const target = row.target === 'missing' ? 'missing-room' : owner.spotId;
    if (row.warmRoute) {
      if (row.target === 'missing') {
        await assert.rejects(
          resolver.resolve(target),
          (error) => error.kind === framework.ZLinkFrameworkErrorKind.NotFound
        );
      } else {
        assert.equal((await resolver.resolve(target)).spotId, target);
      }
    }
    const actorRef = { actorId: 'join-failure-player', nodeRid: NODE_RID, generation: 1n };
    const node = {
      status: () => ({ routingId: NODE_RID, lifecycleGeneration: 1n }),
      createActor: () => actorRef,
      actorLookup: () => ({
        actor: actorRef,
        spotId: NODE_RID,
        spotGeneration: 1n,
        membershipEpoch: 1n
      }),
      entrySpot: () => ({ routingId: NODE_RID }),
      restoreActorAuthority() {
        throw new Error('a refused Join must preserve source membership');
      },
      joinActorSpot() {
        throw new Error('same-node Join must use membership admission');
      }
    };
    const completion = deferred();
    const coordinator = new framework.ZLinkActorNativeJoinCoordinator({
      node,
      spotRouteResolver: resolver,
      completionTableProvider: () => undefined,
      localSpotJoin: (...args) => owner.manager.admitActorJoin(...args),
      reportSourceLeaveError(error) {
        throw error;
      }
    });
    const actors = new framework.DefaultZLinkActorManager(
      {
        actorMeshNameProvider: () => MESH,
        nativeActorNode: node,
        actorFactories: new Map([
          [
            'player',
            {
              create: (context) => ({
                context,
                onJoinCompleted(result) {
                  completion.resolve(result);
                }
              })
            }
          ]
        ]),
        joinCoordinator: coordinator
      },
      detachedTaskRunner
    );
    const created = await actors.getOrCreate(actorRef.actorId, 'player').submit();
    assert.equal(created.status, 'created');
    const actor = await actors.findActor(actorRef.actorId);
    const closing = owner.spots.close(owner.ref);
    try {
      await owner.closingEntered.promise;
      assert.equal(await owner.authority(), 'Closing');
      holdClosingRead = row.removeAfterResolution === true;
      if (row.target !== 'closing') {
        owner.finishClosing.resolve();
        assert.equal(await closing, true);
        replay = row.target === 'absent';
      }
      assert.equal(
        (await actors.getOrCreate(actorRef.actorId, 'player').submit()).status,
        'existing'
      );
      const readsBeforeJoin = sourceReads;
      const joining = runActorHandlerWithDeferredJoins(() =>
        actor.context.joinSpot(target).defer()
      );
      if (row.removeAfterResolution) {
        await readHeld.promise;
        owner.finishClosing.resolve();
        await closing;
        releaseRead.resolve();
      }
      await joining;
      const result = await completion.promise;
      if (row.warmRoute && row.target !== 'missing') assert.equal(sourceReads, readsBeforeJoin);
      else assert.ok(sourceReads > readsBeforeJoin);
      assert.equal(result.status, 'failed');
      const actual = Object.keys(framework.ZLinkFrameworkErrorKind).find(
        (key) => framework.ZLinkFrameworkErrorKind[key] === result.kind
      );
      console.log(`4510 ${row.name} expected=${row.errorKind} actual=${actual}`);
      assert.equal(actual, row.errorKind);
    } finally {
      replay = false;
      releaseRead.resolve();
      owner.finishClosing.resolve();
      await closing;
    }
  });
}

const MESH = 'mesh';
const NODE_RID = 'node-a';
const OWNER_LIVENESS = `${MESH}:${NODE_RID}:1:owner-a:1`;

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function errorKindName(error) {
  return Object.keys(framework.ZLinkFrameworkErrorKind).find(
    (name) => framework.ZLinkFrameworkErrorKind[name] === error?.kind
  );
}

function joiningActor(actorId, nodeRid = NODE_RID) {
  return {
    actorId,
    context: {
      actorId,
      [framework.ZLINK_ACTOR_LIFECYCLE_SNAPSHOT]() {
        return {
          actorRef: { nodeRid: zlink.RoutingId.from(nodeRid), actorId, generation: 1n },
          actorType: 'player',
          membershipEpoch: 1n
        };
      }
    }
  };
}

/**
 * One owner process: Location authority store, the User Spot authority
 * coordinator, the local Spot runtime and the public manager that joins them.
 */
async function createOwner(given) {
  const events = [];
  const diagnostics = [];
  const counters = { onClosing: 0, handler: 0, creationIntent: 0, join: 0 };
  const live = new Set([OWNER_LIVENESS]);
  const ownerLive = (token) =>
    [...live].some((value) => value.endsWith(`:${token.ownerId}:${token.leaseGeneration}`));
  const base = new ZLinkInMemoryAuthorityStore(
    {
      isOwnerLive: ownerLive,
      isTargetLive(descriptor, lifecycle, token) {
        return live.has(
          `${descriptor.meshName}:${descriptor.rid}:${lifecycle}:${token.ownerId}:${token.leaseGeneration}`
        );
      }
    },
    () => new Date(100)
  );
  let releaseFailures = given.failOnce === 'authorityReleased' ? 1 : 0;
  const store = Object.create(base);
  store.compareExchangeAuthority = async (key, expected, mutation, signal) => {
    if (
      given.closingPut !== undefined &&
      mutation.kind === 'put' &&
      decodeServiceClosingSpotAuthority(
        serviceRelocationAuthorityApplicationPayload(mutation.payload)
      ) !== undefined
    ) {
      given.closingPut.entered.resolve();
      await given.closingPut.release.promise;
    }
    if (mutation.kind === 'delete' && releaseFailures > 0) {
      releaseFailures--;
      throw new Error('authority release failed once');
    }
    const result = await base.compareExchangeAuthority(key, expected, mutation, signal);
    if (result.kind === 'deleted') events.push('authorityReleased');
    return result;
  };
  const closingEntered = deferred();
  const finishClosing = deferred();
  if (given.holdOnClosing !== true) finishClosing.resolve();

  class RoomSpot {
    async onJoinedActor() {}

    async onActorJoin() {
      counters.join++;
      if (given.joinGate !== undefined) await given.joinGate.promise;
      return { accepted: true };
    }

    async onClosing(context) {
      given.observeClosing?.(context);
      counters.onClosing++;
      events.push('onClosing');
      closingEntered.resolve();
      await finishClosing.promise;
      if (given.onClosing === 'throws') throw new Error('OnClosing failed');
    }
  }

  let coordinator;
  class PingHandler {
    handle() {
      counters.handler++;
      return 'handled';
    }
  }
  const manager = new framework.DefaultZLinkSpotManager({
    defaultRequestTimeoutMs: given.requestTimeoutMs,
    detachedTaskRunner: detachedTaskRunner,
    spotFactories: [RoomSpot],
    spotPacketHandlers: [{ spotType: RoomSpot, handlerType: PingHandler, packetName: 'Ping' }],
    closeErrorSink: {
      reportRuntimeTaskException: (name, error) => diagnostics.push({ name, error })
    },
    beginUserClosingAuthority: (meshName, spotId, objectGeneration, onCommitted) =>
      coordinator.beginOwnerClose(
        { spotId, objectGeneration, meshName, nodeRid: NODE_RID },
        onCommitted
      )
  });
  coordinator = new ZLinkUserSpotCreationCoordinator({
    store,
    leaseTracker: { isOwnerTokenLive: async (token) => ownerLive(token) },
    targetHost: () => ({
      meshName: MESH,
      nodeRid: NODE_RID,
      nodeGeneration: 1n,
      owner: () => ({ ownerId: 'owner-a', leaseGeneration: 1n }),
      state: () => 1,
      canHostSpot: () => true
    }),
    joinPendingClose: (record, signal) =>
      manager.joinCloseOperation(
        record.target.spotId,
        record.target.objectGeneration,
        record.target.authorityOwnerGeneration,
        signal,
        record.target.expectedStoreVersion
      ),
    target: async () => ({
      meshName: MESH,
      nodeRid: NODE_RID,
      nodeGeneration: 1n,
      owner: { ownerId: 'owner-a', leaseGeneration: 1n },
      isLocal: true
    }),
    pollIntervalMs: 1
  });
  const spots = new ZLinkPublicSpotManager({
    local: manager,
    coordinator,
    factories: new Map([[MESH, new Map([['room', { implementation: RoomSpot }]])]]),
    resolver: () => undefined,
    isLocalNode: () => true,
    defaultTimeoutMs: given.requestTimeoutMs ?? 1_000
  });
  const spotId = 'conformance-room';
  const key = encodeAuthorityKey('user_spot', spotId);
  let ref = { spotId, objectGeneration: 1n, meshName: MESH, nodeRid: NODE_RID };
  if (given.authority !== 'Missing') {
    await spots.getOrCreate(spotId, 'room').inMesh(MESH).submit();
    const created = await base.readAuthority(key);
    ref = { ...ref, objectGeneration: created.objectGeneration };
  }
  const authority = async () => {
    const current = await base.readAuthority(key);
    if (current.kind === 'missing') return 'Missing';
    const payload = serviceRelocationAuthorityApplicationPayload(current.payload);
    if (decodeServiceClosingSpotAuthority(payload) !== undefined) return 'Closing';
    if (decodeServiceReadySpotAuthority(payload) !== undefined) return 'Ready';
    return 'Other';
  };
  const admission = async () => {
    if (manager.isSpotClosing(MESH, spotId)) return 'sealed';
    const reply = await manager.executeOnSpot(RoomSpot, spotId, () => 'admitted');
    return reply === 'admitted' ? 'open' : 'sealed';
  };
  const join = async (actorId, nodeRid = NODE_RID) => {
    const request = zlink.Message.from(JSON.stringify('join'));
    try {
      return await manager.admitActorJoin(
        spotId,
        joiningActor(actorId, nodeRid),
        request,
        () => undefined
      );
    } finally {
      request.close();
    }
  };
  const diagnosticKinds = () =>
    diagnostics.map(({ name }) => (/ onClosing$/.test(name) ? 'onClosingFailed' : name));
  return {
    RoomSpot,
    store: base,
    manager,
    coordinator,
    spots,
    spotId,
    live,
    events,
    counters,
    closingEntered,
    finishClosing,
    authority,
    admission,
    join,
    diagnosticKinds,
    get ref() {
      return ref;
    }
  };
}

async function outcome(operation) {
  try {
    return await operation();
  } catch (error) {
    return errorKindName(error) ?? 'failure';
  }
}

for (const scenario of [
  'local-second-close',
  'remote-target-command',
  'remote-stale-store-version'
]) {
  test(`Close registration release before terminal result (${scenario}, 40 runs)`, async () => {
    const outcomes = [];
    for (let iteration = 1; iteration <= 40; iteration += 1) {
      const released = deferred();
      const continueClose = deferred();
      const owner = await createOwner({});
      const closeAuthority = await owner.store.readAuthority(
        encodeAuthorityKey('user_spot', owner.ref.spotId)
      );
      owner.manager.setCloseResultSettlingForTest(async () => {
        released.resolve();
        await continueClose.promise;
      });
      const activation = owner.manager.resolveRelocationActivation(MESH, owner.ref.spotId);
      const first = activation.spot.context.close();
      try {
        const hook = await Promise.race([
          released.promise.then(() => ({ kind: 'released' })),
          first.then(
            (result) => ({ kind: 'first-close', result }),
            (error) => ({ kind: 'first-close', error })
          )
        ]);
        if (hook.kind !== 'released') {
          assert.fail(
            `first Close ended before the result-settling hook: ${String(
              'result' in hook ? hook.result : hook.error
            )}`
          );
        }
        const second =
          scenario === 'local-second-close'
            ? activation.spot.context.close()
            : (async () => {
                const remoteClose = () =>
                  owner.coordinator.handleRemoteClose(
                    {
                      kind: 'userSpotClose',
                      correlation: BigInt(iteration),
                      operation: { high: 0n, low: BigInt(iteration) },
                      sourceNodeRid: 'remote-source',
                      sourceNodeGeneration: 1n,
                      target: {
                        spotId: owner.ref.spotId,
                        objectGeneration: owner.ref.objectGeneration,
                        targetNodeRid: owner.ref.nodeRid,
                        targetNodeGeneration: 1n,
                        authorityOwnerGeneration: closeAuthority.authorityOwnerGeneration,
                        expectedStoreVersion:
                          scenario === 'remote-stale-store-version'
                            ? String(BigInt(closeAuthority.storeVersion.value) + 2n)
                            : closeAuthority.storeVersion.value
                      },
                      deadlineUnixMs: BigInt(Date.now() + 10_000)
                    },
                    (spot, beginAuthority, signal) =>
                      owner.manager.closeUserWithAuthority(
                        spot.meshName,
                        spot.spotId,
                        beginAuthority,
                        signal
                      ),
                    undefined,
                    (spot) => owner.manager.isSpotClosing(spot.meshName, spot.spotId)
                  );
                if (scenario !== 'remote-stale-store-version') return await remoteClose();
                try {
                  await remoteClose();
                  return 'unexpected-success';
                } catch (error) {
                  return (
                    Object.keys(framework.ZLinkFrameworkInternalErrorKind).find(
                      (name) =>
                        framework.ZLinkFrameworkInternalErrorKind[name] ===
                        framework.internalFrameworkErrorKind(error)
                    ) ?? 'failure'
                  );
                }
              })();
        continueClose.resolve();
        const [ownerResult, secondResult] = await Promise.all([first, second]);
        outcomes.push({ scenario, iteration, ownerResult, secondResult });
      } finally {
        continueClose.resolve();
        await first;
      }
    }
    for (const row of outcomes) {
      process.stdout.write(
        `${row.scenario}\t${row.iteration}\t${row.ownerResult}\t${row.secondResult}\n`
      );
    }
    assert.deepEqual(
      outcomes.map((row) => row.ownerResult),
      Array(40).fill(true)
    );
    assert.deepEqual(
      outcomes.map((row) => row.secondResult),
      Array(40).fill(scenario === 'remote-stale-store-version' ? 'SpotMoving' : true)
    );
  });
}

const scenarios = {
  async 'close-absent-incarnation-is-false'(given) {
    const owner = await createOwner(given);
    assert.equal(await owner.authority(), given.authority);
    const result = await outcome(() => owner.spots.close(owner.ref));
    return { result, onClosingCalls: owner.counters.onClosing };
  },

  async 'close-other-generation-is-invalid-operation'(given) {
    const owner = await createOwner(given);
    assert.equal(given.closeGeneration, 'previous');
    const previous = { ...owner.ref, objectGeneration: owner.ref.objectGeneration - 1n };
    const result = await outcome(() => owner.spots.close(previous));
    return {
      result,
      authority: await owner.authority(),
      onClosingCalls: owner.counters.onClosing
    };
  },

  async 'close-with-membership-is-false-and-keeps-authority'(given) {
    const owner = await createOwner(given);
    for (let index = 0; index < given.members; index++) {
      assert.equal((await owner.join(`member-${index}`)).accepted, true);
    }
    const result = await outcome(() => owner.spots.close(owner.ref));
    const existing = await owner.spots.getOrCreate(owner.spotId, 'room').inMesh(MESH).submit();
    assert.equal(existing.state, ZLinkSpotCreateState.Existing);
    assert.equal(existing.spot.objectGeneration, owner.ref.objectGeneration);
    return {
      result,
      authority: await owner.authority(),
      admission: await owner.admission(),
      onClosingCalls: owner.counters.onClosing
    };
  },

  async 'close-after-accepted-join-observes-its-membership'(given) {
    const joinGate = deferred();
    const owner = await createOwner({ ...given, joinGate });
    assert.equal(given.members, 0);
    const order = [];
    const joining = owner.join('late-member').then((result) => {
      order.push('joinCompleted');
      return result;
    });
    await new Promise((resolve) => setImmediate(resolve));
    const closing = outcome(() => owner.spots.close(owner.ref)).then((result) => {
      order.push('closeCompleted');
      return result;
    });
    await new Promise((resolve) => setImmediate(resolve));
    joinGate.resolve();
    assert.equal((await joining).accepted, true);
    const result = await closing;
    return {
      result,
      authority: await owner.authority(),
      admission: await owner.admission(),
      onClosingCalls: owner.counters.onClosing,
      order
    };
  },

  async 'failure-before-closing-commit-keeps-authority'(given) {
    const owner = await createOwner(given);
    assert.equal(given.closingCommit, 'ownerFenceMismatch');
    owner.live.delete(OWNER_LIVENESS);
    const result = await outcome(() => owner.spots.close(owner.ref));
    owner.live.add(OWNER_LIVENESS);
    return {
      result,
      authority: await owner.authority(),
      admission: await owner.admission(),
      onClosingCalls: owner.counters.onClosing
    };
  },

  async 'on-closing-failure-is-diagnostic-and-cleanup-continues'(given) {
    const owner = await createOwner(given);
    const result = await outcome(() => owner.spots.close(owner.ref));
    return {
      result,
      authority: await owner.authority(),
      onClosingCalls: owner.counters.onClosing,
      diagnostics: owner.diagnosticKinds()
    };
  }
};

test('Spot Close runtime satisfies every scenario of the shared spot-close fixture', async (t) => {
  assert.equal(fixture.fixture, 'zlink.framework.spot-close');
  assert.equal(fixture.version, 1);
  assert.equal(fixture.invariants.contextCloseReturnsValue, true);
  for (const scenario of fixture.scenarios) {
    await t.test(scenario.name, async () => {
      const run = scenarios[scenario.name];
      assert.ok(run, `unknown spot-close fixture scenario '${scenario.name}'`);
      const observed = await run(scenario.given);
      for (const [field, expected] of Object.entries(scenario.expect)) {
        assert.deepEqual(observed[field], expected, `${scenario.name}: ${field}`);
      }
    });
  }
});

test('context Close resolves after the target authority is released', async () => {
  const owner = await createOwner({ authority: 'Ready', holdOnClosing: true });
  let settled = false;
  let close;
  await owner.manager.executeOnSpot(owner.RoomSpot, owner.spotId, (spot) => {
    close = spot.context.close();
    return 'handlerReply';
  });
  close.finally(() => {
    settled = true;
  });
  await owner.closingEntered.promise;
  assert.equal(await owner.authority(), 'Closing');
  assert.equal(settled, false);
  owner.finishClosing.resolve();
  assert.equal(await close, true);
  assert.equal(await owner.authority(), 'Missing');
});

test('Close processes a turn and message admitted before its local seal', async () => {
  const barrier = new ZLinkExecutionBarrier();
  const serial = new ZLinkSpotSerialTurnExecutor();
  serial.setExecutionBarrier(barrier);
  const firstEntered = deferred();
  const releaseFirst = deferred();
  const events = [];
  const first = serial.execute(async () => {
    firstEntered.resolve();
    await releaseFirst.promise;
    events.push('first');
  });
  await firstEntered.promise;
  const second = serial.execute(() => {
    events.push('second');
  });
  const messageHandled = deferred();
  await serial.postOneWay(
    () => {
      events.push('message');
      messageHandled.resolve();
    },
    (error) => assert.fail(`accepted message failed: ${error}`)
  );
  const seal = barrier.seal('close');
  assert.equal(barrier.commit(seal), true);
  releaseFirst.resolve();
  await Promise.all([first, second]);
  await messageHandled.promise;
  assert.deepEqual(events, ['first', 'second', 'message']);
});

test('Closing DirectSpot request terminates as NotFound without running the old handler', async () => {
  const owner = await createOwner({ authority: 'Ready', holdOnClosing: true });
  const close = owner.spots.close(owner.ref);
  const parts = protocol
    .encodeChannelEnvelopeParts(1, 'spot', 'Ping', {})
    .map((part) => zlink.Message.from(part));
  const replies = [];
  try {
    await owner.closingEntered.promise;
    assert.equal(await owner.authority(), 'Closing');
    const request = owner.manager.dispatchMeshSpot(
      MESH,
      { spotId: owner.spotId },
      {
        kind: framework.ReceiveKind.SpotRequest,
        operationKind: framework.OperationKind.SpotRequest,
        parts,
        reply: (response) => {
          replies.push(response.map((part) => zlink.Message.from(part)));
          return zlink.SubmitResult.Ok;
        }
      }
    );
    owner.finishClosing.resolve();
    await request;
    assert.equal(replies.length, 1);
    assert.throws(
      () => protocol.decodeChannelReply(replies[0]),
      (error) => errorKindName(error) === 'NotFound'
    );
    assert.equal(owner.counters.handler, 0);
  } finally {
    owner.finishClosing.resolve();
    for (const part of [...parts, ...replies.flat()]) part.close();
  }
  assert.equal(await close, true);
});

test('Closing commit answers local and remote ActorRef joins with NotFound', async () => {
  const owner = await createOwner({ authority: 'Ready', holdOnClosing: true });
  const close = owner.spots.close(owner.ref);
  try {
    await owner.closingEntered.promise;
    assert.equal(await owner.authority(), 'Closing');
    const outcomes = await Promise.all([
      outcome(() => owner.join('local-member')),
      outcome(() => owner.join('remote-member', 'node-b'))
    ]);
    assert.deepEqual(outcomes, ['NotFound', 'NotFound']);
  } finally {
    owner.finishClosing.resolve();
  }
  assert.equal(await close, true);
});

test('a second Close during committed Closing joins the first Close', async () => {
  const owner = await createOwner({ authority: 'Ready', holdOnClosing: true });
  const firstClose = owner.spots.close(owner.ref);
  let secondClose;
  let secondCloseSettled = false;
  try {
    await owner.closingEntered.promise;
    assert.equal(await owner.authority(), 'Closing');
    secondClose = owner.spots.close(owner.ref);
    void secondClose.then(
      () => {
        secondCloseSettled = true;
      },
      () => {
        secondCloseSettled = true;
      }
    );
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(secondCloseSettled, false);
  } finally {
    owner.finishClosing.resolve();
  }
  assert.deepEqual(await Promise.all([firstClose, secondClose]), [true, true]);
});

for (const decision of [
  { name: 'commit', committed: true },
  { name: 'abort', committed: false }
]) {
  test(`lifecycle admission waits for Close authority CAS ${decision.name}`, async () => {
    const barrier = new ZLinkExecutionBarrier();
    const serial = new ZLinkSpotSerialTurnExecutor();
    serial.setExecutionBarrier(barrier);
    const seal = barrier.seal('close');
    const authorityCas = deferred();
    let operationSettled = false;
    let operationRan = false;
    const operation = serial.executeLifecycleOperation(() => {
      operationRan = true;
      return 'accepted';
    });
    void operation.then(
      () => {
        operationSettled = true;
      },
      () => {
        operationSettled = true;
      }
    );

    await new Promise((resolve) => setImmediate(resolve));
    const remainedPending = !operationSettled;
    authorityCas.resolve(decision.committed);
    const casCommitted = await authorityCas.promise;
    assert.equal(casCommitted ? barrier.commit(seal) : barrier.abort(seal), true);

    if (decision.committed) {
      await assert.rejects(
        () => operation,
        (error) => errorKindName(error) === 'NotFound'
      );
    } else {
      assert.equal(await operation, 'accepted');
    }
    assert.equal(remainedPending, true);
    assert.equal(operationRan, !decision.committed);
  });
}

test('Joins admitted before Closing authority Put completes do not run after commit', async () => {
  const closingPut = { entered: deferred(), release: deferred() };
  const owner = await createOwner({ authority: 'Ready', closingPut });
  const activation = owner.manager.resolveRelocationActivation(MESH, owner.spotId);
  const closing = owner.spots.close(owner.ref);
  await closingPut.entered.promise;
  assert.equal(await owner.authority(), 'Ready');
  const local = outcome(() => owner.join('pending-local'));
  const remote = outcome(() => owner.join('pending-remote', 'node-b'));
  assert.equal(owner.counters.join, 0);
  closingPut.release.resolve();
  assert.equal(await closing, true);
  assert.deepEqual(await Promise.all([local, remote]), ['NotFound', 'NotFound']);
  assert.equal(owner.counters.join, 0);
  assert.equal(activation.resolveJoinedActor('pending-local'), undefined);
  assert.equal(activation.resolveJoinedActor('pending-remote'), undefined);
});

for (const closeStarted of [false, true]) {
  for (const commits of [false, true]) {
    test(`queued lifecycle Join rechecks Closing (started=${closeStarted}, commits=${commits})`, async () => {
      const serial = new ZLinkSpotSerialTurnExecutor();
      const entered = deferred();
      const release = deferred();
      let calls = 0;
      const close = serial.executeControlLifecycleOperation(async () => {
        entered.resolve();
        await release.promise;
        if (commits) serial.setLifecycleAdmissionClosed(true);
      });
      if (closeStarted) await entered.promise;
      const joining = outcome(() =>
        serial.executeLifecycleOperation(() => {
          calls++;
          return 'accepted';
        })
      );
      assert.equal(calls, 0);
      release.resolve();
      await close;
      assert.equal(await joining, commits ? 'NotFound' : 'accepted');
      assert.equal(calls, commits ? 0 : 1);
    });
  }
}

test('completed Close answers lifecycle submission with NotFound without retaining work', async () => {
  const owner = await createOwner({ authority: 'Ready' });
  const activation = owner.manager.resolveRelocationActivation(MESH, owner.spotId);
  assert.notEqual(activation, undefined);
  assert.equal(await owner.spots.close(owner.ref), true);
  await activation.serial.whenIdle();
  let ran = false;
  await assert.rejects(
    () =>
      activation.serial.executeLifecycleOperation(() => {
        ran = true;
      }),
    (error) => errorKindName(error) === 'NotFound'
  );
  assert.equal(activation.serial.hasPendingWork, false);
  assert.equal(ran, false);
});

test('membership makes Close false without rejecting admission', async () => {
  const joinGate = deferred();
  const owner = await createOwner({ authority: 'Ready', joinGate });
  const joining = owner.join('member');
  await new Promise((resolve) => setImmediate(resolve));
  const close = owner.spots.close(owner.ref);
  let closeSettled = false;
  void close.finally(() => {
    closeSettled = true;
  });
  const arrived = owner.manager.executeOnSpot(owner.RoomSpot, owner.spotId, () => 'arrived');
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(closeSettled, false);
  joinGate.resolve();
  assert.equal((await joining).accepted, true);
  assert.equal(await close, false);
  assert.equal(await owner.authority(), 'Ready');
  assert.equal(await arrived, 'arrived');
});

test('Close in the same JS turn observes an earlier submitted Join', async () => {
  const joinGate = deferred();
  const owner = await createOwner({ authority: 'Ready', joinGate });
  const joining = outcome(() => owner.join('same-turn-member'));
  const closing = outcome(() => owner.spots.close(owner.ref));
  joinGate.resolve();
  const [joinResult, closeResult] = await Promise.all([joining, closing]);
  assert.equal(closeResult, false);
  assert.equal(joinResult.accepted, true);
  assert.equal(await owner.authority(), 'Ready');
});

test('Join lifecycle submission precedes same-turn Close control submission', async () => {
  const owner = await createOwner({ authority: 'Ready' });
  const activation = owner.manager.resolveRelocationActivation(MESH, owner.spotId);
  assert.notEqual(activation, undefined);
  const events = [];
  const joining = activation.serial.executeLifecycleOperation(() => {
    events.push('join');
  });
  const closing = activation.serial.executeControlLifecycleOperation(() => {
    events.push('close');
  });
  await Promise.all([joining, closing]);
  assert.deepEqual(events, ['join', 'close']);
});

test('Join held by relocation seal precedes Close after seal release', async () => {
  const owner = await createOwner({ authority: 'Ready' });
  const activation = owner.manager.resolveRelocationActivation(MESH, owner.spotId);
  assert.notEqual(activation, undefined);
  const seal = activation.sealExecution();
  const events = [];
  let joined = false;
  const joinStarted = deferred();
  const finishJoin = deferred();
  const joining = activation.serial.executeLifecycleOperation(async () => {
    events.push('join');
    joinStarted.resolve();
    await finishJoin.promise;
    joined = true;
    return { accepted: true };
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(events, []);
  activation.abortExecutionSeal(seal);
  await joinStarted.promise;
  const closing = activation.serial.executeControlLifecycleOperation(() => {
    events.push('close');
    return !joined;
  });
  finishJoin.resolve();
  const [joinResult, closeResult] = await Promise.all([joining, closing]);
  assert.deepEqual(events, ['join', 'close']);
  assert.deepEqual(joinResult, { accepted: true });
  assert.equal(closeResult, false);
});

test('host Draining gate rejects new admission as ShuttingDown', () => {
  const gate = new ZLinkRuntimeAdmissionGate();
  gate.register(MESH);
  gate.close();
  assert.throws(
    () => gate.claim(MESH, 'Spot message'),
    (error) => {
      assert.equal(errorKindName(error), 'ShuttingDown');
      return true;
    }
  );
});

test('relocation seal holds ingress until its result is known', async () => {
  const barrier = new ZLinkExecutionBarrier();
  const serial = new ZLinkSpotSerialTurnExecutor();
  serial.setExecutionBarrier(barrier);
  const seal = barrier.seal();
  const events = [];
  const handled = deferred();
  const ingress = serial.postOneWay(
    () => {
      events.push('handled');
      handled.resolve();
    },
    (error) => assert.fail(`held ingress failed: ${error}`)
  );
  await Promise.resolve();
  assert.deepEqual(events, []);
  barrier.abort(seal);
  await ingress;
  await handled.promise;
  assert.deepEqual(events, ['handled']);
});

for (const fromContext of [false, true]) {
  test(`explicit User Spot Close uses the configured request deadline (context=${fromContext})`, async () => {
    let closing;
    const owner = await createOwner({
      authority: 'Ready',
      requestTimeoutMs: 7000,
      observeClosing: (context) => {
        closing = context;
      }
    });
    const before = Date.now();
    let close;
    if (fromContext) {
      await owner.manager.executeOnSpot(owner.RoomSpot, owner.spotId, (spot) => {
        close = spot.context.close();
      });
    } else {
      close = owner.spots.close(owner.ref);
    }
    assert.equal(await close, true);
    const after = Date.now();
    assert.ok(closing.deadline.getTime() >= before + 7000);
    assert.ok(closing.deadline.getTime() <= after + 7000);
  });

  test(`explicit Instance Spot Close fixes its request deadline before queueing (context=${fromContext})`, async () => {
    let closing;
    class Instance {
      async onClosing(context) {
        closing = context;
      }
    }
    const manager = new framework.DefaultZLinkSpotManager({
      detachedTaskRunner,
      spotFactories: [],
      defaultRequestTimeoutMs: 7000,
      instanceSpotFactories: new Map([['mesh', new Map([['instance', Instance]])]])
    });
    await manager.materializeInstance('mesh', 'instance', 'deadline-instance', 1n);
    const before = Date.now();
    let close;
    if (fromContext) {
      await manager.executeOnSpot(Instance, 'deadline-instance', (spot) => {
        close = spot.context.close();
      });
    } else {
      close = manager.close('mesh', 'deadline-instance');
    }
    const queuedAt = Date.now();
    assert.equal(await close, true);
    assert.ok(closing.deadline.getTime() >= before + 7000);
    assert.ok(closing.deadline.getTime() <= queuedAt + 7000);
  });
}
