'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const deferred = require('./helpers/deferred.cjs');
const {
  relocatedUserSpotHosts,
  until,
  channel,
  spotId
} = require('./fixtures/relocated-user-spot-hosts');
const { frozenUserSpotRecord, multipartApplication } = require('./helpers/frozen-user-spot-record');
const {
  encodeChannelEnvelopeParts
} = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const {
  ServiceMailbox
} = require('../../packages/framework/dist/runtime/foundation/service-mailbox');

const timeout = 60_000;
const messageKind = { publish: 4, command: 3 };
const once = (host) => [`${host} configured`, `${host} decorated`];
const spotWide = { perActor: false };
const perActor = { perActor: true };

/** Holds the target after it verified the cutover and before it commits. */
function holdCommit(hosts, target) {
  const reached = deferred();
  const release = deferred();
  hosts.beforeClose(release.resolve);
  const commit = target.commitTargetReservation.bind(target);
  target.commitTargetReservation = async (...args) => {
    reached.resolve();
    await release.promise;
    return await commit(...args);
  };
  return { reached: reached.promise, release: release.resolve };
}

/** Waits for a step of the relocation. A relocation that ends before it fails the test. */
async function step(reached, relocating) {
  const ended = relocating.then((outcome) => assert.fail(`the relocation ended first: ${outcome}`));
  await Promise.race([reached, ended]);
}

/** Records, per node, the topic of each publish the node matched to the User Spot itself. */
function matchedTopics(t) {
  const nodes = new Map();
  const { tryEnqueue } = ServiceMailbox.prototype;
  t.mock.method(ServiceMailbox.prototype, 'tryEnqueue', function (record) {
    const { topic, spotTargetAdmission } = record.stateful ?? {};
    if (
      record.owner === `spot:${spotId}` &&
      typeof topic === 'string' &&
      spotTargetAdmission === undefined
    )
      nodes.set(this, [...(nodes.get(this) ?? []), topic]);
    return tryEnqueue.call(this, record);
  });
  return nodes;
}

/** The source takes its Spot back as soon as it waits for the authority result. */
function preserveSource(source) {
  const settle = source.settleSourceAuthority.bind(source);
  source.settleSourceAuthority = (envelope, primary, target, _deadlineAtMs, ...rest) =>
    settle(envelope, primary, target, () => -Infinity, ...rest);
}

/** Hands the target extra saved and relayed records, as a source of another language does. */
function inherit(target, saved, relayed) {
  const materialize = target.materializeTargetEnvelope.bind(target);
  target.materializeTargetEnvelope = (mesh, envelope, ...rest) =>
    materialize(
      mesh,
      {
        ...envelope,
        participants: envelope.participants.map((participant) =>
          participant.objectKind === 'user_spot'
            ? {
                ...participant,
                queuedMessages: saved.map((create, index) => ({
                  sequence: BigInt(index + 1),
                  payload: create(participant)
                }))
              }
            : participant
        )
      },
      ...rest
    );
  const reconcile = target.reconcileBoundaryRelay.bind(target);
  target.reconcileBoundaryRelay = (stage, request, stagingId) => {
    reconcile(stage, request, stagingId);
    for (const create of relayed)
      stage.boundaryRelay.push({
        object: request.object,
        frozenRecord: create({
          objectGeneration: request.object.objectGeneration,
          authorityOwnerGeneration: request.object.expectedAuthorityOwnerGeneration
        })
      });
  };
}

/**
 * Publishes to a source that is busy, sealed, past its capture, and waiting for the boundary, in
 * that order. The first publish keeps the source's handler turn while the relocation seals the
 * Spot.
 */
async function publishWhileRelocating(hosts) {
  const source = hosts.relocation('A');
  const target = hosts.relocation('B');
  const names = 'started running seal sealed finish captured restore restored ready'.split(' ');
  const steps = Object.fromEntries(names.map((name) => [name, deferred()]));
  for (const held of [steps.seal, steps.finish, steps.restore, steps.ready])
    hosts.beforeClose(held.resolve);
  hosts.hooks.handle = async (_host, marker) => {
    if (marker !== 'running') return;
    steps.running.resolve();
    await steps.finish.promise;
  };
  const decide = source.afterSpotCloseDecision.bind(source);
  source.afterSpotCloseDecision = async (...args) => {
    steps.started.resolve();
    await steps.seal.promise;
    const sealed = await decide(...args);
    steps.sealed.resolve();
    return sealed;
  };
  const materialize = target.materializeTargetEnvelope.bind(target);
  target.materializeTargetEnvelope = async (...args) => {
    steps.captured.resolve();
    await steps.restore.promise;
    const restored = await materialize(...args);
    steps.restored.resolve();
    await steps.ready.promise;
    return restored;
  };
  const metadata = (trace) => ({ metadata: { trace } });
  const relocating = hosts.relocate('A');
  await step(steps.started.promise, relocating);
  await hosts.publish('running', { publishedTopics: ['configured'] });
  await step(steps.running.promise, relocating);
  await hosts.publish('queued', { ...metadata('queued'), from: 'A' });
  steps.seal.resolve();
  await step(steps.sealed.promise, relocating);
  await hosts.publish('sealed', metadata('sealed'));
  steps.finish.resolve();
  await step(steps.captured.promise, relocating);
  await hosts.publish('captured', metadata('captured'));
  steps.restore.resolve();
  await step(steps.restored.promise, relocating);
  await hosts.publish('restored', metadata('restored'));
  steps.ready.resolve();
  return relocating;
}

const inOrder = (...markers) =>
  markers.flatMap((marker) => [`${marker} configured`, `${marker} decorated`]);

function inheritedRecord(marker, topic) {
  const publish = topic === undefined ? undefined : { channelName: channel, topic };
  return ({ objectGeneration, authorityOwnerGeneration }) =>
    frozenUserSpotRecord({
      source: { nodeRid: 'sender', nodeGeneration: 7n, ownerId: 'sender', leaseGeneration: 11n },
      route: {
        targetNodeRid: 'source',
        targetNodeGeneration: 13n,
        targetSpotId: spotId,
        objectGeneration,
        authorityOwnerGeneration,
        leaseGeneration: 23n
      },
      application: multipartApplication(
        encodeChannelEnvelopeParts(
          publish === undefined ? messageKind.command : messageKind.publish,
          channel,
          publish === undefined ? 'Note' : 'Changed',
          { marker },
          undefined,
          topic
        )
      ),
      metadata: { items: [{ key: 'trace', value: marker }] },
      publish
    });
}

async function sourceTargetPublisher(t, options) {
  const hosts = relocatedUserSpotHosts(t, options);
  await hosts.start('A');
  await hosts.createSpot('A');
  if (options?.actor) await hosts.joinActor('A');
  await hosts.start('B');
  await hosts.start('P', { server: false });
  await hosts.connected();
  return hosts;
}

for (const mode of ['SpotWide', 'PerActor']) {
  test(
    `a relocated ${mode} User Spot keeps receiving its subscriptions`,
    { timeout },
    async (t) => {
      const hosts = await sourceTargetPublisher(t, { perActor: mode === 'PerActor' });
      await hosts.publish('before');
      const ownerBefore = await hosts.ask();
      const before = hosts.received('before');
      const relocation = await hosts.relocate('A');
      const ownerAfter = await hosts.ask();
      await hosts.publish('after');
      await hosts.ask();
      const after = hosts.received('after');
      const values = { ownerBefore, before, relocation, ownerAfter, after };
      t.diagnostic(`FACT ${JSON.stringify(values)}`);
      assert.deepEqual(values, {
        ownerBefore: { host: 'A' },
        before: once('A'),
        relocation: 'Relocated/None',
        ownerAfter: { host: 'B' },
        after: once('B')
      });
    }
  );
}

test(
  'a User Spot relocated a second time keeps receiving its subscriptions',
  { timeout },
  async (t) => {
    const hosts = await sourceTargetPublisher(t, { stopSource: true });
    await hosts.publish('before');
    await hosts.ask();
    const first = await hosts.relocate('A');
    await hosts.ask();
    // A relocated host only shuts down, so the Spot returns to a restarted A.
    await hosts.stopRelocated('A');
    await hosts.start('A2');
    await hosts.connected();
    await hosts.publish('on-b');
    const ownerOnB = await hosts.ask();
    const second = await hosts.relocate('B');
    const ownerOnA2 = await hosts.ask();
    await hosts.publish('on-a2');
    await hosts.ask();
    const values = {
      before: hosts.received('before'),
      first,
      ownerOnB,
      onB: hosts.received('on-b'),
      second,
      ownerOnA2,
      onA2: hosts.received('on-a2')
    };
    t.diagnostic(`FACT ${JSON.stringify(values)}`);
    assert.deepEqual(values, {
      before: once('A'),
      first: 'Relocated/None',
      ownerOnB: { host: 'B' },
      onB: once('B'),
      second: 'Relocated/None',
      ownerOnA2: { host: 'A2' },
      onA2: once('A2')
    });
  }
);

for (const mode of ['SpotWide', 'PerActor']) {
  test(
    `a ${mode} User Spot with a joined Actor relocates with it and keeps receiving its subscriptions`,
    { timeout },
    async (t) => {
      const hosts = await sourceTargetPublisher(t, { perActor: mode === 'PerActor', actor: true });
      await hosts.publish('before');
      const actorBefore = await hosts.askActor();
      await hosts.ask();
      const before = hosts.received('before');
      const relocation = await hosts.relocate('A');
      t.diagnostic(`FACT ${JSON.stringify({ actorBefore, before, relocation })}`);
      assert.deepEqual(before, once('A'));
      assert.equal(actorBefore.host, 'A');
      assert.equal(relocation, 'Relocated/None');
      const actorAfter = await hosts.askActor();
      const ownerAfter = await hosts.ask();
      await hosts.publish('after');
      await hosts.ask();
      const after = hosts.received('after');
      t.diagnostic(`FACT ${JSON.stringify({ actorAfter, ownerAfter, after })}`);
      assert.equal(actorAfter.host, 'B');
      assert.deepEqual(ownerAfter, { host: 'B' });
      assert.deepEqual(after, once('B'));
    }
  );
}

test(
  'a relocation returned to the source runs each publish received while sealed once',
  { timeout },
  async (t) => {
    const hosts = await sourceTargetPublisher(t);
    const sealed = deferred();
    const release = deferred();
    hosts.beforeClose(release.resolve);
    hosts.hooks.capture = async () => {
      sealed.resolve();
      await release.promise;
    };
    hosts.hooks.restore = () => {
      throw new Error('the target rejects the captured state');
    };
    const relocating = hosts.relocate('A');
    await step(sealed.promise, relocating);
    await hosts.publish('while-sealed');
    const whileSealed = hosts.received('while-sealed');
    release.resolve();
    const relocation = await relocating;
    const owner = await hosts.ask();
    await hosts.publish('after');
    await hosts.ask();
    const values = {
      whileSealed,
      owner,
      returned: hosts.received('while-sealed'),
      after: hosts.received('after')
    };
    t.diagnostic(
      `FACT ${JSON.stringify({ relocation, sourceState: hosts.state('A'), ...values })}`
    );
    assert.match(relocation, /^Blocked\//);
    assert.deepEqual(values, {
      whileSealed: [],
      owner: { host: 'A' },
      returned: once('A'),
      after: once('A')
    });
  }
);

test(
  'a relocated User Spot publishes, answers Spot and Actor requests and runs its timer',
  { timeout },
  async (t) => {
    const hosts = await sourceTargetPublisher(t, { beat: true, actor: true });
    await until(() => hosts.beats.includes('A'), 'the timer did not run on the source');
    const relocation = await hosts.relocate('A');
    const spot = await hosts.ask();
    const actor = await hosts.askActor();
    const announced = await hosts.announce('from-the-spot');
    for (const host of ['A', 'B'])
      await until(
        () => hosts.entryReceived(host, 'configured', 'from-the-spot'),
        `node ${host} did not receive the publish of the relocated Spot`
      );
    const firstBeat = hosts.beats.length;
    await until(
      () => hosts.beats.slice(firstBeat).filter((host) => host === 'B').length >= 2,
      'the timer did not run on the target'
    );
    const beatsAfter = [...new Set(hosts.beats.slice(firstBeat))];
    const values = { relocation, spot, actor, announced, beatsAfter };
    t.diagnostic(`FACT ${JSON.stringify(values)}`);
    assert.deepEqual(values, {
      relocation: 'Relocated/None',
      spot: { host: 'B' },
      actor: { host: 'B', spot: 'relocating-spot' },
      announced: { host: 'B' },
      beatsAfter: ['B']
    });
  }
);

for (const [mode, options] of [
  ['SpotWide', spotWide],
  ['PerActor', perActor]
]) {
  test(
    `a ${mode} target runs the inherited messages, then each publish received after cutover`,
    { timeout },
    async (t) => {
      const hosts = await sourceTargetPublisher(t, options);
      const target = hosts.relocation('B');
      const commit = holdCommit(hosts, target);
      let countedJobs = 0;
      const acquirePermit = target.options.acquireSpotReplayPermit;
      target.options.acquireSpotReplayPermit = (payloadBytes) => {
        countedJobs += 1;
        return acquirePermit(payloadBytes);
      };
      inherit(
        target,
        [inheritedRecord('saved', 'configured'), inheritedRecord('saved-send')],
        [inheritedRecord('relayed-send'), inheritedRecord('relayed', 'decorated')]
      );
      const relocating = hosts.relocate('A');
      await step(commit.reached, relocating);
      await hosts.publish('direct', { metadata: { trace: 'direct' } });
      assert.deepEqual(hosts.sequence('B'), []);
      commit.release();
      assert.equal(await relocating, 'Relocated/None');
      await hosts.ask();
      assert.deepEqual(hosts.sequence('B'), [
        'saved configured',
        'saved-send packet',
        'relayed-send packet',
        'relayed decorated',
        'direct configured',
        'direct decorated'
      ]);
      // Each inherited message, a publish as well as a send, takes its own permit before it runs.
      assert.equal(countedJobs, 4);
      assert.deepEqual(
        ['saved', 'relayed', 'direct'].map((marker) => hosts.metadataOf(marker)),
        [[{ trace: 'saved' }], [{ trace: 'relayed' }], [{ trace: 'direct' }, { trace: 'direct' }]]
      );
    }
  );

  test(`a discarded ${mode} target runs no message it received`, { timeout }, async (t) => {
    const hosts = await sourceTargetPublisher(t, options);
    const nodes = matchedTopics(t);
    await hosts.publish('before');
    const [sourceNode] = nodes.keys();
    const matchedByTarget = () =>
      [...nodes].flatMap(([node, topics]) => (node === sourceNode ? [] : topics));
    const target = hosts.relocation('B');
    const commit = holdCommit(hosts, target);
    inherit(target, [inheritedRecord('saved', 'configured')], [inheritedRecord('relayed-send')]);
    const materialize = target.materializeTargetEnvelope;
    target.materializeTargetEnvelope = async (...args) => {
      const restored = await materialize(...args);
      await hosts.publish('restored');
      return restored;
    };
    const lifecycle = target.requireSpotManager().activationLifecycle;
    const discard = lifecycle.discardPreparation.bind(lifecycle);
    lifecycle.discardPreparation = async (activation) => {
      await hosts.publish('discarding');
      await discard(activation);
    };
    const source = hosts.relocation('A');
    const settle = source.settleSourceAuthority;
    const publishedAtTarget = deferred();
    hosts.beforeClose(publishedAtTarget.resolve);
    source.settleSourceAuthority = async (...args) => {
      await publishedAtTarget.promise;
      return await settle.apply(source, args);
    };
    preserveSource(source);
    const relocating = hosts.relocate('A');
    await step(commit.reached, relocating);
    assert.deepEqual(matchedByTarget(), []);
    await hosts.publish('direct');
    publishedAtTarget.resolve();
    assert.match(await relocating, /^Blocked\//);
    commit.release();
    await until(() => target.targetStages.size === 0, 'the target kept its staging');
    assert.deepEqual(await hosts.ask(), { host: 'A' });
    await hosts.publish('after');
    await hosts.ask();
    assert.deepEqual(hosts.sequence('B'), []);
    // The target matched publishes from its cutover until its discard, and no others.
    assert.deepEqual(matchedByTarget(), ['configured', 'decorated']);
    for (const marker of ['restored', 'discarding', 'after'])
      assert.deepEqual(hosts.received(marker), once('A'));
  });
}

for (const [mode, options] of [
  ['SpotWide', spotWide],
  ['PerActor', perActor]
]) {
  test(
    `a relocated ${mode} User Spot runs each publish its source accepted once on the target`,
    { timeout },
    async (t) => {
      const hosts = await sourceTargetPublisher(t, options);
      const commit = holdCommit(hosts, hosts.relocation('B'));
      const relocating = publishWhileRelocating(hosts);
      await step(commit.reached, relocating);
      // The boundary is fixed: the source no longer matches this publish and forwards none.
      await hosts.publish('after-boundary');
      assert.deepEqual(hosts.sequence('A'), ['running configured']);
      assert.deepEqual(hosts.sequence('B'), []);
      commit.release();
      assert.equal(await relocating, 'Relocated/None');
      await hosts.ask();
      assert.deepEqual(hosts.sequence('A'), ['running configured']);
      assert.deepEqual(
        hosts.sequence('B'),
        inOrder('queued', 'sealed', 'captured', 'restored', 'after-boundary')
      );
      for (const marker of ['queued', 'sealed', 'captured', 'restored'])
        assert.deepEqual(hosts.metadataOf(marker), [{ trace: marker }, { trace: marker }]);
    }
  );

  test(
    `a ${mode} source that keeps its Spot runs each accepted publish once and subscribes again`,
    { timeout },
    async (t) => {
      const hosts = await sourceTargetPublisher(t, options);
      const target = hosts.relocation('B');
      const commit = holdCommit(hosts, target);
      const source = hosts.relocation('A');
      preserveSource(source);
      const settle = source.settleSourceAuthority;
      const unmatched = deferred();
      hosts.beforeClose(unmatched.resolve);
      source.settleSourceAuthority = async (...args) => {
        await unmatched.promise;
        return await settle.apply(source, args);
      };
      const relocating = publishWhileRelocating(hosts);
      await step(commit.reached, relocating);
      await hosts.publish('unmatched');
      unmatched.resolve();
      assert.match(await relocating, /^Blocked\//);
      commit.release();
      await until(() => target.targetStages.size === 0, 'the target kept its staging');
      await hosts.publish('after');
      assert.deepEqual(await hosts.ask(), { host: 'A' });
      assert.deepEqual(hosts.sequence('A'), [
        'running configured',
        ...inOrder('queued', 'sealed', 'captured', 'restored', 'after')
      ]);
      assert.deepEqual(hosts.sequence('B'), []);
      for (const marker of ['queued', 'sealed', 'captured', 'restored'])
        assert.deepEqual(hosts.metadataOf(marker), [{ trace: marker }, { trace: marker }]);
    }
  );
}
