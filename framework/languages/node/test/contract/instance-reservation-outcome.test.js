'use strict';
// Location runtime §7.1, §10: messages that create an Instance Spot wait in memory. They run only
// after the Ready record was written, and the record decides a write whose reply was lost.
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const { SPOT, commitsSpot, fixture, reservesSpot } = require('./fixtures/instance-activation-host');

const unavailable = { kind: ZLinkFrameworkErrorKind.Unavailable };
const deadlineExceeded = { kind: ZLinkFrameworkErrorKind.DeadlineExceeded };
const DEADLINE_MS = 5000;

const reservationIds = (requests) =>
  requests.flatMap(({ mutations }) =>
    mutations
      .filter(({ kind, key }) => kind === 'put' && key.value.startsWith('authority\0'))
      .map(({ bytes }) => JSON.parse(Buffer.from(bytes).toString('utf8')).pendingCreation)
      .filter((pending) => pending !== null)
      .map(({ reservationId }) => reservationId)
  );

/** Gives the messages in order. Returns what ran and how each message ended. */
function receiveAll(host, records) {
  const admitted = [];
  const ended = Promise.allSettled(
    records.map((record, index) => host.receive(record, () => void admitted.push(index)))
  );
  return { admitted, ended };
}

async function untilMissing(f) {
  for (let turn = 0; turn < 200; turn++) {
    if ((await f.read()).kind === 'missing') return;
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.fail('The reservation was not deleted.');
}

function signal() {
  let set;
  const arrived = new Promise((resolve) => {
    set = resolve;
  });
  return { arrived, set };
}

for (const provider of [false, true]) {
  const label = provider ? 'provider' : 'in-memory';

  test(`${label}: messages that arrive during the activation run in order after one factory call`, async (t) => {
    const f = await fixture(t, provider);
    const host = await f.start('node-a', 'owner-1');
    const first = host.record();
    // The third message repeats the first operation while it is pending.
    const { admitted, ended } = receiveAll(host, [first, host.record(), first, host.record()]);
    host.onFactory = async () => assert.deepEqual(admitted, []);
    for (const { status } of await ended) assert.equal(status, 'fulfilled');
    assert.deepEqual(admitted, [0, 1, 3]);
    assert.equal(host.factories, 1);
    const ready = await f.read();
    assert.equal(ready.allocation.state, 'active');
    assert.equal(ready.pendingCreation, undefined);
    // An operation is compared only with pending ones.
    await host.receive(first, () => void admitted.push(2));
    assert.deepEqual(admitted, [0, 1, 3, 2]);
  });
}

test('the target continues its own reservation after the reply was lost', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.failNextWrite(reservesSpot, 'reply lost');
  const { admitted, ended } = receiveAll(host, [host.record(), host.record()]);
  for (const { status } of await ended) assert.equal(status, 'fulfilled');
  assert.deepEqual(admitted, [0, 1]);
  assert.equal(host.factories, 1);
  assert.equal(f.authorityWrites.filter(reservesSpot).length, 1);
});

test('a reservation that was not written is submitted again with the same identifier', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.failNextWrite(reservesSpot, 'write failed');
  await host.activate();
  assert.equal(host.factories, 1);
  const submitted = reservationIds(f.authorityWrites.filter(reservesSpot));
  assert.equal(submitted.length, 2);
  assert.equal(submitted[0], submitted[1]);
});

test('a lost reservation reply does not take the record of another node', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  const other = await f.start('node-b', 'owner-2');
  f.interceptNextWrite(reservesSpot, async () => {
    await other.activate();
    throw new Error('write failed');
  });
  await assert.rejects(host.activate(), unavailable);
  assert.equal(host.factories, 0);
  assert.equal(other.factories, 1);
  assert.equal((await f.read()).ownerId, 'owner-2');
});

test('a reservation is not continued under a new owner token', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.interceptNextWrite(reservesSpot, async (apply) => {
    await apply();
    f.endLeases();
    await host.renewToken();
    throw new Error('reply lost');
  });
  await assert.rejects(host.activate(), unavailable);
  assert.equal(host.factories, 0);
  await host.activate();
  assert.equal(host.factories, 1);
  assert.equal((await f.read()).ownerLeaseGeneration, host.owner.leaseGeneration);
});

test('a request that fails before its reservation leaves nothing', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.failReads((key) => key.value.startsWith('mesh-node\0'));
  await assert.rejects(host.activate(), unavailable);
  f.failReads(undefined);
  assert.equal((await f.read()).kind, 'missing');
  assert.equal(f.authorityWrites.length, 0);
  assert.equal(host.authority.settleReservations(), undefined);
  await host.activate();
  assert.equal(host.factories, 1);
});

for (const operationKind of ['send', 'request'])
  test(`a ${operationKind} whose deadline passes while the Store is read submits no reservation`, async (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
    const f = await fixture(t, true);
    const host = await f.start('node-a', 'owner-1');
    const reading = signal();
    const answer = signal();
    f.holdReads((key) => {
      if (!key.value.startsWith('mesh-node\0')) return undefined;
      reading.set();
      return answer.arrived;
    });
    const { admitted, ended } = receiveAll(host, [host.record(SPOT, 'room', operationKind)]);
    await reading.arrived;
    t.mock.timers.tick(DEADLINE_MS + 1);
    answer.set();
    for (const { reason } of await ended) assert.equal(reason?.kind, deadlineExceeded.kind);
    f.holdReads(undefined);

    await host.receive(host.record(), () => void admitted.push('next'));
    assert.deepEqual(admitted, ['next']);
    assert.equal(host.factories, 1);
    assert.equal(f.authorityWrites.filter(reservesSpot).length, 1);
    assert.equal(host.authority.settleReservations(), undefined);
  });

test('a reservation applied after the deadline is deleted at a later lease renewal', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  let applyLate;
  f.interceptNextWrite(reservesSpot, async (apply) => {
    applyLate = apply;
    f.failReads((key) => key.value.startsWith('authority\0'));
    throw new Error('write failed');
  });
  await assert.rejects(host.activate(), unavailable);
  f.failReads(undefined);
  t.mock.timers.setTime(Date.now() + DEADLINE_MS + 1);

  // One missing read does not prove that the write cannot arrive any more.
  await host.authority.settleReservations();
  assert.equal((await f.read()).kind, 'missing');
  await applyLate();
  assert.equal((await f.read()).allocation.state, 'reserved');
  await assert.rejects(host.activate(), unavailable);

  await host.authority.settleReservations();
  assert.equal((await f.read()).kind, 'missing');
  assert.equal(host.authority.settleReservations(), undefined);
  assert.equal(host.factories, 0);
  await host.activate();
  assert.equal(host.factories, 1);
});

test('a lease renewal keeps the reservation of a request that is still running', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.interceptNextWrite(reservesSpot, async (apply) => {
    await apply();
    await host.authority.settleReservations();
    throw new Error('reply lost');
  });
  await host.activate();
  assert.equal(host.factories, 1);
  assert.equal(f.authorityWrites.filter(reservesSpot).length, 1);
});

test('a lease renewal deletes a reservation whose deletion failed', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  host.onFactory = async () => {
    f.failNextWrite(() => true, 'write failed');
    throw new Error('factory failed');
  };
  await assert.rejects(host.activate(), /factory failed/);
  assert.equal((await f.read()).allocation.state, 'reserved');
  await host.authority.settleReservations();
  assert.equal((await f.read()).kind, 'missing');
  assert.equal(host.authority.settleReservations(), undefined);
});

test('a lease renewal deletes a reservation that its own deletion left in the Store', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  host.onFactory = async () => {
    f.hideReads((key) => key.value.startsWith('mesh-node\0'));
    throw new Error('factory failed');
  };
  await assert.rejects(host.activate(), /factory failed/);
  f.hideReads(undefined);
  assert.equal((await f.read()).allocation.state, 'reserved');
  await host.authority.settleReservations();
  assert.equal((await f.read()).kind, 'missing');
  assert.equal(host.authority.settleReservations(), undefined);
});

test('an unreadable record does not keep a lease renewal from the other reservations', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  host.onFactory = async () => {
    f.failNextWrite(() => true, 'write failed');
    throw new Error('factory failed');
  };
  for (const spotId of ['damaged-room', SPOT])
    await assert.rejects(host.activate(spotId), /factory failed/);
  await f.rows.write({
    conditions: [],
    mutations: [
      {
        kind: 'put',
        key: { value: 'authority\0spot\0damaged-room' },
        bytes: Buffer.from('damaged')
      }
    ]
  });
  await assert.rejects(host.authority.settleReservations(), {
    kind: ZLinkFrameworkErrorKind.DataLost
  });
  assert.equal((await f.read()).kind, 'missing');
});

test('the record decides a Ready write whose reply was lost', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.failNextWrite(commitsSpot, 'reply lost');
  const { admitted, ended } = receiveAll(host, [host.record(), host.record()]);
  for (const { status } of await ended) assert.equal(status, 'fulfilled');
  assert.deepEqual(admitted, [0, 1]);
  assert.equal(host.factories, 1);
  assert.equal(host.discards, 0);
  assert.equal((await f.read()).allocation.state, 'active');
});

test('a missing Ready reservation ends all three waiting messages before dispatch', async (t) => {
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.interceptNextWrite(commitsSpot, async () => {
    const current = await f.read();
    assert.equal(current.allocation.state, 'reserved');
    const result = await f.store.abort({
      key: { kind: 'instance_spot', globalId: SPOT },
      reservationId: current.pendingCreation.reservationId,
      expectedStoreVersion: current.storeVersion.value,
      target: { meshName: 'mesh', nodeRid: 'node-a', nodeLifecycleGeneration: 1n, owner: host.owner }
    });
    assert.equal(result.kind, 'aborted');
    throw new Error('write failed');
  });
  const { admitted, ended } = receiveAll(host, [host.record(), host.record(), host.record()]);
  for (const { status, reason } of await ended) {
    assert.equal(status, 'rejected');
    assert.equal(reason.kind, unavailable.kind);
  }
  assert.deepEqual(admitted, []);
  assert.equal(host.discards, 1);
  assert.equal((await f.read()).kind, 'missing');
  await host.receive(host.record(), () => void admitted.push('next'));
  assert.deepEqual(admitted, ['next']);
  assert.equal(host.factories, 2);
});

test('Instance Ready keeps the first materialization after the initiating deadline', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  const first = host.record();
  f.interceptNextWrite(commitsSpot, async () => {
    t.mock.timers.tick(DEADLINE_MS + 1);
    assert.ok(BigInt(Date.now()) > first.deadlineUnixMs);
    throw new Error('write failed');
  });
  const { admitted, ended } = receiveAll(host, [first, host.record(), host.record()]);
  for (const { status } of await ended) assert.equal(status, 'fulfilled');
  assert.deepEqual(admitted, [0, 1, 2]);
  assert.equal((await f.read()).allocation.state, 'active');
  await host.receive(host.record(), () => void admitted.push('next'));
  assert.deepEqual(admitted, [0, 1, 2, 'next']);
  assert.equal(host.factories, 1);
  assert.equal(host.discards, 0);
});

test('the deadline of the first request ends the activation and what joined it', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  const entered = signal();
  const release = signal();
  host.onFactory = async () => {
    entered.set();
    await release.arrived;
  };
  const { admitted, ended } = receiveAll(host, [
    host.record(SPOT, 'room', 'request'),
    host.record()
  ]);
  await entered.arrived;
  t.mock.timers.tick(DEADLINE_MS + 1);
  for (const { reason } of await ended) assert.equal(reason?.kind, deadlineExceeded.kind);
  release.set();
  await untilMissing(f);
  assert.equal(f.authorityWrites.filter(commitsSpot).length, 0);
  assert.deepEqual(admitted, []);

  host.onFactory = async () => assert.deepEqual(admitted, []);
  await host.receive(host.record(), () => void admitted.push('next'));
  assert.deepEqual(admitted, ['next']);
  assert.equal(host.factories, 2);
});

test('a request that ended at its deadline does not run when the Store answers later', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  await host.activate();
  const reading = signal();
  const answer = signal();
  f.holdReads((key) => {
    if (!key.value.startsWith('authority\0')) return undefined;
    reading.set();
    return answer.arrived;
  });
  const { admitted, ended } = receiveAll(host, [host.record(SPOT, 'room', 'request')]);
  await reading.arrived;
  t.mock.timers.tick(DEADLINE_MS + 1);
  for (const { reason } of await ended) assert.equal(reason?.kind, deadlineExceeded.kind);

  // The next message starts its own read, which the late answer must not end.
  const next = receiveAll(host, [host.record()]);
  answer.set();
  for (const { status } of await next.ended) assert.equal(status, 'fulfilled');
  assert.deepEqual(next.admitted, [0]);
  assert.deepEqual(admitted, []);
});

test('a deadline that passes after the Ready write was submitted does not end the activation', async (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  f.interceptNextWrite(commitsSpot, async (apply) => {
    t.mock.timers.tick(DEADLINE_MS + 1);
    return apply();
  });
  let admitted = 0;
  await host.receive(host.record(SPOT, 'room', 'request'), () => void admitted++);
  assert.equal(admitted, 1);
  assert.equal((await f.read()).allocation.state, 'active');
});

test('Ready is not submitted when the deadline passed before its timer ran', async (t) => {
  // Only the clock moves, so the timer of the deadline has not run yet.
  t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
  const f = await fixture(t, true);
  const host = await f.start('node-a', 'owner-1');
  host.onFactory = async () => t.mock.timers.setTime(Date.now() + DEADLINE_MS + 1);
  await assert.rejects(
    host.receive(host.record(SPOT, 'room', 'request'), () => assert.fail('nothing runs')),
    deadlineExceeded
  );
  await untilMissing(f);
  assert.equal(f.authorityWrites.filter(commitsSpot).length, 0);
});
