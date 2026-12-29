'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { ShutdownObservation } = require('../../packages/framework/dist/runtime/host/shutdown-observation');

test('Host relocation section 14 diagnostic intervals', (t) => {
  t.mock.timers.enable({ apis: ['setInterval'] });
  let now = 200;
  const records = [];
  const running = [
    { owner: 'spot-a', kind: 'handler', name: 'first', started: 100 },
    { owner: 'host', kind: 'worker', name: 'second', started: 120 }
  ];
  const observation = new ShutdownObservation(
    () => running,
    (record) => records.push(record),
    () => now
  );
  observation.start();
  assert.deepEqual(records[0].map(item => item.elapsedMs), [100, 80]);
  running.shift();
  now += 30000;
  t.mock.timers.tick(29999);
  assert.equal(records.length, 1);
  t.mock.timers.tick(1);
  assert.deepEqual(records[1], [{ owner: 'host', kind: 'worker', name: 'second', elapsedMs: 30080 }]);
  running.length = 0;
  t.mock.timers.tick(30000);
  assert.equal(records.length, 2);
  observation.stop();
  running.push({ owner: 'host', kind: 'handler', name: 'next', started: now });
  t.mock.timers.tick(30000);
  assert.equal(records.length, 2);
});

test('Host relocation section 14 lease scope', async () => {
  const { StoreProviderLifetime, StoreHandoffError } =
    require('../../packages/framework/dist/runtime/locations/store-provider-lifetime');
  const store = new StoreProviderLifetime({});
  const renew = new AbortController();
  const read = async () => 'observed';
  store.expire(new Error('deadline'));
  await assert.rejects(store.invoke(read, []), StoreHandoffError);
  StoreProviderLifetime.markRenewal(renew.signal);
  assert.equal(await store.invoke(read, [], renew.signal), 'observed');
  store.stopRenewals();
  await assert.rejects(store.invoke(read, [], renew.signal), StoreHandoffError);
  await store.dispose();
});
