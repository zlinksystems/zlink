'use strict';

const { randomUUID } = require('node:crypto');
const { ZLinkEtcdLocationStore } = require('../../../packages/framework-locations-etcd/dist');
const { EtcdClient } = require('../../../packages/framework-locations-etcd/dist/internal/client');
const {
  keys,
  encodeClock,
  prefixEnd
} = require('../../../packages/framework-locations-etcd/dist/internal/encoding');

function testEtcdEndpoint() {
  const raw = process.env.ZLINK_ETCD_TEST_ENDPOINT || process.env.ZLINK_ETCD_ENDPOINTS;
  if (!raw) return undefined;
  const first = raw
    .split(',')
    .map((entry) => entry.trim())
    .find(Boolean);
  if (!first) return undefined;
  return first.includes('://') ? first : `http://${first}`;
}

async function deleteEtcdNamespace(endpoint, namespace) {
  const namespaceKeys = keys(namespace);
  const client = new EtcdClient({ endpoints: [endpoint], namespace });
  try {
    await client.rpc(
      'KV',
      'deleteRange',
      {
        key: namespaceKeys.namespacePrefix,
        range_end: prefixEnd(namespaceKeys.namespacePrefix)
      },
      client.operation()
    );
  } finally {
    client.close();
  }
}

async function prepareEtcdNamespace(
  endpoint,
  namespace,
  { clockMs = 1_700_000_000_000n, tickClock = false } = {}
) {
  const namespaceKeys = keys(namespace);
  const client = new EtcdClient({ endpoints: [endpoint], namespace });
  const raw = (method, request) => client.rpc('KV', method, request, client.operation());
  let stopped = false;
  let timer;
  let inFlight;

  async function advanceClockTo(target) {
    await raw('put', {
      key: namespaceKeys.clock,
      value: encodeClock(BigInt(target))
    });
  }

  try {
    await advanceClockTo(tickClock ? BigInt(Date.now()) : BigInt(clockMs));
  } catch (error) {
    client.close();
    throw error;
  }

  if (tickClock) {
    const schedule = () => {
      if (stopped) return;
      timer = setTimeout(() => {
        if (stopped) return;
        inFlight = advanceClockTo(BigInt(Date.now()))
          .catch(() => {})
          .finally(schedule);
      }, 50);
      timer.unref?.();
    };
    schedule();
  }

  return {
    endpoint,
    namespace,
    advanceClockTo,
    async close() {
      stopped = true;
      if (timer !== undefined) clearTimeout(timer);
      await inFlight;
      client.close();
    },
    async dispose() {
      stopped = true;
      if (timer !== undefined) clearTimeout(timer);
      await inFlight;
      try {
        await raw('deleteRange', {
          key: namespaceKeys.namespacePrefix,
          range_end: prefixEnd(namespaceKeys.namespacePrefix)
        });
      } finally {
        client.close();
      }
    }
  };
}

async function etcdFixture(
  t,
  { namespacePrefix = 'spi', clockMs = 1_700_000_000_000n, tickClock = false } = {}
) {
  const endpoint = testEtcdEndpoint();
  if (!endpoint) {
    t.skip('ZLINK_ETCD_TEST_ENDPOINT is required for the etcd Store contract');
    return;
  }
  const namespace = `${namespacePrefix}-${randomUUID()}`;
  const stores = [];
  const createLocation = (address = endpoint, operationTimeoutMs) => {
    const store = new ZLinkEtcdLocationStore({
      endpoints: [address],
      namespace,
      operationTimeoutMs
    });
    stores.push(store);
    return store;
  };
  const handle = await prepareEtcdNamespace(endpoint, namespace, { clockMs, tickClock });
  t.after(async () => {
    try {
      await Promise.all(stores.map((store) => store.dispose()));
    } finally {
      await handle.dispose();
    }
  });
  const location = createLocation();
  return {
    location,
    async atStoreTime(now, apply) {
      await handle.advanceClockTo(now);
      return apply({ location });
    },
    createLocation,
    endpoint,
    namespace,
    advanceClockTo: handle.advanceClockTo,
    responseMarker: (payload) => payload
  };
}

module.exports = {
  testEtcdEndpoint,
  prepareEtcdNamespace,
  deleteEtcdNamespace,
  etcdFixture
};
