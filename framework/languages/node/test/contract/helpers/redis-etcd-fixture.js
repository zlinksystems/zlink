const assert = require('node:assert/strict');
const { createHash, randomUUID } = require('node:crypto');
const { setTimeout: delay } = require('node:timers/promises');
const { ErrorReply } = require('redis');
const { testRedisUrl, connectTestRedis } = require('./test-redis');
const {
  ZLinkRedisLocationStore,
  ZLinkRedisRelocationStore
} = require('../../../packages/framework-locations-redis/dist');
const { ZLinkEtcdLocationStore } = require('../../../packages/framework-locations-etcd/dist');
const {
  keys,
  encodeClock
} = require('../../../packages/framework-locations-etcd/dist/internal/encoding');

const redisClockSlackMs = 2000;
const clockScripts = new Map();
const digest = (source) => createHash('sha1').update(source).digest('hex');

function clockScript(source) {
  const original = digest(source);
  let script = clockScripts.get(original);
  if (script === undefined) {
    const text = source.replace(
      "local time = redis.call('TIME')",
      `local now = tonumber(ARGV[#ARGV - 1])
if ARGV[#ARGV] == 'expiry' then
    assert(redis.call('PEXPIRETIME', KEYS[1]) == now)
    assert(redis.call('PTTL', KEYS[1]) > 0)
end
local time = {math.floor(now / 1000), (now % 1000) * 1000}`
    );
    assert.notEqual(text, source);
    script = { text, digest: digest(text) };
    clockScripts.set(original, script);
  }
  return script;
}

async function redisTime(client, timeout = redisClockSlackMs) {
  const [seconds, microseconds] = await client.sendCommand(['TIME'], {
    abortSignal: AbortSignal.timeout(Math.max(1, Math.ceil(timeout)))
  });
  return Number(seconds) * 1000 + Math.floor(Number(microseconds) / 1000);
}

async function waitForRedisTime(client, target) {
  let now = await redisTime(client);
  const deadline = performance.now() + Math.max(0, target - now) + redisClockSlackMs;
  while (now < target) {
    await delay(Math.min(target - now, deadline - performance.now()));
    const remaining = deadline - performance.now();
    assert.ok(remaining > 0, 'Redis TIME did not reach the expiry target');
    now = await redisTime(client, remaining);
  }
}

async function redisFixture(t) {
  const client = await connectTestRedis(t);
  if (!client) return;
  const keyPrefix = `spi-${randomUUID()}`;
  const stores = [];
  const create =
    (Store) =>
    (url = testRedisUrl, operationTimeoutMs) => {
      const store = new Store({ url, keyPrefix, operationTimeoutMs });
      stores.push(store);
      return store;
    };
  const createLocation = create(ZLinkRedisLocationStore);
  const createRelocation = create(ZLinkRedisRelocationStore);
  function atScriptTime(Store, now, clockPoint = 'store') {
    const store = new Store({
      keyPrefix,
      client: {
        isReady: true,
        async sendCommand(parts, options) {
          const [command, script, ...args] = parts;
          // Only the scripts read the clock.
          if (command === 'DEL') return client.sendCommand(parts, options);
          const withClock = [...args, String(now), clockPoint];
          if (command === 'EVALSHA') {
            const known = clockScripts.get(script);
            if (known === undefined) throw new ErrorReply('NOSCRIPT fixture supplies TIME');
            return client.sendCommand(['EVALSHA', known.digest, ...withClock], options);
          }
          assert.equal(command, 'EVAL');
          return client.sendCommand(
            ['EVAL', clockScript(script.toString()).text, ...withClock],
            options
          );
        }
      }
    });
    stores.push(store);
    return store;
  }
  let blobClockOffset = 0;
  // Only the Redis TTL expires a relocation blob; the scripts never compare it with their clock.
  async function moveBlobClockTo(now) {
    const offset = now - (await redisTime(client));
    const pattern = { MATCH: `${keyPrefix}:{zlink-relocation-v1}:blob:*` };
    // SCAN may return a key twice; its expiry moves once.
    const blobs = new Set();
    for await (const page of client.scanIterator(pattern)) page.forEach((blob) => blobs.add(blob));
    for (const blob of blobs) {
      const expiresAt = (await client.pExpireTime(blob)) - (offset - blobClockOffset);
      await client.pExpireAt(blob, expiresAt, 'XX');
    }
    blobClockOffset = offset;
  }
  t.after(async () => {
    try {
      for (const store of stores) await store.dispose();
    } finally {
      try {
        for await (const page of client.scanIterator({ MATCH: `${keyPrefix}:*` })) {
          if (page.length) await client.del(page);
        }
      } finally {
        await client.quit();
      }
    }
  });
  return {
    location: createLocation(),
    createLocation,
    relocation: createRelocation(),
    createRelocation,
    endpoint: testRedisUrl,
    responseMarker: (payload) => payload,
    advanceClockTo: (target) => waitForRedisTime(client, target),
    async atStoreTime(now, apply) {
      await moveBlobClockTo(now);
      return apply({
        location: atScriptTime(ZLinkRedisLocationStore, now),
        relocation: atScriptTime(ZLinkRedisRelocationStore, now)
      });
    },
    async atRelocationExpiry(expiresAt, apply, reference) {
      // Supply the expired clock reading while Redis still reports a positive PTTL.
      const store = atScriptTime(ZLinkRedisRelocationStore, expiresAt.getTime(), 'expiry');
      try {
        const result = await apply(store, reference);
        assert.deepEqual(result.storeNow, expiresAt);
        return result;
      } finally {
        await store.dispose();
      }
    }
  };
}

async function etcdFixture(t) {
  const endpoint = process.env.ZLINK_ETCD_TEST_ENDPOINT;
  if (!endpoint) {
    t.skip('ZLINK_ETCD_TEST_ENDPOINT is required for the etcd SPI contract');
    return;
  }
  const namespace = `spi-${randomUUID()}`;
  const namespaceKeys = keys(namespace);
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
  async function raw(operation, parameters) {
    const response = await fetch(new URL(`/v3/kv/${operation}`, endpoint), {
      method: 'POST',
      body: JSON.stringify(parameters)
    });
    assert.ok(response.ok, await response.text());
  }
  async function advanceClockTo(target) {
    await raw('put', {
      key: namespaceKeys.clock.toString('base64'),
      value: encodeClock(BigInt(target)).toString('base64')
    });
  }
  await advanceClockTo(1_700_000_000_000n);
  t.after(async () => {
    for (const store of stores) await store.dispose();
    await raw('deleterange', {
      key: namespaceKeys.namespacePrefix.toString('base64'),
      range_end: Buffer.from(namespace + '\x01').toString('base64')
    });
  });
  const location = createLocation();
  return {
    location,
    async atStoreTime(now, apply) {
      await advanceClockTo(now);
      return apply({ location });
    },
    createLocation,
    endpoint,
    responseMarker: (payload) => payload
  };
}

module.exports = { redisFixture, etcdFixture };
