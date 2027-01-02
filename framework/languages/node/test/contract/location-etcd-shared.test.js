const test = require('node:test');
const assert = require('node:assert/strict');
const grpc = require('@grpc/grpc-js');
const deferred = require('./helpers/deferred.cjs');
const { ZLinkEtcdLocationStore } = require('../../packages/framework-locations-etcd/dist');
const { protoDefinition } = require('../../packages/framework-locations-etcd/dist/internal/client');
const {
  encodeClock,
  encodeMetadata
} = require('../../packages/framework-locations-etcd/dist/internal/encoding');

const key = { value: 'count' };
const add = (delta, limit = 100n) => ({
  conditions: [{ kind: 'sumAtMost', keys: [key], delta, limit }],
  mutations: [{ kind: 'add', key, delta }]
});

const applied = { succeeded: true, header: { cluster_id: '1', revision: '3' } };

async function startFixture(t, txnHandler, options = {}) {
  const server = new grpc.Server();
  const definitions = grpc.loadPackageDefinition(protoDefinition()).etcdserverpb;
  server.addService(definitions.KV.service, {
    txn(call, callback) {
      Promise.resolve(txnHandler(call.request)).then(
        (response) => callback(null, response),
        (error) => callback(error)
      );
    }
  });
  const port = await new Promise((resolve, reject) =>
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (error, bound) =>
      error ? reject(error) : resolve(bound)
    )
  );
  const store = new ZLinkEtcdLocationStore({
    namespace: 'shared',
    endpoints: [`http://127.0.0.1:${port}`],
    ...options
  });
  t.after(async () => {
    await store.dispose();
    server.forceShutdown();
  });
  return store;
}

function emptyRead(request, revision = '2') {
  return {
    header: { cluster_id: '1', revision },
    responses: request.success.map((_, i) => ({
      response_range: { kvs: i === 0 ? [{ value: encodeClock(10n) }] : [] }
    }))
  };
}

function fixture(t, apply, read = () => {}, options = {}) {
  return startFixture(
    t,
    async (request) => {
      if (request.compare && request.compare.length > 0) return apply(request);
      await read(request);
      return emptyRead(request);
    },
    options
  );
}

test('shared adds retain independent outcomes and write the final counter once', async (t) => {
  let calls = 0;
  const store = await fixture(t, (txn) => {
    calls++;
    assert.equal(txn.success.length, 2);
    assert.equal(txn.success[1].request_put.value.toString(), '5');
    return applied;
  });
  const results = await Promise.all([
    store.write(add(2n)),
    store.write(add(1n, 2n)),
    store.write(add(-3n)),
    store.write(add(3n))
  ]);
  assert.deepEqual(
    results.map((r) => r.kind),
    ['applied', 'conflict', 'corrupt', 'applied']
  );
  assert.equal(calls, 1);
});

for (const phase of ['read', 'apply']) {
  test('abort during ' + phase + ' affects only the caller', async (t) => {
    const controller = new AbortController();
    const store = await fixture(
      t,
      (txn) => {
        if (phase === 'apply') controller.abort();
        assert.equal(txn.success[1].request_put.value.toString(), phase === 'read' ? '3' : '5');
        return applied;
      },
      () => {
        if (phase === 'read') controller.abort();
      }
    );
    const first = assert.rejects(store.write(add(2n), controller.signal), /stopped/);
    const second = store.write(add(3n));
    await first;
    assert.equal((await second).kind, 'applied');
  });
}

test('lost reply rejects applied writes and dependent decisions', async (t) => {
  const store = await fixture(t, () => {
    throw Object.assign(new Error('lost reply'), { code: grpc.status.UNAVAILABLE });
  });
  const results = await Promise.allSettled([
    store.write(add(2n)),
    store.write(add(1n, 2n)),
    store.write(add(-3n))
  ]);
  for (const result of results) assert.equal(result.status, 'rejected');
});

test('expired caller is removed before commit', async (t) => {
  let fakeNow = Date.now();
  t.mock.method(Date, 'now', () => fakeNow);
  const firstApplyStarted = deferred();
  const releaseFirstApply = deferred();
  const secondReadStarted = deferred();
  const releaseSecondRead = deferred();
  let applyCount = 0;
  let readCount = 0;
  const store = await startFixture(t, async (request) => {
    if (request.compare && request.compare.length > 0) {
      applyCount++;
      if (applyCount === 1) {
        firstApplyStarted.resolve();
        await releaseFirstApply.promise;
        return applied;
      }
      assert.equal(request.success[1].request_put.value.toString(), '3');
      return applied;
    }
    readCount++;
    if (readCount === 2) {
      secondReadStarted.resolve();
      await releaseSecondRead.promise;
    }
    return emptyRead(request);
  });
  try {
    const blocker = store.write(add(1n));
    await firstApplyStarted.promise;
    // Queue first caller early so it expires during the shared read, while the second caller stays live.
    const expiring = store.write(add(2n));
    fakeNow += 2500;
    const survivor = store.write(add(3n));
    releaseFirstApply.resolve();
    await blocker;
    await secondReadStarted.promise;
    fakeNow += 2500;
    releaseSecondRead.resolve();
    await Promise.all([
      assert.rejects(expiring, /failed/),
      survivor.then((r) => assert.equal(r.kind, 'applied'))
    ]);
    assert.equal(readCount, 3);
    assert.equal(applyCount, 2);
  } finally {
    releaseFirstApply.resolve();
    releaseSecondRead.resolve();
  }
});

test('failed compare retries every decision based on an earlier add', async (t) => {
  let calls = 0;
  const store = await fixture(t, (txn) => {
    assert.equal(txn.compare.length, 3);
    return ++calls === 1
      ? { succeeded: false, header: { cluster_id: '1', revision: '2' } }
      : applied;
  });
  const extra = { value: 'guard' };
  const request = add(1n, 2n);
  request.conditions.push({ kind: 'missing', key: extra });
  const results = await Promise.all([store.write(add(2n)), store.write(request)]);
  assert.deepEqual(
    results.map((r) => r.kind),
    ['applied', 'conflict']
  );
  assert.equal(calls, 2);
});

test('failed compare reevaluates dependent decisions from the next read', async (t) => {
  let applies = 0;
  let metaReads = 0;
  const store = await startFixture(t, async (body) => {
    if (body.compare && body.compare.length > 0) {
      applies++;
      return applies === 1
        ? { succeeded: false, header: { cluster_id: '1', revision: '2' } }
        : applied;
    }
    const isPayloadRead = body.success.every((op) => op.request_range.key.includes('\0p\0'));
    if (isPayloadRead) {
      return {
        header: { cluster_id: '1', revision: '3' },
        responses: body.success.map(() => ({
          response_range: { kvs: [{ value: Buffer.from('2'), mod_revision: '2' }] }
        }))
      };
    }
    metaReads++;
    return {
      header: { cluster_id: '1', revision: String(metaReads + 1) },
      responses: body.success.map((op, i) => {
        if (i === 0) return { response_range: { kvs: [{ value: encodeClock(10n) }] } };
        if (metaReads === 2 && op.request_range.key.toString().endsWith('count')) {
          return {
            response_range: {
              kvs: [
                {
                  value: encodeMetadata({ hasExpiry: false, expiresAtMs: 0n, payloadLength: 1 }),
                  mod_revision: '2'
                }
              ]
            }
          };
        }
        return { response_range: { kvs: [] } };
      })
    };
  });
  // Attempt 1: count=0 -> add(1) ok (1), add(2, limit=3) ok (3); compare fails.
  // Attempt 2: count=2 -> add(1) ok (3), add(2, limit=3) conflicts (5 > 3).
  const results = await Promise.all([store.write(add(1n, 10n)), store.write(add(2n, 3n))]);
  assert.deepEqual(
    results.map((r) => r.kind),
    ['applied', 'conflict']
  );
  assert.equal(applies, 2);
});

test('settled missing conflict is not applied after a failed compare retry', async (t) => {
  let reads = 0;
  let applies = 0;
  const x = { value: 'x' };
  const y = { value: 'y' };
  const store = await startFixture(t, async (body) => {
    if (body.compare && body.compare.length > 0) {
      applies++;
      if (applies === 1) return { succeeded: false, header: { cluster_id: '1', revision: '2' } };
      const keys = body.success.map((op) => op.request_put?.key?.toString() ?? '');
      assert.equal(
        keys.some((k) => k.endsWith('\0x')),
        false
      );
      assert.equal(
        keys.some((k) => k.endsWith('\0y')),
        true
      );
      return applied;
    }
    reads++;
    return {
      header: { cluster_id: '1', revision: String(reads + 1) },
      responses: body.success.map((op, i) => {
        if (i === 0) return { response_range: { kvs: [{ value: encodeClock(10n) }] } };
        if (reads === 1 && op.request_range.key.toString().endsWith('\0x')) {
          return {
            response_range: {
              kvs: [
                {
                  value: encodeMetadata({ hasExpiry: false, expiresAtMs: 0n, payloadLength: 1 }),
                  mod_revision: '2'
                }
              ]
            }
          };
        }
        return { response_range: { kvs: [] } };
      })
    };
  });
  const conflict = {
    conditions: [{ kind: 'missing', key: x }],
    mutations: [
      { kind: 'put', key: x, bytes: new Uint8Array([1]) },
      { kind: 'add', key, delta: 1n }
    ]
  };
  const addY = {
    conditions: [{ kind: 'sumAtMost', keys: [y], delta: 1n, limit: 10n }],
    mutations: [{ kind: 'add', key: y, delta: 1n }]
  };
  const results = await Promise.all([store.write(conflict), store.write(addY)]);
  assert.deepEqual(
    results.map((r) => r.kind),
    ['conflict', 'applied']
  );
  assert.equal(applies, 2);
});

test('noncanonical counter payload is corrupt while another counter applies', async (t) => {
  const other = { value: 'other' };
  const store = await startFixture(t, async (body) => {
    if (body.compare && body.compare.length > 0) return applied;
    const isPayloadRead = body.success.every((op) => op.request_range.key.includes('\0p\0'));
    if (isPayloadRead) {
      return {
        header: { cluster_id: '1', revision: '2' },
        responses: body.success.map(() => ({
          response_range: { kvs: [{ value: Buffer.from('01'), mod_revision: '2' }] }
        }))
      };
    }
    return {
      header: { cluster_id: '1', revision: '2' },
      responses: body.success.map((op, i) => {
        if (i === 0) return { response_range: { kvs: [{ value: encodeClock(10n) }] } };
        if (op.request_range.key.toString().endsWith('\0count')) {
          return {
            response_range: {
              kvs: [
                {
                  value: encodeMetadata({ hasExpiry: false, expiresAtMs: 0n, payloadLength: 2 }),
                  mod_revision: '2'
                }
              ]
            }
          };
        }
        return { response_range: { kvs: [] } };
      })
    };
  });
  const results = await Promise.all([
    store.write(add(1n)),
    store.write({
      conditions: [{ kind: 'sumAtMost', keys: [other], delta: 1n, limit: 10n }],
      mutations: [{ kind: 'add', key: other, delta: 1n }]
    })
  ]);
  assert.deepEqual(
    results.map((r) => r.kind),
    ['corrupt', 'applied']
  );
});

test('corrupt counter discards its writes without affecting sibling add and opaque put', async (t) => {
  const bad = { value: 'bad' };
  const other = { value: 'other' };
  let applies = 0;
  const store = await startFixture(t, async (body) => {
    if (body.compare && body.compare.length > 0) {
      applies++;
      const puts = body.success.map((op) => op.request_put?.key?.toString() ?? '');
      assert.equal(
        puts.some((k) => k.endsWith('\0p\0opaque')),
        false
      );
      assert.equal(
        puts.some((k) => k.endsWith('\0bad')),
        false
      );
      assert.equal(
        puts.some((k) => k.endsWith('\0p\0other')),
        true
      );
      assert.equal(
        puts.some((k) => k.endsWith('\0p\0other-opaque')),
        true
      );
      return applied;
    }
    const isPayloadRead = body.success.every((op) => op.request_range.key.includes('\0p\0'));
    if (isPayloadRead) {
      return {
        header: { cluster_id: '1', revision: '2' },
        responses: body.success.map(() => ({
          response_range: { kvs: [{ value: Buffer.from('01'), mod_revision: '2' }] }
        }))
      };
    }
    return {
      header: { cluster_id: '1', revision: '2' },
      responses: body.success.map((op, i) => {
        if (i === 0) return { response_range: { kvs: [{ value: encodeClock(10n) }] } };
        if (op.request_range.key.toString().endsWith('\0bad')) {
          return {
            response_range: {
              kvs: [
                {
                  value: encodeMetadata({ hasExpiry: false, expiresAtMs: 0n, payloadLength: 2 }),
                  mod_revision: '2'
                }
              ]
            }
          };
        }
        return { response_range: { kvs: [] } };
      })
    };
  });
  const results = await Promise.all([
    store.write({
      conditions: [],
      mutations: [
        { kind: 'put', key: { value: 'opaque' }, bytes: Buffer.from('must-not-apply') },
        { kind: 'add', key: bad, delta: 1n }
      ]
    }),
    store.write({
      conditions: [],
      mutations: [
        { kind: 'add', key: other, delta: 1n },
        { kind: 'put', key: { value: 'other-opaque' }, bytes: Buffer.from('keep-me') }
      ]
    })
  ]);
  assert.deepEqual(
    results.map((r) => r.kind),
    ['corrupt', 'applied']
  );
  assert.equal(applies, 1);
});

test('a queued add cancelled before its first RPC is excluded while a sibling applies', async (t) => {
  const firstApplyStarted = deferred();
  const releaseFirstApply = deferred();
  let applies = 0;
  let reads = 0;
  const cancelledKey = { value: 'cancelled' };
  const survivorKey = { value: 'survivor' };
  const store = await startFixture(t, async (body) => {
    if (body.compare && body.compare.length > 0) {
      applies++;
      if (applies === 1) {
        firstApplyStarted.resolve();
        await releaseFirstApply.promise;
      } else {
        const puts = body.success.map((op) => op.request_put?.key?.toString() ?? '');
        assert.equal(
          puts.some((k) => k.endsWith('\0cancelled')),
          false
        );
        assert.equal(
          puts.some((k) => k.endsWith('\0survivor')),
          true
        );
      }
      return applied;
    }
    reads++;
    const ranges = body.success.map((op) => op.request_range.key.toString());
    if (reads === 1) return emptyRead(body);
    assert.equal(
      ranges.some((k) => k.endsWith('\0cancelled')),
      false
    );
    assert.equal(
      ranges.some((k) => k.endsWith('\0survivor')),
      true
    );
    return emptyRead(body);
  });
  const blocker = store.write(add(1n));
  const blockerResult = blocker.catch((error) => ({ error }));
  try {
    let timeout;
    try {
      await Promise.race([
        firstApplyStarted.promise,
        new Promise((_, reject) => {
          timeout = setTimeout(() => reject(new Error('first apply RPC did not start')), 2_000);
        })
      ]);
    } finally {
      clearTimeout(timeout);
    }
    const controller = new AbortController();
    const cancelled = store.write(
      {
        conditions: [{ kind: 'sumAtMost', keys: [cancelledKey], delta: 2n, limit: 100n }],
        mutations: [{ kind: 'add', key: cancelledKey, delta: 2n }]
      },
      controller.signal
    );
    const survivor = store.write({
      conditions: [{ kind: 'sumAtMost', keys: [survivorKey], delta: 3n, limit: 100n }],
      mutations: [{ kind: 'add', key: survivorKey, delta: 3n }]
    });
    controller.abort();
    const cancelledRejection = assert.rejects(cancelled, /stopped/);
    releaseFirstApply.resolve();
    const blockerOutcome = await blockerResult;
    if (blockerOutcome?.error) throw blockerOutcome.error;
    await cancelledRejection;
    assert.equal((await survivor).kind, 'applied');
    assert.equal(applies, 2);
    assert.equal(reads, 2);
  } finally {
    releaseFirstApply.resolve();
    await blockerResult;
  }
});

test('a later non-counter condition starts a new transaction', async (t) => {
  let calls = 0;
  const store = await fixture(t, () => {
    calls++;
    return applied;
  });
  await Promise.all([
    store.write(add(1n)),
    store.write({ conditions: [{ kind: 'missing', key }], mutations: [{ kind: 'delete', key }] })
  ]);
  assert.equal(calls, 2);
});

test('a put completes while the shared add is waiting for its apply reply', async (t) => {
  const started = deferred();
  const reply = deferred();
  let calls = 0;
  const store = await fixture(t, () => {
    if (++calls === 1) {
      started.resolve();
      return reply.promise;
    }
    return applied;
  });
  const counter = store.write(add(1n));
  try {
    await started.promise;
    const result = await store.write({
      conditions: [],
      mutations: [{ kind: 'put', key: { value: 'owner' }, bytes: Buffer.from('lease') }]
    });
    assert.equal(result.kind, 'applied');
  } finally {
    reply.resolve(applied);
    await counter;
  }
});

test('missing after a put splits two counter writes', async (t) => {
  const x = { value: 'x' };
  let calls = 0;
  const store = await fixture(t, () => {
    calls++;
    return applied;
  });
  const first = add(1n);
  first.mutations.push({ kind: 'put', key: x, bytes: Buffer.from('x') });
  const second = add(1n);
  second.conditions.push({ kind: 'missing', key: x });
  const results = await Promise.all([store.write(first), store.write(second)]);
  assert.deepEqual(
    results.map((r) => r.kind),
    ['applied', 'applied']
  );
  assert.equal(calls, 2);
});
