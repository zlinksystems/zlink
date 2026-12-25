const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const {
  command,
  child,
  rpc,
  until,
  delay,
  key,
  b64,
  encoding,
  logRoot,
} = require("./conformance-harness.cjs");
const inventory = require("../../framework/runtime/conformance/location-store-provider-v1.json");
const golden = require("../../framework/runtime/wire/golden/location-store-etcd-v1.json");

const putRequest = (subject, bytes = Buffer.from("marker")) => ({
  conditions: [],
  mutations: [{ kind: "put", key: key(subject), bytes }],
});
const applied = (value) => assert.equal(value.kind, "applied");
const missing = async (store, subject) =>
  assert.equal((await store.read(key(subject))).kind, "missing");
const found = async (store, subject) => {
  const read = await store.read(key(subject));
  assert.equal(read.kind, "found");
  return read.value;
};
const cases = {};
// Spec 07 §4.2: Store time advances at most 1.01 × ρ × L + 1.01 s, with ρ = 1.0005.
const CATCH_UP_RATE = 1.01;
const HOST_RATE = 1.0005;
const MAX_STEP_MS = 1010n;
async function heldApply(h, f, boundary) {
  const proxy = await h.proxy(h.cluster.endpoints[0]);
  const gate = proxy.arm({
    boundary: "apply-before",
    prefix: f.keys.namespacePrefix,
  });
  const store = h.store(f.namespace, [proxy.endpoint]);
  return {
    ...store,
    write: async (...args) => {
      const pending = store.write(...args);
      pending.catch(() => {});
      try {
        await untilGate(gate, pending);
        await boundary();
      } finally {
        gate.release();
      }
      return pending;
    },
  };
}
async function untilGate(gate, operation) {
  let timer;
  try {
    await Promise.race([
      gate.entered,
      operation.then(() => {
        throw new Error("operation completed before proxy boundary");
      }),
      new Promise((_, reject) => {
        timer = setTimeout(
          () => reject(new Error("proxy boundary timeout")),
          15000,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}
async function managers(h, f, count = 1) {
  const before = await h.clock(f);
  const running = Array.from({ length: count }, (_, i) =>
    h.manager(f.file, `${f.namespace}-${i}`),
  );
  await until(
    async () => (await h.clock(f)).revision !== before.revision,
    "actual management process clock update",
  );
  return running;
}
async function advanceWithManager(h, f, target) {
  const running = await managers(h, f);
  try {
    await until(
      async () => (await h.clock(f)).value >= target,
      "Store clock expiry",
    );
  } finally {
    for (const manager of running) await h.stopManager(manager);
  }
}
async function pages(store, prefix, limit = 1000) {
  const items = [];
  let cursor;
  let clock;
  do {
    const result = await store.scan({ prefix, limit, cursor });
    assert.equal(result.kind, "page");
    clock ??= result.value.storeNow.getTime();
    assert.equal(result.value.storeNow.getTime(), clock);
    assert.ok(result.value.items.length <= limit);
    const size = result.value.items.reduce(
      (n, i) =>
        n +
        Buffer.byteLength(i.key.value) +
        Buffer.byteLength(i.value.version.value) +
        i.value.bytes.length,
      0,
    );
    assert.ok(size <= 4194304);
    items.push(...result.value.items);
    cursor = result.value.nextCursor;
    if (cursor) assert.ok(Buffer.byteLength(cursor.value) <= 4096);
  } while (cursor);
  return items;
}

cases["etcd.corrupt-record"] = async (h, f) => {
  const bytes = Buffer.from([0, 255, 3]);
  const valid = encoding.encodeMetadata({
    hasExpiry: false,
    expiresAtMs: 0n,
    payloadLength: bytes.length,
  });
  const fixtures = [
    { metadata: Buffer.from([99, ...valid.subarray(1)]), payload: bytes },
    { metadata: undefined, payload: bytes },
    { metadata: valid, payload: undefined },
    { metadata: valid, payload: bytes, split: true },
    { metadata: valid, payload: Buffer.from("longer") },
  ];
  for (const [i, fixture] of fixtures.entries()) {
    const subject = `corrupt/${i}`;
    const m = {
      request_put: {
        key: b64(f.keys.metadata(Buffer.from(subject))),
        value: b64(fixture.metadata || valid),
      },
    };
    const p = {
      request_put: {
        key: b64(f.keys.payload(Buffer.from(subject))),
        value: b64(fixture.payload || []),
      },
    };
    const success = [fixture.metadata && m, fixture.payload && p].filter(
      Boolean,
    );
    if (fixture.split) {
      await h.raw("txn", { success: [m] });
      await h.raw("txn", { success: [p] });
    } else await h.raw("txn", { success });
    await assert.rejects(
      f.store.read(key(subject)),
      (e) => e.category === "store-failure",
    );
    if (fixture.metadata)
      await assert.rejects(
        f.store.scan({ prefix: subject, limit: 10 }),
        (e) => e.category === "store-failure",
      );
    if (i === 0)
      await assert.rejects(
        f.store.write({
          conditions: [{ kind: "missing", key: key(subject) }],
          mutations: [],
        }),
        (e) => e.category === "store-failure",
      );
  }
  const clock = await h.clock(f);
  for (const fixture of golden.corruptRecords) {
    const subject = `golden/${fixture.name}`;
    if (fixture.clockHex !== undefined) {
      await h.raw("put", {
        key: b64(f.keys.clock),
        value: b64(Buffer.from(fixture.clockHex, "hex")),
      });
      for (const action of [
        () => f.store.read(key(subject)),
        () => f.store.write(putRequest(subject)),
        () => f.store.scan({ prefix: subject, limit: 1 }),
      ])
        await assert.rejects(action(), (e) => e.category === "store-failure");
      await h.setClock(f, clock.value);
      continue;
    }
    const success = [];
    if (fixture.metadataHex !== null)
      success.push({
        request_put: {
          key: b64(f.keys.metadata(Buffer.from(subject))),
          value: b64(Buffer.from(fixture.metadataHex, "hex")),
        },
      });
    if (fixture.payloadHex !== null)
      success.push({
        request_put: {
          key: b64(f.keys.payload(Buffer.from(subject))),
          value: b64(Buffer.from(fixture.payloadHex, "hex")),
        },
      });
    if (fixture.metadataModRevision !== undefined)
      for (const op of success) await h.raw("txn", { success: [op] });
    else await h.raw("txn", { success });
    await assert.rejects(
      f.store.read(key(subject)),
      (e) => e.category === "store-failure",
    );
    if (fixture.metadataHex !== null)
      await assert.rejects(
        f.store.scan({ prefix: subject, limit: 1 }),
        (e) => e.category === "store-failure",
      );
  }
  await h.setClock(f, encoding.MAX_TIME_MS);
  await assert.rejects(
    h.put(f, "overflow", bytes, 1),
    (e) => e.category === "argument-error",
  );
  await h.setClock(f, clock.value);
};
cases["etcd.provider-clock-independent"] = async (h, f) => {
  const vm = await h.clockVM();
  const store = h.guestStore(vm, f);
  const now = (await h.clock(f)).value;
  await h.pair(f, "clock/live", Buffer.from("live"), now + 1000n);
  await h.pair(f, "clock/expired", Buffer.from("expired"), now);
  const original = await store.read(key("clock/live"));
  const observations = [];
  assert.equal(original.kind, "found");
  for (const offset of [0, -86400000, 365 * 86400000]) {
    await vm.move(offset);
    assert.deepEqual(await store.read(key("clock/live")), original);
    const expired = await store.read(key("clock/expired"));
    assert.equal(expired.kind, "missing");
    assert.equal(expired.storeNow.getTime(), Number(now));
    const commit = await store.write({
      conditions: [
        {
          kind: "version",
          key: key("clock/live"),
          expected: original.value.version,
        },
      ],
      mutations: [],
    });
    applied(commit);
    assert.equal(commit.storeNow.getTime(), Number(now));
    const scan = await store.scan({ prefix: "clock/", limit: 10 });
    assert.equal(scan.kind, "page");
    assert.equal(scan.value.storeNow.getTime(), Number(now));
    assert.deepEqual(scan.value.items, [
      { key: key("clock/live"), value: original.value },
    ]);
    const writtenKey = key(`clock-write/${offset}`);
    const put = await store.write({
      conditions: [{ kind: "missing", key: key("clock/expired") }],
      mutations: [
        {
          kind: "put",
          key: writtenKey,
          bytes: Buffer.from("clock-write"),
          retentionMs: 1000,
        },
      ],
    });
    applied(put);
    assert.equal(put.storeNow.getTime(), Number(now));
    const written = await store.read(writtenKey);
    assert.equal(written.kind, "found");
    assert.equal(written.value.storeNow.getTime(), Number(now));
    assert.equal(written.value.expiresAt.getTime(), Number(now + 1000n));
    assert.deepEqual(written.value.bytes, Buffer.from("clock-write"));
    assert.deepEqual(written.value.version, put.putVersions[0].version);
    observations.push({ offset, expired, commit, scan, put, written });
    await vm.verifyClock();
  }
  vm.record({
    case: "etcd.provider-clock-independent",
    language: h.language,
    status: "passed",
    read: original,
    observations,
  });
};

cases["etcd.manager-stop-restart-bound"] = async (h, f) => {
  const running = await managers(h, f);
  for (const manager of running) await h.stopManager(manager);
  const before = await h.clock(f);
  await delay(60000); // Required outage duration; no inference about RPC progress.
  assert.deepEqual(await h.clock(f), before);
  // Measure from the observation made during the outage, immediately before restarting.
  const started = performance.now();
  const restarted = await managers(h, f);
  const after = await h.clock(f);
  const elapsed = performance.now() - started;
  assert.ok(
    Number(after.value - before.value) <=
      CATCH_UP_RATE * HOST_RATE * elapsed + Number(MAX_STEP_MS),
  );
  for (const manager of restarted) await h.stopManager(manager);
};
cases["etcd.manager-delayed-write-bound"] = async (h, f) => {
  const proxy = await h.proxy(h.cluster.endpoints[0]);
  const file = path.join(h.directory, `${f.namespace}-held.json`);
  fs.writeFileSync(
    file,
    JSON.stringify(h.options(f.namespace, [proxy.endpoint], 60000)),
  );
  const before = await h.clock(f);
  const gate = proxy.arm({ boundary: "clock-next", key: f.keys.clock });
  const manager = h.manager(file, `${f.namespace}-delayed`);
  try {
    await untilGate(
      gate,
      manager.exited.then((r) => {
        throw new Error(`manager exited ${r.code}`);
      }),
    );
    await delay(20000); // Deliberately suspend RPC progress for the specified interval.
    gate.release();
    const after = await until(async () => {
      const c = await h.clock(f);
      return c.revision !== before.revision && c;
    }, "delayed clock write");
    assert.ok(after.value - before.value <= MAX_STEP_MS);
  } finally {
    gate.release();
    await h.stopManager(manager);
  }
};
cases["etcd.manager-wall-clock-jumps"] = async (h, f) => {
  const vm = await h.clockVM();
  const samples = [];
  const sample = async () => {
    // Read interval brackets avoid counting RPC latency against the clock bound.
    const before = performance.now();
    const clock = await h.clock(f);
    samples.push({ ...clock, before, after: performance.now() });
    return clock;
  };
  let last = await sample();
  const manager = await h.guestManager(vm, f);
  try {
    for (const offset of [-86400000, 365 * 86400000]) {
      await vm.move(offset);
      for (let count = 0; count < 3; count++) {
        last = await until(async () => {
          const next = await sample();
          return next.revision !== last.revision && next;
        }, "guest manager Store clock update");
      }
      await vm.verifyClock();
    }
  } finally {
    await h.stopManager(manager);
  }
  for (let j = 1; j < samples.length; j++)
    for (let i = 0; i < j; i++) {
      const delta = Number(samples[j].value - samples[i].value);
      assert.ok(delta >= 0, "Store clock decreased");
      assert.ok(
        delta <=
          CATCH_UP_RATE * HOST_RATE * (samples[j].after - samples[i].before) +
            Number(MAX_STEP_MS),
        "guest manager exceeded Store clock bound",
      );
    }
  vm.record({
    case: "etcd.manager-wall-clock-jumps",
    language: h.language,
    status: "passed",
    samples: samples.map((s) => ({ ...s, value: String(s.value) })),
  });
};
cases["etcd.manager-three-process-frequency"] = async (h, f) => {
  const running = await managers(h, f, 3);
  const started = performance.now();
  let last = await h.clock(f);
  const samples = [{ ...last, at: performance.now() }];
  try {
    while (samples.length < 5) {
      const next = await until(async () => {
        const c = await h.clock(f);
        return c.revision !== last.revision && c;
      }, "three-manager update");
      samples.push({ ...next, at: performance.now() });
      last = next;
    }
    assert.ok(
      performance.now() - started >= 3800,
      "three managers must not triple write frequency",
    );
    for (let i = 1; i < samples.length; i++)
      assert.ok(samples[i].value - samples[i - 1].value <= MAX_STEP_MS);
    fs.writeFileSync(
      path.join(logRoot, "three-manager-samples.json"),
      JSON.stringify(
        samples,
        (_, value) => (typeof value === "bigint" ? value.toString() : value),
        2,
      ),
    );
  } finally {
    for (const manager of running) await h.stopManager(manager);
  }
};
cases["etcd.namespace-initialization"] = async (h, f) => {
  const before = await h.clock(f);
  const result = await command(
    [path.join(h.pkg, "dist/admin.js"), "init", "--config", f.file],
    `${f.namespace}-second-init`,
    true,
  );
  assert.equal(result.code, 2);
  assert.deepEqual(await h.clock(f), before);
  const namespace = `${f.namespace}-occupied`;
  await h.raw("put", {
    key: b64(`${namespace}\0anything`),
    value: b64("occupied"),
  });
  const file = path.join(h.directory, `${namespace}.json`);
  fs.writeFileSync(file, JSON.stringify(h.options(namespace)));
  assert.equal(
    (
      await command(
        [path.join(h.pkg, "dist/admin.js"), "init", "--config", file],
        `${namespace}-init`,
        true,
      )
    ).code,
    2,
  );
  assert.equal(await h.get(encoding.keys(namespace).clock), undefined);
};
cases["etcd.clock-key-loss"] = async (h, f) => {
  await h.raw("delete_range", { key: b64(f.keys.clock) });
  for (const action of [
    () => f.store.read(key("a")),
    () => f.store.write(putRequest("a")),
    () => f.store.scan({ prefix: "", limit: 1 }),
  ])
    await assert.rejects(action(), (e) => e.category === "store-failure");
  const manager = h.manager(f.file, `${f.namespace}-missing`);
  const result = await manager.exited;
  assert.equal(result.code, 3);
  assert.equal(await h.get(f.keys.clock), undefined);
  await h.stopManager(manager);
};
cases["etcd.value-condition-mismatch"] = async (h, f) => {
  await h.put(f, "subject", Buffer.from([0, 255, 1]));
  const before = await found(f.store, "subject");
  for (const expected of [Buffer.from([0, 255, 2]), Buffer.from([0])]) {
    assert.equal(
      (
        await f.store.write({
          conditions: [{ kind: "value", key: key("subject"), expected }],
          mutations: putRequest("marker").mutations,
        })
      ).kind,
      "conflict",
    );
    await missing(f.store, "marker");
    assert.deepEqual((await found(f.store, "subject")).version, before.version);
  }
};
async function expiredVersion(h, f) {
  await h.put(f, "subject", Buffer.from("x"), 1);
  const before = await found(f.store, "subject");
  await advanceWithManager(h, f, BigInt(before.expiresAt.getTime()));
  assert.equal(
    (
      await f.store.write({
        conditions: [
          { kind: "version", key: key("subject"), expected: before.version },
        ],
        mutations: putRequest("marker").mutations,
      })
    ).kind,
    "conflict",
  );
  await missing(f.store, "marker");
}
cases["etcd.expired-version-condition"] = expiredVersion;
cases["spi.expired-version-conflict"] = expiredVersion;
cases["etcd.expiry-before-apply"] = async (h, f) => {
  await h.put(f, "subject", Buffer.from("x"), 100);
  const before = await found(f.store, "subject");
  const store = await heldApply(h, f, () =>
    advanceWithManager(h, f, BigInt(before.expiresAt.getTime())),
  );
  const result = await store.write({
    conditions: [
      { kind: "version", key: key("subject"), expected: before.version },
    ],
    mutations: putRequest("marker").mutations,
  });
  assert.equal(result.kind, "conflict", "Version must be live at apply");
  await missing(store, "marker");
};
cases["etcd.condition-change-before-apply"] = async (h, f) => {
  {
    const subject = "subject";
    const marker = `${subject}/marker`;
    await h.put(f, subject, Buffer.from("same"));
    const store = await heldApply(h, f, () =>
      h.put(f, subject, Buffer.from("same")),
    );
    let write = store.write.bind(store);
    applied(
      await write({
        conditions: [
          { kind: "value", key: key(subject), expected: Buffer.from("same") },
        ],
        mutations: putRequest(marker).mutations,
      }),
    );
    await found(store, marker);
  }
  await h.put(f, "version-subject");
  const before = await found(f.store, "version-subject");
  const store = await heldApply(h, f, () =>
    h.put(f, "version-subject", Buffer.from("changed")),
  );
  assert.equal(
    (
      await store.write({
        conditions: [
          {
            kind: "version",
            key: key("version-subject"),
            expected: before.version,
          },
        ],
        mutations: putRequest("version-marker").mutations,
      })
    ).kind,
    "conflict",
  );
  await missing(store, "version-marker");
};

async function maximum(h, f, renew) {
  const mutations = Array.from({ length: 2048 }, (_, i) => ({
    kind: "put",
    key: key(`max/${String(i).padStart(4, "0")}`),
    bytes: Buffer.alloc(2039),
  }));
  const bytes = mutations.reduce(
    (n, m) => n + Buffer.byteLength(m.key.value) + m.bytes.length,
    0,
  );
  mutations[2047].bytes = Buffer.alloc(
    mutations[2047].bytes.length + 4194304 - bytes,
  );
  assert.equal(
    mutations.reduce(
      (n, m) => n + Buffer.byteLength(m.key.value) + m.bytes.length,
      0,
    ),
    4194304,
  );
  let running = [];
  if (renew) running = await managers(h, f, 3);
  const owner = h.store(f.namespace);
  await h.put({ ...f, store: owner }, "owner", Buffer.from("owner"), 60000);
  const before = await found(owner, "owner");
  try {
    const started = performance.now();
    const [result, renewed] = await Promise.all([
      f.store.write({ conditions: [], mutations }),
      owner
        .write({
          conditions: [
            { kind: "version", key: key("owner"), expected: before.version },
          ],
          mutations: [
            {
              kind: "put",
              key: key("owner"),
              bytes: Buffer.from("renewed"),
              retentionMs: 60000,
            },
          ],
        })
        .then((value) => ({ value, duration: performance.now() - started })),
    ]);
    applied(result);
    applied(renewed.value);
    assert.ok(renewed.duration < 3000, `renewal took ${renewed.duration}ms`);
    assert.equal(result.putVersions.length, 2048);
    assert.equal(
      new Set(result.putVersions.map((p) => p.version.value)).size,
      1,
    );
    const all = await pages(f.store, "max/");
    assert.equal(all.length, 2048);
    assert.deepEqual(
      all.map((i) => Buffer.from(i.value.bytes)),
      mutations.map((m) => m.bytes),
    );
    // Exercise the worst-case 2,048 metadata conditions plus 4,096 writes.
    const conditions = result.putVersions.map((p) => ({
      kind: "version",
      key: p.key,
      expected: p.version,
    }));
    const adjusted = mutations.map((m) => ({
      ...m,
      bytes: Buffer.alloc(1900),
    }));
    applied(await f.store.write({ conditions, mutations: adjusted }));
  } finally {
    for (const manager of running) await h.stopManager(manager);
  }
}
cases["etcd.maximum-batch-renew-latency"] = (h, f) => maximum(h, f, true);
cases["spi.maximum-atomic-batch"] = (h, f) => maximum(h, f, false);
cases["etcd.concurrent-counter-limit"] = async (h, f) => {
  const limit = 3n;
  const deltas = [1n, 2n, 1n, 1n, 1n, 2n];
  const providers = deltas.map(() => h.store(f.namespace, undefined, 30000));
  const results = await Promise.all(
    providers.map((store, i) =>
      store.write({
        conditions: [
          {
            kind: "sumAtMost",
            keys: [key("counter")],
            delta: deltas[i],
            limit,
          },
        ],
        mutations: [
          { kind: "add", key: key("counter"), delta: deltas[i] },
          { kind: "put", key: key(`marker/${i}`), bytes: Buffer.from(`m${i}`) },
        ],
      }),
    ),
  );
  let appliedSum = 0n;
  for (const [i, result] of results.entries()) {
    assert.ok(
      result.kind === "applied" || result.kind === "conflict",
      `unexpected write result: ${result.kind}`,
    );
    if (result.kind === "applied") appliedSum += deltas[i];
  }
  // With limit 3 and four +1 requests in [1,2,1,1,1,2], +1 can conflict only at sum 3, so every order ends at 3.
  assert.equal(appliedSum, limit, `applied sum ${appliedSum} must equal ${limit}`);
  assert.ok(
    results.some((r) => r.kind === "conflict"),
    "at least one batch must conflict",
  );
  const stored = await found(f.store, "counter");
  const text = Buffer.from(stored.bytes).toString("utf8");
  assert.match(text, /^(0|[1-9][0-9]*)$/);
  assert.equal(BigInt(text), appliedSum);
  assert.equal(BigInt(text), limit);
  for (const [i, result] of results.entries()) {
    if (result.kind === "applied") {
      assert.deepEqual(
        Buffer.from((await found(f.store, `marker/${i}`)).bytes),
        Buffer.from(`m${i}`),
      );
    } else {
      await missing(f.store, `marker/${i}`);
    }
  }
};
cases["etcd.concurrent-corrupt-counter-isolation"] = async (h, f) => {
  await h.pair(f, "counter/bad", Buffer.from("01"));
  await h.pair(f, "counter/good-b", Buffer.from("2"));
  const [badResult, goodAResult, goodBResult] = await Promise.all([
    f.store.write({
      conditions: [
        {
          kind: "sumAtMost",
          keys: [key("counter/bad")],
          delta: 1n,
          limit: 10n,
        },
      ],
      mutations: [
        { kind: "add", key: key("counter/bad"), delta: 1n },
        { kind: "put", key: key("marker/bad"), bytes: Buffer.from("bad") },
      ],
    }),
    f.store.write({
      conditions: [
        {
          kind: "sumAtMost",
          keys: [key("counter/good-a")],
          delta: 1n,
          limit: 10n,
        },
      ],
      mutations: [
        { kind: "add", key: key("counter/good-a"), delta: 1n },
        { kind: "put", key: key("marker/good-a"), bytes: Buffer.from("a") },
      ],
    }),
    f.store.write({
      conditions: [
        {
          kind: "sumAtMost",
          keys: [key("counter/good-b")],
          delta: 1n,
          limit: 10n,
        },
      ],
      mutations: [
        { kind: "add", key: key("counter/good-b"), delta: 1n },
        { kind: "put", key: key("marker/good-b"), bytes: Buffer.from("b") },
      ],
    }),
  ]);
  assert.equal(badResult.kind, "corrupt");
  assert.equal(goodAResult.kind, "applied");
  assert.equal(goodBResult.kind, "applied");
  await missing(f.store, "marker/bad");
  assert.deepEqual(
    Buffer.from((await found(f.store, "counter/bad")).bytes),
    Buffer.from("01"),
  );
  assert.deepEqual(
    Buffer.from((await found(f.store, "marker/good-a")).bytes),
    Buffer.from("a"),
  );
  assert.equal(
    Buffer.from((await found(f.store, "counter/good-a")).bytes).toString(),
    "1",
  );
  assert.deepEqual(
    Buffer.from((await found(f.store, "marker/good-b")).bytes),
    Buffer.from("b"),
  );
  assert.equal(
    Buffer.from((await found(f.store, "counter/good-b")).bytes).toString(),
    "3",
  );
};
cases["etcd.concurrent-cancel-isolation"] = async (h, f) => {
  assert.notEqual(
    h.language,
    "cpp",
    "cpp does not expose per-batch public cancellation",
  );
  const proxy = await h.proxy(h.cluster.endpoints[0]);
  const victimGate = proxy.arm({
    boundary: "apply-before",
    key: f.keys.metadata(Buffer.from("cancel/victim")),
  });
  const appliedGate = proxy.arm({
    boundary: "apply-before",
    key: f.keys.metadata(Buffer.from("cancel/other-applied")),
  });
  const conflictGate = proxy.arm({
    boundary: "apply-before",
    key: f.keys.metadata(Buffer.from("cancel/other-conflict")),
  });
  const store = h.store(f.namespace, [proxy.endpoint], 30000);
  const stop = new AbortController();
  const victim = store.write(
    putRequest("cancel/victim", Buffer.from("victim")),
    stop.signal,
  );
  victim.catch(() => {});
  const otherApplied = store.write(
    putRequest("cancel/other-applied", Buffer.from("applied")),
  );
  otherApplied.catch(() => {});
  const otherConflict = store.write({
    conditions: [{ kind: "missing", key: key("cancel/conflict-key") }],
    mutations: putRequest("cancel/other-conflict", Buffer.from("conflict"))
      .mutations,
  });
  otherConflict.catch(() => {});
  let siblingSettled = null;
  otherApplied.then(
    () => {
      siblingSettled ??= "other-applied resolved while held";
    },
    (error) => {
      siblingSettled ??= `other-applied rejected while held: ${error.message}`;
    },
  );
  otherConflict.then(
    () => {
      siblingSettled ??= "other-conflict resolved while held";
    },
    (error) => {
      siblingSettled ??= `other-conflict rejected while held: ${error.message}`;
    },
  );
  let victimOutcome;
  try {
    await Promise.all([
      untilGate(victimGate, victim),
      untilGate(appliedGate, otherApplied),
      untilGate(conflictGate, otherConflict),
    ]);
    // Write the conflict key outside the proxy so otherConflict fails compare, retries, and returns conflict.
    await h.put(f, "cancel/conflict-key", Buffer.from("winner"));
    stop.abort();
    let cancelTimer;
    try {
      victimOutcome = await Promise.race([
        victim.then(
          (value) => ({ status: "fulfilled", value }),
          (reason) => ({ status: "rejected", reason }),
        ),
        new Promise((_, reject) => {
          cancelTimer = setTimeout(
            () =>
              reject(
                new assert.AssertionError({
                  message: "victim did not settle after cancellation while held",
                }),
              ),
            5000,
          );
        }),
      ]);
    } finally {
      clearTimeout(cancelTimer);
    }
    assert.equal(siblingSettled, null, siblingSettled);
  } finally {
    victimGate.release();
    appliedGate.release();
    conflictGate.release();
  }
  assert.equal(
    victimOutcome.status,
    "rejected",
    `expected victim store-failure while held, got ${victimOutcome.value?.kind}`,
  );
  assert.equal(victimOutcome.reason.category, "store-failure");
  assert.ok(
    ["none", "unknown"].includes(victimOutcome.reason.commit),
    `unexpected commit status: ${victimOutcome.reason.commit}`,
  );
  if (victimOutcome.reason.commit === "none")
    await missing(f.store, "cancel/victim");
  const [appliedResult, conflictResult] = await Promise.allSettled([
    otherApplied,
    otherConflict,
  ]);
  assert.equal(
    appliedResult.status,
    "fulfilled",
    appliedResult.reason?.message,
  );
  applied(appliedResult.value);
  assert.equal(
    conflictResult.status,
    "fulfilled",
    conflictResult.reason?.message,
  );
  assert.equal(conflictResult.value.kind, "conflict");
  assert.deepEqual(
    Buffer.from((await found(f.store, "cancel/other-applied")).bytes),
    Buffer.from("applied"),
  );
  await missing(f.store, "cancel/other-conflict");
};
cases["etcd.clock-updates-during-commit"] = async (h, f) => {
  await h.put(f, "subject", Buffer.from("same"), 60000);
  const before = await found(f.store, "subject");
  const observed = await h.clock(f);
  const store = await heldApply(h, f, async () => {
    const running = await managers(h, f, 3);
    try {
      await until(
        async () => (await h.clock(f)).value >= observed.value + 2000n,
        "multiple clock updates",
      );
    } finally {
      for (const manager of running) await h.stopManager(manager);
    }
  });
  const result = await store.write({
    conditions: [
      { kind: "version", key: key("subject"), expected: before.version },
    ],
    mutations: putRequest("marker").mutations,
  });
  applied(result);
  assert.equal(result.storeNow.getTime(), Number(observed.value));
};

cases["etcd.leader-loss-after-applied"] = async (h, f) => {
  const leader = await h.leader();
  const write = await h.put(f, "subject", Buffer.from("durable"));
  try {
    await h.clusterCommand("kill", "--member", String(leader.index));
    const next = await h.leader();
    assert.notEqual(next.index, leader.index);
    const store = h.store(f.namespace, [next.endpoint]);
    assert.deepEqual(
      (await found(store, "subject")).version,
      write.putVersions[0].version,
    );
  } finally {
    await h.clusterCommand("resume", "--member", String(leader.index));
  }
};
async function lostResult(h, f, killLeader = true) {
  const leader = await h.leader();
  const proxy = await h.proxy(leader.endpoint);
  const gate = proxy.arm({
    boundary: "txn-response",
    prefix: f.keys.namespacePrefix,
  });
  const store = h.store(f.namespace, [proxy.endpoint], 15000);
  const pending = store.write(putRequest("result"));
  pending.catch(() => {});
  try {
    await untilGate(gate, pending);
    const persisted = await h.get(
      f.keys.metadata(Buffer.from("result")),
      leader.endpoint,
    );
    assert.ok(persisted, "apply committed before result loss");
    const sentVersion = encoding.encodeVersion(
      h.cluster.clusterId,
      persisted.mod_revision,
    );
    if (killLeader)
      await h.clusterCommand("kill", "--member", String(leader.index));
    gate.loseResponse();
    await assert.rejects(
      pending,
      (e) => e.category === "store-failure" && e.commit === "unknown",
    );
    const sends = proxy.records.filter(
      (r) =>
        r.event === "request" &&
        r.method === "Txn" &&
        r.request.success.some((o) => o.request_put || o.request_delete_range),
    );
    assert.equal(sends.length, 1, "unknown write must not be retransmitted");
    const next = await h.leader();
    const reader = h.store(f.namespace, [next.endpoint]);
    assert.equal((await found(reader, "result")).version.value, sentVersion);
    assert.equal(
      (
        await reader.write({
          conditions: [{ kind: "missing", key: key("result") }],
          mutations: putRequest("duplicate").mutations,
        })
      ).kind,
      "conflict",
    );
    await missing(reader, "duplicate");
  } finally {
    gate.release();
    if (killLeader)
      await h.clusterCommand("resume", "--member", String(leader.index));
  }
}
cases["etcd.leader-loss-before-result"] = (h, f) => lostResult(h, f);
cases["spi.unknown-commit-reconstruction"] = async (h, f) => {
  await lostResult(h, f, false);
  const proxy = await h.proxy(h.cluster.endpoints[0]);
  const gate = proxy.arm({
    boundary: "txn-response",
    prefix: f.keys.namespacePrefix,
  });
  const store = h.store(f.namespace, [proxy.endpoint]);
  const stop = new AbortController();
  const pending = store.write(putRequest("cancelled"), stop.signal);
  pending.catch(() => {});
  try {
    await untilGate(gate, pending);
    assert.ok(await h.get(f.keys.metadata(Buffer.from("cancelled"))));
    if (h.language === "cpp") proxy.disconnect();
    else stop.abort();
    await assert.rejects(
      pending,
      (e) => e.category === "store-failure" && e.commit === "unknown",
    );
    await found(f.store, "cancelled");
  } finally {
    gate.release();
  }
};
cases["etcd.minority-isolation"] = async (h, f) => {
  const leader = await h.leader();
  const isolated = h.cluster.members.find((m) => m.index !== leader.index);
  await h.put(f, "subject", Buffer.from("old"));
  await until(async () => {
    const r = await h.get(
      f.keys.payload(Buffer.from("subject")),
      isolated.endpoint,
    );
    return r && Buffer.from(r.value, "base64").toString() === "old";
  }, "follower caught up");
  await h.clusterCommand("partition", "--member", String(isolated.index));
  try {
    const majority = h.store(f.namespace, [leader.endpoint]);
    await h.put({ ...f, store: majority }, "subject", Buffer.from("new"));
    const store = h.store(f.namespace, [isolated.endpoint], 700);
    await assert.rejects(
      store.read(key("subject")),
      (e) => e.category === "store-failure",
    );
    await assert.rejects(
      store.write(putRequest("minority-write")),
      (e) => e.category === "store-failure",
    );
  } finally {
    await h.clusterCommand("heal");
  }
};
cases["etcd.quota-exhaustion"] = async (h, f) => {
  const prefix = Buffer.from(`${f.namespace}/quota/`);
  const anchor = Buffer.from(`${f.namespace}/quota-anchor`);
  await h.raw("put", { key: b64(anchor), value: b64("anchor") });
  let failure;
  try {
    for (let i = 0; i < 256; i++) {
      try {
        await h.raw("put", {
          key: b64(Buffer.concat([prefix, Buffer.from(String(i))])),
          value: b64(Buffer.alloc(1048576, i)),
        });
      } catch (error) {
        failure = error;
        break;
      }
    }
    assert.ok(failure, "fill actual backend quota");
    await assert.rejects(
      h.put(f, "quota-marker"),
      (e) => e.category === "store-failure",
    );
  } finally {
    const deleted = await h.raw("delete_range", {
      key: b64(prefix),
      range_end: b64(encoding.prefixEnd(prefix)),
    });
    assert.ok(Number(deleted.deleted) > 0);
    const remaining = await h.raw("range", {
      key: b64(prefix),
      range_end: b64(encoding.prefixEnd(prefix)),
      count_only: true,
    });
    assert.equal(Number(remaining.count || 0), 0);
    // Compact beyond the deletion revision, so the tombstoned payload versions can be reclaimed.
    await h.raw("delete_range", { key: b64(anchor) });
    const revision = (await h.raw("range", { key: b64(f.keys.clock) })).header
      .revision;
    await rpc(
      h.cluster.endpoints[0],
      "/v3/kv/compaction",
      { revision, physical: true },
      30000,
    );
    const statuses = [];
    for (const endpoint of h.cluster.endpoints) {
      await until(
        async () => {
          const hash = await rpc(endpoint, "/v3/maintenance/hashkv");
          return BigInt(hash.compact_revision) >= BigInt(revision);
        },
        "member physical compaction",
        30000,
      );
      await rpc(endpoint, "/v3/maintenance/defragment", {}, 30000);
      const status = await rpc(endpoint, "/v3/maintenance/status");
      assert.ok(BigInt(status.dbSize) < BigInt(status.dbSizeQuota));
      statuses.push(status);
    }
    const alarms = await rpc(h.cluster.endpoints[0], "/v3/maintenance/alarm", {
      action: "GET",
    });
    for (const alarm of alarms.alarms || [])
      await rpc(h.cluster.endpoints[0], "/v3/maintenance/alarm", {
        action: "DEACTIVATE",
        memberID: alarm.memberID,
        alarm: alarm.alarm,
      });
    const cleared = await rpc(h.cluster.endpoints[0], "/v3/maintenance/alarm", {
      action: "GET",
    });
    assert.equal((cleared.alarms || []).length, 0);
    fs.writeFileSync(
      path.join(logRoot, `${f.namespace}-quota-recovery.json`),
      JSON.stringify(
        { deleted, remaining, statuses, alarms, cleared },
        null,
        2,
      ),
    );
    applied(await h.put(f, "quota-recovered"));
  }
};

cases["etcd.snapshot-stability"] = async (h, f) => {
  for (const subject of ["snapshot/a", "snapshot/b", "snapshot/c"])
    await h.put(f, subject, Buffer.from(subject), 10000);
  const leader = await h.leader();
  const survivor = h.cluster.members.find(
    (member) => member.index !== leader.index,
  );
  const store = h.store(f.namespace, [survivor.endpoint]);
  const first = await store.scan({ prefix: "snapshot/", limit: 1 });
  assert.equal(first.kind, "page");
  const expected = await found(store, "snapshot/b");
  await h.put(f, "snapshot/b", Buffer.from("changed"));
  await f.store.write({
    conditions: [],
    mutations: [{ kind: "delete", key: key("snapshot/c") }],
  });
  await h.setClock(f, BigInt(expected.expiresAt.getTime()) + 1n);
  try {
    await h.clusterCommand("kill", "--member", String(leader.index));
    const next = await h.leader();
    assert.notEqual(next.index, leader.index);
    const second = await store.scan({
      prefix: "snapshot/",
      limit: 10,
      cursor: first.value.nextCursor,
    });
    assert.equal(second.kind, "page");
    assert.equal(
      second.value.storeNow.getTime(),
      first.value.storeNow.getTime(),
    );
    assert.deepEqual(
      second.value.items.map((i) => i.key.value),
      ["snapshot/b", "snapshot/c"],
    );
    assert.deepEqual(
      second.value.items[0].value.bytes,
      expected.bytes,
      "every page must read revision R",
    );
  } finally {
    await h.clusterCommand("resume", "--member", String(leader.index));
    // Docker restart may assign a different host port; setup writes need a fresh instance.
    f.store = h.store(f.namespace);
  }
};
cases["etcd.expired-prefix-pagination"] = async (h, f) => {
  const clock = (await h.clock(f)).value;
  const success = [];
  for (let i = 0; i < 1100; i++) {
    const subject = `prefix/${String(i).padStart(4, "0")}`;
    success.push(
      {
        request_put: {
          key: b64(f.keys.metadata(Buffer.from(subject))),
          value: b64(
            encoding.encodeMetadata({
              hasExpiry: true,
              expiresAtMs: clock,
              payloadLength: 1,
            }),
          ),
        },
      },
      {
        request_put: {
          key: b64(f.keys.payload(Buffer.from(subject))),
          value: b64("x"),
        },
      },
    );
  }
  await h.raw("txn", { success });
  await h.put(f, "prefix/z", Buffer.from("live"));
  assert.deepEqual(
    (await pages(f.store, "prefix/", 1)).map((i) => i.key.value),
    ["prefix/z"],
  );
};
cases["etcd.maximum-cursor"] = async (h, f) => {
  const namespace = "n".repeat(64);
  const file = path.join(h.directory, "maximum-namespace.json");
  // Reuse this fixed namespace only after deleting the previous repetition's records.
  const keys = encoding.keys(namespace);
  await h.raw("delete_range", {
    key: b64(keys.namespacePrefix),
    range_end: b64(encoding.prefixEnd(keys.namespacePrefix)),
  });
  fs.writeFileSync(file, JSON.stringify(h.options(namespace)));
  await command(
    [path.join(h.pkg, "dist/admin.js"), "init", "--config", file],
    "maximum-namespace-init",
  );
  const store = h.store(namespace);
  const prefix = "가".repeat(341);
  for (const suffix of ["a", "b"])
    await h.put({ ...f, store }, prefix + suffix, Buffer.from(suffix));
  const first = await store.scan({ prefix, limit: 1 });
  assert.equal(first.kind, "page");
  assert.ok(Buffer.byteLength(first.value.nextCursor.value) <= 4096);
  const second = await store.scan({
    prefix,
    limit: 1,
    cursor: first.value.nextCursor,
  });
  assert.equal(second.value.items[0].key.value, prefix + "b");
};
cases["etcd.compacted-snapshot"] = async (h, f) => {
  for (const subject of ["a", "b"]) await h.put(f, subject);
  const first = await f.store.scan({ prefix: "", limit: 1 });
  await h.put(f, "later");
  const revision = (await h.raw("range", { key: b64(f.keys.clock) })).header
    .revision;
  await h.clusterCommand("compact", "--revision", revision);
  assert.deepEqual(
    await f.store.scan({
      prefix: "",
      limit: 1,
      cursor: first.value.nextCursor,
    }),
    {
      kind: "expired",
    },
  );
  // Compaction between metadata and payload must discard that entire page.
  const proxy = await h.proxy(h.cluster.endpoints[0]);
  const gate = proxy.arm({
    boundary: "metadata-response",
    prefix: f.keys.metadataPrefix,
  });
  const store = h.store(f.namespace, [proxy.endpoint]);
  const pending = store.scan({ prefix: "", limit: 1 });
  pending.catch(() => {});
  try {
    await untilGate(gate, pending);
    await h.put(f, "advance");
    const r = (await h.raw("range", { key: b64(f.keys.clock) })).header
      .revision;
    await h.clusterCommand("compact", "--revision", r);
  } finally {
    gate.release();
  }
  assert.deepEqual(await pending, { kind: "expired" });
};
cases["etcd.expiry-cleanup-race"] = async (h, f) => {
  const now = (await h.clock(f)).value;
  await h.pair(f, "expired", Buffer.from("old"), now);
  await h.pair(f, "rewritten", Buffer.from("old"), now);
  const proxy = await h.proxy(h.cluster.endpoints[0]);
  const gate = proxy.arm({
    boundary: "cleanup-before",
    prefix: f.keys.namespacePrefix,
  });
  const file = path.join(h.directory, `${f.namespace}-cleanup.json`);
  fs.writeFileSync(
    file,
    JSON.stringify(h.options(f.namespace, [proxy.endpoint])),
  );
  const task = child(process.execPath, [
    path.join(h.pkg, "dist/admin.js"),
    "cleanup",
    "--config",
    file,
  ]);
  try {
    await untilGate(
      gate,
      task.exited.then((r) => {
        throw new Error(`cleanup exited ${r.code}: ${r.output}`);
      }),
    );
    await h.put(f, "rewritten", Buffer.from("new"), 60000);
  } finally {
    gate.release();
  }
  const result = await task.exited;
  assert.equal(result.code, 0, result.output);
  assert.equal(await h.get(f.keys.metadata(Buffer.from("expired"))), undefined);
  assert.equal(await h.get(f.keys.payload(Buffer.from("expired"))), undefined);
  assert.equal(
    Buffer.from((await found(f.store, "rewritten")).bytes).toString(),
    "new",
  );
};

cases["spi.exact-read-observation"] = async (h, f) => {
  const before = await h.clock(f);
  const bytes = Buffer.from([0, 255, 128]);
  const result = await h.put(f, "subject", bytes, 1235);
  applied(result);
  const m = await h.get(f.keys.metadata(Buffer.from("subject")));
  const p = await h.get(f.keys.payload(Buffer.from("subject")));
  assert.ok(m, "writer must publish metadata");
  assert.ok(p, "writer must publish payload");
  assert.equal(
    m.mod_revision,
    p.mod_revision,
    "writer must publish one atomic pair",
  );
  const value = await found(f.store, "subject");
  assert.deepEqual(Buffer.from(value.bytes), bytes);
  assert.deepEqual(value.version, result.putVersions[0].version);
  assert.equal(value.storeNow.getTime(), Number(before.value));
  assert.equal(value.expiresAt.getTime(), Number(before.value) + 1235);
  assert.equal(
    value.version.value,
    encoding.encodeVersion(h.cluster.clusterId, m.mod_revision),
  );
};
cases["spi.expired-and-durable"] = async (h, f) => {
  await h.put(f, "expiring", Buffer.from("x"), 1);
  await h.put(f, "durable", Buffer.from("durable"));
  const value = await found(f.store, "expiring");
  await advanceWithManager(h, f, BigInt(value.expiresAt.getTime()));
  await missing(f.store, "expiring");
  await found(f.store, "durable");
  applied(
    await f.store.write({
      conditions: [],
      mutations: [{ kind: "delete", key: key("durable") }],
    }),
  );
  await missing(f.store, "durable");
};
cases["spi.atomic-conflict"] = async (h, f) => {
  await h.put(f, "existing", Buffer.from("before"));
  const before = await found(f.store, "existing");
  assert.equal(
    (
      await f.store.write({
        conditions: [
          { kind: "missing", key: key("absent") },
          { kind: "missing", key: key("existing") },
        ],
        mutations: [
          { kind: "put", key: key("existing"), bytes: Buffer.from("after") },
          { kind: "put", key: key("marker"), bytes: Buffer.from("marker") },
        ],
      })
    ).kind,
    "conflict",
  );
  assert.deepEqual(await found(f.store, "existing"), before);
  await missing(f.store, "marker");
};
cases["spi.value-condition-identity"] = async (h, f) => {
  const bytes = Buffer.from([0, 255, 17]);
  const condition = { kind: "value", key: key("subject"), expected: bytes };
  const write = () =>
    f.store.write({
      conditions: [condition],
      mutations: putRequest("marker").mutations,
    });
  const first = await h.put(f, "subject", bytes, 60000);
  const renewed = await h.put(f, "subject", bytes, 120000);
  assert.notDeepEqual(first.putVersions, renewed.putVersions);
  applied(await write());
  for (const change of [
    () => h.put(f, "subject", Buffer.from([0, 255, 18])),
    () =>
      f.store.write({
        conditions: [],
        mutations: [{ kind: "delete", key: key("subject") }],
      }),
    async () => {
      await h.put(f, "subject", bytes, 1);
      await advanceWithManager(
        h,
        f,
        BigInt((await found(f.store, "subject")).expiresAt.getTime()),
      );
    },
  ]) {
    await f.store.write({
      conditions: [],
      mutations: [{ kind: "delete", key: key("marker") }],
    });
    await change();
    assert.equal((await write()).kind, "conflict");
    await missing(f.store, "marker");
  }
};
cases["spi.snapshot-validity"] = async (h, f) => {
  await h.put(f, "a");
  await h.put(f, "b");
  const first = await f.store.scan({ prefix: "", limit: 1 });
  await h.put(f, "b", Buffer.from("changed"));
  assert.equal(
    Buffer.from(
      (
        await f.store.scan({
          prefix: "",
          limit: 1,
          cursor: first.value.nextCursor,
        })
      ).value.items[0].value.bytes,
    ).toString(),
    "x",
  );
  const other = await h.namespace("other-cursor");
  assert.deepEqual(
    await other.store.scan({
      prefix: "",
      limit: 1,
      cursor: first.value.nextCursor,
    }),
    { kind: "expired" },
  );
  for (const value of ["invalid", "x".repeat(4096)])
    assert.deepEqual(
      await f.store.scan({ prefix: "", limit: 1, cursor: { value } }),
      {
        kind: "expired",
      },
    );
  // Cursor stays opaque and belongs to this live provider instance.
  const expires = performance.now() + 300001;
  while (performance.now() < expires)
    await delay(Math.min(1000, expires - performance.now()));
  assert.deepEqual(
    await f.store.scan({
      prefix: "",
      limit: 1,
      cursor: first.value.nextCursor,
    }),
    { kind: "expired" },
  );
};
cases["spi.snapshot-clock"] = async (h, f) => {
  const vm = await h.clockVM();
  const store = h.guestStore(vm, f);
  const now = (await h.clock(f)).value;
  for (let i = 0; i < 4; i++)
    applied(
      await store.write({
        conditions: [],
        mutations: [
          {
            kind: "put",
            key: key(`snapshot-clock/${i}`),
            bytes: Buffer.from([i]),
            retentionMs: 1000,
          },
        ],
      }),
    );
  const expected = await pages(store, "snapshot-clock/", 4);
  let page = await store.scan({ prefix: "snapshot-clock/", limit: 1 });
  assert.equal(page.kind, "page");
  assert.ok(page.value.nextCursor);
  const items = [...page.value.items];
  await vm.move(365 * 86400000);
  await h.setClock(f, now + 2000n);
  while (page.value.nextCursor) {
    page = await store.scan({
      prefix: "snapshot-clock/",
      limit: 1,
      cursor: page.value.nextCursor,
    });
    assert.equal(page.kind, "page");
    assert.equal(page.value.storeNow.getTime(), Number(now));
    items.push(...page.value.items);
  }
  assert.deepEqual(items, expected);
  assert.equal((await store.read(key("snapshot-clock/0"))).kind, "missing");
  await vm.verifyClock();
  vm.record({
    case: "spi.snapshot-clock",
    language: h.language,
    status: "passed",
    items,
  });
};
cases["spi.cursor-page-bounds"] = async (h, f) => {
  for (let i = 0; i < 5; i++)
    await h.put(f, `page/${i}`, Buffer.alloc(1048576, i));
  assert.deepEqual(
    (await pages(f.store, "page/", 1000)).map((i) => i.key.value),
    ["page/0", "page/1", "page/2", "page/3", "page/4"],
  );
  for (const limit of [0, 1001])
    await assert.rejects(
      f.store.scan({ prefix: "", limit }),
      (e) => e.category === "argument-error",
    );
  for (const value of ["", "x".repeat(4097)])
    await assert.rejects(
      f.store.scan({ prefix: "", limit: 1, cursor: { value } }),
      (e) => e.category === "argument-error",
    );
};

cases["etcd.cross-language-record"] = async (
  h,
  f,
  writerLanguage,
  readerLanguage,
) => {
  const writer = h.store(f.namespace, undefined, undefined, writerLanguage);
  const reader = h.store(f.namespace, undefined, undefined, readerLanguage);
  const bytes = Buffer.from([0, 255, 17]);
  const written = await writer.write({
    conditions: [],
    mutations: [{ kind: "put", key: key("pair"), bytes, retentionMs: 60000 }],
  });
  applied(written);
  const value = await found(reader, "pair");
  assert.deepEqual(value.bytes, bytes);
  assert.deepEqual(
    value.version,
    written.putVersions.find((p) => p.key.value === "pair").version,
  );
  assert.equal(value.expiresAt.getTime(), written.storeNow.getTime() + 60000);
  assert.equal(value.storeNow.getTime(), written.storeNow.getTime());
  const m = await h.get(f.keys.metadata(Buffer.from("pair")));
  const p = await h.get(f.keys.payload(Buffer.from("pair")));
  assert.equal(m.mod_revision, p.mod_revision);
  assert.equal(
    value.version.value,
    encoding.encodeVersion(h.cluster.clusterId, m.mod_revision),
  );
};
cases["etcd.cross-language-version-condition"] = async (
  h,
  f,
  writerLanguage,
  readerLanguage,
) => {
  const reader = h.store(f.namespace, undefined, undefined, readerLanguage);
  const writer = h.store(f.namespace, undefined, undefined, writerLanguage);
  applied(await h.put({ ...f, store: writer }, "pair", Buffer.from("same")));
  const before = await found(reader, "pair");
  const request = {
    conditions: [
      { kind: "version", key: key("pair"), expected: before.version },
    ],
    mutations: putRequest("marker").mutations,
  };
  applied(await writer.write(request));
  await h.put({ ...f, store: reader }, "pair", Buffer.from("new"));
  request.mutations = putRequest("stale-marker").mutations;
  assert.equal((await writer.write(request)).kind, "conflict");
  await missing(reader, "stale-marker");
};
module.exports = { cases, inventory };
