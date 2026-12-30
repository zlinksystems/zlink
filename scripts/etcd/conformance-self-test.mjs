import test from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import fs from "node:fs";
import os from "node:os";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";
import {
  checkCoverage,
  checkExecutors,
  hostClockIds,
  selectEtcdFixture,
} from "./check-conformance-coverage.mjs";
import { startProxy } from "./grpc-proxy.mjs";
import dependencies from "./node-dependencies.cjs";
const require = createRequire(import.meta.url);
const { cases, inventory: providerInventory } = require(
  "./conformance-cases.cjs",
);
const inventory = selectEtcdFixture(providerInventory);
const {
  mutations: nodeMutations,
  replaceExactly,
  packageProviderDist,
} = require("./build-node-provider.cjs");
const { AdapterProcess } = require("./provider-process.cjs");
const {
  dotnetMutations,
  javaMutations,
} = require("./build-managed-provider.cjs");
const { cppMutations } = require("./build-cpp-provider.cjs");

test("Node mutations require exactly the current provider source targets", () => {
  const source = fs
    .readFileSync(
      new URL(
        "../../framework/languages/node/packages/framework-locations-etcd/src/location-store.ts",
        import.meta.url,
      ),
      "utf8",
    )
    .replaceAll("\r\n", "\n");
  const reindented = source.replace(/^[ \t]+/gm, "\t");
  assert.equal(Object.keys(nodeMutations).length, 6);
  for (const [id, transform] of Object.entries(nodeMutations)) {
    assert.notEqual(transform(source), source, id);
    assert.notEqual(transform(reindented), reindented, id);
    assert.throws(() => transform(""), /not-built/, id);
    assert.throws(() => transform(source + reindented), /not-built/, id);
  }
});

test("C++ mutations require exactly the current provider source targets", () => {
  const source = fs
    .readFileSync(
      new URL(
        "../../framework/languages/cpp/extensions/framework-locations-etcd/src/etcd.cpp",
        import.meta.url,
      ),
      "utf8",
    )
    .replaceAll("\r\n", "\n");
  assert.equal(Object.keys(cppMutations).length, 6);
  for (const [id, transform] of Object.entries(cppMutations)) {
    assert.notEqual(transform(source), source, id);
    assert.throws(() => transform(""), /not-built/, id);
    assert.throws(() => transform(source + source), /not-built/, id);
  }
  console.log(
    "C++ mutation targets: 6 accepted; 12 missing/duplicate targets rejected",
  );
});

test("managed mutations require exactly the current provider source targets", () => {
  const root = fileURLToPath(new URL("../../", import.meta.url));
  for (const [language, mutations] of Object.entries({
    dotnet: dotnetMutations,
    jvm: javaMutations,
  })) {
    assert.equal(Object.keys(mutations).length, 6);
    for (const [id, entry] of Object.entries(mutations)) {
      const file =
        language === "dotnet"
          ? path.join(
              root,
              "framework/languages/dotnet/src/Zlink.Framework.Locations.Etcd",
              entry.file,
            )
          : path.join(
              root,
              "framework/languages/java/zlink-framework-locations-etcd/src/main/java/systems/zlink/framework/locations/etcd/ZLinkEtcdLocationStore.java",
            );
      const source = fs.readFileSync(file, "utf8").replaceAll("\r\n", "\n");
      const transform = language === "dotnet" ? entry.transform : entry;
      assert.notEqual(transform(source), source, `${language}:${id}`);
      assert.throws(() => transform(""), /not-built/);
      assert.throws(() => transform(source + source), /not-built/);
    }
  }
  console.log(
    "managed mutation targets: 12 accepted; 24 missing/duplicate targets rejected",
  );
});

test("missing package dist fails before cluster startup without transpile fallback", () => {
  const runner = fileURLToPath(
    new URL("./conformance-runner.mjs", import.meta.url),
  );
  const result = spawnSync(process.execPath, [runner], {
    encoding: "utf8",
    windowsHide: true,
    env: {
      ...process.env,
      ZLINK_ETCD_PROVIDER_DIST: path.join(
        path.dirname(runner),
        ".absent-package-dist",
      ),
    },
  });
  assert.equal(result.status, 1, result.stderr);
  assert.match(result.stderr, /Node baseline package dist is missing/);
  assert.match(result.stderr, /npm run build/);
  console.log(
    "missing baseline: exit=1; package build required; no transpile fallback",
  );
});

test("managed and C++ baseline artifacts must exist before cluster startup", async () => {
  const { runConformance } = await import("./conformance-runner.mjs");
  for (const language of ["dotnet", "jvm", "cpp"]) {
    const absent = fileURLToPath(
      new URL(`./.absent-${language}-adapter`, import.meta.url),
    );
    const config =
      language === "dotnet"
        ? { command: "dotnet", args: [absent + ".dll"] }
        : { command: absent, args: [] };
    await assert.rejects(
      runConformance({ adapters: { [language]: config } }),
      new RegExp(`${language} baseline adapter is missing`),
    );
  }
  console.log(
    "missing baselines: dotnet/jvm/cpp rejected before cluster startup",
  );
});

test("unexpected Store failure is not converted into a mutation assertion", async () => {
  const failure = Object.assign(new Error("unexpected read failure"), {
    category: "store-failure",
    commit: "none",
  });
  const h = {
    clock: async () => ({ value: 0n }),
    put: async () => ({ kind: "applied" }),
    get: async () => ({ mod_revision: "1" }),
  };
  const f = {
    keys: { metadata: () => Buffer.from("m"), payload: () => Buffer.from("p") },
    store: {
      read: async () => {
        throw failure;
      },
    },
  };
  await assert.rejects(
    cases["spi.exact-read-observation"](h, f),
    (error) => error === failure,
  );
});

test("Node JSONL adapter distinguishes invalid public retention from conversion failure", async () => {
  let client, store;
  try {
    const dist = packageProviderDist();
    const errors = [];
    client = new AdapterProcess(
      {
        command: process.execPath,
        args: [
          fileURLToPath(
            new URL(
              "../../framework/languages/node/test/contract/location-etcd-fixtures/provider-adapter.cjs",
              import.meta.url,
            ),
          ),
        ],
        env: {
          ZLINK_ETCD_PROVIDER_DIST: dist,
          NODE_PATH:
            process.env.ZLINK_ETCD_NODE_MODULES ||
            fileURLToPath(
              new URL(
                "../../framework/languages/node/node_modules",
                import.meta.url,
              ),
            ),
        },
      },
      errors,
    );
    store = client.store({
      namespace: "protocol",
      endpoints: ["http://127.0.0.1:1"],
      operationTimeoutMs: 100,
    });
    await assert.rejects(
      store.write({
        conditions: [],
        mutations: [
          {
            kind: "put",
            key: { value: "a" },
            bytes: Buffer.from("x"),
            retentionMs: -1,
          },
        ],
      }),
      (e) => e.category === "argument-error",
    );
    assert.deepEqual(errors, []);
    await assert.rejects(
      client.request({
        op: "write",
        store: "s1",
        request: {
          conditions: [],
          mutations: [{ kind: "put", key: "a", bytesBase64: "!" }],
        },
      }).promise,
      (e) => e.category === "adapter-error",
    );
    assert.ok(errors.length);
    assert.deepEqual(
      await client.request({ op: "cancel", target: "completed" }).promise,
      { kind: "cancelled", active: false },
    );
    console.log(
      "Node adapter: negative retention -> argument-error; invalid base64 -> adapter-error",
    );
  } finally {
    try {
      if (store) await store.dispose();
    } finally {
      if (client) await client.close();
    }
  }
});

test("adapter conversion failures and crashes remain adapter errors", async () => {
  for (const result of [
    { kind: "invented" },
    {
      kind: "found",
      value: {
        bytesBase64: "!",
        version: "v",
        expiresAtMs: null,
        storeNowMs: "0",
      },
    },
  ]) {
    const errors = [];
    const script = `require('node:readline').createInterface({input:process.stdin}).on('line',line=>{const m=JSON.parse(line); const result=m.op==='create'?{kind:'created'}:m.op==='dispose'?{kind:'disposed'}:${JSON.stringify(result)}; process.stdout.write(JSON.stringify({v:1,id:m.id,ok:true,result})+'\\n');});`;
    const client = new AdapterProcess(
      { command: process.execPath, args: ["-e", script] },
      errors,
    );
    const store = client.store({});
    try {
      await assert.rejects(
        store.read({ value: "a" }),
        (e) => e.category === "adapter-error",
      );
      assert.ok(errors.length);
    } finally {
      await store.dispose();
      await client.close();
    }
  }
  const errors = [];
  const client = new AdapterProcess(
    { command: process.execPath, args: ["-e", "process.exit(2)"] },
    errors,
  );
  const store = client.store({});
  try {
    await assert.rejects(
      store.read({ value: "a" }),
      (e) => e.category === "adapter-error",
    );
    assert.ok(errors.some((e) => e.includes("adapter crash")));
  } finally {
    await store.dispose().catch(() => {});
    await client.close();
  }
  console.log("adapter-error: unknown kind, invalid base64 and crash rejected");
});

test("all 38 functions are registered; removing a function fails coverage and restoration passes", () => {
  assert.equal(inventory.cases.length, 38);
  assert.deepEqual(checkExecutors(inventory, cases), []);
  const id = inventory.cases[0].id,
    original = cases[id];
  try {
    delete cases[id];
    assert.deepEqual(checkExecutors(inventory, cases), [
      `missing case function: ${id}`,
    ]);
    console.log(`coverage negative: missing case function: ${id}`);
  } finally {
    cases[id] = original;
  }
  assert.deepEqual(checkExecutors(inventory, cases), []);
  console.log("coverage restored: PASS (38 functions)");
  const runner = new URL("./conformance-runner.mjs", import.meta.url).href;
  const module = new URL("./conformance-cases.cjs", import.meta.url).href;
  const code = `import {createRequire} from 'node:module'; import {runConformance} from ${JSON.stringify(runner)}; const {cases}=createRequire(${JSON.stringify(module)})('./conformance-cases.cjs'); delete cases[${JSON.stringify(id)}]; await runConformance();`;
  const negative = spawnSync(
    process.execPath,
    ["--input-type=module", "-e", code],
    { encoding: "utf8", windowsHide: true },
  );
  assert.equal(negative.status, 1, negative.stderr);
  assert.match(negative.stderr, /missing case function/);
  console.log(
    "missing function runner exit=1; source registration remains restored",
  );
});

function reports(languages) {
  return languages.map((language) => ({
    language,
    cases: inventory.cases.map(({ id, level }) => ({
      id,
      status: "passed",
      ...(level === "cross-language"
        ? {
            pairs: languages.flatMap((writer) =>
              languages.map((reader) => ({ writer, reader, status: "passed" })),
            ),
          }
        : {}),
    })),
  }));
}
test("pair coverage requires complete matrices and permits only explicit host-clock exceptions", () => {
  for (const languages of [
    ["node"],
    ["node", "dotnet", "jvm"],
    inventory.languages,
  ]) {
    const good = reports(languages);
    assert.deepEqual(checkCoverage(inventory, good, languages), []);
    for (const change of [
      (r) => r[0].cases[0].pairs.pop(),
      (r) => r[0].cases[0].pairs.push(r[0].cases[0].pairs[0]),
      (r) => {
        r[0].cases[0].pairs[0].status = "failed";
      },
      (r) => {
        r[0].cases[0].pairs[0].status = "skipped";
      },
      (r) => {
        r[0].cases[0].pairs[0].skip = true;
      },
      (r) => {
        r[0].cases[0].pairs[0].writer = "other";
      },
    ]) {
      const bad = structuredClone(good);
      change(bad);
      assert.ok(checkCoverage(inventory, bad, languages).length);
    }
    console.log(
      `pair coverage ${languages.length}×${languages.length}: positive PASS; missing/duplicate/failed/skipped/unknown rejected`,
    );
  }
  const host = reports(["node"]);
  const threeLanguages = ["node", "dotnet", "jvm"];
  const missingDotnetPair = reports(threeLanguages);
  missingDotnetPair
    .find((r) => r.language === "dotnet")
    .cases.find((c) => c.pairs)
    .pairs.pop();
  assert.ok(
    checkCoverage(inventory, missingDotnetPair, threeLanguages).some(
      (failure) => failure.includes("missing pair"),
    ),
  );
  for (const c of host[0].cases)
    if (hostClockIds.has(c.id)) {
      c.status = "unverified";
      c.reason = "VM unavailable";
    }
  assert.equal(checkCoverage(inventory, host, ["node"]).length, 3);
  assert.deepEqual(
    checkCoverage(inventory, host, ["node"], { allowUnverified: true }),
    [],
  );
  host[0].cases[0].status = "unverified";
  host[0].cases[0].reason = "not a host case";
  assert.ok(
    checkCoverage(inventory, host, ["node"], { allowUnverified: true }).length,
  );
  assert.throws(
    () => replaceExactly("changed source", "target", "replacement"),
    /not-built/,
  );
  assert.throws(
    () => replaceExactly("target target", "target", "replacement"),
    /not-built/,
  );
});

test("not-applicable status is allowed only for declared language exceptions with a reason", () => {
  const id = "etcd.concurrent-cancel-isolation";
  const all = reports(inventory.languages);
  const cpp = all.find((r) => r.language === "cpp");
  const cppCase = cpp.cases.find((c) => c.id === id);
  cppCase.status = "not-applicable";
  cppCase.reason = "no per-batch cancellation token";
  assert.deepEqual(checkCoverage(inventory, all), []);

  for (const mutate of [
    (r) => {
      const target = r.find((x) => x.language === "cpp");
      target.cases = target.cases.filter((c) => c.id !== id);
    },
    (r) => {
      r.find((x) => x.language === "cpp").cases.find((c) => c.id === id).status =
        "skipped";
    },
    (r) => {
      r.find((x) => x.language === "cpp").cases.find((c) => c.id === id).reason =
        "";
    },
    (r) => {
      const other = r
        .find((x) => x.language === "cpp")
        .cases.find((c) => c.id === "etcd.concurrent-counter-limit");
      other.status = "not-applicable";
      other.reason = "not declared";
    },
    ...["node", "dotnet", "jvm"].flatMap((lang) => [
      (r) => {
        const entry = r
          .find((x) => x.language === lang)
          .cases.find((c) => c.id === id);
        entry.status = "not-applicable";
        entry.reason = "not allowed";
      },
      (r) => {
        const target = r.find((x) => x.language === lang);
        target.cases = target.cases.filter((c) => c.id !== id);
      },
    ]),
  ]) {
    const bad = structuredClone(all);
    mutate(bad);
    assert.ok(checkCoverage(inventory, bad).length);
  }
  console.log(
    "not-applicable coverage: cpp with reason PASS; missing/skipped/empty-reason/other-language rejected",
  );
});

function fakeCounterHarness({
  exceedLimit = false,
  writeConflictPut = false,
  driftCounter = false,
  onlyFirstApplied = false,
  corruptAll = false,
  corruptMutates = false,
} = {}) {
  const rows = new Map();
  const now = new Date(1000);
  let appliedCount = 0;
  const read = async (k) => {
    const bytes = rows.get(k.value);
    if (!bytes) return { kind: "missing", storeNow: now };
    return {
      kind: "found",
      value: {
        bytes: Buffer.from(bytes),
        version: { value: "e1:0000000000000001:1" },
        storeNow: now,
      },
    };
  };
  let batchCorrupted = false;
  const pendingWrites = [];
  const write = async (req) => {
    const snapshot = { req, resolved: null };
    pendingWrites.push(snapshot);
    await Promise.resolve();
    const isBadCounter = req.conditions.some(
      (c) =>
        c.kind === "sumAtMost" &&
        c.keys.some((k) => {
          const raw = rows.get(k.value);
          return raw && !/^(0|[1-9][0-9]*)$/.test(raw.toString("utf8"));
        }),
    );
    if (isBadCounter) batchCorrupted = true;
    await Promise.resolve();
    if (corruptAll && batchCorrupted) {
      return { kind: "corrupt", storeNow: now };
    }
    if (isBadCounter) {
      if (corruptMutates) {
        for (const m of req.mutations)
          if (m.kind === "put") rows.set(m.key.value, Buffer.from(m.bytes));
      }
      return { kind: "corrupt", storeNow: now };
    }
    for (const c of req.conditions) {
      if (c.kind === "sumAtMost") {
        const sum = c.keys.reduce(
          (acc, k) => acc + BigInt(rows.get(k.value)?.toString("utf8") || "0"),
          0n,
        );
        if (
          (onlyFirstApplied && appliedCount > 0) ||
          (!exceedLimit && sum + c.delta > c.limit)
        ) {
          if (writeConflictPut) {
            for (const m of req.mutations)
              if (m.kind === "put") rows.set(m.key.value, Buffer.from(m.bytes));
          }
          return { kind: "conflict", storeNow: now };
        }
      }
    }
    appliedCount++;
    const putVersions = [];
    for (const m of req.mutations) {
      if (m.kind === "add") {
        const prev = BigInt(rows.get(m.key.value)?.toString("utf8") || "0");
        const next = prev + m.delta + (driftCounter ? 1n : 0n);
        rows.set(m.key.value, Buffer.from(String(next)));
      } else if (m.kind === "put") {
        rows.set(m.key.value, Buffer.from(m.bytes));
      } else if (m.kind === "delete") {
        rows.delete(m.key.value);
      }
      if (m.kind !== "delete")
        putVersions.push({
          key: m.key,
          version: { value: "e1:0000000000000001:2" },
        });
    }
    return { kind: "applied", storeNow: now, putVersions };
  };
  const store = { read, write };
  return {
    h: {
      language: "node",
      store: () => store,
      pair: async (_f, subject, bytes) => {
        rows.set(subject, Buffer.from(bytes));
      },
    },
    f: { namespace: "ns", store },
  };
}

test("concurrent counter limit catches providers that exceed limit, store conflict writes, or drift", async () => {
  const good = fakeCounterHarness();
  await cases["etcd.concurrent-counter-limit"](good.h, good.f);
  for (const [name, options] of [
    ["exceed-limit", { exceedLimit: true }],
    ["only-first-applied", { onlyFirstApplied: true }],
    ["write-conflict-put", { writeConflictPut: true }],
    ["drift-counter", { driftCounter: true }],
  ]) {
    const bad = fakeCounterHarness(options);
    await assert.rejects(
      cases["etcd.concurrent-counter-limit"](bad.h, bad.f),
      assert.AssertionError,
      name,
    );
    console.log(`concurrent-counter-limit negative (${name}): caught`);
  }
});

test("concurrent corrupt counter isolation catches providers that corrupt healthy batches", async () => {
  const good = fakeCounterHarness();
  await cases["etcd.concurrent-corrupt-counter-isolation"](good.h, good.f);
  for (const [name, options] of [
    ["corrupt-all", { corruptAll: true }],
    ["corrupt-mutates", { corruptMutates: true }],
  ]) {
    const bad = fakeCounterHarness(options);
    await assert.rejects(
      cases["etcd.concurrent-corrupt-counter-isolation"](bad.h, bad.f),
      assert.AssertionError,
      name,
    );
    console.log(`concurrent-corrupt-counter-isolation negative (${name}): caught`);
  }
});

function fakeCancelHarness({
  victimOutcome = "unknown",
  ignoreCancel = false,
  cancelSiblings = false,
  bundle = false,
  serial = false,
  language = "node",
} = {}) {
  const rows = new Map();
  const now = new Date(1000);
  const gates = new Map();
  const keyNames = ["cancel/victim", "cancel/other-applied", "cancel/other-conflict"];
  const createGate = () => {
    let resolveEntered, resolveReleased;
    const entered = new Promise((r) => {
      resolveEntered = r;
    });
    const released = new Promise((r) => {
      resolveReleased = r;
    });
    return {
      entered,
      released,
      resolveEntered,
      release: () => resolveReleased(),
    };
  };
  const sharedGate = bundle ? createGate() : null;
  const victimEnded = Promise.withResolvers();
  let aborted = false;
  const abortListeners = [];
  const notifyAbort = () => {
    aborted = true;
    while (abortListeners.length) abortListeners.shift()();
  };
  const waitRelease = (keyName) =>
    bundle ? sharedGate.released : gates.get(keyName).released;
  const enter = (keyName) => {
    if (bundle) {
      for (const name of keyNames) gates.get(name)?.resolveEntered();
    } else {
      gates.get(keyName)?.resolveEntered();
    }
  };
  const read = async (k) => {
    const bytes = rows.get(k.value);
    if (!bytes) return { kind: "missing", storeNow: now };
    return {
      kind: "found",
      value: {
        bytes: Buffer.from(bytes),
        version: { value: "e1:0000000000000001:1" },
        storeNow: now,
      },
    };
  };
  const write = async (req, signal) => {
    const keyName = req.mutations.find((m) => m.kind === "put")?.key.value;
    const isVictim = keyName === "cancel/victim";
    if (isVictim) {
      signal?.addEventListener("abort", notifyAbort, { once: true });
      if (signal?.aborted) notifyAbort();
      enter(keyName);
      if (ignoreCancel) {
        await waitRelease(keyName);
      } else {
        await Promise.race([
          waitRelease(keyName),
          new Promise((resolve) => {
            if (aborted) resolve();
            else abortListeners.push(resolve);
          }),
        ]);
      }
      if (aborted) {
        if (victimOutcome === "applied") {
          rows.set("cancel/victim", Buffer.from("victim"));
          return {
            kind: "applied",
            storeNow: now,
            putVersions: [
              {
                key: { value: "cancel/victim" },
                version: { value: "e1:0000000000000001:2" },
              },
            ],
          };
        }
        if (victimOutcome === "conflict") {
          return { kind: "conflict", storeNow: now };
        }
        victimEnded.resolve();
        throw Object.assign(new Error("cancelled"), {
          category: "store-failure",
          commit: victimOutcome,
        });
      }
    } else {
      if (serial) await victimEnded.promise;
      enter(keyName);
      if (cancelSiblings) {
        await Promise.race([
          waitRelease(keyName),
          new Promise((resolve) => {
            if (aborted) resolve();
            else abortListeners.push(resolve);
          }),
        ]);
        if (aborted) {
          throw Object.assign(new Error("sibling cancelled"), {
            category: "store-failure",
            commit: "unknown",
          });
        }
      } else {
        await waitRelease(keyName);
      }
    }
    for (const c of req.conditions) {
      if (c.kind === "missing" && rows.has(c.key.value))
        return { kind: "conflict", storeNow: now };
    }
    const putVersions = [];
    for (const m of req.mutations) {
      if (m.kind === "put") {
        rows.set(m.key.value, Buffer.from(m.bytes));
        putVersions.push({
          key: m.key,
          version: { value: "e1:0000000000000001:2" },
        });
      }
    }
    return { kind: "applied", storeNow: now, putVersions };
  };
  const store = { read, write };
  return {
    h: {
      language,
      cluster: { endpoints: ["http://127.0.0.1:1"] },
      put: async (_f, subject, bytes) => {
        rows.set(subject, Buffer.from(bytes));
      },
      proxy: async () => ({
        endpoint: "http://127.0.0.1:2",
        arm: ({ key }) => {
          const name = Buffer.from(key).toString("utf8");
          const gate = createGate();
          gates.set(name, gate);
          return {
            entered: gate.entered,
            release: () => {
              gate.release();
              if (bundle) sharedGate.release();
            },
          };
        },
      }),
      store: () => store,
    },
    f: {
      namespace: "ns",
      keys: { metadata: (k) => k },
      store,
    },
  };
}

test("concurrent cancel isolation accepts separate, bundled and serial batches and catches wrong cancellation", async () => {
  for (const options of [{}, { bundle: true }, { serial: true }]) {
    const good = fakeCancelHarness(options);
    await cases["etcd.concurrent-cancel-isolation"](good.h, good.f);
  }
  for (const [name, options] of [
    ["ignore-cancel", { ignoreCancel: true }],
    ["cancel-siblings", { cancelSiblings: true }],
    ["cancel-siblings-bundled", { cancelSiblings: true, bundle: true }],
    ["victim-applied", { victimOutcome: "applied" }],
    ["victim-conflict", { victimOutcome: "conflict" }],
    ["commit-denied", { victimOutcome: "none" }],
    ["commit-denied-bundled", { victimOutcome: "none", bundle: true }],
    ["cpp-not-applicable", { language: "cpp" }],
  ]) {
    const bad = fakeCancelHarness(options);
    await assert.rejects(
      cases["etcd.concurrent-cancel-isolation"](bad.h, bad.f),
      assert.AssertionError,
      name,
    );
    console.log(`concurrent-cancel-isolation negative (${name}): caught`);
  }
});

test("adapter process encodes sumAtMost/add and decodes corrupt results", async () => {
  const errors = [];
  const capture = path.join(
    os.tmpdir(),
    `zlink-etcd-adapter-capture-${process.pid}-${Date.now()}.json`,
  );
  const script = `const fs=require('node:fs'); require('node:readline').createInterface({input:process.stdin}).on('line',line=>{const m=JSON.parse(line); if(m.op==='write') fs.writeFileSync(process.argv[1], JSON.stringify(m.request)); const result=m.op==='create'?{kind:'created'}:m.op==='dispose'?{kind:'disposed'}:{kind:'corrupt',storeNowMs:'1234'}; process.stdout.write(JSON.stringify({v:1,id:m.id,ok:true,result})+'\\n');});`;
  const client = new AdapterProcess(
    { command: process.execPath, args: ["-e", script, capture] },
    errors,
  );
  const store = client.store({});
  try {
    const result = await store.write({
      conditions: [
        {
          kind: "sumAtMost",
          keys: [{ value: "a" }, { value: "b" }],
          delta: 2n,
          limit: 9223372036854775807n,
        },
      ],
      mutations: [{ kind: "add", key: { value: "a" }, delta: -1n }],
    });
    assert.deepEqual(result, { kind: "corrupt", storeNow: new Date(1234) });
    assert.deepEqual(errors, []);
    assert.deepEqual(JSON.parse(fs.readFileSync(capture, "utf8")), {
      conditions: [
        {
          kind: "sumAtMost",
          keys: ["a", "b"],
          delta: "2",
          limit: "9223372036854775807",
        },
      ],
      mutations: [{ kind: "add", key: "a", delta: "-1" }],
    });
    console.log("adapter sumAtMost/add/corrupt round-trip: PASS");
  } finally {
    await store.dispose();
    await client.close();
    fs.rmSync(capture, { force: true });
  }
});

test("gRPC proxy preserves exact wire bytes, selects semantic boundaries, forwards Auth and cuts connections", async () => {
  const grpc = dependencies("@grpc/grpc-js"),
    loader = dependencies("@grpc/proto-loader");
  const protoRoot = fileURLToPath(
    new URL("../../framework/runtime/protocol/etcd/v3.6.16/", import.meta.url),
  );
  const services = grpc.loadPackageDefinition(
    loader.loadSync(path.join(protoRoot, "etcd/api/etcdserverpb/rpc.proto"), {
      keepCase: true,
      longs: String,
      bytes: Buffer,
      defaults: true,
      includeDirs: [protoRoot],
    }),
  ).etcdserverpb;
  const server = new grpc.Server(),
    received = [];
  const descriptor = (name, method) =>
    Object.values(services[name].service).find((d) =>
      d.path.endsWith(`/${method}`),
    );
  const raw = (d) => ({
    ...d,
    requestDeserialize: (b) => b,
    responseSerialize: (b) => b,
  });
  for (const name of ["KV", "Auth"]) {
    const service = {},
      handlers = {};
    for (const [method, d] of Object.entries(services[name].service)) {
      service[method] = raw(d);
      handlers[method] = (call, cb) => {
        received.push({ path: d.path, bytes: call.request });
        cb(
          null,
          d.responseSerialize(
            d.path.endsWith("/Authenticate")
              ? { token: "test-token" }
              : d.path.endsWith("/Txn")
                ? { succeeded: true }
                : {},
          ),
        );
      };
    }
    server.addService(service, handlers);
  }
  const port = await new Promise((resolve, reject) =>
    server.bindAsync(
      "127.0.0.1:0",
      grpc.ServerCredentials.createInsecure(),
      (e, p) => (e ? reject(e) : resolve(p)),
    ),
  );
  const proxy = await startProxy({ target: `http://127.0.0.1:${port}` });
  const client = new grpc.Client(
    new URL(proxy.endpoint).host,
    grpc.credentials.createInsecure(),
  );
  const call = (d, bytes) =>
    new Promise((resolve, reject) =>
      client.makeUnaryRequest(
        d.path,
        (b) => b,
        (b) => b,
        bytes,
        new grpc.Metadata(),
        { deadline: Date.now() + 3000 },
        (e, r) => (e ? reject(e) : resolve(r)),
      ),
    );
  const txn = descriptor("KV", "Txn"),
    range = descriptor("KV", "Range");
  const key = Buffer.from("n\0m\0a");
  try {
    const request = txn.requestSerialize({
      success: [{ request_range: { key } }],
    });
    await call(txn, request);
    assert.deepEqual(
      received.at(-1).bytes,
      request,
      "absent range_end must stay absent on wire",
    );
    for (const boundary of [
      "apply-before",
      "txn-response",
      "metadata-response",
      "cleanup-before",
      "clock-next",
    ]) {
      const clock = Buffer.from("n\0c");
      const gate = proxy.arm({
        boundary,
        key: boundary === "clock-next" ? clock : key,
      });
      // A nonmatching key must continue without consuming the gate.
      await call(
        txn,
        txn.requestSerialize({
          success: [
            {
              request_put: {
                key: Buffer.from("other"),
                value: Buffer.from("x"),
              },
            },
          ],
        }),
      );
      if (boundary === "clock-next")
        await call(range, range.requestSerialize({ key: clock }));
      const d = ["metadata-response", "clock-next"].includes(boundary)
        ? range
        : txn;
      const body =
        boundary === "metadata-response"
          ? { key, range_end: Buffer.from("z") }
          : boundary === "clock-next"
            ? { key: clock }
            : {
                success: [
                  boundary === "cleanup-before"
                    ? { request_delete_range: { key } }
                    : { request_put: { key, value: Buffer.from([0, 255]) } },
                ],
              };
      const bytes = d.requestSerialize(body),
        count = received.length;
      const pending = call(d, bytes);
      pending.catch(() => {});
      await Promise.race([
        gate.entered,
        pending.then(() => {
          throw new Error("boundary was not held");
        }),
      ]);
      assert.equal(
        received.length,
        count +
          (["txn-response", "metadata-response"].includes(boundary) ? 1 : 0),
      );
      gate.release();
      await pending;
      assert.deepEqual(received.at(-1).bytes, bytes);
    }
    const auth = descriptor("Auth", "Authenticate"),
      authBytes = auth.requestSerialize({ name: "test", password: "test" });
    const result = await call(auth, authBytes);
    assert.equal(auth.responseDeserialize(result).token, "test-token");
    assert.deepEqual(received.at(-1).bytes, authBytes);
    const keyB = Buffer.from("n\0m\0b");
    const gateA = proxy.arm({ boundary: "apply-before", key });
    const gateB = proxy.arm({ boundary: "apply-before", key: keyB });
    const bundledCount = received.length;
    let bundledDone = false;
    const bundled = call(
      txn,
      txn.requestSerialize({
        success: [{ request_put: { key } }, { request_put: { key: keyB } }],
      }),
    ).then((v) => {
      bundledDone = true;
      return v;
    });
    await Promise.all([gateA.entered, gateB.entered]);
    gateA.release();
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(bundledDone, false);
    assert.equal(received.length, bundledCount);
    gateB.release();
    await bundled;
    assert.equal(received.length, bundledCount + 1);
    const lost = proxy.arm({ boundary: "txn-response", key });
    const pending = call(
      txn,
      txn.requestSerialize({ success: [{ request_put: { key } }] }),
    );
    const rejected = assert.rejects(
      pending,
      (e) => e.code === grpc.status.UNAVAILABLE,
    );
    await lost.entered;
    lost.loseResponse();
    await rejected;
    const cut = proxy.arm({ boundary: "apply-before", key });
    const disconnected = call(
      txn,
      txn.requestSerialize({ success: [{ request_put: { key } }] }),
    );
    const cutRejected = assert.rejects(disconnected);
    await cut.entered;
    proxy.disconnect();
    await cutRejected;
    console.log(
      "proxy: five boundaries PASS; exact wire bytes PASS; Auth PASS; response loss/connection cut rejected",
    );
  } finally {
    client.close();
    await proxy.close();
    server.forceShutdown();
  }
});
