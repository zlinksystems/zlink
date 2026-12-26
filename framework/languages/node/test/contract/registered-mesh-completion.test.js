const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkMeshCompletionTable
} = require('../../packages/framework/dist/runtime/backend/mesh-completion-table');
const {
  ZLinkNodeRawMeshBackend
} = require('../../packages/framework/dist/runtime/backend/node/node-raw-mesh-backend');
const {
  ServiceMailbox
} = require('../../packages/framework/dist/runtime/foundation/service-mailbox');
const {
  ReadyDomain
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');

function harness(table, checkSlot = true, stateful) {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  let operationPending = true;
  const requestOperation = {
    id: 7n,
    deadlineMs: undefined,
    hasObserver() {
      return true;
    },
    takeFailure() {
      if (!operationPending) return false;
      operationPending = false;
      return true;
    },
    complete() {
      operationPending = false;
      return true;
    },
    fail() {
      operationPending = false;
      return true;
    },
    isPending() {
      return operationPending;
    },
    setFailureDispatcher() {},
    clearFailureDispatcher() {},
    setObserver() {},
    deferCompletion() {},
    reply() {
      operationPending = false;
      return true;
    },
    replyFailure() {
      operationPending = false;
      return true;
    },
    setSignal() {},
    mapCaller() {
      return false;
    }
  };
  const raw = {
    mailbox: new ServiceMailbox(),
    setLingerMs() {},
    close() {
      this.mailbox.close();
    },
    requestToNode(_target, _parts, _timeout, _admitted, observer, kind) {
      if (checkSlot)
        assert.equal(table.pendingCount, 1, 'completion slot exists before transport submission');
      void promise.then((value) => observer.operationCompleted(requestOperation.id, value, kind));
      return requestOperation;
    }
  };
  const backend = new ZLinkNodeRawMeshBackend('completion', 'local', {}, undefined, undefined, undefined, undefined, { raw, stateful });
  if (table) backend.setCompletionHandler((terminal, materialize) => table.complete(terminal, materialize));
  let ready = 0;
  backend.setReadyHandler(() => {
    ready++;
    return 0;
  });
  return { backend, raw, resolve, ready: () => ready };
}

test('registered completion reaches its caller with the infrastructure pump stopped', async (t) => {
  t.mock.method(globalThis, 'setTimeout', () =>
    assert.fail('completion must not yield to a timer')
  );
  const table = new ZLinkMeshCompletionTable();
  const h = harness(table, false);
  let result;
  const pending = table
    .submit(() => h.backend.requestToNode('peer', [Buffer.from('request')]))
    .then((value) => {
      result = value;
    });
  h.resolve({ terminalResult: 0, failureCode: 0 });
  // Only Promise dispatch runs: neither infrastructure pumping nor timer yield is available.
  for (let i = 0; i < 8; i++) await Promise.resolve();
  assert.equal(result?.terminalResult, 0);
  assert.equal(h.ready(), 0);
  assert.equal(table.pendingCount, 0);
  await pending;
  table.dispose();
});

for (const terminal of ['cancel', 'close']) {
  test(`registered ${terminal} consumes the slot and diagnoses a late native completion`, async () => {
    const diagnostics = [];
    const table = new ZLinkMeshCompletionTable((value) => diagnostics.push(value));
    const h = harness(table);
    const controller = new AbortController();
    const pending = table.submit(
      () => h.backend.requestToNode('peer', [Buffer.from('request')]),
      controller.signal
    );
    const reason = new Error(terminal);
    const rejected = assert.rejects(pending, (error) => error === reason);
    if (terminal === 'cancel') controller.abort(reason);
    else {
      await h.backend.close();
      table.dispose(reason);
    }
    await rejected;
    h.resolve({ terminalResult: 0, failureCode: 0 });
    for (let i = 0; i < 8; i++) await Promise.resolve();
    assert.equal(table.pendingCount, 0);
    assert.equal(diagnostics.length, 1);
    assert.equal(diagnostics[0].kind, 'unknownOrLate');
    assert.equal(h.ready(), 0);
    table.dispose();
  });
}

test('immediate terminal rejection uses the registered owner without infrastructure readiness', async () => {
  const table = new ZLinkMeshCompletionTable();
  const {
    ServiceStatefulRuntime
  } = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
  const {
    wireReplyFailureException
  } = require('../../packages/framework/dist/runtime/framework-errors-internal');
  const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/internal');
  const h = harness(table, true, new ServiceStatefulRuntime({ setServiceIngress() {} }, 'local', 1n));
  const result = await table.submit(() =>
    h.backend.closeActorBoundSession({ actorId: 'missing', nodeRid: 'local', generation: 1n }, 1n)
  );
  assert.equal(
    wireReplyFailureException(result.terminalResult, result.failureCode).kind,
    ZLinkFrameworkErrorKind.InvalidOperation
  );
  assert.equal(table.pendingCount, 0);
  assert.equal(h.ready(), 0);
  table.dispose();
});

test('raw pull completion uses the existing mailbox and releases its claim', async () => {
  const table = new ZLinkMeshCompletionTable();
  const h = harness(undefined, false);
  const operation = h.backend.requestToNode('peer', [Buffer.from('request')]);
  h.resolve({ terminalResult: 0, failureCode: 0 });
  for (let i = 0; i < 8; i++) await Promise.resolve();
  const ready = h.backend.createReadyBatch(1);
  const receive = h.backend.createReceiveBatch(1, 1);
  const drained = h.backend.drainReady(ReadyDomain.Infrastructure, ready);
  assert.equal(drained.records.length, 1);
  assert.equal(drained.records[0].terminalCompletion, true);
  const claim = ready.takeClaim(0);
  try {
    const records = claim.recvBatch(receive).records;
    assert.deepEqual(records[0].operationId, operation);
    assert.equal(records[0].terminalResult, 0);
    assert.equal(h.raw.mailbox.pendingMessages('infrastructure'), 0);
  } finally {
    claim.release();
    ready.close();
    receive.close();
    table.dispose();
  }
});

test('registered materialization failure rejects its consumed slot and late results do not decode', async () => {
  const diagnostics = [];
  const table = new ZLinkMeshCompletionTable((value) => diagnostics.push(value));
  const operationId = { high: 1n, low: 9n };
  const pending = table.submit(() => operationId);
  const failure = new Error('invalid multipart');
  table.complete({ operationId, terminalResult: 0 }, () => {
    throw failure;
  });
  await assert.rejects(pending, (error) => error === failure);
  table.complete({ operationId, terminalResult: 0 }, () =>
    assert.fail('late completion must not decode')
  );
  assert.equal(table.pendingCount, 0);
  assert.equal(diagnostics.length, 1);
  table.dispose();
});

test('submission failure and cancellation release the reserved slot without removing a duplicate waiter', async () => {
  const table = new ZLinkMeshCompletionTable();
  const failure = new Error('submission failed');
  await assert.rejects(
    table.submit(() => {
      throw failure;
    }),
    (error) => error === failure
  );
  assert.equal(table.pendingCount, 0);
  const controller = new AbortController();
  await assert.rejects(
    table.submit(() => {
      controller.abort(failure);
      return { high: 1n, low: 10n };
    }, controller.signal),
    (error) => error === failure
  );
  assert.equal(table.pendingCount, 0);
  const operationId = { high: 1n, low: 11n };
  const first = table.submit(() => operationId);
  await assert.rejects(
    table.submit(() => operationId),
    /already pending/
  );
  assert.equal(table.pendingCount, 1);
  table.complete({
    operationId,
    terminalResult: 0,
    failureCode: 0,
    operationKind: 0,
    kindData: null,
    parts: []
  });
  await first;
  assert.equal(table.pendingCount, 0);
  table.dispose();
});
