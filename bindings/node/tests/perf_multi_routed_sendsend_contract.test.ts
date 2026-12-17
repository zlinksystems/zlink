// SPDX-License-Identifier: MPL-2.0

'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const readline = require('node:readline');
const zlink = require('@zlink-systems/zlink');
const {
  measurementParts,
  submitReply,
  waitForConnectionReady
} = require('../perf/multi/perf_multi_runtime');
const {
  runRoutedSendSendRounds,
  runRoutedSendSendServer,
  sendServerReply,
  trackPendingReplyTask,
} = require('../perf/multi/perf_multi_routed_sendsend');
const { benchmarkEndpoint } = require('../perf/common/perf_endpoint');
const {
  configureTlsClient,
  configureTlsServer
} = require('../perf/common/perf_tls');

function nextTurn(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

test('REQREP perf server submits once and surfaces reply admission failures', () => {
  let submits = 0;
  let submittedPart = null;
  const operation = {
    message(part) {
      submittedPart ??= part;
      return this;
    },
    submit() {
      submits += 1;
      throw new zlink.SubmitError(zlink.SubmitResult.Backpressured, 11);
    }
  };
  const payload = zlink.Message.allocate(1);
  try {
    assert.throws(
      () => submitReply({ reply: () => operation }, payload),
      (error: unknown) => error instanceof zlink.SubmitError
        && (error as { result: number }).result
          === zlink.SubmitResult.Backpressured);
    assert.strictEqual(submittedPart, payload,
      'the reply builder must receive the original received Message');
    assert.equal(submits, 1, 'the perf server must not create an application retry loop');
  } finally {
    payload.close();
  }
});

function within<T>(promise: Promise<T>, timeoutMs = 5_000): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`routed SENDSEND contract timed out after ${timeoutMs}ms`)),
      timeoutMs
    );
    promise.then(
      (value) => { clearTimeout(timer); resolve(value); },
      (error) => { clearTimeout(timer); reject(error); }
    );
  });
}

type ReceiveMode = 'reuse' | 'close-reuse' | 'close-fresh';

function advanceReceived(
  received: InstanceType<typeof zlink.Received>,
  mode: ReceiveMode
): InstanceType<typeof zlink.Received> {
  if (mode === 'reuse') {
    return received;
  }
  received.close();
  return mode === 'close-fresh' ? new zlink.Received() : received;
}

async function runRoutedSendSendContract({
  transport,
  clientCount,
  sendsPerClient,
  payloadSize,
  receiveMode = 'reuse'
}: {
  transport: 'tcp' | 'wss';
  clientCount: number;
  sendsPerClient: number;
  payloadSize: number;
  receiveMode?: ReceiveMode;
}): Promise<void> {
  const serverContext = zlink.createContext();
  const clientContext = zlink.createContext();
  serverContext.options.ioThreads = 4;
  clientContext.options.ioThreads = 4;
  serverContext.options.autoHwmEnabled = true;
  clientContext.options.autoHwmEnabled = true;
  const router = zlink.createRouterSocket(serverContext);
  const dealers = Array.from({ length: clientCount }, () => zlink.createDealerSocket(clientContext));
  let serverReceived = new zlink.Received();
  const clientReceived = dealers.map(() => new zlink.Received());
  const expected = dealers.length * sendsPerClient;
  const pendingReplies: Promise<void>[] = [];

  try {
    const endpoint = await benchmarkEndpoint(
      transport,
      `routed-sendsend-contract-${process.pid}`,
      { suite: 'multi' }
    );
    configureTlsServer(router, transport);
    router.bind(endpoint);
    await Promise.all(dealers.map((dealer, index) => {
      dealer.setRoutingId(zlink.RoutingId.from(Buffer.from(`CLIENT-${index}`)));
      configureTlsClient(dealer, transport);
      return waitForConnectionReady(dealer, () => dealer.connect(endpoint));
    }));
    serverContext.recalculateAutoHwm();
    clientContext.recalculateAutoHwm();

    const payloads = dealers.map(() => Buffer.alloc(payloadSize));
    const inFlightByClient = dealers.map(() => 0);
    const maxInFlightByClient = dealers.map(() => 0);
    const senders = dealers.map(async (dealer, clientIndex) => {
      for (let sequence = 0; sequence < sendsPerClient; sequence += 1) {
        const payload = payloads[clientIndex];
        payload.fill(clientIndex + sequence);
        assert.equal(inFlightByClient[clientIndex], 0);
        inFlightByClient[clientIndex] += 1;
        maxInFlightByClient[clientIndex] = Math.max(
          maxInFlightByClient[clientIndex],
          inFlightByClient[clientIndex]
        );
        try {
          await dealer.send()
            .message(payload)
            .message(Buffer.alloc(0))
            .submit().admitted;
        } finally {
          inFlightByClient[clientIndex] -= 1;
        }
        // Each socket advances after its own admission. This progress point is
        // not a barrier with any other socket.
        await nextTurn();
      }
    });

    const serverPump = (async () => {
      let receivedCount = 0;
      while (receivedCount < expected) {
        while (router.recv(serverReceived, zlink.RecvFlags.DontWait)) {
          assert.ok(serverReceived.routingId);
          assert.equal(serverReceived.parts.length, 2);
          assert.equal(serverReceived.parts[0].data().length, payloadSize);
          assert.equal(serverReceived.parts[1].data().length, 0);
          const sourceParts = serverReceived.parts.slice();
          let replyOperation = serverReceived.send();
          for (const part of sourceParts) {
            replyOperation = replyOperation.message(part);
          }
          const reply = replyOperation.submit().admitted;
          // Admission consumes these Messages immediately. If admission is
          // backpressured, submit() first takes an immutable packet snapshot,
          // consumes the wrappers, and later retries without retaining them.
          assert.equal(sourceParts[0].size(), 0);
          assert.equal(sourceParts[1].size(), 0);
          pendingReplies.push(reply);
          receivedCount += 1;
          serverReceived = advanceReceived(serverReceived, receiveMode);
          await nextTurn();
        }
        await nextTurn();
      }
      await Promise.all(pendingReplies);
    })();

    const clientPump = (async () => {
      let replyCount = 0;
      while (replyCount < expected) {
        for (let index = 0; index < dealers.length; index += 1) {
          while (dealers[index].recv(clientReceived[index], zlink.RecvFlags.DontWait)) {
            const received = clientReceived[index];
            assert.equal(received.parts.length, 2);
            assert.equal(received.parts[0].data().length, payloadSize);
            assert.equal(received.parts[1].data().length, 0);
            replyCount += 1;
            clientReceived[index] = advanceReceived(received, receiveMode);
            await nextTurn();
          }
        }
        await nextTurn();
      }
    })();

    await within(Promise.all([...senders, serverPump, clientPump]), 30_000);
    assert.deepEqual(maxInFlightByClient, dealers.map(() => 1));
  } finally {
    serverReceived.close();
    clientReceived.forEach((received) => received.close());
    dealers.forEach((dealer) => dealer.close());
    router.close();
    clientContext.close();
    serverContext.close();
  }
}

test('routed scheduler advances available sockets while one admission remains pending', async () => {
  // The C runner rotates after 64 accepted sends, or immediately on backpressure.
  const burst = 64;
  const activeSubmissions = 1 + 2 * burst + 1;
  const sockets = [{ id: 0 }, { id: 1 }, { id: 2 }];
  const payloads = sockets.map(() => Buffer.alloc(64));
  const records = payloads.map((payload) => measurementParts(payload));
  const admissions = sockets.map(() => 0);
  const inFlight = sockets.map(() => 0);
  const maxInFlight = sockets.map(() => 0);
  let now = 0n;
  const replyDrains: number[][] = [];
  let releaseSlow;
  const slowAdmission = new Promise<void>((resolve) => { releaseSlow = resolve; });
  let slowOwnedPayload = null;

  const result = await within<{ sent: bigint; accepted: number }>(runRoutedSendSendRounds({
    sockets,
    payloads,
    measurementRecords: records,
    routerClient: false,
    msgSize: 64,
    runId: 1,
    activeStopNs: BigInt(activeSubmissions),
    sendDrainStopNs: BigInt(activeSubmissions) + 20n,
    nowNs: () => now,
    submit: (socket, _routerClient, record) => {
      const index = socket.id;
      assert.equal(inFlight[index], 0);
      assert.strictEqual(record, records[index]);
      admissions[index] += 1;
      inFlight[index] += 1;
      maxInFlight[index] = Math.max(maxInFlight[index], inFlight[index]);
      const backpressured = index === 0 && admissions[index] === 1;
      const admission = backpressured ? slowAdmission : Promise.resolve();
      if (backpressured) {
        slowOwnedPayload = Buffer.from(payloads[index]);
      }
      now += 1n;
      if (!backpressured) inFlight[index] -= 1;
      return {
        result: backpressured
          ? zlink.SubmitResult.Backpressured
          : zlink.SubmitResult.Ok,
        admitted: backpressured
          ? admission.finally(() => { inFlight[index] -= 1; })
          : admission,
      };
    },
    drainReplies: async (_waitMs, _submitDue, deadline) => {
      replyDrains.push(admissions.slice());
      assert.equal(inFlight[0], 1);
      assert.deepEqual(payloads[0], slowOwnedPayload);
      if (deadline != null) releaseSlow();
    },
    yieldTurn: nextTurn,
  }));

  assert.deepEqual(replyDrains, [[1, burst, burst], [1, burst + 1, burst]],
    'both available peers must advance while socket 0 waits for admission');
  assert.equal(admissions[0], 1);
  assert.deepEqual(maxInFlight, [1, 1, 1]);
  assert.equal(result.sent, BigInt(activeSubmissions));
  assert.equal(result.accepted, activeSubmissions - 2); // Late admission and the deadline-edge send.
  assert.deepEqual(inFlight, [0, 0, 0]);
});

test('routed scheduler stops new submits at deadline and drains owned admission', async () => {
  const sockets = [{ id: 0 }];
  const payloads = [Buffer.alloc(64)];
  const records = payloads.map((payload) => measurementParts(payload));
  const submitTimes = [];
  let now = 0n;
  let releasePending;
  const pending = new Promise<void>((resolve) => { releasePending = resolve; });

  const result = await runRoutedSendSendRounds({
    sockets,
    payloads,
    measurementRecords: records,
    routerClient: false,
    msgSize: 64,
    runId: 1,
    activeStopNs: 2n,
    sendDrainStopNs: 10n,
    nowNs: () => now,
    submit: () => {
      submitTimes.push(now);
      return {
        result: zlink.SubmitResult.Backpressured,
        admitted: pending,
      };
    },
    drainReplies: async () => {
      now = 4n;
      releasePending();
    },
    yieldTurn: async () => {
      now += 1n;
      await nextTurn();
    }
  });

  assert.deepEqual(submitTimes, [0n]);
  assert.ok(submitTimes.every((submittedAt) => submittedAt < 2n));
  assert.equal(result.sent, 1n);
  assert.ok(now >= 4n);
});

test('routed scheduler services async progress during an OK submit burst', async () => {
  const sockets = [{ id: 0 }];
  const payloads = [Buffer.alloc(64)];
  const records = payloads.map((payload) => measurementParts(payload));
  let now = 0n;
  let replyDrains = 0;
  let turns = 0;

  const result = await runRoutedSendSendRounds({
    sockets,
    payloads,
    measurementRecords: records,
    routerClient: false,
    msgSize: 64,
    runId: 1,
    activeStopNs: 130n,
    sendDrainStopNs: 140n,
    nowNs: () => now,
    submit: () => {
      now += 1n;
      return {
        result: zlink.SubmitResult.Ok,
        admitted: Promise.resolve(),
      };
    },
    drainReplies: async () => { replyDrains += 1; },
    yieldTurn: async () => { turns += 1; }
  });

  assert.equal(result.sent, 130n);
  assert.equal(replyDrains, 2);
  assert.equal(turns, 2);
});

test('routed scheduler keeps polling while every admission is blocked', async () => {
  const sockets = [{ id: 0 }];
  const payloads = [Buffer.alloc(64)];
  const records = payloads.map((payload) => measurementParts(payload));
  let now = 0n;
  let replyDrains = 0;
  let releaseAdmission;
  const admission = new Promise<void>((resolve) => { releaseAdmission = resolve; });

  const result = await within<any>(runRoutedSendSendRounds({
    sockets,
    payloads,
    measurementRecords: records,
    routerClient: false,
    msgSize: 64,
    runId: 1,
    activeStopNs: 3n,
    sendDrainStopNs: 10n,
    nowNs: () => now,
    submit: () => ({
      result: zlink.SubmitResult.Backpressured,
      admitted: admission,
    }),
    drainReplies: async () => {
      replyDrains += 1;
      if (replyDrains === 2) {
        now = 4n;
        releaseAdmission();
      }
    },
    yieldTurn: nextTurn
  }));

  assert.equal(result.sent, 1n);
  assert.equal(replyDrains, 2);
});

test('routed server reply tracking has no 4096-operation application cap', async () => {
  const pendingTasks = new Set<Promise<void>>();
  const tasks = [];
  const releases = [];
  const failures = [];

  for (let index = 0; index < 4097; index += 1) {
    let release;
    const task = new Promise<void>((resolve) => { release = resolve; });
    tasks.push(task);
    releases.push(release);
    trackPendingReplyTask(pendingTasks, task, (error) => failures.push(error));
  }

  assert.equal(pendingTasks.size, 4097);
  releases.forEach((release) => release());
  await Promise.all(tasks);
  await Promise.resolve();
  assert.equal(pendingTasks.size, 0);
  assert.deepEqual(failures, []);
});

test('routed relay submits replies concurrently without an application FIFO', async () => {
  const releases: Array<() => void> = [];
  const receivedValues = [];
  const submittedParts = [];
  let submits = 0;
  const received = () => {
    const operation = {
      message(part) {
        submittedParts.push(part);
        return this;
      },
      submit() {
        submits += 1;
        return {
          result: zlink.SubmitResult.Backpressured,
          admitted: new Promise<void>((resolve) => releases.push(resolve)),
        };
      }
    };
    const value = {
      send: () => operation,
      parts: [zlink.Message.allocate(64), zlink.Message.allocate(0)]
    };
    receivedValues.push(value);
    return value;
  };

  try {
    const first = sendServerReply(received());
    const second = sendServerReply(received());
    assert.equal(submits, 2, 'a pending reply must not gate the next public submit');
    assert.deepEqual(submittedParts, receivedValues.flatMap((value) => value.parts),
      'the send builder must receive the original received Messages');
    releases.forEach((release) => release());
    await Promise.all([first, second]);
  } finally {
    receivedValues.flatMap((value) => value.parts)
      .forEach((part) => part.close());
  }
});

test('routed relay drain stays inside the server shutdown budget', async (t: import('node:test').TestContext) => {
  const shutdownMs = 5000;
  const ms = 1_000_000n;
  const saved = process.env.PERF_MULTI_SEND_DRAIN_TIMEOUT_MS;
  t.after(() => {
    if (saved === undefined) delete process.env.PERF_MULTI_SEND_DRAIN_TIMEOUT_MS;
    else process.env.PERF_MULTI_SEND_DRAIN_TIMEOUT_MS = saved;
  });
  let now = 0n;
  let drainDeadline: bigint;
  let draining = false;
  const input = Object.assign(new EventEmitter(), { close() {} });
  const admission = new Promise<void>(() => {});
  const submit = t.mock.fn(() => ({
    result: zlink.SubmitResult.Backpressured, admitted: admission,
  }));
  const reply = { message: () => reply, submit };
  const router = {
    bind() {},
    close() {},
    recv: (received: import('../src').Received) => {
      if (submit.mock.callCount() === 0) {
        received.parts = [zlink.Message.allocate(64)];
        if (process.env.PERF_PART_COUNT !== '1') received.parts.push(zlink.Message.allocate(0));
        received.routingId = zlink.RoutingId.from(Buffer.from('client'));
        t.mock.method(received, 'send', () => reply);
        return true;
      }
      input.emit('line', 'STOP');
      return false;
    },
  };
  const modify = t.mock.fn(() => { draining = true; });
  t.mock.method(readline, 'createInterface', () => input);
  t.mock.method(process.hrtime, 'bigint', () => now);
  t.mock.method(console, 'log', () => {});
  t.mock.method(zlink, 'createContext', () => ({ options: {}, recalculateAutoHwm() {}, close() {} }));
  t.mock.method(zlink, 'createRouterSocket', () => router);
  t.mock.method(zlink, 'createPollEvents', () => ({
    sourceKind: () => 0, slot: () => 0, fd: () => 0,
    revents: () => zlink.PollEventFlag.PollIn, close() {},
  }));
  t.mock.method(zlink, 'createPoller', () => ({
    add() {},
    modify,
    close() {},
    wait(_events: unknown, timeoutMs: number) {
      if (!draining) return 1;
      const waitNs = BigInt(timeoutMs) * ms;
      assert.ok(waitNs > 0n && now + waitNs <= drainDeadline);
      now += waitNs;
      return 0;
    },
  }));
  for (const drainMs of [shutdownMs, 1000]) {
    process.env.PERF_MULTI_SEND_DRAIN_TIMEOUT_MS = String(drainMs);
    // Start off zero to check that the deadline is relative to STOP.
    now = 37n * ms;
    drainDeadline = now + BigInt(drainMs) * ms;
    draining = false;
    submit.mock.resetCalls();
    modify.mock.resetCalls();
    await assert.rejects(within(runRoutedSendSendServer({
      options: { transport: 'tcp', endpoint: 'tcp://127.0.0.1:1', msgSize: 64 },
      pattern: 'DEALER_ROUTER_SENDSEND',
      family: 'DEALER_ROUTER',
    })), new RegExp(`relay shutdown drain expired after ${drainMs}ms, pending=1`));
    assert.equal(submit.mock.callCount(), 1);
    assert.deepEqual(modify.mock.calls.map((call) => call.arguments),
      [[router, [zlink.PollEventFlag.PollCompletion]]]);
    assert.equal(now, drainDeadline);
  }
});

test('routed SENDSEND reuses receive envelopes and echoes exactly two application parts', async () => {
  await runRoutedSendSendContract({
    transport: 'tcp',
    clientCount: 4,
    sendsPerClient: 32,
    payloadSize: 64
  });
});

test('routed SENDSEND preserves two-part records under concurrent TCP traffic', async () => {
  await runRoutedSendSendContract({
    transport: 'tcp',
    clientCount: 100,
    sendsPerClient: 512,
    payloadSize: 1024
  });
});

test('routed SENDSEND preserves two-part records under concurrent WSS traffic', async () => {
  await runRoutedSendSendContract({
    transport: 'wss',
    clientCount: 100,
    sendsPerClient: 512,
    payloadSize: 1024
  });
});

test('routed multipart replacement is identical for reuse, close-reuse, and close-fresh', async () => {
  for (const receiveMode of ['reuse', 'close-reuse', 'close-fresh'] as const) {
    await runRoutedSendSendContract({
      transport: 'tcp',
      clientCount: 32,
      sendsPerClient: 256,
      payloadSize: 1024,
      receiveMode
    });
  }
});

test('routed async multipart boundary preserves inline and overflow part storage', async () => {
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const routed = new zlink.Received();
  const echoed = new zlink.Received();

  try {
    const endpoint = await benchmarkEndpoint(
      'tcp',
      `routed-sendsend-small-storage-${process.pid}`,
      { suite: 'multi' }
    );
    router.bind(endpoint);
    dealer.setRoutingId(zlink.RoutingId.from(Buffer.from('small-storage-client')));
    await waitForConnectionReady(dealer, () => dealer.connect(endpoint));

    let stableRoutingId: InstanceType<typeof zlink.RoutingId> | null = null;
    for (const partCount of [2, 8, 9]) {
      const expected = Array.from(
        { length: partCount },
        (_, index) => Buffer.from(`part-${partCount}-${index}`)
      );
      let send = dealer.send();
      for (const part of expected) send = send.message(part);
      await send.submit().admitted;

      const routedDeadline = Date.now() + 5_000;
      let routedReady = router.recv(routed, zlink.RecvFlags.DontWait);
      while (!routedReady && Date.now() < routedDeadline) {
        await nextTurn();
        routedReady = router.recv(routed, zlink.RecvFlags.DontWait);
      }
      assert.equal(routedReady, true);
      assert.equal(routed.parts.length, partCount);
      assert.ok(routed.routingId);
      if (stableRoutingId === null) {
        stableRoutingId = routed.routingId;
      } else {
        // Caller-owned Received storage keeps the validated route facade; the
        // native multipart materializer must not allocate then overwrite a
        // duplicate routing-id Buffer for the same peer.
        assert.strictEqual(routed.routingId, stableRoutingId);
      }
      for (let index = 0; index < partCount; index += 1) {
        assert.deepEqual(routed.parts[index].data(), expected[index]);
      }

      const sourceParts = routed.parts.slice();
      let reply = routed.send();
      for (const part of sourceParts) reply = reply.message(part);
      const admission = reply.submit().admitted;
      for (const part of sourceParts) assert.equal(part.size(), 0);
      await admission;

      const echoDeadline = Date.now() + 5_000;
      let echoReady = dealer.recv(echoed, zlink.RecvFlags.DontWait);
      while (!echoReady && Date.now() < echoDeadline) {
        await nextTurn();
        echoReady = dealer.recv(echoed, zlink.RecvFlags.DontWait);
      }
      assert.equal(echoReady, true);
      assert.equal(echoed.parts.length, partCount);
      for (let index = 0; index < partCount; index += 1) {
        assert.deepEqual(echoed.parts[index].data(), expected[index]);
      }
    }
  } finally {
    routed.close();
    echoed.close();
    dealer.close();
    router.close();
    context.close();
  }
});

test('received routed send preserves its parts when a stale route fails immediately', async () => {
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(1);
  const received = new zlink.Received();

  try {
    const endpoint = await benchmarkEndpoint('tcp', `routed-sendsend-stale-${process.pid}`, {
      suite: 'multi'
    });
    router.options.linger = 0;
    dealer.options.linger = 0;
    router.bind(endpoint);
    dealer.setRoutingId(zlink.RoutingId.from(Buffer.from('stale-client')));
    await waitForConnectionReady(dealer, () => dealer.connect(endpoint));
    await dealer.send().message(Buffer.alloc(64, 0x61)).message(Buffer.alloc(0)).submit().admitted;

    const receiveDeadline = Date.now() + 5_000;
    while (!router.recv(received, zlink.RecvFlags.DontWait) && Date.now() < receiveDeadline) {
      await nextTurn();
    }
    assert.ok(received.routingId);
    assert.equal(received.parts.length, 2);

    poller.add(router, [zlink.PollEventFlag.PollRoute], 0);
    dealer.close();

    // A transport disconnect can precede selected-route removal.
    // Wait for Core's route snapshot before testing stale-route ownership.
    const routeDeadline = Date.now() + 5_000;
    while (router.routesSnapshot().length !== 0 && Date.now() < routeDeadline) {
      poller.wait(events, Math.max(0, routeDeadline - Date.now()));
    }
    assert.deepEqual(router.routesSnapshot(), []);

    const sourceParts = received.parts.slice();
    let immediateError: unknown;
    try {
      received.send().message(sourceParts[0]).message(sourceParts[1]).submit();
    } catch (error) {
      immediateError = error;
    }
    // PollRoute confirmed Core retired the route before target selection.
    assert.ok(immediateError instanceof zlink.SubmitError);
    assert.ok(
      (immediateError as { result: number }).result === zlink.SubmitResult.NotConnected ||
        (immediateError as { result: number }).result === zlink.SubmitResult.NotFound
    );
    assert.equal(sourceParts[0].size(), 64);
    assert.equal(sourceParts[1].size(), 0);
  } finally {
    received.close();
    dealer.close();
    events.close();
    poller.close();
    router.close();
    context.close();
  }
});

test('received routed send terminates its WRITABLE wait when the route owner closes', async () => {
  const context = zlink.createContext();
  context.options.autoHwmEnabled = false;
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const poller = zlink.createPoller();
  const received = new zlink.Received();
  const pendingSends: Promise<void>[] = [];

  try {
    const endpoint = `inproc://routed-sendsend-wait-${process.pid}`;
    router.options.linger = 0;
    router.options.mandatory = true;
    router.options.sendHwm = 1n;
    dealer.options.linger = 0;
    dealer.options.recvHwm = 1n;
    dealer.setRoutingId(zlink.RoutingId.from(Buffer.from('waiting-client')));
    router.bind(endpoint);
    await waitForConnectionReady(dealer, () => dealer.connect(endpoint));
    // Keep the PollCompletion registration: removing it makes this routed send fail
    // with SubmitError instead of reaching the WRITABLE wait (checked 2026-11-17).
    poller.add(router, [zlink.PollEventFlag.PollCompletion], 0);

    await dealer.send().message(Buffer.alloc(64, 0x61)).message(Buffer.alloc(0)).submit().admitted;
    assert.equal(router.recv(received), true);
    assert.ok(received.routingId);
    assert.equal(router.routesSnapshot().length, 1);

    let waiting: ReturnType<ReturnType<typeof router.send>['submit']> | undefined;
    let waitingParts: ReturnType<typeof received.parts.slice> = [];
    // The inproc direction has one shared byte-HWM queue. The empty queue
    // admits one oversized record, and the unread DEALER leaves it full.
    for (let index = 0; index < 2; index += 1) {
      const parts = index === 0
        ? received.parts.slice()
        : [
          zlink.Message.from(Buffer.alloc(64, index)),
          zlink.Message.from(Buffer.alloc(0)),
        ];
      const submission = received.send().message(parts[0]).message(parts[1]).submit();
      if (submission.result === zlink.SubmitResult.Backpressured) {
        waiting = submission;
        waitingParts = parts;
        break;
      }
      assert.equal(submission.result, zlink.SubmitResult.Ok);
      pendingSends.push(submission.admitted);
    }
    assert.ok(waiting, 'small routed-send HWM must leave a WRITABLE wait');
    assert.equal(waiting.result, zlink.SubmitResult.Backpressured);
    assert.equal(waitingParts[0].size(), 0);
    pendingSends.push(waiting.admitted);

    router.close();
    let termination: unknown;
    await assert.rejects(waiting.admitted, (error: unknown) => {
      termination = error;
      return true;
    });
    assert.ok(termination instanceof zlink.SubmitError);
    assert.equal((termination as { result: number }).result, zlink.SubmitResult.Terminated);
  } finally {
    received.close();
    poller.close();
    dealer.close();
    router.close();
    context.close();
    await Promise.allSettled(pendingSends);
  }
});
