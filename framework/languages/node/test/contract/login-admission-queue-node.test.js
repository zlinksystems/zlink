const assert = require('node:assert/strict');
const test = require('node:test');
const { getEventListeners } = require('node:events');
const deferred = require('./helpers/deferred.cjs');
const fixture = require('../../../../runtime/conformance/login-admission-queue-v1.json');
const {
  ZLinkAuthenticationAdmission
} = require('../../packages/framework/dist/runtime/streams/authentication-admission');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const wire = require('@zlink-systems/stream-wire');
const { ZLinkStreamMessageKind } = streamProtocol;

const key = Buffer.alloc(32, 1).toString('base64url');
const identity = {
  nodeRid: 'bg',
  nodeLifecycleGeneration: '7',
  streamName: 'login',
  sessionRid: 'cw'
};
const owner = { ownerId: 'owner', leaseGeneration: '3' };

const {
  ZLinkFrameworkErrorKind
} = require('../../packages/framework/dist/contracts/Errors/ZLinkFrameworkException');
const expired = { kind: ZLinkFrameworkErrorKind.DeadlineExceeded };

function enqueueClock() {
  let time = 0;
  let timer;
  const observers = new Set();
  return {
    now: () => time,
    observe(callback) {
      observers.add(callback);
      return () => observers.delete(callback);
    },
    schedule(callback, delayMs) {
      assert.equal(timer, undefined);
      timer = { callback, at: time + delayMs };
      return () => {
        timer = undefined;
      };
    },
    advance(ms) {
      time += ms;
      for (const observer of observers) observer(time);
      if (timer !== undefined && timer.at <= time) {
        const { callback } = timer;
        timer = undefined;
        callback();
      }
    },
    pending: () => timer?.at
  };
}

function enqueueGroup(signal, clock, { honorTimeout = false } = {}) {
  const {
    AdmissionTickets
  } = require('../../packages/framework/dist/runtime/streams/admission-tickets');
  const {
    AdmissionQueueNode
  } = require('../../packages/framework/dist/runtime/streams/admission-queue-node');
  const shutdown = new AbortController();
  const forwardAbort = () => shutdown.abort();
  signal?.addEventListener('abort', forwardAbort, { once: true });
  const node = new AdmissionQueueNode(new AdmissionTickets(key), true, {
    signal: shutdown.signal,
    now: clock?.now,
    schedule: clock?.schedule,
    local: () => identity,
    owner: () => owner,
    limit: () => 8,
    inFlight: () => 0,
    report: async () => ({ epoch: '42', deliveries: [] }),
    acquire: async () => ({ granted: true, permitId: '1' }),
    release: () => {},
    error: assert.fail
  });
  const submitted = [];
  const pending = [];
  const submissions = new Map();
  const results = [];
  const reply = {
    epoch: '42',
    delivery: {
      streamName: identity.streamName,
      sessionRid: identity.sessionRid,
      kind: 'position',
      position: 1,
      estimatedWaitMs: 0
    }
  };
  const enqueue = (id, options) => {
    let latestAttempt;
    const submit = (timeoutMs, attemptSignal) => {
      submitted.push(id);
      const gate = {};
      gate.promise = new Promise((resolve, reject) => {
        gate.resolve = resolve;
        gate.reject = reject;
      });
      for (const resolve of submissions.get(id) ?? []) resolve();
      submissions.delete(id);
      const attempt = {
        id,
        timeoutMs,
        signal: attemptSignal,
        complete: () => gate.resolve(reply),
        fail: (error) => gate.reject(error)
      };
      pending.push(attempt);
      latestAttempt = attempt;
      let stopObserving = () => {};
      if (honorTimeout && clock !== undefined) {
        const deadline = clock.now() + timeoutMs;
        stopObserving = clock.observe((now) => {
          if (now >= deadline) {
            stopObserving();
            attempt.fail(expired);
          }
        });
      }
      const abort = () => attempt.fail(Object.assign(new Error('aborted'), { name: 'AbortError' }));
      attemptSignal.addEventListener('abort', abort, { once: true });
      const completion = gate.promise.finally(() => {
        stopObserving();
        attemptSignal.removeEventListener('abort', abort);
      });
      attempt.settled = completion.then(
        () => {},
        () => {}
      );
      return completion;
    };
    const result = node.enqueue(submit, options);
    results.push(result);
    return {
      result,
      complete: () => latestAttempt?.complete()
    };
  };
  const requests = Array.from({ length: 16 }, (_, id) => enqueue(id));
  const whenSubmitted = (id) => {
    if (submitted.includes(id)) return Promise.resolve();
    return new Promise((resolve) => {
      const waiters = submissions.get(id) ?? [];
      waiters.push(resolve);
      submissions.set(id, waiters);
    });
  };
  const close = async () => {
    signal?.removeEventListener('abort', forwardAbort);
    shutdown.abort();
    await Promise.allSettled([
      ...results,
      ...pending.map(({ settled }) => settled)
    ]);
  };
  return { node, requests, submitted, pending, enqueue, whenSubmitted, close };
}

test('each node limits concurrent enqueues and preserves FIFO order', async () => {
  const groups = [enqueueGroup(), enqueueGroup()];
  const order = Array.from({ length: 40 }, (_, id) => id);
  for (const { requests, enqueue } of groups) {
    for (const id of order.slice(16)) requests.push(enqueue(id));
  }
  assert.equal(groups[0].submitted.length + groups[1].submitted.length, 32);
  for (const { node, requests, submitted } of groups) {
    assert.deepEqual(submitted, order.slice(0, 16));
    assert.equal((await node.report()).epoch, '42');
    const permit = await node.admit(identity, '42');
    assert.equal(permit.kind, 'admitted');
    permit.release();
    assert.equal(submitted.length, 16);
    for (const [index, request] of requests.entries()) {
      request.complete();
      await request.result;
      assert.deepEqual(submitted, order.slice(0, index + 17));
    }
  }
});

test('waiting enqueues leave the FIFO on cancellation, session end and shutdown', async () => {
  const stop = new AbortController();
  const { node, requests, submitted, enqueue } = enqueueGroup(stop.signal);
  const abort = new AbortController();
  const cancelled = enqueue(16, { signal: abort.signal });
  const first = enqueue(17, { connection: identity });
  const next = enqueue(18);
  const second = enqueue(19, { connection: { ...identity } });
  const last = enqueue(20);
  const rejected = [cancelled, first, second].map(({ result }) =>
    assert.rejects(result, { name: 'AbortError' })
  );
  abort.abort();
  node.sessionEnded(identity);
  await Promise.all(rejected);
  assert.equal(getEventListeners(abort.signal, 'abort').length, 0);
  requests[0].complete();
  await requests[0].result;
  assert.equal(submitted.at(-1), 18);
  const stopped = assert.rejects(last.result, { name: 'AbortError' });
  const stoppedRequests = [...requests.slice(1), next].map(({ result }) =>
    assert.rejects(result, { name: 'AbortError' })
  );
  stop.abort();
  await stopped;
  await Promise.all(stoppedRequests);
  await assert.rejects(enqueue(21).result, { name: 'AbortError' });
  assert.equal(getEventListeners(stop.signal, 'abort').length, 0);
  assert.equal(submitted.length, 17);
});

async function completeAll(requests) {
  for (const request of requests) {
    request.complete();
    await request.result;
  }
}

test('session registrations share a FIFO position and one response until completion', async (t) => {
  const clock = enqueueClock();
  const { node, requests, submitted, enqueue, pending, close } = enqueueGroup(undefined, clock);
  t.after(close);
  const failure = node.enqueue(() => {
    throw new Error('submission rejected');
  });
  const first = enqueue(16, { connection: identity });
  const next = enqueue(17);
  clock.advance(1200);
  const second = enqueue(18, { connection: { ...identity } });
  assert.equal(submitted.length, 16);
  requests[0].complete();
  await assert.rejects(failure, /submission rejected/);
  assert.equal(submitted.at(-1), 16);
  assert.equal(pending.at(-1).timeoutMs, 30_000);
  const third = enqueue(19, { connection: identity });
  first.complete();
  const reply = await first.result;
  assert.equal(await second.result, reply);
  assert.equal(await third.result, reply);
  assert.deepEqual(submitted.slice(16), [16, 17]);
  const again = enqueue(20, { connection: identity });
  await completeAll([...requests, next, again]);
  assert.deepEqual(submitted.slice(16), [16, 17, 20]);
  assert.equal(clock.pending(), undefined);
});

test('each registration keeps its arrival deadline and FIFO position', async (t) => {
  const clock = enqueueClock();
  const {
    requests,
    enqueue,
    pending,
    submitted,
    whenSubmitted,
    close
  } = enqueueGroup(undefined, clock);
  t.after(close);
  const first = enqueue(16, { connection: identity });
  const other = enqueue(17);
  clock.advance(5000);
  const next = enqueue(18);
  const second = enqueue(19, { connection: identity });
  const due = [...requests, first, other];
  const deadlines = due.map(({ result }) => assert.rejects(result, expired));
  const waitingSubmissions = Promise.all([whenSubmitted(16), whenSubmitted(18)]);
  assert.equal(clock.pending(), 30_000);
  clock.advance(25_000);
  await Promise.all(deadlines);
  assert.equal(clock.pending(), 35_000);
  await waitingSubmissions;
  assert.deepEqual(submitted.slice(16), [16, 18]);
  assert.equal(pending[16].timeoutMs, 5000);
  assert.equal(pending[17].timeoutMs, 5000);
  pending[16].complete();
  pending[17].complete();
  await Promise.all([second.result, next.result]);
  assert.equal(clock.pending(), undefined);
});

test('a waiting shared submission uses the latest caller deadline', async (t) => {
  const clock = enqueueClock();
  const { requests, enqueue, pending, close } = enqueueGroup(undefined, clock, { honorTimeout: true });
  t.after(close);
  for (const request of requests) request.result.catch(() => {});
  const first = enqueue(16, { connection: identity });
  clock.advance(2000);
  const second = enqueue(17, { connection: { ...identity } });
  const firstExpired = assert.rejects(first.result, expired);
  clock.advance(27_000);
  requests[0].complete();
  await requests[0].result;
  assert.equal(pending.at(-1).timeoutMs, 3000);
  clock.advance(1000);
  await firstExpired;
  pending.at(-1).complete();
  await second.result;
});

test('an in-flight deadline expires only due callers and resubmits survivors', async (t) => {
  const clock = enqueueClock();
  const {
    requests,
    enqueue,
    pending,
    submitted,
    whenSubmitted,
    close
  } = enqueueGroup(undefined, clock, { honorTimeout: true });
  t.after(close);
  for (const request of requests) request.result.catch(() => {});
  requests[0].complete();
  await requests[0].result;
  const first = enqueue(16, { connection: identity });
  assert.equal(pending.at(-1).id, 16);
  assert.equal(pending.at(-1).signal.aborted, false);
  const firstExpired = assert.rejects(first.result, expired);
  clock.advance(5000);
  await completeAll(requests.slice(1));
  const busy = Array.from({ length: 15 }, (_, index) => {
    const id = index + 17;
    const request = enqueue(id, {
      connection: { ...identity, sessionRid: `busy-${id}` }
    });
    request.result.catch(() => {});
    return request;
  });
  clock.advance(20_000);
  const waiting = enqueue(32, { connection: { ...identity, sessionRid: 'dA' } });
  waiting.result.catch(() => {});
  const second = enqueue(33, { connection: { ...identity } });
  clock.advance(5000);
  await firstExpired;
  await new Promise((resolve) => queueMicrotask(resolve));
  assert.deepEqual(submitted.slice(-1), [16]);
  assert.equal(submitted.includes(32), false);
  assert.equal(pending.at(-1).timeoutMs, 25_000);
  pending.at(-1).complete();
  await second.result;
  await whenSubmitted(32);
  assert.deepEqual(submitted.slice(-2), [16, 32]);
  pending.at(-1).complete();
  await waiting.result;
  await completeAll(busy);
  assert.equal(pending.length, submitted.length);
});

test('host shutdown aborts an in-flight Spot request and removes its listener', async (t) => {
  const stop = new AbortController();
  const { requests, enqueue, pending, close } = enqueueGroup(stop.signal);
  t.after(close);
  requests[0].complete();
  await requests[0].result;
  const request = enqueue(16);
  assert.equal(pending.at(-1).id, 16);
  assert.equal(pending.at(-1).signal.aborted, false);
  const rejected = assert.rejects(request.result, { name: 'AbortError' });
  stop.abort();
  await rejected;
  assert.equal(pending.at(-1).signal.aborted, true);
  assert.equal(getEventListeners(stop.signal, 'abort').length, 0);
});

test('the last caller cancellation aborts the in-flight Spot request', async (t) => {
  const { requests, enqueue, submitted, pending, close } = enqueueGroup();
  t.after(close);
  requests[0].complete();
  await requests[0].result;
  const firstStop = new AbortController();
  const first = enqueue(16, { connection: identity, signal: firstStop.signal });
  const secondStop = new AbortController();
  const second = enqueue(17, { connection: identity, signal: secondStop.signal });
  assert.equal(pending.at(-1).id, 16);
  assert.equal(pending.at(-1).signal.aborted, false);
  assert.deepEqual(submitted.slice(16), [16]);

  const firstAborted = assert.rejects(first.result, { name: 'AbortError' });
  firstStop.abort();
  await firstAborted;
  assert.equal(pending.at(-1).signal.aborted, false);

  const secondAborted = assert.rejects(second.result, { name: 'AbortError' });
  secondStop.abort();
  await secondAborted;
  assert.equal(pending.at(-1).signal.aborted, true);
  assert.equal(getEventListeners(firstStop.signal, 'abort').length, 0);
  assert.equal(getEventListeners(secondStop.signal, 'abort').length, 0);
});

test('session registrations share one timer and release their FIFO entries', async () => {
  const clock = enqueueClock();
  const { node, requests, enqueue, submitted } = enqueueGroup(undefined, clock);
  const sessions = Array.from({ length: 1000 }, (_, id) => ({
    ...identity,
    sessionRid: String(id)
  }));
  const waiting = sessions.map((connection, id) => enqueue(id, { connection }));
  clock.advance(1000);
  const joined = sessions.map((connection, id) => enqueue(id, { connection }));
  assert.equal(submitted.length, 16);
  const results = requests.map(({ result }) => assert.rejects(result, expired));
  for (const [id, connection] of sessions.entries()) {
    if (id % 2 === 0) {
      results.push(assert.rejects(waiting[id].result, { name: 'AbortError' }));
      results.push(assert.rejects(joined[id].result, { name: 'AbortError' }));
      node.sessionEnded(connection);
    } else {
      results.push(assert.rejects(waiting[id].result, expired));
      results.push(assert.rejects(joined[id].result, expired));
    }
  }
  assert.equal(submitted.length, 16);
  clock.advance(29_000);
  assert.equal(clock.pending(), 31_000);
  clock.advance(1000);
  await Promise.all(results);
  assert.equal(clock.pending(), undefined);
  for (const request of requests) request.complete();
  await new Promise((resolve) => queueMicrotask(resolve));
  assert.equal(submitted.length, 16);
});

test('an asynchronously rejected submission returns its slot to the FIFO', async () => {
  const { requests, submitted, enqueue, node } = enqueueGroup();
  const failure = node.enqueue(() => Promise.reject(new Error('submission rejected')));
  const next = enqueue(16);

  requests[0].complete();
  await requests[0].result;
  await assert.rejects(failure, /submission rejected/);
  assert.equal(submitted.at(-1), 16);

  next.complete();
  await next.result;
  for (const request of requests.slice(1)) request.complete();
  await Promise.all(requests.slice(1).map(({ result }) => result));
});

test('login admission fixture has 10 node scenarios', () => {
  assert.equal(fixture.nodeScenarios.length, 10);
});

for (const { name, given, steps } of fixture.nodeScenarios) {
  test(`login admission node fixture: ${name}`, async () => {
    const {
      AdmissionTickets
    } = require('../../packages/framework/dist/runtime/streams/admission-tickets');
    const {
      AdmissionQueueNode
    } = require('../../packages/framework/dist/runtime/streams/admission-queue-node');
    const codec = new AdmissionTickets(key);
    const now = 1_700_000_000_000;
    const requests = [];
    const releases = [];
    const epoch = String(given.reportedEpoch ?? 42);
    const sent = [];
    const socket = {
      async submit(routingId, message) {
        sent.push({ routingId, bytes: message.toBytes() });
      }
    };
    const admission = new ZLinkAuthenticationAdmission({
      authenticationPacketName: 'Login',
      authenticationRetryDelayMs: 500,
      maxConcurrentAuthentications: 8
    });
    const requestHeader = {
      kind: ZLinkStreamMessageKind.Request,
      name: 'Login',
      requestSeq: 1n,
      correlationId: '1'
    };
    let handlerCalls = 0;
    let releaseAuthentication;
    const node = new AdmissionQueueNode(codec, given.globalLimit != null, {
      local: () => identity,
      owner: () => owner,
      limit: () => 8,
      inFlight: () => 0,
      report: async () => ({ epoch, deliveries: [] }),
      acquire: async (request) => {
        requests.push(request);
        if (given.spotPermit === 'noResponseWithinSpotRequestTimeout')
          throw new Error('Spot request timeout');
        return given.spotPermit === 'granted'
          ? { granted: true, permitId: '1' }
          : { granted: false };
      },
      release: (release) => releases.push(release),
      error: () => {},
      now: () => now
    });
    if (given.reportedEpoch != null) await node.report();
    let ticket = codec.issue(
      identity,
      given.ticketState === 'wrong-epoch' ? 41n : BigInt(epoch),
      now + (given.ticketState === 'expired' ? -2001 : 30_000)
    );
    if (given.ticketState === 'missing') ticket = undefined;
    if (given.ticketState === 'bad-signature') {
      const bytes = Buffer.from(ticket, 'base64url');
      bytes[48] ^= 1;
      ticket = bytes.toString('base64url');
    }
    let lease;
    for (const { action, expect } of steps) {
      if (action === 'authenticate') {
        const verified = node.verify(identity, ticket);
        if (expect.decision === 'stageOne') {
          assert.equal(verified, epoch);
          assert.equal(requests.length, 0);
          assert.equal(handlerCalls, expect.handlerCallsBeforeStageOne);
          releaseAuthentication = admission.tryAcquire();
          assert.equal(admission.activeCount, 1);
          handlerCalls += 1;
          releaseAuthentication();
          assert.equal(admission.activeCount, 0);
          continue;
        }
        if (verified === undefined) {
          await admission.replyRejected(socket, 'session', requestHeader, 'queueRequired');
        }
        let result = verified === undefined ? { kind: 'queueRequired' } : undefined;
        if (verified !== undefined) {
          releaseAuthentication = admission.tryAcquire();
          if (releaseAuthentication === undefined) result = { kind: 'unavailable' };
          else result = await node.admit(identity, verified);
          if (result.kind === 'admitted') {
            assert.equal(admission.activeCount, 1);
            handlerCalls += 1;
            lease = result.release;
          } else {
            releaseAuthentication();
            releaseAuthentication = undefined;
            await admission.replyRejected(
              socket,
              'session',
              requestHeader,
              result.kind === 'queueRequired' ? 'queueRequired' : 'unavailable'
            );
          }
        }
        assert.equal(
          result.kind,
          expect.errorCode === undefined
            ? 'admitted'
            : expect.metadata === undefined
              ? 'unavailable'
              : 'queueRequired'
        );
        assert.equal(handlerCalls, expect.handlerCalls ?? (result.kind === 'admitted' ? 1 : 0));
        if (expect.stageOneInFlightDelta !== undefined)
          assert.equal(admission.activeCount, expect.stageOneInFlightDelta);
        if (expect.errorCode !== undefined) {
          const frame = streamProtocol.decodeStreamFrame(sent.at(-1).bytes);
          const header = streamProtocol.decodeStreamHeader(frame.header);
          const control = wire.decodeStreamWireHeader(frame.header);
          assert.equal(header.kind, ZLinkStreamMessageKind.Error);
          assert.equal(
            control.metadata.get('$zlink.admission.queueRequired'),
            expect.metadata?.['$zlink.admission.queueRequired']
          );
          assert.equal(header.metadata.get('$zlink.admission.queueRequired'), undefined);
          assert.equal(JSON.parse(Buffer.from(frame.payload).toString()).code, expect.errorCode);
        }
        if (expect.admitPermitRequests !== undefined)
          assert.equal(requests.length, expect.admitPermitRequests);
        if (expect.admitPermitRequestSeq !== undefined)
          assert.equal(requests[0].requestSeq, String(expect.admitPermitRequestSeq));
        if (expect.releasePermitSends !== undefined)
          assert.equal(releases.length, expect.releasePermitSends);
      } else if (action === 'handlerCompleted') {
        lease();
        lease();
        releaseAuthentication();
        releaseAuthentication();
        releaseAuthentication = undefined;
        assert.equal(admission.activeCount, 0);
        assert.equal(releases.length, expect.releasePermitSends);
      } else if (action === 'nodeReport') {
        const report = node.snapshot();
        assert.equal(report.resolvedRequestSeq, String(expect.resolvedRequestSeq));
        assert.deepEqual(report.heldPermits, expect.heldPermits);
      } else {
        assert.fail(`Unknown node fixture action: ${action}`);
      }
    }
  });
}

test('a report tick skips an outstanding NodeReport and preserves changes made during it', async () => {
  const {
    AdmissionTickets
  } = require('../../packages/framework/dist/runtime/streams/admission-tickets');
  const {
    AdmissionQueueNode
  } = require('../../packages/framework/dist/runtime/streams/admission-queue-node');
  const reports = [];
  const response = { epoch: '42', deliveries: [] };
  const reply = deferred();
  const node = new AdmissionQueueNode(new AdmissionTickets(key), true, {
    local: () => identity,
    limit: () => 2,
    inFlight: () => 0,
    report: (report) => {
      reports.push(report);
      return reports.length === 1 ? reply.promise : Promise.resolve(response);
    }
  });
  const second = { ...identity, sessionRid: 'dA' };
  node.ticketUsed(identity);
  const tick = () => node.report();
  const firstReport = tick();
  node.ticketUsed(identity);
  node.sessionEnded(second);
  assert.equal(await tick(), undefined);
  assert.equal(reports.length, 1);
  reply.resolve(response);
  await firstReport;
  await tick();
  await tick();
  const used = { streamName: 'login', sessionRid: 'cw' };
  const ended = { streamName: 'login', sessionRid: 'dA' };
  assert.deepEqual(
    reports.map(({ usedTickets, endedSessions }) => ({ usedTickets, endedSessions })),
    [
      { usedTickets: [used], endedSessions: [] },
      { usedTickets: [used], endedSessions: [ended] },
      { usedTickets: [], endedSessions: [] }
    ]
  );
});

test('a failed report or enqueue closes ticket admission until a new report succeeds', async () => {
  const {
    AdmissionTickets
  } = require('../../packages/framework/dist/runtime/streams/admission-tickets');
  const {
    AdmissionQueueNode
  } = require('../../packages/framework/dist/runtime/streams/admission-queue-node');
  const codec = new AdmissionTickets(key);
  const now = 1_700_000_000_000;
  let available = true;
  const reports = [];
  const node = new AdmissionQueueNode(codec, true, {
    local: () => identity,
    owner: () => owner,
    limit: () => 2,
    inFlight: () => 1,
    report: async (report) => {
      reports.push(report);
      if (!available) throw new Error('no Object Server');
      return { epoch: '42', deliveries: [] };
    },
    acquire: async () => ({ granted: true, permitId: '1' }),
    release: () => {},
    now: () => now
  });
  const ticket = codec.issue(identity, 42n, now + 30_000);
  await node.report();
  assert.equal(node.verify(identity, ticket), '42');
  const { release } = await node.admit(identity, '42');

  node.ticketUsed(identity);
  node.sessionEnded({ ...identity, sessionRid: 'dA' });
  available = false;
  await assert.rejects(node.report(), /no Object Server/);
  assert.equal(node.verify(identity, ticket), undefined);
  assert.deepEqual(node.snapshot().heldPermits, ['1']);

  available = true;
  await node.report();
  assert.deepEqual(reports[1].usedTickets, [{ streamName: 'login', sessionRid: 'cw' }]);
  assert.deepEqual(reports[1].endedSessions, [{ streamName: 'login', sessionRid: 'dA' }]);
  assert.deepEqual(reports[2].usedTickets, reports[1].usedTickets);
  assert.deepEqual(reports[2].endedSessions, reports[1].endedSessions);
  assert.equal(node.verify(identity, ticket), '42');
  assert.deepEqual(node.snapshot().heldPermits, ['1']);
  release();

  await assert.rejects(
    node.enqueue(async () => {
      throw new Error('no Object Server');
    }),
    /no Object Server/
  );
  assert.equal(node.verify(identity, ticket), undefined);
});
