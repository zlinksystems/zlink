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

function enqueueGroup(signal) {
  const {
    AdmissionTickets
  } = require('../../packages/framework/dist/runtime/streams/admission-tickets');
  const {
    AdmissionQueueNode
  } = require('../../packages/framework/dist/runtime/streams/admission-queue-node');
  const node = new AdmissionQueueNode(new AdmissionTickets(key), true, {
    signal,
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
    const gate = deferred();
    const result = node.enqueue(() => {
      submitted.push(id);
      return gate.promise;
    }, options);
    return { result, complete: () => gate.resolve(reply) };
  };
  const requests = Array.from({ length: 16 }, (_, id) => enqueue(id));
  return { node, requests, submitted, enqueue };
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
  stop.abort();
  await stopped;
  await assert.rejects(enqueue(21).result, { name: 'AbortError' });
  assert.equal(getEventListeners(stop.signal, 'abort').length, 0);
  for (const request of [...requests, next]) request.complete();
  await Promise.all([...requests, next].map(({ result }) => result));
  assert.equal(submitted.length, 17);
});

test('repeated registrations keep their order across a failed submission', async () => {
  const { node, requests, submitted, enqueue } = enqueueGroup();
  const failure = node.enqueue(() => {
    throw new Error('submission failed');
  });
  const first = enqueue(16, { connection: identity });
  const second = enqueue(17, { connection: identity });
  requests[0].complete();
  await assert.rejects(failure, /submission failed/);
  assert.equal(submitted.at(-1), 16);
  first.complete();
  const reply = await first.result;
  assert.equal(submitted.at(-1), 17);
  second.complete();
  assert.deepEqual(await second.result, reply);
  for (const request of requests) request.complete();
  await Promise.all(requests.map(({ result }) => result));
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
