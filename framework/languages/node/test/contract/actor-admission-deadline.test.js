const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFormalRemoteActorAdmissionRegistry
} = require('../../packages/framework/dist/runtime/spots/formal-remote-actor-admission-registry');
const {
  ZLinkSpotRoutedActorAdmission
} = require('../../packages/framework/dist/runtime/spots/spot-routed-actor-admission');
const {
  ZLinkSpotSerialTurnExecutor
} = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');

const MAX_TIMER_DELAY_MS = 2_147_483_647;
const ADMISSION_TIMEOUT_MS = 25 * 24 * 60 * 60 * 1000;
const actorRef = { actorId: 'actor', nodeRid: 'source', objectGeneration: 1n };
const admission = {
  actorId: actorRef.actorId,
  actorType: 'player',
  actorRef,
  spotId: 'target-spot',
  targetSpotGeneration: 1n,
  expectedMembershipEpoch: 1n,
  requestFingerprint: 'request',
  transferId: 'transfer'
};

function mockNodeTimers(t) {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 0 });
  t.mock.method(performance, 'now', () => Date.now());
  const mockSetTimeout = globalThis.setTimeout;
  // MockTimers accepts oversized delays. Model the native timer's 1 ms fallback.
  t.mock.method(globalThis, 'setTimeout', (callback, delayMs) =>
    mockSetTimeout(callback, delayMs > MAX_TIMER_DELAY_MS ? 1 : delayMs)
  );
}

test('formal admission remains available until its full retention deadline', (t) => {
  mockNodeTimers(t);
  const registry = new ZLinkFormalRemoteActorAdmissionRegistry(ADMISSION_TIMEOUT_MS);
  registry.begin(admission);
  registry.complete(admission.transferId, { accepted: true, actorRef });

  t.mock.timers.tick(1);
  assert.equal(registry.get(admission.transferId)?.state, 'admitted');
  // Simulate an event loop that delivers the first segment 17 ms late.
  t.mock.timers.tick(MAX_TIMER_DELAY_MS + 16);
  assert.equal(registry.get(admission.transferId)?.state, 'admitted');
  t.mock.timers.tick(ADMISSION_TIMEOUT_MS - MAX_TIMER_DELAY_MS - 18);
  assert.equal(registry.get(admission.transferId)?.state, 'admitted');
  t.mock.timers.tick(1);
  assert.equal(registry.get(admission.transferId), undefined);
});

test('finishing Restore cancels the active segment of its source deadline', (t) => {
  mockNodeTimers(t);
  const registry = new ZLinkFormalRemoteActorAdmissionRegistry(ADMISSION_TIMEOUT_MS);
  registry.begin(admission);
  registry.complete(admission.transferId, { accepted: true, actorRef });
  const expire = t.mock.fn();
  const restoring = registry.beginRestore(admission.transferId, performance.now(), {
    remainingMs: ADMISSION_TIMEOUT_MS,
    expire
  });
  assert.equal(restoring?.state, 'restoring');

  t.mock.timers.tick(MAX_TIMER_DELAY_MS);
  assert.equal(expire.mock.callCount(), 0);
  registry.finishRestore(admission.transferId);
  assert.equal(registry.get(admission.transferId), undefined);
  t.mock.timers.tick(ADMISSION_TIMEOUT_MS - MAX_TIMER_DELAY_MS);
  assert.equal(expire.mock.callCount(), 0);
});

test('routed admission replays the result until its full retention deadline', async (t) => {
  mockNodeTimers(t);
  const onActorJoin = t.mock.fn(async () => ({ accepted: true }));
  const routed = new ZLinkSpotRoutedActorAdmission({
    serial: new ZLinkSpotSerialTurnExecutor(),
    getTarget: () => ({ onActorJoin }),
    defaultAccept: false,
    pendingAdmissionTimeoutMs: ADMISSION_TIMEOUT_MS
  });
  async function submit() {
    let response;
    const part = ZLinkBufferMessage.from(Buffer.from(JSON.stringify({
      packetName: '__zlink.actor.join_spot.request',
      phase: 'admission',
      actorId: 'actor',
      actorType: 'player',
      actorNodeRid: 'source',
      actorGeneration: '1',
      expectedMembershipEpoch: '1',
      request: Buffer.from(JSON.stringify('join')).toString('base64'),
      transferId: 'routed-transfer'
    })));
    try {
      assert.equal(await routed.admit({
        parts: [part],
        replyToken: {},
        reply() {
          return {
            message(payload) {
              response = JSON.parse(payload.toString());
              return this;
            },
            submit() {}
          };
        }
      }), true);
      assert.equal(response?.accepted, true);
    } finally {
      part.close();
    }
  }

  await submit();
  t.mock.timers.tick(1);
  await submit();
  assert.equal(onActorJoin.mock.callCount(), 1);
  t.mock.timers.tick(MAX_TIMER_DELAY_MS - 1);
  t.mock.timers.tick(ADMISSION_TIMEOUT_MS - MAX_TIMER_DELAY_MS);
  await submit();
  assert.equal(onActorJoin.mock.callCount(), 2);
});

test('scheduleDeadline never fires for a non-finite delay', (t) => {
  mockNodeTimers(t);
  const { scheduleDeadline } = require('../../packages/framework/dist/runtime/execution/deadline-timer');
  for (const delayMs of [Infinity, NaN]) {
    const callback = t.mock.fn();
    const timer = scheduleDeadline(callback, delayMs);
    timer.unref();
    t.mock.timers.tick(MAX_TIMER_DELAY_MS);
    t.mock.timers.tick(MAX_TIMER_DELAY_MS);
    timer.cancel();
    assert.equal(callback.mock.callCount(), 0, String(delayMs));
  }
});
