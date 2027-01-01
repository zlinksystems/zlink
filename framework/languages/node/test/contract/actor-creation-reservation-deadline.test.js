'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} = require('../../packages/framework/dist');
const {
  ZLinkActorPlacementCoordinator
} = require('../../packages/framework/dist/runtime/host/actor-placement-coordinator');

for (const expire of [true, false]) {
  test(`Actor reservation distinguishes ${expire ? 'the deadline' : 'caller cancellation'}`, async (t) => {
    const timeoutMs = 5000;
    // The deadline passes only after the reservation has started.
    if (expire) t.mock.timers.enable({ apis: ['setTimeout'] });
    const caller = new AbortController();
    const callerCancellation = new DOMException('Caller cancelled', 'AbortError');
    let reservationAttempts = 0;
    const coordinator = new ZLinkActorPlacementCoordinator({
      target: async () => ({
        meshName: 'play',
        nodeRid: 'target',
        nodeGeneration: 1n,
        entrySpotId: 'entry',
        owner: { ownerId: 'owner', leaseGeneration: 1n },
        isLocal: false,
        sourceNodeRid: 'source',
        sourceNodeGeneration: 1n
      }),
      targetHost: () => ({
        meshName: 'play',
        nodeRid: 'target',
        nodeGeneration: 1n,
        entrySpotId: 'entry',
        owner: () => ({ ownerId: 'owner', leaseGeneration: 1n }),
        state: () => 1,
        canHostActor: () => true
      }),
      remoteCreate: async (_mesh, _rid, request, payload) =>
        await coordinator.handleRemoteCreate(
          { kind: 'actorCreate', correlation: 1n, ...request },
          payload.payload,
          async () => {
            throw new Error('callback must not run');
          },
          caller.signal,
          'play'
        ),
      store: {
        // No current Actor authority: creation proceeds to the target reservation.
        async readAuthority() {
          return { kind: 'missing', storeNow: new Date() };
        },
        async readCreationTerminal() {
          return { kind: 'missing', storeNow: new Date() };
        },
        async reserve(_request, signal) {
          reservationAttempts += 1;
          if (!expire) caller.abort(callerCancellation);
          if (signal.aborted) throw signal.reason;
          return await new Promise((_, reject) => {
            signal.addEventListener('abort', () => reject(signal.reason), { once: true });
            if (expire) t.mock.timers.tick(timeoutMs);
          });
        }
      }
    });

    await assert.rejects(
      () =>
        coordinator.create(
          'player-1',
          'player',
          false,
          'play',
          Buffer.from('{}'),
          timeoutMs,
          caller.signal
        ),
      (failure) =>
        expire
          ? failure instanceof ZLinkFrameworkException &&
            failure.kind === ZLinkFrameworkErrorKind.DeadlineExceeded
          : failure === callerCancellation
    );
    assert.equal(reservationAttempts, 1);
  });
}
