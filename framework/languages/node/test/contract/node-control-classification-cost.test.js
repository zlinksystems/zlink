'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkMeshDispatchPump
} = require('../../packages/framework/dist/runtime/backend/mesh-dispatch-pump');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');
const { ZLinkHostServiceRelocationRuntime } = require('../../packages/framework/dist/internal');
const {
  ReadyDomain,
  ReceiveKind
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  decodeActorLeftCommand,
  encodeActorLeftCommand
} = require('../../packages/framework/dist/runtime/protocol/service_wire_codec.generated');

const leave = {
  command: 'actorLeft',
  flags: 0,
  actor: { actorId: 'actor', objectGeneration: 7n },
  previousMembership: { spot: { spotId: 'source-spot', objectGeneration: 11n } },
  currentAuthorityOwnerGeneration: 3n
};

function record(domain, ...payloads) {
  return {
    domain,
    kind: ReceiveKind.NodeSend,
    sourceNodeRid: 'target',
    sourceNodeGeneration: 6n,
    parts: payloads.map((payload) => ({ data: () => Buffer.from(payload) }))
  };
}

test('ordinary node messages bypass ActorLeft decoding', async (t) => {
  const host = Object.create(ZLinkHostServiceRelocationRuntime.prototype);
  const parsed = t.mock.method(JSON, 'parse');
  const [frame] = encodeActorLeftCommand(leave, {});
  const ordinaryHeaders = ['{"kind":3,"channelName":"bench"}', '{malformed'];
  for (const header of [...ordinaryHeaders, frame]) {
    assert.equal(
      await host.tryHandleControl('bench', record(ReadyDomain.Application, header)),
      false
    );
  }
  for (const header of ordinaryHeaders) {
    assert.equal(
      await host.tryHandleControl('bench', record(ReadyDomain.Infrastructure, header, 'body')),
      false
    );
  }
  assert.equal(parsed.mock.callCount(), 0);
});

test('Actor Join submits a bare command 29 and accepts it from the infrastructure mailbox', async () => {
  const sent = [];
  const host = new ZLinkHostServiceRelocationRuntime({
    meshNode: () => ({
      sendToNode: async (rid, frame) => {
        sent.push(['application', rid, frame]);
        return 0;
      },
      sendInfrastructureControl: async (rid, frame) => {
        sent.push(['infrastructure', rid, frame]);
        return 0;
      }
    })
  });
  await host.submitActorJoinSourceLeave('bench', 'source', leave);
  assert.equal(sent.length, 1);
  const [[lane, rid, frame]] = sent;
  assert.equal(lane, 'infrastructure');
  assert.equal(rid, 'source');
  assert.deepEqual(decodeActorLeftCommand([frame], {}), leave);

  const received = [];
  host.acceptActorJoinSourceLeave = (...args) => {
    received.push(args);
    return true;
  };
  assert.equal(
    await host.tryHandleControl('bench', record(ReadyDomain.Infrastructure, frame)),
    true
  );
  assert.deepEqual(received, [['bench', 'target', 6n, leave]]);
});

test('ActorLeft requires a single authenticated infrastructure frame', () => {
  const host = Object.create(ZLinkHostServiceRelocationRuntime.prototype);
  const [frame] = encodeActorLeftCommand(leave, {});
  host.acceptActorJoinSourceLeave = () => assert.fail('invalid frame reached relocation');
  assert.equal(
    host.tryHandleControl('bench', record(ReadyDomain.Infrastructure, frame, 'extra')),
    false
  );
  assert.equal(host.tryHandleControl('bench', record(ReadyDomain.Application, frame)), false);
  assert.equal(
    host.tryHandleControl('bench', {
      ...record(ReadyDomain.Infrastructure, frame),
      sourceNodeRid: null
    }),
    false
  );
  assert.equal(
    host.tryHandleControl('bench', {
      ...record(ReadyDomain.Infrastructure, frame),
      sourceNodeGeneration: undefined
    }),
    false
  );
  assert.equal(
    host.tryHandleControl('bench', {
      ...record(ReadyDomain.Infrastructure, frame),
      sourceNodeGeneration: 0n
    }),
    false
  );
  assert.throws(() =>
    host.tryHandleControl('bench', record(ReadyDomain.Infrastructure, frame.subarray(0, -1)))
  );
  assert.equal(host.tryHandleControl('bench', record(ReadyDomain.Infrastructure)), false);
});

test(
  'a malformed ActorLeft record reports protocol failure and releases the infrastructure claim',
  { timeout: 5000 },
  async () => {
    const host = Object.create(ZLinkHostServiceRelocationRuntime.prototype);
    const [frame] = encodeActorLeftCommand(leave, {});
    const errors = [];
    const events = [];
    host.acceptActorJoinSourceLeave = (...args) => {
      assert.deepEqual(args, ['bench', 'target', 6n, leave]);
      events.push('valid');
      return true;
    };
    const records = [frame.subarray(0, -1), frame].map((payload, index) => {
      const input = record(ReadyDomain.Infrastructure, payload);
      input.parts[0].close = () => events.push(`close ${index}`);
      input.onTerminalCompletion = () => events.push(`terminal ${index}`);
      return input;
    });
    const { deferred } = require('./fixtures/raw-mesh-close');
    const drained = deferred();
    let ready;
    let nextClaim = 0;
    let receiveBatches = 0;
    const pump = new ZLinkMeshDispatchPump(
      {
        setReadyHandler: (handler) => {
          ready = handler;
        },
        createReadyBatch: () => ({
          reset() {},
          close() {},
          takeClaim() {
            const index = nextClaim++;
            return {
              recvBatch: () => ({ ok: true, records: [records[index]] }),
              release: () => events.push(`release claim ${index}`)
            };
          }
        }),
        createReceiveBatch: () => {
          const index = receiveBatches++ - 1;
          return {
            reset(capacity) {
              assert.equal(capacity, 1);
            },
            close() {
              if (index < 0) return;
              events.push(`close batch ${index}`);
              if (index === 1) drained.resolve();
            }
          };
        },
        drainReady: () => ({ ok: true, records: nextClaim < records.length ? [{}] : [] })
      },
      {
        dispatch: (_owner, input) => host.tryHandleControl('bench', input),
        reportError: (error) => errors.push(error)
      }
    );
    pump.start();
    try {
      ready(ReadyDomain.Infrastructure);
      await drained.promise;
    } finally {
      await pump.dispose();
    }
    assert.equal(errors.length, 1);
    assert.match(errors[0].message, /truncat/i);
    assert.deepEqual(events, [
      'close 0',
      'release claim 0',
      'close batch 0',
      'valid',
      'terminal 1',
      'close 1',
      'release claim 1',
      'close batch 1'
    ]);
  }
);

test('Actor Join fails when previous membership is missing', async () => {
  const spotManager = {
    options: {
      entrySpotId: 'entry',
      dispatchEntryActorJoin: () => assert.fail('missing membership must prevent OnJoinedActor')
    },
    formalRemoteActorAdmissions: {
      get: () => ({
        admission: { actorId: 'actor', actorRef: { nodeRid: 'source' }, spotId: 'entry' },
        result: { accepted: true },
        state: 'admitted'
      }),
      markCommitted: () => assert.fail('missing membership must prevent Join completion')
    },
    finalizeActorJoinRelocation: DefaultZLinkSpotManager.prototype.finalizeActorJoinRelocation
  };
  const host = new ZLinkHostServiceRelocationRuntime({
    spotManager: () => spotManager,
    actorManager: () => ({
      getState: () => ({
        nativeActorRef: { actorId: 'actor', generation: 7n, nodeRid: 'target' }
      })
    }),
    meshNode: () => assert.fail('missing membership must not produce a wire command')
  });
  await assert.rejects(
    host.finalizeActorJoinProfiles(
      'bench',
      {
        offer: { reservation: { prepared: { actor: { expected: { payload: Buffer.alloc(0) } } } } },
        staging: {
          envelope: { aggregateId: 'join', participants: [] },
          hidden: new Map([['actor', { actor: { context: { actorId: 'actor' } } }]])
        }
      },
      { authorityOwnerGeneration: 3n }
    ),
    /Actor 'actor' Join has no previous membership/
  );
});
