'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkMeshDispatchPump
} = require('../../packages/framework/dist/runtime/backend/mesh-dispatch-pump');
const { DefaultZLinkSpotManager } = require('../../packages/framework/dist/runtime/spots');
const {
  RawServiceMeshRuntime,
  ZLinkHostServiceRelocationRuntime
} = require('../../packages/framework/dist/internal');
const {
  ApplicationJobQueue,
  resolveApplicationJobQueueConfiguration
} = require('../../packages/framework/dist/runtime/host/application-job-queue');
const {
  ReadyDomain,
  ReceiveKind
} = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  decodeServiceWireRecord,
  encodeServiceRecord
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  decodeRouteMeshIngress
} = require('../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants.generated');
const relocationControlIngress = require('./helpers/relocation-control-ingress');

const leave = {
  command: 'actorLeft',
  flags: 0,
  actor: { actorId: 'actor', objectGeneration: 7n },
  previousMembership: { spot: { spotId: 'source-spot', objectGeneration: 11n } },
  currentAuthorityOwnerGeneration: 3n
};

const wireLeave = {
  actorId: leave.actor.actorId,
  actorObjectGeneration: leave.actor.objectGeneration,
  previousMembershipSpotId: leave.previousMembership.spot.spotId,
  previousMembershipSpotObjectGeneration: leave.previousMembership.spot.objectGeneration,
  currentAuthorityOwnerGeneration: leave.currentAuthorityOwnerGeneration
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
  const frame = encodeServiceRecord('actorLeft', wireLeave);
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
  assert.deepEqual(decodeServiceWireRecord([frame]).value.actorLeft, wireLeave);

  const received = [];
  host.acceptActorJoinSourceLeave = (...args) => {
    received.push(args);
    return true;
  };
  assert.equal(
    await host.tryHandleControl('bench', relocationControlIngress(record(ReadyDomain.Infrastructure, frame))),
    true
  );
  assert.deepEqual(received, [['bench', 'target', 6n, leave]]);
});

test('ActorLeft requires a single authenticated infrastructure frame', () => {
  const host = Object.create(ZLinkHostServiceRelocationRuntime.prototype);
  const frame = encodeServiceRecord('actorLeft', wireLeave);
  host.acceptActorJoinSourceLeave = () => assert.fail('invalid frame reached relocation');
  assert.throws(() => decodeRouteMeshIngress([frame, Buffer.from('extra')], false), {
    name: 'ServiceWireValidationError',
    rule: 'payload-descriptor-frame'
  });
  assert.throws(() => decodeRouteMeshIngress([frame.subarray(0, -1)], false), {
    name: 'ServiceWireParseError'
  });
  assert.throws(() => decodeRouteMeshIngress([], false), { name: 'ServiceWireParseError' });

  const valid = relocationControlIngress(record(ReadyDomain.Infrastructure, frame));
  for (const overrides of [
    { domain: ReadyDomain.Application },
    { sourceNodeRid: null },
    { sourceNodeGeneration: undefined },
    { sourceNodeGeneration: 0n }
  ]) {
    assert.equal(host.tryHandleControl('bench', { ...valid, ...overrides }), false);
  }
});

test(
  'malformed ActorLeft is reported and released before valid infrastructure dispatch',
  { timeout: 5000 },
  async () => {
    const host = Object.create(ZLinkHostServiceRelocationRuntime.prototype);
    const frame = encodeServiceRecord('actorLeft', wireLeave);
    const errors = [];
    const events = [];
    host.acceptActorJoinSourceLeave = (...args) => {
      assert.deepEqual(args, ['bench', 'target', 6n, leave]);
      events.push('valid');
      return true;
    };
    const rawQueue = new ApplicationJobQueue(resolveApplicationJobQueueConfiguration({
      maxQueuedApplicationJobs: 1n
    }));
    const malformed = [{
      sourceRid: 'target',
      sourceRoute: Buffer.from('target'),
      routeGeneration: 6n,
      parts: [frame.subarray(0, -1)],
      close: () => events.push('close malformed')
    }];
    const descriptor = {
      meshName: 'bench',
      nodeRoutingId: 'source',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      advertisedEndpoint: 'inproc://actor-left-validation',
      channels: [],
      state: 'serving',
      securityIdentity: 'default',
      applicationVersion: 1n,
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      objectRole: 'server',
      placementWeight: 100,
      activeCapacityLimit: 1,
      pendingCapacityLimit: 1,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    };
    const raw = new RawServiceMeshRuntime({
      descriptor,
      applicationJobQueue: rawQueue,
      onProtocolError(event) {
        assert.deepEqual(event, {
          sourceRoutingId: 'target', request: false, replied: false, command: undefined
        });
        events.push('malformed');
      },
      bindingPort: {
        createHost: () => ({
          createRouter: () => ({
            setRoutingId() {},
            setReceiveFlowState() {},
            bind() {},
            localEndpoint: () => descriptor.advertisedEndpoint,
            receive: () => malformed.shift(),
            close() {}
          }),
          close() {}
        })
      }
    });
    raw.start();
    try {
      assert.equal(raw.topology.admit({
        ...descriptor,
        nodeRoutingId: 'target',
        advertisedEndpoint: 'inproc://actor-left-peer'
      }, 6n, undefined, () => raw.liveness.admit('target', 6n, 0), ServiceWireCommand.admit), 'admitted');
      assert.equal(await raw.pumpOne(0), 'protocolError');
      assert.equal(rawQueue.snapshot().permitsInUse, 0n);
      assert.equal(raw.mailbox.pendingMessages('infrastructure'), 0);
    } finally {
      raw.close();
    }

    const valid = relocationControlIngress(record(ReadyDomain.Infrastructure, frame));
    valid.parts[0].close = () => events.push('close valid');
    valid.onTerminalCompletion = () => events.push('terminal valid');
    const records = [valid];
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
              if (index === 0) drained.resolve();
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
    assert.deepEqual(errors, []);
    assert.deepEqual(events, [
      'malformed',
      'close malformed',
      'valid',
      'terminal valid',
      'close valid',
      'release claim 0',
      'close batch 0'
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
