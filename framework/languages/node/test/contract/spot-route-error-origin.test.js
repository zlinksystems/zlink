'use strict';

// D5: the spot route dispatch error reply carries the framework-origin marker
// (`zlink.origin=framework`) only when the framework itself generated the
// error (missing handler, framework payload decode failure). Application
// handler failures must never carry the marker, so a requester can
// distinguish framework-origin route errors from application errors.

const assert = require('node:assert/strict');
const test = require('node:test');

const {
  ZLinkSpotRoutePacketDispatch
} = require('../../packages/framework/dist/runtime/spots/spot-route-packet-dispatch');
const channelEnvelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { decodeChannelHeader } = require('./helpers/protobuf-channel-header');

const ORIGIN_KEY = 'zlink.origin';

function fakePart(buffer) {
  const data = Buffer.isBuffer(buffer) ? buffer : Buffer.from(buffer);
  return {
    data: () => data,
    size: () => data.length,
    close() {}
  };
}

function encodeRequestParts(packetName, payload) {
  return channelEnvelope.encodeChannelEnvelopeParts(
    1, // ZLinkChannelMessageKind.Request
    'mesh',
    packetName,
    payload,
    undefined,
    undefined,
    undefined,
    'corr-origin-1',
    true
  ).map((part) => fakePart(part));
}

function createReceived(parts) {
  const replies = [];
  return {
    received: {
      parts,
      routingId: 'source-node',
      requestSeq: 7n,
      replyToken: 7n,
      reply() {
        const operation = {
          message(part) {
            replies.push(part);
            return operation;
          },
          submit() {}
        };
        return operation;
      }
    },
    replies
  };
}

function decodeReplyHeader(replies) {
  assert.ok(replies.length >= 1, 'expected an error reply to be written');
  const first = replies[0];
  const bytes = Buffer.isBuffer(first) ? first : Buffer.from(first.data());
  return decodeChannelHeader(bytes);
}

function createDispatch(packetHandlers, dispatchErrors, admission) {
  return new ZLinkSpotRoutePacketDispatch({
    packetHandlers,
    admission,
    nativeSpotId: 'spot-1',
    serial: {
      async execute(work) {
        await Promise.resolve();
        return work();
      }
    },
    getTarget: () => ({}),
    dispatchErrors
  });
}

test('a held Spot request returns one framework deadline failure before decode', async (t) => {
  const now = Date.parse('2026-12-25T00:00:00Z');
  t.mock.timers.enable({ apis: ['Date'], now });
  const gate = { lastReopenedAtMs: now - 1 };
  let calls = 0;
  class Probe {
    handle() {
      calls++;
      return 'reply';
    }
  }
  const dispatch = createDispatch(new Map([['Probe', [{ handlerType: Probe }]]]), undefined, gate);
  const parts = channelEnvelope.encodeChannelEnvelopePartsAtDeadline(
    1, 'mesh', 'Probe', {}, now + 5000, undefined, undefined, 'corr-origin-1'
  ).map(fakePart);
  const { received, replies } = createReceived(parts);
  const turn = dispatch.dispatch(received);
  t.mock.timers.tick(5000);
  gate.lastReopenedAtMs = Date.now();
  assert.equal(await turn, true);
  assert.equal(calls, 0);
  const header = decodeReplyHeader(replies);
  assert.equal(header.kind, 5);
  assert.equal(header.correlationId, 'corr-origin-1');
  assert.equal(header.errorCode, 'deadline_exceeded');
  assert.equal(header.metadata[ORIGIN_KEY], 'framework');
});

test('D5 missing spot route handler reply carries the framework origin marker', async () => {
  const dispatch = createDispatch(new Map());
  const { received, replies } = createReceived(encodeRequestParts('RoutePing', { v: 1 }));

  assert.equal(await dispatch.dispatch(received), true);
  const header = decodeReplyHeader(replies);
  assert.equal(header.kind, 5); // Error reply
  assert.equal(header.metadata[ORIGIN_KEY], 'framework');
  assert.equal(header.correlationId, 'corr-origin-1');
});

test('D5 framework payload decode failure reply carries the framework origin marker', async () => {
  class DecodedHandler {
    handle() {
      throw new Error('handler must not run for an undecodable payload');
    }
  }
  const dispatch = createDispatch(new Map([
    ['RoutePing', [{ handlerType: DecodedHandler }]]
  ]));
  const parts = encodeRequestParts('RoutePing', { v: 1 });
  // Corrupt only the body so the header decodes but the framework's payload
  // decoding fails (PayloadDecodeFailed is framework-generated).
  parts[1] = fakePart(Buffer.from('{invalid-json'));
  const { received, replies } = createReceived(parts);

  assert.equal(await dispatch.dispatch(received), true);
  const header = decodeReplyHeader(replies);
  assert.equal(header.kind, 5);
  assert.equal(header.metadata[ORIGIN_KEY], 'framework');
});

test('D5 application handler failure reply never carries the framework origin marker', async () => {
  class FailingHandler {
    handle() {
      throw new Error('application failure');
    }
  }
  const dispatchEvents = [];
  const dispatch = createDispatch(
    new Map([['RoutePing', [{ handlerType: FailingHandler }]]]),
    {
      flow: { flowCreationEnabled: () => false },
      captureEnabled: () => true,
      report: (event) => dispatchEvents.push(event)
    }
  );
  const { received, replies } = createReceived(encodeRequestParts('RoutePing', { v: 1 }));

  assert.equal(await dispatch.dispatch(received), true);
  const header = decodeReplyHeader(replies);
  assert.equal(header.kind, 5);
  assert.equal(header.errorCode, 'internal_failure');
  assert.equal(header.errorMessage, 'The request failed.');
  assert.equal(header.errorMessage.includes('application failure'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(header.metadata ?? {}, ORIGIN_KEY), false);
  assert.equal(dispatchEvents.length, 1);
  assert.equal(dispatchEvents[0].reason, 'handler_exception');
  assert.equal(dispatchEvents[0].error.message, 'application failure');
});

test('D5 successful spot route reply carries no origin marker', async () => {
  class OkHandler {
    handle() {
      return { ok: true };
    }
  }
  const dispatch = createDispatch(new Map([
    ['RoutePing', [{ handlerType: OkHandler }]]
  ]));
  const { received, replies } = createReceived(encodeRequestParts('RoutePing', { v: 1 }));

  assert.equal(await dispatch.dispatch(received), true);
  const header = decodeReplyHeader(replies);
  assert.equal(header.kind, 2); // Response
  assert.equal(Object.prototype.hasOwnProperty.call(header.metadata ?? {}, ORIGIN_KEY), false);
});

// D5 (client side of the same contract): the route requester's completion
// path decodes the server-written reply above via decodeChannelReply, which
// must surface `.origin` classified as 'framework' (marker present) or
// 'application' (marker absent) -- never leave it undefined/'none' for a
// reply that genuinely round-tripped a remote peer. Residual-convergence fix:
// Node previously left `.origin` unset whenever the marker was absent,
// unlike .NET's ZLinkErrorOriginWire.RemoteReplyOrigin, which always
// classifies a decoded remote reply as framework or application.
test('D5 route requester decode classifies a framework-marked error reply as origin=framework', () => {
  const framed = channelEnvelope.encodeChannelErrorReplyParts(
    { channelName: 'mesh', messageName: 'RoutePing', correlationId: 'corr-origin-2' },
    new (require('../../packages/framework/dist').ZLinkFrameworkException)(
      0 /* NotFound */,
      'no route handler registered'
    ),
    { [ORIGIN_KEY]: 'framework' }
  );
  assert.throws(
    () => channelEnvelope.decodeChannelReply(framed.map((part) => fakePart(part))),
    (error) => error.origin === 'framework'
  );
});

test('D5 route requester decode classifies an unmarked (application) error reply as origin=application, never none/unspecified', () => {
  const framed = channelEnvelope.encodeChannelErrorReplyParts(
    { channelName: 'mesh', messageName: 'RoutePing', correlationId: 'corr-origin-3' },
    new (require('../../packages/framework/dist').ZLinkFrameworkException)(
      4 /* Rejected */,
      'application spot route failure'
    )
  );
  assert.throws(
    () => channelEnvelope.decodeChannelReply(framed.map((part) => fakePart(part))),
    (error) => error.origin === 'application'
  );
});


for (const scenario of [
  { name: 'typed protobuf reply', protobuf: true, typed: true },
  { name: 'JSON reply with a protobuf class', protobuf: false, typed: true },
  { name: 'protobuf reply without a class', protobuf: true, typed: false },
  { name: 'missing handler error', missing: true },
  { name: 'application handler error', failing: true }
]) {
  test(`Spot handler receives ${scenario.name} from another Spot`, async () => {
    const framework = require('../../packages/framework/dist/internal');
    const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
    const { root } = require('protobufjs').parse(
      'syntax = "proto3"; message Reply { string value = 1; }'
    );
    const Reply = root.lookupType('Reply').ctor;
    const { DefaultZLinkSpotOutbound } = require('../../packages/framework/dist/runtime/spots/spot-outbound');
    const { ZLinkSpotSerialTurnExecutor } = require('../../packages/framework/dist/runtime/spots/spot-serial-turn-executor');
    const registration = framework.createFrameworkRegistration({});
    const manager = new framework.ZLinkChannelRuntimeManager(registration, {}, {});
    const transport = new framework.ZLinkRuntimeRouteTransport(() => manager);
    const target = {
      meshName: 'mesh',
      nodeRid: 'target-node',
      spotId: 'target-spot'
    };
    const handle = framework.createSpotHandle(target.spotId, target, async () => target);
    const serial = new ZLinkSpotSerialTurnExecutor(true, 'source-spot');

    class Query {}
    class ReplyHandler {
      handle() {
        if (scenario.failing) throw new Error('application spot failure');
        return scenario.protobuf ? Reply.create({ value: 'spot' }) : { value: 'spot' };
      }
    }
    const targetDispatch = new ZLinkSpotRoutePacketDispatch({
      packetHandlers: new Map(scenario.missing ? [] : [['Query', [{ handlerType: ReplyHandler }]]]),
      nativeSpotId: target.spotId,
      serial: new ZLinkSpotSerialTurnExecutor(true, target.spotId),
      getTarget: () => ({}),
      messageSerializers: registration.messageSerializers
    });
    const outbound = new DefaultZLinkSpotOutbound({
      serial,
      routedTransport: transport,
      sourceSpotProvider: () => ({
        requestToSpot(nodeRid, spotId, parts, _timeout, onAdmitted, operation, receiver) {
          assert.equal(String(nodeRid), target.nodeRid);
          assert.equal(String(spotId), target.spotId);
          const { received, replies } = createReceived(parts.map((part) => fakePart(part)));
          onAdmitted?.();
          targetDispatch.dispatch(received).then(() => {
            const header = decodeReplyHeader(replies);
            assert.equal(replies.length, 2);
            assert.equal(header.correlationId, JSON.parse(received.parts[0].data()).correlationId);
            if (scenario.missing || scenario.failing) {
              assert.equal(header.kind, 5);
              assert.equal(header.metadata?.[ORIGIN_KEY], scenario.missing ? 'framework' : undefined);
            } else {
              assert.equal(header.kind, 2);
            }
            receiver.operationCompleted(
              operation.id,
              replies.map((part) => typeof part.data === 'function' ? part : fakePart(part))
            );
          }).catch((error) => receiver.operationFailed(operation.id, error));
        }
      })
    });
    class ForwardHandler {
      async handle() {
        const call = outbound.requestToSpot(handle, new Query());
        try {
          const reply = await (scenario.typed ? call.submit(Reply) : call.submit());
          return { typed: reply instanceof Reply, value: reply.value };
        } catch (error) {
          return { error: error.message, kind: error.kind, origin: error.origin };
        }
      }
    }
    const sourceDispatch = new ZLinkSpotRoutePacketDispatch({
      packetHandlers: new Map([['Forward', [{ handlerType: ForwardHandler }]]]),
      nativeSpotId: 'source-spot',
      serial,
      getTarget: () => ({})
    });
    try {
      const { received, replies } = createReceived(encodeRequestParts('Forward', {}));
      assert.equal(await sourceDispatch.dispatch(received), true);
      const reply = channelEnvelope.decodeChannelReply(replies.map((part) => typeof part.data === 'function' ? part : fakePart(part)));
      if (scenario.missing) {
        assert.deepEqual(reply, {
          error: 'SPOT route handler not found: Query',
          kind: ZLinkFrameworkErrorKind.InternalFailure,
          origin: 'framework'
        });
      } else if (scenario.failing) {
        assert.deepEqual(reply, {
          error: 'The request failed.',
          kind: ZLinkFrameworkErrorKind.InternalFailure,
          origin: 'application'
        });
      } else if (scenario.protobuf && !scenario.typed) {
        assert.equal(reply.kind, ZLinkFrameworkErrorKind.TypeMismatch);
      } else if (!scenario.protobuf) {
        assert.equal(reply.kind, ZLinkFrameworkErrorKind.ProtocolError);
        assert.match(reply.error, /cannot decode Protobuf message 'Reply'.*reply arrived as JSON/);
      } else {
        assert.deepEqual(reply, { typed: true, value: 'spot' });
      }
    } finally {
      serial.closeAdmission();
    }
  });
}
