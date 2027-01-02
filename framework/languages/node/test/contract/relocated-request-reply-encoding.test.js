'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { inspect } = require('node:util');
const protobuf = require('protobufjs');
const framework = require('../../packages/framework/dist');
const {
  ZLinkActorHandoffCoordinator
} = require('../../packages/framework/dist/runtime/actors/actor-handoff');
const {
  createEmptyInMemoryLocationStoreForTesting
} = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const {
  actorId,
  timeout,
  startCapturedActorRequestRelocation
} = require('./fixtures/captured-actor-request-relocation');
const deferred = require('./helpers/deferred.cjs');
const telemetry = require('./helpers/telemetry-log-capture');

const { root } = protobuf.parse(`
  syntax = "proto3";
  package zlink.relocated.reply;
  message Probe { string text = 1; uint32 number = 2; }
`);
root.resolveAll();
const Probe = root.lookupType('zlink.relocated.reply.Probe').ctor;

const refused = {
  NestedProtobuf: () => ({ text: 'outer', inner: new Probe({ text: 'inner', number: 1 }) }),
  Cycle: () => {
    const value = { text: 'cycle' };
    value.self = value;
    return value;
  },
  LargeBigInt: () => ({ value: 2n ** 70n }),
  Undefined: () => undefined
};
const accepted = {
  Protobuf: () => new Probe({ text: 'typed', number: 7 }),
  BigInt: () => ({ value: 5n }),
  Bytes: () => ({ value: new Uint8Array([1, 2, 3]) }),
  Json: () => ({ text: 'plain', items: [1, null, { nested: true }] })
};
const replies = { ...refused, ...accepted };

test.after(() => telemetry.close());

/** What the requester sees: the reply, or the kind and text of the error. */
async function outcome(reply) {
  try {
    return { reply: await reply };
  } catch (error) {
    return { type: error.constructor.name, kind: error.kind, message: error.message };
  }
}

async function dispatchFailures() {
  await telemetry.observed();
  const failures = telemetry.records
    .filter(
      ({ eventId, packetName }) => eventId === 'zlink.dispatch_error' && packetName in replies
    )
    .map(({ packetName, surface, messageKind, reason, action, errorMessage }) => ({
      packetName,
      surface,
      messageKind,
      reason,
      action,
      errorMessage
    }))
    .sort((left, right) => left.packetName.localeCompare(right.packetName));
  telemetry.reset();
  return failures;
}

for (const requester of ['source', 'independent host']) {
  test(
    `a relocated Actor request gets the reply of an Actor that did not move (${requester})`,
    { timeout: 60_000 },
    async (t) => {
      const { client, relocate, releaseCapture } = await startCapturedActorRequestRelocation(
        t,
        createEmptyInMemoryLocationStoreForTesting(),
        requester === 'independent host',
        replies
      );
      const ask = (packetName) => {
        const call = client.requestToActor(actorId, {}).packetName(packetName).timeout(timeout);
        return packetName === 'Protobuf' ? call.submit(Probe) : call.submit();
      };
      telemetry.reset();
      const settled = {};
      for (const packetName of Object.keys(replies)) {
        settled[packetName] = await outcome(ask(packetName));
      }
      const failures = await dispatchFailures();
      for (const packetName of Object.keys(refused)) {
        assert.equal(
          settled[packetName].kind,
          framework.ZLinkFrameworkErrorKind.InternalFailure,
          inspect(settled[packetName])
        );
      }
      assert.ok(settled.Protobuf.reply instanceof Probe, inspect(settled.Protobuf));
      assert.deepEqual(
        failures.map(({ packetName }) => packetName),
        Object.keys(refused).sort((left, right) => left.localeCompare(right))
      );

      const { moving, capturing } = relocate();
      await capturing;
      const captured = deferred();
      const requests = {};
      let remaining = Object.keys(replies).length;
      const { capture } = ZLinkActorHandoffCoordinator.prototype;
      t.mock.method(ZLinkActorHandoffCoordinator.prototype, 'capture', function (...request) {
        const reply = capture.apply(this, request);
        if (reply !== undefined && --remaining === 0) captured.resolve();
        return reply;
      });
      for (const packetName of Object.keys(replies))
        requests[packetName] = outcome(ask(packetName));
      // The relocating Actor holds every request before its state leaves the source.
      await captured.promise;
      releaseCapture.resolve();
      const relocated = {};
      for (const packetName of Object.keys(replies)) {
        relocated[packetName] = await requests[packetName];
      }
      const result = await moving;
      assert.equal(
        result.outcome,
        framework.ZLinkFrameworkRelocationOutcome.Relocated,
        inspect(result)
      );
      assert.deepEqual(relocated, settled);
      assert.deepEqual(await dispatchFailures(), failures);
    }
  );
}
