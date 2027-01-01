'use strict';

const { ReceiveKind } = require('../../../packages/framework/dist/internal');
const deferred = require('./deferred.cjs');

function objectMessage(record) {
  return record.kind === ReceiveKind.SpotSend ||
    record.kind === ReceiveKind.SpotRequest ||
    record.kind === ReceiveKind.ActorSend ||
    record.kind === ReceiveKind.ActorRequest;
}

// Only a frame received by this host can arm the turn. For Session lifecycle work,
// the owning Spot must register its wake before the test can resume it.
function holdObjectTurn(t, host, { matches = objectMessage, owner, afterAdmission = false } = {}) {
  const runtime = host.locationOwner.runtime;
  const dispatch = host.dispatchMeshRecord.bind(host);
  const decision = runtime.executionDecision.bind(runtime);
  const wakes = new Set();
  const objects = new Set();
  const held = deferred();
  let paused = false;
  const admission = t.mock.getter(runtime, 'ownerAdmissionOpen', () => !paused && owner === undefined);
  const gate = t.mock.method(runtime, 'executionDecision', (object, wake) => {
    if (!paused || (afterAdmission && object === undefined) || decision(object) === 'lost')
      return decision(object, wake);
    if (object === undefined && owner === undefined) held.resolve();
    if (wake) {
      wakes.add(wake);
      objects.add(object);
      if (owner === undefined || object === owner) held.resolve();
    }
    return 'paused';
  });
  const observe = t.mock.method(host, 'dispatchMeshRecord', (...args) => {
    if (matches(args[3])) {
      paused = true;
      observe.mock.restore();
    }
    return dispatch(...args);
  });
  return {
    held: held.promise,
    release(result) {
      paused = false;
      admission.mock.restore();
      if (result) {
        gate.mock.mockImplementation((object, wake) =>
          objects.has(object) ? result : decision(object, wake)
        );
      } else {
        gate.mock.restore();
      }
      for (const wake of wakes) wake();
    }
  };
}

module.exports = { holdObjectTurn };
