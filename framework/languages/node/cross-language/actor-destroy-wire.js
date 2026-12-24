/* SPDX-License-Identifier: Elastic-2.0 */

const binding = require('@zlink-systems/zlink');
const {
  serviceRecordCommand
} = require('../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  decodeServiceWireRecord
} = require('../packages/framework/dist/runtime/foundation/service-wire-protobuf');

const COMMAND_ACTOR_DESTROY = 27;

// The TCP proxy observes frames on the wire. This observer counts attempts
// at the public binding boundary, including attempts that Core rejects.
function observeDestroySubmissions(emit) {
  const originalFactory = binding.createRouterSocket;
  let observed = false;
  let recognized = false;

  function observe(parts) {
    let command;
    try {
      command = serviceRecordCommand(decodeServiceWireRecord(parts).value);
    } catch (error) {
      // Thrown from here, it would reach the runtime as a failed submission.
      emit('error', { message: `submission observer: ${error.message}` });
      return;
    }
    if (command === COMMAND_ACTOR_DESTROY) {
      emit('command27Submitted');
    } else if (!recognized) {
      // Zero command 27 submissions mean something only if this observer can read a record.
      recognized = true;
      emit('submissionRecognized', { command });
    }
  }

  binding.createRouterSocket = function (...args) {
    const socket = originalFactory.apply(this, args);
    for (const method of ['send', 'request']) {
      const original = socket[method];
      socket[method] = function (...args) {
        const operation = original.apply(this, args);
        const message = operation.message;
        const submit = operation.submit;
        const parts = [];
        operation.message = function (part) {
          parts.push(part);
          return message.call(this, part);
        };
        operation.submit = function () {
          observe(parts);
          return submit.call(this);
        };
        return operation;
      };
    }
    if (!observed) {
      observed = true;
      emit('submissionObserverReady');
    }
    return socket;
  };
  return () => {
    binding.createRouterSocket = originalFactory;
  };
}

module.exports = { observeDestroySubmissions };
