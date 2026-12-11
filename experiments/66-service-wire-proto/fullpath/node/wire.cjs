const path = require('node:path');
const dependencies = '../../node/node_modules/';
const protobuf = require(dependencies + 'protobufjs/minimal');
protobuf.util.Long = require(dependencies + 'long');
protobuf.configure();

const build = path.resolve(__dirname, '../.build/node');
const proto = require(path.join(build, 'service-wire.js')).zlink.framework.service.v1;
const legacy = require(path.join(build, 'service_wire_codec.generated.js'));
const pilot = require(path.join(build, 'service_wire_pilot_codec.generated.js'));
// The runtime's own receive-side functions, compiled unchanged by build.sh from framework/languages/node
// (service-stateful-wire-codec.ts, service-wire-m6a-codec.ts, host/service-relocation-control.ts).
const runtimeRoot = path.join(build, 'runtime/framework/src/runtime');
const runtime = {
  stateful: require(path.join(runtimeRoot, 'foundation/service-stateful-wire-codec.js')),
  m6a: require(path.join(runtimeRoot, 'foundation/service-wire-m6a-codec.js')),
  relocation: require(path.join(runtimeRoot, 'host/service-relocation-control.js')),
};
const context = {
  originalOperationKind: 'actorRequest',
  effectiveCompleteMessageBytes: 65536,
  effectiveCompleteMessageBytesMinusActualEnvelopeOverhead: 65000,
};
module.exports = { proto, legacy, runtime, pilot, context };
