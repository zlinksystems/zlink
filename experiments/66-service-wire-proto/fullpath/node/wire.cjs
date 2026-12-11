const path = require('node:path');
const dependencies = '../../node/node_modules/';
const protobuf = require(dependencies + 'protobufjs/minimal');
protobuf.util.Long = require(dependencies + 'long');
protobuf.configure();

const build = path.resolve(__dirname, '../.build/node');
const proto = require(path.join(build, 'service-wire.js')).zlink.framework.service.v1;
const legacy = require(path.join(build, 'service_wire_codec.generated.js'));
const context = {
  originalOperationKind: 'actorRequest',
  effectiveCompleteMessageBytes: 65536,
  effectiveCompleteMessageBytesMinusActualEnvelopeOverhead: 65000,
};
module.exports = { proto, legacy, context };
