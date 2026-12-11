'use strict';

const {
  decodeRouteMeshIngress
} = require('../../../packages/framework/dist/runtime/foundation/route-mesh-service-wire');
const {
  ReceiveKind
} = require('../../../packages/framework/dist/runtime/foundation/service-runtime-contracts');

module.exports = function relocationControlIngress(record) {
  const parts = record.parts.map((part) => part.data());
  const ingress = decodeRouteMeshIngress(parts, record.kind === ReceiveKind.NodeRequest);
  return {
    ...record,
    serviceIngress: { ...ingress, parts, sourceRoutingId: record.sourceNodeRid }
  };
};
