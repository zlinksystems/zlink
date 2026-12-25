'use strict';

const wire = require('../../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  encodeMultipartPayload
} = require('../../../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const {
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE
} = require('../../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  ZLinkBufferMessage
} = require('../../../packages/framework/dist/runtime/backend/runtime-message');

/** Packs channel envelope parts as the application payload a Framework peer sends. */
function multipartApplication(parts) {
  return {
    packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
    contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
    payload: encodeMultipartPayload(parts.map((part) => ZLinkBufferMessage.from(part).data()))
  };
}

/**
 * Builds one record that a relocating User Spot hands to its target. 'publish' names the channel
 * and topic of a publish, 'request' the operation and reply route of a request; a record without
 * either is a send.
 */
function frozenUserSpotRecord({ source, route, application, metadata, publish, request }) {
  // The Instance Spot record already has the generated form of the source and the target fence.
  const { source: identity, body } = wire.freezeReadyInstanceSpot(
    source,
    {
      kind: 'instanceSpot',
      activation: 'ready',
      route: { ownerId: 'owner', storeVersion: 'version', ...route },
      instanceIntent: true,
      sourceNodeRid: source.nodeRid,
      sourceNodeGeneration: source.nodeGeneration,
      sourceSpotId: 'source-spot',
      operationKind: 'send',
      operation: { high: 0n, low: 0n }
    },
    application
  ).wire;
  const { targetNodeRid } = body.case_14.route.case_1;
  const { payloadDescriptor } = body.case_14;
  const targetSpot = {
    spotId: route.targetSpotId,
    spotObjectGeneration: route.objectGeneration,
    targetNodeRid,
    targetNodeGeneration: route.targetNodeGeneration,
    expectedAuthorityOwnerGeneration: route.authorityOwnerGeneration,
    expectedOwnerLeaseGeneration: route.leaseGeneration
  };
  const record = { source: identity, metadata };
  if (publish !== undefined) record.body = { case_7: { ...publish, payloadDescriptor } };
  else if (request === undefined) {
    record.operationId = { high: 0n, low: 1n };
    record.body = { case_5: { targetSpot, payloadDescriptor } };
  } else {
    record.operationId = request.operation;
    record.operationKind = 4;
    record.replyRoute = { case_3: { replyRouteId: request.replyRouteId } };
    record.body = { case_6: { targetSpot, payloadDescriptor } };
  }
  return wire.projectRelocationSavedWork(record, application.payload);
}

module.exports = { frozenUserSpotRecord, multipartApplication };
