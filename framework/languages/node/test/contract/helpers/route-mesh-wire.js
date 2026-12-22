'use strict';

const assert = require('node:assert/strict');

const foundation = '../../../packages/framework/dist/runtime/foundation/';
const {
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME: packetName,
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE: contentType
} = require(foundation + 'service-wire-constants');
const { decodeRouteMeshRecord, decodeRouteMeshIngress, encodeRouteMeshAdmission, routeMeshDescriptor, serviceRecordCommand } =
  require(foundation + 'route-mesh-service-wire');
const { encodeServiceRecord, parseServiceWireMessage } = require(foundation + 'service-wire-protobuf');
const { encodeStatefulReply } = require(foundation + 'service-stateful-wire-codec');

const multipartDescriptor = { packetName, contentType };

function parse(head) {
  return parseServiceWireMessage('ServiceRecord', head);
}

function nodeSend(payloadDescriptor = multipartDescriptor) {
  return encodeServiceRecord('nodeSend', { payloadDescriptor });
}

function nodeRequest(correlation, payloadDescriptor = multipartDescriptor) {
  return encodeServiceRecord('nodeRequest', { correlation, payloadDescriptor });
}

function channelSend(channelName, payloadDescriptor = multipartDescriptor) {
  return encodeServiceRecord('channelSend', { channelName, payloadDescriptor });
}

function channelRequest(correlation, channelName, payloadDescriptor = multipartDescriptor) {
  return encodeServiceRecord('channelRequest', { correlation, channelName, payloadDescriptor });
}

function encodeReplyHeader(correlation, terminalResult = 0, failureCode = 0, descriptor = multipartDescriptor) {
  return encodeStatefulReply(
    correlation, terminalResult, failureCode, undefined, terminalResult === 0 ? descriptor : undefined
  );
}

module.exports = {
  decodeRouteMeshRecord,
  decodeRouteMeshIngress,
  encodeRouteMeshAdmission,
  decodeRouteMeshAdmission(head, command, rid) {
    const record = parse(head);
    assert.equal(serviceRecordCommand(record), command);
    return routeMeshDescriptor(record, rid);
  },
  decodeHeader(head) { return { command: serviceRecordCommand(parse(head)) }; },
  encodeNodeSendHeader: nodeSend,
  encodeNodeRequestHeader: nodeRequest,
  encodeChannelSendHeader: channelSend,
  encodeChannelRequestHeader: channelRequest,
  decodeNodeRequestHeader(head) { return parse(head).nodeRequest.correlation; },
  decodeChannelRequestHeader(head) { return parse(head).channelRequest; },
  encodeReplyHeader
};
