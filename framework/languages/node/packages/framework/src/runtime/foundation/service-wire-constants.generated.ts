import { COMMANDS, RUNTIME_RULES } from '../protocol/generated/service_wire_validator.generated';
export const SERVICE_WIRE_METADATA_BYTES = 1024 as const;
export const [, SERVICE_WIRE_REQUIRED_CAPABILITY] = RUNTIME_RULES['transport-admission-integrity'];
export const SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME = "ZLinkFrameworkMultipart" as const;
export const SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE = "application/x-zlink-multipart" as const;
export const ServiceWireCommand = {
  hello: COMMANDS.hello.id,
  admit: COMMANDS.admit.id,
  reject: COMMANDS.reject.id,
  update: COMMANDS.update.id,
  livenessProbe: COMMANDS.liveness_probe.id,
  livenessAck: COMMANDS.liveness_ack.id,
  nodeSend: COMMANDS.node_send.id,
  nodeRequest: COMMANDS.node_request.id,
  channelSend: COMMANDS.channel_send.id,
  channelRequest: COMMANDS.channel_request.id,
  reply: COMMANDS.reply.id,
  spotSend: COMMANDS.spot_send.id,
  spotRequest: COMMANDS.spot_request.id,
  logicalMulticast: COMMANDS.logical_multicast.id,
  actorSend: COMMANDS.actor_send.id,
  actorRequest: COMMANDS.actor_request.id,
  actorLookup: COMMANDS.actor_lookup.id,
  actorDestroy: COMMANDS.actor_destroy.id,
  actorJoin: COMMANDS.actor_join.id,
  actorLeft: COMMANDS.actor_left.id,
  relocationReady: COMMANDS.relocation_ready.id,
  relocationData: COMMANDS.relocation_data.id,
  replyRelay: COMMANDS.reply_relay.id,
  relocationCutover: COMMANDS.relocation_cutover.id,
  boundSessionSend: COMMANDS.bound_session_send.id,
  actorJoined: COMMANDS.actor_joined.id,
  boundSessionBind: COMMANDS.bound_session_bind.id,
  instanceSpot: COMMANDS.instance_spot.id,
  relocationPrepare: COMMANDS.relocation_prepare.id,
  sessionRelocationSeal: COMMANDS.session_relocation_seal.id,
  sessionRelocationSealed: COMMANDS.session_relocation_sealed.id,
  sessionRelocationRoute: COMMANDS.session_relocation_route.id,
  replyRelayAck: COMMANDS.reply_relay_ack.id,
  userSpotCreate: COMMANDS.user_spot_create.id,
  userSpotClose: COMMANDS.user_spot_close.id,
  actorCreate: COMMANDS.actor_create.id,
  messageFollow: COMMANDS.message_follow.id,
  boundSessionReplaced: COMMANDS.bound_session_replaced.id,
  relocationState: COMMANDS.relocation_state.id,
  relocationFailed: COMMANDS.relocation_failed.id,
  boundSessionClose: COMMANDS.bound_session_close.id,
  instanceSpotFollow: COMMANDS.instance_spot_follow.id,
} as const;
export const ServiceWireFlag = {
  metadata: 1,
  boundSession: 2,
  sourceSpotId: 4,
  extension: 8,
} as const;
export const ServiceWireFrameworkErrorCode = {
  none: 0,
  actorRouteNotFound: 1,
  actorCreateFailed: 2,
  actorAlreadyExists: 3,
  actorTypeMismatch: 4,
  spotCreateFailed: 5,
  spotRouteNotFound: 6,
  spotTypeMismatch: 7,
  actorSessionNotBound: 8,
  handlerNotFound: 9,
  routeHandlerNotFound: 10,
  actorDispatchHandlerNotFound: 11,
  payloadDecodeFailed: 12,
  routeNotConnected: 13,
  requestTargetNotFound: 14,
  requestRejected: 15,
  requestProtocolError: 16,
  requestFailed: 17,
  workerQueueFull: 18,
  workerTimedOut: 19,
  workerFailed: 20,
  actorLocationStale: 21,
  actorCreateRejected: 22,
  spotGenerationStale: 33,
  spotMoving: 34,
  relocationDataLost: 35,
} as const;
export const ServiceWireBoundaryTerminalResults = [101, 103, 108, 109, 110, 111, 112, 113] as const;
export const ServiceWireExactTerminalByFailureCode = {
  1: 102, // actorRouteNotFound
  2: 105, // actorCreateFailed
  3: 107, // actorAlreadyExists
  4: 107, // actorTypeMismatch
  5: 105, // spotCreateFailed
  6: 102, // spotRouteNotFound
  7: 107, // spotTypeMismatch
  8: 102, // actorSessionNotBound
  9: 102, // handlerNotFound
  10: 102, // routeHandlerNotFound
  11: 102, // actorDispatchHandlerNotFound
  12: 104, // payloadDecodeFailed
  13: 105, // routeNotConnected
  14: 102, // requestTargetNotFound
  15: 106, // requestRejected
  16: 104, // requestProtocolError
  17: 105, // requestFailed
  18: 106, // workerQueueFull
  19: 105, // workerTimedOut
  20: 105, // workerFailed
  21: 107, // actorLocationStale
  22: 106, // actorCreateRejected
  33: 107, // spotGenerationStale
  34: 107, // spotMoving
  35: 105, // relocationDataLost
} as const;
// Schema terminal-failure-integrity: success is ok+none, boundary terminals
// carry none, typed failures must match their exact terminal, and an unknown
// failure code is a protocol error before dispatch.
export const isValidServiceWireTerminalFailure = (
  terminal: number,
  failureCode: number
): boolean => {
  if (terminal === 0) {
    return failureCode === 0;
  }
  if ((ServiceWireBoundaryTerminalResults as readonly number[]).includes(terminal)) {
    return failureCode === 0;
  }
  if (failureCode === 0) {
    return false;
  }
  if (!Object.hasOwn(ServiceWireExactTerminalByFailureCode, failureCode)) {
    return false;
  }
  return ServiceWireExactTerminalByFailureCode[failureCode as keyof typeof ServiceWireExactTerminalByFailureCode] === terminal;
};
