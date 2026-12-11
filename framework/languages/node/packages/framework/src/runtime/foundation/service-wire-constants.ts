import { RequestResult } from '../backend/runtime-values';
import { zlink } from '../protocol/generated/service-wire-v1';
import { COMMANDS, CONSTANTS } from '../protocol/generated/service_wire_validator.generated';

export const SERVICE_WIRE_REQUIRED_CAPABILITY = CONSTANTS.requiredCapability;
// Multipart is a Framework application serializer profile.
export const SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME = 'ZLinkFrameworkMultipart';
export const SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE = 'application/x-zlink-multipart';

type GeneratedCommand = (typeof COMMANDS)[keyof typeof COMMANDS];

export function serviceWireCase<T extends { readonly message: string }>(
  command: T
): Uncapitalize<T['message']> {
  const { message } = command;
  return (message.charAt(0).toLowerCase() + message.slice(1)) as Uncapitalize<T['message']>;
}

export const ServiceWireCommand = Object.fromEntries(
  Object.values(COMMANDS).map((command) => [serviceWireCase(command), command.id])
) as { readonly [C in GeneratedCommand as Uncapitalize<C['message']>]: C['id'] };

const { FrameworkErrorCode, RequestTerminalResult } = zlink.framework.service.v1;
// Request and failure results are exposed by the runtime with their native values.
const terminalWireOffset = RequestTerminalResult.REQUEST_TERMINAL_RESULT_OK - RequestResult.Ok;
const failureWireOffset = FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND - 1;

export function toWireTerminalResult(result: number): number {
  return result + terminalWireOffset;
}

export function fromWireTerminalResult(result: number): number {
  return result - terminalWireOffset;
}

export function toWireFailureCode(code: number): number | undefined {
  return code === 0 ? undefined : code + failureWireOffset;
}

export function fromWireFailureCode(code: number | undefined): number {
  return code === undefined ? 0 : code - failureWireOffset;
}

export const ServiceWireFrameworkErrorCode = {
  none: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED,
  actorRouteNotFound: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND - failureWireOffset,
  actorCreateFailed: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED - failureWireOffset,
  actorAlreadyExists: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS - failureWireOffset,
  actorTypeMismatch: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH - failureWireOffset,
  spotCreateFailed: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED - failureWireOffset,
  spotRouteNotFound: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND - failureWireOffset,
  spotTypeMismatch: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH - failureWireOffset,
  actorSessionNotBound: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND - failureWireOffset,
  handlerNotFound: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND - failureWireOffset,
  routeHandlerNotFound: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_HANDLER_NOT_FOUND - failureWireOffset,
  actorDispatchHandlerNotFound: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_DISPATCH_HANDLER_NOT_FOUND - failureWireOffset,
  payloadDecodeFailed: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED - failureWireOffset,
  routeNotConnected: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED - failureWireOffset,
  requestTargetNotFound: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND - failureWireOffset,
  requestRejected: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_REJECTED - failureWireOffset,
  requestProtocolError: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR - failureWireOffset,
  requestFailed: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_FAILED - failureWireOffset,
  workerQueueFull: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL - failureWireOffset,
  workerTimedOut: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT - failureWireOffset,
  workerFailed: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_FAILED - failureWireOffset,
  actorLocationStale: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE - failureWireOffset,
  actorCreateRejected: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_REJECTED - failureWireOffset,
  spotGenerationStale: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE - failureWireOffset,
  spotMoving: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_MOVING - failureWireOffset,
  relocationDataLost: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST - failureWireOffset,
} as const;

export const ServiceWireBoundaryTerminalResults = [
  RequestResult.TimedOut,
  RequestResult.Terminated,
  RequestResult.Busy,
  RequestResult.NotConnected,
  RequestResult.InvalidArgument,
  RequestResult.InvalidState,
  RequestResult.NotSupported,
  RequestResult.Backpressured
] as const;

export const ServiceWireExactTerminalByFailureCode = {
  [ServiceWireFrameworkErrorCode.actorRouteNotFound]: RequestResult.NotFound,
  [ServiceWireFrameworkErrorCode.actorCreateFailed]: RequestResult.InternalError,
  [ServiceWireFrameworkErrorCode.actorAlreadyExists]: RequestResult.Conflict,
  [ServiceWireFrameworkErrorCode.actorTypeMismatch]: RequestResult.Conflict,
  [ServiceWireFrameworkErrorCode.spotCreateFailed]: RequestResult.InternalError,
  [ServiceWireFrameworkErrorCode.spotRouteNotFound]: RequestResult.NotFound,
  [ServiceWireFrameworkErrorCode.spotTypeMismatch]: RequestResult.Conflict,
  [ServiceWireFrameworkErrorCode.actorSessionNotBound]: RequestResult.NotFound,
  [ServiceWireFrameworkErrorCode.handlerNotFound]: RequestResult.NotFound,
  [ServiceWireFrameworkErrorCode.routeHandlerNotFound]: RequestResult.NotFound,
  [ServiceWireFrameworkErrorCode.actorDispatchHandlerNotFound]: RequestResult.NotFound,
  [ServiceWireFrameworkErrorCode.payloadDecodeFailed]: RequestResult.ProtocolError,
  [ServiceWireFrameworkErrorCode.routeNotConnected]: RequestResult.InternalError,
  [ServiceWireFrameworkErrorCode.requestTargetNotFound]: RequestResult.NotFound,
  [ServiceWireFrameworkErrorCode.requestRejected]: RequestResult.Rejected,
  [ServiceWireFrameworkErrorCode.requestProtocolError]: RequestResult.ProtocolError,
  [ServiceWireFrameworkErrorCode.requestFailed]: RequestResult.InternalError,
  [ServiceWireFrameworkErrorCode.workerQueueFull]: RequestResult.Rejected,
  [ServiceWireFrameworkErrorCode.workerTimedOut]: RequestResult.InternalError,
  [ServiceWireFrameworkErrorCode.workerFailed]: RequestResult.InternalError,
  [ServiceWireFrameworkErrorCode.actorLocationStale]: RequestResult.Conflict,
  [ServiceWireFrameworkErrorCode.actorCreateRejected]: RequestResult.Rejected,
  [ServiceWireFrameworkErrorCode.spotGenerationStale]: RequestResult.Conflict,
  [ServiceWireFrameworkErrorCode.spotMoving]: RequestResult.Conflict,
  [ServiceWireFrameworkErrorCode.relocationDataLost]: RequestResult.InternalError,
} as const;
