import { RequestResult } from '../backend/runtime-values';
import { zlink } from '../protocol/generated/service-wire-v1';
import { COMMANDS, CONSTANTS } from '../protocol/generated/service_wire_validator.generated';

export const SERVICE_WIRE_REQUIRED_CAPABILITY = CONSTANTS.requiredCapability;
// Application profiles in 06-wire-protocol.ko.md:207-208 and §6.
export const SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME = 'ZLinkFrameworkMultipart';
export const SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE = 'application/x-zlink-multipart';
export const JSON_CONTENT_TYPE = 'application/json';

// Location runtime §5 (05-location-relocation/01-location-runtime.ko.md:724-727).
export const ZLINK_OWNER_LEASE_RENEW_INTERVAL_MS = 5_000;
export const ZLINK_OWNER_LEASE_TTL_MS = 30_000;
export const ZLINK_OWNER_LEASE_RENEW_TIMEOUT_MS = 3_000;
export const ZLINK_OWNER_LEASE_FENCING_MARGIN_MS = 5_000;

// Location runtime §9.1 (05-location-relocation/01-location-runtime.ko.md:501).
export const SERVICE_RELOCATION_AUTHORITY_PHASE = {
  preparing: 'preparing',
  captured: 'captured',
  prepared: 'prepared',
  committed: 'committed',
  activating: 'activating',
  activated: 'activated',
  cleaning: 'cleaning',
  completed: 'completed',
  aborted: 'aborted'
} as const;

// Framework API §15 (00-foundation/06-framework-api.ko.md:867).
export const ZLINK_ACTOR_CREATE_TERMINAL_RETENTION_MS = 300_000;

// Session·Actor binding §14 (04-session/02-session-actor-binding.ko.md:1022).
export const ZLINK_STREAM_ACTOR_BINDING_REPLACEMENT_CLOSE_DELAY_MS = 100;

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
// 07-service-wire-schema.ko.md:98 reserves enum zero for UNSPECIFIED.
const serviceWireEnumOffset = RequestTerminalResult.REQUEST_TERMINAL_RESULT_OK - RequestResult.Ok;

export function serviceWireEnumOrdinal(value: number, direction: 'fromWire' | 'toWire'): number {
  return direction === 'fromWire' ? value - serviceWireEnumOffset : value + serviceWireEnumOffset;
}

export function toWireTerminalResult(result: number): number {
  return serviceWireEnumOrdinal(result, 'toWire');
}

export function fromWireTerminalResult(result: number): number {
  return serviceWireEnumOrdinal(result, 'fromWire');
}

export function toWireFailureCode(code: number): number | undefined {
  return code === 0 ? undefined : serviceWireEnumOrdinal(code, 'toWire');
}

export function fromWireFailureCode(code: number | undefined): number {
  return code === undefined ? 0 : serviceWireEnumOrdinal(code, 'fromWire');
}

export const ServiceWireFrameworkErrorCode = {
  none: FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED,
  actorRouteNotFound: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND),
  actorCreateFailed: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED),
  actorAlreadyExists: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS),
  actorTypeMismatch: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH),
  spotCreateFailed: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
  spotRouteNotFound: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND),
  spotTypeMismatch: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH),
  actorSessionNotBound: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND),
  handlerNotFound: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND),
  routeHandlerNotFound: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_HANDLER_NOT_FOUND),
  actorDispatchHandlerNotFound: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_DISPATCH_HANDLER_NOT_FOUND),
  payloadDecodeFailed: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED),
  routeNotConnected: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED),
  requestTargetNotFound: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND),
  requestRejected: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_REJECTED),
  requestProtocolError: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR),
  requestFailed: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_FAILED),
  workerQueueFull: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL),
  workerTimedOut: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT),
  workerFailed: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_FAILED),
  actorLocationStale: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE),
  actorCreateRejected: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_REJECTED),
  spotGenerationStale: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE),
  spotMoving: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_MOVING),
  relocationDataLost: fromWireFailureCode(FrameworkErrorCode.FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST),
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
