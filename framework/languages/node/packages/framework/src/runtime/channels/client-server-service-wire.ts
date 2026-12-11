import { serviceWireCase } from '../foundation/service-wire-constants';
import { normalizeEndpoint } from '../../contracts/Configuration/EndpointNotation';
import type { Message } from '../../contracts/Common/Message';
import {
  type ZLinkClientServerServerDescriptor,
  ZLinkFrameworkRuntimeState
} from '../../contracts/Locations';
import type { ZLinkBackendDealerSocket } from '../backend/contracts';
import { ZLinkBufferMessage } from '../backend/runtime-message';
import { ZLinkConfigurationException } from '../configuration';
import {
  decodeServiceWireRecord,
  encodeServiceWireMessage,
  validateServiceWireMessage,
  type ServiceWireValue
} from '../foundation/service-wire-protobuf';
import { zlink } from '../protocol/generated/service-wire-v1';
import { COMMANDS, CONSTANTS, RUNTIME_RULES } from '../protocol/generated/service_wire_validator.generated';
import { decodeRoutingId, encodeRoutingIdStorageHex } from '../routing-id';
import { closeMessages } from './channel-envelope';

const { ClientServerDirection, RejectReason, RuntimeState } = zlink.framework.service.v1;
const [, completeMessageMinimum, completeMessageMaximum] =
  RUNTIME_RULES['complete-message-bound-integrity'];
const descriptorUpdateCommand = serviceWireCase(COMMANDS.update);

export const DEFAULT_CLIENT_SERVER_MESSAGE_LIMIT = 0x7fff_ffff;

export function normalizeClientServerMessageLimit(value: number): number {
  return Number.isSafeInteger(value) && value > completeMessageMinimum
    ? Math.min(value, completeMessageMaximum)
    : DEFAULT_CLIENT_SERVER_MESSAGE_LIMIT;
}

export const ClientServerRejectReason = {
  ProtocolVersionUnsupported: RejectReason.REJECT_REASON_PROTOCOL_VERSION_UNSUPPORTED,
  TopologyMismatch: RejectReason.REJECT_REASON_TOPOLOGY_MISMATCH,
  IdentityMismatch: RejectReason.REJECT_REASON_IDENTITY_MISMATCH,
  SecurityIdentityMismatch: RejectReason.REJECT_REASON_SECURITY_IDENTITY_MISMATCH,
  InvalidDescriptor: RejectReason.REJECT_REASON_INVALID_DESCRIPTOR
} as const;

export interface ZLinkClientServerHello {
  readonly channelName: string;
  readonly securityIdentity: string;
  readonly normalizedEffectiveMaxMessageBytes: number;
}

export interface ZLinkClientServerAdmission extends ZLinkClientServerHello {
  readonly serverRid: string;
  readonly lifecycleGeneration: bigint;
  readonly descriptorRevision: bigint;
  readonly weight: number;
  readonly state: ZLinkFrameworkRuntimeState;
  readonly advertisedEndpoint: string;
}

type ZLinkClientServerControlRecord =
  | { readonly kind: 'hello'; readonly hello: ZLinkClientServerHello }
  | { readonly kind: 'admit'; readonly admission: ZLinkClientServerAdmission }
  | { readonly kind: 'update'; readonly admission: ZLinkClientServerAdmission }
  | { readonly kind: 'reject'; readonly reason: number }
  | { readonly kind: 'livenessProbe'; readonly probeId: bigint }
  | { readonly kind: 'livenessAck'; readonly probeId: bigint };

type ProtobufServerAdmission = Omit<ZLinkClientServerAdmission, 'serverRid' | 'state'> & {
  readonly serverRid: Uint8Array;
  readonly runtimeState: zlink.framework.service.v1.RuntimeState;
};

const runtimeStateByWire = new Map([
  [RuntimeState.RUNTIME_STATE_PREPARING, ZLinkFrameworkRuntimeState.Preparing],
  [RuntimeState.RUNTIME_STATE_SERVING, ZLinkFrameworkRuntimeState.Serving],
  [RuntimeState.RUNTIME_STATE_DRAINING, ZLinkFrameworkRuntimeState.Draining],
  [RuntimeState.RUNTIME_STATE_STOPPED, ZLinkFrameworkRuntimeState.Stopped],
  [RuntimeState.RUNTIME_STATE_ERROR, ZLinkFrameworkRuntimeState.Error]
]);
const wireByRuntimeState = new Map<
  ZLinkFrameworkRuntimeState,
  zlink.framework.service.v1.RuntimeState
>(Array.from(runtimeStateByWire, ([wire, state]) => [state, wire]));
wireByRuntimeState.set(ZLinkFrameworkRuntimeState.Relocating, RuntimeState.RUNTIME_STATE_DRAINING);
wireByRuntimeState.set(ZLinkFrameworkRuntimeState.Relocated, RuntimeState.RUNTIME_STATE_DRAINING);

export class ZLinkClientServerServiceWireError extends Error {
  constructor(
    message: string,
    readonly helloRejectReason?: number
  ) {
    super(message);
    this.name = 'ZLinkClientServerServiceWireError';
  }
}

export function encodeClientServerHello(value: ZLinkClientServerHello): Buffer {
  return encodeControl({
    hello: {
      wireMajor: CONSTANTS.wireMajor,
      admission: {
        case_2: {
          clientServer: {
            case_1: {
              ...value,
              direction: ClientServerDirection.CLIENT_SERVER_DIRECTION_CLIENT_TO_SERVER
            }
          }
        }
      }
    }
  });
}

export function encodeClientServerAdmit(
  descriptor: ZLinkClientServerServerDescriptor,
  normalizedEffectiveMaxMessageBytes: number
): Buffer {
  return encodeServerAdmission('admit', descriptor, normalizedEffectiveMaxMessageBytes);
}

export function encodeClientServerUpdate(
  descriptor: ZLinkClientServerServerDescriptor,
  normalizedEffectiveMaxMessageBytes: number
): Buffer {
  return encodeServerAdmission(
    descriptorUpdateCommand,
    descriptor,
    normalizedEffectiveMaxMessageBytes
  );
}

export function encodeClientServerReject(reason: number): Buffer {
  return encodeControl({ reject: { reason } });
}

export function encodeClientServerLivenessProbe(probeId: bigint): Buffer {
  return encodeControl({ livenessProbe: { probeId } });
}

export function encodeClientServerLivenessAck(probeId: bigint): Buffer {
  return encodeControl({ livenessAck: { probeId } });
}

export function decodeClientServerControl(
  parts: readonly Uint8Array[]
): ZLinkClientServerControlRecord {
  const { value } = decodeServiceWireRecord(parts);
  switch (value.command) {
    case 'hello': {
      const hello = clientServerAdmission(value.hello, 'hello').case_1 as
        ZLinkClientServerHello | undefined;
      if (hello === undefined)
        throw new ZLinkClientServerServiceWireError(
          'HELLO requires a client descriptor.',
          ClientServerRejectReason.InvalidDescriptor
        );
      return {
        kind: 'hello',
        hello: {
          channelName: hello.channelName,
          securityIdentity: hello.securityIdentity,
          normalizedEffectiveMaxMessageBytes: hello.normalizedEffectiveMaxMessageBytes
        }
      };
    }
    case 'admit':
    case descriptorUpdateCommand: {
      const descriptor = clientServerAdmission(value[value.command], value.command).case_2 as
        ProtobufServerAdmission | undefined;
      if (descriptor === undefined)
        throw new ZLinkClientServerServiceWireError('Server descriptor required.');
      const rid = Buffer.from(
        descriptor.serverRid.buffer,
        descriptor.serverRid.byteOffset,
        descriptor.serverRid.byteLength
      );
      return {
        kind: value.command,
        admission: {
          channelName: descriptor.channelName,
          serverRid: decodeRoutingId(rid.toString('utf8'), rid.toString('hex')),
          lifecycleGeneration: descriptor.lifecycleGeneration,
          descriptorRevision: descriptor.descriptorRevision,
          weight: descriptor.weight,
          state: runtimeStateByWire.get(descriptor.runtimeState)!,
          securityIdentity: descriptor.securityIdentity,
          normalizedEffectiveMaxMessageBytes: descriptor.normalizedEffectiveMaxMessageBytes,
          advertisedEndpoint: normalizeEndpoint(descriptor.advertisedEndpoint)
        }
      };
    }
    case 'reject':
      return { kind: 'reject', reason: (value.reject as { reason: number }).reason };
    case 'livenessProbe':
    case 'livenessAck':
      return {
        kind: value.command,
        probeId: (value[value.command] as { probeId: bigint }).probeId
      };
    default:
      throw new ZLinkClientServerServiceWireError('Invalid ClientServer control command.');
  }
}

export function clientServerFrameViews(parts: readonly Message[]): readonly Uint8Array[] {
  return parts.map((part) => part.data());
}

export async function requestClientServerAdmission(
  dealer: ZLinkBackendDealerSocket,
  channelName: string,
  securityIdentity: string,
  timeoutMs: number
): Promise<ZLinkClientServerAdmission> {
  const message = ZLinkBufferMessage.from(
    encodeClientServerHello({
      channelName,
      securityIdentity,
      normalizedEffectiveMaxMessageBytes: normalizeClientServerMessageLimit(dealer.maxMessageSize)
    })
  );
  try {
    const parts = await dealer.request(message, timeoutMs);
    try {
      const record = decodeClientServerControl(clientServerFrameViews(parts));
      if (record.kind === 'reject') {
        throw new ZLinkConfigurationException(
          `ClientServer '${channelName}' admission was rejected (${record.reason}).`
        );
      }
      if (record.kind !== 'admit') {
        throw new ZLinkConfigurationException(
          `ClientServer '${channelName}' admission reply has an invalid command.`
        );
      }
      return record.admission;
    } finally {
      closeMessages(parts);
    }
  } finally {
    message.close();
  }
}

function clientServerAdmission(
  record: unknown,
  command: 'hello' | 'admit' | 'update'
): ServiceWireValue {
  const { admission } = record as { admission: { case_2?: { clientServer: ServiceWireValue } } };
  if (admission.case_2 === undefined) {
    throw new ZLinkClientServerServiceWireError(
      'Invalid ClientServer admission topology.',
      command === 'hello' ? ClientServerRejectReason.TopologyMismatch : undefined
    );
  }
  return admission.case_2.clientServer;
}

function encodeServerAdmission(
  command: 'admit' | 'update',
  descriptor: ZLinkClientServerServerDescriptor,
  normalizedEffectiveMaxMessageBytes: number
): Buffer {
  const value: ProtobufServerAdmission = {
    channelName: descriptor.channelName,
    serverRid: Buffer.from(encodeRoutingIdStorageHex(descriptor.serverRid), 'hex'),
    lifecycleGeneration: descriptor.lifecycleGeneration,
    descriptorRevision: descriptor.descriptorRevision,
    weight: descriptor.weight,
    runtimeState: wireByRuntimeState.get(descriptor.state)!,
    securityIdentity: descriptor.securityIdentity,
    normalizedEffectiveMaxMessageBytes,
    advertisedEndpoint: descriptor.endpoint
  };
  return encodeControl({
    [command]: {
      admission: {
        case_2: {
          clientServer: {
            case_2: {
              ...value,
              direction: ClientServerDirection.CLIENT_SERVER_DIRECTION_CLIENT_TO_SERVER
            }
          }
        }
      }
    }
  });
}

function encodeControl(value: ServiceWireValue): Buffer {
  validateServiceWireMessage('ServiceRecord', value, { frameCount: 1 });
  const bytes = encodeServiceWireMessage('ServiceRecord', value);
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}
