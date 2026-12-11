import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';
import { zlink } from '../protocol/generated/service-wire-v1';
import {
  openDurable,
  sealDurable
} from '../protocol/generated/service_wire_validator.generated';
import { decodeRoutingId, encodeRoutingIdStorageHex } from '../routing-id';
import type { ServiceMetadataWire } from './service-metadata-codec';
import type { ServiceInstanceActivationTarget } from './service-stateful-wire-codec';
import {
  decodeApplicationPayloadView,
  encodeOwnedApplicationPayload,
  type ServiceApplicationPayload
} from './service-wire-m6a-codec';
import {
  encodeServiceWireMessage,
  parseServiceWireMessage,
  ServiceWireParseError,
  ServiceWireValidationError,
  validateServiceWireMessage
} from './service-wire-protobuf';

const message = 'InstanceActivationRecoveryV2';
const { InstanceOperationKind } = zlink.framework.service.v1;
const sendKind = InstanceOperationKind.INSTANCE_OPERATION_KIND_SEND;
const requestKind = InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST;

export interface ServiceInstanceActivationRecoveryEnvelope {
  readonly target: ServiceInstanceActivationTarget;
  readonly targetMeshName: string;
  readonly sourceNodeRid: string;
  readonly sourceNodeGeneration: bigint;
  readonly sourceSpotId?: string;
  readonly operationKind: 'send' | 'request';
  readonly operation: { readonly high: bigint; readonly low: bigint };
  readonly replyRouteId?: bigint;
  readonly deadlineUnixMs: bigint;
  readonly metadataFrame?: ServiceMetadataWire;
  readonly applicationPayloadFrame: Uint8Array;
}

export function encodeInstanceActivationRecoveryEnvelope(
  value: ServiceInstanceActivationRecoveryEnvelope
): Buffer {
  const { target } = value;
  const { packetName, contentType, payload } = decodeApplicationPayloadView(
    value.applicationPayloadFrame
  );
  const wire = {
    targetSpotId: target.targetSpotId,
    stableType: target.stableType,
    targetMeshName: value.targetMeshName,
    targetNodeRid: Buffer.from(encodeRoutingIdStorageHex(target.targetNodeRid), 'hex'),
    targetNodeGeneration: target.targetNodeGeneration,
    targetDescriptorVersion: target.descriptorVersion,
    sourceNodeRid: Buffer.from(encodeRoutingIdStorageHex(value.sourceNodeRid), 'hex'),
    sourceNodeGeneration: value.sourceNodeGeneration,
    sourceSpotId: value.sourceSpotId,
    operationKind: value.operationKind === 'send' ? sendKind : requestKind,
    operation: value.operation,
    replyRoute: value.replyRouteId === undefined ? undefined : { replyRouteId: value.replyRouteId },
    deadlineUnixMs: value.deadlineUnixMs,
    metadata: value.metadataFrame,
    payloadDescriptor: { packetName, contentType },
    payload
  };
  validateServiceWireMessage(message, wire, {});
  const bytes = sealDurable(message, encodeServiceWireMessage(message, wire));
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

export function decodeInstanceActivationRecoveryEnvelope(
  encoded: Uint8Array
): ServiceInstanceActivationRecoveryEnvelope {
  try {
    return decodeStoredInstanceActivation(encoded);
  } catch (error) {
    if (
      !(error instanceof TypeError ||
        error instanceof RangeError ||
        error instanceof ServiceWireParseError ||
        error instanceof ServiceWireValidationError)
    ) {
      throw error;
    }
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DataLost,
      `Stored Instance activation is invalid. ${error.message}`,
      error
    );
  }
}

function decodeStoredInstanceActivation(
  encoded: Uint8Array
): ServiceInstanceActivationRecoveryEnvelope {
  const envelope = openDurable(message, encoded);
  if ('rule' in envelope) {
    throw new TypeError(`Invalid Instance activation recovery envelope (${envelope.rule} ${envelope.field}).`);
  }
  const value = parseServiceWireMessage(message, envelope.body);
  validateServiceWireMessage(message, value, {});
  const descriptor = value.payloadDescriptor as Omit<ServiceApplicationPayload, 'payload'> | undefined;
  if (descriptor === undefined) {
    throw new TypeError('Instance activation recovery is missing the application payload.');
  }
  const payload = value.payload as Uint8Array;
  const operation = value.operation as ServiceInstanceActivationRecoveryEnvelope['operation'];
  const replyRoute = value.replyRoute as { replyRouteId: bigint } | undefined;
  const metadataFrame = value.metadata as ServiceMetadataWire | undefined;
  return {
    target: {
      targetSpotId: value.targetSpotId as string,
      stableType: value.stableType as string,
      targetNodeRid: decodeNodeRid(value.targetNodeRid as Uint8Array),
      targetNodeGeneration: value.targetNodeGeneration as bigint,
      descriptorVersion: value.targetDescriptorVersion as string
    },
    targetMeshName: value.targetMeshName as string,
    sourceNodeRid: decodeNodeRid(value.sourceNodeRid as Uint8Array),
    sourceNodeGeneration: value.sourceNodeGeneration as bigint,
    ...(value.sourceSpotId === undefined ? {} : { sourceSpotId: value.sourceSpotId as string }),
    operationKind: value.operationKind === sendKind ? 'send' : 'request',
    operation,
    ...(replyRoute ?? {}),
    deadlineUnixMs: value.deadlineUnixMs as bigint,
    ...(metadataFrame === undefined ? {} : { metadataFrame }),
    applicationPayloadFrame: encodeOwnedApplicationPayload({
      ...descriptor,
      payload: Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength)
    })
  };
}

function decodeNodeRid(value: Uint8Array): string {
  const bytes = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  return decodeRoutingId(bytes.toString('utf8'), bytes.toString('hex'));
}
