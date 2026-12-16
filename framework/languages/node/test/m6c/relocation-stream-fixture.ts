import { Writer } from 'protobufjs/minimal';
import {
  createServiceRelocationStreamDecoder,
  crc32c
} from '../../packages/framework/src/runtime/foundation/service-relocation-runtime';
import type { ServiceWireFrozenRecord } from '../../packages/framework/src/runtime/foundation/service-stateful-wire-codec';
import {
  encodeDelimitedServiceWireMessage,
  type ServiceWireValue
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';

export function readRelocationStream(
  bytes: Uint8Array,
  generation: bigint,
  checksum = crc32c(bytes)
) {
  const decoder = createServiceRelocationStreamDecoder(bytes.byteLength, checksum, generation);
  decoder.push(bytes);
  return decoder.finish();
}

export function frameSavedWork(head: Uint8Array, payload: Uint8Array): Buffer {
  return Buffer.concat([Writer.create().bytes(head).finish(), payload]);
}

export function encodeSavedWork(wire: ServiceWireValue, payload: Uint8Array): Buffer {
  return Buffer.concat([
    encodeDelimitedServiceWireMessage('RelocationRecordHeader', {
      payloadLength: payload.byteLength === 0 ? undefined : BigInt(payload.byteLength),
      savedWork: { participantId: 1n, order: 1n, record: wire }
    }),
    payload
  ]);
}

const savedWorkPrefix = Buffer.concat([
  encodeDelimitedServiceWireMessage('RelocationRecordHeader', {
    root: {
      relocation: { high: 0n, low: 1n },
      object: {
        case_1: {
          actorId: 'actor',
          actorObjectGeneration: 1n,
          expectedAuthorityOwnerGeneration: 1n
        }
      },
      applicationVersion: 0n
    }
  }),
  encodeDelimitedServiceWireMessage('RelocationRecordHeader', {
    applicationState: { participantId: 1n }
  })
]);

export function readSavedWork(framed: Uint8Array): ServiceWireFrozenRecord {
  return readRelocationStream(savedWorkStream(framed), 1n).participants[0]!.queuedMessages[0]!
    .payload as ServiceWireFrozenRecord;
}

export function savedWorkStream(framed: Uint8Array): Buffer {
  return Buffer.concat([savedWorkPrefix, framed]);
}
