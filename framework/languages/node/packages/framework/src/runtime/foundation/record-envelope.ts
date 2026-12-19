// SPDX-License-Identifier: Elastic-2.0

import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';

export const enum RecordKind {
  Service = 1,
  Channel = 2
}

const PREFIX_BYTES = 5;

export interface RecordPayloadWriter {
  readonly byteLength: number;
  writeTo(destination: Buffer, offset: number): void;
}

export function materializeRecordPayload(payload: Uint8Array | RecordPayloadWriter): Uint8Array {
  if (payload instanceof Uint8Array) return payload;
  const bytes = Buffer.allocUnsafe(payload.byteLength);
  payload.writeTo(bytes, 0);
  return bytes;
}

export type RecordPayload = Uint8Array | string | RecordPayloadWriter;

export interface RecordMessage {
  data(): Buffer;
  close(): void;
}

export type RecordMessageAllocator<T extends RecordMessage = RecordMessage> = (
  byteLength: number
) => T;

export function recordByteLength(head: Uint8Array, payload?: RecordPayload): number {
  const payloadLength =
    typeof payload === 'string' ? Buffer.byteLength(payload) : (payload?.byteLength ?? 0);
  return PREFIX_BYTES + head.byteLength + payloadLength;
}

export function writeRecord(
  bytes: Buffer,
  kind: RecordKind,
  head: Uint8Array,
  payload?: RecordPayload,
  offset = 0
): Buffer {
  const bodyOffset = offset + PREFIX_BYTES + head.byteLength;
  bytes[offset] = kind;
  bytes.writeUInt32BE(head.byteLength, offset + 1);
  bytes.set(head, offset + PREFIX_BYTES);
  if (typeof payload === 'string') bytes.write(payload, bodyOffset, 'utf8');
  else if (payload instanceof Uint8Array) bytes.set(payload, bodyOffset);
  else payload?.writeTo(bytes, bodyOffset);
  return bytes;
}

export function encodeRecord(kind: RecordKind, head: Uint8Array, payload?: RecordPayload): Buffer {
  return writeRecord(Buffer.allocUnsafe(recordByteLength(head, payload)), kind, head, payload);
}

export function encodeRecordMessage<T extends RecordMessage>(
  allocate: RecordMessageAllocator<T>,
  kind: RecordKind,
  head: Uint8Array,
  payload?: RecordPayload
): T {
  const message = allocate(recordByteLength(head, payload));
  try {
    writeRecord(message.data(), kind, head, payload);
    return message;
  } catch (error) {
    message.close();
    throw error;
  }
}

export function decodeRecordKind<T extends Uint8Array | { data(): Uint8Array }>(
  parts: readonly T[],
  rawPayload?: Buffer
): RecordKind | undefined {
  if (rawPayload !== undefined) {
    return rawPayload.byteLength >= PREFIX_BYTES ? rawPayload[0] : undefined;
  }
  if (parts.length !== 1) return undefined;
  const part = parts[0]!;
  const view = part instanceof Uint8Array ? part : part.data();
  return view.byteLength >= PREFIX_BYTES ? view[0] : undefined;
}

export function decodeRecordBuffer(
  bytes: Buffer,
  expectedKind?: RecordKind
): { kind: RecordKind; head: Buffer; payload: Buffer } {
  if (bytes.byteLength < PREFIX_BYTES) protocolError('prefix is truncated');
  const kind = bytes[0];
  if (kind !== RecordKind.Service && kind !== RecordKind.Channel)
    protocolError('has an unknown kind');
  if (expectedKind !== undefined && kind !== expectedKind) protocolError('has an unexpected kind');
  const headEnd = PREFIX_BYTES + bytes.readUInt32BE(1);
  if (headEnd > bytes.byteLength) protocolError('head length exceeds its size');
  return {
    kind,
    head: bytes.subarray(PREFIX_BYTES, headEnd),
    payload: bytes.subarray(headEnd)
  };
}

export function decodeRecord<T extends Uint8Array | { data(): Uint8Array }>(
  parts: readonly T[],
  expectedKind?: RecordKind
): { kind: RecordKind; head: Buffer; payload: Buffer } {
  if (parts.length !== 1) protocolError('must contain exactly one part');
  const part = parts[0]!;
  const view = part instanceof Uint8Array ? part : part.data();
  const bytes = Buffer.isBuffer(view)
    ? view
    : Buffer.from(view.buffer, view.byteOffset, view.byteLength);
  return decodeRecordBuffer(bytes, expectedKind);
}

function protocolError(reason: string): never {
  throw new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.ProtocolError,
    `Framework record ${reason}.`
  );
}
