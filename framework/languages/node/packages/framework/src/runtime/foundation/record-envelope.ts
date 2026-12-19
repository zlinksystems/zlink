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

export function encodeRecord(
  kind: RecordKind,
  head: Uint8Array,
  payload?: Uint8Array | string | RecordPayloadWriter
): Buffer {
  const payloadLength =
    typeof payload === 'string' ? Buffer.byteLength(payload) : (payload?.byteLength ?? 0);
  const bodyOffset = PREFIX_BYTES + head.byteLength;
  const bytes = Buffer.allocUnsafe(bodyOffset + payloadLength);
  bytes[0] = kind;
  bytes.writeUInt32BE(head.byteLength, 1);
  bytes.set(head, PREFIX_BYTES);
  if (typeof payload === 'string') bytes.write(payload, bodyOffset, 'utf8');
  else if (payload instanceof Uint8Array) bytes.set(payload, bodyOffset);
  else payload?.writeTo(bytes, bodyOffset);
  return bytes;
}

export function decodeRecord<T extends Uint8Array | { data(): Uint8Array }>(
  parts: readonly T[],
  expectedKind?: RecordKind
): { kind: RecordKind; head: Buffer; payload: Buffer } {
  if (parts.length !== 1) protocolError('must contain exactly one part');
  const part = parts[0]!;
  const view = part instanceof Uint8Array ? part : part.data();
  if (view.byteLength < PREFIX_BYTES) protocolError('prefix is truncated');
  const bytes = Buffer.isBuffer(view)
    ? view
    : Buffer.from(view.buffer, view.byteOffset, view.byteLength);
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

function protocolError(reason: string): never {
  throw new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.ProtocolError,
    `Framework record ${reason}.`
  );
}
