// SPDX-License-Identifier: Elastic-2.0

import { ZLinkFrameworkErrorKind, ZLinkFrameworkException } from '../../contracts';

export const enum RecordKind {
  Service = 1,
  Channel = 2
}

export const RECORD_PREFIX_BYTES = 5;
const PREFIX_BYTES = RECORD_PREFIX_BYTES;

const TRANSIENT_RECORD_SCRATCH_INITIAL_BYTES = 4096;
const TRANSIENT_RECORD_SCRATCH_MAX_BYTES = 65536;
let transientRecordScratch = Buffer.allocUnsafe(TRANSIENT_RECORD_SCRATCH_INITIAL_BYTES);
let transientRecordView: Buffer | undefined;

export interface RecordPayloadWriter {
  readonly byteLength: number;
  /** Only an owned destination may be retained by the writer after submission. */
  writeTo(destination: Buffer, offset: number, owned?: boolean): void;
}

export function materializeRecordPayload(payload: Uint8Array | RecordPayloadWriter): Uint8Array {
  if (payload instanceof Uint8Array) return payload;
  const bytes = Buffer.allocUnsafe(payload.byteLength);
  payload.writeTo(bytes, 0);
  return bytes;
}

export type RecordPayload = Uint8Array | string | RecordPayloadWriter;

export function recordByteLength(head: Uint8Array, payload?: RecordPayload): number {
  return recordByteLengthFromHead(head.byteLength, payload);
}

export function recordByteLengthFromHead(headLength: number, payload?: RecordPayload): number {
  const payloadLength =
    typeof payload === 'string' ? Buffer.byteLength(payload) : (payload?.byteLength ?? 0);
  return PREFIX_BYTES + headLength + payloadLength;
}

function copyHeadBytes(
  destination: Buffer,
  destinationOffset: number,
  headBuf: Uint8Array,
  headLength: number
): void {
  if (Buffer.isBuffer(headBuf)) {
    headBuf.copy(destination, destinationOffset, 0, headLength);
    return;
  }
  for (let index = 0; index < headLength; index += 1) {
    destination[destinationOffset + index] = headBuf[index]!;
  }
}

export function writeRecordFromHead(
  bytes: Buffer,
  kind: RecordKind,
  headBuf: Uint8Array,
  headLength: number,
  payload?: RecordPayload,
  offset = 0,
  owned = false
): Buffer {
  const bodyOffset = offset + PREFIX_BYTES + headLength;
  bytes[offset] = kind;
  bytes.writeUInt32BE(headLength, offset + 1);
  copyHeadBytes(bytes, offset + PREFIX_BYTES, headBuf, headLength);
  if (typeof payload === 'string') bytes.write(payload, bodyOffset, 'utf8');
  else if (payload instanceof Uint8Array) {
    if (Buffer.isBuffer(payload)) payload.copy(bytes, bodyOffset);
    else bytes.set(payload, bodyOffset);
  } else payload?.writeTo(bytes, bodyOffset, owned);
  return bytes;
}

export function writeRecord(
  bytes: Buffer,
  kind: RecordKind,
  head: Uint8Array,
  payload?: RecordPayload,
  offset = 0,
  owned = false
): Buffer {
  return writeRecordFromHead(bytes, kind, head, head.byteLength, payload, offset, owned);
}

export function encodeRecordFromHead(
  kind: RecordKind,
  headBuf: Uint8Array,
  headLength: number,
  payload?: RecordPayload
): Buffer {
  return writeRecordFromHead(
    Buffer.allocUnsafe(recordByteLengthFromHead(headLength, payload)),
    kind,
    headBuf,
    headLength,
    payload,
    0,
    true
  );
}

export function encodeRecord(kind: RecordKind, head: Uint8Array, payload?: RecordPayload): Buffer {
  return encodeRecordFromHead(kind, head, head.byteLength, payload);
}

function ensureTransientScratch(requiredBytes: number): Buffer {
  if (requiredBytes <= transientRecordScratch.byteLength) {
    return transientRecordScratch;
  }
  let nextSize = transientRecordScratch.byteLength;
  while (nextSize < requiredBytes) nextSize *= 2;
  transientRecordScratch = Buffer.allocUnsafe(
    Math.min(nextSize, TRANSIENT_RECORD_SCRATCH_MAX_BYTES)
  );
  transientRecordView = undefined;
  return transientRecordScratch;
}

/** Reserves a transient scratch view (when within cap) or an owned Buffer for a record. */
export function allocateRecordBuffer(totalLength: number, transient: boolean): Buffer {
  if (transient && totalLength <= TRANSIENT_RECORD_SCRATCH_MAX_BYTES) {
    ensureTransientScratch(totalLength);
    return transientViewOf(totalLength);
  }
  return Buffer.allocUnsafe(totalLength);
}

function transientViewOf(length: number): Buffer {
  if (
    transientRecordView !== undefined &&
    transientRecordView.buffer === transientRecordScratch.buffer &&
    transientRecordView.byteOffset === transientRecordScratch.byteOffset &&
    transientRecordView.byteLength === length
  ) {
    return transientRecordView;
  }
  transientRecordView = transientRecordScratch.subarray(0, length);
  return transientRecordView;
}

/**
 * Encodes a record into a reusable process-local scratch Buffer when it fits
 * within the scratch cap. Callers must pass the returned Buffer only to a
 * synchronous consumer (such as native binding submit, which copies or
 * snapshots before returning) before the next call and must never retain it.
 */
export function encodeTransientRecordFromHead(
  kind: RecordKind,
  headBuf: Uint8Array,
  headLength: number,
  payload?: RecordPayload
): Buffer {
  const bodyOffset = PREFIX_BYTES + headLength;
  if (typeof payload === 'string') {
    const upperBound = bodyOffset + payload.length * 3;
    if (upperBound <= TRANSIENT_RECORD_SCRATCH_MAX_BYTES) {
      const scratch = ensureTransientScratch(upperBound);
      scratch[0] = kind;
      scratch.writeUInt32BE(headLength, 1);
      copyHeadBytes(scratch, PREFIX_BYTES, headBuf, headLength);
      const written = scratch.write(payload, bodyOffset, 'utf8');
      return transientViewOf(bodyOffset + written);
    }
    const totalLength = bodyOffset + Buffer.byteLength(payload);
    if (totalLength <= TRANSIENT_RECORD_SCRATCH_MAX_BYTES) {
      const scratch = ensureTransientScratch(totalLength);
      scratch[0] = kind;
      scratch.writeUInt32BE(headLength, 1);
      copyHeadBytes(scratch, PREFIX_BYTES, headBuf, headLength);
      scratch.write(payload, bodyOffset, 'utf8');
      return transientViewOf(totalLength);
    }
    return encodeRecordFromHead(kind, headBuf, headLength, payload);
  }
  const payloadLength = payload?.byteLength ?? 0;
  const totalLength = bodyOffset + payloadLength;
  if (totalLength > TRANSIENT_RECORD_SCRATCH_MAX_BYTES) {
    return encodeRecordFromHead(kind, headBuf, headLength, payload);
  }
  const scratch = ensureTransientScratch(totalLength);
  writeRecordFromHead(scratch, kind, headBuf, headLength, payload, 0, false);
  return transientViewOf(totalLength);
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

export function validateRecordHeadEnd(bytes: Buffer, expectedKind?: RecordKind): number {
  if (bytes.byteLength < PREFIX_BYTES) protocolError('prefix is truncated');
  const kind = bytes[0];
  if (kind !== RecordKind.Service && kind !== RecordKind.Channel)
    protocolError('has an unknown kind');
  if (expectedKind !== undefined && kind !== expectedKind) protocolError('has an unexpected kind');
  const headEnd = PREFIX_BYTES + bytes.readUInt32BE(1);
  if (headEnd > bytes.byteLength) protocolError('head length exceeds its size');
  return headEnd;
}

export function extractRecordBuffer<T extends Uint8Array | { data(): Uint8Array }>(
  parts: readonly T[]
): Buffer {
  if (parts.length !== 1) protocolError('must contain exactly one part');
  const part = parts[0]!;
  const view = part instanceof Uint8Array ? part : part.data();
  return Buffer.isBuffer(view) ? view : Buffer.from(view.buffer, view.byteOffset, view.byteLength);
}

export function decodeRecordBuffer(
  bytes: Buffer,
  expectedKind?: RecordKind
): { kind: RecordKind; head: Buffer; payload: Buffer } {
  const headEnd = validateRecordHeadEnd(bytes, expectedKind);
  return {
    kind: bytes[0] as RecordKind,
    head: bytes.subarray(PREFIX_BYTES, headEnd),
    payload: bytes.subarray(headEnd)
  };
}

export function decodeRecord<T extends Uint8Array | { data(): Uint8Array }>(
  parts: readonly T[],
  expectedKind?: RecordKind
): { kind: RecordKind; head: Buffer; payload: Buffer } {
  return decodeRecordBuffer(extractRecordBuffer(parts), expectedKind);
}

function protocolError(reason: string): never {
  throw new ZLinkFrameworkException(
    ZLinkFrameworkErrorKind.ProtocolError,
    `Framework record ${reason}.`
  );
}
