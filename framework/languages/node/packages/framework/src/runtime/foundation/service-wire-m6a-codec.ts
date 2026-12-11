import { UINT32_MAX } from '@zlink-systems/stream-wire';
import { allocatePayloadBytes } from '../../contracts/Common/payload-slab';
import {
  SERVICE_WIRE_TEXT8_MAX_BYTES,
  canonicalServiceWireTextLength,
  decodeCanonicalServiceWireText
} from './service-wire-binary-primitives';
import {
  SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
  SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
  SERVICE_WIRE_REQUIRED_CAPABILITY,
  ServiceWireCommand
} from './service-wire-constants.generated';

export const APPLICATION_PAYLOAD_VERSION = 1;
const APPLICATION_PAYLOAD_LENGTH_FIELD_BYTES = 4;
const APPLICATION_PAYLOAD_TEXT_LENGTH_FIELD_BYTES = 1;
export const APPLICATION_PAYLOAD_MINIMUM_FIELD_BYTES =
  1 +
  APPLICATION_PAYLOAD_LENGTH_FIELD_BYTES +
  2 * APPLICATION_PAYLOAD_TEXT_LENGTH_FIELD_BYTES +
  APPLICATION_PAYLOAD_LENGTH_FIELD_BYTES;
const MAX_U32 = UINT32_MAX;
// The framework multipart frame always carries these two schema constants;
// decoding compares their bytes in place instead of decoding text.
const MULTIPART_PACKET_NAME_BYTES = Buffer.from(SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME);
const MULTIPART_CONTENT_TYPE_BYTES = Buffer.from(SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE);
export const M6A_SERVICE_WIRE_REQUIRED_CAPABILITY = SERVICE_WIRE_REQUIRED_CAPABILITY;
export const M6aServiceWireCommand = ServiceWireCommand;

export interface ServiceApplicationPayload {
  readonly packetName: string;
  readonly contentType: string;
  readonly payload: Uint8Array;
}

export class ServiceWireProtocolError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'ServiceWireProtocolError';
  }
}

export function encodeApplicationPayload(payload: ServiceApplicationPayload): Buffer {
  return encodeApplicationPayloadWith(payload, allocatePayloadBytes);
}

/** Encodes a retained internal application frame with its own backing store. */
export function encodeOwnedApplicationPayload(payload: ServiceApplicationPayload): Buffer {
  return encodeApplicationPayloadWith(payload, allocateOwnedPayloadBytes);
}

function encodeApplicationPayloadWith(
  payload: ServiceApplicationPayload,
  allocate: (length: number) => Buffer
): Buffer {
  const result = allocateApplicationPayload(
    payload.packetName,
    payload.contentType,
    payload.payload.byteLength,
    allocate
  );
  result.set(payload.payload, result.byteLength - payload.payload.byteLength);
  return result;
}

type MultipartBytes = Uint8Array | string;
const PACKED_APPLICATION_FRAME = Symbol('packed service multipart');
type PackedParts = [Buffer] & { [PACKED_APPLICATION_FRAME]?: true };

export function borrowPackedMultipartApplicationFrame(
  parts: readonly unknown[]
): Buffer | undefined {
  return (parts as PackedParts)[PACKED_APPLICATION_FRAME] === true
    ? (parts[0] as Buffer)
    : undefined;
}

/** Writes the channel header from reusable encoder storage and then the body. */
export function encodeChannelMultipartApplicationPayload(
  header: Uint8Array,
  headerLength: number,
  payload: MultipartBytes
): readonly [Buffer] {
  const payloadLength = multipartPartLength(payload);
  const multipartLength = checkedMultipartLength(2, headerLength + payloadLength);
  const frame = allocatePayloadBytes(multipartLength);
  const offset = frame.writeUInt32BE(2, 0);
  const headerOffset = frame.writeUInt32BE(headerLength, offset);
  if (Buffer.isBuffer(header)) header.copy(frame, headerOffset, 0, headerLength);
  else frame.set(header.subarray(0, headerLength), headerOffset);
  writeMultipartPart(frame, headerOffset + headerLength, payload, payloadLength);
  const parts: PackedParts = [frame];
  parts[PACKED_APPLICATION_FRAME] = true;
  return parts;
}

/** Copies borrowed parts once into the M6A application frame. */
export function encodeMultipartApplicationPayload(
  parts: readonly MultipartBytes[],
  packetName: string,
  contentType: string
): Buffer {
  const multipartLength = multipartPayloadLength(parts);
  const result = allocateApplicationPayload(
    packetName,
    contentType,
    multipartLength,
    allocatePayloadBytes
  );
  writeMultipartPayload(result, result.byteLength - multipartLength, parts);
  return result;
}

/** Encodes bare multipart bytes with the same writer as application frames. */
export function encodeMultipartPayload(parts: readonly (Uint8Array | string)[]): Buffer {
  const result = Buffer.alloc(multipartPayloadLength(parts));
  writeMultipartPayload(result, 0, parts);
  return result;
}

function multipartPartLength(part: Uint8Array | string): number {
  return typeof part === 'string' ? Buffer.byteLength(part, 'utf8') : part.byteLength;
}

function multipartPayloadLength(parts: readonly MultipartBytes[]): number {
  if (parts.length === 0) fail('Multipart payload must contain at least one part.');
  if (parts.length > MAX_U32) fail('Multipart part count exceeds u32.');
  let dataLength = 0;
  for (let index = 0; index < parts.length; index++) {
    const length = multipartPartLength(parts[index]!);
    if (length > MAX_U32) fail('Multipart part exceeds u32.');
    dataLength += length;
  }
  return checkedMultipartLength(parts.length, dataLength);
}

function checkedMultipartLength(partCount: number, dataLength: number): number {
  const length = 4 + 4 * partCount + dataLength;
  if (length > MAX_U32) fail('Multipart payload exceeds u32.');
  return length;
}

function writeMultipartPayload(
  result: Buffer,
  offset: number,
  parts: readonly MultipartBytes[]
): void {
  offset = result.writeUInt32BE(parts.length, offset);
  for (let index = 0; index < parts.length; index++) {
    offset = writeMultipartPart(result, offset, parts[index]!);
  }
}

function writeMultipartPart(
  result: Buffer,
  offset: number,
  part: MultipartBytes,
  length?: number
): number {
  let bytes: number;
  if (typeof part === 'string') {
    bytes = result.write(part, offset + 4, 'utf8');
  } else {
    result.set(part, offset + 4);
    bytes = length ?? part.byteLength;
  }
  result.writeUInt32BE(bytes, offset);
  return offset + 4 + bytes;
}

// The packet name and content type of an application frame are validated and
// written as two text8 fields. Every framework multipart frame carries the same
// pair, so the validated field bytes are kept for the last pair seen.
let textFieldsPacketName = '';
let textFieldsContentType = '';
let textFields: Buffer | undefined;

function applicationTextFields(packetName: string, contentType: string): Buffer {
  if (
    textFields !== undefined &&
    packetName === textFieldsPacketName &&
    contentType === textFieldsContentType
  ) {
    return textFields;
  }
  const packetNameLength = canonicalServiceWireTextLength(
    packetName,
    'packetName',
    SERVICE_WIRE_TEXT8_MAX_BYTES,
    fail
  );
  const contentTypeLength = canonicalServiceWireTextLength(
    contentType,
    'contentType',
    SERVICE_WIRE_TEXT8_MAX_BYTES,
    fail
  );
  const fields = Buffer.allocUnsafeSlow(2 + packetNameLength + contentTypeLength);
  fields[0] = packetNameLength;
  fields.write(packetName, 1, packetNameLength, 'utf8');
  const contentTypeOffset = 1 + packetNameLength;
  fields[contentTypeOffset] = contentTypeLength;
  fields.write(contentType, contentTypeOffset + 1, contentTypeLength, 'utf8');
  textFieldsPacketName = packetName;
  textFieldsContentType = contentType;
  textFields = fields;
  return fields;
}

function allocateApplicationPayload(
  packetName: string,
  contentType: string,
  payloadLength: number,
  allocate: (length: number) => Buffer
): Buffer {
  const fields = applicationTextFields(packetName, contentType);
  if (payloadLength > MAX_U32) fail('Application payload exceeds u32.');
  const prefixLength = 1 + APPLICATION_PAYLOAD_LENGTH_FIELD_BYTES;
  const frameLength =
    prefixLength + fields.length + APPLICATION_PAYLOAD_LENGTH_FIELD_BYTES + payloadLength;
  const bodyLength = frameLength - prefixLength;
  if (bodyLength > MAX_U32) fail('Application payload body exceeds u32.');
  // Both callers write every payload byte after these header fields.
  const result = allocate(frameLength);
  result[0] = APPLICATION_PAYLOAD_VERSION;
  result.writeUInt32BE(bodyLength, 1);
  result.set(fields, prefixLength);
  result.writeUInt32BE(payloadLength, prefixLength + fields.length);
  return result;
}

function allocateOwnedPayloadBytes(length: number): Buffer {
  return Buffer.allocUnsafeSlow(length);
}

export function decodeApplicationPayload(frame: Uint8Array): ServiceApplicationPayload {
  const decoded = decodeApplicationPayloadView(frame);
  return {
    ...decoded,
    payload: Buffer.from(decoded.payload)
  };
}

/**
 * Decodes only the M6A envelope fields and returns a view of its payload.
 * Callers use this after their transport or binding admission decision when
 * they must hand the multipart bytes to another runtime-owned queue.
 */
export function decodeApplicationPayloadView(frame: Uint8Array): ServiceApplicationPayload {
  const reader = applicationPayloadReader(frame);
  const packetName = reader.text8('packetName');
  const contentType = reader.text8('contentType');
  return { packetName, contentType, payload: applicationPayloadView(reader) };
}

/**
 * Decodes the framework multipart application frame, whose packet name and
 * content type are the schema's multipart constants, and returns a view of its
 * multipart payload without decoding either text field.
 */
export function decodeMultipartApplicationPayloadView(
  frame: Uint8Array
): ServiceApplicationPayload {
  const bytes = asBuffer(frame);
  const offset = multipartApplicationPayloadOffset(bytes);
  return {
    packetName: SERVICE_FRAMEWORK_MULTIPART_PACKET_NAME,
    contentType: SERVICE_FRAMEWORK_MULTIPART_CONTENT_TYPE,
    payload: bytes.subarray(offset)
  };
}

/** Materializes final message parts directly over the retained application frame. */
export function decodeMultipartApplicationParts<T>(
  frame: Uint8Array,
  materialize: (part: Buffer) => T,
  release?: (part: T) => void
): T[] {
  const bytes = asBuffer(frame);
  return decodeMultipartParts(
    bytes,
    materialize,
    release,
    multipartApplicationPayloadOffset(bytes)
  );
}

function multipartApplicationPayloadOffset(bytes: Buffer): number {
  let offset = applicationPayloadBodyOffset(bytes);
  offset = expectText8At(bytes, offset, MULTIPART_PACKET_NAME_BYTES, 'packetName');
  offset = expectText8At(bytes, offset, MULTIPART_CONTENT_TYPE_BYTES, 'contentType');
  return applicationPayloadDataOffset(bytes, offset);
}

function expectText8At(bytes: Buffer, offset: number, expected: Buffer, field: string): number {
  if (bytes.length <= offset) fail(`Truncated ${field}.length.`);
  const length = bytes[offset++]!;
  if (bytes.length - offset < length) fail(`Truncated ${field}.`);
  if (length !== expected.length || expected.compare(bytes, offset, offset + length) !== 0) {
    fail(`Unexpected ${field}.`);
  }
  return offset + length;
}

function applicationPayloadBodyOffset(bytes: Buffer): number {
  if (bytes.length === 0) fail('Truncated version.');
  if (bytes[0] !== APPLICATION_PAYLOAD_VERSION) fail('Invalid application payload version.');
  const offset = 1 + APPLICATION_PAYLOAD_LENGTH_FIELD_BYTES;
  if (bytes.length < offset) fail('Truncated bodyLength.');
  if (bytes.readUInt32BE(1) !== bytes.length - offset)
    fail('Application payload body length mismatch.');
  return offset;
}

function applicationPayloadDataOffset(bytes: Buffer, offset: number): number {
  if (bytes.length - offset < APPLICATION_PAYLOAD_LENGTH_FIELD_BYTES)
    fail('Truncated payloadLength.');
  const length = bytes.readUInt32BE(offset);
  offset += APPLICATION_PAYLOAD_LENGTH_FIELD_BYTES;
  if (length !== bytes.length - offset) fail('Application payload length mismatch.');
  return offset;
}

function applicationPayloadReader(frame: Uint8Array): Reader {
  const bytes = asBuffer(frame);
  return new Reader(bytes, applicationPayloadBodyOffset(bytes));
}

function applicationPayloadView(reader: Reader): Buffer {
  return reader.buffer.subarray(applicationPayloadDataOffset(reader.buffer, reader.offset));
}

export function decodeMultipartParts<T>(
  payload: Uint8Array,
  materialize: (part: Buffer) => T,
  release?: (part: T) => void,
  offset = 0
): T[] {
  const bytes = asBuffer(payload);
  if (bytes.length - offset < 4) throw new ServiceWireProtocolError('Truncated multipart payload.');
  const count = bytes.readUInt32BE(offset);
  if (count === 0 || count > Math.floor((bytes.length - offset - 4) / 4)) {
    throw new ServiceWireProtocolError('Invalid multipart part count.');
  }
  const result = new Array<T>(count);
  offset += 4;
  let index = 0;
  try {
    for (; index < count; index++) {
      if (bytes.length - offset < 4) {
        throw new ServiceWireProtocolError('Truncated multipart part length.');
      }
      const length = bytes.readUInt32BE(offset);
      offset += 4;
      if (bytes.length - offset < length) {
        throw new ServiceWireProtocolError('Truncated multipart part.');
      }
      result[index] = materialize(bytes.subarray(offset, offset + length));
      offset += length;
    }
    if (offset !== bytes.length) {
      throw new ServiceWireProtocolError('Multipart payload has trailing bytes.');
    }
    return result;
  } catch (error) {
    if (release !== undefined) {
      for (let retained = 0; retained < index; retained++) release(result[retained]!);
    }
    throw error;
  }
}

/**
 * Validates the M6A envelope without retaining a second payload buffer. The
 * stateful activation path uses this before storing a durable request; the
 * application payload itself remains owned by the original frame until the
 * message is admitted to an execution queue.
 */
export function validateApplicationPayloadFrame(frame: Uint8Array): void {
  const reader = applicationPayloadReader(frame);
  reader.text8('packetName');
  reader.text8('contentType');
  const payloadLength = reader.u32('payloadLength');
  reader.skip(payloadLength, 'payload');
  reader.end();
}

function asBuffer(value: Uint8Array): Buffer {
  return Buffer.isBuffer(value)
    ? value
    : Buffer.from(value.buffer, value.byteOffset, value.byteLength);
}

class Reader {
  readonly buffer: Buffer;
  offset: number;

  constructor(frame: Uint8Array, offset = 0) {
    this.buffer = asBuffer(frame);
    this.offset = offset;
  }

  get remaining(): number {
    return this.buffer.byteLength - this.offset;
  }

  u8(field: string): number {
    this.require(1, field);
    return this.buffer[this.offset++]!;
  }

  u32(field: string): number {
    this.require(4, field);
    const result = this.buffer.readUInt32BE(this.offset);
    this.offset += 4;
    return result;
  }

  text8(field: string): string {
    const length = this.u8(`${field}.length`);
    if (length === 0) fail(`${field} must be non-empty.`);
    return decodeText(this.view(length, field), field);
  }

  end(): void {
    if (this.remaining !== 0) fail('Trailing bytes are forbidden.');
  }

  skip(length: number, field: string): void {
    this.require(length, field);
    this.offset += length;
  }

  view(length: number, field: string): Buffer {
    this.require(length, field);
    const result = this.buffer.subarray(this.offset, this.offset + length);
    this.offset += length;
    return result;
  }

  private require(length: number, field: string): void {
    if (length < 0 || this.remaining < length) fail(`Truncated ${field}.`);
  }
}

function decodeText(bytes: Buffer, field: string): string {
  return decodeCanonicalServiceWireText(bytes, field, fail);
}

function fail(message: string): never {
  throw new ServiceWireProtocolError(message);
}
