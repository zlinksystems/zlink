import { Buffer } from 'node:buffer';
import { types } from 'node:util';
import * as profile from '@zlink-systems/stream-wire/internal/json';
import { frameworkProtobufMessageTypes } from './protobuf-payload-codec';

export const FRAMEWORK_JSON_V1_PROFILE = profile.FRAMEWORK_JSON_V1_PROFILE;
const fallbackStringifyFrameworkJsonV1 = profile.createFrameworkJsonV1Stringifier(
  encodeNodeBase64,
  types,
  frameworkProtobufMessageTypes
);

const nodeUtf8Encoder = profile.createFrameworkJsonV1Utf8Encoder<Buffer>(
  encodeNodeBase64,
  {
    allocUnsafe: (size) => Buffer.allocUnsafe(size),
    copy: (source, target, targetStart, sourceStart, sourceEnd) => {
      source.copy(target, targetStart, sourceStart, sourceEnd);
    },
    writeUtf8: (target, value, offset, maxLength) => target.write(value, offset, maxLength, 'utf8'),
    byteLengthUtf8: (value) => Buffer.byteLength(value, 'utf8')
  },
  types,
  frameworkProtobufMessageTypes
);

export const encodeFrameworkJsonV1Utf8 = nodeUtf8Encoder.encode;
export const withBorrowedFrameworkJsonV1Utf8 = nodeUtf8Encoder.withBorrowed;

function decodeBorrowedUtf8(bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('utf8');
}

export function stringifyFrameworkJsonV1(
  value: unknown,
  schema?: Parameters<typeof fallbackStringifyFrameworkJsonV1>[1],
  replacer?: Parameters<typeof fallbackStringifyFrameworkJsonV1>[2]
): string {
  if (schema === undefined && replacer === undefined) {
    return nodeUtf8Encoder.withBorrowed(value, undefined, decodeBorrowedUtf8);
  }
  return fallbackStringifyFrameworkJsonV1(value, schema, replacer);
}

function encodeNodeBase64(bytes: Uint8Array): string {
  // Borrow the exact byte range. Native Base64 avoids a spread argument list
  // and an intermediate binary string without copying the input storage.
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('base64');
}

const DEFAULT_PARSE_OPTIONS = Object.freeze({});

export function parseFrameworkJsonV1(
  text: string,
  options: profile.FrameworkJsonParseOptions = DEFAULT_PARSE_OPTIONS,
  schema?: Parameters<typeof profile.parseFrameworkJsonV1>[2],
  reviver?: Parameters<typeof profile.parseFrameworkJsonV1>[3]
): unknown {
  return profile.parseFrameworkJsonV1(text, options, schema, reviver, decodeNodeBase64);
}

function decodeNodeBase64(value: string): Uint8Array {
  // Buffer.from(string) may slice the shared Buffer pool; the decoded value must
  // own exactly its bytes (payload ownership §2/§5), so write into unpooled storage.
  const bytes = Buffer.allocUnsafeSlow(Buffer.byteLength(value, 'base64'));
  const written = bytes.write(value, 'base64');
  return new Uint8Array(bytes.buffer, 0, written);
}
