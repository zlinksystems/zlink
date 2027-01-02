import { isUtf8 } from 'node:buffer';
import type { RoutingId } from '../contracts';

class ZLinkOpaqueRoutingId {
  private storageKey?: string;

  key(): string {
    return (this.storageKey ??= opaqueKey(this.hex));
  }

  constructor(
    private readonly text: string,
    private readonly hex: string
  ) {}

  equals(other: ZLinkOpaqueRoutingId): boolean {
    return this.hex === other.hex;
  }

  toHex(): string {
    return this.hex;
  }

  toBytes(): Uint8Array {
    return Buffer.from(this.hex, 'hex');
  }

  toString(): string {
    return this.text;
  }
}

export function normalizeRoutingId(value: RoutingId | string): RoutingId {
  const candidate = value as unknown;
  if (candidate instanceof ZLinkOpaqueRoutingId) {
    return candidate as unknown as RoutingId;
  }
  return String(value);
}

export function normalizeOpaqueRoutingId(value: unknown): RoutingId {
  if (typeof value === 'string') return value;
  if (typeof value === 'object' && value !== null) {
    const candidate = value as { toHex?: () => unknown; toString?: () => unknown };
    if (typeof candidate.toHex === 'function') {
      const hex = candidate.toHex.call(value);
      if (typeof hex === 'string') {
        return normalizeRoutingIdHex(hex);
      }
    }
    if (typeof candidate.toString === 'function') {
      const text = candidate.toString.call(value);
      if (typeof text === 'string' && text !== '[object Object]') return text;
    }
  }
  throw new TypeError('RoutingId must be a string or expose a string conversion.');
}

function tryPrintableUtf8Bytes(bytes: Uint8Array): string | undefined {
  if (bytes.length === 0) return '';
  let ascii = true;
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i]!;
    if (b < 0x20 || b >= 0x7f) {
      ascii = false;
      break;
    }
  }
  const buf = Buffer.isBuffer(bytes)
    ? bytes
    : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (ascii) return buf.toString('utf8');
  if (!isUtf8(buf)) return undefined;
  const decoded = buf.toString('utf8');
  return /[\u0000-\u001f\u007f-\u009f]/u.test(decoded) ? undefined : decoded;
}

export function decodeRoutingIdBytes(
  bytes: Uint8Array,
  fallbackText: string | (() => string)
): RoutingId {
  const printable = tryPrintableUtf8Bytes(bytes);
  if (printable !== undefined) {
    return printable;
  }
  const buf = Buffer.isBuffer(bytes)
    ? bytes
    : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const text = typeof fallbackText === 'function' ? fallbackText() : fallbackText;
  return new ZLinkOpaqueRoutingId(text, buf.toString('hex')) as unknown as RoutingId;
}

export function decodeRoutingId(text: string, hex: unknown): RoutingId {
  if (typeof hex !== 'string') {
    return normalizeRoutingId(text);
  }
  const normalizedHex = normalizeRoutingIdHex(hex);
  const bytes = Buffer.from(normalizedHex, 'hex');
  const printable = tryPrintableUtf8Bytes(bytes);
  if (printable !== undefined) {
    return printable;
  }
  return new ZLinkOpaqueRoutingId(text, normalizedHex) as unknown as RoutingId;
}

export function routingIdWireHex(routingId: RoutingId): string | undefined {
  const value = routingId as unknown as { toHex?: () => string };
  return typeof value.toHex === 'function' ? value.toHex.call(routingId).toLowerCase() : undefined;
}

export function encodeRoutingIdStorageHex(routingId: RoutingId): string {
  const wireHex = routingIdWireHex(routingId);
  if (wireHex !== undefined) {
    return wireHex;
  }

  if (typeof routingId !== 'string') {
    throw new TypeError('RoutingId must be a string or expose toHex().');
  }

  return Buffer.from(routingId, 'utf8').toString('hex');
}

export function toBackendRoutingId(routingId: unknown): RoutingId {
  if (routingId instanceof ZLinkOpaqueRoutingId) return routingId as unknown as RoutingId;
  if (typeof routingId === 'string') {
    return routingId;
  }

  const value = routingId as unknown as {
    toBytes?: () => Uint8Array;
    toHex?: () => string;
  };
  if (typeof value.toBytes === 'function') {
    const bytes = value.toBytes.call(routingId);
    return decodeRoutingIdBytes(bytes, () => String(routingId));
  }
  if (typeof value.toHex === 'function') {
    return decodeRoutingId(String(routingId), value.toHex.call(routingId));
  }

  throw new TypeError('RoutingId must be a string or expose toBytes() or toHex().');
}

function normalizeRoutingIdHex(value: string): string {
  const hex = value.toLowerCase();
  if (hex.length === 0 || hex.length % 2 !== 0 || !/^[0-9a-f]+$/.test(hex)) {
    throw new TypeError(
      'RoutingId hex must contain a non-empty, even number of hexadecimal digits.'
    );
  }
  return hex;
}

export function routingIdsEqual(
  left: RoutingId | undefined,
  right: RoutingId | undefined
): boolean {
  if (left === undefined || right === undefined) {
    return left === right;
  }
  if (left === right) return true;
  if (typeof left === 'string' && typeof right === 'string') return false;
  const a: unknown = left;
  const b: unknown = right;
  if (a instanceof ZLinkOpaqueRoutingId && b instanceof ZLinkOpaqueRoutingId) {
    return a.equals(b);
  }
  return encodeRoutingIdStorageHex(left) === encodeRoutingIdStorageHex(right);
}

// Text RIDs cannot contain NUL. Keep text keys allocation-free and reserve
// a separate namespace for bytes that cannot be represented as text.
export function routingIdKey(rid: string): string {
  if (typeof rid === 'string') return rid;
  const value: unknown = rid;
  return value instanceof ZLinkOpaqueRoutingId
    ? value.key()
    : opaqueKey(encodeRoutingIdStorageHex(rid));
}

function opaqueKey(hex: string): string {
  // A native handle can carry printable UTF-8, which the wire decodes as text.
  const decoded = decodeRoutingId('', hex);
  return typeof decoded === 'string' ? decoded : '\0' + hex;
}

export function routingIdFromKey(key: string): string {
  return key.startsWith('\0') ? decodeRoutingId('', key.slice(1)) : key;
}

// Iteration must return the original transport RID (for sends and callbacks).
// Retain one representative per opaque byte sequence only while it is present.
export class RoutingIdMap<V> extends Map<string, V> {
  private opaque?: Map<string, string>;

  private representative(rid: string): string {
    if (typeof rid === 'string') return rid;
    const key = routingIdKey(rid);
    return this.opaque?.get(key) ?? key;
  }

  override set(rid: string, value: V): this {
    if (typeof rid === 'string') return super.set(rid, value);
    const key = routingIdKey(rid);
    if (!key.startsWith('\0')) return super.set(key, value);
    const ids = (this.opaque ??= new Map());
    const existing = ids.get(key);
    if (existing !== undefined) return super.set(existing, value);
    ids.set(key, rid);
    return super.set(rid, value);
  }

  override get(rid: string): V | undefined {
    return super.get(this.representative(rid));
  }

  override has(rid: string): boolean {
    return super.has(this.representative(rid));
  }

  override delete(rid: string): boolean {
    const current = this.representative(rid);
    if (typeof rid !== 'string') this.opaque?.delete(routingIdKey(rid));
    return super.delete(current);
  }

  override clear(): void {
    this.opaque?.clear();
    super.clear();
  }
}
