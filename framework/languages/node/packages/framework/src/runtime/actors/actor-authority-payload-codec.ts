import { UINT64_MAX } from '@zlink-systems/stream-wire';
import {
  type RoutingId,
  ZLinkSpotKind
} from '../../contracts';

import { ZLINK_MAX_ROUTING_ID_BYTES } from '../../contracts/Common/CoreTypes';
import { AUTHORITY_ENVELOPE_MAX_BYTES } from '../../contracts/Configuration/InternalDefaults';
import { crc32c } from '../foundation/service-relocation-runtime';
import { SERVICE_WIRE_TEXT8_MAX_BYTES } from '../foundation/service-wire-binary-primitives';
import { Zlau } from '../protocol/generated/zlau-enums.generated';
import { decodeRoutingId, encodeRoutingIdStorageHex } from '../routing-id';

const AUTHORITY_MAGIC = Buffer.from([0x5a, 0x4c, 0x41, 0x55]);
const AUTHORITY_VERSION = 1;
const AUTHORITY_FLAGS = 0;
const AUTHORITY_MINIMUM_BYTES = 15;
// Two absent sections, each with a presence octet and a u32 byte length.
const ABSENT_AUTHORITY_SECTIONS = Buffer.alloc(2 * (1 + 4));
const FATAL_UTF8 = new TextDecoder('utf-8', { fatal: true });

export type ZLinkActorAuthorityState = keyof typeof Zlau.actorState;
const ACTOR_AUTHORITY_STATES = Object.keys(Zlau.actorState) as ZLinkActorAuthorityState[];
const operationByActorState = {
  creating: Zlau.operationKind.coldActivation,
  ready: Zlau.operationKind.steady,
  closing: Zlau.operationKind.close
} satisfies Record<ZLinkActorAuthorityState, number>;
const ACTOR_SPOT_KINDS = [ZLinkSpotKind.Entry, ZLinkSpotKind.User] as const;

export interface ZLinkActorAuthorityPayload {
  readonly state: ZLinkActorAuthorityState;
  readonly stableType: string;
  readonly actorId: string;
  readonly currentSpotId: string;
  readonly currentSpotGeneration: bigint;
  readonly currentSpotKind: ZLinkSpotKind.Entry | ZLinkSpotKind.User;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
  readonly meshName: string;
  readonly nodeRid: RoutingId;
  readonly nodeGeneration: bigint;
}

export interface ZLinkCanonicalAuthorityPayload {
  readonly body: Buffer;
}

/** Encodes the durable authority-payload-v1 envelope around one schema body. */
export function encodeCanonicalAuthorityPayload(value: ZLinkCanonicalAuthorityPayload): Buffer {
  const body = Buffer.from(value.body);
  const envelope = concat(
    AUTHORITY_MAGIC,
    Buffer.of(AUTHORITY_VERSION),
    u16be(AUTHORITY_FLAGS),
    u32be(body.byteLength),
    body
  );
  const encoded = concat(envelope, u32be(crc32c(envelope)));
  if (encoded.byteLength > AUTHORITY_ENVELOPE_MAX_BYTES) {
    throw new RangeError(
      `Actor authority payload exceeds ${AUTHORITY_ENVELOPE_MAX_BYTES / (1024 * 1024)} MiB.`
    );
  }
  return encoded;
}

/** Decodes and checksum-validates the durable authority-payload-v1 envelope. */
export function decodeCanonicalAuthorityPayload(
  payload: Uint8Array
): ZLinkCanonicalAuthorityPayload | undefined {
  try {
    const reader = new BigEndianReader(payload);
    if (
      reader.bytes.byteLength < AUTHORITY_MINIMUM_BYTES ||
      reader.bytes.byteLength > AUTHORITY_ENVELOPE_MAX_BYTES
    ) {
      return undefined;
    }
    reader.expect(AUTHORITY_MAGIC);
    if (reader.u8() !== AUTHORITY_VERSION || reader.u16() !== AUTHORITY_FLAGS) {
      return undefined;
    }
    const body = reader.take(reader.u32());
    const checksumOffset = reader.offset;
    const checksum = reader.u32();
    if (!reader.done || crc32c(reader.bytes.subarray(0, checksumOffset)) !== checksum) {
      return undefined;
    }
    return { body: Buffer.from(body) };
  } catch {
    return undefined;
  }
}

/** Byte-exact Node counterpart of .NET ZLinkActorAuthorityPayloadCodec.Encode. */
export function encodeActorAuthorityPayload(value: ZLinkActorAuthorityPayload): Buffer {
  if (!ACTOR_SPOT_KINDS.includes(value.currentSpotKind)) {
    throw new RangeError('Actor currentSpotKind must be Entry or User.');
  }
  const actor = concat(
    text8(value.stableType, 'stableType'),
    text8(value.actorId, 'actorId'),
    Buffer.of(Zlau.actorState[value.state]),
    text8(value.currentSpotId, 'currentSpotId'),
    nonzeroU64be(value.currentSpotGeneration, 'currentSpotGeneration'),
    Buffer.of(Zlau.actorSpotKind[value.currentSpotKind])
  );
  const body = concat(
    Buffer.of(operationByActorState[value.state]),
    Buffer.of(Zlau.objectKind.actor),
    u16be(actor.byteLength),
    actor,
    text8(value.ownerId, 'ownerId'),
    nonzeroU64be(value.ownerLeaseGeneration, 'ownerLeaseGeneration'),
    text8(value.meshName, 'meshName'),
    rid(value.nodeRid, 'nodeRid'),
    nonzeroU64be(value.nodeGeneration, 'nodeGeneration'),
    ABSENT_AUTHORITY_SECTIONS
  );
  return encodeCanonicalAuthorityPayload({ body });
}

/** Byte-exact Node counterpart of .NET ZLinkActorAuthorityPayloadCodec.TryDecodeDirect. */
export function decodeActorAuthorityPayload(
  payload: Uint8Array
): ZLinkActorAuthorityPayload | undefined {
  try {
    const decoded = decodeCanonicalAuthorityPayload(payload);
    if (decoded === undefined) return undefined;
    const body = new BigEndianReader(decoded.body);
    const operation = body.u8();
    if (body.u8() !== Zlau.objectKind.actor) return undefined;
    const actor = body.reader(body.u16());
    const stableType = actor.text8();
    const actorId = actor.text8();
    const stateValue = actor.u8();
    const currentSpotId = actor.text8();
    const currentSpotGeneration = actor.nonzeroU64();
    const spotKind = actor.u8();
    const currentSpotKind = ACTOR_SPOT_KINDS.find((kind) => Zlau.actorSpotKind[kind] === spotKind);
    const state = ACTOR_AUTHORITY_STATES.find(
      (name) => Zlau.actorState[name] === stateValue && operationByActorState[name] === operation
    );
    if (!actor.done || state === undefined || currentSpotKind === undefined) return undefined;
    const ownerId = body.text8();
    const ownerLeaseGeneration = body.nonzeroU64();
    const meshName = body.text8();
    const nodeRid = body.rid();
    const nodeGeneration = body.nonzeroU64();
    body.expect(ABSENT_AUTHORITY_SECTIONS);
    if (!body.done) return undefined;
    return {
      state,
      stableType,
      actorId,
      currentSpotId,
      currentSpotGeneration,
      currentSpotKind,
      ownerId,
      ownerLeaseGeneration,
      meshName,
      nodeRid,
      nodeGeneration
    };
  } catch {
    return undefined;
  }
}

function text8(value: string, name: string): Buffer {
  const bytes = Buffer.from(value, 'utf8');
  if (
    bytes.byteLength < 1 ||
    bytes.byteLength > SERVICE_WIRE_TEXT8_MAX_BYTES ||
    bytes.includes(0)
  ) {
    throw new RangeError(
      `${name} must contain 1..${SERVICE_WIRE_TEXT8_MAX_BYTES} UTF-8 bytes without NUL.`
    );
  }
  return concat(Buffer.of(bytes.byteLength), bytes);
}

function rid(value: RoutingId, name: string): Buffer {
  const bytes = Buffer.from(encodeRoutingIdStorageHex(value), 'hex');
  if (bytes.byteLength < 1 || bytes.byteLength > ZLINK_MAX_ROUTING_ID_BYTES) {
    throw new RangeError(`${name} must contain 1..${ZLINK_MAX_ROUTING_ID_BYTES} bytes.`);
  }
  return concat(Buffer.of(bytes.byteLength), bytes);
}

function nonzeroU64be(value: bigint, name: string): Buffer {
  if (value === 0n || value < 0n || value > UINT64_MAX) {
    throw new RangeError(`${name} must be a non-zero u64.`);
  }
  const result = Buffer.alloc(8);
  result.writeBigUInt64BE(value);
  return result;
}

function u16be(value: number): Buffer {
  const result = Buffer.alloc(2);
  result.writeUInt16BE(value);
  return result;
}

function u32be(value: number): Buffer {
  const result = Buffer.alloc(4);
  result.writeUInt32BE(value);
  return result;
}

function concat(...parts: readonly Uint8Array[]): Buffer {
  return Buffer.concat(parts.map((part) => Buffer.from(part)));
}

class BigEndianReader {
  readonly bytes: Buffer;
  offset = 0;

  constructor(payload: Uint8Array) {
    this.bytes = Buffer.from(payload);
  }

  get done(): boolean {
    return this.offset === this.bytes.byteLength;
  }

  expect(expected: Uint8Array): void {
    if (!this.take(expected.byteLength).equals(Buffer.from(expected))) {
      throw new Error('Authority payload magic mismatch.');
    }
  }

  u8(): number {
    return this.take(1)[0]!;
  }

  u16(): number {
    return this.take(2).readUInt16BE(0);
  }

  u32(): number {
    return this.take(4).readUInt32BE(0);
  }

  nonzeroU64(): bigint {
    const value = this.take(8).readBigUInt64BE(0);
    if (value === 0n) throw new Error('Authority non-zero u64 is zero.');
    return value;
  }

  text8(): string {
    const length = this.u8();
    if (length === 0) throw new Error('Authority text is empty.');
    const value = this.take(length);
    if (value.includes(0)) throw new Error('Authority text contains NUL.');
    return FATAL_UTF8.decode(value);
  }

  rid(): RoutingId {
    const length = this.u8();
    if (length === 0) throw new Error('Authority RID is empty.');
    const value = this.take(length);
    let text: string;
    try {
      text = FATAL_UTF8.decode(value);
    } catch {
      text = value.toString('hex');
    }
    return decodeRoutingId(text, value.toString('hex'));
  }

  reader(length: number): BigEndianReader {
    return new BigEndianReader(this.take(length));
  }

  take(length: number): Buffer {
    if (length < 0 || this.offset + length > this.bytes.byteLength) {
      throw new Error('Authority payload is truncated.');
    }
    const result = this.bytes.subarray(this.offset, this.offset + length);
    this.offset += length;
    return result;
  }
}
