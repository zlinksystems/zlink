import { UINT64_MAX } from '@zlink-systems/stream-wire';
import type { ZLinkLocationOwnerToken } from '../../contracts/Locations';
import { crc32c } from './service-relocation-runtime';
import { SERVICE_WIRE_TEXT8_MAX_BYTES } from './service-wire-binary-primitives';
import { BOUNDS } from '../protocol/generated/service_wire_validator.generated';
import { decodeRoutingId, encodeRoutingIdStorageHex } from '../routing-id';
import { Zlau } from '../protocol/generated/zlau-enums.generated';
const {
  objectKind: AuthorityObjectKind,
  operationKind: AuthorityOperation,
  spotKind: SpotKind,
  userSpotState: UserSpotAuthorityState,
  instanceSpotState: InstanceAuthorityState
} = Zlau;
const authorityOperations: readonly number[] = Object.values(AuthorityOperation);
const instanceAuthorityStates: readonly number[] = Object.values(InstanceAuthorityState);
const userSpotAuthorityStates: readonly number[] = Object.values(UserSpotAuthorityState);

const AUTHORITY_MAGIC = Buffer.from([0x5a, 0x4c, 0x41, 0x55]);
const AUTHORITY_FORMAT_VERSION = 1;
const AUTHORITY_FLAGS = 0;
const FATAL_UTF8 = new TextDecoder('utf-8', { fatal: true });

export interface ServiceReadySpotAuthority {
  readonly kind: 'user_spot' | 'instance_spot';
  readonly stableType: string;
  readonly spotId: string;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
  readonly ownerMeshName: string;
  readonly ownerNodeRid: string;
  readonly ownerNodeGeneration: bigint;
}

export interface ServiceDecodedInstanceAuthority extends ServiceReadySpotAuthority {
  readonly kind: 'instance_spot';
  readonly state: 'coldActivating' | 'ready' | 'closing';
}

export interface ServiceInstanceAuthorityPayload {
  readonly state: 'coldActivating' | 'ready' | 'closing';
  readonly stableType: string;
  readonly spotId: string;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
  readonly ownerMeshName: string;
  readonly ownerNodeRid: string;
  readonly ownerNodeGeneration: bigint;
}

export interface ServiceUserSpotAuthorityPayload {
  readonly state: 'creating' | 'ready' | 'closing';
  readonly stableType: string;
  readonly spotId: string;
  readonly ownerId: string;
  readonly ownerLeaseGeneration: bigint;
  readonly ownerMeshName: string;
  readonly ownerNodeRid: string;
  readonly ownerNodeGeneration: bigint;
}

export function encodeServiceUserSpotAuthorityPayload(
  value: ServiceUserSpotAuthorityPayload
): Buffer {
  const spot = conditional(
    SpotKind.user,
    concat(
      rid(value.spotId, 'spotId'),
      text8(value.stableType, 'stableType'),
      Buffer.of(UserSpotAuthorityState.ready)
    )
  );
  const object = conditional(AuthorityObjectKind.spot, spot);
  const body = concat(
    Buffer.of(
      value.state === 'creating'
        ? AuthorityOperation.coldActivation
        : value.state === 'closing'
          ? AuthorityOperation.close
          : AuthorityOperation.steady
    ),
    object,
    text8(value.ownerId, 'ownerId'),
    u64(value.ownerLeaseGeneration, 'ownerLeaseGeneration'),
    text8(value.ownerMeshName, 'ownerMeshName'),
    rid(value.ownerNodeRid, 'ownerNodeRid'),
    u64(value.ownerNodeGeneration, 'ownerNodeGeneration'),
    conditional32(0, Buffer.alloc(0)),
    conditional32(0, Buffer.alloc(0))
  );
  const envelope = concat(
    AUTHORITY_MAGIC,
    Buffer.of(AUTHORITY_FORMAT_VERSION),
    u16(AUTHORITY_FLAGS),
    u32(body.byteLength),
    body
  );
  return concat(envelope, u32(crc32c(envelope)));
}

export function encodeServiceInstanceAuthorityPayload(
  value: ServiceInstanceAuthorityPayload
): Buffer {
  const instanceBody = concat(text8(value.stableType, 'stableType'), rid(value.spotId, 'spotId'));
  const instance = conditional(InstanceAuthorityState[value.state], instanceBody);
  const spot = conditional(SpotKind.instance, instance);
  const object = conditional(AuthorityObjectKind.spot, spot);
  const body = concat(
    Buffer.of(
      value.state === 'coldActivating'
        ? AuthorityOperation.coldActivation
        : value.state === 'closing'
          ? AuthorityOperation.close
          : AuthorityOperation.steady
    ),
    object,
    text8(value.ownerId, 'ownerId'),
    u64(value.ownerLeaseGeneration, 'ownerLeaseGeneration'),
    text8(value.ownerMeshName, 'ownerMeshName'),
    rid(value.ownerNodeRid, 'ownerNodeRid'),
    u64(value.ownerNodeGeneration, 'ownerNodeGeneration'),
    conditional32(0, Buffer.alloc(0)),
    conditional32(0, Buffer.alloc(0))
  );
  const envelope = concat(
    AUTHORITY_MAGIC,
    Buffer.of(AUTHORITY_FORMAT_VERSION),
    u16(AUTHORITY_FLAGS),
    u32(body.byteLength),
    body
  );
  return concat(envelope, u32(crc32c(envelope)));
}

export function decodeServiceReadySpotAuthority(
  payload: Uint8Array
): ServiceReadySpotAuthority | undefined {
  const decoded = decodeSpotAuthority(payload);
  return decoded?.state === 'ready' && decoded.operationKind === AuthorityOperation.steady
    ? decoded
    : undefined;
}

export function decodeServiceClosingSpotAuthority(
  payload: Uint8Array
): ServiceReadySpotAuthority | undefined {
  const decoded = decodeSpotAuthority(payload);
  return decoded?.operationKind === AuthorityOperation.close &&
    (decoded.kind === 'user_spot' || decoded.state === 'closing')
    ? decoded
    : undefined;
}

export function decodeServiceInstanceAuthorityPayload(
  payload: Uint8Array
): ServiceDecodedInstanceAuthority | undefined {
  const decoded = decodeSpotAuthority(payload);
  if (
    decoded?.kind !== 'instance_spot' ||
    !(
      (decoded.state === 'coldActivating' &&
        decoded.operationKind === AuthorityOperation.coldActivation) ||
      (decoded.state === 'ready' && decoded.operationKind === AuthorityOperation.steady) ||
      (decoded.state === 'closing' && decoded.operationKind === AuthorityOperation.close)
    )
  ) {
    return undefined;
  }
  return {
    ...decoded,
    kind: 'instance_spot',
    state: decoded.state
  };
}

export function rewriteServiceAuthorityOwner(
  payload: Uint8Array,
  owner: ZLinkLocationOwnerToken
): Buffer | undefined {
  const decoded = decodeSpotAuthority(payload);
  if (decoded === undefined) return undefined;
  return encodeRewrittenServiceAuthority(decoded, owner, {
    meshName: decoded.ownerMeshName,
    nodeRid: decoded.ownerNodeRid,
    nodeGeneration: decoded.ownerNodeGeneration
  });
}

export function rewriteServiceAuthorityRoute(
  payload: Uint8Array,
  owner: ZLinkLocationOwnerToken,
  target: {
    readonly meshName: string;
    readonly nodeRid: string;
    readonly nodeGeneration: bigint;
  }
): Buffer | undefined {
  const decoded = decodeSpotAuthority(payload);
  return decoded === undefined
    ? undefined
    : encodeRewrittenServiceAuthority(decoded, owner, target);
}

function encodeRewrittenServiceAuthority(
  decoded: NonNullable<ReturnType<typeof decodeSpotAuthority>>,
  owner: ZLinkLocationOwnerToken,
  target: {
    readonly meshName: string;
    readonly nodeRid: string;
    readonly nodeGeneration: bigint;
  }
): Buffer | undefined {
  const common = {
    stableType: decoded.stableType,
    spotId: decoded.spotId,
    ownerId: owner.ownerId,
    ownerLeaseGeneration: owner.leaseGeneration,
    ownerMeshName: target.meshName,
    ownerNodeRid: target.nodeRid,
    ownerNodeGeneration: target.nodeGeneration
  };
  if (decoded.kind === 'user_spot') {
    const state =
      decoded.operationKind === AuthorityOperation.steady
        ? 'ready'
        : decoded.operationKind === AuthorityOperation.coldActivation
          ? 'creating'
          : decoded.operationKind === AuthorityOperation.close
            ? 'closing'
            : undefined;
    return state === undefined
      ? undefined
      : encodeServiceUserSpotAuthorityPayload({ ...common, state });
  }
  if (decoded.state === 'other') return undefined;
  return encodeServiceInstanceAuthorityPayload({
    ...common,
    state: decoded.state
  });
}

export function decodeSpotAuthority(payload: Uint8Array):
  | (ServiceReadySpotAuthority & {
      readonly state: 'coldActivating' | 'ready' | 'closing' | 'other';
      readonly operationKind: number;
    })
  | undefined {
  try {
    const reader = new AuthorityReader(payload);
    reader.expect(AUTHORITY_MAGIC);
    if (reader.u8() !== AUTHORITY_FORMAT_VERSION || reader.u16() !== AUTHORITY_FLAGS) {
      return undefined;
    }
    const bodyLength = reader.u32();
    const body = reader.takeReader(bodyLength);
    const checksumOffset = reader.offset;
    const checksum = reader.u32();
    if (!reader.done || crc32c(reader.bytes.subarray(0, checksumOffset)) !== checksum) {
      return undefined;
    }
    const operationKind = body.u8();
    const objectKind = body.u8();
    const object = body.takeReader(body.u16());
    if (!authorityOperations.includes(operationKind) || objectKind !== AuthorityObjectKind.spot)
      return undefined;
    const spotKind = object.u8();
    const spot = object.takeReader(object.u16());
    if (!object.done) return undefined;

    let kind: ServiceReadySpotAuthority['kind'];
    let state: number;
    let stableType: string;
    let spotId: string;
    if (spotKind === SpotKind.user) {
      kind = 'user_spot';
      spotId = spot.text8();
      stableType = spot.text8();
      state = spot.u8();
    } else if (spotKind === SpotKind.instance) {
      kind = 'instance_spot';
      state = spot.u8();
      const instance = spot.takeReader(spot.u16());
      stableType = instance.text8();
      spotId = instance.text8();
      if (!instance.done) return undefined;
    } else {
      return undefined;
    }
    const allowedStates =
      kind === 'instance_spot' ? instanceAuthorityStates : userSpotAuthorityStates;
    if (!spot.done || !allowedStates.includes(state)) return undefined;
    const ownerId = body.text8();
    const ownerLeaseGeneration = body.nonZeroU64();
    const ownerMeshName = body.text8();
    const ownerNodeRid = body.rid();
    const ownerNodeGeneration = body.nonZeroU64();
    // The relocation and activation recovery sections are empty in every record of this format.
    if (body.bool8() || body.u32() !== 0 || body.bool8() || body.u32() !== 0) return undefined;
    if (!body.done) return undefined;
    return {
      kind,
      state:
        kind === 'instance_spot'
          ? state === InstanceAuthorityState.coldActivating
            ? 'coldActivating'
            : state === InstanceAuthorityState.ready
              ? 'ready'
              : state === InstanceAuthorityState.closing
                ? 'closing'
                : 'other'
          : state === UserSpotAuthorityState.ready
            ? 'ready'
            : 'other',
      operationKind,
      stableType,
      spotId,
      ownerId,
      ownerLeaseGeneration,
      ownerMeshName,
      ownerNodeRid,
      ownerNodeGeneration
    };
  } catch {
    return undefined;
  }
}

function conditional(discriminator: number, body: Uint8Array): Buffer {
  return concat(Buffer.of(discriminator), u16(body.byteLength), body);
}

function conditional32(discriminator: number, body: Uint8Array): Buffer {
  return concat(Buffer.of(discriminator), u32(body.byteLength), body);
}

function text8(value: string, name: string): Buffer {
  return sized8(value, name);
}

function rid(value: string, name: string): Buffer {
  const bytes = Buffer.from(encodeRoutingIdStorageHex(value), 'hex');
  if (bytes.byteLength === 0 || bytes.byteLength > BOUNDS.ridBytes) {
    throw new RangeError(`${name} must contain 1..${BOUNDS.ridBytes} bytes.`);
  }
  return concat(Buffer.of(bytes.byteLength), bytes);
}

function sized8(value: string, name: string): Buffer {
  const bytes = Buffer.from(value);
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

function u16(value: number): Buffer {
  const result = Buffer.alloc(2);
  result.writeUInt16BE(value);
  return result;
}

function u32(value: number): Buffer {
  const result = Buffer.alloc(4);
  result.writeUInt32BE(value);
  return result;
}

function u64(value: bigint, name: string): Buffer {
  if (value <= 0n || value > UINT64_MAX) {
    throw new RangeError(`${name} must be a non-zero u64.`);
  }
  const result = Buffer.alloc(8);
  result.writeBigUInt64BE(value);
  return result;
}

function concat(...parts: readonly Uint8Array[]): Buffer {
  return Buffer.concat(parts.map((part) => Buffer.from(part)));
}

class AuthorityReader {
  readonly bytes: Buffer;
  offset = 0;

  constructor(payload: Uint8Array) {
    this.bytes = Buffer.from(payload);
  }

  get done(): boolean {
    return this.offset === this.bytes.byteLength;
  }

  expect(expected: Uint8Array): void {
    const value = this.take(expected.byteLength);
    if (!value.equals(Buffer.from(expected))) throw new Error('Authority payload magic mismatch.');
  }

  u8(): number {
    return this.take(1)[0]!;
  }

  bool8(): boolean {
    const value = this.u8();
    if (value !== 0 && value !== 1) throw new Error('Authority bool8 is invalid.');
    return value === 1;
  }

  u16(): number {
    return this.take(2).readUInt16BE(0);
  }

  u32(): number {
    return this.take(4).readUInt32BE(0);
  }

  nonZeroU64(): bigint {
    const value = this.take(8).readBigUInt64BE(0);
    if (value === 0n) throw new Error('Authority non-zero u64 is zero.');
    return value;
  }

  text8(): string {
    return this.sized8();
  }

  rid(): string {
    const length = this.u8();
    if (length === 0) throw new Error('Authority RoutingId is empty.');
    return decodeRoutingId('', this.take(length).toString('hex'));
  }

  takeReader(length: number): AuthorityReader {
    return new AuthorityReader(this.take(length));
  }

  skip(length: number): void {
    this.take(length);
  }

  private sized8(): string {
    const length = this.u8();
    if (length === 0) throw new Error('Authority text is empty.');
    const value = this.take(length);
    if (value.includes(0)) throw new Error('Authority text contains NUL.');
    return FATAL_UTF8.decode(value);
  }

  private take(length: number): Buffer {
    if (length < 0 || this.offset + length > this.bytes.byteLength) {
      throw new Error('Authority payload is truncated.');
    }
    const result = this.bytes.subarray(this.offset, this.offset + length);
    this.offset += length;
    return result;
  }
}
