import { UINT64_BYTES, UINT64_MAX } from '@zlink-systems/stream-wire';
import { randomBytes } from 'node:crypto';
import { RUNTIME_RULES, validators, type ValidationError } from '../protocol/generated/service_wire_validator.generated';

const [operationIdMessage] = RUNTIME_RULES['durable-operation-identity-integrity'];
const validateWireOperationId: (operation: ZLinkOperationIdentity128) => ValidationError | null =
  validators[operationIdMessage];

export const OPERATION_IDENTITY_BYTES = 16;

export const ZLINK_NATIVE_CORRELATION_OPERATION_NAMESPACE = 2n;

export interface ZLinkOperationIdentity128 {
  readonly high: bigint;
  readonly low: bigint;
}

declare const operationKeyBrand: unique symbol;

/** Internal map key for the high/low 128-bit operation identity domain. */
export type ZLinkOperationIdentityKey = string & {
  readonly [operationKeyBrand]: true;
};

export function operationIdentityKey(
  operationId: ZLinkOperationIdentity128
): ZLinkOperationIdentityKey {
  validateOperationIdentity(operationId);
  return `${operationId.high.toString(16)}:${operationId.low.toString(16)}` as ZLinkOperationIdentityKey;
}

export function validateOperationIdentity(operationId: ZLinkOperationIdentity128): void {
  requireUnsigned64(operationId.high, 'operationId.high');
  requireUnsigned64(operationId.low, 'operationId.low');
  if (validateWireOperationId(operationId) !== null) {
    throw new RangeError('Operation identity must not be all zero.');
  }
}

export function createRandomOperationIdentity(
  source: (size: number) => Buffer = randomBytes
): ZLinkOperationIdentity128 {
  for (;;) {
    const bytes = source(OPERATION_IDENTITY_BYTES);
    if (bytes.length !== OPERATION_IDENTITY_BYTES) {
      throw new RangeError(
        `Operation identity entropy source must return exactly ${OPERATION_IDENTITY_BYTES} bytes.`
      );
    }
    const operationId = {
      high: bytes.readBigUInt64BE(0),
      low: bytes.readBigUInt64BE(UINT64_BYTES)
    };
    if (validateWireOperationId(operationId) === null) {
      return operationId;
    }
  }
}

function requireUnsigned64(value: bigint, name: string): void {
  if (typeof value !== 'bigint' || value < 0n || value > UINT64_MAX) {
    throw new RangeError(`${name} must be an unsigned 64-bit integer.`);
  }
}
