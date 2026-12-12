import { createHash } from 'node:crypto';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';

// Location runtime §3.4 defines the inline reference format and stores the
// request length and digest in the same authority record.
const INLINE_CREATION_PREFIX = 'inline-v1:';

export function inlineCreationContentBody(reference: string): string | undefined {
  if (!reference.startsWith(INLINE_CREATION_PREFIX)) return undefined;
  const body = reference.slice(INLINE_CREATION_PREFIX.length);
  return /[^A-Za-z0-9_-]/.test(body) || body.length % 4 === 1 ? undefined : body;
}

export function encodeLocationCreationContent(payload: Uint8Array): string {
  return `${INLINE_CREATION_PREFIX}${Buffer.from(payload).toString('base64url')}`;
}

// Decodes the reference and verifies it against the same record's
// requestEncodedSize and requestSha256. A reference outside the specified form,
// a length mismatch or a digest mismatch all throw, and the caller must record
// the creation as failed without running the factory.
export function decodeLocationCreationContent(
  reference: string,
  expectedSha256: Uint8Array,
  expectedEncodedSize: bigint
): Buffer {
  const body = inlineCreationContentBody(reference);
  if (body === undefined) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RequestFailed,
      'Creation content reference is not in the inline-v1 form.'
    );
  }
  const payload = Buffer.from(body, 'base64url');
  if (BigInt(payload.byteLength) !== expectedEncodedSize) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RequestFailed,
      'Creation content encoded size does not match its Pending reservation.'
    );
  }
  if (!createHash('sha256').update(payload).digest().equals(Buffer.from(expectedSha256))) {
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.RequestFailed,
      'Creation content SHA-256 does not match its Pending reservation.'
    );
  }
  return payload;
}
