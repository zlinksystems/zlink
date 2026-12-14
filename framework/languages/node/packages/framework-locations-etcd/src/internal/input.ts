import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import type { ZLinkStoreKey, ZLinkStoreScanRequest } from '@zlink-systems/framework';

const requireFramework = createRequire(__filename);
export const bounds = requireFramework(
  join(dirname(requireFramework.resolve('@zlink-systems/framework')), 'internal')
) as typeof import('../../../framework/src/internal');

export function text(value: string, minimum: number, maximum: number): string {
  try {
    bounds.storeTextSize(value, minimum, maximum, false);
  } catch (error) {
    if (error instanceof TypeError) throw new TypeError('Store input must be a string');
    throw new RangeError('Store input exceeds its UTF-8 bound');
  }
  return value;
}
export function key(value: ZLinkStoreKey): Buffer {
  return Buffer.from(text(value.value, 1, bounds.ZLINK_PROVIDER_MAX_KEY_BYTES));
}
export function validateScan(request: ZLinkStoreScanRequest): void {
  try {
    bounds.validateStoreScanRequest(request, undefined, false);
  } catch (error) {
    if (error instanceof TypeError) throw error;
    if (
      request.limit < 1 ||
      request.limit > bounds.ZLINK_PROVIDER_MAX_PAGE_SIZE ||
      !Number.isSafeInteger(request.limit)
    )
      throw new RangeError('Invalid Store page limit');
    throw new RangeError('Store input exceeds its UTF-8 bound');
  }
}
