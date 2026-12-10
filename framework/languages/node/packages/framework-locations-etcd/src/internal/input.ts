import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import type { ZLinkStoreKey } from '@zlink-systems/framework';

const requireFramework = createRequire(__filename);
export const bounds = requireFramework(
  join(dirname(requireFramework.resolve('@zlink-systems/framework')), 'internal')
) as typeof import('../../../framework/src/internal');

export function key(value: ZLinkStoreKey): Buffer {
  bounds.storeKeySize(value.value);
  return Buffer.from(value.value);
}
