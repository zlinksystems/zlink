import { createRequire } from 'node:module';
import path from 'node:path';

const requireFramework = createRequire(__filename);
const frameworkEntry = requireFramework.resolve('@zlink-systems/framework');
const internal = requireFramework(
  path.join(path.dirname(frameworkEntry), 'internal')
) as typeof import('../../framework/src/internal');

export const {
  MAX_TIME_MS,
  STORE_COUNTER_MAX,
  STORE_COUNTER_MAX_BYTES,
  validateStoreWriteRequest,
  ZLINK_PROVIDER_ENCODED_SCAN_ITEM_OVERHEAD_BYTES,
  ZLINK_PROVIDER_MAX_ENCODED_PAGE_BYTES,
  roundStoreRetentionMs,
  validateBlobReference,
  storeKeySize,
  validateStoreScanRequest,
  ZLINK_RELOCATION_MAX_ENCODED_BLOB_BYTES
} = internal;
