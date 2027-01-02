import type { ZLinkStoreKey, ZLinkStoreVersion } from '../../contracts';

export const PROVIDER_STORAGE_NAMESPACE_PREFIX = 'zlink:v11:';

export function storeKey(value: string): ZLinkStoreKey {
  return { value } as ZLinkStoreKey;
}

export function storeVersion(value: string): ZLinkStoreVersion {
  return { value } as ZLinkStoreVersion;
}
