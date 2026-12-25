import { randomBytes } from 'node:crypto';
import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  type ZLinkLocationStore,
  type ZLinkStoreCondition
} from '../../contracts';
import { storeKey } from './in-memory-provider-location-store';

/** The durable Store ID of one Location Store namespace (Location Store §8.1). */
const STORE_ID_KEY = storeKey('store-id');
const STORE_ID_BYTES = 16;

export type ZLinkStoreId = Uint8Array;

/** Binds a batch to the namespace. A Store built again can issue the same version. */
export function storeIdCondition(id: ZLinkStoreId): ZLinkStoreCondition {
  return { kind: 'value', key: STORE_ID_KEY, expected: id };
}

export async function readStoreId(
  provider: ZLinkLocationStore,
  signal?: AbortSignal
): Promise<ZLinkStoreId | undefined> {
  const read = await provider.read(STORE_ID_KEY, signal);
  if (read.kind === 'missing') return undefined;
  if (read.value.bytes.byteLength !== STORE_ID_BYTES) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.DataLost,
      `Unreadable Location Store ID, Store key=${STORE_ID_KEY.value}.`
    );
  }
  return read.value.bytes;
}

/** Only a process that remembers no Store ID may call this (Location runtime §5.1). */
export async function readOrCreateStoreId(
  provider: ZLinkLocationStore,
  signal?: AbortSignal
): Promise<ZLinkStoreId> {
  const known = await readStoreId(provider, signal);
  if (known !== undefined) return known;
  let failure: unknown;
  try {
    await provider.write(
      {
        conditions: [{ kind: 'missing', key: STORE_ID_KEY }],
        mutations: [{ kind: 'put', key: STORE_ID_KEY, bytes: randomBytes(STORE_ID_BYTES) }]
      },
      signal
    );
  } catch (error) {
    signal?.throwIfAborted();
    failure = error;
  }
  // The stored value decides whether this write, another host or a lost reply won.
  const stored = await readStoreId(provider, signal);
  if (stored !== undefined) return stored;
  throw (
    failure ??
    new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.Unavailable,
      'The Location Store did not keep the created Store ID.'
    )
  );
}

/** False when the namespace holds another Store ID or none. */
export async function isCurrentStoreId(
  provider: ZLinkLocationStore,
  remembered: ZLinkStoreId,
  signal?: AbortSignal
): Promise<boolean> {
  const current = await readStoreId(provider, signal);
  return current !== undefined && Buffer.from(current).equals(remembered);
}
