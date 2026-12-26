import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  type ZLinkLocationStore,
  type ZLinkStoreReadResult,
  type ZLinkStoreWriteRequest
} from '../../contracts';
import { ZLinkConfigurationException } from '../../contracts/Configuration/ConfigurationException';
import { storeKey } from './in-memory-provider-location-store';
import { isCurrentStoreId, storeIdCondition, type ZLinkStoreId } from './store-id';

const FORMAT_KEY = storeKey('zlink:v12:format');
export const GENERATION_FLOOR_KEY = storeKey('zlink:v12:generation-floor');
const SINGLE_STORE = Buffer.from('single-store');
// Framework 0.36 and earlier wrote this marker.
const EARLIER_VERSION = Buffer.from('converted');
const EARLIER_VERSION_ERROR =
  'The Location Store was used by Framework 0.36 or earlier. Stop every server, empty the store, and start again.';

/** The namespace no longer holds the Store ID that this format check started with. */
export class ZLinkStoreChangedError extends Error {
  constructor() {
    super('The Location Store changed during its format check.');
    this.name = 'ZLinkStoreChangedError';
  }
}

/** Checks an existing format marker before identifying the Store so nothing is written on refusal. */
export async function validateStoreFormatMarker(
  provider: ZLinkLocationStore,
  signal?: AbortSignal
): Promise<void> {
  const marker = await provider.read(FORMAT_KEY, signal);
  hasCurrentFormat(marker);
}

/**
 * The table of Store §8.2, the only place that reads the format value. True for the current
 * format and false when the Store has none yet. Any other value stops startup before writing.
 */
function hasCurrentFormat(marker: ZLinkStoreReadResult): boolean {
  if (marker.kind === 'missing') return false;
  const bytes = marker.value.bytes;
  if (SINGLE_STORE.equals(bytes)) return true;
  throw new ZLinkConfigurationException(
    EARLIER_VERSION.equals(bytes)
      ? EARLIER_VERSION_ERROR
      : 'The Location Store format is unrecognized.'
  );
}

/** Decides and initializes the Location Store format marker before any other write (Store §8.2). */
export class ZLinkLocationStoreFormat {
  private writeFailed = false;

  constructor(
    private readonly provider: ZLinkLocationStore,
    private readonly storeId: ZLinkStoreId,
    private readonly signal?: AbortSignal
  ) {}

  async initialize(): Promise<void> {
    for (;;) {
      this.signal?.throwIfAborted();
      const marker = await this.provider.read(FORMAT_KEY, this.signal);
      if (hasCurrentFormat(marker)) return;

      this.signal?.throwIfAborted();
      const request: ZLinkStoreWriteRequest = {
        conditions: [{ kind: 'missing', key: FORMAT_KEY }, storeIdCondition(this.storeId)],
        mutations: [{ kind: 'put', key: FORMAT_KEY, bytes: SINGLE_STORE }]
      };
      try {
        const result = await this.provider.write(request, this.signal);
        if (result.kind === 'applied') return;
        if (result.kind === 'corrupt') {
          throw new ZLinkConfigurationException('The Location Store rejected the format marker.');
        }
      } catch (error) {
        this.signal?.throwIfAborted();
        if (
          !(
            error instanceof ZLinkFrameworkException &&
            error.kind === ZLinkFrameworkErrorKind.Unavailable
          ) ||
          this.writeFailed
        ) {
          throw error;
        }
        this.writeFailed = true;
      }

      // After a conflict or the first lost response, confirm the Store ID before re-reading format.
      this.signal?.throwIfAborted();
      if (!(await isCurrentStoreId(this.provider, this.storeId, this.signal))) {
        throw new ZLinkStoreChangedError();
      }
    }
  }
}
