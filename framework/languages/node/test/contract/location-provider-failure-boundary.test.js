const assert = require('node:assert/strict');
const test = require('node:test');
const {
  ZLinkFrameworkException,
  ZLinkFrameworkErrorKind,
  ZLinkLocationStoreRepository
} = require('../../packages/framework/dist/internal');
const {
  ZLinkProviderRelocationRepository
} = require('../../packages/framework/dist/runtime/locations/relocation-blob');

const { ZLinkRedisRelocationStore } = require('../../packages/framework-locations-redis/dist');

const {
  isIndeterminateLocationStoreFailure
} = require('../../packages/framework/dist/runtime/locations/location-store-failure');

const reference = { value: 'blob' };

async function rejectsAtStoreBoundary(error, signal, providerFailure, locationRejection) {
  assert.equal(isIndeterminateLocationStoreFailure(error, signal), providerFailure);
  const provider = {
    async read() {
      throw error;
    }
  };
  const operations = [];
  const metrics = { recordLocationStoreError: (operation) => operations.push(operation) };
  const isOriginal = (failure) => Object.is(failure, error);
  const location = new ZLinkLocationStoreRepository(provider, undefined, metrics);
  await assert.rejects(location.readOwnerLease('owner', signal), locationRejection ?? isOriginal);
  const relocation = new ZLinkProviderRelocationRepository(provider, metrics);
  await assert.rejects(
    relocation.read(reference, signal),
    providerFailure ? (failure) => isIndeterminateLocationStoreFailure(failure, signal) : isOriginal
  );
  assert.deepEqual(
    operations,
    providerFailure ? [...(locationRejection ? ['read'] : []), 'relocation_get'] : []
  );
}

// Node Location Maintenance §3 defines the rejection boundary of both Store SPIs.
test('Store SPI TypeError propagates as an argument error', () =>
  rejectsAtStoreBoundary(new TypeError('input'), undefined, false));

test('Store SPI RangeError propagates as an argument error', () =>
  rejectsAtStoreBoundary(new RangeError('input'), undefined, false));

const isUnavailable = (failure) => failure.kind === ZLinkFrameworkErrorKind.Unavailable;

test('Store SPI AbortError without caller cancellation is a provider failure', async () => {
  const error = new DOMException('provider aborted', 'AbortError');
  await rejectsAtStoreBoundary(error, undefined, true, isUnavailable);
  await rejectsAtStoreBoundary(error, new AbortController().signal, true, isUnavailable);
});

test('Store SPI AbortError distinct from an aborted caller signal is a provider failure', () => {
  const error = new DOMException('provider aborted', 'AbortError');
  return rejectsAtStoreBoundary(error, AbortSignal.abort(), true, isUnavailable);
});

test('Store SPI reason identity propagates pre-cancellation without counting it', () => {
  const signal = AbortSignal.abort(
    new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, 'caller cancelled')
  );
  return rejectsAtStoreBoundary(signal.reason, signal, false);
});

test('Store SPI other errors are provider failures', async () => {
  const transportError = new Error('transport');
  await rejectsAtStoreBoundary(transportError, AbortSignal.abort('cancelled'), true, isUnavailable);
  await rejectsAtStoreBoundary(
    new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DataLost, 'provider payload'),
    undefined,
    true
  );
  for (const response of [null, [true]]) {
    const store = new ZLinkRedisRelocationStore({
      keyPrefix: 'spi-failure-boundary',
      client: { isReady: true, sendCommand: async () => response }
    });
    try {
      await assert.rejects(store.read(reference), isIndeterminateLocationStoreFailure);
    } finally {
      await store.dispose();
    }
  }
});
