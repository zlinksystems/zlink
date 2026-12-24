'use strict';

/**
 * Moves the Store time of `store` later by `elapsedMs()`, without waiting. A lease still ends its
 * TTL after its last write, so `writtenAt` is shared by the wrappers of one Store.
 */
function laterStore(store, elapsedMs, writtenAt = new Map()) {
  const shift = (time, milliseconds) => new Date(time.getTime() + milliseconds);
  const later = (key, value) => ({
    ...value,
    storeNow: shift(value.storeNow, elapsedMs()),
    ...(value.expiresAt === undefined
      ? {}
      : { expiresAt: shift(value.expiresAt, writtenAt.get(key.value) ?? 0) })
  });
  return {
    async read(key, signal) {
      const result = await store.read(key, signal);
      return result.kind === 'missing'
        ? { ...result, storeNow: shift(result.storeNow, elapsedMs()) }
        : { ...result, value: later(key, result.value) };
    },
    async write(request, signal) {
      const elapsed = elapsedMs();
      const result = await store.write(request, signal);
      if (result.kind === 'applied')
        for (const { key } of request.mutations) writtenAt.set(key.value, elapsed);
      return { ...result, storeNow: shift(result.storeNow, elapsed) };
    },
    async scan(request, signal) {
      const result = await store.scan(request, signal);
      if (result.kind === 'expired') return result;
      return {
        ...result,
        value: {
          ...result.value,
          items: result.value.items.map(({ key, value }) => ({ key, value: later(key, value) })),
          storeNow: shift(result.value.storeNow, elapsedMs())
        }
      };
    },
    dispose: () => store.dispose?.()
  };
}

module.exports = { laterStore };
