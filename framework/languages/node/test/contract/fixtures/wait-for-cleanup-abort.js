function waitForCleanupAbort(signal) {
  signal.throwIfAborted();
  return new Promise((_, reject) => {
    signal.addEventListener('abort', () => reject(signal.reason), { once: true });
  });
}

module.exports = { waitForCleanupAbort };
