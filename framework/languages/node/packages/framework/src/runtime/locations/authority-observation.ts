export async function waitForAuthorityChange(signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(finish, 10);
    const abort = () => finish(signal?.reason ?? new Error('Authority observation was aborted.'));
    function finish(error?: unknown) {
      clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      error === undefined ? resolve() : reject(error);
    }
    signal?.addEventListener('abort', abort, { once: true });
    if (signal?.aborted === true) abort();
  });
}
