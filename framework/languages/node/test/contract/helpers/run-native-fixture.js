// Keep one owner of resources even when a stop arrives during initialization.
module.exports = async function runNativeFixture(start, onMessage, close) {
  const shutdown = new AbortController();
  const stop = () => shutdown.abort();
  process.once('disconnect', stop);
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
  process.on('message', (message) => {
    if (message?.type === 'stop') stop();
    else if (ready && !shutdown.signal.aborted) void onMessage(message);
  });

  let ready = false;
  let exitCode = 0;
  try {
    const details = await start(shutdown.signal);
    if (!shutdown.signal.aborted && process.connected) {
      ready = true;
      process.send({ type: 'ready', ...details });
      await new Promise((resolve) =>
        shutdown.signal.addEventListener('abort', resolve, { once: true })
      );
    }
  } catch (error) {
    exitCode = 1;
    if (process.connected) {
      await new Promise((resolve) => {
        process.send({ type: 'fatal', message: error?.stack ?? String(error) }, resolve);
      });
    }
  } finally {
    ready = false;
    try {
      await close();
    } catch (error) {
      console.error(error);
      exitCode = 1;
    }
    process.exit(exitCode);
  }
};
