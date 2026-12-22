async function waitForClientServerTargets(runtime, channelName, expectedCount) {
  while (runtime.snapshot(channelName).readyTargetCount !== expectedCount) {
    await new Promise(resolve => setImmediate(resolve));
  }
}

async function waitForClientServerStatus(runtime, channelName, predicate, timeoutMs = 5_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const status = runtime.snapshot(channelName);
    if (predicate(status)) {
      return status;
    }
    await new Promise(resolve => setImmediate(resolve));
  }
  const last = runtime.snapshot(channelName);
  throw new Error(
    `Timed out waiting for ClientServer status on '${channelName}' (last=${JSON.stringify(last, (_, value) => (typeof value === 'bigint' ? value.toString() : value))}).`
  );
}

module.exports = { waitForClientServerTargets, waitForClientServerStatus };
