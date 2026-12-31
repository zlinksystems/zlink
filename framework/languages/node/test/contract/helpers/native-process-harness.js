const { fork } = require('node:child_process');
const path = require('node:path');

module.exports = function nativeProcessHarness(fixture) {
  function startChild(children, options) {
    const child = forkFixture(
      children,
      {
        ZLINK_TEST_ROLE: options.role,
        ...(options.spotId === undefined ? {} : { ZLINK_TEST_SPOT: options.spotId }),
        ...(options.nextRoutingId === undefined
          ? {}
          : { ZLINK_TEST_NEXT_ROUTING_ID: options.nextRoutingId }),
        ...(options.flowDirectory === undefined
          ? {}
          : { ZLINK_NODE_BOOTSTRAP_FLOW_DIR: options.flowDirectory }),
        ...(options.port === undefined ? {} : { ZLINK_TEST_PORT: String(options.port) }),
        ZLINK_TEST_MESH: options.meshName,
        ZLINK_TEST_ENDPOINT: options.endpoint,
        ZLINK_TEST_ROUTING_ID: options.routingId,
        ZLINK_TEST_TARGET_ROUTING_ID: options.targetRoutingId,
        ZLINK_TEST_REDIS_PREFIX: options.keyPrefix,
        ...(options.redisEndpoint === undefined
          ? {}
          : { ZLINK_REDIS_TEST_ENDPOINT: options.redisEndpoint }),
        ...(options.targetEndpoint === undefined
          ? {}
          : { ZLINK_TEST_TARGET_ENDPOINT: options.targetEndpoint }),
        ...(options.pauseFirstClose === true ? { ZLINK_TEST_PAUSE_FIRST_CLOSE: '1' } : {})
      },
      options.signal
    );
    let nextId = 1;
    const pending = new Map();
    const queuedEvents = new Map();
    const eventWaiters = new Map();
    const ready = new Promise((resolve, reject) => {
      child.on('message', (message) => {
        if (message?.type === 'ready') {
          resolve(message);
        } else if (message?.type === 'fatal') {
          reject(new Error(message.message));
        }
      });
      child.on('error', reject);
      child.once('close', (code, signal) => {
        reject(
          new Error(
            `${options.role} exited before ready: code=${code} signal=${signal}\n${child.logTail()}`
          )
        );
      });
    });
    child.on('message', (message) => {
      if (
        typeof message?.type === 'string' &&
        message.type !== 'result' &&
        message.type !== 'error' &&
        message.type !== 'ready' &&
        message.type !== 'fatal'
      ) {
        const waiter = eventWaiters.get(message.type);
        if (waiter !== undefined) {
          eventWaiters.delete(message.type);
          waiter(message);
        } else {
          const queue = queuedEvents.get(message.type) ?? [];
          queue.push(message);
          queuedEvents.set(message.type, queue);
        }
      }
      if ((message?.type !== 'result' && message?.type !== 'error') || !pending.has(message.id)) {
        return;
      }
      const operation = pending.get(message.id);
      pending.delete(message.id);
      if (message.type === 'error') {
        operation.reject(new Error(message.message));
      } else {
        operation.resolve(message.value);
      }
    });
    child.once('exit', (code, signal) => {
      const failure = new Error(
        `${options.role} exited: code=${code} signal=${signal}\n${child.logTail()}`
      );
      for (const operation of pending.values()) operation.reject(failure);
      pending.clear();
    });
    return {
      child,
      ready,
      command(action) {
        const id = nextId++;
        return new Promise((resolve, reject) => {
          const timeout = setTimeout(() => {
            pending.delete(id);
            reject(new Error(`${options.role} command '${action}' timed out.`));
          }, 35_000);
          pending.set(id, {
            resolve(value) {
              clearTimeout(timeout);
              resolve(value);
            },
            reject(error) {
              clearTimeout(timeout);
              reject(error);
            }
          });
          child.send({ id, action }, (error) => {
            if (error === null) return;
            const operation = pending.get(id);
            pending.delete(id);
            operation?.reject(error);
          });
        });
      },
      waitForEvent(type) {
        const queue = queuedEvents.get(type);
        if (queue !== undefined && queue.length > 0) {
          return Promise.resolve(queue.shift());
        }
        return new Promise((resolve, reject) => {
          const timeout = setTimeout(() => {
            eventWaiters.delete(type);
            reject(new Error(`${options.role} event '${type}' timed out.`));
          }, 10_000);
          eventWaiters.set(type, (message) => {
            clearTimeout(timeout);
            resolve(message);
          });
        });
      }
    };
  }

  async function deletePrefix(redis, prefix) {
    const keys = [];
    for await (const key of redis.scanIterator({
      MATCH: `${prefix}*`,
      COUNT: 100
    })) {
      keys.push(...(Array.isArray(key) ? key : [key]));
    }
    if (keys.length > 0) await redis.del(keys);
  }

  // Nest shutdown can use the 30s host control deadline. Allow another 5s for disposal and exit.
  const shutdownTimeoutMs = 35_000;

  function forkFixture(children, env, signal) {
    const child = fork(fixture, [], {
      signal,
      killSignal: 'SIGKILL',
      cwd: path.resolve(__dirname, '../../..'),
      env: { ...process.env, ...env },
      stdio: ['ignore', 'ignore', 'pipe', 'ipc']
    });
    children.push(child);
    child.on('message', (message) => {
      if (message?.type === 'fatal') child.startupError = message.message;
    });
    let stderr = '';
    child.stderr.setEncoding('utf8');
    child.stderr.on('data', (chunk) => {
      stderr = (stderr + chunk).slice(-4096);
    });
    child.logTail = () => stderr;
    return child;
  }

  async function stopChildren(children) {
    const results = await Promise.allSettled(children.map(stopChild));
    const failures = results.filter((result) => result.status === 'rejected');
    if (failures.length)
      throw new Error(failures.map((result) => result.reason.message).join('\n'));
  }

  async function stopChild(child) {
    if (child.pid === undefined || child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise((resolve) => child.once('exit', () => resolve(false)));
    if (child.connected) child.send({ type: 'stop' }, () => {});
    else child.kill('SIGTERM');
    let timer;
    const timeout = new Promise((resolve) => {
      timer = setTimeout(() => resolve(true), shutdownTimeoutMs);
    });
    try {
      if (await Promise.race([exited, timeout])) {
        child.kill('SIGKILL');
        // Reap before removing shared state, but bound this wait even if the OS cannot kill it.
        await Promise.race([
          exited,
          new Promise((resolve) => {
            timer = setTimeout(resolve, 1000);
          })
        ]);
        const detail = `Fixture PID ${child.pid} did not exit within ${shutdownTimeoutMs}ms.\n${child.logTail()}`;
        throw new Error([child.startupError, detail].filter(Boolean).join('\n'));
      }
    } finally {
      clearTimeout(timer);
    }
  }

  return { startChild, stopChildren, deletePrefix };
};
