'use strict';

const { spawn } = require('node:child_process');
const { accessSync, constants, mkdtempSync, rmSync, statSync } = require('node:fs');
const { createServer } = require('node:net');
const { homedir, tmpdir } = require('node:os');
const { delimiter, join, resolve } = require('node:path');
const { createClient } = require('redis');

//  ZLINK_REDIS_TEST_ENDPOINT (host:port) selects the shared test Redis, in
//  every language. When it is set, an unreachable Redis fails the test; without
//  it a run tries 127.0.0.1:6379 and skips when nothing answers (#4542).
const providedEndpoint = process.env.ZLINK_REDIS_TEST_ENDPOINT;
const testRedisUrl = `redis://${providedEndpoint ?? '127.0.0.1:6379'}`;

async function connectRedis(url) {
  const client = createClient({ url, socket: { reconnectStrategy: false } });
  client.on('error', () => {});
  try {
    await client.connect();
    await client.ping();
    return client;
  } catch (error) {
    if (client.isOpen) client.disconnect();
    throw error;
  }
}

async function connectTestRedis(t) {
  try {
    return await connectRedis(testRedisUrl);
  } catch (error) {
    if (providedEndpoint !== undefined) {
      throw new Error(`ZLINK_REDIS_TEST_ENDPOINT is set but Redis is unreachable at ${testRedisUrl}`, {
        cause: error
      });
    }
    t.skip(`Redis is unavailable at ${testRedisUrl}: ${error.message}`);
    return undefined;
  }
}

function redisServerExecutable() {
  const name = process.platform === 'win32' ? 'redis-server.exe' : 'redis-server';
  const directories = [
    ...(process.env.PATH ?? '').split(delimiter).filter(Boolean),
    join(homedir(), '.local', 'bin')
  ];
  for (const directory of directories) {
    const candidate = resolve(directory, name);
    try {
      accessSync(candidate, constants.X_OK);
      if (statSync(candidate).isFile()) return candidate;
    } catch (error) {
      if (error.code !== 'ENOENT' && error.code !== 'ENOTDIR' && error.code !== 'EACCES')
        throw error;
    }
  }
  throw new Error(`Install ${name} on PATH or in ~/.local/bin to run isolated Redis tests.`);
}

function freeLoopbackPort() {
  return new Promise((resolvePort, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close((error) => {
        if (error) reject(error);
        else resolvePort(port);
      });
    });
  });
}

async function startIsolatedRedis() {
  const executable = redisServerExecutable();
  const port = await freeLoopbackPort();
  const endpoint = `127.0.0.1:${port}`;
  const url = `redis://${endpoint}`;
  const directory = mkdtempSync(join(tmpdir(), 'zlink-test-redis-'));
  let child;
  let closed;
  let output = '';
  let startupTimer;
  async function stop() {
    try {
      if (child === undefined) return;
      child.kill();
      const force = setTimeout(() => child.kill('SIGKILL'), 2_000);
      try {
        await closed;
      } finally {
        clearTimeout(force);
      }
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }

  try {
    child = spawn(executable, [
      '--bind', '127.0.0.1', '--port', String(port), '--save', '', '--appendonly', 'no',
      '--dir', directory
    ], { stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true });
    closed = new Promise((resolveClose) => child.once('close', resolveClose));
    child.stderr.setEncoding('utf8').on('data', (chunk) => { output += chunk; });
    await new Promise((ready, reject) => {
      // A PING alone could reach a different server if it claimed the port first.
      child.stdout.setEncoding('utf8').on('data', (chunk) => {
        output += chunk;
        if (output.includes('Ready to accept connections')) ready();
      });
      child.once('error', reject);
      child.once('close', (code, signal) =>
        reject(new Error(`redis-server exited (code=${code}, signal=${signal})`))
      );
      startupTimer = setTimeout(() => reject(new Error('redis-server startup timed out')), 5_000);
    });
    return { endpoint, url, connect: () => connectRedis(url), stop };
  } catch (error) {
    await stop();
    throw new Error(
      `Cannot start isolated Redis at ${endpoint} using ${executable}\n${output}`,
      { cause: error }
    );
  } finally {
    clearTimeout(startupTimer);
  }
}

module.exports = { testRedisUrl, connectTestRedis, startIsolatedRedis };
