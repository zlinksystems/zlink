'use strict';

const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const net = require('node:net');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');
const { readSourceText } = require('./helpers/source-text');

const source = readSourceText(path.join(__dirname, '../../samples/run-sample.mjs'));

function declaration(start, end) {
  const begin = source.indexOf(start);
  const finish = source.indexOf(end, begin);
  assert.ok(begin >= 0 && finish > begin, start);
  return source.slice(begin, finish);
}

test('container provisioning reports its own timeout and leaves readiness unchanged', () => {
  const seconds = Number(readSourceText(path.join(__dirname, '../../../../../scripts/container-setup-seconds')));
  const scope = vm.createContext({
    platformCommand: (executable, args) => ({ executable, args }),
    spawnSync(executable, args, options) {
      if (args[0] === 'inspect') {
        assert.equal(options.timeout, 10_000);
        return { status: 0, stdout: 'ready' };
      }
      assert.equal(options.timeout, seconds * 1000);
      return { error: { code: 'ETIMEDOUT' } };
    }
  });
  vm.runInContext(
    declaration('const containerSetupSeconds', 'const processExitPollIntervalMs') +
      declaration('function command(', 'function platformCommand('),
    scope
  );
  for (const operation of ['create', 'start']) {
    assert.throws(() => scope.command('docker', [operation]), {
      message: `Container ${operation} did not finish within ${seconds} seconds (exit=124)`
    });
  }
  assert.equal(scope.command('docker', ['inspect']), 'ready');
});

test('a timed out create removes the Redis ID published after the first inspection', async () => {
  const calls = [];
  const id = 'a'.repeat(64);
  const scope = vm.createContext({
    process: { pid: 1 }, runnerOptions: {}, redisPortRange: {}, redisContainer: undefined,
    assertRunning() {},
    reserveLeasedPort: async () => 28000, releasePortLease() {}, sleep: async () => {},
    platformCommand: (executable, args) => ({ executable, args }),
    spawnSync(executable, args) {
      calls.push(args);
      if (args[0] === 'create') return { error: { code: 'ETIMEDOUT' } };
      if (calls.length === 2) return { status: 1 };
      return { status: 0, stdout: id };
    }
  });
  vm.runInContext(
    declaration('const containerSetupSeconds', 'const processExitPollIntervalMs') +
      declaration('async function startRedis(', 'async function waitRedisReady(') +
      declaration('function isMissingContainerError(', 'function parseRunnerOptions(') +
      declaration('function command(', 'function platformCommand('),
    scope
  );
  await assert.rejects(scope.startRedis(), /Container create did not finish/);
  assert.deepEqual(calls.map(args => args[0]), ['create', 'inspect', 'inspect', 'rm']);
  assert.equal(calls[3].at(-1), id);
});

/** Runs the runner's own readiness check for a Redis whose log already reports readiness. */
function waitRedisReady(port, dockerCommandTimeoutMs = 10_000) {
  const scope = vm.createContext({
    net,
    setTimeout,
    clearTimeout,
    dockerCommandTimeoutMs,
    assertRunning() {},
    spawn() {
      const logs = Object.assign(new EventEmitter(), {
        stdout: new EventEmitter(),
        stderr: new EventEmitter(),
        kill() {}
      });
      setImmediate(() => logs.stdout.emit('data', '1:M * Ready to accept connections tcp\n'));
      return logs;
    }
  });
  vm.runInContext(
    declaration('async function waitRedisReady(', 'function removeRedisAttempt(') +
      declaration('function sleep(', '\n}') +
      '\n}',
    scope
  );
  return scope.waitRedisReady('container', port);
}

function listen(t, port, onConnection) {
  const server = net.createServer(onConnection);
  t.after(() => server.close());
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', () => resolve(server.address().port));
  });
}

async function closedPort() {
  const server = net.createServer();
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

const pong = (socket) => socket.on('error', () => {}).once('data', () => socket.write('+PONG\r\n'));

test('the sample runner waits until the Redis port accepts connections', async (t) => {
  const port = await closedPort();
  const ready = waitRedisReady(port);
  const opened = new Promise((resolve) => setTimeout(resolve, 500)).then(() =>
    listen(t, port, pong)
  );
  await Promise.all([ready, opened]);
});

test('the sample runner connects again after the Redis port drops a connection', async (t) => {
  let connections = 0;
  const port = await listen(t, 0, (socket) => {
    connections += 1;
    if (connections < 3) socket.on('error', () => {}).destroy();
    else pong(socket);
  });
  await waitRedisReady(port);
  assert.equal(connections, 3);
});

test('the sample runner reports a wrong PING reply without connecting again', async (t) => {
  let connections = 0;
  const port = await listen(t, 0, (socket) => {
    connections += 1;
    socket.on('error', () => {}).once('data', () => socket.write('-ERR not Redis\r\n'));
  });
  await assert.rejects(waitRedisReady(port), { message: /returned an invalid PING response/ });
  assert.equal(connections, 1);
});

test('the sample runner stops waiting for the Redis port at its Docker deadline', async () => {
  await assert.rejects(waitRedisReady(await closedPort(), 300), {
    message: /did not answer PING on 127\.0\.0\.1:/
  });
});
