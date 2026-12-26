/* SPDX-License-Identifier: Elastic-2.0 */

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync, spawn, spawnSync } = require('node:child_process');

const repo = path.resolve(__dirname, '../../../..');
const logs = process.env.ZLINK_NODE_WIRE_LOG_DIR ?? os.tmpdir();
const runDir = fs.mkdtempSync(path.join(logs, 'node-java-stateful-'));
const hostChildren = [];
let clockChild;
let etcdContainer;
let cleanupPromise;
let fatalError;
const fatalListeners = new Set();

function reportFatal(error) {
  if (fatalError) return;
  fatalError = error instanceof Error ? error : new Error(String(error));
  for (const listener of fatalListeners) {
    listener(fatalError);
  }
  fatalListeners.clear();
}

function start(command, args, name, env = process.env) {
  const output = fs.openSync(path.join(runDir, `${name}.log`), 'w');
  const child = spawn(command, args, { cwd: repo, env, stdio: ['ignore', output, output] });
  fs.closeSync(output);
  child.on('error', (error) => {
    reportFatal(new Error(`Failed to start ${name} (${command}): ${error.message}`));
  });
  return child;
}

async function waitForHealth(endpoint, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`${endpoint}/health`, {
        signal: AbortSignal.timeout(1_000)
      });
      if (response.ok) return;
    } catch {
      // etcd may still be binding its client listener.
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  throw new Error(`etcd did not become healthy at ${endpoint} within ${timeoutMs}ms`);
}

async function waitForClockReady(child, logFile, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fatalError) throw fatalError;
    if (/^READY$/m.test(fs.readFileSync(logFile, 'utf8'))) return;
    if (child.exitCode !== null || child.signalCode !== null) {
      throw new Error(
        `etcd clock exited early (${child.exitCode ?? child.signalCode}):\n${fs.readFileSync(logFile, 'utf8')}`
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(
    `etcd clock did not report READY within ${timeoutMs}ms:\n${fs.readFileSync(logFile, 'utf8')}`
  );
}

async function startEtcd(namespace) {
  const { image } = JSON.parse(
    fs.readFileSync(path.join(repo, 'scripts/etcd/etcd-version.json'), 'utf8')
  );
  assert.ok(image, 'scripts/etcd/etcd-version.json must define image');
  // Assign before docker run so cleanup also removes a container that failed to start.
  etcdContainer = `zlink-node-java-etcd-${process.pid}-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
  execFileSync(
    'docker',
    [
      'run',
      '-d',
      '--name',
      etcdContainer,
      '-p',
      '127.0.0.1::2379',
      image,
      'etcd',
      '--data-dir=/tmp/etcd-data',
      '--listen-client-urls=http://0.0.0.0:2379',
      '--advertise-client-urls=http://127.0.0.1:2379',
      '--max-txn-ops=4096',
      '--max-request-bytes=16777216'
    ],
    { cwd: repo, stdio: ['ignore', 'pipe', 'pipe'] }
  );
  const mapped = execFileSync('docker', ['port', etcdContainer, '2379/tcp'], {
    encoding: 'utf8'
  })
    .trim()
    .split(/\r?\n/)[0];
  const port = mapped.match(/:([1-9]\d*)$/)?.[1];
  assert.ok(port, `Could not determine etcd host port from "${mapped}"`);
  const endpoint = `http://127.0.0.1:${port}`;
  await waitForHealth(endpoint);

  const clockScript = path.join(repo, '.github/actions/test-etcd/clock.mjs');
  const clockLog = path.join(runDir, 'etcd-clock.log');
  fs.writeFileSync(clockLog, '');
  clockChild = start(process.execPath, [clockScript, endpoint, namespace], 'etcd-clock');
  await waitForClockReady(clockChild, clockLog);
  return endpoint;
}

async function stopChild(child) {
  if (!child || !child.pid || child.exitCode !== null || child.signalCode !== null) return;
  await new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {
        // Process may already have exited.
      }
      done();
    }, 5_000);
    child.once('exit', done);
    child.once('error', done);
    try {
      child.kill('SIGTERM');
    } catch {
      done();
    }
  });
}

async function line(file, marker, timeoutMs = 90_000) {
  if (fatalError) throw fatalError;
  await new Promise((resolve, reject) => {
    const finish = (fn, value) => {
      clearTimeout(deadline);
      fs.unwatchFile(file, changed);
      fatalListeners.delete(onFatal);
      fn(value);
    };
    const onFatal = (error) => finish(reject, error);
    const changed = () => {
      if (fs.readFileSync(file, 'utf8').includes('user-spot-join-failed|')) {
        finish(reject, new Error(fs.readFileSync(file, 'utf8')));
        return;
      }
      if (!fs.readFileSync(file, 'utf8').includes(marker)) return;
      finish(resolve);
    };
    fatalListeners.add(onFatal);
    fs.watchFile(file, { interval: 50 }, changed);
    const deadline = setTimeout(() => {
      finish(reject, new Error(`${file} did not report ${marker}`));
    }, timeoutMs);
    changed();
  });
}

async function main() {
  const namespace = `zlink-node-java-${process.pid}-${Date.now()}`;
  const etcdEndpoint = await startEtcd(namespace);
  const sourceEvents = path.join(runDir, 'node.events');
  const targetEvents = path.join(runDir, 'java-user-spot-target.events');
  const startFile = path.join(runDir, 'start');
  fs.writeFileSync(sourceEvents, '');
  fs.writeFileSync(targetEvents, '');

  const java = path.join(
    repo,
    'framework/languages/java/cross-language/Host/build/install/zlink-cross-language-host/bin/zlink-cross-language-host'
  );
  hostChildren.push(
    start(
      java,
      [
        'user-spot-target',
        '--mesh-name',
        'cross.user-spot-join',
        '--node-rid',
        'java-user-spot-join-target',
        '--peer-rid',
        'node-user-spot-join-source',
        '--bind-endpoint',
        'tcp://127.0.0.1:0',
        '--etcd-endpoints',
        etcdEndpoint,
        '--etcd-namespace',
        namespace,
        '--spot-id',
        'cross-lang-user-spot',
        '--actor-id',
        'cross-lang-user-spot-actor',
        '--event-file',
        targetEvents,
        '--ready-file',
        path.join(runDir, 'java.ready'),
        '--stop-file',
        path.join(runDir, 'java.stop')
      ],
      'java'
    )
  );
  await line(targetEvents, 'user-spot-created|spot=cross-lang-user-spot');
  const javaEndpoint = fs
    .readFileSync(targetEvents, 'utf8')
    .match(/user-spot-created\|[^\n]*\|endpoint=(tcp:\/\/127\.0\.0\.1:[1-9]\d*)$/m)?.[1];
  assert.ok(javaEndpoint, 'Java host must report its actual bound endpoint.');

  hostChildren.push(
    start(
      process.execPath,
      [
        path.join(__dirname, 'user_spot_join_host.js'),
        'user-spot-join-source',
        '--mesh-name',
        'cross.user-spot-join',
        '--node-rid',
        'node-user-spot-join-source',
        '--bind-endpoint',
        'tcp://127.0.0.1:0',
        '--etcd-endpoints',
        etcdEndpoint,
        '--etcd-namespace',
        namespace,
        '--spot-id',
        'cross-lang-user-spot',
        '--actor-id',
        'cross-lang-user-spot-actor',
        '--event-file',
        sourceEvents,
        '--start-file',
        startFile,
        '--ready-file',
        path.join(runDir, 'node.ready')
      ],
      'node',
      { ...process.env, ZLINK_NODE_JAVA_STATEFUL_PROBE: '1' }
    )
  );
  await Promise.all([
    line(sourceEvents, 'user-spot-source-peer-ready|ready=true'),
    line(targetEvents, 'user-spot-source-peer-ready|ready=true')
  ]);
  const nodeEndpoint = fs
    .readFileSync(sourceEvents, 'utf8')
    .match(
      /user-spot-source-peer-ready\|ready=true\|endpoint=(tcp:\/\/127\.0\.0\.1:[1-9]\d*)$/m
    )?.[1];
  assert.ok(nodeEndpoint, 'Node host must report its actual bound endpoint.');
  assert.notEqual(nodeEndpoint, javaEndpoint);
  fs.writeFileSync(startFile, 'start\n');
  await line(sourceEvents, 'stateful-22-wire|target=java-user-spot-join-target|bytes=');
  await line(sourceEvents, 'stateful-22|kind=InternalFailure|target=java-user-spot-join-target');
  await line(sourceEvents, 'stateful-25-wire|target=java-user-spot-join-target|bytes=');
  await line(sourceEvents, 'stateful-25|nodeRid=java-user-spot-join-target|actor=');
  assert.match(
    fs.readFileSync(targetEvents, 'utf8'),
    /user-spot-probe\|nodeRid=java-user-spot-join-target/
  );
  process.stdout.write(
    `Node↔Java 22/25 passed; javaEndpoint=${javaEndpoint}; nodeEndpoint=${nodeEndpoint}; runDir=${runDir}\n`
  );
}

function cleanup() {
  if (cleanupPromise) return cleanupPromise;
  cleanupPromise = (async () => {
    // Keep etcd and its Store clock available until both hosts finish shutting down.
    for (const child of [...hostChildren].reverse()) {
      await stopChild(child);
    }
    await stopChild(clockChild);
    if (etcdContainer) {
      try {
        if (process.exitCode) {
          const result = spawnSync('docker', ['logs', etcdContainer], {
            encoding: 'utf8',
            stdio: ['ignore', 'pipe', 'pipe']
          });
          const combined = `${result.stdout ?? ''}${result.stderr ?? ''}`;
          if (combined) {
            fs.writeFileSync(path.join(runDir, 'etcd.log'), combined);
          }
        }
      } catch {
        // Container may already be gone or never started.
      }
      try {
        execFileSync('docker', ['rm', '-f', etcdContainer], { stdio: 'ignore' });
      } catch {
        // Container may already be gone or never started.
      }
    }
  })();
  return cleanupPromise;
}

for (const [signal, code] of [
  ['SIGINT', 130],
  ['SIGTERM', 143]
]) {
  process.once(signal, () => {
    process.exitCode = code;
    reportFatal(new Error(`Terminated by ${signal}`));
    cleanup().finally(() => process.exit(code));
  });
}

main()
  .catch((error) => {
    process.stderr.write(`${error.stack ?? error}\nrunDir=${runDir}\n`);
    if (!process.exitCode) process.exitCode = 1;
  })
  .finally(() => cleanup());
