import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import process from 'node:process';
import { spawn, spawnSync } from 'node:child_process';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  applicationPortRange,
  leaseLoopbackPort,
  locationPortRange,
  redisPortRange,
  releasePortLease as releaseLeaseFile
} from './port-lease.mjs';

const runnerRoot = path.dirname(fileURLToPath(import.meta.url));
const standaloneSampleRoot = path.basename(runnerRoot) === 'scripts'
  && fs.existsSync(path.join(runnerRoot, '..', 'package.json'))
  ? path.dirname(runnerRoot)
  : undefined;
const repositoryNodeRoot = standaloneSampleRoot === undefined
  ? path.dirname(runnerRoot)
  : path.resolve(standaloneSampleRoot, '../..');
const repositoryManifest = path.join(repositoryNodeRoot, 'package.json');
const repositoryMode = fs.existsSync(repositoryManifest)
  && JSON.parse(fs.readFileSync(repositoryManifest, 'utf8')).name === '@zlink-systems/node-framework-workspace';
const nodeRoot = repositoryMode ? repositoryNodeRoot : (standaloneSampleRoot ?? repositoryNodeRoot);
const samplesRoot = repositoryMode ? path.join(nodeRoot, 'samples') : (standaloneSampleRoot === undefined ? runnerRoot : path.dirname(standaloneSampleRoot));
const locationImageFile = path.join(
  repositoryMode ? nodeRoot : path.dirname(samplesRoot),
  'location-server-image.txt'
);
const definitionPath = process.argv[2];
if (!definitionPath) {
  throw new Error('Usage: node samples/run-sample.mjs <sample-runner.mjs>');
}
const runnerOptions = parseRunnerOptions(process.argv.slice(3));
const definition = await import(pathToFileURL(path.resolve(definitionPath)).href);
const { sampleName, runSample, usesRedis = false } = definition;
if (typeof sampleName !== 'string' || typeof runSample !== 'function') {
  throw new Error('The sample runner definition must export sampleName and runSample.');
}

const sampleRoot = standaloneSampleRoot ?? path.join(samplesRoot, sampleName);
if (!fs.existsSync(path.join(sampleRoot, 'package.json'))) {
  throw new Error(`Unknown Node sample '${sampleName}'.`);
}

let runDir;
let logDir;
let workDir;

const children = [];
const portLeases = new Map();
// Synced by scripts/verify-framework-runner-isolation.py for standalone samples.
const containerSetupSeconds = 60;
const dockerCommandTimeoutMs = 10_000;
const locationPullTimeoutMs = 300_000;
const locationReadyTimeoutMs = 60_000;
const processExitPollIntervalMs = 50;
const sampleProcessShutdownGracePeriodMs = 30_000;
let locationContainer;
let redisContainer;
let failed = false;
let cleaning = false;
let stopSignal;
let interrupt;
const interrupted = new Promise((resolve) => { interrupt = resolve; });
const deferredOutput = [];

async function main() {
  const failures = [];
  try {
    runDir = fs.mkdtempSync(path.join(os.tmpdir(), `zlink-${sampleName.toLowerCase()}-`));
    fs.chmodSync(runDir, 0o700);
    logDir = path.join(runDir, 'logs');
    workDir = path.join(runDir, 'work');
    fs.mkdirSync(logDir, { recursive: true, mode: 0o700 });
    fs.mkdirSync(workDir, { recursive: true });

    const execute = async () => {
      await run('npm', ['run', 'build'], { cwd: sampleRoot });
      assertRunning();
      const location = await startLocation();
      assertRunning();
      const redisEndpoint = usesRedis ? await startRedis() : undefined;
      assertRunning();
      await runSample(createContext(location, redisEndpoint));
      ensureChildrenRunning();
    };
    const writeLine = console.log;
    console.log = (...args) => deferredOutput.push({ args, kind: 'log' });
    try {
      await Promise.race([execute(), interrupted.then(() => {
        throw new Error(`${sampleName} interrupted by ${stopSignal}.`);
      })]);
    } finally {
      console.log = writeLine;
    }
  } catch (error) {
    failed = true;
    failures.push(error);
  } finally {
    const executionFailed = failed;
    try {
      await cleanup();
    } catch (error) {
      failed = true;
      if (executionFailed) {
        console.error(error);
      } else {
        failures.push(error);
      }
    }
    if (executionFailed) printLogs();
    if (runDir !== undefined) {
      if (runnerOptions.keepRunDir) {
        console.log(`runDir=${runDir}`);
      } else {
        try {
          if (failed && fs.existsSync(logDir)) {
            const evidenceDir = path.join(os.tmpdir(), 'zlink-sample-logs', path.basename(runDir));
            fs.mkdirSync(path.dirname(evidenceDir), { recursive: true, mode: 0o700 });
            fs.renameSync(logDir, evidenceDir);
            console.error(`log_dir=${evidenceDir}`);
          }
        } finally {
          fs.rmSync(runDir, { recursive: true, force: true });
        }
      }
    }
  }
  if (stopSignal !== undefined) {
    for (const error of failures) console.error(error);
    process.exit(stopSignal === 'SIGINT' ? 130 : 143);
  }
  if (failures.length === 1) throw failures[0];
  if (failures.length > 1) throw new AggregateError(failures, `${sampleName} failed during execution and cleanup.`);
  for (const entry of deferredOutput) {
    if (entry.kind === 'log') console.log(...entry.args);
    else process.stdout.write(entry.value);
  }
  console.log(`PASS ${sampleName}`);
}

function createContext(location, redisEndpoint) {
  const env = { ...process.env };
  const generatedSchemaRegistry = process.env.ZLINK_NODE_SCHEMA_REGISTRY_PATH
    ? path.resolve(process.env.ZLINK_NODE_SCHEMA_REGISTRY_PATH)
    : path.join(sampleRoot, 'dist', '.zlink-framework-json-schemas.cjs');
  if (process.env.ZLINK_NODE_PRELOAD_GENERATED_SCHEMAS !== '0' && fs.existsSync(generatedSchemaRegistry)) {
    const preload = `--require=${generatedSchemaRegistry}`;
    env.NODE_OPTIONS = `${env.NODE_OPTIONS ?? ''} ${preload}`.trim();
  }
  return {
    env,
    locationEndpoint: location?.endpoint,
    locationNamespace: location?.namespace,
    logDir,
    nodeRoot,
    redisEndpoint,
    runDir,
    sampleRoot,
    workDir,
    port: reserveBrowserSafePort,
    writeConfig(name, sample) {
      const target = path.join(runDir, `${name}.json`);
      fs.writeFileSync(target, `${JSON.stringify({ sample }, null, 2)}\n`, { mode: 0o600 });
      fs.chmodSync(target, 0o600);
      return target;
    },
    async start(name, entry, args = [], extraEnv = {}) {
      return startNode(name, path.join(sampleRoot, entry), args, { ...env, ...extraEnv });
    },
    startCommand(...args) { return startCommand(...args); },
    runCommand(...args) { return run(...args); },
    async stop(name, signal = 'SIGINT') {
      const state = children.find((entry) => entry.name === name);
      if (!state) throw new Error(`Unknown sample process '${name}'.`);
      state.expectedStop = true;
      signalChild(state, signal);
      await waitForExit(state);
      if (signal === 'SIGKILL' ? state.signalCode !== signal : state.exitCode !== 0 && state.signalCode !== signal) {
        throw new Error(`${name} stopped with ${state.signalCode ?? state.exitCode}, expected ${signal}.`);
      }
    },
    waitTcp,
    waitHttp,
    waitLog,
    waitAnyLog,
    waitLogCount,
    assertLogCount,
    async runNode(entry, args = [], extraEnv = {}) {
      await run(process.execPath, [entry, ...args], { cwd: sampleRoot, env: { ...env, ...extraEnv } });
    },
    async runBrowser(definition, entryName) {
      const configPath = path.join(runDir, 'browser-runner.json');
      fs.writeFileSync(configPath, `${JSON.stringify(definition, null, 2)}\n`, { mode: 0o600 });
      fs.chmodSync(configPath, 0o600);
      const args = [
        path.join(nodeRoot, 'scripts/browser-e2e/run-sample.mjs'),
        sampleName,
        '--config',
        configPath
      ];
      if (entryName) args.push('--entry', entryName);
      //  Tee the browser scenario's output into browser-client.log as well as this runner's
      //  stdout. The client's completion markers are only observable there, and a sample runner
      //  must confirm them from a log rather than trusting the browser's own verdict.
      const browserLog = path.join(logDir, 'browser-client.log');
      const state = startCommand('browser-client', process.execPath, args, {
        cwd: sampleRoot,
        env,
        expectedStop: true
      });
      await state.exited;
      if (state.error) throw state.error;
      const captured = fs.readFileSync(browserLog, 'utf8');
      deferredOutput.push({ kind: 'write', value: captured });
      if (state.status !== 0) {
        throw new Error(`browser sample exited with ${state.status}. See ${browserLog}.`);
      }
    },
    startBrowser(definition, entryName) {
      const completionSignalPath = path.join(runDir, 'browser-lifecycle-complete');
      const configPath = path.join(runDir, 'browser-runner.json');
      fs.writeFileSync(configPath, `${JSON.stringify({
        ...definition,
        completionSignalPath
      }, null, 2)}\n`, { mode: 0o600 });
      fs.chmodSync(configPath, 0o600);
      const args = [
        sampleName,
        '--config',
        configPath
      ];
      if (entryName) args.push('--entry', entryName);
      const state = startNode(
        'browser-client',
        path.join(nodeRoot, 'scripts/browser-e2e/run-sample.mjs'),
        args,
        env
      );
      return {
        observe(stage) {
          fs.writeFileSync(`${completionSignalPath}.${stage}`, 'observed\n', { mode: 0o600 });
        },
        async complete() {
          if (state.status !== undefined) {
            throw new Error(`Browser sample exited before lifecycle evidence completed. See ${state.logPath}.`);
          }
          state.expectedStop = true;
          fs.writeFileSync(completionSignalPath, 'complete\n', { mode: 0o600 });
          await waitForExit(state);
          if (state.status !== 0) {
            throw new Error(`Browser sample exited with ${state.status}. See ${state.logPath}.`);
          }
        }
      };
    }
  };
}

async function waitForExit(state) {
  const deadline = Date.now() + 10_000;
  while (state.status === undefined && Date.now() < deadline) await sleep(processExitPollIntervalMs);
  if (state.status === undefined) throw new Error(`${state.name} did not stop within 10 seconds.`);
  await state.exited;
}

function signalChild(state, signal) {
  if (state.closed || state.child.pid === undefined) return false;
  if (!state.processGroup) return state.child.kill(signal);
  try {
    process.kill(-state.child.pid, signal);
    return true;
  } catch (error) {
    if (error.code !== 'ESRCH') throw error;
    return false;
  }
}

async function reserveBrowserSafePort() {
  return reserveLeasedPort(applicationPortRange, 'application');
}

async function reserveLeasedPort(range, purpose) {
  const lease = await leaseLoopbackPort(range, { exclude: portLeases, checkRunning: assertRunning });
  if (lease === undefined) throw new Error(`Unable to reserve a ${purpose} loopback port.`);
  portLeases.set(lease.port, lease.leasePath);
  return lease.port;
}

function releasePortLease(port) {
  const leasePath = portLeases.get(port);
  if (leasePath !== undefined) releaseLeaseFile(leasePath);
  portLeases.delete(port);
}

function readLocationImage() {
  if (runnerOptions.locationImage) return runnerOptions.locationImage;
  const image = fs.readFileSync(locationImageFile, 'utf8').trim();
  if (!image) throw new Error(`Location server image file '${locationImageFile}' is empty.`);
  return image;
}

function ensureLocationImage(image) {
  const inspected = spawnSync('docker', ['image', 'inspect', image], {
    stdio: 'ignore', timeout: 5_000, windowsHide: true
  });
  if (inspected.status === 0) return;
  console.error(`Pulling the Location server image ${image}`);
  const pulled = spawnSync('docker', ['pull', '--quiet', image], {
    encoding: 'utf8', timeout: locationPullTimeoutMs, windowsHide: true
  });
  if (pulled.error || pulled.status !== 0) {
    const detail = pulled.error?.message ?? pulled.stderr?.trim() ?? '';
    throw new Error(
      `The Location server image ${image} is not available. In a source checkout, `
      + `build it with scripts/location-server/image.sh.${detail ? `\n${detail}` : ''}`
    );
  }
}

async function startLocation() {
  const image = readLocationImage();
  const scope = `zlink-location-node-${sampleName.toLowerCase().replaceAll(/[^a-z0-9]+/g, '-')}`;
  const namespace = `${scope.slice('zlink-location-'.length, 'zlink-location-'.length + 32)}-${process.pid}-${Math.floor(Math.random() * 100_000)}`;
  if (!/^[A-Za-z0-9._-]{1,64}$/.test(namespace)) {
    throw new Error(`Invalid Location Store namespace: ${namespace}`);
  }
  ensureLocationImage(image);

  const configPath = path.join(runDir, 'location.json');
  // The port is published on 127.0.0.1 only, so the server may listen without TLS.
  fs.writeFileSync(
    configPath,
    `${JSON.stringify({ data: '/data/store', namespace, listen: '0.0.0.0:2379', allowPlaintext: true })}\n`,
    { mode: 0o644 }
  );
  // The server does not run as this user.
  fs.chmodSync(configPath, 0o644);
  try {
    for (let attempt = 0; attempt < 100; attempt += 1) {
      assertRunning();
      const port = await reserveLeasedPort(locationPortRange, 'Location server');
      const name = `${scope}-${process.pid}-${Date.now()}-${attempt}-${port}`;
      let failedRemoval;
      try {
        const created = command('docker', [
          'create', '--name', name, '-p', `127.0.0.1:${port}:2379`, image
        ]).trim();
        if (!/^[0-9a-f]{12,64}$/.test(created)) {
          throw new Error(`Docker create returned an invalid Location server container id for ${name}.`);
        }
        // Record the container id before cp/start so cleanup removes it if interrupted.
        locationContainer = created;
        assertRunning();
        command('docker', ['cp', configPath, `${created}:/etc/zlink-location/location.json`]);
        assertRunning();
        command('docker', ['start', created]);
        await waitLocationReady(created);
        const running = command('docker', [
          'inspect', '-f', '{{.State.Running}}', created
        ]).trim();
        const publishedPort = command('docker', [
          'inspect',
          '-f',
          '{{(index (index .NetworkSettings.Ports "2379/tcp") 0).HostPort}}',
          created
        ]).trim();
        if (running !== 'true' || publishedPort !== String(port)) {
          const mismatchedContainer = locationContainer;
          const removal = removeContainerAttempt(mismatchedContainer, name);
          releasePortLease(port);
          if (!removal.removed) {
            if (removal.id) locationContainer = removal.id;
            failedRemoval = removal.error;
            throw failedRemoval;
          }
          locationContainer = undefined;
          continue;
        }
        const endpoint = `http://127.0.0.1:${port}`;
        console.error(`location_started container=${created} endpoint=${endpoint} namespace=${namespace}`);
        return { endpoint, namespace };
      } catch (error) {
        if (error === failedRemoval) throw error;
        releasePortLease(port);
        const removal = removeContainerAttempt(locationContainer, name);
        if (!removal.removed) {
          if (removal.id) locationContainer = removal.id;
          console.error(removal.error);
          throw error;
        }
        locationContainer = undefined;
        if (!/address already in use|port is already allocated|failed to bind host port|Bind for .* failed/i.test(String(error))) {
          throw error;
        }
      }
    }
  } finally {
    fs.rmSync(configPath, { force: true });
  }
  throw new Error('Unable to reserve and bind a Location server loopback port.');
}

async function waitLocationReady(containerId) {
  const startedAt = command('docker', [
    'inspect', '-f', '{{.State.StartedAt}}', containerId
  ]).trim();
  const deadline = Date.now() + locationReadyTimeoutMs;
  while (Date.now() < deadline) {
    assertRunning();
    const logs = spawnSync('docker', ['logs', '--since', startedAt, containerId], {
      encoding: 'utf8', timeout: 5_000, windowsHide: true
    });
    const combined = `${logs.stdout ?? ''}\n${logs.stderr ?? ''}`;
    if (/^\{"version":"[^"]*","listen":"[^"]*"\}\r?$/m.test(combined)) {
      return;
    }
    const running = spawnSync('docker', ['inspect', '-f', '{{.State.Running}}', containerId], {
      encoding: 'utf8', timeout: 5_000, windowsHide: true
    });
    if (running.stdout?.trim() === 'false') break;
    await sleep(100);
  }
  const tail = spawnSync('docker', ['logs', '--tail', '20', containerId], {
    encoding: 'utf8', timeout: 5_000, windowsHide: true
  });
  throw new Error(
    `Location server container ${containerId} did not become ready.\n${tail.stdout ?? ''}\n${tail.stderr ?? ''}`
  );
}

async function startRedis() {
  const name = `zlink-redis-node-sample-${process.pid}-${Date.now()}`;
  const image = runnerOptions.redisImage;
  for (let attempt = 0; attempt < 100; attempt += 1) {
    assertRunning();
    const port = await reserveLeasedPort(redisPortRange, 'Redis');
    let failedRemoval;
    try {
      const created = command('docker', [
        'create', '--name', name, '--tmpfs', '/data', '-p', `127.0.0.1:${port}:6379`, image
      ]).trim();
      if (!/^[0-9a-f]{12,64}$/.test(created)) {
        throw new Error(`Docker create returned an invalid Redis container id for ${name}.`);
      }
      redisContainer = created;
      assertRunning();
      command('docker', ['start', created]);
      const running = command('docker', [
        'inspect', '-f', '{{.State.Running}}', created
      ]).trim();
      const publishedPort = command('docker', [
        'inspect',
        '-f',
        '{{(index (index .NetworkSettings.Ports "6379/tcp") 0).HostPort}}',
        created
      ]).trim();
      if (running !== 'true' || publishedPort !== String(port)) {
        const mismatchedContainer = redisContainer;
        const removal = removeRedisAttempt(mismatchedContainer, name);
        releasePortLease(port);
        if (!removal.removed) {
          if (removal.id) redisContainer = removal.id;
          failedRemoval = removal.error;
          throw failedRemoval;
        }
        redisContainer = undefined;
        continue;
      }
      const endpoint = `127.0.0.1:${port}`;
      await waitRedisReady(created, port);
      return endpoint;
    } catch (error) {
      if (error === failedRemoval) throw error;
      releasePortLease(port);
      // The daemon can publish the ID after the create client timed out.
      const deadline = Date.now() + dockerCommandTimeoutMs;
      let removal = removeRedisAttempt(redisContainer, name);
      while (!removal.removed &&
             error.cause?.code === 'ETIMEDOUT' && Date.now() < deadline) {
        await sleep(250);
        removal = removeRedisAttempt(redisContainer, name);
      }
      if (!removal.removed) {
        if (removal.id) redisContainer = removal.id;
        console.error(removal.error);
        throw error;
      }
      redisContainer = undefined;
      if (!/address already in use|port is already allocated|Bind for .* failed/i.test(String(error))) {
        throw error;
      }
    }
  }
  throw new Error('Unable to reserve and bind a Redis loopback port.');
}

async function waitRedisReady(containerId, port) {
  await new Promise((resolve, reject) => {
    const logs = spawn('docker', ['logs', '--follow', containerId], {
      stdio: ['ignore', 'pipe', 'pipe'],
      windowsHide: true
    });
    let output = '';
    let settled = false;
    const finish = (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(deadline);
      if (error) reject(error);
      else resolve();
    };
    const inspectReadiness = (chunk) => {
      output += chunk.toString();
      if (/ \* Ready to accept connections(?: tcp)?\r?\n/.test(output)) {
        logs.kill('SIGTERM');
        finish();
      }
    };
    logs.stdout.on('data', inspectReadiness);
    logs.stderr.on('data', inspectReadiness);
    logs.once('error', finish);
    logs.once('exit', (code, signal) => {
      if (!settled) finish(new Error(
        `Redis container ${containerId} did not report TCP readiness (exit ${code ?? signal}).`
      ));
    });
    const deadline = setTimeout(() => {
      logs.kill('SIGTERM');
      finish(new Error(`Redis container ${containerId} did not report TCP readiness.`));
    }, dockerCommandTimeoutMs);
  });

  // Docker inside WSL publishes a new port to Windows after Redis is ready, so a refused or
  // dropped connection is tried again until the deadline.
  const deadline = Date.now() + dockerCommandTimeoutMs;
  let reply;
  while (reply === undefined && Date.now() < deadline) {
    assertRunning();
    reply = await pingRedis(port, deadline - Date.now());
    if (reply === undefined) await sleep(100);
  }
  if (reply === undefined) {
    throw new Error(`Redis container ${containerId} did not answer PING on 127.0.0.1:${port}.`);
  }
  if (reply !== '+PONG\r\n') {
    throw new Error(`Redis container ${containerId} returned an invalid PING response.`);
  }
}

// Resolves with the reply line, or undefined when the connection was refused, dropped or timed out.
function pingRedis(port, timeoutMs) {
  return new Promise((resolve, reject) => {
    const socket = net.connect(port, '127.0.0.1');
    let reply = '';
    const finish = (value) => {
      clearTimeout(timer);
      socket.destroy();
      resolve(value);
    };
    const timer = setTimeout(finish, timeoutMs);
    socket.once('connect', () => socket.write('PING\r\n'));
    socket.on('data', (chunk) => {
      reply += chunk.toString();
      if (reply.includes('\r\n')) finish(reply);
    });
    socket.once('close', () => finish());
    socket.once('error', (error) => {
      if (['ECONNREFUSED', 'ECONNRESET', 'EPIPE'].includes(error.code)) return finish();
      clearTimeout(timer);
      reject(error);
    });
  });
}

function isMissingContainerError(stderr) {
  return /No such (?:container|object)\b/i.test(stderr ?? '');
}

function formatDockerFailure(action, target, result) {
  const detail = result.error?.message
    ?? (result.stderr?.trim() || undefined)
    ?? (result.signal ? `signal ${result.signal}` : `exit status ${result.status}`);
  return new Error(`docker ${action} failed for ${target}: ${detail}`);
}

function removeContainerAttempt(containerId, name) {
  let exactId = containerId;
  if (!/^[0-9a-f]{12,64}$/.test(exactId ?? '')) {
    if (!name) {
      return { removed: true, id: undefined };
    }
    const inspected = spawnSync('docker', [
      'inspect', '--type', 'container', '-f', '{{.Id}}', name
    ], { encoding: 'utf8', timeout: dockerCommandTimeoutMs, windowsHide: true });
    if (inspected.error || inspected.status !== 0) {
      if (!inspected.error && isMissingContainerError(inspected.stderr)) {
        return { removed: true, id: undefined };
      }
      return {
        removed: false,
        id: undefined,
        error: formatDockerFailure('inspect', name, inspected)
      };
    }
    exactId = inspected.stdout?.trim();
  }
  if (!/^[0-9a-f]{12,64}$/.test(exactId ?? '')) {
    return {
      removed: false,
      id: undefined,
      error: new Error(`docker inspect returned an invalid container id for ${name}.`)
    };
  }
  const removed = spawnSync('docker', ['rm', '-fv', exactId], {
    encoding: 'utf8', timeout: dockerCommandTimeoutMs, windowsHide: true
  });
  if (!removed.error && (removed.status === 0 || isMissingContainerError(removed.stderr))) {
    return { removed: true, id: exactId };
  }
  return {
    removed: false,
    id: exactId,
    error: formatDockerFailure('rm -fv', exactId, removed)
  };
}

function removeRedisAttempt(containerId, name) {
  return removeContainerAttempt(containerId, name);
}

function parseRunnerOptions(args) {
  const options = { keepRunDir: false, locationImage: undefined, redisImage: 'redis:7.2-alpine' };
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index];
    if (argument === '--keep-run-dir') {
      options.keepRunDir = true;
      continue;
    }
    if (argument === '--location-image') {
      const value = args[++index];
      if (!value || value.startsWith('--')) throw new Error('--location-image <image> is required.');
      options.locationImage = value;
      continue;
    }
    if (argument === '--redis-image') {
      const value = args[++index];
      if (!value || value.startsWith('--')) throw new Error('--redis-image <image> is required.');
      options.redisImage = value;
      continue;
    }
    throw new Error(`Unknown runner option '${argument}'.`);
  }
  return options;
}

function startNode(name, entry, args, env) {
  return startCommand(name, process.execPath, [entry, ...args], { env });
}

function assertRunning() {
  if (stopSignal !== undefined || cleaning) throw new Error(`${sampleName} is stopping.`);
}

function startCommand(name, command, args, options = {}) {
  assertRunning();
  const logPath = path.join(logDir, `${name}.log`);
  const output = fs.openSync(logPath, 'a');
  const invocation = platformCommand(command, args);
  const childEnv = { ...(options.env ?? process.env), TEMP: workDir, TMP: workDir, TMPDIR: workDir };
  let child;
  try {
    child = spawn(invocation.executable, invocation.args, {
      cwd: options.cwd ?? sampleRoot,
      env: childEnv,
      detached: process.platform !== 'win32',
      windowsHide: true,
      // Descendants inherit these pipes. 'close' waits for their output handles too.
      stdio: ['ignore', 'pipe', 'pipe']
    });
  } catch (error) {
    fs.closeSync(output);
    throw error;
  }
  const state = { child, exitCode: undefined, logPath, name, signalCode: undefined,
    status: undefined, expectedStop: options.expectedStop ?? false,
    processGroup: process.platform !== 'win32', closed: false };
  children.push(state);
  for (const [stream, inherited] of [[child.stdout, process.stdout], [child.stderr, process.stderr]]) {
    stream.on('data', (chunk) => {
      fs.writeSync(output, chunk);
      if (options.inheritOutput) inherited.write(chunk);
    });
  }
  child.once('error', (error) => { state.error = error; });
  child.once('exit', (code, signal) => {
    state.exitCode = code;
    state.signalCode = signal;
    state.status = code ?? (signal ? 1 : 0);
  });
  state.exited = new Promise((resolve) => child.once('close', () => {
    state.closed = true;
    fs.closeSync(output);
    resolve(state.status);
  }));
  return state;
}

async function waitTcp(endpoint) {
  const url = new URL(endpoint.replace(/^tcp:/, 'http:').replace(/^ws:/, 'http:'));
  await waitUntil(`endpoint ${endpoint}`, () => new Promise((resolve) => {
    const socket = net.connect(Number(url.port), url.hostname);
    socket.once('connect', () => { socket.destroy(); resolve(true); });
    socket.once('error', () => resolve(false));
    socket.setTimeout(500, () => { socket.destroy(); resolve(false); });
  }));
}

async function waitHttp(endpoint) {
  await waitUntil(`health ${endpoint}`, async () => {
    try {
      const response = await fetch(new URL('/health', endpoint), { signal: AbortSignal.timeout(1000) });
      return response.ok;
    } catch {
      return false;
    }
  });
}

async function waitLog(name, marker) {
  await waitUntil(`${name} log marker '${marker}'`, async () => {
    const target = path.join(logDir, `${name}.log`);
    return fs.existsSync(target) && fs.readFileSync(target, 'utf8').includes(marker);
  });
}

async function waitAnyLog(candidates) {
  await waitUntil(`one of ${candidates.map(({ name, marker }) => `${name} '${marker}'`).join(', ')}`, async () =>
    candidates.some(({ name, marker }) => {
      const target = path.join(logDir, `${name}.log`);
      return fs.existsSync(target) && fs.readFileSync(target, 'utf8').includes(marker);
    })
  );
}

async function waitLogCount(names, marker, expected) {
  await waitUntil(`${names.join('/')} log marker '${marker}' ${expected} time(s)`, async () =>
    names.reduce((count, name) => {
      const target = path.join(logDir, `${name}.log`);
      return fs.existsSync(target)
        ? count + fs.readFileSync(target, 'utf8').split(marker).length - 1
        : count;
    }, 0) >= expected
  );
}

function assertLogCount(name, marker, expected) {
  const target = path.join(logDir, `${name}.log`);
  const content = fs.existsSync(target) ? fs.readFileSync(target, 'utf8') : '';
  const actual = content.split(marker).length - 1;
  if (actual !== expected) {
    throw new Error(`${name} log marker '${marker}' count was ${actual}; expected ${expected}.`);
  }
}

async function waitUntil(description, probe) {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    ensureChildrenRunning();
    if (await probe()) return;
    await sleep(100);
  }
  throw new Error(`Timed out waiting for ${description}.`);
}

function ensureChildrenRunning() {
  const failedStart = children.find((entry) => entry.error !== undefined);
  if (failedStart) throw failedStart.error;
  const stopped = children.find((entry) => entry.status !== undefined && entry.expectedStop !== true);
  if (stopped) {
    throw new Error(`${stopped.name} exited before the sample client ran. See ${stopped.logPath}.`);
  }
}

function run(executable, args, options = {}) {
  const state = startCommand(`command-${children.length}`, executable, args, {
    ...options,
    expectedStop: true,
    inheritOutput: true
  });
  return state.exited.then(() => {
    if (state.error) throw state.error;
    if (state.status !== 0) {
      throw new Error(`${executable} ${args.join(' ')} exited with ${state.status}.`);
    }
  });
}

function command(executable, args) {
  const invocation = platformCommand(executable, args);
  const setup = executable === 'docker' && ['create', 'start'].includes(args[0]);
  const result = spawnSync(invocation.executable, invocation.args, {
    encoding: 'utf8',
    timeout: setup ? containerSetupSeconds * 1000 : executable === 'docker' ? dockerCommandTimeoutMs : undefined,
    killSignal: 'SIGKILL',
    windowsHide: true
  });
  if (setup && result.error?.code === 'ETIMEDOUT') {
    throw new Error(`Container ${args[0]} did not finish within ${containerSetupSeconds} seconds (exit=124)`, { cause: result.error });
  }
  if (result.error) throw result.error;
  if (result.status !== 0) {
    throw new Error(`${executable} ${args.join(' ')} failed (exit=${result.status}): ${result.stderr.trim()}`);
  }
  return result.stdout;
}

function platformCommand(executable, args) {
  if (process.platform !== 'win32' || executable !== 'npm') {
    return { executable, args };
  }
  const npmCli = process.env.npm_execpath
    ?? path.join(path.dirname(process.execPath), 'node_modules', 'npm', 'bin', 'npm-cli.js');
  return { executable: process.execPath, args: [npmCli, ...args] };
}

async function cleanup() {
  if (cleaning) return cleaning;
  cleaning = cleanChildren();
  return cleaning;
}

async function cleanChildren() {
  const teardownFailures = new Map();
  const active = children.filter((state) => !state.closed);
  const exited = active.map((state) => state.exited);
  for (const state of [...active].reverse()) {
    signalChild(state, 'SIGTERM');
  }
  const shutdownDeadline = Date.now() + sampleProcessShutdownGracePeriodMs;
  while (active.some((state) => !state.closed) && Date.now() < shutdownDeadline) {
    await sleep(processExitPollIntervalMs);
  }
  for (const state of [...active].reverse()) {
    signalChild(state, 'SIGKILL');
  }
  await Promise.all(exited);
  for (const state of active) {
    if (state.exitCode === 137 || state.exitCode === -9 || state.signalCode === 'SIGKILL') {
      teardownFailures.set(state, state.signalCode ?? state.exitCode);
    }
  }
  const cleanupErrors = [];
  if (teardownFailures.size > 0) {
    cleanupErrors.push(...[...teardownFailures]
      .map(([state, status]) => `Sample role ${state.name} exited during cleanup with status ${status}.`));
  }
  if (redisContainer) {
    const removal = removeRedisAttempt(redisContainer, '');
    if (removal.removed) {
      redisContainer = undefined;
    } else {
      cleanupErrors.push(removal.error.message);
    }
  }
  if (locationContainer) {
    const removal = removeContainerAttempt(locationContainer, '');
    if (removal.removed) {
      locationContainer = undefined;
    } else {
      cleanupErrors.push(removal.error.message);
    }
  }
  for (const leasePath of portLeases.values()) releaseLeaseFile(leasePath);
  portLeases.clear();
  if (cleanupErrors.length > 0) {
    throw new Error(cleanupErrors.join('\n'));
  }
}

function printLogs() {
  for (const entry of children) {
    if (!fs.existsSync(entry.logPath)) continue;
    const lines = fs.readFileSync(entry.logPath, 'utf8').trimEnd().split(/\r?\n/).slice(-80);
    process.stderr.write(`===== ${entry.name} =====\n${lines.join('\n')}\n`);
  }
}

function sleep(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => {
    stopSignal ??= signal;
    interrupt();
  });
}

await main();
